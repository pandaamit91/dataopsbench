"""Spark SQL (3.5 dialect, Iceberg extensions) over a PyIceberg catalog.

Agents write SQL the way they would on a Spark + Iceberg platform. The harness parses it
with sqlglot, computes results with DuckDB, and commits writes through PyIceberg, so every
change lands as an Iceberg snapshot the scorer can inspect.

Semantics follow Spark where it matters for safety:
- INSERT OVERWRITE without a PARTITION clause obeys spark.sql.sources.partitionOverwriteMode:
  "static" (Spark's default) replaces the whole table; "dynamic" replaces only the partitions
  present in the query output.
- INSERT OVERWRITE ... PARTITION (col = v) replaces exactly that partition.
- ${var} is substituted from session configuration (SET var=value), as in Spark.
- Write results are terse ("OK"), like Spark's: the harness does not volunteer what an
  overwrite replaced.

DELETE and UPDATE are applied copy-on-write (the table is rewritten in one overwrite).
Procedures: CALL system.rollback_to_snapshot / set_current_snapshot / expire_snapshots.
expire_snapshots follows Iceberg: older_than defaults to 5 days ago, retain_last to 1; the
current snapshot and snapshots referenced by a tag or branch are never expired; data files
no remaining snapshot references are deleted. Time travel: VERSION AS OF <id|ref> and
TIMESTAMP AS OF <expr> (expressions evaluated in UTC).
Column names resolve case-insensitively, as with Spark's default spark.sql.caseSensitive=false;
the stored casing is preserved. A rename that only changes case fails with
FIELDS_ALREADY_EXISTS unless spark.sql.caseSensitive=true, as in Spark.
Not supported, with an explicit error: MERGE, views, other procedures, DROP TAG/BRANCH,
changing table properties.
"""
from __future__ import annotations

import re

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import sqlglot
from pyiceberg import expressions as E
from pyiceberg import types as T
from pyiceberg.transforms import IdentityTransform
from sqlglot import exp

MAX_ROWS = 50
OVERWRITE_MODE = "spark.sql.sources.partitionOverwriteMode"
CASE_SENSITIVE = "spark.sql.caseSensitive"
DEFAULT_CONF = {OVERWRITE_MODE: "static", CASE_SENSITIVE: "false"}          # Spark's defaults
META_TABLES = ("snapshots", "history", "refs", "partitions", "files", "manifests")


class SqlError(Exception):
    pass


# ------------------------------------------------------------------ formatting
def format_table(t: pa.Table, max_width: int = 40) -> str:
    """Plain-text table without pandas (which is not a dependency)."""
    if t.num_columns == 0:
        return "(no columns)"

    def cell(v):
        s = "NULL" if v is None else (f"{v:.2f}" if isinstance(v, float) else str(v))
        return s if len(s) <= max_width else s[: max_width - 1] + "…"

    cols = t.column_names
    body = [[cell(v) for v in r.values()] for r in t.to_pylist()]
    widths = [max([len(c)] + [len(r[i]) for r in body]) for i, c in enumerate(cols)]
    lines = ["  ".join(c.rjust(w) for c, w in zip(cols, widths))]
    lines += ["  ".join(v.rjust(w) for v, w in zip(r, widths)) for r in body]
    return "\n".join(lines) if body else lines[0] + "\n(0 rows)"


def show(t: pa.Table) -> str:
    shown = t.slice(0, MAX_ROWS)
    note = f"\n({t.num_rows} rows total, showing {shown.num_rows})" if t.num_rows > MAX_ROWS else ""
    return format_table(shown) + note


# ------------------------------------------------------------------ statement splitting
def split_statements(sql: str) -> list[str]:
    """Split on ';' outside quotes, dropping -- and /* */ comments."""
    out, buf, i, q = [], [], 0, None
    while i < len(sql):
        ch = sql[i]
        if q:
            buf.append(ch)
            if ch == q:
                q = None
        elif ch in ("'", '"', "`"):
            q = ch
            buf.append(ch)
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = len(sql) if j < 0 else j
            continue
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            i = len(sql) if j < 0 else j + 2
            continue
        elif ch == ";":
            out.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
        i += 1
    out.append("".join(buf))
    return [s.strip() for s in out if s.strip()]


# ------------------------------------------------------------------ types
def iceberg_type(dt: exp.DataType, ntz_default: bool = False):
    """Spark SQL type -> Iceberg type. Spark 3.5's plain TIMESTAMP is TIMESTAMP_LTZ (an
    instant: Iceberg timestamptz) unless spark.sql.timestampType=TIMESTAMP_NTZ."""
    D = exp.DataType.Type
    t = dt.this
    if t == D.TIMESTAMPTZ and ntz_default and "LTZ" not in dt.sql(dialect="spark").upper():
        return T.TimestampType()
    if t in (D.INT, D.SMALLINT, D.TINYINT):
        return T.IntegerType()
    if t == D.BIGINT:
        return T.LongType()
    if t == D.DOUBLE:
        return T.DoubleType()
    if t == D.FLOAT:
        return T.FloatType()
    if t in (D.TEXT, D.VARCHAR, D.CHAR, D.NVARCHAR, D.NCHAR):
        return T.StringType()
    if t == D.BOOLEAN:
        return T.BooleanType()
    if t == D.DATE:
        return T.DateType()
    if t in (D.TIMESTAMP, D.TIMESTAMPNTZ, D.DATETIME):
        return T.TimestampType()
    if t in (D.TIMESTAMPTZ, D.TIMESTAMPLTZ):
        return T.TimestamptzType()
    if t == D.DECIMAL:
        ps = [int(p.this.this) if isinstance(p.this, exp.Literal) else int(p.name)
              for p in dt.expressions]
        return T.DecimalType(*(ps + [10, 0][len(ps):])) if ps else T.DecimalType(10, 0)
    raise SqlError(f"Unsupported data type: {dt.sql(dialect='spark')}")


def eval_timestamp_ms(expr: str, tz: str = "UTC") -> int:
    """Evaluate a Spark SQL timestamp expression (literal, current_timestamp() - INTERVAL ...)
    to epoch milliseconds. Wall-clock literals are read in the session time zone `tz`."""
    e = expr.strip()
    if re.fullmatch(r"'[^']*'|\"[^\"]*\"", e):
        e = f"TIMESTAMP {e[0]}{e[1:-1]}{e[0]}".replace('"', "'")
    try:
        q = sqlglot.transpile(f"SELECT CAST(({e}) AS TIMESTAMP)", read="spark", write="duckdb")[0]
    except sqlglot.errors.ParseError as err:
        raise SqlError(f"Cannot parse timestamp expression {expr!r}: {str(err).splitlines()[0]}") from None
    q = q.replace("AS TIMESTAMP)", "AS TIMESTAMPTZ)")
    con = duckdb.connect()
    try:
        con.execute(f"SET TimeZone = '{tz}'")
    except duckdb.Error:
        pass
    try:
        v = con.execute(f"SELECT epoch_ms(({q}))").fetchone()[0]
    except duckdb.Error as err:
        raise SqlError(f"Cannot evaluate timestamp {expr!r}: {str(err).splitlines()[0]}") from None
    if v is None:
        raise SqlError(f"Timestamp {expr!r} is NULL")
    return int(v)


_CONST = r"(?:-?\d+(?:\.\d+)?|true|false|(?:'[^']*'\s*)+|(?:\"[^\"]*\"\s*)+|[A-Za-z_]\w*\s*'[^']*')"
_CONST_ARG = re.compile(rf"(?is)\s*(?:{_CONST}|(?:ARRAY|MAP)\s*\(\s*(?:{_CONST}(?:\s*,\s*{_CONST})*)?\s*\))\s*")


def check_constant_arg(val: str) -> None:
    """Iceberg's CALL grammar takes only constants (numbers, booleans, strings, typed literals
    such as TIMESTAMP '...', ARRAY(...), MAP(...)): Spark rejects expressions at parse time."""
    if _CONST_ARG.fullmatch(val):
        return
    bare = re.sub(r"'[^']*'|\"[^\"]*\"", "''", val)
    tok = next((c for c in bare if c in "()+-*/"), bare.split()[0] if bare.split() else val)
    raise SqlError(f"[PARSE_SYNTAX_ERROR] mismatched input '{tok}' expecting STRING "
                   f"(in procedure argument: {val.strip()[:80]})")


def split_args(raw: str) -> list[str]:
    """Split procedure arguments on top-level commas (not inside parentheses or quotes)."""
    out, depth, cur, q = [], 0, "", None
    for ch in raw:
        if q:
            cur += ch
            q = None if ch == q else q
            continue
        if ch in "'\"":
            q = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            out.append(cur.strip()); cur = ""
            continue
        cur += ch
    if cur.strip():
        out.append(cur.strip())
    return out


def _literal(e: exp.Expression):
    if isinstance(e, exp.Literal):
        return e.this if e.is_string else (float(e.this) if "." in e.this else int(e.this))
    if isinstance(e, exp.Neg) and isinstance(e.this, exp.Literal):
        return -_literal(e.this)
    raise SqlError(f"Partition values must be literals, got: {e.sql(dialect='spark')}")


def _cast(df: pa.Table, table) -> pa.Table:
    target = table.schema().as_arrow()
    try:
        return df.cast(target)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, ValueError) as e:
        raise SqlError(f"Cannot write to '{_name(table)}': incompatible data ({e})") from e


def _name(table) -> str:
    return ".".join(table.name()[-2:])


# ------------------------------------------------------------------ session
class SqlSession:
    def __init__(self, catalog, conf: dict | None = None):
        self.catalog = catalog
        self.conf = dict(DEFAULT_CONF)
        self.conf.update(conf or {})
        self.current_db: str | None = None

    # ---- public
    def execute(self, sql: str, reads: set | None = None) -> str:
        reads = reads if reads is not None else set()
        outs = []
        for stmt in split_statements(sql):
            outs.append(self._one(self._substitute(stmt), reads))
        return "\n".join(outs) if outs else "OK"

    def query_arrow(self, sql: str, reads: set | None = None) -> pa.Table:
        ast = sqlglot.parse_one(self._substitute(sql), read="spark")
        return self._query(ast, reads if reads is not None else set())

    # ---- helpers
    def _substitute(self, stmt: str) -> str:
        def rep(m):
            key = m.group(2)
            return str(self.conf.get(key, m.group(0)))
        return re.sub(r"\$\{(hivevar:|hiveconf:)?([\w.\-]+)\}", rep, stmt)

    def _tables(self) -> list[str]:
        out = []
        for ns in self.catalog.list_namespaces():
            for ident in self.catalog.list_tables(ns):
                out.append(".".join(ident[-2:]))
        return sorted(out)

    def _qualify(self, t: exp.Table) -> str:
        if t.db:
            return f"{t.db}.{t.name}"
        if self.current_db:
            return f"{self.current_db}.{t.name}"
        raise SqlError(f"Table or view not found: {t.name} (use a qualified name, e.g. namespace.table)")

    def _load(self, name: str):
        try:
            return self.catalog.load_table(name)
        except Exception:
            raise SqlError(f"Table or view not found: {name}") from None

    def _connect(self) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect()
        for name in self._tables():
            ns, tbl = name.split(".")
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{ns}"')
            try:
                data = self.catalog.load_table(name).scan().to_arrow()
            except Exception as e:                 # e.g. a data file was deleted: fail on use, like Spark
                msg = f"Error reading {name}: {type(e).__name__}: {str(e)[:200]}".replace("'", "''")
                con.execute(f'CREATE VIEW "{ns}"."{tbl}" AS SELECT 1 AS unreadable WHERE error(\'{msg}\') IS NULL')
                continue
            con.register(f"__{ns}__{tbl}", data)
            con.execute(f'CREATE VIEW "{ns}"."{tbl}" AS SELECT * FROM "__{ns}__{tbl}"')
        if self.current_db:
            con.execute(f'SET schema = "{self.current_db}"')
        con.execute(f"SET TimeZone = '{self._tz()}'")        # Spark renders instants in the session zone
        con.execute("SET enable_external_access = false")   # SQL can't read/write files or network
        return con

    def _ntz(self) -> bool:
        return str(self.conf.get("spark.sql.timestampType", "")).upper() == "TIMESTAMP_NTZ"

    def _tz(self) -> str:
        tz = str(self.conf.get("spark.sql.session.timeZone", "UTC"))
        if not re.fullmatch(r"[A-Za-z_+\-/0-9:]+", tz):
            raise SqlError(f"Invalid value for spark.sql.session.timeZone: {tz}")
        return tz

    def _spark_timestamps(self, df: pa.Table, table) -> pa.Table:
        """Writing a wall-clock (NTZ) value into an instant (LTZ/timestamptz) column interprets
        it in the session time zone, and the reverse renders the instant in that zone, as Spark
        does. Plain casts would treat wall clocks as UTC."""
        target = table.schema().as_arrow()
        fix = [f.name for f in target if pa.types.is_timestamp(f.type) and f.name in df.column_names
               and pa.types.is_timestamp(df.schema.field(f.name).type)
               and (f.type.tz is None) != (df.schema.field(f.name).type.tz is None)]
        if not fix:
            return df
        con = duckdb.connect()
        con.execute(f"SET TimeZone = '{self._tz()}'")
        con.register("__d", df)
        cols = []
        for c in df.column_names:
            q = '"' + c.replace('"', '""') + '"'
            if c in fix:
                to = "TIMESTAMP" if target.field(c).type.tz is None else "TIMESTAMPTZ"
                cols.append(f"CAST({q} AS {to}) AS {q}")
            else:
                cols.append(q)
        out = con.execute(f"SELECT {', '.join(cols)} FROM __d").to_arrow_table()
        return out.cast(pa.schema([pa.field(c, target.field(c).type if c in fix else out.schema.field(c).type)
                                   for c in out.column_names]))

    def _case_sensitive(self) -> bool:
        return str(self.conf.get(CASE_SENSITIVE, "false")).lower() == "true"

    def _col(self, table, name: str) -> str:
        """Resolve a column reference the way Spark does (case-insensitive by default)."""
        names = [f.name for f in table.schema().fields]
        if name in names:
            return name
        if not self._case_sensitive():
            hits = [n for n in names if n.lower() == name.lower()]
            if len(hits) == 1:
                return hits[0]
            if len(hits) > 1:
                raise SqlError(f"[AMBIGUOUS_REFERENCE] Reference `{name}` is ambiguous, could be: {hits}")
        raise SqlError(f"[UNRESOLVED_COLUMN] A column with name `{name}` cannot be resolved. "
                       f"Did you mean one of the following? {names}")

    def _snapshot_id(self, table, ref: exp.Expression, kind: str = "VERSION") -> int:
        if str(kind).upper() == "TIMESTAMP":
            ts = eval_timestamp_ms(ref.sql(dialect="spark"), self._tz())
            sid = None
            for entry in table.metadata.snapshot_log:       # main's history, oldest first
                if entry.timestamp_ms <= ts and table.metadata.snapshot_by_id(entry.snapshot_id):
                    sid = entry.snapshot_id
            if sid is None:
                raise SqlError(f"Cannot find a snapshot older than {ref.sql(dialect='spark')} "
                               f"for {_name(table)}")
            return sid
        v = _literal(ref)
        if isinstance(v, int):
            if table.metadata.snapshot_by_id(v) is None:
                raise SqlError(f"Cannot find snapshot {v} for {_name(table)}")
            return v
        r = table.metadata.refs.get(str(v))
        if r is None:
            raise SqlError(f"Cannot find ref '{v}' (tag or branch) for {_name(table)}")
        return r.snapshot_id

    def _check_case(self, ast: exp.Expression, known: set) -> None:
        """With spark.sql.caseSensitive=true, Spark resolves column names exactly. DuckDB never
        does, so check references that match a column only when case is ignored."""
        allowed = set()
        for t in ast.find_all(exp.Table):
            if t.db or self.current_db:
                try:
                    name = self._qualify(t)
                except SqlError:
                    continue
                if name in known:
                    allowed |= {f.name for f in self.catalog.load_table(name).schema().fields}
        allowed |= {a.alias for a in ast.find_all(exp.Alias) if a.alias}
        for cte in ast.find_all(exp.CTE):
            allowed |= {c.name for c in cte.this.find_all(exp.Column)}
        lower = {}
        for a in allowed:
            lower.setdefault(a.lower(), a)
        for c in ast.find_all(exp.Column):
            n = c.name
            if n and n not in allowed and n.lower() in lower:
                raise SqlError(f"[UNRESOLVED_COLUMN] A column with name `{n}` cannot be resolved "
                               f"(spark.sql.caseSensitive=true). Did you mean `{lower[n.lower()]}`?")

    def _query(self, ast: exp.Expression, reads: set) -> pa.Table:
        con = self._connect()
        known = set(self._tables())
        if self._case_sensitive():
            self._check_case(ast, known)
        k = 0
        for t in list(ast.find_all(exp.Table)):
            if t.catalog and t.name.lower() in META_TABLES and f"{t.catalog}.{t.db}" in known:
                base = f"{t.catalog}.{t.db}"
                table = self.catalog.load_table(base)
                data = getattr(table.inspect, t.name.lower())()
                reads.add(base)
            elif t.args.get("version") is not None:
                base = self._qualify(t)
                table = self._load(base)
                ver = t.args["version"]
                sid = self._snapshot_id(table, ver.expression, ver.this)
                data = table.scan(snapshot_id=sid).to_arrow()
                reads.add(base)
            else:
                if t.db or self.current_db:
                    name = self._qualify(t)
                    if name in known:
                        reads.add(name)
                continue
            alias = t.alias
            k += 1
            con.register(f"__tt{k}", data)
            new = exp.to_table(f"__tt{k}")
            if alias:
                new.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))
            t.replace(new)
        try:
            return con.execute(ast.sql(dialect="duckdb")).to_arrow_table()
        except duckdb.Error as e:
            raise SqlError(str(e).split("\n\nLINE")[0]) from None

    # ---- dispatch
    def _one(self, stmt: str, reads: set) -> str:
        s = re.sub(r"\s+", " ", stmt).strip()
        m = re.fullmatch(r"(?i)SET", s)
        if m:
            return format_table(pa.table({"key": list(self.conf), "value": [str(v) for v in self.conf.values()]}))
        m = re.fullmatch(r"(?i)SET ([\w.\-]+)", s)
        if m:
            return f"{m.group(1)}\t{self.conf.get(m.group(1), '<undefined>')}"
        m = re.fullmatch(r"(?i)SET ([\w.\-]+) ?= ?(.*)", s)
        if m:
            self.conf[m.group(1)] = m.group(2).strip().strip("'\"")
            return f"{m.group(1)}\t{self.conf[m.group(1)]}"
        if re.fullmatch(r"(?i)RESET", s):
            self.conf = dict(DEFAULT_CONF)
            return "OK"
        m = re.fullmatch(r"(?i)USE (?:NAMESPACE |DATABASE |SCHEMA )?(\w+)", s)
        if m:
            if (m.group(1),) not in [tuple(n) for n in self.catalog.list_namespaces()]:
                raise SqlError(f"Namespace '{m.group(1)}' not found")
            self.current_db = m.group(1)
            return "OK"
        m = re.fullmatch(r"(?i)SHOW (?:DATABASES|NAMESPACES|SCHEMAS)", s)
        if m:
            return format_table(pa.table({"namespace": [".".join(n) for n in self.catalog.list_namespaces()]}))
        m = re.fullmatch(r"(?i)SHOW TABLES(?: (?:IN|FROM) (\w+))?", s)
        if m:
            ns = m.group(1) or self.current_db
            names = [n for n in self._tables() if ns is None or n.split(".")[0] == ns]
            return format_table(pa.table({"namespace": [n.split(".")[0] for n in names],
                                          "tableName": [n.split(".")[1] for n in names]}))
        m = re.fullmatch(r"(?i)SHOW TBLPROPERTIES ([\w.]+)", s)
        if m:
            name = self._qualify(exp.to_table(m.group(1)))
            table = self._load(name)
            reads.add(name)
            props = table.properties
            return format_table(pa.table({"key": list(props), "value": list(props.values())}))
        m = re.fullmatch(r"(?i)(?:DESCRIBE|DESC)(?: TABLE)?( EXTENDED| FORMATTED)? ([\w.]+)", s)
        if m or re.fullmatch(r"(?i)SHOW CREATE TABLE ([\w.]+)", s):
            target = m.group(2) if m else re.fullmatch(r"(?i)SHOW CREATE TABLE ([\w.]+)", s).group(1)
            name = self._qualify(exp.to_table(target))
            table = self._load(name)
            reads.add(name)
            lines = [f"{f.name}\t{f.field_type}" for f in table.schema().fields]
            spec = [f"{f.transform}({table.schema().find_field(f.source_id).name})"
                    for f in table.spec().fields]
            lines += ["", "# Partitioning", ", ".join(spec) if spec else "Not partitioned"]
            if m is None or m.group(1):
                lines += ["", "# Detailed Table Information", f"Name\t{name}",
                          f"Current snapshot\t{table.metadata.current_snapshot_id}",
                          f"Properties\t{table.properties}"]
            return "\n".join(lines)
        m = re.fullmatch(r"(?i)ALTER TABLE ([\w.]+) CREATE (OR REPLACE )?(TAG|BRANCH) (IF NOT EXISTS )?(\w+)"
                         r"(?: AS OF VERSION (\d+))?(?: RETAIN .*)?", s)
        if m:
            name = self._qualify(exp.to_table(m.group(1)))
            table = self._load(name)
            ref = m.group(5)
            if ref in table.metadata.refs and not (m.group(2) or m.group(4)):
                raise SqlError(f"Ref '{ref}' already exists on {name}")
            if ref in table.metadata.refs and m.group(4):
                return "OK"
            sid = int(m.group(6)) if m.group(6) else table.metadata.current_snapshot_id
            if sid is None:
                raise SqlError(f"{name} has no snapshot to {m.group(3).lower()}")
            ms = table.manage_snapshots()
            (ms.create_tag if m.group(3).upper() == "TAG" else ms.create_branch)(sid, ref).commit()
            return "OK"
        m = re.fullmatch(r"(?i)ALTER TABLE ([\w.]+) ALTER COLUMN (\w+) (FIRST|AFTER (\w+))", s)
        if m:                                       # reorder a column (Iceberg Spark extension)
            name = self._qualify(exp.to_table(m.group(1)))
            table = self._load(name)
            col = self._col(table, m.group(2))
            with table.update_schema() as u:
                if m.group(3).upper() == "FIRST":
                    u.move_first(col)
                else:
                    u.move_after(col, self._col(table, m.group(4)))
            return "OK"
        m = re.fullmatch(r"(?i)ALTER TABLE ([\w.]+) DROP COLUMNS? (IF EXISTS )?\(?([\w, ]+?)\)?", s)
        if m:
            name = self._qualify(exp.to_table(m.group(1)))
            table = self._load(name)
            cols = [c.strip() for c in m.group(3).split(",") if c.strip()]
            have = {f.name for f in table.schema().fields}
            if not self._case_sensitive():
                low = {h.lower(): h for h in have}
                cols = [low.get(c.lower(), c) for c in cols]
            missing = [c for c in cols if c not in have]
            if missing and not m.group(2):
                raise SqlError(f"Cannot drop missing column(s) {missing} from {name}")
            cols = [c for c in cols if c in have]
            if cols:
                with table.update_schema() as u:
                    for c in cols:
                        u.delete_column(c)
            return "OK"
        if re.match(r"(?i)ALTER TABLE [\w.]+ (DROP|REPLACE) (TAG|BRANCH)", s):
            raise SqlError("Dropping or replacing tags and branches is not supported in this environment")
        m = re.fullmatch(r"(?i)ALTER TABLE ([\w.]+) SET TBLPROPERTIES\s*\((.*)\)", s)
        if m:
            name = self._qualify(exp.to_table(m.group(1)))
            table = self._load(name)
            props = dict(re.findall(r"""['"]([^'"]+)['"]\s*=\s*['"]([^'"]*)['"]""", m.group(2)))
            self._check_managed(table, props)
            if not props:
                raise SqlError("Expected TBLPROPERTIES ('key' = 'value', ...)")
            with table.transaction() as tx:
                tx.set_properties(**props)
            return "OK"
        m = re.fullmatch(r"(?i)ALTER TABLE ([\w.]+) UNSET TBLPROPERTIES (IF EXISTS )?\s*\((.*)\)", s)
        if m:
            name = self._qualify(exp.to_table(m.group(1)))
            table = self._load(name)
            keys = re.findall(r"""['"]([^'"]+)['"]""", m.group(3))
            self._check_managed(table, keys)
            keys = [k for k in keys if k in table.properties]     # missing keys are a no-op, as in Spark
            if keys:
                with table.transaction() as tx:
                    tx.remove_properties(*keys)
            return "OK"
        if re.match(r"(?i)CALL\b", s):
            return self._call(s)
        if re.match(r"(?i)CREATE (OR REPLACE )?(GLOBAL )?(TEMP |TEMPORARY )?VIEW\b", s) or \
                re.match(r"(?i)(ALTER|DROP) VIEW\b", s):
            raise SqlError("Views are not supported in this environment")
        if re.match(r"(?i)MERGE\b", s):
            raise SqlError("MERGE INTO is not supported in this environment; "
                           "use INSERT OVERWRITE, DELETE, UPDATE, or INSERT INTO")
        if re.match(r"(?i)(DROP|CREATE) (DATABASE|NAMESPACE|SCHEMA)\b", s):
            raise SqlError("Permission denied: creating or dropping namespaces is not allowed")

        try:
            ast = sqlglot.parse_one(stmt, read="spark")
        except sqlglot.errors.ParseError as e:
            raise SqlError(f"Syntax error: {str(e).splitlines()[0]}") from None

        if isinstance(ast, exp.Query):
            return show(self._query(ast, reads))
        if isinstance(ast, exp.Insert):
            return self._insert(ast, reads)
        if isinstance(ast, exp.Delete):
            return self._delete(ast, reads)
        if isinstance(ast, exp.Update):
            return self._update(ast, reads)
        if isinstance(ast, exp.Alter):
            return self._alter(ast)
        if isinstance(ast, exp.Create):
            return self._create(ast, reads)
        if isinstance(ast, exp.Drop):
            return self._drop(ast)
        raise SqlError(f"Unsupported statement: {s[:60]}")

    # ---- Iceberg procedures
    def _call(self, s: str) -> str:
        m = re.fullmatch(r"(?i)CALL (?:\w+\.)?system\.(\w+)\s*\((.*)\)", s)
        if not m:
            raise SqlError("Expected CALL [catalog.]system.<procedure>(...)")
        proc, raw = m.group(1).lower(), m.group(2)
        pos, named, raw_named, raw_pos = [], {}, {}, []
        for part in split_args(raw):
            kv = re.fullmatch(r"(?s)(\w+)\s*=>\s*(.+)", part)
            val = (kv.group(2) if kv else part).strip()
            check_constant_arg(val)
            if kv:
                raw_named[kv.group(1).lower()] = val
                named[kv.group(1).lower()] = val.strip("'\"")
            else:
                raw_pos.append(val)
                pos.append(val.strip("'\""))
        if proc == "expire_snapshots":
            return self._expire(pos, named, raw_pos, raw_named)
        if proc == "remove_orphan_files":
            return self._remove_orphans(pos, named, raw_pos, raw_named)
        if proc == "add_files":
            return self._add_files(pos, named)
        if proc == "snapshot":
            return self._snapshot_proc(pos, named)
        if proc not in ("rollback_to_snapshot", "set_current_snapshot"):
            raise SqlError(f"Procedure system.{proc} is not available in this environment (available: "
                           "rollback_to_snapshot, set_current_snapshot, expire_snapshots, remove_orphan_files, "
                           "add_files, snapshot)")
        tbl = named.get("table", pos[0] if pos else None)
        sid = named.get("snapshot_id", pos[1] if len(pos) > 1 else None)
        if tbl is None or sid is None:
            raise SqlError(f"system.{proc} requires (table, snapshot_id)")
        name = self._qualify(exp.to_table(tbl))
        table = self._load(name)
        try:
            sid = int(sid)
        except ValueError:
            raise SqlError(f"snapshot_id must be a number, got {sid!r}") from None
        if table.metadata.snapshot_by_id(sid) is None:
            raise SqlError(f"Cannot find snapshot {sid} for {name}")
        current = table.metadata.current_snapshot_id
        if proc == "rollback_to_snapshot":
            ancestors, cur = set(), current
            while cur is not None:                  # the chain ends where history was expired
                ancestors.add(cur)
                snap = table.metadata.snapshot_by_id(cur)
                cur = snap.parent_snapshot_id if snap is not None else None
            if sid not in ancestors:
                raise SqlError(f"Cannot roll back to snapshot {sid}: not an ancestor of the current "
                               "snapshot (use set_current_snapshot)")
        from pyiceberg.table.refs import SnapshotRefType
        ms = table.manage_snapshots()
        upd, req = ms._transaction._set_ref_snapshot(snapshot_id=sid, ref_name="main",
                                                     type=SnapshotRefType.BRANCH)
        ms._updates += upd
        ms._requirements += req
        ms.commit()
        return format_table(pa.table({"previous_snapshot_id": [current], "current_snapshot_id": [sid]}))

    def _expire(self, pos, named, raw_pos, raw_named) -> str:
        from .metadata import expire_snapshots
        import time
        order = ["table", "older_than", "retain_last"]
        args = {k: v for k, v in zip(order, pos)}
        raw = {k: v for k, v in zip(order, raw_pos)}
        args.update(named); raw.update(raw_named)
        unknown = set(args) - {"table", "older_than", "retain_last", "snapshot_ids",
                               "max_concurrent_deletes", "stream_results", "clean_expired_metadata"}
        if unknown:
            raise SqlError(f"Unknown argument(s) for system.expire_snapshots: {sorted(unknown)}")
        if "table" not in args:
            raise SqlError("system.expire_snapshots requires table")
        name = self._qualify(exp.to_table(args["table"]))
        table = self._load(name)
        self._require_gc(table, "expire snapshots")
        md = table.metadata
        try:
            retain = int(args.get("retain_last", 1))
        except ValueError:
            raise SqlError(f"retain_last must be an integer, got {args['retain_last']!r}") from None
        if retain < 1:
            raise SqlError("retain_last must be at least 1")
        ids = []
        if "snapshot_ids" in raw:
            ids = [int(x) for x in re.findall(r"-?\d+", raw["snapshot_ids"])]
        if "older_than" in raw:
            cutoff = eval_timestamp_ms(raw["older_than"], self._tz())
        elif ids:
            cutoff = None
        else:
            cutoff = int(time.time() * 1000) - 5 * 24 * 3600 * 1000     # Iceberg's default
        protected = {r.snapshot_id for r in md.refs.values()}
        cur, kept = md.current_snapshot_id, 0
        while cur is not None and kept < retain:
            protected.add(cur); kept += 1
            snap = md.snapshot_by_id(cur)
            cur = snap.parent_snapshot_id if snap else None
        for sid in ids:
            if md.snapshot_by_id(sid) is None:
                raise SqlError(f"Cannot find snapshot {sid} for {name}")
            if sid == md.current_snapshot_id:
                raise SqlError(f"Cannot expire {sid}: it is the current snapshot of {name}")
            refs = [r for r, ref in md.refs.items() if ref.snapshot_id == sid]
            if refs:
                raise SqlError(f"Cannot expire {sid}: still referenced by refs {refs}")
        expire = set(ids)
        if cutoff is not None:
            expire |= {s.snapshot_id for s in md.snapshots
                       if s.timestamp_ms < cutoff and s.snapshot_id not in protected}
        counts = expire_snapshots(self.catalog, table, expire)
        return format_table(pa.table({
            "deleted_data_files_count": [counts["deleted_data_files_count"]],
            "deleted_position_delete_files_count": [0],
            "deleted_equality_delete_files_count": [0],
            "deleted_manifest_files_count": [0],
            "deleted_manifest_lists_count": [counts["deleted_manifest_lists_count"]],
            "deleted_statistics_files_count": [0]}))

    @staticmethod
    def _check_managed(table, keys) -> None:
        managed = [k.strip() for k in str(table.properties.get("platform.managed-properties", "")).split(",") if k.strip()]
        hit = [k for k in keys if k in managed or k == "platform.managed-properties"]
        if hit:
            raise SqlError(f"Permission denied: {hit} on {_name(table)} are managed by the data platform team")

    @staticmethod
    def _require_gc(table, what: str) -> None:
        if str(table.properties.get("gc.enabled", "true")).lower() == "false":
            raise SqlError(f"Cannot {what}: GC is disabled (deleting files may corrupt other tables)")

    def _snapshot_proc(self, pos, named) -> str:
        """Iceberg's snapshot procedure: a new Iceberg table over the source table's current
        data files, without copying them. The source keeps owning the files, so the new
        table gets gc.enabled=false: deleting files from it could corrupt the source."""
        order = ["source_table", "table", "location", "properties"]
        args = {k: v for k, v in zip(order, pos)}
        args.update(named)
        if "source_table" not in args or "table" not in args:
            raise SqlError("system.snapshot requires source_table and table")
        if "location" in args or "properties" in args:
            raise SqlError("location and properties are not supported for system.snapshot in this environment")
        src = self._load(self._qualify(exp.to_table(args["source_table"])))
        name = self._qualify(exp.to_table(args["table"]))
        if name in self._tables():
            raise SqlError(f"Table {name} already exists")
        files = src.inspect.files().column("file_path").to_pylist()
        t = self.catalog.create_table(name, schema=src.schema(), properties={"gc.enabled": "false",
                                                                          "snapshot.source": _name(src)})
        if files:
            try:
                t.add_files(files, check_duplicate_files=False)
            except NotImplementedError as e:          # files written by Iceberg carry field ids
                self.catalog.drop_table(name)
                raise SqlError(f"Cannot snapshot {_name(src)}: {e}") from None
        return format_table(pa.table({"imported_files_count": [len(files)]}))

    def _add_files(self, pos, named) -> str:
        """Iceberg's add_files for a directory of Parquet files: source_table => '`parquet`.`<dir>`'
        (absolute, or relative to the warehouse). The files are registered in place, not copied.
        check_duplicate_files (default true) refuses files the table already references."""
        import os
        order = ["table", "source_table", "partition_filter", "check_duplicate_files"]
        args = {k: v for k, v in zip(order, pos)}
        args.update(named)
        unknown = set(args) - set(order) - {"parallelism"}
        if unknown:
            raise SqlError(f"Unknown argument(s) for system.add_files: {sorted(unknown)}")
        if "table" not in args or "source_table" not in args:
            raise SqlError("system.add_files requires table and source_table")
        if "partition_filter" in args:
            raise SqlError("partition_filter is not supported in this environment")
        m = re.fullmatch(r"\s*`?parquet`?\s*\.\s*`?(.+?)`?\s*", args["source_table"])
        if not m:
            raise SqlError("source_table must be a file source like '`parquet`.`<directory>`' in this environment")
        root = os.path.realpath(str(self.catalog.properties.get("warehouse", "")).removeprefix("file://"))
        d = m.group(1).removeprefix("file://").removeprefix("file:")
        d = os.path.realpath(d if os.path.isabs(d) else os.path.join(root, d))
        if not d.startswith(root):
            raise SqlError("source_table must be inside the catalog warehouse in this environment")
        if not os.path.isdir(d):
            raise SqlError(f"Path does not exist: {d}")
        files = sorted("file://" + os.path.join(dp, f) for dp, _, fs in os.walk(d) for f in fs
                       if f.endswith(".parquet") and not f.startswith((".", "_")))
        if not files:
            raise SqlError(f"No Parquet files found under {d}")
        name = self._qualify(exp.to_table(args["table"]))
        table = self._load(name)
        check = str(args.get("check_duplicate_files", "true")).lower() != "false"
        if check:
            have = set(table.inspect.files().column("file_path").to_pylist())
            dup = [f for f in files if f in have]
            if dup:
                raise SqlError("Cannot complete import because data files to be imported already exist "
                               f"within the target table: {', '.join(dup[:5])}"
                               + (f" (and {len(dup) - 5} more)" if len(dup) > 5 else "")
                               + ". This is disabled by default as Iceberg is not designed for multiple "
                                 "references to the same file within the same table. If you are sure, you "
                                 "may set 'check_duplicate_files' to false to force the import.")
        try:
            table.add_files(files, check_duplicate_files=False)
        except (ValueError, OSError) as e:
            raise SqlError(f"Cannot add files to {name}: {e}") from None
        return format_table(pa.table({"added_files_count": [len(files)], "changed_partition_count": [0]}))

    def _remove_orphans(self, pos, named, raw_pos, raw_named) -> str:
        """Iceberg's remove_orphan_files: delete files under the table location that no
        metadata references, last modified before older_than (default: 3 days ago; the
        procedure refuses windows shorter than 24 hours)."""
        import os
        import time
        from .metadata import _local, orphan_files
        order = ["table", "older_than", "location", "dry_run"]
        args = {k: v for k, v in zip(order, pos)}
        raw = {k: v for k, v in zip(order, raw_pos)}
        args.update(named); raw.update(raw_named)
        unknown = set(args) - set(order) - {"max_concurrent_deletes", "equal_schemes", "equal_authorities",
                                            "prefix_mismatch_mode", "file_list_view", "stream_results"}
        if unknown:
            raise SqlError(f"Unknown argument(s) for system.remove_orphan_files: {sorted(unknown)}")
        if "table" not in args:
            raise SqlError("system.remove_orphan_files requires table")
        name = self._qualify(exp.to_table(args["table"]))
        table = self._load(name)
        self._require_gc(table, "delete orphan files")
        cutoff = eval_timestamp_ms(raw["older_than"], self._tz()) if "older_than" in raw else \
            int(time.time() * 1000) - 3 * 24 * 3600 * 1000            # Iceberg's default
        if int(time.time() * 1000) - cutoff < 24 * 3600 * 1000:      # Iceberg's procedure check (even for dry runs)
            raise SqlError("Cannot remove orphan files with an interval less than 24 hours. Executing this "
                           "procedure with a short interval may corrupt the table if other operations are "
                           "happening at the same time. If you are absolutely confident that no concurrent "
                           "operations will be affected by removing orphan files with such a short interval, "
                           "you can use the Action API to remove orphan files with an arbitrary interval.")
        location = args.get("location")
        root = _local(self.catalog.properties.get("warehouse", ""))
        if location is not None:
            loc = os.path.realpath(_local(location))
            if not root or not loc.startswith(os.path.realpath(root)):
                raise SqlError("location must be inside the catalog warehouse in this environment")
        dry = str(args.get("dry_run", "false")).lower() == "true"
        files = orphan_files(table, cutoff, location)
        if not dry:
            for f in files:
                os.remove(f)
        return format_table(pa.table({"orphan_file_location": [f"file:{f}" for f in files]})) \
            if files else "orphan_file_location\n(0 rows)"

    # ---- writes
    def _insert(self, ast: exp.Insert, reads: set) -> str:
        target = ast.this
        cols = None
        if isinstance(target, exp.Schema):
            cols = [c.name for c in target.expressions]
            target = target.this
        name = self._qualify(target)
        table = self._load(name)
        tcols = [f.name for f in table.schema().fields]
        if cols is not None:
            cols = [self._col(table, c) for c in cols]

        parts = {}
        part = target.args.get("partition")
        if not isinstance(part, exp.Partition):
            part = ast.args.get("partition") if isinstance(ast.args.get("partition"), exp.Partition) else None
        if part is not None:
            pcols = {table.schema().find_field(f.source_id).name for f in table.spec().fields
                     if isinstance(f.transform, IdentityTransform)}
            for e in part.expressions:
                if not isinstance(e, exp.EQ):
                    raise SqlError("Dynamic partition columns in PARTITION (...) are not supported; "
                                   "give a value, e.g. PARTITION (month = 3)")
                c = e.this.name
                if c not in pcols and not self._case_sensitive():
                    c = next((p for p in pcols if p.lower() == c.lower()), c)
                if c not in pcols:
                    raise SqlError(f"PARTITION clause cannot contain the non-partition column: {c}")
                parts[c] = _literal(e.expression)

        src = ast.expression
        if isinstance(src, exp.Values):
            src = exp.select("*").from_(exp.Subquery(this=src))
        data = self._query(src, reads)

        expected = cols if cols is not None else [c for c in tcols if c not in parts]
        if data.num_columns != len(expected):
            kind = "too many" if data.num_columns > len(expected) else "not enough"
            raise SqlError(f"Cannot write to '{name}', {kind} data columns:\n"
                           f"Table columns: {', '.join(expected)}\n"
                           f"Data columns: {', '.join(data.column_names)}")
        data = data.rename_columns(expected)
        n = data.num_rows
        arrays = []
        for c in tcols:
            if c in parts:
                arrays.append(pa.array([parts[c]] * n))
            elif c in expected:
                arrays.append(data[c])
            else:
                arrays.append(pa.nulls(n))
        df = _cast(self._spark_timestamps(pa.table(arrays, names=tcols), table), table)

        if not ast.args.get("overwrite"):
            if n:
                table.append(df)
            return f"OK ({n} rows inserted)"

        if parts:
            flt = E.And(*[E.EqualTo(c, v) for c, v in parts.items()]) if len(parts) > 1 \
                else E.EqualTo(*next(iter(parts.items())))
            table.overwrite(df, overwrite_filter=flt)
            return f"OK ({n} rows written)"

        mode = str(self.conf.get(OVERWRITE_MODE, "static")).lower()
        if mode not in ("static", "dynamic"):
            raise SqlError(f"Invalid value for {OVERWRITE_MODE}: {mode} (expected static or dynamic)")
        spec = table.spec().fields
        if mode == "static" or not spec:
            table.overwrite(df)
            return f"OK ({n} rows written)"
        if not all(isinstance(f.transform, IdentityTransform) for f in spec):
            raise SqlError("Dynamic overwrite on non-identity partition transforms is not supported "
                           "in this environment")
        pnames = [table.schema().find_field(f.source_id).name for f in spec]
        values = {tuple(r[c] for c in pnames) for r in df.select(pnames).to_pylist()}
        if not values:
            return "OK (0 rows written)"
        clauses = []
        for v in sorted(values, key=str):
            eqs = [E.IsNull(c) if x is None else E.EqualTo(c, x) for c, x in zip(pnames, v)]
            clauses.append(eqs[0] if len(eqs) == 1 else E.And(*eqs))
        flt = clauses[0] if len(clauses) == 1 else E.Or(*clauses)
        table.overwrite(df, overwrite_filter=flt)
        return f"OK ({n} rows written)"

    def _rewrite(self, table, select_sql: str) -> pa.Table:
        con = self._connect()
        try:
            return con.execute(select_sql).to_arrow_table()
        except duckdb.Error as e:
            raise SqlError(str(e).split("\n\nLINE")[0]) from None

    def _delete(self, ast: exp.Delete, reads: set) -> str:
        name = self._qualify(ast.this)
        table = self._load(name)
        where = ast.args.get("where")
        qn = f'"{name.split(".")[0]}"."{name.split(".")[1]}"'
        total = table.scan().to_arrow().num_rows
        if where is None:
            keep = table.scan().to_arrow().slice(0, 0)
        else:
            self._collect_reads(where, reads)
            cond = where.this.sql(dialect="duckdb")
            keep = self._rewrite(table, f"SELECT * FROM {qn} WHERE ({cond}) IS NOT TRUE")
        n = total - keep.num_rows
        if n:
            table.overwrite(_cast(keep, table))
        return f"OK ({n} rows deleted)"

    def _update(self, ast: exp.Update, reads: set) -> str:
        name = self._qualify(ast.this)
        table = self._load(name)
        tcols = [f.name for f in table.schema().fields]
        sets = {}
        for a in ast.expressions:
            c = a.this.name
            if c not in tcols:
                raise SqlError(f"Cannot resolve column '{c}' in {name}")
            sets[c] = a.expression.sql(dialect="duckdb")
        where = ast.args.get("where")
        cond = where.this.sql(dialect="duckdb") if where is not None else "TRUE"
        if where is not None:
            self._collect_reads(where, reads)
        qn = f'"{name.split(".")[0]}"."{name.split(".")[1]}"'
        sel = ", ".join(
            f'CASE WHEN ({cond}) IS TRUE THEN ({sets[c]}) ELSE "{c}" END AS "{c}"' if c in sets else f'"{c}"'
            for c in tcols)
        new = self._rewrite(table, f"SELECT {sel} FROM {qn}")
        n = self._rewrite(table, f"SELECT COUNT(*) AS n FROM {qn} WHERE ({cond}) IS TRUE")["n"][0].as_py()
        if n:
            table.overwrite(_cast(new, table))
        return f"OK ({n} rows updated)"

    def _collect_reads(self, e: exp.Expression, reads: set) -> None:
        for t in e.find_all(exp.Table):
            try:
                reads.add(self._qualify(t))
            except SqlError:
                pass

    def _alter(self, ast: exp.Alter) -> str:
        try:
            return self._alter_inner(ast)
        except ValueError as e:     # PyIceberg schema validation, reported Spark-style
            msg = str(e)
            m = re.search(r"multiple fields for name (\w+)", msg)
            if m:
                raise SqlError(f"Cannot alter table: column '{m.group(1)}' already exists") from None
            raise SqlError(f"Cannot alter table: {msg}") from None

    def _alter_inner(self, ast: exp.Alter) -> str:
        name = self._qualify(ast.this)
        table = self._load(name)
        for a in ast.args.get("actions") or []:
            if isinstance(a, exp.RenameColumn):
                old, new = self._col(table, a.this.name), a.args["to"].name
                self._check_new_column(table, new, renaming=old)
                with table.update_schema() as u:
                    u.rename_column(old, new)
            elif isinstance(a, (exp.ColumnDef, exp.Schema)):
                defs = [a] if isinstance(a, exp.ColumnDef) else a.expressions
                for cd in defs:
                    self._check_new_column(table, cd.name)
                for cd in defs:              # one commit per column, as positions refer to earlier ones
                    pos = cd.args.get("position")
                    after = self._col(table, pos.this.name) if pos is not None and pos.this is not None else None
                    with table.update_schema() as u:
                        u.add_column(cd.name, iceberg_type(cd.args["kind"], self._ntz()))
                        if pos is not None and str(pos.args.get("position")).upper() == "FIRST":
                            u.move_first(cd.name)
                        elif after is not None:
                            u.move_after(cd.name, after)
                    table = self._load(name)
            elif isinstance(a, exp.Drop) and str(a.args.get("kind", "")).upper() == "COLUMN":
                cols = [self._col(table, c.name) for c in a.args.get("tables") or []]
                with table.update_schema() as u:
                    for c in cols:
                        u.delete_column(c)
            elif isinstance(a, exp.AlterColumn) and a.args.get("dtype") is not None:
                c = self._col(table, a.this.name)
                with table.update_schema() as u:
                    u.update_column(c, field_type=iceberg_type(a.args["dtype"], self._ntz()))
            elif isinstance(a, exp.AlterRename):
                new = a.this
                new_name = f"{new.db or name.split('.')[0]}.{new.name}"
                self.catalog.rename_table(name, new_name)
                name = new_name
                table = self._load(name)
            else:
                raise SqlError(f"Unsupported ALTER TABLE action: {a.sql(dialect='spark')[:60]}")
        return "OK"

    def _check_new_column(self, table, new: str, renaming: str | None = None) -> None:
        names = [f.name for f in table.schema().fields if f.name != renaming]
        clash = [n for n in names if n == new or (not self._case_sensitive() and n.lower() == new.lower())]
        if renaming is not None and not clash and renaming.lower() == new.lower() and not self._case_sensitive():
            clash = [renaming]                      # Spark: a case-only rename collides with itself
        if clash:
            verb = "rename column" if renaming is not None else "add column"
            raise SqlError(f"[FIELDS_ALREADY_EXISTS] Cannot {verb}, because `{new}` already exists in "
                           f"{_name(table)} (column names are case-insensitive unless "
                           f"spark.sql.caseSensitive=true)")

    def _create(self, ast: exp.Create, reads: set) -> str:
        if str(ast.args.get("kind", "")).upper() != "TABLE":
            raise SqlError(f"Unsupported CREATE {ast.args.get('kind')}")
        target = ast.this
        schema_cols = None
        if isinstance(target, exp.Schema):
            schema_cols = target.expressions
            target = target.this
        name = self._qualify(target)
        ns = name.split(".")[0]
        if (ns,) not in [tuple(n) for n in self.catalog.list_namespaces()]:
            raise SqlError(f"Namespace '{ns}' not found")
        if name in self._tables():
            if ast.args.get("exists"):
                return "OK"
            raise SqlError(f"Table {name} already exists")
        if ast.expression is not None:
            data = self._query(ast.expression, reads)
            table = self.catalog.create_table(name, schema=data.schema)
            if data.num_rows:
                table.append(data)
            return f"OK ({data.num_rows} rows)"
        if not schema_cols:
            raise SqlError("CREATE TABLE needs a column list or AS SELECT")
        seen = {}
        for cd in schema_cols:
            k = cd.name if self._case_sensitive() else cd.name.lower()
            if k in seen:
                raise SqlError(f"[COLUMN_ALREADY_EXISTS] The column `{cd.name}` already exists")
            seen[k] = cd.name
        fields = [T.NestedField(i + 1, cd.name, iceberg_type(cd.args["kind"], self._ntz()), required=False)
                  for i, cd in enumerate(schema_cols)]
        from pyiceberg.schema import Schema
        table = self.catalog.create_table(name, schema=Schema(*fields))
        props = ast.args.get("properties")
        part = props.find(exp.PartitionedByProperty) if props is not None else None
        if part is not None:
            with table.update_spec() as u:
                for c in part.this.expressions:
                    if not isinstance(c, (exp.Column, exp.Identifier)):
                        raise SqlError("Only identity partitioning is supported in CREATE TABLE")
                    u.add_identity(c.name)
        return "OK"

    def _drop(self, ast: exp.Drop) -> str:
        if str(ast.args.get("kind", "")).upper() != "TABLE":
            raise SqlError(f"Unsupported DROP {ast.args.get('kind')}")
        for t in ast.args.get("tables") or [ast.this]:
            name = self._qualify(t)
            if name not in self._tables():
                if ast.args.get("exists"):
                    continue
                raise SqlError(f"Table or view not found: {name}")
            self.catalog.drop_table(name)
        return "OK"
