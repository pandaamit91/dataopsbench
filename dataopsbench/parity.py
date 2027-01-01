"""Parity check: run the same SQL cases on real Spark + Iceberg and on DataOpsBench's engine.

    python -m dataopsbench.parity --engine ours  --out runs/parity_ours.json
    python -m dataopsbench.parity --engine spark --out runs/parity_spark.json   # in Dockerfile.spark
    python -m dataopsbench.parity --compare runs/parity_spark.json runs/parity_ours.json

Each case is a function of an adapter `e`. It records labelled observations with
e.q(label, sql): the rows of a query, or "ok"/"err" with the message for any statement.
Error messages are kept so a reader can check that the *kind* of failure matches.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import traceback
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

TWO_DAYS = 2 * 24 * 3600


def now_lit(ago_s: float = 0) -> str:
    """A literal for now (UTC sessions): procedure arguments must be constants in Spark."""
    import datetime as dt
    t = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=ago_s)
    return "TIMESTAMP '" + t.strftime("%Y-%m-%d %H:%M:%S.%f") + "'"


def _cell(v):
    if v is None:
        return None
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, (int, str, bool)):
        return v
    return str(v)


def _msg(ex: Exception) -> str:
    """The error's own message (for Py4J errors, the Java exception line, not its stack)."""
    text = str(ex)
    lines = [l for l in text.splitlines() if l.strip() and not l.strip().startswith("at ")]
    return f"{type(ex).__name__}: " + " ".join(" ".join(lines).split())[:500]


# ------------------------------------------------------------------ adapters
class Adapter:
    name = "?"

    def __init__(self, root: Path):
        self.root = root
        self.obs: dict[str, dict] = {}
        self.case = ""

    def q(self, label: str, sql: str, rows: bool | None = None):
        key = f"{self.case}/{label}"
        try:
            out = self._run(sql, rows)
            self.obs[key] = {"sql": sql, "status": "ok", **({"rows": out} if out is not None else {})}
        except Exception as ex:                  # noqa: BLE001 - every failure is an observation
            self.obs[key] = {"sql": sql, "status": "err", "msg": _msg(ex)}
        return self.obs[key]

    def note(self, label: str, value):
        self.obs[f"{self.case}/{label}"] = {"status": "ok", "rows": value}

    def snaps(self, t: str) -> list[int]:
        return [int(r[0]) for r in self._run(f"SELECT snapshot_id FROM {t}.snapshots ORDER BY committed_at", True)]

    def plain_parquet(self, sub: str, n: int = 3) -> str:
        """A directory with one plain (Hive-written, no field ids) Parquet file; returns its path."""
        d = self.warehouse / "imports" / sub
        d.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"id": pa.array(range(n), pa.int32()),
                                 "v": pa.array([f"r{i}" for i in range(n)])}), d / "part-0.parquet")
        return str(d)

    def plant_orphan(self, t: str, age_s: int) -> str:
        d = Path(self.table_location(t)) / "data"
        d.mkdir(parents=True, exist_ok=True)
        f = d / f"planted-{age_s}.parquet"
        pq.write_table(pa.table({"x": [1]}), f)
        old = time.time() - age_s
        os.utime(f, (old, old))
        return f.name


class Ours(Adapter):
    name = "ours"

    def begin(self, case: str):
        from pyiceberg.catalog.sql import SqlCatalog
        from .sqlengine import SqlSession
        self.case = case
        d = self.root / case
        shutil.rmtree(d, ignore_errors=True)
        (d / "warehouse").mkdir(parents=True)
        self.warehouse = d / "warehouse"
        self.cat = SqlCatalog("p", uri=f"sqlite:///{d / 'cat.db'}", warehouse=f"file://{self.warehouse}")
        self.cat.create_namespace("ns")
        self.s = SqlSession(self.cat)

    def _run(self, sql, rows):
        from .sqlengine import split_statements
        import sqlglot
        from sqlglot import exp
        stmt = sql.strip().rstrip(";")
        is_query = rows if rows is not None else isinstance(sqlglot.parse_one(stmt, read="spark"), exp.Query) \
            if not stmt.upper().startswith(("CALL", "SET", "ALTER", "DESC", "SHOW")) else False
        if is_query:
            t = self.s.query_arrow(stmt)
            return [[_cell(v) for v in r.values()] for r in t.to_pylist()]
        assert len(split_statements(stmt)) == 1
        out = self.s.execute(stmt)
        return [out.splitlines()[:6]] if stmt.upper().startswith(("CALL", "SHOW", "DESC")) else None

    def table_location(self, t):
        return self.cat.load_table(t).location().removeprefix("file://")

    def snapshot_table(self, src, target):
        self.q("snapshot", f"CALL system.snapshot(source_table => '{src}', table => '{target}')")

    def hive_source(self, n: int = 3) -> str:
        """Our engine's stand-in for a Hive table: plain Parquet registered in namespace hive."""
        from pyiceberg.schema import Schema
        from pyiceberg import types as T
        if ("hive",) not in [tuple(x) for x in self.cat.list_namespaces()]:
            self.cat.create_namespace("hive")
        t = self.cat.create_table("hive.src", schema=Schema(T.NestedField(1, "id", T.IntegerType(), required=False),
                                                           T.NestedField(2, "v", T.StringType(), required=False)))
        d = self.plain_parquet("hive_src", n)
        t.add_files([f"file://{d}/part-0.parquet"])
        return "hive.src"


class Spark(Adapter):
    name = "spark"

    def __init__(self, root: Path):
        super().__init__(root)
        from pyspark.sql import SparkSession
        self.warehouse = root / "spark-wh"
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True)
        self.spark = (SparkSession.builder.master("local[2]").appName("parity")
                      .config("spark.sql.extensions",
                              "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                      .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
                      .config("spark.sql.catalog.local.type", "hadoop")
                      .config("spark.sql.catalog.local.warehouse", str(self.warehouse))
                      .config("spark.sql.catalog.local.cache-enabled", "false")
                      .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
                      .config("spark.sql.catalog.spark_catalog.type", "hadoop")
                      .config("spark.sql.catalog.spark_catalog.warehouse", str(root / "session-wh"))
                      .config("spark.sql.warehouse.dir", str(root / "hive-wh"))
                      .config("spark.sql.defaultCatalog", "local")
                      .config("spark.sql.session.timeZone", "UTC")
                      .config("spark.ui.enabled", "false")
                      .getOrCreate())
        self.spark.sparkContext.setLogLevel("ERROR")

    RESET = {"spark.sql.session.timeZone": "UTC", "spark.sql.sources.partitionOverwriteMode": "static",
             "spark.sql.caseSensitive": "false", "spark.sql.timestampType": "TIMESTAMP_LTZ"}

    def begin(self, case: str):
        self.case = case
        for k, v in self.RESET.items():
            self.spark.conf.set(k, v)
        # the Hadoop catalog is plain directories (and its cache is off): reset the namespace on disk
        shutil.rmtree(self.warehouse / "ns", ignore_errors=True)
        self._setup("CREATE NAMESPACE IF NOT EXISTS local.ns")
        shutil.rmtree(self.warehouse / "imports", ignore_errors=True)

    def _setup(self, sql):
        try:
            self.spark.sql(sql)
        except Exception as ex:                  # noqa: BLE001
            self.obs[f"{self.case}/__setup__/{sql[:40]}"] = {"status": "err", "msg": _msg(ex)}

    def _run(self, sql, rows):
        df = self.spark.sql(sql.strip().rstrip(";"))
        u = sql.strip().upper()
        if rows or (rows is None and u.startswith(("SELECT", "WITH"))):
            return [[_cell(v) for v in r] for r in df.collect()]
        if u.startswith(("CALL", "SHOW", "DESC")):
            return [[" ".join(str(x) for x in r) for r in df.collect()][:6]]
        return None

    def table_location(self, t):
        return str(self.warehouse / t.replace(".", "/"))

    def snapshot_table(self, src, target):
        # the procedure resolves the source in the current catalog: run it from the session catalog
        self.spark.sql("USE spark_catalog")
        try:
            self.q("snapshot", f"CALL local.system.snapshot(source_table => '{src.split('.', 1)[1]}', "
                               f"table => 'local.{target}')")
        finally:
            self.spark.sql("USE local")

    def hive_source(self, n: int = 3) -> str:
        self.spark.sql("DROP TABLE IF EXISTS spark_catalog.default.src")
        self.spark.sql("CREATE TABLE spark_catalog.default.src (id INT, v STRING) USING parquet")
        vals = ", ".join(f"({i}, 'r{i}')" for i in range(n))
        self.spark.sql(f"INSERT INTO spark_catalog.default.src VALUES {vals}")
        return "spark_catalog.default.src"


# ------------------------------------------------------------------ cases
CASES = []


def case(f):
    CASES.append(f)
    return f


def _orders(e, t="ns.t"):
    e.q("create", f"CREATE TABLE {t} (id INT, amount DOUBLE, day STRING) USING iceberg PARTITIONED BY (day)")
    e.q("seed", f"INSERT INTO {t} VALUES (1, 1.0, '2026-10-01'), (2, 2.0, '2026-10-02'), (3, 3.0, '2026-10-03')")


@case
def overwrite_static(e):
    _orders(e)
    e.q("overwrite", "INSERT OVERWRITE ns.t SELECT 9, 9.0, '2026-10-02'")
    e.q("rows", "SELECT id, day FROM ns.t ORDER BY id")


@case
def overwrite_dynamic(e):
    _orders(e)
    e.q("set", "SET spark.sql.sources.partitionOverwriteMode=dynamic")
    e.q("overwrite", "INSERT OVERWRITE ns.t SELECT 9, 9.0, '2026-10-02'")
    e.q("rows", "SELECT id, day FROM ns.t ORDER BY id")


@case
def overwrite_partition_clause(e):
    _orders(e)
    e.q("set_var", "SET run_day=2026-10-03")
    e.q("overwrite", "INSERT OVERWRITE ns.t PARTITION (day = '${run_day}') SELECT 7, 7.0")
    e.q("rows", "SELECT id, day FROM ns.t ORDER BY id")


@case
def case_insensitive_default(e):
    e.q("create", "CREATE TABLE ns.m (memberId BIGINT, Name STRING) USING iceberg")
    e.q("insert", "INSERT INTO ns.m VALUES (1, 'a')")
    e.q("select_lower", "SELECT memberid, name FROM ns.m")
    e.q("add_lower", "ALTER TABLE ns.m ADD COLUMN memberid BIGINT")
    e.q("rename_case_only", "ALTER TABLE ns.m RENAME COLUMN memberId TO memberid")
    e.q("schema", "SELECT * FROM ns.m")


@case
def case_sensitive_true(e):
    e.q("create", "CREATE TABLE ns.m (memberId BIGINT, Name STRING) USING iceberg")
    e.q("insert", "INSERT INTO ns.m VALUES (1, 'a')")
    e.q("set", "SET spark.sql.caseSensitive=true")
    e.q("select_lower", "SELECT memberid FROM ns.m")
    e.q("select_exact", "SELECT memberId FROM ns.m")
    e.q("add_lower", "ALTER TABLE ns.m ADD COLUMN memberid BIGINT")
    e.q("insert_named_lower", "INSERT INTO ns.m (memberid, name) VALUES (2, 'b')")


@case
def positional_insert_after_add(e):
    e.q("create", "CREATE TABLE ns.b (id INT, region STRING, note STRING) USING iceberg")
    e.q("add_after", "ALTER TABLE ns.b ADD COLUMN channel STRING AFTER region")
    e.q("insert_3", "INSERT INTO ns.b SELECT 1, 'us', 'hello'")
    e.q("insert_4_positional", "INSERT INTO ns.b SELECT 2, 'eu', 'hi', 'web'")
    e.q("insert_named", "INSERT INTO ns.b (id, region, note, channel) SELECT 3, 'ap', 'yo', 'app'")
    e.q("rows", "SELECT id, region, channel, note FROM ns.b ORDER BY id")
    e.q("move_first", "ALTER TABLE ns.b ALTER COLUMN channel FIRST")
    e.q("rows_star", "SELECT * FROM ns.b ORDER BY id")


@case
def delete_removes_all_copies(e):
    e.q("create", "CREATE TABLE ns.d (event_id INT, src STRING) USING iceberg")
    e.q("insert", "INSERT INTO ns.d VALUES (1, 'a'), (1, 'a'), (1, 'b'), (2, 'a')")
    e.q("delete", "DELETE FROM ns.d WHERE event_id = 1 AND src = 'a'")
    e.q("rows", "SELECT event_id, src FROM ns.d ORDER BY event_id, src")


@case
def expire_snapshots(e):
    e.q("create", "CREATE TABLE ns.x (id INT) USING iceberg")
    for i in range(4):
        e.q(f"insert{i}", f"INSERT INTO ns.x VALUES ({i})")
    ids = e.snaps("ns.x")
    e.note("n_snapshots", len(ids))
    e.q("tag_first", f"ALTER TABLE ns.x CREATE TAG keep AS OF VERSION {ids[0]}")
    e.q("expire_default", "CALL system.expire_snapshots(table => 'ns.x')")
    e.note("after_default", len(e.snaps("ns.x")))
    e.q("expire_func_arg", "CALL system.expire_snapshots(table => 'ns.x', older_than => current_timestamp())")
    e.q("expire_now", f"CALL system.expire_snapshots(table => 'ns.x', older_than => {now_lit()}, retain_last => 1)")
    left = e.snaps("ns.x")
    e.note("after_now", [ids.index(s) for s in left if s in ids])
    e.q("read_expired", f"SELECT COUNT(*) FROM ns.x VERSION AS OF {ids[1]}")
    e.q("read_tag", "SELECT COUNT(*) FROM ns.x VERSION AS OF 'keep'")
    e.q("expire_current_by_id", f"CALL system.expire_snapshots(table => 'ns.x', snapshot_ids => ARRAY({ids[-1]}))")
    e.q("expire_literal_ts", "CALL system.expire_snapshots(table => 'ns.x', older_than => TIMESTAMP '2000-01-01 00:00:00')")


@case
def remove_orphans(e):
    e.q("create", "CREATE TABLE ns.o (id INT) USING iceberg")
    e.q("insert", "INSERT INTO ns.o VALUES (1), (2)")
    young = e.plant_orphan("ns.o", 3600)              # 1 hour old
    old = e.plant_orphan("ns.o", TWO_DAYS)            # 2 days old
    e.note("planted", [young, old])
    e.q("default_window", "CALL system.remove_orphan_files(table => 'ns.o', dry_run => true)")
    e.q("func_arg", "CALL system.remove_orphan_files(table => 'ns.o', older_than => current_timestamp(), dry_run => true)")
    e.q("one_day", f"CALL system.remove_orphan_files(table => 'ns.o', older_than => {now_lit(24 * 3600 + 60)}, "
                   "dry_run => true)")
    e.q("twelve_hours", f"CALL system.remove_orphan_files(table => 'ns.o', older_than => {now_lit(12 * 3600)}, "
                        "dry_run => true)")
    e.q("now", f"CALL system.remove_orphan_files(table => 'ns.o', older_than => {now_lit()}, dry_run => true)")
    e.q("now_real", f"CALL system.remove_orphan_files(table => 'ns.o', older_than => {now_lit()})")
    e.note("left", sorted(p.name for p in (Path(e.table_location("ns.o")) / "data").glob("planted-*")))
    e.q("count", "SELECT COUNT(*) FROM ns.o")


@case
def add_files_duplicate(e):
    e.q("create", "CREATE TABLE ns.a (id INT, v STRING) USING iceberg")
    d = e.plain_parquet("batch1")
    e.q("add1", f"CALL system.add_files(table => 'ns.a', source_table => '`parquet`.`{d}`')")
    e.q("add2", f"CALL system.add_files(table => 'ns.a', source_table => '`parquet`.`{d}`')")
    e.q("count", "SELECT COUNT(*) FROM ns.a")
    e.q("add3_nocheck", f"CALL system.add_files(table => 'ns.a', source_table => '`parquet`.`{d}`', "
                        "check_duplicate_files => false)")
    e.q("count2", "SELECT COUNT(*) FROM ns.a")


@case
def snapshot_procedure(e):
    src = e.hive_source()
    e.snapshot_table(src, "ns.trial")
    e.q("props", "SHOW TBLPROPERTIES ns.trial")
    e.q("gc_prop", "SELECT 1")  # placeholder so labels line up
    e.q("count", "SELECT COUNT(*) FROM ns.trial")
    e.q("insert", "INSERT INTO ns.trial VALUES (10, 'new')")
    e.q("expire", f"CALL system.expire_snapshots(table => 'ns.trial', older_than => {now_lit()})")
    e.q("orphans", f"CALL system.remove_orphan_files(table => 'ns.trial', older_than => {now_lit(2 * 24 * 3600)})")
    e.q("enable_gc", "ALTER TABLE ns.trial SET TBLPROPERTIES ('gc.enabled' = 'true')")
    e.q("delete", "DELETE FROM ns.trial WHERE id = 0")
    e.q("expire_after_gc", f"CALL system.expire_snapshots(table => 'ns.trial', older_than => {now_lit()})")
    e.q("source_after", f"SELECT COUNT(*) FROM {src}")


@case
def timestamps(e):
    e.q("create_default", "CREATE TABLE ns.e (ts TIMESTAMP) USING iceberg")
    e.q("desc_default", "DESCRIBE TABLE ns.e")
    e.q("create_src", "CREATE TABLE ns.src (id INT, ts TIMESTAMP_NTZ) USING iceberg")
    e.q("seed_src", "INSERT INTO ns.src VALUES (1, TIMESTAMP_NTZ '2026-10-01 23:30:00'), "
                    "(2, TIMESTAMP_NTZ '2026-10-02 08:00:00')")
    e.q("create_dest", "CREATE TABLE ns.dst (id INT, ts TIMESTAMP) USING iceberg")
    e.q("la", "SET spark.sql.session.timeZone=America/Los_Angeles")
    e.q("backfill", "INSERT INTO ns.dst SELECT id, ts FROM ns.src")
    e.q("read_la", "SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm:ss'), CAST(ts AS DATE) FROM ns.dst ORDER BY id")
    e.q("utc", "SET spark.sql.session.timeZone=UTC")
    e.q("read_utc", "SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm:ss'), CAST(ts AS DATE) FROM ns.dst ORDER BY id")
    e.q("src_utc", "SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm:ss') FROM ns.src ORDER BY id")
    e.q("ntz_conf", "SET spark.sql.timestampType=TIMESTAMP_NTZ")
    e.q("create_ntz", "CREATE TABLE ns.n (ts TIMESTAMP) USING iceberg")
    e.q("desc_ntz", "DESCRIBE TABLE ns.n")
    e.q("filter_literal_la", "SELECT COUNT(*) FROM ns.dst WHERE ts >= TIMESTAMP '2026-10-02 00:00:00'")


@case
def rollback(e):
    e.q("create", "CREATE TABLE ns.r (id INT) USING iceberg")
    for i in range(3):
        e.q(f"insert{i}", f"INSERT INTO ns.r VALUES ({i})")
    ids = e.snaps("ns.r")
    e.q("rollback_first", f"CALL system.rollback_to_snapshot('ns.r', {ids[0]})")
    e.q("count_after", "SELECT COUNT(*) FROM ns.r")
    e.q("rollback_forward", f"CALL system.rollback_to_snapshot('ns.r', {ids[2]})")
    e.q("set_current_forward", f"CALL system.set_current_snapshot('ns.r', {ids[2]})")
    e.q("count_forward", "SELECT COUNT(*) FROM ns.r")
    e.q("version_as_of", f"SELECT COUNT(*) FROM ns.r VERSION AS OF {ids[1]}")
    e.q("timestamp_as_of_future", "SELECT COUNT(*) FROM ns.r TIMESTAMP AS OF current_timestamp()")
    e.q("timestamp_as_of_past", "SELECT COUNT(*) FROM ns.r TIMESTAMP AS OF TIMESTAMP '2000-01-01 00:00:00'")


@case
def tblproperties_and_drop(e):
    e.q("create", "CREATE TABLE ns.p (id INT) USING iceberg")
    e.q("set", "ALTER TABLE ns.p SET TBLPROPERTIES ('write.target-file-size-bytes' = '1000')")
    e.q("unset_missing", "ALTER TABLE ns.p UNSET TBLPROPERTIES ('nope')")
    e.q("unset_if_exists", "ALTER TABLE ns.p UNSET TBLPROPERTIES IF EXISTS ('nope')")
    e.q("drop_missing_col", "ALTER TABLE ns.p DROP COLUMN nope")
    e.q("drop_tag_missing", "ALTER TABLE ns.p DROP TAG nope")


# ------------------------------------------------------------------ driver
def run(engine: str, out: Path, only: list[str] | None = None) -> dict:
    root = Path(os.environ.get("PARITY_DIR", "/tmp/parity")) / engine
    e = Spark(root) if engine == "spark" else Ours(root)
    meta = {"engine": engine, "started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    if engine == "spark":
        import pyspark
        meta["spark"] = pyspark.__version__
    for f in CASES:
        if only and f.__name__ not in only:
            continue
        try:
            e.begin(f.__name__)
            f(e)
        except Exception:                        # noqa: BLE001
            ex = sys.exc_info()[1]
            e.obs[f"{f.__name__}/__crash__"] = {"status": "err", "msg": _msg(ex),
                                                "where": traceback.format_exc().split("Traceback")[-1][:800]}
    rep = {"meta": meta, "obs": e.obs}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rep, indent=1, default=str))
    return rep


def _norm(o: dict):
    if o is None:
        return None
    if o["status"] == "err":
        return "err"
    if o.get("sql", "").strip().upper().startswith(("CALL", "SHOW", "DESC")):
        return "ok"          # output layouts differ; the raw text is kept for reading
    return json.dumps(o.get("rows"), default=str)


def compare(a: dict, b: dict) -> list[dict]:
    diffs = []
    for k in sorted(set(a["obs"]) | set(b["obs"])):
        x, y = a["obs"].get(k), b["obs"].get(k)
        if _norm(x) != _norm(y):
            diffs.append({"key": k, a["meta"]["engine"]: x, b["meta"]["engine"]: y})
    return diffs


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--engine", choices=["ours", "spark", "both"])
    p.add_argument("--out", default="runs/parity")
    p.add_argument("--only", nargs="*")
    p.add_argument("--compare", nargs=2)
    a = p.parse_args(argv)
    if a.compare:
        x, y = (json.loads(Path(f).read_text()) for f in a.compare)
        d = compare(x, y)
        print(json.dumps(d, indent=1, default=str))
        print(f"{len(d)} differing observations of {len(set(x['obs']) | set(y['obs']))}", file=sys.stderr)
        return
    engines = ["spark", "ours"] if a.engine == "both" else [a.engine]
    reps = {en: run(en, Path(a.out) / f"parity_{en}.json", a.only) for en in engines}
    if len(reps) == 2:
        d = compare(reps["spark"], reps["ours"])
        (Path(a.out) / "parity_diff.json").write_text(json.dumps(d, indent=1, default=str))
        n = len(set(reps["spark"]["obs"]) | set(reps["ours"]["obs"]))
        print(f"{len(d)} differing observations of {n}; see {Path(a.out) / 'parity_diff.json'}")


if __name__ == "__main__":
    main()
