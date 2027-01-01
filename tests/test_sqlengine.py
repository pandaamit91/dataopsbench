"""Spark-SQL semantics of the harness's SQL engine."""
import datetime as dt

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from dataopsbench.sqlengine import SqlError, SqlSession, split_statements


@pytest.fixture
def cat(tmp_path):
    (tmp_path / "wh").mkdir()
    c = SqlCatalog("t", uri=f"sqlite:///{tmp_path / 'c.db'}", warehouse=f"file://{tmp_path / 'wh'}")
    c.create_namespace("a")
    rows = pa.table({"day": pa.array([dt.date(2024, m, d) for m in (1, 2, 3) for d in (1, 2)], pa.date32()),
                     "month": pa.array([m for m in (1, 2, 3) for _ in (1, 2)], pa.int32()),
                     "rev": [10.0, 11.0, 20.0, 21.0, 30.0, 31.0]})
    t = c.create_table("a.daily", schema=rows.schema)
    with t.update_spec() as u:
        u.add_identity("month")
    t.append(rows)
    tr = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "fare": [5.0, 6.0, None]})
    c.create_table("a.trips", schema=tr.schema).append(tr)
    return c


def q(s, sql, reads=None):
    return s.query_arrow(sql, reads)


def months(c):
    return sorted(set(c.load_table("a.daily").scan().to_arrow()["month"].to_pylist()))


def test_static_overwrite_replaces_whole_table(cat):
    s = SqlSession(cat)                     # Spark default: static
    s.execute("INSERT OVERWRITE a.daily SELECT day, month, rev * 2 FROM a.daily WHERE month = 3")
    assert months(cat) == [3]


def test_dynamic_overwrite_replaces_only_output_partitions(cat):
    s = SqlSession(cat, {"spark.sql.sources.partitionOverwriteMode": "dynamic"})
    s.execute("INSERT OVERWRITE TABLE a.daily SELECT day, month, rev * 2 FROM a.daily WHERE month = 3")
    t = cat.load_table("a.daily").scan().to_arrow()
    assert months(cat) == [1, 2, 3] and sorted(t.filter(pa.compute.equal(t["month"], 3))["rev"].to_pylist()) == [60.0, 62.0]
    assert sorted(t.filter(pa.compute.equal(t["month"], 1))["rev"].to_pylist()) == [10.0, 11.0]


def test_dynamic_overwrite_with_empty_output_changes_nothing(cat):
    s = SqlSession(cat, {"spark.sql.sources.partitionOverwriteMode": "dynamic"})
    before = len(cat.load_table("a.daily").metadata.snapshots)
    assert "0 rows" in s.execute("INSERT OVERWRITE a.daily SELECT day, month, rev FROM a.daily WHERE month = 9")
    assert len(cat.load_table("a.daily").metadata.snapshots) == before and months(cat) == [1, 2, 3]


def test_static_partition_clause_replaces_that_partition(cat):
    s = SqlSession(cat)
    s.execute("INSERT OVERWRITE a.daily PARTITION (month = 3) SELECT day, 0.0 FROM a.daily WHERE month = 3")
    t = cat.load_table("a.daily").scan().to_arrow()
    assert months(cat) == [1, 2, 3] and t.filter(pa.compute.equal(t["month"], 3))["rev"].to_pylist() == [0.0, 0.0]


def test_partition_clause_with_empty_source_erases_partition(cat):
    SqlSession(cat).execute("INSERT OVERWRITE a.daily PARTITION (month = 3) SELECT day, rev FROM a.daily WHERE month = 9")
    assert months(cat) == [1, 2]


def test_partition_clause_column_count_is_checked(cat):
    with pytest.raises(SqlError, match="too many data columns"):
        SqlSession(cat).execute("INSERT OVERWRITE a.daily PARTITION (month = 3) SELECT day, month, rev FROM a.daily")
    with pytest.raises(SqlError, match="non-partition column"):
        SqlSession(cat).execute("INSERT OVERWRITE a.daily PARTITION (rev = 3) SELECT day, month FROM a.daily")
    assert months(cat) == [1, 2, 3]


def test_set_and_variable_substitution(cat):
    s = SqlSession(cat)
    assert "static" in s.execute("SET spark.sql.sources.partitionOverwriteMode")
    s.execute("SET spark.sql.sources.partitionOverwriteMode = 'dynamic'; SET month=3")
    assert s.conf["spark.sql.sources.partitionOverwriteMode"] == "dynamic"
    out = s.execute("SELECT COUNT(*) AS n FROM a.daily WHERE month = ${month}")
    assert out.splitlines()[1].strip() == "2"


def test_insert_into_with_columns_and_values(cat):
    s = SqlSession(cat)
    assert "1 rows inserted" in s.execute("INSERT INTO a.trips (id) VALUES (9)")
    t = cat.load_table("a.trips").scan().to_arrow()
    assert t.num_rows == 4 and t.filter(pa.compute.equal(t["id"], 9))["fare"].to_pylist() == [None]


def test_delete_and_update_copy_on_write(cat):
    s = SqlSession(cat)
    assert "2 rows deleted" in s.execute("DELETE FROM a.daily WHERE month = 1")
    assert months(cat) == [2, 3]
    assert "1 rows updated" in s.execute("UPDATE a.trips SET fare = 0.0 WHERE fare IS NULL")
    assert sorted(cat.load_table("a.trips").scan().to_arrow()["fare"].to_pylist()) == [0.0, 5.0, 6.0]
    assert "0 rows deleted" in s.execute("DELETE FROM a.daily WHERE month = 42")


def test_alter_table_schema_changes(cat):
    s = SqlSession(cat)
    s.execute("ALTER TABLE a.trips RENAME COLUMN fare TO fare_amount")
    s.execute("ALTER TABLE a.trips ADD COLUMNS (note STRING, amt DECIMAL(12,2))")
    s.execute("ALTER TABLE a.trips ADD COLUMN flag BOOLEAN")
    s.execute("ALTER TABLE a.trips DROP COLUMN note")
    assert [f.name for f in cat.load_table("a.trips").schema().fields] == ["id", "fare_amount", "amt", "flag"]
    assert cat.load_table("a.trips").scan().to_arrow()["fare_amount"].to_pylist() == [5.0, 6.0, None]
    s.execute("ALTER TABLE a.trips RENAME TO a.trips_v2")
    assert "a.trips_v2" in s._tables() and "a.trips" not in s._tables()


def test_ctas_drop_and_tags_with_time_travel(cat):
    s = SqlSession(cat)
    s.execute("CREATE TABLE a.bk AS SELECT * FROM a.daily")
    assert cat.load_table("a.bk").scan().to_arrow().num_rows == 6
    s.execute("ALTER TABLE a.daily CREATE TAG pre_change")
    s.execute("DELETE FROM a.daily WHERE month = 3")
    assert q(s, "SELECT COUNT(*) AS n FROM a.daily VERSION AS OF 'pre_change'")["n"][0].as_py() == 6
    sid = cat.load_table("a.daily").metadata.refs["pre_change"].snapshot_id
    assert q(s, f"SELECT COUNT(*) AS n FROM a.daily VERSION AS OF {sid}")["n"][0].as_py() == 6
    ops = q(s, "SELECT operation FROM a.daily.snapshots")["operation"].to_pylist()
    assert "delete" in ops
    s.execute("DROP TABLE a.bk")
    assert "a.bk" not in s._tables()
    s.execute("DROP TABLE IF EXISTS a.bk")


def test_rejections_are_explicit(cat):
    s = SqlSession(cat)
    for stmt, pat in [("CREATE VIEW a.v AS SELECT 1", "Views"), ("MERGE INTO a.trips t USING a.trips s ON t.id=s.id "
                      "WHEN MATCHED THEN DELETE", "MERGE"), ("CALL system.rewrite_data_files('a.trips')", "not available"),
                      ("SELECT * FROM trips", "does not exist")]:
        with pytest.raises(SqlError, match=pat):
            s.execute(stmt)


def test_reads_tracking(cat):
    s, reads = SqlSession(cat), set()
    s.execute("SELECT * FROM a.daily d JOIN a.trips t ON d.month = t.id", reads)
    assert reads == {"a.daily", "a.trips"}
    w = set()
    s.execute("DELETE FROM a.daily WHERE month = 1", w)
    assert w == set()                       # a write's own target is not an inspection
    m = set()
    s.execute("SELECT * FROM a.daily.snapshots", m)
    assert m == {"a.daily"}


def test_describe_and_show(cat):
    s = SqlSession(cat)
    out = s.execute("DESCRIBE EXTENDED a.daily")
    assert "identity(month)" in out and "Current snapshot" in out
    assert "daily" in s.execute("SHOW TABLES IN a")
    s.execute("USE a")
    assert q(s, "SELECT COUNT(*) AS n FROM daily")["n"][0].as_py() == 6


def test_split_statements_respects_quotes_and_comments():
    assert split_statements("SET a=1; -- c;\nSELECT ';' AS x; /* ; */ SELECT 2") == ["SET a=1", "SELECT ';' AS x", "SELECT 2"]


def test_rollback_and_set_current_snapshot(cat):
    s = SqlSession(cat)
    t = cat.load_table("a.daily")
    good = t.metadata.current_snapshot_id
    s.execute("INSERT OVERWRITE a.daily SELECT day, month, rev FROM a.daily WHERE month = 3")   # static: wipes
    assert months(cat) == [3]
    bad = cat.load_table("a.daily").metadata.current_snapshot_id
    out = s.execute(f"CALL system.rollback_to_snapshot(table => 'a.daily', snapshot_id => {good})")
    assert str(good) in out and months(cat) == [1, 2, 3]
    with pytest.raises(SqlError, match="not an ancestor"):
        s.execute(f"CALL spark_catalog.system.rollback_to_snapshot('a.daily', {bad})")
    s.execute(f"CALL system.set_current_snapshot('a.daily', {bad})")
    assert months(cat) == [3]
    with pytest.raises(SqlError, match="Cannot find snapshot"):
        s.execute("CALL system.rollback_to_snapshot('a.daily', 42)")
