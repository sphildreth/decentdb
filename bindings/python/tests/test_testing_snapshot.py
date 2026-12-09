import decentdb
from decentdb.testing import assert_rows_snapshot, assert_schema_snapshot, format_value


def test_rows_and_schema_snapshot_helpers(tmp_path):
    db = decentdb.connect(str(tmp_path / "snapshot.ddb"))
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, n FLOAT64)")
    db.execute("INSERT INTO t VALUES (1, 'Ada', 1.5), (2, NULL, NULL)")
    cursor = db.execute("SELECT id, name, n FROM t ORDER BY id")
    rows = cursor.fetchall()
    assert format_value(None) == "NULL"
    assert format_value(1) == "I:1"
    assert format_value(1.5) == "F:1.500000"
    assert_rows_snapshot(rows, [["I:1", "T:Ada", "F:1.500000"], ["I:2", "NULL", "NULL"]])
    assert_schema_snapshot({"tables": [{"name": "t"}]}, {"tables": [{"name": "t"}]})
    db.close()
