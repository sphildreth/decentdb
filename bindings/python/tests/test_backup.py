import decentdb


def test_backup_create_incremental_restore(tmp_path):
    source = tmp_path / "source.ddb"
    backup = tmp_path / "backup"
    restored = tmp_path / "restored.ddb"
    db = decentdb.connect(str(source))
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")
    db.execute("INSERT INTO items VALUES (1, 'one')")
    manifest = db.backup_create(str(backup))
    assert manifest["base"]["name"] == "base.ddb"
    db.execute("INSERT INTO items VALUES (2, 'two')")
    manifest = db.backup_incremental(str(backup), marker="after-two")
    assert manifest["incrementals"][-1]["marker"] == "after-two"
    assert db.backup_verify(str(backup))["incrementals"]
    report = decentdb.Connection.backup_restore(
        str(backup), str(restored), target="marker:after-two"
    )
    assert report["verified"] is True
    restored_db = decentdb.connect(str(restored))
    assert restored_db.execute("SELECT COUNT(*) FROM items").fetchone() == (2,)
    restored_db.close()
    db.close()


def test_quota_usage_json(tmp_path):
    db = decentdb.connect(str(tmp_path / "quota.ddb"))
    usage = db.quota_usage()
    assert usage["max_database_bytes"] is None
    assert usage["database_bytes"] >= 0
    assert usage["used_bytes"] >= usage["database_bytes"]
    db.close()


def test_result_budget_option(tmp_path):
    db = decentdb.connect(str(tmp_path / "budget.ddb"), max_result_rows=2)
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY)")
    db.execute("INSERT INTO t VALUES (1), (2), (3)")
    try:
        db.execute("SELECT * FROM t").fetchall()
        raise AssertionError("expected result row budget error")
    except decentdb.Error as error:
        assert "row budget exceeded" in str(error)
    db.close()


def test_jsonb_column_round_trips_through_binding(tmp_path):
    db = decentdb.connect(str(tmp_path / "jsonb.ddb"))
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, payload JSONB)")
    db.execute("INSERT INTO docs VALUES (1, CAST('{\"a\":{\"b\":2}}' AS JSONB))")
    row = db.execute(
        "SELECT CAST(payload AS TEXT), JSONB_EXTRACT(payload, '$.a.b') FROM docs"
    ).fetchone()
    assert row == ('{"a":{"b":2}}', 2)
    db.close()


def test_vector_binding_round_trip(tmp_path):
    db = decentdb.connect(str(tmp_path / "vector.ddb"))
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, embedding VECTOR(3))")
    db.execute("INSERT INTO docs VALUES (1, CAST('[1,2,3]' AS VECTOR(3)))")
    row = db.execute(
        "SELECT VECTOR_L2(embedding, CAST('[1,2,4]' AS VECTOR(3))) FROM docs"
    ).fetchone()
    assert row == (1.0,)
    db.close()


def test_read_only_connection_rejects_writes(tmp_path):
    import pytest
    path = tmp_path / "ro.ddb"
    writer = decentdb.connect(str(path))
    writer.execute("CREATE TABLE t(id INT64 PRIMARY KEY, v TEXT)")
    writer.execute("INSERT INTO t VALUES (1, 'a')")
    writer.close()
    db = decentdb.connect(str(path), read_only=True)
    assert db.execute("SELECT v FROM t").fetchone() == ("a",)
    with pytest.raises(decentdb.ProgrammingError, match="read-only"):
        db.execute("INSERT INTO t VALUES (2, 'b')")
    db.close()
