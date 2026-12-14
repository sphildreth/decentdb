use decentdb::{Db, DbConfig, Value};

#[test]
fn jsonb_column_round_trips_and_extracts() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, payload JSONB)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, CAST('{\"a\":{\"b\":2},\"z\":[1,2,3]}' AS JSONB))")
        .unwrap();
    let result = db
        .execute("SELECT CAST(payload AS TEXT), JSONB_EXTRACT(payload, '$.a.b'), JSONB_TYPE(payload), JSONB_ARRAY_LENGTH(payload, '$.z') FROM docs")
        .unwrap();
    assert_eq!(
        result.rows()[0].values()[0],
        Value::Text("{\"a\":{\"b\":2},\"z\":[1,2,3]}".into())
    );
    assert_eq!(result.rows()[0].values()[1], Value::Int64(2));
    assert_eq!(result.rows()[0].values()[2], Value::Text("object".into()));
    assert_eq!(result.rows()[0].values()[3], Value::Int64(3));
}

#[test]
fn jsonb_rejects_malformed_input() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    let error = db.execute("SELECT CAST('{bad' AS JSONB)").unwrap_err();
    assert!(error.to_string().contains("invalid JSON"), "{error}");
}

#[test]
fn jsonb_dump_round_trips_and_expression_index_accepts_path() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, payload JSONB)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, CAST('{\"a\":{\"b\":2}}' AS JSONB))")
        .unwrap();
    db.execute("CREATE INDEX idx_docs_b ON docs ((jsonb_extract(payload, '$.a.b')))")
        .unwrap();
    let dump = db.dump_sql().unwrap();
    assert!(dump.contains("AS JSONB"), "{dump}");
    let restored = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    restored.execute_batch(&dump).unwrap();
    let result = restored
        .execute("SELECT JSONB_EXTRACT(payload, '$.a.b') FROM docs")
        .unwrap();
    assert_eq!(result.rows()[0].values()[0], Value::Int64(2));
}

#[test]
fn explain_uses_jsonb_path_index() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, payload JSONB)")
        .unwrap();
    db.execute("CREATE INDEX idx_docs_b ON docs ((jsonb_extract(payload, '$.a.b')))")
        .unwrap();
    let plan = db
        .execute("EXPLAIN SELECT * FROM docs WHERE jsonb_extract(payload, '$.a.b') = 2")
        .unwrap();
    let text = plan
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect::<String>();
    assert!(
        text.contains("IndexSeek") && text.contains("idx_docs_b"),
        "{text}"
    );
}

#[test]
fn jsonb_path_index_persists_across_reopen() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("jsonb-index.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).unwrap();
        db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, payload JSONB)")
            .unwrap();
        db.execute("CREATE INDEX idx_docs_b ON docs ((jsonb_extract(payload, '$.a.b')))")
            .unwrap();
        db.execute("INSERT INTO docs VALUES (1, CAST('{\"a\":{\"b\":2}}' AS JSONB))")
            .unwrap();
    }
    let db = Db::open(&path, DbConfig::default()).unwrap();
    let result = db
        .execute("SELECT id FROM docs WHERE jsonb_extract(payload, '$.a.b') = 2")
        .unwrap();
    assert_eq!(result.rows().len(), 1);
    let plan = db
        .execute("EXPLAIN SELECT * FROM docs WHERE jsonb_extract(payload, '$.a.b') = 2")
        .unwrap();
    let text = plan
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect::<String>();
    assert!(text.contains("idx_docs_b"), "{text}");
}

#[test]
fn jsonb_each_and_tree_accept_binary_jsonb() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    let each = db
        .execute("SELECT key FROM jsonb_each(CAST('{\"a\":1,\"b\":2}' AS JSONB)) ORDER BY key")
        .unwrap();
    assert_eq!(each.rows().len(), 2);
    let tree = db
        .execute("SELECT COUNT(*) FROM jsonb_tree(CAST('{\"a\":[1,2]}' AS JSONB))")
        .unwrap();
    assert_eq!(tree.rows()[0].values()[0], Value::Int64(4));
}
