use decentdb::{Db, DbConfig, Value};

#[test]
fn vector_storage_distance_and_dump_round_trip() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, embedding VECTOR(3))")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, CAST('[1,2,3]' AS VECTOR(3)))")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (2, CAST('[1,2,4]' AS VECTOR(3)))")
        .unwrap();
    let result = db
        .execute("SELECT VECTOR_L2(embedding, CAST('[1,2,3]' AS VECTOR(3))) FROM docs ORDER BY id")
        .unwrap();
    assert_eq!(result.rows()[0].values()[0], Value::Float64(0.0));
    assert_eq!(result.rows()[1].values()[0], Value::Float64(1.0));
    let dump = db.dump_sql().unwrap();
    assert!(dump.contains("VECTOR(3)"), "{dump}");
    let restored = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    restored.execute_batch(&dump).unwrap();
    let count = restored.execute("SELECT COUNT(*) FROM docs").unwrap();
    assert_eq!(count.rows()[0].values()[0], Value::Int64(2));
}

#[test]
fn vector_dimension_and_finite_errors_are_explicit() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, embedding VECTOR(3))")
        .unwrap();
    let error = db
        .execute("INSERT INTO docs VALUES (1, CAST('[1,2]' AS VECTOR(3)))")
        .unwrap_err();
    assert!(error.to_string().contains("dimension mismatch"), "{error}");
    let error = db
        .execute("SELECT CAST('[1,NaN,3]' AS VECTOR(3))")
        .unwrap_err();
    assert!(error.to_string().contains("finite") || error.to_string().contains("invalid VECTOR"));
}

#[test]
fn reciprocal_rank_fusion_is_deterministic() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    let result = db
        .execute("SELECT RRF(1, 2, 60), RRF(3, 1, 60), RRF(NULL, 1, 60)")
        .unwrap();
    let first = match result.rows()[0].values()[0] {
        Value::Float64(value) => value,
        _ => panic!("expected float"),
    };
    assert!((first - (1.0 / 61.0 + 1.0 / 62.0)).abs() < 1e-12);
    assert!(matches!(result.rows()[0].values()[2], Value::Null));
}

#[test]
fn hybrid_fts_vector_and_rrf_query_is_deterministic() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT, embedding VECTOR(3))")
        .unwrap();
    db.execute("CREATE INDEX idx_docs_body ON docs USING fulltext (body)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'database search', CAST('[1,2,3]' AS VECTOR(3)))")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (2, 'database storage', CAST('[1,2,4]' AS VECTOR(3)))")
        .unwrap();
    let sql = "WITH fts AS (
            SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rank
            FROM docs WHERE fulltext_match('idx_docs_body', 'database')
        ), vec AS (
            SELECT id, ROW_NUMBER() OVER (
                ORDER BY vector_l2(embedding, CAST('[1,2,3]' AS VECTOR(3))), id
            ) AS rank FROM docs
        )
        SELECT f.id, RRF(f.rank, v.rank, 60) AS score
        FROM fts f JOIN vec v ON v.id = f.id
        ORDER BY score DESC, f.id";
    let first = db.execute(sql).unwrap();
    let second = db.execute(sql).unwrap();
    assert_eq!(first.rows(), second.rows());
    assert_eq!(first.rows().len(), 2);
}

#[test]
fn explain_reports_vector_search() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, embedding VECTOR(3))")
        .unwrap();
    let plan = db
        .execute(
            "EXPLAIN SELECT id FROM docs ORDER BY vector_l2(embedding, CAST('[1,2,3]' AS VECTOR(3))) LIMIT 1",
        )
        .unwrap();
    let text = plan
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect::<String>();
    assert!(
        text.contains("VectorSearch") && text.contains("metric=l2"),
        "{text}"
    );
}

#[test]
fn vector_payload_index_creates_and_reopens() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("vector-index.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).unwrap();
        db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, embedding VECTOR(3))")
            .unwrap();
        db.execute("CREATE INDEX idx_embedding ON docs USING vector (embedding)")
            .unwrap();
        db.execute("INSERT INTO docs VALUES (1, CAST('[1,2,3]' AS VECTOR(3)))")
            .unwrap();
    }
    let db = Db::open(&path, DbConfig::default()).unwrap();
    let indexes = db.list_indexes().unwrap();
    assert!(indexes.iter().any(|index| index.name == "idx_embedding"));
}

#[test]
fn sys_vector_indexes_reports_dimension_and_metric() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, embedding VECTOR(3))")
        .unwrap();
    db.execute("CREATE INDEX idx_embedding ON docs USING vector (embedding)")
        .unwrap();
    let rows = db.execute("SELECT * FROM sys.vector_indexes").unwrap();
    assert_eq!(rows.rows().len(), 1);
    assert_eq!(
        rows.rows()[0].values()[0],
        Value::Text("idx_embedding".into())
    );
    assert_eq!(rows.rows()[0].values()[3], Value::Int64(3));
    assert_eq!(rows.rows()[0].values()[4], Value::Text("exact".into()));
}
