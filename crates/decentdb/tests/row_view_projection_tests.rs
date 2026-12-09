use decentdb::{Db, DbConfig, Value};

#[test]
fn identity_and_reordered_projections_preserve_values_and_nulls() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, score FLOAT64)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'Ada', 1.5), (2, NULL, NULL), (3, 'Linus', 9.25)")
        .unwrap();

    for sql in [
        "SELECT * FROM t ORDER BY id",
        "SELECT id, name, score FROM t ORDER BY id",
        "SELECT score, id, name FROM t ORDER BY id",
        "SELECT id, name FROM t ORDER BY id",
    ] {
        let result = db.execute(sql).unwrap();
        assert_eq!(result.rows().len(), 3, "{sql}");
    }

    let identity = db.execute("SELECT * FROM t WHERE id = 2").unwrap();
    assert_eq!(identity.rows()[0].values()[0], Value::Int64(2));
    assert_eq!(identity.rows()[0].values()[1], Value::Null);
    assert_eq!(identity.rows()[0].values()[2], Value::Null);

    let reordered = db
        .execute("SELECT score, id, name FROM t WHERE id = 1")
        .unwrap();
    assert_eq!(reordered.rows()[0].values()[0], Value::Float64(1.5));
    assert_eq!(reordered.rows()[0].values()[1], Value::Int64(1));
    assert_eq!(reordered.rows()[0].values()[2], Value::Text("Ada".into()));
}

#[test]
fn identity_projection_handles_large_row_buffers() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT)")
        .unwrap();
    let mut seed = String::from("BEGIN;");
    for id in 1..=5_000 {
        seed.push_str(&format!("INSERT INTO t VALUES ({id}, 'u{id}');"));
    }
    seed.push_str("COMMIT;");
    db.execute_batch(&seed).unwrap();
    let result = db.execute("SELECT * FROM t ORDER BY id").unwrap();
    assert_eq!(result.rows().len(), 5_000);
    assert_eq!(result.rows()[4_999].values()[0], Value::Int64(5_000));
    assert_eq!(
        result.rows()[4_999].values()[1],
        Value::Text("u5000".into())
    );
}
