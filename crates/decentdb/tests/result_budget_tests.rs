use decentdb::{Db, DbConfig};

#[test]
fn result_row_and_byte_budgets_reject_oversized_results() {
    let row_limited = Db::open_or_create(
        ":memory:",
        DbConfig {
            max_result_rows: Some(2),
            ..DbConfig::default()
        },
    )
    .unwrap();
    row_limited
        .execute("CREATE TABLE t (id INT64 PRIMARY KEY)")
        .unwrap();
    row_limited
        .execute_batch(
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); INSERT INTO t VALUES (3);",
        )
        .unwrap();
    assert_eq!(
        row_limited
            .execute("SELECT * FROM t ORDER BY id LIMIT 2")
            .unwrap()
            .rows()
            .len(),
        2
    );
    // The row budget applies to the full projection, not just a LIMIT clause.
    let error = row_limited
        .execute("SELECT * FROM t ORDER BY id LIMIT 3")
        .unwrap_err();
    assert!(error.to_string().contains("row budget exceeded"), "{error}");

    let byte_limited = Db::open_or_create(
        ":memory:",
        DbConfig {
            max_result_bytes: Some(128),
            ..DbConfig::default()
        },
    )
    .unwrap();
    byte_limited
        .execute("CREATE TABLE t (id INT64 PRIMARY KEY, payload TEXT)")
        .unwrap();
    byte_limited
        .execute_with_params(
            "INSERT INTO t VALUES ($1, $2)",
            &[
                decentdb::Value::Int64(1),
                decentdb::Value::Text("x".repeat(256)),
            ],
        )
        .unwrap();
    let error = byte_limited.execute("SELECT * FROM t").unwrap_err();
    assert!(
        error.to_string().contains("byte budget exceeded"),
        "{error}"
    );
    assert_eq!(
        byte_limited
            .execute("SELECT COUNT(*) FROM t")
            .unwrap()
            .rows()[0]
            .values()[0],
        decentdb::Value::Int64(1)
    );
}

#[test]
fn query_byte_budget_is_enforced() {
    let query_limited = Db::open_or_create(
        ":memory:",
        DbConfig {
            max_query_bytes: Some(16),
            ..DbConfig::default()
        },
    )
    .unwrap();
    let error = query_limited
        .execute("SELECT 111111111111111111111111111111111")
        .unwrap_err();
    assert!(
        error.to_string().contains("query byte budget exceeded"),
        "{error}"
    );
}

#[test]
fn generic_sort_temporary_budget_is_enforced() {
    let db = Db::open_or_create(
        ":memory:",
        DbConfig {
            max_temp_rows: Some(2),
            disable_fast_paths: true,
            ..DbConfig::default()
        },
    )
    .unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY)").unwrap();
    db.execute_batch(
        "INSERT INTO t VALUES (3); INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);",
    )
    .unwrap();
    let error = db.execute("SELECT id FROM t ORDER BY id").unwrap_err();
    assert!(
        error.to_string().contains("temporary row budget exceeded"),
        "{error}"
    );
}
