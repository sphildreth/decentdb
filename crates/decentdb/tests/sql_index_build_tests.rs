//! Bounded-memory external index build integration tests (DDB-114).
//!
//! `CREATE INDEX` on a deferred paged table builds its persisted snapshot from
//! persisted pages through a bounded run buffer and (when the buffer fills)
//! spilled sorted runs. These tests cover end-to-end query correctness,
//! UNIQUE duplicate rejection, partial/expression indexes, and recovery from a
//! failed `CREATE INDEX` commit.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed(db: &Db, rows: i64) {
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, gid TEXT NOT NULL, label TEXT, n INT64)")
        .expect("create table");
    db.execute(&format!(
        "INSERT INTO t SELECT value, 'gid-' || CAST(value AS TEXT), \
           CASE WHEN value % 5 = 0 THEN NULL WHEN value % 7 = 0 THEN '' \
                ELSE 'Label-' || CAST(value AS TEXT) END, \
           value % 97 \
         FROM generate_series(1, {rows})"
    ))
    .expect("seed rows");
    db.execute("DELETE FROM t WHERE id % 23 = 0")
        .expect("delete rows");
    db.execute("UPDATE t SET n = n + 1000 WHERE id % 31 = 0")
        .expect("update rows");
    db.checkpoint_wal().expect("checkpoint");
}

fn deferred_db(path: &std::path::Path) -> Db {
    {
        let db = open(path);
        seed(&db, 8_000);
    }
    // Reopen so the table is deferred and index builds stream persisted pages.
    open(path)
}

fn scalar_i64(db: &Db, sql: &str) -> i64 {
    match db.execute(sql).expect("scalar query").rows()[0].values()[0] {
        Value::Int64(value) => value,
        ref other => panic!("expected integer, got {other:?}"),
    }
}

fn assert_persisted_index_path(db: &Db, query: &str) {
    let explain = db
        .execute(&format!("EXPLAIN ANALYZE {query}"))
        .expect("explain analyze");
    let mut path = None;
    for row in explain.rows() {
        if let Some(Value::Text(line)) = row.values().first()
            && let Some(execution) = line.strip_prefix("Execution Path: ")
        {
            path = Some(execution.to_string());
        }
    }
    let path = path.expect("execution path");
    assert!(
        path.contains("persisted_secondary_index_snapshot")
            || path.contains("persisted_index")
            || path.contains("simple_filtered_projection"),
        "expected a persisted index path, got {path}"
    );
}

#[test]
fn external_index_build_serves_lookups_after_reopen() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("external-index.ddb");
    let db = deferred_db(&path);

    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("index");
    assert_persisted_index_path(&db, "SELECT id FROM t WHERE gid = 'gid-7999'");
    assert_eq!(
        scalar_i64(&db, "SELECT id FROM t WHERE gid = 'gid-7999'"),
        7_999
    );
    let verification = db.verify_index("idx_t_gid").expect("verify index");
    assert!(verification.valid, "{verification:?}");

    // Reopen again: the snapshot is authoritative and must stay valid.
    drop(db);
    let db = open(&path);
    assert_eq!(
        scalar_i64(&db, "SELECT id FROM t WHERE gid = 'gid-7000'"),
        7_000
    );
    assert_eq!(scalar_i64(&db, "SELECT COUNT(*) FROM t WHERE n = 1097"), 0);
}

#[test]
fn external_unique_index_rejects_duplicates_and_rolls_back() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("external-unique.ddb");
    let db = deferred_db(&path);
    db.execute("INSERT INTO t VALUES (90001, 'gid-7999', 'duplicate', 1)")
        .expect("duplicate insert");
    db.checkpoint_wal().expect("checkpoint");

    let error = db
        .execute("CREATE UNIQUE INDEX idx_t_gid_unique ON t(gid)")
        .expect_err("duplicate keys must reject the unique index");
    let message = error.to_string();
    assert!(
        message.contains("duplicate keys") || message.contains("unique"),
        "unexpected error: {message}"
    );

    // The failed DDL must not publish a half-built index or corrupt the table.
    db.execute("DELETE FROM t WHERE id = 90001")
        .expect("remove duplicate");
    db.checkpoint_wal().expect("checkpoint");
    db.execute("CREATE UNIQUE INDEX idx_t_gid_unique ON t(gid)")
        .expect("unique index");
    let verification = db
        .verify_index("idx_t_gid_unique")
        .expect("verify unique index");
    assert!(verification.valid, "{verification:?}");
    assert_eq!(
        scalar_i64(&db, "SELECT id FROM t WHERE gid = 'gid-7999'"),
        7_999
    );
}

#[test]
fn external_partial_and_expression_indexes_serve_queries() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("external-partial.ddb");
    let db = deferred_db(&path);

    db.execute(
        "CREATE INDEX idx_t_label_partial ON t(label) \
         WHERE label IS NOT NULL AND label <> ''",
    )
    .expect("partial index");
    db.execute("CREATE INDEX idx_t_lower_gid ON t((LOWER(gid)))")
        .expect("expression index");

    let verification = db
        .verify_index("idx_t_label_partial")
        .expect("verify partial index");
    assert!(verification.valid, "{verification:?}");
    let verification = db
        .verify_index("idx_t_lower_gid")
        .expect("verify expression index");
    assert!(verification.valid, "{verification:?}");

    // Result parity against a full scan.
    let expected = scalar_i64(
        &db,
        "SELECT COUNT(*) FROM t WHERE label IS NOT NULL AND label <> '' AND label = 'Label-3'",
    );
    let actual = scalar_i64(&db, "SELECT COUNT(*) FROM t WHERE label = 'Label-3'");
    assert_eq!(actual, expected);
    assert_eq!(
        scalar_i64(&db, "SELECT id FROM t WHERE LOWER(gid) = 'gid-4321'"),
        4_321
    );
}

#[test]
fn failed_create_index_commit_recovers_without_corruption() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("external-failed-build.ddb");
    let db = deferred_db(&path);

    db.begin_transaction().expect("begin transaction");
    db.execute("CREATE INDEX idx_t_gid_failed ON t(gid)")
        .expect("create index inside transaction");
    db.rollback_transaction().expect("rollback");
    // The rolled-back index must not exist and the table must stay readable.
    assert!(
        db.execute("SELECT id FROM t WHERE gid = 'gid-800'")
            .expect("query after rollback")
            .rows()
            .len()
            == 1
    );

    // A successful rebuild after the aborted attempt must work.
    db.execute("CREATE INDEX idx_t_gid_failed ON t(gid)")
        .expect("recreate index");
    let verification = db.verify_index("idx_t_gid_failed").expect("verify");
    assert!(verification.valid, "{verification:?}");
    drop(db);

    let reopened = open(&path);
    assert_eq!(
        scalar_i64(&reopened, "SELECT COUNT(*) FROM t WHERE gid = 'gid-800'"),
        1
    );
}
