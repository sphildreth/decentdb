//! On-disk secondary-index snapshots (DDB-95).

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed(db: &Db, rows: i64) {
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, gid TEXT NOT NULL, n INT64)")
        .expect("create table");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2, $3)")
        .expect("prepare");
    for id in 1..=rows {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("gid-{id}")),
                    Value::Int64(id % 17),
                ],
            )
            .expect("insert");
    }
    txn.commit().expect("commit");
    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("index");
    db.execute("CREATE INDEX idx_t_n ON t(n)").expect("index n");
}

#[test]
fn cold_reopen_reads_persisted_index_snapshot_without_rebuild() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("persisted.ddb");
    {
        let db = open(&path);
        seed(&db, 12_000); // > one 4,096-entry chunk
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    let _ = db
        .execute("SELECT n FROM t WHERE n = 5 LIMIT 1")
        .expect("warm");
    let started = Instant::now();
    let result = db
        .execute("SELECT id FROM t WHERE gid = 'gid-11987'")
        .expect("point lookup");
    let elapsed = started.elapsed();
    assert_eq!(result.rows()[0].values(), &[Value::Int64(11987)]);
    assert!(elapsed < Duration::from_millis(500), "{elapsed:?}");

    let verification = db.verify_index("idx_t_gid").expect("verify index");
    assert!(verification.valid, "{verification:?}");
}

#[test]
fn incremental_dml_refreshes_small_index_snapshots() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("incremental.ddb");
    {
        let db = open(&path);
        seed(&db, 500);
        db.execute("INSERT INTO t VALUES (501, 'gid-501', 4)")
            .expect("insert");
        db.execute("UPDATE t SET gid = 'gid-updated' WHERE id = 2")
            .expect("update");
        db.execute("DELETE FROM t WHERE id = 3").expect("delete");
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    assert!(
        db.execute("SELECT id FROM t WHERE gid = 'gid-3'")
            .expect("deleted lookup")
            .rows()
            .is_empty()
    );
}

#[test]
fn stale_snapshot_is_ignored_after_writes_without_index_refresh() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("stale.ddb");
    {
        let db = open(&path);
        seed(&db, 100);
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    // A write invalidates the snapshot; the engine must fall back to a
    // rebuild-backed lookup and still return the new row.
    db.execute("INSERT INTO t VALUES (101, 'gid-new', 7)")
        .expect("insert");
    assert_eq!(
        db.execute("SELECT id FROM t WHERE gid = 'gid-new'")
            .expect("new lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(101)]
    );
}

#[test]
fn expression_and_partial_indexes_remain_correct() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open");
    db.execute_batch(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, name TEXT);
         INSERT INTO docs VALUES (1, 'Alpha', 'x'), (2, 'beta', ''), (3, 'Gamma', 'y');",
    )
    .expect("seed");
    db.execute("CREATE INDEX idx_docs_lower_title ON docs(lower(title))")
        .expect("expression index");
    db.execute("CREATE INDEX idx_docs_name_partial ON docs(name) WHERE name <> ''")
        .expect("partial index");
    assert_eq!(
        db.execute("SELECT id FROM docs WHERE lower(title) = 'gamma'")
            .expect("expression lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(3)]
    );
    assert_eq!(
        db.execute("SELECT id FROM docs WHERE name = 'y'")
            .expect("partial lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(3)]
    );
}

#[test]
fn composite_partial_and_expression_indexes_persist_and_verify() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("kinds.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE docs(id INT64 PRIMARY KEY, a TEXT, b TEXT, n INT64)")
            .expect("create");
        db.execute("INSERT INTO docs VALUES (1, 'x', 'y', 5), (2, 'x', 'z', 7), (3, '', 'y', 9)")
            .expect("seed");
        db.execute("CREATE INDEX ix_docs_ab ON docs(a, b)")
            .expect("composite");
        db.execute("CREATE INDEX ix_docs_b_partial ON docs(b) WHERE a <> ''")
            .expect("partial");
        db.execute("CREATE INDEX ix_docs_lower_a ON docs(lower(a))")
            .expect("expression");
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    for index in ["ix_docs_ab", "ix_docs_b_partial", "ix_docs_lower_a"] {
        let verification = db.verify_index(index).expect("verify");
        assert!(verification.valid, "{index}: {verification:?}");
    }
    assert_eq!(
        db.execute("SELECT id FROM docs WHERE lower(a) = 'x' ORDER BY id")
            .expect("expression query")
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![vec![Value::Int64(1)], vec![Value::Int64(2)],]
    );
}
