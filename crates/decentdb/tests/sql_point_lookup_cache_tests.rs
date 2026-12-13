//! Point-lookup cache correctness (DDB-112).
//!
//! Persisted-index directories, decoded index chunks, paged-table manifests,
//! decoded rows, and index point-lookup results are kept in bounded
//! process-wide caches. These tests pin down the two properties that make those
//! caches safe: a lookup always reflects later writes, and concurrent readers
//! never observe a value from a different row or a stale snapshot.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed(db: &Db, rows: i64) {
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, gid TEXT NOT NULL, n INT64)")
        .expect("create table");
    db.execute(&format!(
        "INSERT INTO t SELECT value, 'gid-' || CAST(value AS TEXT), value % 17          FROM generate_series(1, {rows})"
    ))
    .expect("bulk insert");
    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("index gid");
    db.execute("CREATE INDEX idx_t_n ON t(n)").expect("index n");
}

fn ids_by_gid(db: &Db, gid: &str) -> Vec<i64> {
    db.execute_with_params(
        "SELECT id FROM t WHERE gid = $1",
        &[Value::Text(gid.to_string())],
    )
    .expect("point lookup")
    .rows()
    .iter()
    .map(|row| match row.values()[0] {
        Value::Int64(value) => value,
        ref other => panic!("unexpected id value: {other:?}"),
    })
    .collect()
}

fn count_rows(db: &Db) -> i64 {
    match db.execute("SELECT COUNT(*) FROM t").expect("count").rows()[0].values()[0] {
        Value::Int64(value) => value,
        ref other => panic!("unexpected count value: {other:?}"),
    }
}

#[test]
fn point_lookup_cache_reflects_insert_update_delete_and_reindex() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("cache-invalidation.ddb");
    let db = open(&path);
    seed(&db, 12_000);
    db.checkpoint_wal().expect("checkpoint");

    // Warm the directory, chunk, row, and index point-lookup caches.
    for _ in 0..3 {
        assert_eq!(ids_by_gid(&db, "gid-11987"), vec![11_987]);
        assert_eq!(ids_by_gid(&db, "gid-7"), vec![7]);
    }
    assert_eq!(count_rows(&db), 12_000);

    // INSERT: the new key must be visible immediately.
    db.execute("INSERT INTO t VALUES (12001, 'gid-12001', 3)")
        .expect("insert row");
    assert_eq!(ids_by_gid(&db, "gid-12001"), vec![12_001]);
    assert_eq!(count_rows(&db), 12_001);

    // UPDATE of an indexed key: the old key disappears, the new one resolves.
    db.execute("UPDATE t SET gid = 'gid-updated' WHERE id = 2")
        .expect("update key");
    assert_eq!(ids_by_gid(&db, "gid-updated"), vec![2]);
    assert!(ids_by_gid(&db, "gid-2").is_empty());
    // Re-reading the previously cached key still returns its own row.
    assert_eq!(ids_by_gid(&db, "gid-11987"), vec![11_987]);

    // UPDATE of a non-indexed column changes row content but not the key.
    db.execute("UPDATE t SET n = 999 WHERE id = 3")
        .expect("update payload");
    let rows = db
        .execute("SELECT n FROM t WHERE gid = 'gid-3'")
        .expect("payload lookup")
        .rows()
        .to_vec();
    assert_eq!(rows[0].values(), &[Value::Int64(999)]);

    // DELETE: the cached key must become empty.
    db.execute("DELETE FROM t WHERE id = 4")
        .expect("delete row");
    assert!(ids_by_gid(&db, "gid-4").is_empty());
    assert_eq!(count_rows(&db), 12_000);

    // DROP INDEX: lookups fall back to a scan and stay correct.
    db.execute("DROP INDEX idx_t_gid").expect("drop index");
    assert!(ids_by_gid(&db, "gid-4").is_empty());
    assert_eq!(ids_by_gid(&db, "gid-11987"), vec![11_987]);
    assert_eq!(ids_by_gid(&db, "gid-updated"), vec![2]);

    // Recreating the index rebuilds the snapshot; cached chunks keyed by the
    // previous snapshot identity must not leak into the new one.
    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("recreate index");
    assert_eq!(ids_by_gid(&db, "gid-11987"), vec![11_987]);
    assert_eq!(ids_by_gid(&db, "gid-updated"), vec![2]);
    assert!(ids_by_gid(&db, "gid-4").is_empty());
    db.checkpoint_wal().expect("checkpoint after dml");
    assert_eq!(count_rows(&db), 12_000);
}

#[test]
fn point_lookup_cache_reflects_checkpoint_compaction_and_reopen() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("cache-compaction.ddb");
    {
        let db = open(&path);
        seed(&db, 6_000);
        db.checkpoint_wal().expect("checkpoint");
        for _ in 0..3 {
            assert_eq!(ids_by_gid(&db, "gid-5000"), vec![5_000]);
        }
        db.execute("DELETE FROM t WHERE id <= 250")
            .expect("bulk delete");
        db.execute(
            "UPDATE t SET gid = 'gid-compacted-' || CAST(id AS TEXT) WHERE id BETWEEN 251 AND 300",
        )
        .expect("bulk update");
        // Compaction rewrites the paged-table manifest and its chunks, which
        // changes the cache identity for both tables and indexes.
        db.checkpoint_wal().expect("compaction checkpoint");
        assert_eq!(count_rows(&db), 5_750);
        assert!(ids_by_gid(&db, "gid-100").is_empty());
        assert_eq!(ids_by_gid(&db, "gid-compacted-275"), vec![275]);
        assert_eq!(ids_by_gid(&db, "gid-5000"), vec![5_000]);
    }

    let db = open(&path);
    assert_eq!(count_rows(&db), 5_750);
    assert!(ids_by_gid(&db, "gid-100").is_empty());
    assert_eq!(ids_by_gid(&db, "gid-compacted-275"), vec![275]);
    assert_eq!(ids_by_gid(&db, "gid-5000"), vec![5_000]);
}

#[test]
fn concurrent_readers_see_only_consistent_point_lookup_values() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("cache-concurrent.ddb");
    let config = DbConfig::default();
    {
        let db = Db::open_or_create(&path, config.clone()).expect("open seed");
        seed(&db, 4_000);
        db.checkpoint_wal().expect("checkpoint");
    }

    let stop = Arc::new(AtomicBool::new(false));
    let errors: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));

    let writer_stop = Arc::clone(&stop);
    let writer_errors = Arc::clone(&errors);
    let writer_path = path.clone();
    let writer_config = config.clone();
    let writer = std::thread::spawn(move || {
        let db = Db::open_or_create(&writer_path, writer_config).expect("open writer");
        let mut round = 0_i64;
        while !writer_stop.load(Ordering::Relaxed) {
            let id = 1 + (round % 2_000);
            let gid = format!("gid-{id}");
            let sql = format!("UPDATE t SET n = n + 1 WHERE gid = '{gid}'");
            if let Err(error) = db.execute(&sql) {
                writer_errors
                    .lock()
                    .expect("error lock")
                    .push(error.to_string());
                return;
            }
            if round % 32 == 0 {
                let _ = db.checkpoint_wal();
            }
            round += 1;
        }
    });

    let mut readers = Vec::new();
    for reader_id in 0..2_u32 {
        let reader_stop = Arc::clone(&stop);
        let reader_errors = Arc::clone(&errors);
        let reader_path = path.clone();
        let reader_config = config.clone();
        readers.push(std::thread::spawn(move || {
            let db = Db::open_or_create(&reader_path, reader_config).expect("open reader");
            // Row 3999 is never updated by the writer; every read must return
            // exactly its seeded value regardless of concurrent cache traffic.
            let stable = db
                .execute("SELECT n FROM t WHERE gid = 'gid-3999'")
                .expect("stable lookup");
            let stable_value = stable.rows().first().map(|row| row.values()[0].clone());
            if stable_value != Some(Value::Int64(3_999 % 17)) {
                reader_errors.lock().expect("error lock").push(format!(
                    "reader {reader_id}: wrong stable value {stable_value:?}"
                ));
                return;
            }
            let mut iteration = 0_i64;
            while !reader_stop.load(Ordering::Relaxed) {
                let id = 1 + (iteration % 2_000);
                let gid = format!("gid-{id}");
                let result = db
                    .execute_with_params(
                        "SELECT id, n FROM t WHERE gid = $1",
                        &[Value::Text(gid.clone())],
                    )
                    .expect("reader point lookup");
                let Some(row) = result.rows().first() else {
                    reader_errors
                        .lock()
                        .expect("error lock")
                        .push(format!("reader {reader_id}: missing row for {gid}"));
                    return;
                };
                let matched = match (row.values()[0].clone(), row.values()[1].clone()) {
                    (Value::Int64(returned_id), Value::Int64(n)) => {
                        returned_id == id && n >= id % 17
                    }
                    other => {
                        reader_errors
                            .lock()
                            .expect("error lock")
                            .push(format!("reader {reader_id}: unexpected row {other:?}"));
                        return;
                    }
                };
                if !matched {
                    reader_errors
                        .lock()
                        .expect("error lock")
                        .push(format!("reader {reader_id}: inconsistent row for {gid}"));
                    return;
                }
                iteration += 1;
            }
        }));
    }

    let deadline = Instant::now() + Duration::from_millis(750);
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("join writer");
    for reader in readers {
        reader.join().expect("join reader");
    }
    let errors = errors.lock().expect("error lock");
    assert!(errors.is_empty(), "concurrent errors: {errors:?}");
}
