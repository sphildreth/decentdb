//! Ordered projection correctness for a deferred table.
//!
//! The deferred projection path may scan a persisted table in physical row-id
//! order when the requested primary-key order equals that order. These tests
//! verify the result with tombstones, updates and unsorted integer primary
//! keys, and through the prepared-statement path used by the Python driver.

use decentdb::{Db, DbConfig, ProcessCoordinationMode, Value};
use tempfile::TempDir;

fn config() -> DbConfig {
    DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        write_queue_enabled: false,
        ..DbConfig::default()
    }
}

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, config()).expect("open database")
}

fn ids_from_prepared(db: &Db, sql: &str) -> Vec<i64> {
    let statement = db.prepare(sql).expect("prepare query");
    statement
        .execute(&[])
        .expect("execute query")
        .rows()
        .iter()
        .map(|row| match row.values().first() {
            Some(Value::Int64(value)) => *value,
            other => panic!("expected an INT64 id, got {other:?}"),
        })
        .collect()
}

#[test]
fn ordered_projection_survives_checkpoint_tombstones_and_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("ordered.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
            .expect("create table");
        db.execute("INSERT INTO t SELECT value, 'row-' || CAST(value AS TEXT) FROM generate_series(1, 12000)")
            .expect("seed rows");
        db.execute("DELETE FROM t WHERE id % 11 = 0")
            .expect("delete rows");
        db.execute("UPDATE t SET payload = 'updated' WHERE id % 13 = 0")
            .expect("update rows");
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = open(&path);
    let expected: Vec<i64> = (1..=12000).filter(|id| id % 11 != 0).collect();

    assert_eq!(
        ids_from_prepared(&db, "SELECT id FROM t ORDER BY id"),
        expected
    );

    let mut descending = expected.clone();
    descending.reverse();
    assert_eq!(
        ids_from_prepared(&db, "SELECT id FROM t ORDER BY id DESC"),
        descending
    );

    assert_eq!(
        ids_from_prepared(&db, "SELECT id FROM t ORDER BY id LIMIT 25 OFFSET 7"),
        expected[7..32]
    );
}

#[test]
fn unsorted_integer_primary_keys_still_order_correctly() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("unsorted.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE u(id INT64 PRIMARY KEY, payload TEXT NOT NULL)")
            .expect("create table");
        // Deliberately insert in descending primary-key order. The storage row
        // id order then does not match the declared key and the deferred path
        // must fall back rather than claim a sorted scan.
        db.execute("INSERT INTO u SELECT 6000 - value, 'row-' || CAST(value AS TEXT) FROM generate_series(0, 5999)")
            .expect("seed rows");
        db.execute("DELETE FROM u WHERE id % 17 = 0")
            .expect("delete rows");
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = open(&path);
    let expected: Vec<i64> = (1..=6000).filter(|id| id % 17 != 0).collect();
    assert_eq!(
        ids_from_prepared(&db, "SELECT id FROM u ORDER BY id"),
        expected
    );
}
