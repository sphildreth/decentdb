//! Regression tests for out-of-order `INTEGER PRIMARY KEY` bulk inserts
//! (DDB-96).
//!
//! Paged row storage keeps rows sorted by row ID. Inserting descending primary
//! keys used to shift the entire sparse row directory on every insert, making a
//! bulk load O(N^2). The sparse directory now buffers out-of-order rows and
//! merges them in sorted batches, so per-chunk throughput stays flat.

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 100_000;
const CHUNK: i64 = 25_000;

fn strict_wall_clock_assertions_enabled() -> bool {
    std::env::var_os("DECENTDB_SANITIZER").is_none()
        && std::env::var_os("LLVM_PROFILE_FILE").is_none()
}

#[test]
fn descending_integer_primary_key_bulk_insert_keeps_flat_chunk_timings() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("out-of-order-pk.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create table");

    let mut chunk_timings = Vec::new();
    let mut txn = db.transaction().expect("transaction");
    let stmt = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    let mut chunk_start = Instant::now();
    for index in 0..ROWS {
        // Descending keys: every row is smaller than every previously inserted
        // key, the worst case for a sorted directory insertion.
        let key = ROWS - index;
        stmt.execute_in(
            &mut txn,
            &[Value::Int64(key), Value::Text(format!("value-{key}"))],
        )
        .expect("insert row");
        if (index + 1) % CHUNK == 0 {
            let elapsed = chunk_start.elapsed();
            eprintln!("DDB-96 chunk {}: {elapsed:?}", (index + 1) / CHUNK);
            chunk_timings.push(elapsed);
            chunk_start = Instant::now();
        }
    }
    txn.commit().expect("commit");

    assert_eq!(
        db.execute("SELECT COUNT(*) FROM t")
            .expect("count rows")
            .rows()[0]
            .values(),
        &[Value::Int64(ROWS)]
    );
    assert_eq!(
        db.execute("SELECT v FROM t WHERE id = 1")
            .expect("lookup smallest key")
            .rows()[0]
            .values(),
        &[Value::Text("value-1".into())]
    );
    assert_eq!(
        db.execute(&format!("SELECT v FROM t WHERE id = {ROWS}"))
            .expect("lookup largest key")
            .rows()[0]
            .values(),
        &[Value::Text(format!("value-{ROWS}"))]
    );

    let first = chunk_timings.first().copied().unwrap_or_default();
    let last = chunk_timings.last().copied().unwrap_or_default();
    if strict_wall_clock_assertions_enabled() && !first.is_zero() {
        assert!(
            last <= first.saturating_mul(2),
            "last chunk {last:?} should stay within 2x of the first chunk {first:?}; \
             timings: {chunk_timings:?}"
        );
        assert!(
            last < Duration::from_secs(2),
            "descending PK chunk should not degrade quadratically: {last:?}"
        );
    }
}

#[test]
fn out_of_order_primary_keys_remain_ordered_and_unique() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create table");
    let mut txn = db.transaction().expect("transaction");
    let stmt = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    for key in [7_i64, 2, 9, 1, 5, 3, 8, 4, 6] {
        stmt.execute_in(
            &mut txn,
            &[Value::Int64(key), Value::Text(format!("v{key}"))],
        )
        .expect("insert row");
    }
    txn.commit().expect("commit");

    let rows = db
        .execute("SELECT id FROM t ORDER BY id")
        .expect("ordered select")
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        (1..=9).map(Value::Int64).collect::<Vec<_>>(),
        "rows must be stored and scanned in ascending row-id order"
    );
    assert!(
        db.execute("INSERT INTO t VALUES (5, 'duplicate')").is_err(),
        "primary key uniqueness must still be enforced"
    );
}
