//! Repeatable Finding-3 profile for single-row DML on a large indexed table.
//!
//! Run with:
//!   DDB_PROFILE_ROWS=1000000 cargo test -p decentdb \
//!     --release --test large_indexed_single_row_profile -- --ignored --nocapture

use std::time::Instant;

use decentdb::{Db, DbConfig, ProcessCoordinationMode, Value};
use tempfile::TempDir;

fn rows() -> i64 {
    std::env::var("DDB_PROFILE_ROWS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000_000)
}

fn customer_for(id: i64, customers: i64) -> i64 {
    if id % 10 == 0 {
        1
    } else {
        let x = ((id as u64).wrapping_mul(2_654_435_761).wrapping_add(42)) & 0xFFFF_FFFF;
        1 + (x % customers as u64) as i64
    }
}

fn run_profile() {
    let rows = rows();
    let customers = (rows / 20).max(500);
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("large-indexed-dml.ddb");
    let config = DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        write_queue_enabled: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).expect("open");

    let seed_started = Instant::now();
    db.execute("CREATE TABLE customers(id INTEGER PRIMARY KEY, region INTEGER NOT NULL)")
        .expect("create customers");
    db.execute(
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL REFERENCES customers(id), \
         cents INTEGER NOT NULL CHECK(cents>=0), created_at INTEGER NOT NULL, note TEXT, metadata TEXT NOT NULL)",
    )
    .expect("create orders");
    {
        let mut txn = db.transaction().expect("seed transaction");
        let customer_insert = txn
            .prepare("INSERT INTO customers VALUES ($1, $2)")
            .expect("prepare customer insert");
        for id in 1..=customers {
            customer_insert
                .execute_in(&mut txn, &[Value::Int64(id), Value::Int64((id - 1) % 8)])
                .expect("insert customer");
        }
        let order_insert = txn
            .prepare("INSERT INTO orders VALUES ($1, $2, $3, $4, $5, $6)")
            .expect("prepare order insert");
        for id in 1..=rows {
            order_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Int64(customer_for(id, customers)),
                        Value::Int64(id % 100_000),
                        Value::Int64(id),
                        Value::Text(format!("note-{id}")),
                        Value::Text(format!("{{\"tier\":{}}}", id % 4)),
                    ],
                )
                .expect("insert order");
        }
        txn.commit().expect("commit seed");
    }
    db.execute("CREATE INDEX orders_customer ON orders(customer_id, id)")
        .expect("create composite index");
    let seed_elapsed = seed_started.elapsed();
    // Match the reporter's phase order: warm read paths hydrate the runtime
    // indexes before the write benchmark begins.
    for sql in [
        "SELECT * FROM orders WHERE id = 1",
        "SELECT * FROM orders WHERE customer_id = 1 LIMIT 1",
        "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id",
        "SELECT COUNT(*), SUM(cents) FROM orders",
    ] {
        db.execute(sql).expect("warm read");
    }

    let mut begin_times = Vec::new();
    let mut insert_times = Vec::new();
    let mut commit_times = Vec::new();
    let total_started = Instant::now();
    for offset in 1..=30_i64 {
        let id = rows + offset;
        let values = [
            Value::Int64(id),
            Value::Int64(customer_for(id, customers)),
            Value::Int64(id % 100_000),
            Value::Int64(id),
            Value::Text(format!("note-{id}")),
            Value::Text(format!("{{\"tier\":{}}}", id % 4)),
        ];
        let started = Instant::now();
        db.execute("BEGIN").expect("begin");
        begin_times.push(started.elapsed());
        let started = Instant::now();
        db.execute_with_params(
            "INSERT INTO orders VALUES ($1, $2, $3, $4, $5, $6)",
            &values,
        )
        .expect("insert order");
        insert_times.push(started.elapsed());
        let started = Instant::now();
        db.execute("COMMIT").expect("commit");
        commit_times.push(started.elapsed());
    }
    let write_elapsed = total_started.elapsed();

    let started = Instant::now();
    db.execute("BEGIN").expect("begin update");
    let updated = db
        .execute_with_params(
            "UPDATE orders SET cents=cents+1 WHERE id>$1",
            &[Value::Int64(rows)],
        )
        .expect("update batch");
    db.execute("COMMIT").expect("commit update");
    let update_elapsed = started.elapsed();

    let started = Instant::now();
    db.execute("BEGIN").expect("begin delete");
    let deleted = db
        .execute_with_params("DELETE FROM orders WHERE id>$1", &[Value::Int64(rows)])
        .expect("delete batch");
    db.execute("COMMIT").expect("commit delete");
    let delete_elapsed = started.elapsed();

    let sorted = |values: &mut Vec<std::time::Duration>| {
        values.sort_unstable();
        values[(values.len() - 1) / 2]
    };
    println!(
        "FINDING3 rows={rows} customers={customers} seed={seed_elapsed:?} \
         single_total={write_elapsed:?} begin_p50={:?} insert_p50={:?} commit_p50={:?} \
         update_batch={update_elapsed:?} updated={} delete_batch={delete_elapsed:?} deleted={}",
        sorted(&mut begin_times),
        sorted(&mut insert_times),
        sorted(&mut commit_times),
        updated.affected_rows(),
        deleted.affected_rows()
    );

    // Durability/index consistency check after the workload.
    drop(db);
    let db = Db::open_or_create(&path, config).expect("reopen");
    let count = db
        .execute("SELECT COUNT(*) FROM orders")
        .expect("count")
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(count, Value::Int64(rows));
    db.verify_index("orders_customer")
        .expect("verify composite index");
    let index_count = db
        .execute("SELECT COUNT(*) FROM orders WHERE customer_id=1")
        .expect("indexed count")
        .rows()[0]
        .values()[0]
        .clone();
    assert!(matches!(index_count, Value::Int64(value) if value > 0));
}

#[test]
#[ignore = "1M-row Finding-3 DML latency profile"]
fn profile_large_indexed_single_row_dml() {
    run_profile();
}

#[test]
fn indexed_paged_table_single_row_dml_reopens_consistently() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("paged-dml-consistency.ddb");
    let config = DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        write_queue_enabled: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).expect("open");
    db.execute("CREATE TABLE customers(id INTEGER PRIMARY KEY, region INTEGER NOT NULL)")
        .unwrap();
    db.execute(
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL REFERENCES customers(id), \
         cents INTEGER NOT NULL, created_at INTEGER NOT NULL, note TEXT, metadata TEXT NOT NULL)",
    )
    .unwrap();
    {
        let mut txn = db.transaction().unwrap();
        let ci = txn
            .prepare("INSERT INTO customers VALUES ($1, $2)")
            .unwrap();
        for id in 1..=512_i64 {
            ci.execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id % 8)])
                .unwrap();
        }
        let oi = txn
            .prepare("INSERT INTO orders VALUES ($1, $2, $3, $4, $5, $6)")
            .unwrap();
        for id in 1..=5000_i64 {
            oi.execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64((id % 512) + 1),
                    Value::Int64(id % 1000),
                    Value::Int64(id),
                    Value::Text("note".into()),
                    Value::Text("{}".into()),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }
    db.execute("CREATE INDEX orders_customer ON orders(customer_id, id)")
        .unwrap();

    db.execute("INSERT INTO orders VALUES (5001, 1, 7, 5001, 'single', '{}')")
        .unwrap();
    db.execute("UPDATE orders SET cents=9 WHERE id=5001")
        .unwrap();
    db.execute("DELETE FROM orders WHERE id=5001").unwrap();
    drop(db);

    let db = Db::open_or_create(&path, config).expect("reopen");
    db.verify_index("orders_customer")
        .expect("verify composite index");
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM orders").unwrap().rows()[0].values()[0],
        Value::Int64(5000)
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM orders WHERE customer_id=1 AND id<=1000")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(1)
    );
}

#[test]
fn point_lookups_on_large_paged_table_handle_misses_and_tombstones_after_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("large-point-miss.ddb");
    let config = DbConfig {
        temp_dir: dir.path().to_path_buf(),
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).expect("open");
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER NOT NULL)")
        .unwrap();
    {
        let mut txn = db.transaction().unwrap();
        let insert = txn.prepare("INSERT INTO items VALUES ($1, $2)").unwrap();
        for id in 1..=5000_i64 {
            insert
                .execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id * 10)])
                .unwrap();
        }
        txn.commit().unwrap();
    }

    // Same-handle lookups (cached manifest path).
    for miss_id in [-5_i64, 0, 5001, 999_999] {
        let rows = db
            .execute_with_params(
                "SELECT val FROM items WHERE id = $1",
                &[Value::Int64(miss_id)],
            )
            .unwrap();
        assert!(rows.rows().is_empty(), "expected miss for id={miss_id}");
    }
    assert_eq!(
        db.execute_with_params("SELECT val FROM items WHERE id = $1", &[Value::Int64(2500)])
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(25_000)
    );

    // Delete an interior row (tombstone) and update another (overlay), then reopen cold.
    db.execute("DELETE FROM items WHERE id = 2500").unwrap();
    db.execute("UPDATE items SET val = 99999 WHERE id = 2501")
        .unwrap();
    drop(db);

    let db = Db::open_or_create(&path, config).expect("reopen");
    // Repeated misses after cold reopen exercise cached chunk row-id bounds.
    for _ in 0..50 {
        for miss_id in [-10_i64, 0, 2500, 5001, 1_000_001] {
            let rows = db
                .execute_with_params(
                    "SELECT val FROM items WHERE id = $1",
                    &[Value::Int64(miss_id)],
                )
                .unwrap();
            assert!(
                rows.rows().is_empty(),
                "expected miss after reopen for id={miss_id}"
            );
        }
    }
    assert_eq!(
        db.execute_with_params("SELECT val FROM items WHERE id = $1", &[Value::Int64(2499)])
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(24_990)
    );
    assert_eq!(
        db.execute_with_params("SELECT val FROM items WHERE id = $1", &[Value::Int64(2501)])
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(99_999)
    );
}
