//! Repeatable ignored 1M-row fixture for DDB-133 bounded composite ranges.
//!
//! Run with:
//!   cargo test -p decentdb --test sql_composite_range_benchmark -- --ignored --nocapture
//!
//! The fixture records warm latency and EXPLAIN / EXPLAIN ANALYZE output for the
//! equality-prefix + trailing-range query and the ROW_NUMBER window query. The
//! `*_scan_baseline` queries force a plain scan/filter path using an expression
//! predicate so the same fixture also reports a before-style baseline.

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 1_000_000;

fn seed(db: &Db) {
    db.execute("CREATE TABLE customers (id INT64 PRIMARY KEY)")
        .expect("create customers");
    db.execute("INSERT INTO customers VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10)")
        .expect("seed customers");
    db.execute(
        "CREATE TABLE orders (
             id INTEGER PRIMARY KEY,
             customer_id INT64 NOT NULL REFERENCES customers(id),
             cents INT64 NOT NULL
         )",
    )
    .expect("create orders");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO orders VALUES ($1, $2, $3)")
        .expect("prepare");
    for id in 1..=ROWS {
        let customer_id = if id <= 100_000 {
            1
        } else {
            2 + (id - 100_001) % 9
        };
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(customer_id),
                    Value::Int64(id % 1000),
                ],
            )
            .expect("insert");
    }
    txn.commit().expect("commit");
}

fn create_composite_index(db: &Db) {
    db.execute("CREATE INDEX orders_customer ON orders(customer_id, id)")
        .expect("create composite index");
}

fn result_len(db: &Db, sql: &str) -> usize {
    db.execute(sql).expect("query").rows().len()
}

fn warm_best(db: &Db, sql: &str, trials: usize) -> Duration {
    let _ = db.execute(sql).expect("warm query");
    let mut best = Duration::MAX;
    for _ in 0..trials {
        let started = Instant::now();
        let result = db.execute(sql).expect("query");
        best = best.min(started.elapsed());
        std::hint::black_box(result.rows().len());
    }
    best
}

fn explain(db: &Db, sql: &str, analyze: bool) -> String {
    let prefix = if analyze {
        "EXPLAIN ANALYZE"
    } else {
        "EXPLAIN"
    };
    db.execute(&format!("{prefix} {sql}"))
        .expect("explain")
        .rows()
        .iter()
        .flat_map(|row| row.values().iter())
        .filter_map(|value| match value {
            Value::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn report(db: &Db, label: &str) {
    let range = "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id";
    let window = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders \
                  WHERE customer_id = 1 AND id <= 1000 ORDER BY id";
    let range_scan = "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id <= 1000 ORDER BY id";
    let window_scan = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders \
                       WHERE customer_id + 0 = 1 AND id <= 1000 ORDER BY id";

    let range_rows = result_len(db, range);
    let window_rows = result_len(db, window);
    assert_eq!(range_rows, 1_000);
    assert_eq!(window_rows, 1_000);
    assert_eq!(result_len(db, range_scan), range_rows);
    assert_eq!(result_len(db, window_scan), window_rows);

    let range_best = warm_best(db, range, 5);
    let window_best = warm_best(db, window, 5);
    let baseline_range = warm_best(db, range_scan, 3);
    let baseline_window = warm_best(db, window_scan, 3);
    println!(
        "DDB-133 {label}: range={range_best:?} window={window_best:?} \
         scan_baseline_range={baseline_range:?} scan_baseline_window={baseline_window:?} rows={range_rows}"
    );
    println!(
        "DDB-133 {label} EXPLAIN range:\n{}",
        explain(db, range, false)
    );
    println!(
        "DDB-133 {label} EXPLAIN ANALYZE range:\n{}",
        explain(db, range, true)
    );
}

#[test]
#[ignore = "1M-row DDB-133 benchmark fixture"]
fn composite_range_runtime_1m_rows() {
    let db = Db::open_or_create(
        ":memory:",
        DbConfig {
            defer_table_materialization: false,
            paged_row_storage: false,
            ..DbConfig::default()
        },
    )
    .expect("open");
    seed(&db);
    create_composite_index(&db);
    report(&db, "runtime");
}

#[test]
#[ignore = "1M-row DDB-133 benchmark fixture"]
fn composite_range_persisted_1m_rows() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("orders-1m.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("seed db");
        seed(&db);
        db.checkpoint().expect("checkpoint seed");
    }
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("index db");
        create_composite_index(&db);
        db.checkpoint().expect("checkpoint index");
    }
    let db = Db::open_or_create(&path, DbConfig::default()).expect("query db");
    report(&db, "persisted");
}
