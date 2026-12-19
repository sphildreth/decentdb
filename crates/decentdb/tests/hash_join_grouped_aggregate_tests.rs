//! Correctness of the hash-join grouped aggregate fast path.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open() -> (TempDir, Db) {
    let dir = TempDir::new().expect("tempdir");
    let db = Db::open_or_create(dir.path().join("join.ddb"), DbConfig::default())
        .expect("open database");
    db.execute("CREATE TABLE customers(id INTEGER PRIMARY KEY, region TEXT NOT NULL)")
        .expect("create customers");
    db.execute(
        "INSERT INTO customers SELECT value, \
           CASE value % 3 WHEN 0 THEN 'r0' WHEN 1 THEN 'r1' ELSE 'r2' END \
         FROM generate_series(1, 6)",
    )
    .expect("seed customers");
    db.execute("INSERT INTO customers VALUES (7, 'empty')")
        .expect("insert empty region");
    db.execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER, cents INTEGER)")
        .expect("create orders");
    db.execute(
        "INSERT INTO orders SELECT value, ((value - 1) % 6) + 1, value \
         FROM generate_series(1, 12)",
    )
    .expect("seed orders");
    db.execute("INSERT INTO orders VALUES (13, NULL, 100)")
        .expect("insert unmatched order");
    (dir, db)
}

fn grouped(db: &Db) -> Vec<(String, i64, i64)> {
    db.execute(
        "SELECT c.region, COUNT(*), SUM(o.cents) FROM orders o \
         JOIN customers c ON c.id = o.customer_id \
         GROUP BY c.region ORDER BY c.region",
    )
    .expect("grouped join")
    .rows()
    .iter()
    .map(|row| match row.values() {
        [Value::Text(region), Value::Int64(count), Value::Int64(sum)] => {
            (region.clone(), *count, *sum)
        }
        other => panic!("unexpected grouped row {other:?}"),
    })
    .collect()
}

#[test]
fn hash_join_grouped_aggregate_matches_expected_groups() {
    let (_dir, db) = open();
    assert_eq!(
        grouped(&db),
        vec![
            ("r0".to_string(), 4, 30),
            ("r1".to_string(), 4, 22),
            ("r2".to_string(), 4, 26),
        ]
    );
    // The unqualified form must group through the same path.
    assert_eq!(
        db.execute(
            "SELECT region, COUNT(*), SUM(cents) FROM orders \
             JOIN customers ON customers.id = orders.customer_id \
             GROUP BY region ORDER BY region"
        )
        .expect("unqualified grouped join")
        .rows()
        .len(),
        3
    );
}

#[test]
fn hash_join_grouped_aggregate_tracks_writes() {
    let (_dir, db) = open();
    db.execute("UPDATE orders SET cents = 10 WHERE id = 1")
        .expect("update");
    db.execute("DELETE FROM orders WHERE id = 7")
        .expect("delete");
    assert_eq!(
        grouped(&db),
        vec![
            ("r0".to_string(), 4, 30),
            ("r1".to_string(), 3, 24),
            ("r2".to_string(), 4, 26),
        ]
    );
}

#[test]
fn hash_join_grouped_aggregate_is_reported_as_fast_path() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let (_dir, db) = open();
    let lines: Vec<String> = db
        .execute(
            "EXPLAIN ANALYZE SELECT c.region, COUNT(*), SUM(o.cents) FROM orders o \
             JOIN customers c ON c.id = o.customer_id \
             GROUP BY c.region ORDER BY c.region",
        )
        .expect("explain analyze")
        .rows()
        .iter()
        .filter_map(|row| match row.values().first() {
            Some(Value::Text(line)) => Some(line.clone()),
            _ => None,
        })
        .collect();
    assert!(
        lines
            .iter()
            .any(|line| line == "Execution Path: fast-path hash_join_grouped_aggregate"),
        "unexpected execution path lines: {lines:?}"
    );
}
