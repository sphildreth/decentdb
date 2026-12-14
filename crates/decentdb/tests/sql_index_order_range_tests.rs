//! B-tree index usage for ORDER BY ... LIMIT and range filters.

use decentdb::{Db, DbConfig, QueryResult, Value};

fn db(disabled: bool) -> Db {
    let config = DbConfig {
        disable_fast_paths: disabled,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute_batch(
        "CREATE TABLE customers (id INT64 PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE orders (
             id INT64 PRIMARY KEY,
             customer_id INT64 NOT NULL REFERENCES customers(id),
             order_date TIMESTAMP,
             total_cents INT64 NOT NULL
         );
         CREATE INDEX idx_orders_date ON orders(order_date);
         INSERT INTO customers VALUES (1, 'A'), (2, 'B'), (3, 'C');
         INSERT INTO orders VALUES
             (1, 1, '2026-01-01 00:00:00', 100),
             (2, 2, '2026-01-02 00:00:00', 200),
             (3, 3, '2026-02-01 00:00:00', 300),
             (4, 1, '2026-03-01 00:00:00', 400),
             (5, 2, NULL, 500),
             (6, 3, '2026-04-01 00:00:00', 600);",
    )
    .expect("seed db");
    db
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn explain_lines(db: &Db, sql: &str) -> Vec<String> {
    db.execute(&format!("EXPLAIN {sql}"))
        .expect("explain")
        .rows()
        .iter()
        .map(|row| match row.values().first() {
            Some(Value::Text(line)) => line.clone(),
            other => panic!("unexpected explain row {other:?}"),
        })
        .collect()
}

#[test]
fn explain_uses_index_order_scan_for_join_top_n() {
    let db = db(false);
    let lines = explain_lines(
        &db,
        "SELECT orders.id, customers.name, orders.order_date, orders.total_cents \
         FROM orders JOIN customers ON customers.id = orders.customer_id \
         ORDER BY orders.order_date DESC NULLS FIRST LIMIT 3",
    );
    let plan = lines.join("\n");
    assert!(
        plan.contains("IndexOrderScan(table=orders, index=idx_orders_date"),
        "expected index-order scan, got:\n{plan}"
    );
    assert!(
        !plan.contains("Sort(orders.order_date"),
        "top-N query should not require an explicit sort:\n{plan}"
    );
}

#[test]
fn explain_uses_index_range_scan_for_timestamp_predicate() {
    let db = db(false);
    let lines = explain_lines(
        &db,
        "SELECT COUNT(*), SUM(total_cents) FROM orders \
         WHERE order_date >= '2026-01-01 00:00:00'",
    );
    let plan = lines.join("\n");
    assert!(
        plan.contains("IndexRangeScan(table=orders, index=idx_orders_date"),
        "expected index range scan, got:\n{plan}"
    );
}

#[test]
fn indexed_top_n_matches_generic_executor() {
    let fast = db(false);
    let generic = db(true);
    let queries = [
        "SELECT orders.id, customers.name FROM orders \
         JOIN customers ON customers.id = orders.customer_id \
         ORDER BY orders.order_date DESC LIMIT 3",
        "SELECT orders.id, customers.name FROM orders \
         JOIN customers ON customers.id = orders.customer_id \
         ORDER BY orders.order_date ASC NULLS LAST LIMIT 2 OFFSET 1",
        "SELECT orders.id, orders.order_date FROM orders \
         ORDER BY orders.order_date DESC NULLS FIRST LIMIT 4",
        "SELECT orders.id, orders.order_date FROM orders \
         ORDER BY orders.order_date ASC NULLS LAST LIMIT 4",
    ];
    for sql in queries {
        let fast_rows = rows(&fast.execute(sql).expect("fast query"));
        let generic_rows = rows(&generic.execute(sql).expect("generic query"));
        assert_eq!(fast_rows, generic_rows, "diverged for: {sql}");
    }
}

#[test]
fn indexed_timestamp_range_aggregates_match_generic_executor() {
    let fast = db(false);
    let generic = db(true);
    let queries = [
        "SELECT COUNT(*), SUM(total_cents) FROM orders \
         WHERE order_date >= '2026-01-01 00:00:00'",
        "SELECT COUNT(*), SUM(total_cents) FROM orders \
         WHERE order_date > '2026-01-01 00:00:00' AND order_date <= '2026-02-01 00:00:00'",
        "SELECT COUNT(*), MIN(total_cents), MAX(total_cents) FROM orders \
         WHERE order_date BETWEEN '2026-01-01 00:00:00' AND '2026-03-01 00:00:00'",
    ];
    for sql in queries {
        let fast_rows = rows(&fast.execute(sql).expect("fast query"));
        let generic_rows = rows(&generic.execute(sql).expect("generic query"));
        assert_eq!(fast_rows, generic_rows, "diverged for: {sql}");
    }
}

#[test]
fn indexed_range_projection_and_top_n_results_are_correct() {
    let db = db(false);
    let recent = rows(
        &db.execute(
            "SELECT orders.id, customers.name, orders.order_date \
             FROM orders JOIN customers ON customers.id = orders.customer_id \
             ORDER BY orders.order_date DESC NULLS LAST LIMIT 2",
        )
        .expect("recent orders"),
    );
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0][0], Value::Int64(6));
    assert_eq!(recent[0][1], Value::Text("C".into()));
    assert_eq!(recent[1][0], Value::Int64(4));
    assert_eq!(recent[1][1], Value::Text("A".into()));

    let range = rows(
        &db.execute("SELECT id FROM orders WHERE order_date >= '2026-02-01 00:00:00' ORDER BY id")
            .expect("range query"),
    );
    assert_eq!(
        range,
        vec![
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
            vec![Value::Int64(6)]
        ]
    );
}
