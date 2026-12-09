//! Cost-based join-order and join-algorithm planner tests.

use std::time::{Duration, Instant};

use decentdb::{Db, DbConfig, QueryResult, Value};

fn mem_db() -> Db {
    Db::open_or_create(":memory:", DbConfig::default()).unwrap()
}

fn seed(db: &Db) {
    db.execute_batch(
        "CREATE TABLE customers (id INT64 PRIMARY KEY, name TEXT);
         CREATE TABLE products (id INT64 PRIMARY KEY, name TEXT, category TEXT);
         CREATE TABLE orders (id INT64 PRIMARY KEY, customer_id INT64, order_date TIMESTAMP);
         CREATE TABLE order_items (id INT64 PRIMARY KEY, order_id INT64, product_id INT64, qty INT64);
         CREATE INDEX idx_orders_customer ON orders(customer_id);
         CREATE INDEX idx_items_order ON order_items(order_id);
         CREATE INDEX idx_items_product ON order_items(product_id);
         INSERT INTO customers VALUES (1,'A'),(2,'B'),(3,'C');
         INSERT INTO products VALUES (1,'P1','X'),(2,'P2','Y');
         INSERT INTO orders VALUES (1,1,'2026-01-01'),(2,2,'2026-01-02'),(3,1,'2026-01-03');
         INSERT INTO order_items VALUES (1,1,1,2),(2,1,2,1),(3,2,1,3),(4,3,2,1);
         ANALYZE;",
    )
    .unwrap();
}

fn explain(db: &Db, sql: &str) -> String {
    db.execute(&format!("EXPLAIN {sql}"))
        .unwrap()
        .explain_lines()
        .join("\n")
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

#[test]
fn explicit_inner_join_chain_is_reordered_with_indexed_joins() {
    let db = mem_db();
    seed(&db);
    let plan = explain(
        &db,
        "SELECT c.name, p.name, oi.qty \
         FROM customers c \
         JOIN orders o ON o.customer_id = c.id \
         JOIN order_items oi ON oi.order_id = o.id \
         JOIN products p ON p.id = oi.product_id \
         WHERE c.id = 1",
    );
    assert!(
        plan.contains("IndexedJoin"),
        "expected indexed joins:\n{plan}"
    );
    assert!(
        !plan.contains("NestedLoopJoin"),
        "expected a reordered index-driven tree:\n{plan}"
    );
    assert!(
        plan.contains("(c.id = 1)"),
        "residual filter was dropped:\n{plan}"
    );
    assert!(
        plan.contains("(o.customer_id = c.id)")
            && plan.contains("(oi.order_id = o.id)")
            && plan.contains("(p.id = oi.product_id)"),
        "join predicates were dropped:\n{plan}"
    );
}

#[test]
fn comma_separated_join_plan_is_bounded_and_index_driven() {
    let db = mem_db();
    seed(&db);
    let plan = explain(
        &db,
        "SELECT c.name, p.name FROM customers c, orders o, order_items oi, products p \
         WHERE o.customer_id = c.id AND oi.order_id = o.id \
           AND p.id = oi.product_id AND c.id = 1",
    );
    assert!(
        plan.contains("IndexedJoin"),
        "expected indexed joins:\n{plan}"
    );
    assert!(
        !plan.contains("NestedLoopJoin"),
        "unexpected nested loop:\n{plan}"
    );
    assert!(
        plan.contains("(c.id = 1)"),
        "residual filter missing:\n{plan}"
    );
}

#[test]
fn wide_join_search_uses_greedy_fallback_within_budget() {
    let db = mem_db();
    seed(&db);
    let mut sql =
        String::from("EXPLAIN SELECT c.id FROM customers c, orders o, order_items oi, products p");
    for index in 0..8 {
        db.execute(&format!(
            "CREATE TABLE extra_{index} (id INT64 PRIMARY KEY, ref_id INT64, val INT64)"
        ))
        .unwrap();
        db.execute(&format!(
            "INSERT INTO extra_{index} VALUES (1, {index}, {index})"
        ))
        .unwrap();
        sql.push_str(&format!(", extra_{index} e{index}"));
    }
    sql.push_str(
        " WHERE o.customer_id = c.id AND oi.order_id = o.id \
          AND p.id = oi.product_id AND e0.ref_id = c.id \
          AND e1.ref_id = e0.id AND e2.ref_id = e1.id AND e3.ref_id = e2.id \
          AND e4.ref_id = e3.id AND e5.ref_id = e4.id AND e6.ref_id = e5.id \
          AND e7.ref_id = e6.id",
    );
    let started = Instant::now();
    let plan = db.execute(&sql).unwrap().explain_lines().join("\n");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "planning exceeded the bounded search budget: {:?}",
        started.elapsed()
    );
    assert!(!plan.is_empty());
}

#[test]
fn reordered_results_match_generic_executor() {
    let db = mem_db();
    seed(&db);
    let generic = Db::open_or_create(
        ":memory:",
        DbConfig {
            disable_fast_paths: true,
            ..DbConfig::default()
        },
    )
    .unwrap();
    generic.execute_batch(
        "CREATE TABLE customers (id INT64 PRIMARY KEY, name TEXT);
         CREATE TABLE products (id INT64 PRIMARY KEY, name TEXT, category TEXT);
         CREATE TABLE orders (id INT64 PRIMARY KEY, customer_id INT64, order_date TIMESTAMP);
         CREATE TABLE order_items (id INT64 PRIMARY KEY, order_id INT64, product_id INT64, qty INT64);
         INSERT INTO customers VALUES (1,'A'),(2,'B'),(3,'C');
         INSERT INTO products VALUES (1,'P1','X'),(2,'P2','Y');
         INSERT INTO orders VALUES (1,1,'2026-01-01'),(2,2,'2026-01-02'),(3,1,'2026-01-03');
         INSERT INTO order_items VALUES (1,1,1,2),(2,1,2,1),(3,2,1,3),(4,3,2,1);",
    )
    .unwrap();
    let sql = "SELECT c.name, p.name, SUM(oi.qty) AS qty \
               FROM customers c \
               JOIN orders o ON o.customer_id = c.id \
               JOIN order_items oi ON oi.order_id = o.id \
               JOIN products p ON p.id = oi.product_id \
               WHERE c.id = 1 \
               GROUP BY c.name, p.name ORDER BY p.name";
    let fast = rows(&db.execute(sql).unwrap());
    let generic_rows = rows(&generic.execute(sql).unwrap());
    assert_eq!(fast, generic_rows);
    assert_eq!(fast.len(), 2);
}

#[test]
fn statistics_absent_falls_back_to_heuristic_without_changing_results() {
    let db = mem_db();
    db.execute_batch(
        "CREATE TABLE a (id INT64 PRIMARY KEY, val INT64);
         CREATE TABLE b (id INT64 PRIMARY KEY, a_id INT64, val INT64);
         CREATE TABLE c (id INT64 PRIMARY KEY, b_id INT64, val INT64);
         CREATE INDEX idx_b_a ON b(a_id);
         CREATE INDEX idx_c_b ON c(b_id);
         INSERT INTO a VALUES (1,10),(2,20);
         INSERT INTO b VALUES (1,1,5),(2,2,7);
         INSERT INTO c VALUES (1,1,3),(2,2,4);",
    )
    .unwrap();
    let plan = explain(
        &db,
        "SELECT a.val FROM a JOIN b ON b.a_id = a.id JOIN c ON c.b_id = b.id",
    );
    assert!(plan.contains("IndexedJoin"), "unexpected plan:\n{plan}");
    let result = rows(
        &db.execute(
            "SELECT a.val, b.val, c.val FROM a \
             JOIN b ON b.a_id = a.id JOIN c ON c.b_id = b.id ORDER BY a.id",
        )
        .unwrap(),
    );
    assert_eq!(result.len(), 2);
}
