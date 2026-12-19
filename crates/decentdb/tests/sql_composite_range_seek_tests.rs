//! Composite B-tree equality-prefix + trailing-range seeks (DDB-133).

use decentdb::{Db, DbConfig, QueryResult, Value};
use tempfile::TempDir;

const ROWS: i64 = 5_000;

fn config() -> DbConfig {
    DbConfig::default()
}

fn seed_schema(db: &Db) {
    db.execute_batch(
        "CREATE TABLE orders (
             id INTEGER PRIMARY KEY,
             customer_id INT64 NOT NULL,
             cents INT64 NOT NULL,
             note TEXT
         );
         CREATE TABLE metrics (
             id INTEGER PRIMARY KEY,
             customer_id INT64 NOT NULL,
             score INT64
         );",
    )
    .expect("create tables");
    let mut txn = db.transaction().expect("txn");
    let order_insert = txn
        .prepare("INSERT INTO orders VALUES ($1, $2, $3, $4)")
        .expect("prepare orders");
    let metric_insert = txn
        .prepare("INSERT INTO metrics VALUES ($1, $2, $3)")
        .expect("prepare metrics");
    for id in 1..=ROWS {
        let customer_id = (id - 1) % 5 + 1;
        order_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(customer_id),
                    Value::Int64((id * 37) % 1000),
                    Value::Text(format!("note-{id}")),
                ],
            )
            .expect("insert order");
        let score = if id % 7 == 0 {
            Value::Null
        } else {
            Value::Int64((id * 37) % 200)
        };
        metric_insert
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Int64(customer_id), score],
            )
            .expect("insert metric");
    }
    txn.commit().expect("commit seed");
}

fn create_indexes(db: &Db) {
    db.execute("CREATE INDEX idx_orders_customer_single ON orders(customer_id)")
        .expect("single-column customer index");
    db.execute("CREATE INDEX orders_customer ON orders(customer_id, id)")
        .expect("composite orders index");
    db.execute("CREATE INDEX metrics_customer_score ON metrics(customer_id, score)")
        .expect("composite metrics index");
}

fn in_memory(indexes: bool) -> Db {
    let db = Db::open_or_create(
        ":memory:",
        DbConfig {
            defer_table_materialization: false,
            paged_row_storage: false,
            ..config()
        },
    )
    .expect("open in-memory db");
    seed_schema(&db);
    if indexes {
        create_indexes(&db);
    }
    db
}

fn persisted(path: &std::path::Path, indexes: bool) -> Db {
    {
        let db = Db::open_or_create(path, config()).expect("seed persisted db");
        seed_schema(&db);
        db.checkpoint().expect("checkpoint seed");
    }
    if indexes {
        let db = Db::open_or_create(path, config()).expect("reopen for index build");
        create_indexes(&db);
        db.checkpoint().expect("checkpoint indexes");
    }
    Db::open_or_create(path, config()).expect("reopen query db")
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn explain_text(db: &Db, sql: &str) -> String {
    db.execute(&format!("EXPLAIN {sql}"))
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

fn explain_analyze_text(db: &Db, sql: &str) -> String {
    db.execute(&format!("EXPLAIN ANALYZE {sql}"))
        .expect("explain analyze")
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

fn range_cases() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id",
            "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id <= 1000 ORDER BY id",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 1 AND id < 500 ORDER BY id DESC",
            "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id < 500 ORDER BY id DESC",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 2 AND id >= 2500 ORDER BY id",
            "SELECT id FROM orders WHERE customer_id + 0 = 2 AND id >= 2500 ORDER BY id",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 3 AND id > 2500 AND id < 2600 ORDER BY id DESC",
            "SELECT id FROM orders WHERE customer_id + 0 = 3 AND id > 2500 AND id < 2600 ORDER BY id DESC",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 4 AND id BETWEEN 100 AND 300 ORDER BY id",
            "SELECT id FROM orders WHERE customer_id + 0 = 4 AND id BETWEEN 100 AND 300 ORDER BY id",
        ),
        (
            "SELECT id, cents FROM orders WHERE customer_id = 5 AND id BETWEEN 50 AND 500 ORDER BY id DESC LIMIT 17 OFFSET 3",
            "SELECT id, cents FROM orders WHERE customer_id + 0 = 5 AND id BETWEEN 50 AND 500 ORDER BY id DESC LIMIT 17 OFFSET 3",
        ),
        (
            "SELECT * FROM orders WHERE customer_id = 1 AND id >= 1000 ORDER BY id",
            "SELECT * FROM orders WHERE customer_id + 0 = 1 AND id >= 1000 ORDER BY id",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 1 AND id BETWEEN 1000 AND 1 ORDER BY id",
            "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id BETWEEN 1000 AND 1 ORDER BY id",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 1 AND id > 100000 ORDER BY id",
            "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id > 100000 ORDER BY id",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 1 AND id < 0 ORDER BY id",
            "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id < 0 ORDER BY id",
        ),
        (
            "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000",
            "SELECT id FROM orders WHERE customer_id + 0 = 1 AND id <= 1000",
        ),
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders WHERE customer_id + 0 = 1 AND id <= 1000 ORDER BY id",
        ),
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) FROM orders WHERE customer_id = 2 AND id BETWEEN 100 AND 500 ORDER BY id",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) FROM orders WHERE customer_id + 0 = 2 AND id BETWEEN 100 AND 500 ORDER BY id",
        ),
        (
            "SELECT id FROM metrics WHERE customer_id = 1 AND score <= 100 ORDER BY score",
            "SELECT id FROM metrics WHERE customer_id + 0 = 1 AND score <= 100 ORDER BY score",
        ),
        (
            "SELECT id FROM metrics WHERE customer_id = 1 AND score >= 100 ORDER BY score DESC",
            "SELECT id FROM metrics WHERE customer_id + 0 = 1 AND score >= 100 ORDER BY score DESC",
        ),
        (
            "SELECT id FROM metrics WHERE customer_id = 2 AND score BETWEEN 30 AND 70 ORDER BY score, id",
            "SELECT id FROM metrics WHERE customer_id + 0 = 2 AND score BETWEEN 30 AND 70 ORDER BY score, id",
        ),
        (
            "SELECT id, score FROM metrics WHERE customer_id = 3 AND score > 50 ORDER BY score DESC",
            "SELECT id, score FROM metrics WHERE customer_id + 0 = 3 AND score > 50 ORDER BY score DESC",
        ),
    ]
}

#[test]
fn runtime_composite_range_seeks_match_unindexed_execution() {
    let fast = in_memory(true);
    let generic = in_memory(false);
    for (indexed_sql, generic_sql) in range_cases() {
        let indexed = rows(&fast.execute(indexed_sql).expect("indexed query"));
        let expected = rows(&generic.execute(generic_sql).expect("generic query"));
        assert_eq!(indexed, expected, "diverged for: {indexed_sql}");
    }
}

#[test]
fn runtime_explain_prefers_composite_range_and_elides_sort() {
    let db = in_memory(true);
    let analyzed = explain_analyze_text(
        &db,
        "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id",
    );
    let expected_path = if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        "generic (fast paths disabled)"
    } else {
        "fast-path simple_filtered_projection"
    };
    assert!(
        analyzed.contains(expected_path),
        "expected {expected_path:?} execution path, got:\n{analyzed}"
    );
    for sql in [
        "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id",
        "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id DESC",
    ] {
        let plan = explain_text(&db, sql);
        assert!(
            plan.contains("IndexRangeScan(table=orders, index=orders_customer"),
            "expected composite range scan, got:\n{plan}"
        );
        assert!(
            !plan.contains("idx_orders_customer_single"),
            "single-column equality index must lose to the composite range index:\n{plan}"
        );
        assert!(
            !plan.contains("Sort("),
            "composite ordered range already satisfies ORDER BY:\n{plan}"
        );
    }
    let window_plan = explain_text(
        &db,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders \
         WHERE customer_id = 1 AND id <= 1000 ORDER BY id",
    );
    assert!(
        window_plan.contains("IndexRangeScan(table=orders, index=orders_customer"),
        "window query must use composite range scan:\n{window_plan}"
    );
    assert!(
        !window_plan.contains("Sort("),
        "window query outer ORDER BY should elide Sort:\n{window_plan}"
    );
}

#[test]
fn persisted_composite_range_seeks_match_unindexed_execution() {
    let dir = TempDir::new().expect("temp");
    let fast = persisted(&dir.path().join("fast.ddb"), true);
    let generic = persisted(&dir.path().join("generic.ddb"), false);
    for (indexed_sql, generic_sql) in range_cases() {
        let indexed = rows(&fast.execute(indexed_sql).expect("indexed query"));
        let expected = rows(&generic.execute(generic_sql).expect("generic query"));
        assert_eq!(indexed, expected, "diverged for: {indexed_sql}");
    }
}

#[test]
fn persisted_range_query_uses_native_index_path() {
    let dir = TempDir::new().expect("temp");
    let db = persisted(&dir.path().join("path.ddb"), true);
    let sql = "SELECT id FROM orders WHERE customer_id = 1 AND id <= 1000 ORDER BY id";
    let plan = explain_text(&db, sql);
    assert!(
        plan.contains("IndexRangeScan(table=orders, index=orders_customer"),
        "expected composite range scan, got:\n{plan}"
    );
    assert!(!plan.contains("Sort("), "expected elided Sort:\n{plan}");
    let analyzed = explain_analyze_text(&db, sql);
    assert!(
        analyzed.contains("fast-path persisted_secondary_index_snapshot"),
        "expected persisted native secondary path:\n{analyzed}"
    );
    let window = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders \
                  WHERE customer_id = 1 AND id <= 1000 ORDER BY id";
    let analyzed_window = explain_analyze_text(&db, window);
    assert!(
        analyzed_window.contains("fast-path persisted_secondary_index_snapshot"),
        "expected persisted native secondary path for the window query:\n{analyzed_window}"
    );
}
