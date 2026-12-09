//! EXPLAIN/EXPLAIN ANALYZE must report the actual read dispatch path.

use decentdb::{Db, DbConfig, QueryResult, Value};

fn db() -> Db {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT);
         CREATE TABLE orders (id INT64 PRIMARY KEY, user_id INT64, amount INT64);
         CREATE TABLE metrics (grp TEXT, val INT64);
         CREATE TABLE docs (id INT64 PRIMARY KEY, title TEXT, body TEXT);
         CREATE INDEX idx_orders_user ON orders(user_id);
         CREATE INDEX idx_docs_fts ON docs USING fulltext(title, body)
             WITH (prefix = '2,3', stopwords = 'none');
         INSERT INTO users VALUES (1, 'Ada'), (2, 'Grace'), (3, 'Linus');
         INSERT INTO orders VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30);
         INSERT INTO metrics VALUES ('a', 1), ('a', 2), ('b', 10);
         INSERT INTO docs VALUES (1, 'Battery', 'durable battery'), (2, 'Sound', 'balanced sound');",
    )
    .unwrap();
    db
}

fn explain_lines(result: &QueryResult) -> Vec<String> {
    result
        .rows()
        .iter()
        .map(|row| match row.values().first() {
            Some(Value::Text(line)) => line.clone(),
            other => panic!("unexpected explain row {other:?}"),
        })
        .collect()
}

fn path_line(lines: &[String]) -> String {
    lines
        .iter()
        .find(|line| line.starts_with("Execution Path:"))
        .unwrap_or_else(|| panic!("missing Execution Path in {lines:?}"))
        .clone()
}

#[test]
fn explain_reports_planner_without_executing() {
    let db = db();
    let lines = explain_lines(&db.execute("EXPLAIN SELECT COUNT(*) FROM users").unwrap());
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("Execution: planner")),
        "missing planner dispatch note: {lines:?}"
    );
    assert!(
        !lines.iter().any(|line| line.starts_with("Actual Rows:")),
        "non-ANALYZE EXPLAIN must not execute: {lines:?}"
    );
}

#[test]
fn explain_analyze_reports_simple_count_path_and_rows() {
    let db = db();
    let lines = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT COUNT(*) FROM users")
            .unwrap(),
    );
    let path = path_line(&lines);
    assert!(path.contains("simple_count"), "unexpected path: {path}");
    assert!(lines.iter().any(|line| line == "Actual Rows: 1"));
    assert!(lines.iter().any(|line| line.starts_with("Actual Time:")));
    assert!(lines.iter().any(|line| line == "ANALYZE true"));
}

#[test]
fn explain_analyze_reports_index_projection_group_join_and_fulltext_paths() {
    let db = db();
    let cases = [
        (
            "SELECT id, name FROM users WHERE id = 1",
            "simple_indexed_projection",
        ),
        (
            "SELECT grp, SUM(val) AS total FROM metrics GROUP BY grp",
            "grouped",
        ),
        (
            "SELECT u.name, o.amount FROM users u JOIN orders o ON o.user_id = u.id",
            "join",
        ),
        (
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_fts', 'battery')",
            "full-text",
        ),
    ];
    for (sql, expected) in cases {
        let direct_rows = db.execute(sql).unwrap().rows().len();
        let lines = explain_lines(&db.execute(&format!("EXPLAIN ANALYZE {sql}")).unwrap());
        let path = path_line(&lines);
        assert!(
            path.contains(expected),
            "expected {expected:?} in path for {sql}, got {path}"
        );
        assert!(
            lines
                .iter()
                .any(|line| line == &format!("Actual Rows: {direct_rows}")),
            "row count mismatch for {sql}: {lines:?}"
        );
    }
}

#[test]
fn explain_analyze_reports_generic_fallback() {
    let db = db();
    let lines = explain_lines(
        &db.execute(
            "EXPLAIN ANALYZE SELECT id FROM users u \
             WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)",
        )
        .unwrap(),
    );
    let path = path_line(&lines);
    assert!(path.contains("generic"), "unexpected path: {path}");
    assert!(lines.iter().any(|line| line == "Actual Rows: 2"));
}

#[test]
fn explain_analyze_matches_fast_paths_disabled_dispatch_label() {
    let db = Db::open_or_create(
        ":memory:",
        DbConfig {
            disable_fast_paths: true,
            ..DbConfig::default()
        },
    )
    .unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO t VALUES (1), (2)").unwrap();
    let lines = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT COUNT(*) FROM t")
            .unwrap(),
    );
    let path = path_line(&lines);
    assert!(
        path.contains("fast paths disabled"),
        "unexpected path: {path}"
    );
}
