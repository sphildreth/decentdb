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
    let expected_path = if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        "generic (fast paths disabled)"
    } else {
        "simple_count"
    };
    assert!(
        path.contains(expected_path),
        "expected {expected_path:?} path, got: {path}"
    );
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
    let fast_paths_disabled = std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some();
    for (sql, expected) in cases {
        let direct_rows = db.execute(sql).unwrap().rows().len();
        let lines = explain_lines(&db.execute(&format!("EXPLAIN ANALYZE {sql}")).unwrap());
        let path = path_line(&lines);
        let expected = if fast_paths_disabled {
            "generic (fast paths disabled)"
        } else {
            expected
        };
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

fn persisted_explain_db(path: &std::path::Path) {
    // Eager materialization while seeding guarantees the snapshot writer sees
    // every table, including the small `orgs` table.
    let db = Db::open_or_create(
        path,
        DbConfig {
            defer_table_materialization: false,
            ..DbConfig::default()
        },
    )
    .expect("open db");
    db.execute(
        "CREATE TABLE people (id INT64 PRIMARY KEY, gid TEXT NOT NULL, bucket INT64 NOT NULL)",
    )
    .expect("create people");
    db.execute("CREATE TABLE orgs (id INT64 PRIMARY KEY, gid TEXT NOT NULL)")
        .expect("create orgs");
    let mut txn = db.transaction().expect("txn");
    let insert_person = txn
        .prepare("INSERT INTO people VALUES ($1, $2, $3)")
        .expect("prepare person");
    let insert_org = txn
        .prepare("INSERT INTO orgs VALUES ($1, $2)")
        .expect("prepare org");
    for id in 1..=30_000_i64 {
        insert_person
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("gid-{id}")),
                    Value::Int64(id % 17),
                ],
            )
            .expect("insert person");
    }
    for id in 1..=20_000_i64 {
        insert_org
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("org-{id}"))],
            )
            .expect("insert org");
    }
    txn.commit().expect("commit");
    db.execute("CREATE INDEX idx_people_gid ON people(gid)")
        .expect("people gid index");
    db.execute("CREATE INDEX idx_people_bucket ON people(bucket)")
        .expect("people bucket index");
    db.execute("CREATE INDEX idx_orgs_gid ON orgs(gid)")
        .expect("orgs gid index");
    // ANALYZE materializes the tables and marks every B-tree index dirty so
    // the next checkpoint persists a snapshot for each one.
    db.execute("ANALYZE people").expect("analyze people");
    db.execute("ANALYZE orgs").expect("analyze orgs");
    db.checkpoint_wal().expect("checkpoint");
}

#[test]
fn explain_analyze_cold_point_lookup_uses_persisted_index_snapshot() {
    let dir = tempfile::TempDir::new().expect("temp");
    let path = dir.path().join("explain_persisted.ddb");
    persisted_explain_db(&path);

    let db = Db::open_or_create(&path, DbConfig::default()).expect("cold reopen");
    let direct = db
        .execute("SELECT id FROM people WHERE gid = 'gid-29999'")
        .expect("direct");
    assert_eq!(direct.rows().len(), 1);

    let lines = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT id FROM people WHERE gid = 'gid-29999'")
            .unwrap(),
    );
    let path = path_line(&lines);
    assert!(
        path.contains("persisted_secondary_index_snapshot"),
        "EXPLAIN ANALYZE must use the persisted index snapshot, got {path} in {lines:?}"
    );
    assert!(
        lines.iter().any(|line| line == "Actual Rows: 1"),
        "{lines:?}"
    );

    // The point lookup must not rebuild the other index on the same table or
    // indexes on other tables: both must still be served from snapshots.
    let same_table = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT id FROM people WHERE bucket = 7 LIMIT 3")
            .unwrap(),
    );
    let same_table_path = path_line(&same_table);
    assert!(
        same_table_path.contains("persisted_secondary_index_snapshot"),
        "unrelated same-table index was materialized: {same_table_path} in {same_table:?}"
    );
    let other_table = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT id FROM orgs WHERE gid = 'org-19999'")
            .unwrap(),
    );
    let other_table_path = path_line(&other_table);
    assert!(
        other_table_path.contains("persisted_secondary_index_snapshot"),
        "unrelated table index was materialized: {other_table_path} in {other_table:?}"
    );
}

#[test]
fn explain_analyze_expression_lookup_materializes_only_the_required_index() {
    let dir = tempfile::TempDir::new().expect("temp");
    let path = dir.path().join("explain_expression.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute(
            "CREATE TABLE docs (id INT64 PRIMARY KEY, title TEXT NOT NULL, tag INT64 NOT NULL)",
        )
        .expect("create docs");
        let mut txn = db.transaction().expect("txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare");
        for id in 1..=5_000_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Text(format!("Title-{id}")),
                        Value::Int64(id % 11),
                    ],
                )
                .expect("insert");
        }
        txn.commit().expect("commit");
        db.execute("CREATE INDEX idx_docs_lower_title ON docs(lower(title))")
            .expect("expression index");
        db.execute("CREATE INDEX idx_docs_tag ON docs(tag)")
            .expect("tag index");
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("cold reopen");
    let lines = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT id FROM docs WHERE lower(title) = 'title-4321'")
            .unwrap(),
    );
    assert!(
        lines.iter().any(|line| line == "Actual Rows: 1"),
        "expression lookup rows: {lines:?}"
    );

    // Only the expression index may be materialized; the plain tag index must
    // still answer from its persisted snapshot.
    let plain = explain_lines(
        &db.execute("EXPLAIN ANALYZE SELECT id FROM docs WHERE tag = 3 LIMIT 2")
            .unwrap(),
    );
    let plain_path = path_line(&plain);
    assert!(
        plain_path.contains("persisted_secondary_index_snapshot"),
        "unrelated same-table index was materialized: {plain_path} in {plain:?}"
    );
}
