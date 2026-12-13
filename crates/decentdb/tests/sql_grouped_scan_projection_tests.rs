//! Paged grouped-scan projection pushdown correctness (DDB-113).
//!
//! These tests exercise the persisted grouped-scan fast paths: column
//! projection into paged chunks, zero-allocation group-key probing, direct
//! column group keys, and grouped numeric aggregates. Every expectation is
//! derived from a full-row scan in the same test, so the fast path is compared
//! against the authoritative engine semantics rather than hard-coded guesses.

use std::collections::BTreeMap;

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed(db: &Db) {
    db.execute(
        "CREATE TABLE t(id INT64 PRIMARY KEY, tag TEXT, narrow INT64, wide TEXT, score INT64, extra TEXT)",
    )
    .expect("create table");
    db.execute(
        "INSERT INTO t SELECT value, \
           CASE WHEN value % 5 = 0 THEN NULL ELSE 'tag-' || CAST(value % 4 AS TEXT) END, \
           value % 7, \
           repeat('w', 400), \
           value % 97, \
           'extra-' || CAST(value % 13 AS TEXT) \
         FROM generate_series(1, 6000)",
    )
    .expect("seed rows");
    // Exercise both in-payload tombstones and overlay chunks.
    db.execute("DELETE FROM t WHERE id % 23 = 0")
        .expect("delete rows");
    db.execute("UPDATE t SET tag = 'updated' WHERE id % 29 = 0")
        .expect("update tag");
    db.execute("UPDATE t SET score = score + 1000 WHERE id % 31 = 0")
        .expect("update score");
    db.checkpoint_wal().expect("checkpoint");
}

fn value_key(value: &Value) -> String {
    match value {
        Value::Null => "<null>".to_string(),
        Value::Int64(value) => format!("i:{value}"),
        Value::Text(value) => format!("t:{value}"),
        Value::Float64(value) => format!("f:{:016x}", value.to_bits()),
        other => format!("v:{other:?}"),
    }
}

fn result_groups(db: &Db, sql: &str, key_columns: usize) -> BTreeMap<Vec<String>, Vec<String>> {
    let result = db.execute(sql).expect("grouped query");
    let mut groups = BTreeMap::new();
    for row in result.rows() {
        let key = row.values()[..key_columns]
            .iter()
            .map(value_key)
            .collect::<Vec<_>>();
        let aggregates = row.values()[key_columns..]
            .iter()
            .map(value_key)
            .collect::<Vec<_>>();
        assert!(
            groups.insert(key.clone(), aggregates).is_none(),
            "duplicate group {key:?}"
        );
    }
    groups
}

/// Asserts that executing `query` uses the deferred persisted fast path (so the
/// projection/aggregation changes are what the test actually exercises).
fn assert_deferred_execution_path(db: &Db, query: &str) {
    let explain = db
        .execute(&format!("EXPLAIN ANALYZE {query}"))
        .expect("explain analyze");
    let mut path = None;
    for row in explain.rows() {
        let Some(Value::Text(line)) = row.values().first() else {
            continue;
        };
        if let Some(execution) = line.strip_prefix("Execution Path: ") {
            path = Some(execution.to_string());
        }
    }
    let path = path.expect("EXPLAIN ANALYZE reported no execution path");
    assert!(
        path.contains("simple_deferred_paged"),
        "expected the deferred persisted fast path, got {path}"
    );
}

/// Full-row-scan oracle for `(key columns, score)` rows.
fn row_scan_groups(
    db: &Db,
    key_columns: &str,
    predicate: Option<&str>,
) -> BTreeMap<Vec<String>, (i64, i64, i64, i64)> {
    let mut sql = format!("SELECT {key_columns}, score FROM t");
    if let Some(predicate) = predicate {
        sql.push_str(" WHERE ");
        sql.push_str(predicate);
    }
    let result = db.execute(&sql).expect("row scan");
    let mut groups = BTreeMap::new();
    for row in result.rows() {
        let values = row.values();
        let key = values[..values.len() - 1]
            .iter()
            .map(value_key)
            .collect::<Vec<_>>();
        let Value::Int64(score) = values[values.len() - 1] else {
            panic!("score is not an integer");
        };
        let entry = groups
            .entry(key)
            .or_insert((0_i64, 0_i64, i64::MAX, i64::MIN));
        entry.0 += 1;
        entry.1 = entry.1.saturating_add(score);
        entry.2 = entry.2.min(score);
        entry.3 = entry.3.max(score);
    }
    groups
}

#[test]
fn paged_grouped_count_matches_row_scan_with_nulls_tombstones_and_wide_columns() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("grouped-count.ddb");
    {
        let db = open(&path);
        seed(&db);
    }
    // Reopen so the table is deferred and the persisted fast paths serve the
    // grouped scan.
    let db = open(&path);

    assert_deferred_execution_path(&db, "SELECT tag, COUNT(*) FROM t GROUP BY tag");
    let actual = result_groups(&db, "SELECT tag, COUNT(*) FROM t GROUP BY tag", 1);
    let expected = row_scan_groups(&db, "tag", None);
    assert_eq!(actual.len(), expected.len());
    for (key, counts) in &expected {
        assert_eq!(
            actual.get(key).map(Vec::as_slice),
            Some([format!("i:{}", counts.0)].as_slice()),
            "group {key:?}"
        );
    }
    // The NULL tag group must be present and distinct from the literal text
    // "<null>".
    assert!(
        expected
            .keys()
            .any(|key| key.as_slice() == ["<null>".to_string()])
    );
}

#[test]
fn paged_grouped_multi_column_filter_and_having_match_row_scan() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("grouped-having.ddb");
    {
        let db = open(&path);
        seed(&db);
    }
    let db = open(&path);

    let predicate = "score > 20";
    let query = "SELECT tag, narrow, COUNT(*) FROM t WHERE score > 20 \
         GROUP BY tag, narrow HAVING COUNT(*) > 3";
    assert_deferred_execution_path(&db, query);
    let actual = result_groups(&db, query, 2);
    let expected = row_scan_groups(&db, "tag, narrow", Some(predicate));
    for (key, counts) in &expected {
        if counts.0 > 3 {
            assert_eq!(
                actual.get(key).map(Vec::as_slice),
                Some([format!("i:{}", counts.0)].as_slice()),
                "group {key:?}"
            );
        } else {
            assert!(
                !actual.contains_key(key),
                "group {key:?} should be filtered"
            );
        }
    }
    assert_eq!(
        actual.len(),
        expected.values().filter(|counts| counts.0 > 3).count()
    );
}

#[test]
fn paged_grouped_numeric_aggregates_match_row_scan() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("grouped-numeric.ddb");
    {
        let db = open(&path);
        seed(&db);
    }
    let db = open(&path);

    let query = "SELECT narrow, COUNT(*), SUM(score), MIN(score), MAX(score) \
         FROM t GROUP BY narrow";
    assert_deferred_execution_path(&db, query);
    let actual = result_groups(&db, query, 1);
    let expected = row_scan_groups(&db, "narrow", None);
    assert_eq!(actual.len(), expected.len());
    for (key, counts) in &expected {
        let aggregates = actual.get(key).expect("group");
        assert_eq!(aggregates[0], format!("i:{}", counts.0), "count {key:?}");
        assert_eq!(aggregates[1], format!("i:{}", counts.1), "sum {key:?}");
        assert_eq!(aggregates[2], format!("i:{}", counts.2), "min {key:?}");
        assert_eq!(aggregates[3], format!("i:{}", counts.3), "max {key:?}");
    }
}
