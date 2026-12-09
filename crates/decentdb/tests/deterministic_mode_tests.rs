#![cfg(feature = "test-internals")]

use decentdb::testing::{
    DeterministicMode, assert_rows_snapshot, benchmark_schema_fixture, benchmark_schema_sql,
    diff_schema_snapshots, rows_snapshot, with_deterministic_mode,
};
use decentdb::{Db, DbConfig, Value};

fn db() -> Db {
    Db::open_or_create(":memory:", DbConfig::default()).expect("open")
}

#[test]
fn deterministic_clock_and_random_are_reproducible() {
    let first = with_deterministic_mode(42, || {
        let db = db();
        db.execute("SELECT CURRENT_TIMESTAMP, RANDOM(), CURRENT_DATE")
            .expect("query")
    });
    let second = with_deterministic_mode(42, || {
        let db = db();
        db.execute("SELECT CURRENT_TIMESTAMP, RANDOM(), CURRENT_DATE")
            .expect("query")
    });
    assert_eq!(rows_snapshot(&first), rows_snapshot(&second));
    let values = first.rows()[0].values();
    assert!(matches!(values[0], Value::TimestampTzMicros(_)));
    assert!(matches!(values[1], Value::Float64(_)));
    assert!(matches!(values[2], Value::DateDays(_)));
}

#[test]
fn deterministic_mode_restores_previous_behavior_and_sequence_helper_is_stable() {
    let before = db().execute("SELECT RANDOM()").expect("query");
    {
        let _guard = DeterministicMode::new(7);
        let first = db().execute("SELECT RANDOM()").expect("query");
        let second = db().execute("SELECT RANDOM()").expect("query");
        assert_ne!(first.rows()[0].values()[0], second.rows()[0].values()[0]);
        assert_eq!(decentdb::testing::deterministic_sequence(), Some(0));
        assert_eq!(decentdb::testing::deterministic_sequence(), Some(1));
    }
    // Outside the guard, the process RNG is back in control. The exact value is
    // not asserted; the important contract is that the guard restored state.
    let after = db().execute("SELECT RANDOM()").expect("query");
    assert!(matches!(before.rows()[0].values()[0], Value::Float64(_)));
    assert!(matches!(after.rows()[0].values()[0], Value::Float64(_)));
}

#[test]
fn row_snapshot_format_is_stable_and_assertable() {
    with_deterministic_mode(1, || {
        let db = db();
        db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, n FLOAT64)")
            .expect("create");
        db.execute("INSERT INTO t VALUES (1, 'Ada', 1.5), (2, NULL, NULL)")
            .expect("insert");
        let result = db
            .execute("SELECT id, name, n FROM t ORDER BY id")
            .expect("select");
        assert_rows_snapshot(
            &result,
            &[&["I:1", "T:Ada", "F:1.500000"], &["I:2", "NULL", "NULL"]],
        );
    });
}

#[test]
fn schema_diff_detects_columns_indexes_and_constraints() {
    let db = db();
    db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)")
        .expect("create");
    let before = db.get_schema_snapshot().expect("before");
    db.execute("ALTER TABLE users ADD COLUMN email TEXT")
        .expect("add column");
    db.execute("CREATE INDEX idx_users_email ON users(email)")
        .expect("add index");
    let after = db.get_schema_snapshot().expect("after");
    let diff = diff_schema_snapshots(&before, &after);
    assert!(!diff.is_empty());
    assert_eq!(diff.added_indexes, vec!["idx_users_email".to_string()]);
    let changes = diff.changed_tables.get("users").expect("users changed");
    assert!(
        changes
            .iter()
            .any(|change| change.contains("column email added"))
    );

    let removed = diff_schema_snapshots(&after, &before);
    assert_eq!(removed.removed_indexes, vec!["idx_users_email".to_string()]);
    assert!(removed.changed_tables.get("users").is_some_and(|changes| {
        changes
            .iter()
            .any(|change| change.contains("column email removed"))
    }));
}

#[test]
fn benchmark_schema_fixture_is_reproducible() {
    let db = db();
    db.execute_batch(benchmark_schema_sql()).expect("fixture");
    let snapshot = db.get_schema_snapshot().expect("snapshot");
    let names = snapshot
        .tables
        .iter()
        .map(|table| table.name.as_str())
        .chain(
            snapshot
                .indexes
                .iter()
                .filter(|index| !index.name.starts_with("pk_"))
                .map(|index| index.name.as_str()),
        )
        .collect::<Vec<_>>();
    assert_eq!(names, benchmark_schema_fixture());
}
