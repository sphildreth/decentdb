//! Native page-level secondary B+Tree integration tests (DDB-116, ADR 0236).

use decentdb::{Db, DbConfig, Value};
use std::time::Instant;
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed(path: &std::path::Path, rows: i64) -> Db {
    {
        let db = open(path);
        db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, gid TEXT NOT NULL, n INT64)")
            .expect("create table");
        db.execute(&format!(
            "INSERT INTO t SELECT value, 'gid-' || CAST(value AS TEXT), value % 97 \
             FROM generate_series(1, {rows})"
        ))
        .expect("seed");
        db.checkpoint().expect("checkpoint");
    }
    // Reopen so CREATE INDEX builds a native tree from persisted pages.
    let db = open(path);
    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("index");
    db.execute("CREATE INDEX idx_t_n ON t(n)").expect("n index");
    db.execute("CREATE UNIQUE INDEX idx_t_gid_unique ON t(gid)")
        .expect("unique index");
    db.checkpoint().expect("checkpoint index");
    drop(db);
    open(path)
}

fn scalar(db: &Db, sql: &str) -> Option<i64> {
    db.execute(sql)
        .expect("query")
        .rows()
        .first()
        .and_then(|row| match row.values().first() {
            Some(Value::Int64(value)) => Some(*value),
            _ => None,
        })
}

#[test]
fn native_point_lookup_stays_fast_after_dml_and_reopen() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("native-dml.ddb");
    let db = seed(&path, 50_000);
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-12345'"),
        Some(12_345)
    );

    // Write-active workload: insert, update (moving the indexed key), delete.
    db.execute("INSERT INTO t VALUES (50001, 'gid-new', 7)")
        .expect("insert");
    db.execute("UPDATE t SET gid = 'gid-moved' WHERE id = 500")
        .expect("update");
    db.execute("DELETE FROM t WHERE id = 600").expect("delete");
    db.checkpoint().expect("checkpoint dml");
    drop(db);

    let db = open(&path);
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-12345'"),
        Some(12_345)
    );
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-moved'"),
        Some(500)
    );
    assert_eq!(scalar(&db, "SELECT id FROM t WHERE gid = 'gid-500'"), None);
    assert_eq!(scalar(&db, "SELECT id FROM t WHERE gid = 'gid-600'"), None);
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid = 'gid-new'"),
        Some(1)
    );

    let start = Instant::now();
    let value = scalar(&db, "SELECT id FROM t WHERE gid = 'gid-4321'");
    let elapsed = start.elapsed();
    assert_eq!(value, Some(4_321));
    assert!(
        elapsed.as_millis() < 50,
        "native point lookup should not rebuild the index (took {elapsed:?})"
    );

    let verification = db.verify_index("idx_t_gid").expect("verify native index");
    assert!(verification.valid, "{verification:?}");
    assert_eq!(verification.expected_entries, verification.actual_entries);
}

#[test]
fn native_unique_index_rejects_duplicates_and_tracks_deletes() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("native-unique.ddb");
    let db = seed(&path, 5_000);
    db.execute("INSERT INTO t VALUES (9001, 'gid-9001', 7)")
        .expect("insert");
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid = 'gid-9001'"),
        Some(1)
    );
    let error = db
        .execute("INSERT INTO t VALUES (9002, 'gid-9001', 7)")
        .expect_err("duplicate gid must be rejected");
    assert!(
        error.to_string().contains("unique") || error.to_string().contains("duplicate"),
        "unexpected error: {error}"
    );
    db.execute("DELETE FROM t WHERE id = 9001").expect("delete");
    db.execute("INSERT INTO t VALUES (9002, 'gid-9001', 7)")
        .expect("unique slot is free after delete");
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-9001'"),
        Some(9_002)
    );
    let verification = db.verify_index("idx_t_gid_unique").expect("verify unique");
    assert!(verification.valid, "{verification:?}");
}

#[test]
fn native_index_results_match_full_scan_after_random_dml() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("native-random.ddb");
    let db = seed(&path, 10_000);
    for step in 0..200_i64 {
        let id = 1 + (step * 37) % 10_000;
        match step % 3 {
            0 => {
                db.execute(&format!(
                    "UPDATE t SET gid = 'moved-{step}' WHERE id = {id}"
                ))
                .expect("update");
            }
            1 => {
                db.execute(&format!("DELETE FROM t WHERE id = {id}"))
                    .expect("delete");
            }
            _ => {
                db.execute(&format!(
                    "INSERT INTO t VALUES ({}, 'added-{step}', {step})",
                    100_000 + step
                ))
                .expect("insert");
            }
        }
    }
    db.checkpoint().expect("checkpoint");
    drop(db);
    let db = open(&path);
    // Indexed and unindexed forms must agree for moved, deleted, and new keys.
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid = 'moved-9'"),
        Some(1)
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid = 'added-2'"),
        Some(1)
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid = 'gid-9'"),
        Some(1)
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid LIKE 'moved-%'"),
        Some(67)
    );
    let verification = db.verify_index("idx_t_gid").expect("verify native index");
    assert!(verification.valid, "{verification:?}");
}

#[test]
fn native_range_and_ordered_scans_are_served_by_the_tree() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("native-range.ddb");
    let db = seed(&path, 50_000);
    let total = 50_000i64;
    let expected = (1..=total)
        .filter(|value| (10..20).contains(&(value % 97)))
        .count() as i64;
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE n >= 10 AND n < 20"),
        Some(expected)
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE n = 10 OR n = 11"),
        Some(
            (1..=total)
                .filter(|value| matches!(value % 97, 10 | 11))
                .count() as i64
        )
    );
    let max_n = (1..=total).map(|value| value % 97).max().unwrap_or(0);
    let ordered = db
        .execute("SELECT id, n FROM t ORDER BY n DESC LIMIT 5")
        .expect("ordered desc");
    assert_eq!(ordered.rows().len(), 5);
    let mut previous = i64::MAX;
    for row in ordered.rows() {
        let Value::Int64(n) = row.values()[1] else {
            panic!("expected int n");
        };
        assert!(
            n <= previous,
            "DESC scan is not descending: {n} > {previous}"
        );
        previous = n;
    }
    assert_eq!(previous, max_n);
    let explain = db
        .execute("EXPLAIN ANALYZE SELECT id FROM t ORDER BY n DESC LIMIT 5")
        .expect("explain ordered");
    let explain_text = explain
        .rows()
        .iter()
        .filter_map(|row| match row.values().first() {
            Some(Value::Text(line)) => Some(line.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_text.contains("native_secondary_btree_ordered_scan"),
        "ordered scan did not use the native B+Tree:\n{explain_text}"
    );
}

#[test]
fn failed_native_index_commit_reopens_without_partial_tree() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("native-crash.ddb");
    let config = DbConfig::default();
    {
        let db = open(&path);
        db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, gid TEXT NOT NULL)")
            .expect("table");
        db.execute(
            "INSERT INTO t SELECT value, 'gid-' || CAST(value AS TEXT) \
             FROM generate_series(1, 20000)",
        )
        .expect("seed");
        db.checkpoint().expect("checkpoint");
    }
    Db::clear_failpoints().expect("clear failpoints");
    {
        let db = Db::open(&path, config.clone()).expect("open");
        Db::install_failpoint("wal.write_commit", "error", 1, 0).expect("install failpoint");
        db.execute("CREATE INDEX idx_t_gid ON t(gid)")
            .expect_err("native index commit should fail");
        Db::clear_failpoints().expect("clear failpoints");
    }
    let db = Db::open(&path, config).expect("reopen after failed build");
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-1234'"),
        Some(1_234)
    );
    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("recreate native index");
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-4321'"),
        Some(4_321)
    );
    let verification = db.verify_index("idx_t_gid").expect("verify");
    assert!(verification.valid, "{verification:?}");
}

#[test]
fn failed_native_dml_commit_keeps_the_previous_tree() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("native-dml-crash.ddb");
    let config = DbConfig::default();
    let db = seed(&path, 20_000);
    Db::clear_failpoints().expect("clear failpoints");
    Db::install_failpoint("wal.write_commit", "error", 1, 0).expect("install failpoint");
    db.execute("INSERT INTO t VALUES (90001, 'gid-crashed', 5)")
        .expect_err("insert commit should fail");
    Db::clear_failpoints().expect("clear failpoints");
    drop(db);
    let db = Db::open(&path, config).expect("reopen");
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE gid = 'gid-crashed'"),
        Some(0)
    );
    assert_eq!(
        scalar(&db, "SELECT id FROM t WHERE gid = 'gid-1234'"),
        Some(1_234)
    );
    let verification = db.verify_index("idx_t_gid").expect("verify");
    assert!(verification.valid, "{verification:?}");
}
