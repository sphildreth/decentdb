//! Bounded ordered top-K execution tests (DDB-81).
//!
//! `ORDER BY ... LIMIT k` must not degrade to O(n * k) or to a full sort of
//! every row. These tests verify correctness across NULL/DESC/composite/tie
//! cases and assert the indexed ordered scan stays fast.

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 200_000;

fn strict_wall_clock_assertions_enabled() -> bool {
    std::env::var_os("DECENTDB_SANITIZER").is_none()
        && std::env::var_os("LLVM_PROFILE_FILE").is_none()
}

fn seed(db: &Db) {
    db.execute("CREATE TABLE events(id INTEGER PRIMARY KEY, score INT64, label TEXT)")
        .expect("create table");
    let mut txn = db.transaction().expect("transaction");
    let stmt = txn
        .prepare("INSERT INTO events VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for id in 1..=ROWS {
        stmt.execute_in(
            &mut txn,
            &[
                Value::Int64(id),
                // A permutation, so every score is unique and the expected
                // ordering is deterministic.
                Value::Int64((id * 7919) % ROWS),
                Value::Text(format!("label-{}", id % 97)),
            ],
        )
        .expect("insert row");
    }
    txn.commit().expect("commit");
}

fn best_time(db: &Db, sql: &str, runs: usize) -> (Duration, usize) {
    let _ = db.execute(sql).expect("warm query");
    let mut best = Duration::MAX;
    let mut row_count = 0;
    for _ in 0..runs {
        let started = Instant::now();
        let result = db.execute(sql).expect("query");
        best = best.min(started.elapsed());
        row_count = result.rows().len();
    }
    (best, row_count)
}

fn ids(db: &Db, sql: &str) -> Vec<i64> {
    db.execute(sql)
        .expect("query ids")
        .rows()
        .iter()
        .map(|row| match row.values().first() {
            Some(Value::Int64(value)) => *value,
            other => panic!("expected INT64 id, got {other:?}"),
        })
        .collect()
}

#[test]
fn ordered_index_scan_and_top_k_are_bounded() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("ordered-top-k.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    seed(&db);

    let (full_scan, full_rows) = best_time(&db, "SELECT * FROM events", 2);
    let (pk_limit, pk_rows) = best_time(&db, "SELECT * FROM events ORDER BY id LIMIT 100", 3);
    let (top_k, top_k_rows) = best_time(&db, "SELECT * FROM events ORDER BY score LIMIT 100", 3);
    eprintln!(
        "DDB-81 full scan {full_scan:?}, ORDER BY id LIMIT {pk_limit:?}, ORDER BY score LIMIT {top_k:?}"
    );
    assert_eq!(full_rows as i64, ROWS);
    assert_eq!(pk_rows, 100);
    assert_eq!(top_k_rows, 100);
    if strict_wall_clock_assertions_enabled() {
        assert!(
            pk_limit <= full_scan.saturating_add(Duration::from_millis(5)),
            "ORDER BY id LIMIT ({pk_limit:?}) should not be slower than a full scan ({full_scan:?})"
        );
        assert!(
            pk_limit < Duration::from_millis(50),
            "indexed ordered top-K should be < 50 ms, got {pk_limit:?}"
        );
        // The unindexed ordered path materializes the source but must avoid a
        // full O(n log n) sort by bounding the heap and sorting only k rows.
        assert!(
            top_k <= full_scan.saturating_mul(3),
            "ORDER BY score LIMIT ({top_k:?}) should stay near a full scan ({full_scan:?})"
        );
    }

    let explained = db
        .execute("EXPLAIN SELECT * FROM events ORDER BY id LIMIT 100")
        .expect("explain");
    let text = explained
        .rows()
        .iter()
        .flat_map(|row| row.values().iter())
        .filter_map(|value| match value {
            Value::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        text.contains("OrderedRowIdScan"),
        "EXPLAIN must keep the ordered index strategy:\n{text}"
    );
}

#[test]
fn bounded_top_k_matches_full_ordering_for_nulls_ties_desc_and_composite_keys() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT64, b TEXT)")
        .expect("create table");
    let rows = [
        (1, Some(2), "x"),
        (2, None, "y"),
        (3, Some(1), "x"),
        (4, Some(2), "a"),
        (5, None, "a"),
        (6, Some(3), "z"),
        (7, Some(1), "b"),
        (8, Some(2), "b"),
    ];
    let mut txn = db.transaction().expect("transaction");
    let stmt = txn
        .prepare("INSERT INTO t VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for (id, a, b) in rows {
        stmt.execute_in(
            &mut txn,
            &[
                Value::Int64(id),
                a.map(Value::Int64).unwrap_or(Value::Null),
                Value::Text(b.to_string()),
            ],
        )
        .expect("insert row");
    }
    txn.commit().expect("commit");

    let orderings = [
        "ORDER BY a ASC NULLS FIRST, id ASC",
        "ORDER BY a ASC NULLS LAST, id ASC",
        "ORDER BY a DESC NULLS FIRST, id ASC",
        "ORDER BY a DESC NULLS LAST, id ASC",
        "ORDER BY a ASC NULLS LAST, b DESC, id ASC",
        "ORDER BY b ASC, a DESC NULLS FIRST, id DESC",
    ];
    for ordering in orderings {
        for offset in [0usize, 2, 5] {
            for limit in [1usize, 3, 6] {
                let bounded_sql =
                    format!("SELECT id FROM t {ordering} LIMIT {limit} OFFSET {offset}");
                let full_sql = format!("SELECT id FROM t {ordering}");
                let expected = ids(&db, &full_sql)
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .collect::<Vec<_>>();
                assert_eq!(
                    ids(&db, &bounded_sql),
                    expected,
                    "mismatch for {bounded_sql}"
                );
            }
        }
    }

    // Tie between equal scores must not drop or duplicate rows.
    let tied = ids(&db, "SELECT id FROM t ORDER BY a LIMIT 8");
    assert_eq!(tied.len(), 8);
    assert_eq!(
        tied.iter().collect::<std::collections::BTreeSet<_>>().len(),
        8
    );
}
