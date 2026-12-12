//! On-disk secondary-index snapshots (DDB-95).

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed(db: &Db, rows: i64) {
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, gid TEXT NOT NULL, n INT64)")
        .expect("create table");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2, $3)")
        .expect("prepare");
    for id in 1..=rows {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("gid-{id}")),
                    Value::Int64(id % 17),
                ],
            )
            .expect("insert");
    }
    txn.commit().expect("commit");
    db.execute("CREATE INDEX idx_t_gid ON t(gid)")
        .expect("index");
    db.execute("CREATE INDEX idx_t_n ON t(n)").expect("index n");
}

#[test]
fn cold_reopen_reads_persisted_index_snapshot_without_rebuild() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("persisted.ddb");
    {
        let db = open(&path);
        seed(&db, 12_000); // > one 4,096-entry chunk
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    let _ = db
        .execute("SELECT n FROM t WHERE n = 5 LIMIT 1")
        .expect("warm");
    let started = Instant::now();
    let result = db
        .execute("SELECT id FROM t WHERE gid = 'gid-11987'")
        .expect("point lookup");
    let elapsed = started.elapsed();
    assert_eq!(result.rows()[0].values(), &[Value::Int64(11987)]);
    assert!(elapsed < Duration::from_millis(500), "{elapsed:?}");

    let verification = db.verify_index("idx_t_gid").expect("verify index");
    assert!(verification.valid, "{verification:?}");
}

#[test]
fn incremental_dml_refreshes_small_index_snapshots() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("incremental.ddb");
    {
        let db = open(&path);
        seed(&db, 500);
        db.execute("INSERT INTO t VALUES (501, 'gid-501', 4)")
            .expect("insert");
        db.execute("UPDATE t SET gid = 'gid-updated' WHERE id = 2")
            .expect("update");
        db.execute("DELETE FROM t WHERE id = 3").expect("delete");
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    assert!(
        db.execute("SELECT id FROM t WHERE gid = 'gid-3'")
            .expect("deleted lookup")
            .rows()
            .is_empty()
    );
}

#[test]
fn stale_snapshot_is_ignored_after_writes_without_index_refresh() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("stale.ddb");
    {
        let db = open(&path);
        seed(&db, 100);
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    // A write invalidates the snapshot; the engine must fall back to a
    // rebuild-backed lookup and still return the new row.
    db.execute("INSERT INTO t VALUES (101, 'gid-new', 7)")
        .expect("insert");
    assert_eq!(
        db.execute("SELECT id FROM t WHERE gid = 'gid-new'")
            .expect("new lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(101)]
    );
}

#[test]
fn expression_and_partial_indexes_remain_correct() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open");
    db.execute_batch(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, name TEXT);
         INSERT INTO docs VALUES (1, 'Alpha', 'x'), (2, 'beta', ''), (3, 'Gamma', 'y');",
    )
    .expect("seed");
    db.execute("CREATE INDEX idx_docs_lower_title ON docs(lower(title))")
        .expect("expression index");
    db.execute("CREATE INDEX idx_docs_name_partial ON docs(name) WHERE name <> ''")
        .expect("partial index");
    assert_eq!(
        db.execute("SELECT id FROM docs WHERE lower(title) = 'gamma'")
            .expect("expression lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(3)]
    );
    assert_eq!(
        db.execute("SELECT id FROM docs WHERE name = 'y'")
            .expect("partial lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(3)]
    );
}

#[test]
fn composite_partial_and_expression_indexes_persist_and_verify() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("kinds.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE docs(id INT64 PRIMARY KEY, a TEXT, b TEXT, n INT64)")
            .expect("create");
        db.execute("INSERT INTO docs VALUES (1, 'x', 'y', 5), (2, 'x', 'z', 7), (3, '', 'y', 9)")
            .expect("seed");
        db.execute("CREATE INDEX ix_docs_ab ON docs(a, b)")
            .expect("composite");
        db.execute("CREATE INDEX ix_docs_b_partial ON docs(b) WHERE a <> ''")
            .expect("partial");
        db.execute("CREATE INDEX ix_docs_lower_a ON docs(lower(a))")
            .expect("expression");
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    for index in ["ix_docs_ab", "ix_docs_b_partial", "ix_docs_lower_a"] {
        let verification = db.verify_index(index).expect("verify");
        assert!(verification.valid, "{index}: {verification:?}");
    }
    assert_eq!(
        db.execute("SELECT id FROM docs WHERE lower(a) = 'x' ORDER BY id")
            .expect("expression query")
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![vec![Value::Int64(1)], vec![Value::Int64(2)],]
    );
}

fn seed_sparse_artist_tags(db: &Db) {
    db.execute(
        "CREATE TABLE artist_tag(artist INT64 NOT NULL, tag INT64 NOT NULL, count INT64 NOT NULL)",
    )
    .expect("create table");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO artist_tag VALUES ($1, $2, $3)")
        .expect("prepare");
    // Sparse, wide key range forces the runtime non-unique INT64 index into its
    // hash-backed sparse representation (the MusicBrainz `artist_tag` shape).
    for i in 1..=20_000_i64 {
        let artist = i * 1_000;
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(artist),
                    Value::Int64(i % 997),
                    Value::Int64(i % 13),
                ],
            )
            .expect("insert");
    }
    // Multi-posting key with 42 postings, as in the empirical reproduction.
    for tag in 0..42_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(66),
                    Value::Int64(100_000 + tag),
                    Value::Int64(tag % 7),
                ],
            )
            .expect("insert hot key");
    }
    txn.commit().expect("commit");
    db.execute("CREATE INDEX idx_artist_tag_artist ON artist_tag(artist)")
        .expect("index");
}

fn rows_as_vec(result: &decentdb::QueryResult) -> Vec<Vec<Value>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

#[test]
fn cold_reopen_non_unique_index_order_by_limit_matches_table_scan() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("artist_tag.ddb");
    {
        let db = open(&path);
        seed_sparse_artist_tags(&db);
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);

    let indexed = db
        .execute("SELECT tag, count FROM artist_tag WHERE artist = 66 ORDER BY count DESC, tag ASC LIMIT 15")
        .expect("indexed");
    let scanned = db
        .execute("SELECT tag, count FROM artist_tag WHERE artist + 0 = 66 ORDER BY count DESC, tag ASC LIMIT 15")
        .expect("scanned");
    assert_eq!(
        rows_as_vec(&indexed).len(),
        15,
        "hot key must produce 15 rows"
    );
    assert_eq!(rows_as_vec(&indexed), rows_as_vec(&scanned));

    // Single-posting keys must resolve too; pre-fix the directory search
    // silently missed them for most sparse keys.
    let mut mismatches = Vec::new();
    for i in [1_i64, 2, 3, 17, 250, 4_096, 12_345, 19_999] {
        let artist = i * 1_000;
        let indexed = db
            .execute(&format!(
                "SELECT tag FROM artist_tag WHERE artist = {artist} ORDER BY tag"
            ))
            .expect("indexed single posting");
        let scanned = db
            .execute(&format!(
                "SELECT tag FROM artist_tag WHERE artist + 0 = {artist} ORDER BY tag"
            ))
            .expect("scanned single posting");
        if rows_as_vec(&indexed) != rows_as_vec(&scanned) {
            mismatches.push((artist, rows_as_vec(&indexed), rows_as_vec(&scanned)));
        }
    }
    assert!(
        mismatches.is_empty(),
        "indexed lookup diverged: {mismatches:?}"
    );
}

fn seed_all_index_kinds(db: &Db) {
    db.execute(
        "CREATE TABLE items(id INT64 PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, n INT64 NOT NULL, u INT64 NOT NULL)",
    )
    .expect("create items");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO items VALUES ($1, $2, $3, $4, $5)")
        .expect("prepare");
    for i in 1..=1_200_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i),
                    Value::Text(format!("a-{i}")),
                    Value::Text(format!("b-{}", i % 5)),
                    Value::Int64(i * 1_000),
                    Value::Int64(i * 1_000),
                ],
            )
            .expect("insert");
    }
    // 42 postings under one sparse non-unique key.
    for tag in 0..42_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(10_000 + tag),
                    Value::Text(format!("a-hot-{tag}")),
                    Value::Text(format!("b-{}", tag % 5)),
                    Value::Int64(66),
                    Value::Int64(9_000_000 + tag),
                ],
            )
            .expect("hot insert");
    }
    txn.commit().expect("commit");
    db.execute("CREATE UNIQUE INDEX ix_items_u ON items(u)")
        .expect("unique index");
    db.execute("CREATE INDEX ix_items_n ON items(n)")
        .expect("non-unique index");
    db.execute("CREATE INDEX ix_items_ab ON items(a, b)")
        .expect("composite index");
    db.execute("CREATE INDEX ix_items_b_partial ON items(b) WHERE a <> ''")
        .expect("partial index");
    db.execute("CREATE INDEX ix_items_lower_a ON items(lower(a))")
        .expect("expression index");
}

fn index_kind_queries() -> Vec<(&'static str, String, String)> {
    let cases = [
        ("unique", "u = 500000", "u + 0 = 500000"),
        ("nonunique-hot", "n = 66", "n + 0 = 66"),
        ("nonunique-single", "n = 500000", "n + 0 = 500000"),
        (
            "composite-full",
            "a = 'a-700' AND b = 'b-4'",
            "a || '' = 'a-700' AND b || '' = 'b-4'",
        ),
        ("composite-prefix", "a = 'a-700'", "a || '' = 'a-700'"),
        ("partial", "b = 'b-2'", "b || '' = 'b-2'"),
        (
            "expression",
            "lower(a) = 'a-700'",
            "lower(a || '') = 'a-700'",
        ),
    ];
    let suffixes = [
        "",
        " ORDER BY id",
        " ORDER BY n DESC, id LIMIT 7",
        " ORDER BY n DESC, id LIMIT 7 OFFSET 11",
    ];
    let mut queries = Vec::new();
    for (name, indexed, scanned) in cases {
        for suffix in suffixes {
            let select = "SELECT id, a, b, n, u FROM items";
            queries.push((
                name,
                format!("{select} WHERE {indexed}{suffix}"),
                format!("{select} WHERE {scanned}{suffix}"),
            ));
        }
    }
    queries
}

#[test]
fn cold_and_warm_indexed_results_match_full_scan_across_index_kinds() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("kinds_all.ddb");
    {
        let db = open(&path);
        seed_all_index_kinds(&db);
        db.checkpoint_wal().expect("checkpoint");
    }

    let mut failures = Vec::new();
    for (name, indexed_sql, scanned_sql) in index_kind_queries() {
        // Cold open: this is the first statement on the persisted snapshot.
        let db = open(&path);
        let cold = db.execute(&indexed_sql).expect("cold indexed");
        let scanned = db.execute(&scanned_sql).expect("full scan");
        if rows_as_vec(&cold) != rows_as_vec(&scanned) {
            failures.push((
                format!("cold/{name}"),
                indexed_sql.clone(),
                rows_as_vec(&cold),
                rows_as_vec(&scanned),
            ));
        }
        drop(db);

        // Warm open: runtime indexes materialized in memory.
        let db = open(&path);
        db.rebuild_indexes().expect("warm rebuild indexes");
        let warm = db.execute(&indexed_sql).expect("warm indexed");
        let scanned = db.execute(&scanned_sql).expect("warm full scan");
        if rows_as_vec(&warm) != rows_as_vec(&scanned) {
            failures.push((
                format!("warm/{name}"),
                indexed_sql.clone(),
                rows_as_vec(&warm),
                rows_as_vec(&scanned),
            ));
        }
    }
    assert!(failures.is_empty(), "index/scan divergences: {failures:#?}");
}

#[test]
fn keyset_at_persisted_index_chunk_boundary_are_visible() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("boundary.ddb");
    {
        let db = open(&path);
        seed_sparse_artist_tags(&db);
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = open(&path);
    // The 4,096-entry chunk edge falls between 4,095,000 and 4,096,000.
    for artist in [4_094_000_i64, 4_095_000, 4_096_000, 4_097_000] {
        let indexed = db
            .execute(&format!(
                "SELECT tag FROM artist_tag WHERE artist = {artist} ORDER BY tag"
            ))
            .expect("indexed boundary");
        let scanned = db
            .execute(&format!(
                "SELECT tag FROM artist_tag WHERE artist + 0 = {artist} ORDER BY tag"
            ))
            .expect("scanned boundary");
        assert_eq!(
            rows_as_vec(&indexed),
            rows_as_vec(&scanned),
            "chunk-boundary key {artist} diverged"
        );
        assert_eq!(indexed.rows().len(), 1, "boundary key {artist}");
    }
}

fn seed_phase2_indexes(db: &Db) {
    db.execute(
        "CREATE TABLE docs(id INT64 PRIMARY KEY, name TEXT NOT NULL, barcode TEXT NOT NULL, \
         a TEXT NOT NULL, b TEXT NOT NULL)",
    )
    .expect("create docs");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2, $3, $4, $5)")
        .expect("prepare");
    for i in 1..=20_000_i64 {
        let name = if i == 12_345 {
            "Radiohead".to_string()
        } else {
            format!("Name-{i}")
        };
        let barcode = if i % 10 == 0 {
            format!("barcode-{i}")
        } else {
            String::new()
        };
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i),
                    Value::Text(name),
                    Value::Text(barcode),
                    Value::Text(format!("a-{}", i % 100)),
                    Value::Text(format!("b-{}", i % 7)),
                ],
            )
            .expect("insert");
    }
    txn.commit().expect("commit");
    db.execute("CREATE INDEX idx_docs_lower_name ON docs(lower(name))")
        .expect("expression index");
    db.execute(
        "CREATE INDEX idx_docs_barcode_partial ON docs(barcode) \
         WHERE barcode IS NOT NULL AND barcode <> ''",
    )
    .expect("partial index");
    db.execute("CREATE INDEX idx_docs_ab ON docs(a, b)")
        .expect("composite index");
    db.execute("ANALYZE docs").expect("analyze");
}

#[test]
fn cold_expression_partial_and_composite_lookups_use_persisted_snapshots() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("phase2.ddb");
    {
        let db = Db::open_or_create(
            &path,
            DbConfig {
                defer_table_materialization: false,
                ..DbConfig::default()
            },
        )
        .expect("seed db");
        seed_phase2_indexes(&db);
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = open(&path);
    let cases = [
        (
            "lower(name) = 'radiohead'",
            "lower(name || '') = 'radiohead'",
            1usize,
        ),
        (
            "lower(name) IN ('radiohead', 'name-7')",
            "lower(name || '') IN ('radiohead', 'name-7')",
            2,
        ),
        (
            "lower(name) LIKE 'radio%'",
            "lower(name || '') LIKE 'radio%'",
            1,
        ),
        (
            "barcode = 'barcode-12340'",
            "barcode || '' = 'barcode-12340'",
            1,
        ),
        (
            "a = 'a-42' AND b = 'b-0'",
            "a || '' = 'a-42' AND b || '' = 'b-0'",
            29,
        ),
        ("a = 'a-42'", "a || '' = 'a-42'", 200),
    ];
    let mut failures = Vec::new();
    for (predicate, scan_predicate, expected_rows) in cases {
        let sql = format!("SELECT id FROM docs WHERE {predicate} ORDER BY id");
        let scan_sql = format!("SELECT id FROM docs WHERE {scan_predicate} ORDER BY id");
        let indexed = db.execute(&sql).expect("indexed lookup");
        let scanned = db.execute(&scan_sql).expect("scan lookup");
        if indexed.rows().len() != expected_rows || rows_as_vec(&indexed) != rows_as_vec(&scanned) {
            failures.push((
                sql.clone(),
                indexed.rows().len(),
                expected_rows,
                rows_as_vec(&indexed),
                rows_as_vec(&scanned),
            ));
        }
        let explain = db
            .execute(&format!("EXPLAIN ANALYZE {sql}"))
            .expect("explain analyze");
        let path_line = explain
            .rows()
            .iter()
            .filter_map(|row| match row.values().first() {
                Some(Value::Text(line)) if line.starts_with("Execution Path:") => {
                    Some(line.clone())
                }
                _ => None,
            })
            .next()
            .unwrap_or_default();
        if !path_line.contains("persisted_secondary_index_snapshot") {
            failures.push((
                format!("EXPLAIN {sql}"),
                0,
                0,
                vec![vec![Value::Text(path_line)]],
                vec![],
            ));
        }
    }
    assert!(failures.is_empty(), "phase-2 index lookups: {failures:#?}");
}
