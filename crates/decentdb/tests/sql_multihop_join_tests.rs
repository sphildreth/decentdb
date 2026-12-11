//! Predicate pushdown and multi-hop indexed join execution (DDB-98).

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 20_000;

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

fn seed(db: &Db) {
    db.execute_batch(
        "CREATE TABLE artist(id INTEGER PRIMARY KEY, gid TEXT);
         CREATE UNIQUE INDEX ux_artist_gid ON artist(gid);
         CREATE TABLE artist_credit_name(artist_id INT64, release_id INT64);
         CREATE INDEX ix_acn_artist ON artist_credit_name(artist_id);
         CREATE INDEX ix_acn_release ON artist_credit_name(release_id);
         CREATE TABLE release(id INTEGER PRIMARY KEY, gid TEXT, group_id INT64);
         CREATE INDEX ix_release_group ON release(group_id);
         CREATE TABLE release_meta(release_id INT64, meta TEXT);
         CREATE INDEX ix_meta_release ON release_meta(release_id);
         CREATE TABLE release_group(id INTEGER PRIMARY KEY, gid TEXT);",
    )
    .expect("create schema");

    let mut txn = db.transaction().expect("txn");
    let artist = txn.prepare("INSERT INTO artist VALUES ($1, $2)").unwrap();
    let acn = txn
        .prepare("INSERT INTO artist_credit_name VALUES ($1, $2)")
        .unwrap();
    let release = txn
        .prepare("INSERT INTO release VALUES ($1, $2, $3)")
        .unwrap();
    let meta = txn
        .prepare("INSERT INTO release_meta VALUES ($1, $2)")
        .unwrap();
    let group = txn
        .prepare("INSERT INTO release_group VALUES ($1, $2)")
        .unwrap();
    for id in 1..=ROWS {
        artist
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("artist-gid-{id}"))],
            )
            .unwrap();
        acn.execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id)])
            .unwrap();
        release
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("release-gid-{id}")),
                    Value::Int64(id),
                ],
            )
            .unwrap();
        meta.execute_in(
            &mut txn,
            &[Value::Int64(id), Value::Text(format!("meta-{id}"))],
        )
        .unwrap();
        group
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("group-gid-{id}"))],
            )
            .unwrap();
    }
    txn.commit().expect("commit");
    db.execute("ANALYZE").expect("analyze");
}

const STAR_JOIN: &str = "SELECT g.gid \
     FROM artist a \
     JOIN artist_credit_name acn ON acn.artist_id = a.id \
     JOIN release r ON r.id = acn.release_id \
     JOIN release_meta m ON m.release_id = r.id \
     JOIN release_group g ON g.id = r.group_id \
     WHERE a.gid = 'artist-gid-42'";

#[test]
fn star_join_pushes_filter_and_uses_indexed_joins_at_every_hop() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("multihop.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    seed(&db);

    let plan = explain_text(&db, STAR_JOIN);
    assert!(
        plan.contains("IndexSeek") && plan.contains("a.gid"),
        "filter should be pushed into an IndexSeek on artist:\n{plan}"
    );
    assert!(
        !plan.contains("NestedLoopJoin"),
        "every hop should use an indexed/hash join:\n{plan}"
    );
    assert!(
        plan.matches("IndexedJoin").count() >= 4,
        "expected an IndexedJoin at every hop:\n{plan}"
    );

    let result = db.execute(STAR_JOIN).expect("join query");
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("group-gid-42".into())]
    );

    // Warm query latency (the first query may materialize deferred tables).
    let _ = db.execute(STAR_JOIN).expect("warm join");
    let started = Instant::now();
    let result = db.execute(STAR_JOIN).expect("timed join");
    std::hint::black_box(result.rows().len());
    let elapsed = started.elapsed();
    eprintln!("DDB-98 star join: {elapsed:?}");
    assert!(elapsed < Duration::from_millis(50), "{elapsed:?}");
}

#[test]
fn left_join_predicate_pushdown_preserves_outer_semantics() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE left_t(id INTEGER PRIMARY KEY, gid TEXT);
         CREATE UNIQUE INDEX ux_left_gid ON left_t(gid);
         CREATE TABLE right_t(id INTEGER PRIMARY KEY, left_id INT64);
         CREATE INDEX ix_right_left ON right_t(left_id);
         INSERT INTO left_t VALUES (1, 'one'), (2, 'two'), (3, 'three');
         INSERT INTO right_t VALUES (10, 1);",
    )
    .expect("seed");

    let expected = vec![
        vec![Value::Int64(1), Value::Int64(10)],
        vec![Value::Int64(2), Value::Null],
    ];
    let result = db
        .execute(
            "SELECT l.id, r.id FROM left_t l LEFT JOIN right_t r ON r.left_id = l.id \
             WHERE l.gid = 'one' OR l.gid = 'two' ORDER BY l.id",
        )
        .expect("filtered left join");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn explain_uses_tracked_row_counts_and_clamps_join_cardinality() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY, v INT64);
         CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INT64);
         CREATE TABLE c(id INTEGER PRIMARY KEY, b_id INT64);
         CREATE TABLE d(id INTEGER PRIMARY KEY, c_id INT64);
         CREATE TABLE e(id INTEGER PRIMARY KEY, d_id INT64);
         CREATE TABLE f(id INTEGER PRIMARY KEY, e_id INT64);
         CREATE TABLE g(id INTEGER PRIMARY KEY, f_id INT64);
         CREATE TABLE h(id INTEGER PRIMARY KEY, g_id INT64);
         CREATE TABLE i(id INTEGER PRIMARY KEY, h_id INT64);",
    )
    .expect("schema");
    let mut txn = db.transaction().expect("txn");
    let a = txn.prepare("INSERT INTO a VALUES ($1, $2)").unwrap();
    for id in 1..=2_500 {
        a.execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id)])
            .unwrap();
    }
    txn.commit().unwrap();

    let plan = explain_text(
        &db,
        "SELECT i.id FROM a \
         JOIN b ON b.a_id = a.id JOIN c ON c.b_id = b.id JOIN d ON d.c_id = c.id \
         JOIN e ON e.d_id = d.id JOIN f ON f.e_id = e.id JOIN g ON g.f_id = f.id \
         JOIN h ON h.g_id = g.id JOIN i ON i.h_id = h.id \
         WHERE a.id = 7",
    );
    assert!(
        plan.contains("estRows=250"),
        "EXPLAIN should derive 250 rows (10% of the tracked 2,500), not the 1,000 heuristic:\n{plan}"
    );
    assert!(
        !plan.contains("u64::MAX") && !plan.contains("18446744073709551615"),
        "join cardinality overflowed:\n{plan}"
    );
}
