//! Correctness of the id-only ordered trigram fast path.
//!
//! The runtime index keeps the original indexed text so a LIKE candidate can
//! be verified without fetching the base table. These tests cover ordering,
//! limits, writes that change the match set, case-insensitive matching and a
//! probe that must fall back because the pattern is too short for the index.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open() -> (TempDir, Db) {
    let dir = TempDir::new().expect("tempdir");
    let db = Db::open_or_create(dir.path().join("docs.ddb"), DbConfig::default())
        .expect("open database");
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
        .expect("create table");
    db.execute(
        "INSERT INTO docs \
         SELECT value, \
           CASE WHEN value % 3 = 0 THEN 'priority shipment' \
                WHEN value % 5 = 0 THEN 'routine shipment' \
                ELSE 'other parcel' END \
         FROM generate_series(1, 80)",
    )
    .expect("seed rows");
    db.execute("CREATE INDEX idx_docs_body ON docs USING trigram(body)")
        .expect("create trigram index");
    (dir, db)
}

fn ids(db: &Db, sql: &str) -> Vec<i64> {
    db.execute(sql)
        .expect("query")
        .rows()
        .iter()
        .map(|row| match row.values().first() {
            Some(Value::Int64(id)) => *id,
            other => panic!("expected id, got {other:?}"),
        })
        .collect()
}

#[test]
fn ordered_id_projection_matches_like_candidates() {
    let (_dir, db) = open();
    let expected: Vec<i64> = (1..=80).filter(|id| id % 3 == 0).collect();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body LIKE '%riori%' ORDER BY id"
        ),
        expected
    );

    let mut descending = expected.clone();
    descending.reverse();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body LIKE '%riori%' ORDER BY id DESC"
        ),
        descending
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body LIKE '%riori%' ORDER BY id \
             LIMIT 4 OFFSET 2"
        ),
        expected[2..6]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body ILIKE '%RIORI%' ORDER BY id"
        ),
        expected
    );
}

#[test]
fn ordered_id_projection_tracks_updates_and_deletes() {
    let (_dir, db) = open();
    db.execute("UPDATE docs SET body = 'other parcel' WHERE id IN (6, 12)")
        .expect("update rows");
    db.execute("DELETE FROM docs WHERE id = 18")
        .expect("delete row");

    let expected: Vec<i64> = (1..=80)
        .filter(|id| id % 3 == 0 && *id != 6 && *id != 12 && *id != 18)
        .collect();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body LIKE '%riori%' ORDER BY id"
        ),
        expected
    );
}

#[test]
fn short_patterns_fall_back_without_losing_matches() {
    let (_dir, db) = open();
    let expected: Vec<i64> = (1..=80).filter(|id| id % 3 == 0).collect();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body LIKE '%ri%' ORDER BY id"
        ),
        expected
    );
}
