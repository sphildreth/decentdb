//! Correctness of the id-only ordered full-text projection path.
//!
//! The fast path answers exact `fulltext_match(...) ORDER BY <rowid>` queries
//! from the full-text index without materialising the base table. These tests
//! exercise ascending/descending order, limits, writes that change the match
//! set, and a phrase query that needs document-level evaluation.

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
           CASE WHEN value % 3 = 0 THEN 'alpha' \
                WHEN value % 5 = 0 THEN 'alphabet' \
                ELSE 'beta' END \
         FROM generate_series(1, 60)",
    )
    .expect("seed rows");
    db.execute("CREATE INDEX idx_docs_body ON docs USING fulltext(body)")
        .expect("create fulltext index");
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
fn ordered_id_projection_matches_the_fulltext_index() {
    let (_dir, db) = open();
    let expected: Vec<i64> = (1..=60).filter(|id| id % 3 == 0).collect();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_body', 'alpha') ORDER BY id"
        ),
        expected
    );

    let mut descending = expected.clone();
    descending.reverse();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_body', 'alpha') ORDER BY id DESC"
        ),
        descending
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_body', 'alpha') \
             ORDER BY id DESC LIMIT 4 OFFSET 2"
        ),
        descending[2..6]
    );
}

#[test]
fn ordered_id_projection_tracks_updates_and_deletes() {
    let (_dir, db) = open();
    db.execute("UPDATE docs SET body = 'beta' WHERE id IN (6, 12)")
        .expect("update rows");
    db.execute("DELETE FROM docs WHERE id = 18")
        .expect("delete row");

    let expected_alpha: Vec<i64> = (1..=60)
        .filter(|id| id % 3 == 0 && *id != 6 && *id != 12 && *id != 18)
        .collect();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_body', 'alpha') ORDER BY id"
        ),
        expected_alpha
    );
}

#[test]
fn ordered_id_projection_supports_document_level_phrase_queries() {
    let (_dir, db) = open();
    db.execute("CREATE TABLE phrases(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
        .expect("create phrase table");
    db.execute(
        "INSERT INTO phrases VALUES \
         (1, 'quick brown fox'), (2, 'quick red fox'), (3, 'brown quick fox')",
    )
    .expect("seed phrases");
    db.execute("CREATE INDEX idx_phrases_body ON phrases USING fulltext(body)")
        .expect("create phrase index");
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM phrases WHERE fulltext_match('idx_phrases_body', '\"quick brown\"') ORDER BY id"
        ),
        vec![1]
    );
}
