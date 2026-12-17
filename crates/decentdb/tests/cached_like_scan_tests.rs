//! Correctness of the decoded text-column LIKE scan cache.
//!
//! The cache is keyed by the paged manifest identity, so a query after a write
//! must rebuild rather than reuse rows from the replaced manifest.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open database")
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
fn cached_like_scan_tracks_writes_and_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("like-cache.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .expect("create table");
        db.execute(
            "INSERT INTO docs SELECT value, \
               CASE WHEN value % 3 = 0 THEN 'priority shipment' ELSE 'other parcel' END \
             FROM generate_series(1, 5000)",
        )
        .expect("seed");
        let expected: Vec<i64> = (1..=5000).filter(|id| id % 3 == 0).collect();
        let sql = "SELECT id FROM docs WHERE body LIKE '%riori%' ORDER BY id";
        assert_eq!(ids(&db, sql), expected);
        assert_eq!(ids(&db, sql), expected);
        assert_eq!(
            ids(
                &db,
                "SELECT id FROM docs WHERE body ILIKE '%RIORI%' ORDER BY id DESC \
                 LIMIT 5 OFFSET 2"
            ),
            expected
                .iter()
                .rev()
                .skip(2)
                .take(5)
                .copied()
                .collect::<Vec<_>>()
        );

        db.execute("UPDATE docs SET body = 'other parcel' WHERE id = 6")
            .expect("update");
        db.execute("DELETE FROM docs WHERE id = 9").expect("delete");
        db.execute("INSERT INTO docs VALUES (5001, 'priority shipment')")
            .expect("insert");
        let expected: Vec<i64> = (1..=5000)
            .filter(|id| id % 3 == 0 && *id != 6 && *id != 9)
            .chain(std::iter::once(5001))
            .collect();
        assert_eq!(ids(&db, sql), expected);
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = open(&path);
    let expected: Vec<i64> = (1..=5000)
        .filter(|id| id % 3 == 0 && *id != 6 && *id != 9)
        .chain(std::iter::once(5001))
        .collect();
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE body LIKE '%riori%' ORDER BY id"
        ),
        expected
    );
}
