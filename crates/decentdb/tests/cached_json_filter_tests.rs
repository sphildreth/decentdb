//! Correctness of the cached numeric JSON-path count fast path.
//!
//! The cache is tied to the paged manifest and schema generation, so it must
//! be rebuilt after writes.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open database")
}

fn count(db: &Db, sql: &str) -> i64 {
    let rows = db.execute(sql).expect("count query").rows().to_vec();
    assert_eq!(rows.len(), 1, "count query returned {rows:?}");
    match rows[0].values().first() {
        Some(Value::Int64(value)) => *value,
        other => panic!("expected count, got {other:?}"),
    }
}

#[test]
fn cached_json_count_tracks_writes_and_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("json-cache.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, metadata TEXT NOT NULL)")
            .expect("create table");
        db.execute(
            "INSERT INTO docs SELECT value, \
               CASE value % 5 \
                 WHEN 0 THEN '{\"tier\":0}' \
                 WHEN 1 THEN '{\"tier\":1}' \
                 WHEN 2 THEN '{\"tier\":2}' \
                 WHEN 3 THEN '{\"tier\":3}' \
                 ELSE '{\"tier\":4}' END \
             FROM generate_series(1, 5000)",
        )
        .expect("seed");
        let sql = "SELECT COUNT(*) FROM docs WHERE json_extract(metadata, '$.tier') = 2";
        assert_eq!(count(&db, sql), 1000);
        assert_eq!(count(&db, sql), 1000);
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM docs WHERE 2 = json_extract(metadata, '$.tier')"
            ),
            1000
        );

        db.execute("UPDATE docs SET metadata = '{\"tier\":1}' WHERE id = 2")
            .expect("update");
        db.execute("DELETE FROM docs WHERE id = 7").expect("delete");
        db.execute("INSERT INTO docs VALUES (5001, '{\"tier\":2}')")
            .expect("insert");
        assert_eq!(count(&db, sql), 999);
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = open(&path);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM docs WHERE json_extract(metadata, '$.tier') = 2"
        ),
        999
    );
}
