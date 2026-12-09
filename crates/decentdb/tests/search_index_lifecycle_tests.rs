//! Full-text and trigram runtime-index lifecycle.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn seed(db: &Db) {
    db.execute_batch(
        "CREATE TABLE reviews (
             id INT64 PRIMARY KEY,
             title TEXT NOT NULL,
             body TEXT NOT NULL
         );
         CREATE INDEX idx_reviews_fts ON reviews USING fulltext(title, body)
             WITH (prefix = '2,3', stopwords = 'none');
         CREATE INDEX idx_reviews_title_trgm ON reviews USING trigram(title);
         INSERT INTO reviews VALUES
             (1, 'Battery life', 'excellent battery durability'),
             (2, 'Sound quality', 'balanced sound'),
             (3, 'Cable', 'durable braided cable');",
    )
    .unwrap();
}

#[test]
fn warm_search_indexes_reports_loaded_indexes_and_sys_visibility() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    seed(&db);
    let report = db.warm_search_indexes().unwrap();
    assert!(
        report.already_loaded + report.rebuilt >= 2,
        "expected both search indexes, got {report:?}"
    );

    let result = db
        .execute(
            "SELECT index_name, kind, state, fresh, entry_count \
             FROM sys_indexes WHERE kind IN ('fulltext', 'trigram') \
             ORDER BY index_name",
        )
        .unwrap();
    assert_eq!(result.rows().len(), 2);
    let states = result
        .rows()
        .iter()
        .map(|row| {
            (
                match &row.values()[1] {
                    Value::Text(kind) => kind.clone(),
                    other => panic!("kind is not text: {other:?}"),
                },
                match &row.values()[2] {
                    Value::Text(state) => state.clone(),
                    other => panic!("state is not text: {other:?}"),
                },
                match &row.values()[3] {
                    Value::Bool(fresh) => *fresh,
                    other => panic!("fresh is not bool: {other:?}"),
                },
            )
        })
        .collect::<Vec<_>>();
    assert!(
        states
            .iter()
            .any(|(kind, state, fresh)| kind == "fulltext" && state == "loaded" && *fresh)
    );
    assert!(
        states
            .iter()
            .any(|(kind, state, fresh)| kind == "trigram" && state == "loaded" && *fresh)
    );

    let fts = db
        .execute(
            "SELECT id FROM reviews \
             WHERE fulltext_match('idx_reviews_fts', 'battery OR durable') ORDER BY id",
        )
        .unwrap();
    assert_eq!(fts.rows().len(), 2);
    let trigram = db
        .execute("SELECT id FROM reviews WHERE title LIKE '%att%' ORDER BY id")
        .unwrap();
    assert_eq!(trigram.rows().len(), 1);

    let count = db
        .execute(
            "SELECT COUNT(*) FROM reviews              WHERE fulltext_match('idx_reviews_fts', 'battery')",
        )
        .unwrap();
    assert_eq!(count.rows()[0].values()[0], Value::Int64(1));
}

#[test]
fn search_indexes_stay_usable_after_writes_and_reopen() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("search-indexes.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).unwrap();
        seed(&db);
        let report = db.warm_search_indexes().unwrap();
        assert!(report.already_loaded + report.rebuilt >= 2);
        db.execute("INSERT INTO reviews VALUES (4, 'Charging', 'durable usb cable')")
            .unwrap();
        let fts = db
            .execute(
                "SELECT id FROM reviews \
                 WHERE fulltext_match('idx_reviews_fts', 'durable') ORDER BY id",
            )
            .unwrap();
        assert_eq!(fts.rows().len(), 2);
        db.checkpoint_wal().unwrap();
    }

    let reopened = Db::open_or_create(&path, DbConfig::default()).unwrap();
    let report = reopened.warm_search_indexes().unwrap();
    assert!(report.already_loaded + report.rebuilt >= 2);
    let fts = reopened
        .execute(
            "SELECT id FROM reviews \
             WHERE fulltext_match('idx_reviews_fts', 'durable') ORDER BY id",
        )
        .unwrap();
    assert_eq!(fts.rows().len(), 2);
    let state = reopened
        .execute("SELECT state FROM sys_indexes WHERE index_name = 'idx_reviews_fts'")
        .unwrap();
    assert_eq!(state.rows()[0].values()[0], Value::Text("loaded".into()));
}

#[test]
fn warm_search_indexes_is_safe_with_multiple_handles() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("search-multi.ddb");
    let writer = Db::open_or_create(&path, DbConfig::default()).unwrap();
    seed(&writer);
    let reader = Db::open_or_create(&path, DbConfig::default()).unwrap();

    let writer_report = writer.warm_search_indexes().unwrap();
    let reader_report = reader.warm_search_indexes().unwrap();
    eprintln!("writer={writer_report:?} reader={reader_report:?}");
    eprintln!(
        "reader sys={:?}",
        reader
            .execute("SELECT index_name,state,fresh FROM sys_indexes")
            .unwrap()
            .rows()
            .iter()
            .map(|r| r.values().to_vec())
            .collect::<Vec<_>>()
    );
    assert!(writer_report.already_loaded + writer_report.rebuilt >= 2);
    assert!(reader_report.already_loaded + reader_report.rebuilt >= 2);

    let reader_hits = reader
        .execute(
            "SELECT id FROM reviews \
             WHERE fulltext_match('idx_reviews_fts', 'battery')",
        )
        .unwrap();
    let writer_hits = writer
        .execute(
            "SELECT id FROM reviews \
             WHERE fulltext_match('idx_reviews_fts', 'battery')",
        )
        .unwrap();
    assert_eq!(reader_hits.rows().len(), 1);
    assert_eq!(writer_hits.rows().len(), 1);
}
