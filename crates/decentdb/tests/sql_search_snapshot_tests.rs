//! Persisted full-text and trigram search snapshot tests (DDB-115, ADR 0235).
//!
//! Cold queries on a deferred database must use the persisted postings snapshot,
//! return exactly the same rows as the warm runtime index, and fall back to the
//! rebuild path after DML invalidates the snapshot.

use decentdb::{Db, DbConfig, QueryResult, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(path, DbConfig::default()).expect("open db")
}

fn seed_docs(db: &Db) {
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, title TEXT, body TEXT)")
        .expect("create table");
    db.execute(
        "INSERT INTO docs (id, title, body) VALUES \
         (1, 'DecentDB Rust', 'alpha database search engine'), \
         (2, 'SQLite notes', 'alpha beta database extensions'), \
         (3, 'Other', 'beta queue processing'), \
         (4, 'Alpha again', 'alpha alpha alpha needle in a haystack'), \
         (5, 'Haystack', 'needle alpha beta gamma')",
    )
    .expect("insert docs");
    db.execute("CREATE INDEX idx_docs_search ON docs USING fulltext (title, body)")
        .expect("create fulltext index");
    db.execute("CREATE INDEX idx_docs_trigram ON docs USING trigram (body)")
        .expect("create trigram index");
    db.execute("CREATE INDEX idx_docs_title_trigram ON docs USING trigram (title)")
        .expect("create title trigram index");
}

fn cold_db(path: &std::path::Path) -> Db {
    {
        let db = open(path);
        seed_docs(&db);
        db.checkpoint().expect("checkpoint");
    }
    // Cold open: the table is deferred and the runtime search indexes are gone.
    open(path)
}

fn warm_db() -> Db {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open memory db");
    seed_docs(&db);
    db
}

fn rows_of(result: &QueryResult) -> Vec<Vec<Value>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn execution_path(db: &Db, sql: &str) -> String {
    let explain = db
        .execute(&format!("EXPLAIN ANALYZE {sql}"))
        .expect("explain analyze");
    explain
        .rows()
        .iter()
        .rev()
        .find_map(|row| match row.values().first() {
            Some(Value::Text(line)) => line.strip_prefix("Execution Path: ").map(str::to_string),
            _ => None,
        })
        .unwrap_or_default()
}

#[test]
fn cold_fulltext_bm25_uses_snapshot_and_matches_runtime_results() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("fts-cold.ddb");
    let db = cold_db(&path);
    let sql = "SELECT id, title, bm25('idx_docs_search') AS rank \
               FROM docs \
               WHERE fulltext_match('idx_docs_search', 'alpha') \
               ORDER BY rank DESC LIMIT 3";
    let cold = db.execute(sql).expect("cold fulltext query");
    assert!(
        execution_path(&db, sql).contains("persisted_fulltext_bm25"),
        "cold query did not use the persisted fulltext snapshot"
    );

    let warm = warm_db();
    let expected = warm.execute(sql).expect("warm fulltext query");
    assert_eq!(rows_of(&cold), rows_of(&expected));

    let verification = db
        .verify_index("idx_docs_search")
        .expect("verify fulltext index");
    assert!(verification.valid, "{verification:?}");
}

#[test]
fn cold_trigram_uses_snapshot_and_matches_runtime_results() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("trigram-cold.ddb");
    let db = cold_db(&path);
    let warm = warm_db();
    for sql in [
        "SELECT id FROM docs WHERE body ILIKE '%needle%' ORDER BY id LIMIT 10",
        "SELECT id FROM docs WHERE body ILIKE '%alpha beta%' ORDER BY id LIMIT 10",
        "SELECT id FROM docs WHERE title ILIKE '%Haystack%' ORDER BY id LIMIT 10",
    ] {
        let cold = db.execute(sql).expect("cold trigram query");
        let expected = warm.execute(sql).expect("warm trigram query");
        assert_eq!(rows_of(&cold), rows_of(&expected), "mismatch for {sql}");
    }
    for index in ["idx_docs_trigram", "idx_docs_title_trigram"] {
        let verification = db.verify_index(index).expect("verify trigram index");
        assert!(verification.valid, "{verification:?}");
    }
}

#[test]
fn dml_invalidates_search_snapshots_and_analyze_refreshes_them() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("search-invalidation.ddb");
    let db = cold_db(&path);
    db.execute("INSERT INTO docs VALUES (6, 'New needle', 'needle alpha beta')")
        .expect("insert matching row");
    // Snapshot was invalidated at commit; the query must still be correct.
    let rows = db
        .execute("SELECT id FROM docs WHERE body ILIKE '%needle%' ORDER BY id")
        .expect("trigram after dml");
    assert_eq!(
        rows.rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(4), Value::Int64(5), Value::Int64(6)]
    );
    let fts = db
        .execute(
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_search', 'alpha') \
             ORDER BY bm25('idx_docs_search') DESC, id",
        )
        .expect("fulltext after dml");
    assert!(
        fts.rows()
            .iter()
            .any(|row| row.values()[0] == Value::Int64(6))
    );

    db.execute("ANALYZE docs").expect("analyze docs");
    db.execute("CREATE INDEX idx_docs_search ON docs USING fulltext (title, body)")
        .expect_err("existing index must not be recreated");
    db.checkpoint().expect("checkpoint after analyze");
    drop(db);
    // Reopen so the refreshed snapshot serves the query without the runtime
    // index that ANALYZE itself needed to build.
    let db = open(&path);

    // ANALYZE refreshes snapshots; the cold fulltext path must work again.
    let sql = "SELECT id, bm25('idx_docs_search') AS rank \
               FROM docs \
               WHERE fulltext_match('idx_docs_search', 'needle') \
               ORDER BY rank DESC LIMIT 10";
    let refreshed = db.execute(sql).expect("fulltext after analyze");
    assert!(refreshed.rows().len() >= 3);
    assert!(execution_path(&db, sql).contains("persisted_fulltext_bm25"));
}

#[test]
fn search_snapshots_survive_failed_create_index_commit() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("search-crash.ddb");
    let config = DbConfig::default();
    {
        let db = Db::create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, title TEXT, body TEXT)")
            .expect("create table");
        db.execute("INSERT INTO docs VALUES (1, 'Crash test', 'alpha body')")
            .expect("insert");
        db.checkpoint().expect("checkpoint");
    }
    Db::clear_failpoints().expect("clear failpoints");
    {
        let db = Db::open(&path, config.clone()).expect("open db");
        Db::install_failpoint("wal.write_commit", "error", 1, 0).expect("install failpoint");
        db.execute("CREATE INDEX idx_docs_search ON docs USING fulltext (title, body)")
            .expect_err("index commit should fail");
        Db::clear_failpoints().expect("clear failpoints");
    }
    decentdb::evict_shared_wal(&path).expect("evict wal");
    let db = Db::open(&path, config).expect("reopen");
    db.execute("CREATE INDEX idx_docs_search ON docs USING fulltext (title, body)")
        .expect("recreate fulltext index");
    let result = db
        .execute(
            "SELECT id FROM docs WHERE fulltext_match('idx_docs_search', 'alpha') \
             ORDER BY bm25('idx_docs_search') DESC LIMIT 5",
        )
        .expect("query after recovery");
    assert_eq!(result.rows().len(), 1);
}

#[test]
fn doctor_verifies_persisted_search_indexes() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("doctor-search.ddb");
    drop(cold_db(&path));
    let options = decentdb::DoctorOptions {
        verify_indexes: decentdb::DoctorIndexVerification::Named(vec![
            "idx_docs_search".to_string(),
            "idx_docs_trigram".to_string(),
        ]),
        ..Default::default()
    };
    let report = decentdb::run_doctor(&path, options).expect("run doctor");
    assert_eq!(
        report.status,
        decentdb::DoctorStatus::Ok,
        "{:?}",
        report.findings
    );
}
