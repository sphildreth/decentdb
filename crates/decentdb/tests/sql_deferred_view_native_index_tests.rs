//! Regression coverage for deferred three-table view lookups and limits.
//!
//! These cases deliberately use generic table names and exercise the observed
//! and persisted-index paths after a checkpoint, including the path where the
//! row directory/chunk caches are already warm.

use decentdb::{Db, DbConfig, QueryResult, Value};
use std::path::Path;
use tempfile::TempDir;

const CHAPTER_ROWS: i64 = 10_200;

fn config(disable_fast_paths: bool) -> DbConfig {
    DbConfig {
        disable_fast_paths,
        ..DbConfig::default()
    }
}

fn seed(path: &Path, disable_fast_paths: bool) {
    let db = Db::open_or_create(path, config(disable_fast_paths)).expect("open db");
    db.execute_batch(
        "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE books (
             id INTEGER PRIMARY KEY,
             author_id INTEGER NOT NULL,
             title TEXT NOT NULL
         );
         CREATE TABLE chapters (
             id INTEGER PRIMARY KEY,
             book_id INTEGER NOT NULL,
             title TEXT NOT NULL
         );
         CREATE INDEX idx_books_author ON books (author_id);
         CREATE INDEX idx_chapters_book ON chapters (book_id);
         CREATE VIEW chapter_view AS
             SELECT a.id AS author_id, a.name AS author_name,
                    b.id AS book_id, b.title AS book_title,
                    c.id AS chapter_id, c.title AS chapter_title
             FROM authors a
             JOIN books b ON b.author_id = a.id
             JOIN chapters c ON c.book_id = b.id;",
    )
    .expect("create schema");
    db.execute("INSERT INTO authors (id, name) VALUES (1, 'Author One'), (2, 'Author Two')")
        .expect("insert authors");
    db.execute(
        "INSERT INTO books (id, author_id, title) VALUES
         (1, 1, 'Book 1'), (2, 1, 'Book 2'), (3, 1, 'Book 3'), (4, 1, 'Book 4'),
         (5, 1, 'Book 5'), (6, 1, 'Book 6'), (7, 1, 'Book 7'), (8, 1, 'Book 8'),
         (9, 1, 'Book 9'), (10, 1, 'Book 10'), (11, 2, 'Book 11'),
         (12, 2, 'Book 12'), (13, 2, 'Book 13'), (14, 2, 'Book 14'),
         (15, 2, 'Book 15'), (16, 2, 'Book 16'), (17, 2, 'Book 17'),
         (18, 2, 'Book 18'), (19, 2, 'Book 19'), (20, 2, 'Book 20')",
    )
    .expect("insert books");
    {
        let mut txn = db.transaction().expect("begin");
        let insert = txn
            .prepare("INSERT INTO chapters (id, book_id, title) VALUES ($1, $2, $3)")
            .expect("prepare chapter insert");
        for id in 1..=CHAPTER_ROWS {
            let book_id = ((id - 1) % 20) + 1;
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Int64(book_id),
                        Value::Text(format!("Chapter {id}")),
                    ],
                )
                .expect("insert chapter");
        }
        txn.commit().expect("commit chapters");
    }
    db.checkpoint_wal().expect("checkpoint");
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    let mut rows = result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect::<Vec<_>>();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn assert_deferred(db: &Db, context: &str) {
    let state = db.inspect_storage_state_json().expect("inspect storage");
    assert!(
        state.contains("\"loaded_table_count\":0"),
        "{context}: expected no resident base tables, got {state}"
    );
    assert!(
        state.contains("\"deferred_table_count\":3"),
        "{context}: expected all view base tables to remain deferred, got {state}"
    );
}

#[test]
fn deferred_view_lookup_and_limit_match_generic_and_keep_tables_deferred() {
    let dir = TempDir::new().expect("tempdir");
    let fast_path = dir.path().join("fast.ddb");
    let generic_path = dir.path().join("generic.ddb");
    seed(&fast_path, false);
    seed(&generic_path, true);

    let fast = Db::open_or_create(&fast_path, config(false)).expect("reopen fast");
    let generic = Db::open_or_create(&generic_path, config(true)).expect("reopen generic");

    assert_deferred(&fast, "after reopen");

    let limit_sql = "SELECT author_id, author_name, book_title, chapter_title \
                     FROM chapter_view LIMIT 20000";
    let filter_sql = "SELECT book_title, chapter_title FROM chapter_view WHERE author_id = 1";

    // The limit path warms the row directory/chunk caches, then the filtered
    // lookup must still agree with the generic executor and avoid loading the
    // base tables.
    let fast_limit = fast.execute(limit_sql).expect("fast limit");
    let generic_limit = generic.execute(limit_sql).expect("generic limit");
    assert_eq!(rows(&fast_limit), rows(&generic_limit));
    assert_deferred(&fast, "after LIMIT view query");

    let fast_filter = fast
        .execute_with_params(filter_sql, &[])
        .expect("fast filtered view");
    let generic_filter = generic
        .execute_with_params(filter_sql, &[])
        .expect("generic filtered view");
    assert_eq!(rows(&fast_filter), rows(&generic_filter));
    assert_deferred(&fast, "after filtered view query");

    // Repeat both shapes after the caches are warm. This exercises the
    // observed-current memory-only path when the base tables are deferred.
    let fast_limit_again = fast.execute(limit_sql).expect("fast limit repeat");
    assert_eq!(rows(&fast_limit_again), rows(&generic_limit));
    let fast_filter_again = fast
        .execute_with_params(filter_sql, &[])
        .expect("fast filtered view repeat");
    assert_eq!(rows(&fast_filter_again), rows(&generic_filter));
    assert_deferred(&fast, "after warm view queries");
}
