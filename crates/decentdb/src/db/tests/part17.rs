fn ddb124_config() -> DbConfig {
    DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        background_checkpoint_worker: false,
        ..DbConfig::default()
    }
}

fn ddb124_row_count(db: &Db, table: &str) -> i64 {
    let result = db
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count rows");
    match result.rows()[0].values()[0] {
        Value::Int64(count) => count,
        ref other => panic!("unexpected COUNT(*) value {other:?}"),
    }
}

#[test]
fn explicit_transaction_rollback_discards_paged_delete_and_update() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("ddb124-rollback.ddb");
    let config = ddb124_config();
    let db = Db::create(&path, config.clone()).expect("create db");
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, code TEXT, qty INT64)")
        .expect("create table");
    db.execute("CREATE INDEX items_code_idx ON items (code)")
        .expect("create index");
    for id in 1..=100 {
        db.execute(&format!(
            "INSERT INTO items VALUES ({id}, 'code-{id}', {id})"
        ))
        .expect("insert item");
    }

    db.begin_transaction().expect("begin");
    db.execute("DELETE FROM items WHERE id = 1")
        .expect("delete in txn");
    db.execute("UPDATE items SET qty = 999, code = 'rolled-back' WHERE id = 2")
        .expect("update in txn");
    assert_eq!(ddb124_row_count(&db, "items"), 99);
    db.rollback_transaction().expect("rollback");

    assert_eq!(ddb124_row_count(&db, "items"), 100);
    let row = db
        .execute("SELECT code, qty FROM items WHERE id = 2")
        .expect("read rollback row");
    assert_eq!(
        row.rows()[0].values(),
        &[Value::Text("code-2".to_string()), Value::Int64(2)]
    );

    db.begin_transaction().expect("begin commit");
    db.execute("DELETE FROM items WHERE id = 1")
        .expect("delete before commit");
    db.execute("UPDATE items SET qty = 555 WHERE id = 3")
        .expect("update before commit");
    db.commit_transaction().expect("commit");
    drop(db);

    let db = Db::open(&path, config).expect("reopen");
    assert_eq!(ddb124_row_count(&db, "items"), 99);
    assert!(
        db.execute("SELECT id FROM items WHERE id = 1")
            .expect("read deleted")
            .rows()
            .is_empty()
    );
    let row = db
        .execute("SELECT qty FROM items WHERE id = 3")
        .expect("read committed update");
    assert_eq!(row.rows()[0].values(), &[Value::Int64(555)]);
    db.verify_index("items_code_idx").expect("verify index");
}

#[test]
fn delete_and_update_constraint_failures_roll_back_cleanly() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("ddb124-constraints.ddb");
    let config = ddb124_config();
    let db = Db::create(&path, config.clone()).expect("create db");
    db.execute(
        "CREATE TABLE parents (
            id INT64 PRIMARY KEY,
            code TEXT UNIQUE,
            qty INT64 CHECK (qty >= 0)
        )",
    )
    .expect("create parents");
    db.execute(
        "CREATE TABLE children (
            id INT64 PRIMARY KEY,
            parent_id INT64 REFERENCES parents(id)
        )",
    )
    .expect("create children");
    db.execute("INSERT INTO parents VALUES (1, 'a', 10)")
        .expect("insert parent 1");
    db.execute("INSERT INTO parents VALUES (2, 'b', 20)")
        .expect("insert parent 2");
    db.execute("INSERT INTO children VALUES (1, 1)")
        .expect("insert child");

    db.begin_transaction().expect("begin");
    db.execute("DELETE FROM parents WHERE id = 1")
        .expect_err("restrict FK must reject the delete");
    db.rollback_transaction().expect("rollback after FK failure");
    assert_eq!(ddb124_row_count(&db, "parents"), 2);

    db.begin_transaction().expect("begin unique");
    db.execute("UPDATE parents SET code = 'b' WHERE id = 1")
        .expect_err("unique constraint must reject the update");
    db.rollback_transaction().expect("rollback after unique failure");
    let row = db
        .execute("SELECT code, qty FROM parents WHERE id = 1")
        .expect("read parent after unique failure");
    assert_eq!(
        row.rows()[0].values(),
        &[Value::Text("a".to_string()), Value::Int64(10)]
    );

    db.begin_transaction().expect("begin check");
    db.execute("UPDATE parents SET qty = -1 WHERE id = 2")
        .expect_err("check constraint must reject the update");
    db.rollback_transaction().expect("rollback after check failure");
    let row = db
        .execute("SELECT qty FROM parents WHERE id = 2")
        .expect("read parent after check failure");
    assert_eq!(row.rows()[0].values(), &[Value::Int64(20)]);

    db.execute("DELETE FROM children WHERE id = 1")
        .expect("delete child");
    db.execute("DELETE FROM parents WHERE id = 1")
        .expect("delete parent after child removal");
    drop(db);
    let db = Db::open(&path, config).expect("reopen");
    assert_eq!(ddb124_row_count(&db, "parents"), 1);
    assert_eq!(ddb124_row_count(&db, "children"), 0);
}

#[test]
fn uncommitted_writes_are_invisible_to_a_second_handle() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("ddb124-isolation.ddb");
    let config = ddb124_config();
    let writer = Db::create(&path, config.clone()).expect("create db");
    writer
        .execute("CREATE TABLE notes (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for id in 1..=20 {
        writer
            .execute(&format!("INSERT INTO notes VALUES ({id}, 'body-{id}')"))
            .expect("insert note");
    }

    writer.begin_transaction().expect("begin");
    writer
        .execute("DELETE FROM notes WHERE id = 1")
        .expect("delete in txn");
    writer
        .execute("UPDATE notes SET body = 'uncommitted' WHERE id = 2")
        .expect("update in txn");

    let reader = Db::open(&path, config.clone()).expect("open second handle");
    let count = reader
        .execute("SELECT COUNT(*) FROM notes")
        .expect("reader count");
    assert_eq!(count.rows()[0].values(), &[Value::Int64(20)]);
    let row = reader
        .execute("SELECT body FROM notes WHERE id = 2")
        .expect("reader row");
    assert_eq!(row.rows()[0].values(), &[Value::Text("body-2".to_string())]);

    writer.rollback_transaction().expect("rollback");
    let count = reader
        .execute("SELECT COUNT(*) FROM notes")
        .expect("reader count after rollback");
    assert_eq!(count.rows()[0].values(), &[Value::Int64(20)]);
    drop(reader);
    drop(writer);

    let db = Db::open(&path, config).expect("reopen");
    assert_eq!(ddb124_row_count(&db, "notes"), 20);
}

#[test]
fn bulk_range_delete_updates_btree_search_and_fk_indexes_across_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("ddb124-bulk-delete.ddb");
    let config = ddb124_config();
    let db = Db::create(&path, config.clone()).expect("create db");
    db.execute(
        "CREATE TABLE movies (
            id INT64 PRIMARY KEY,
            title TEXT,
            genre TEXT,
            body TEXT
        )",
    )
    .expect("create movies");
    db.execute(
        "CREATE TABLE reviews (
            id INT64 PRIMARY KEY,
            movie_id INT64 REFERENCES movies(id) ON DELETE CASCADE,
            stars INT64
        )",
    )
    .expect("create reviews");
    for id in 1..=300 {
        db.execute(&format!(
            "INSERT INTO movies VALUES ({id}, 'movie {id}', 'genre{}', 'alpha beta needle {id}')",
            id % 7
        ))
        .expect("insert movie");
        db.execute(&format!(
            "INSERT INTO reviews VALUES ({id}, {id}, {})",
            (id % 5) + 1
        ))
        .expect("insert review");
    }
    db.execute("CREATE INDEX movies_genre_idx ON movies (genre)")
        .expect("create btree index");
    db.execute("CREATE INDEX movies_body_trgm ON movies USING trigram (body)")
        .expect("create trigram index");
    db.execute("CREATE INDEX movies_body_fts ON movies USING fulltext (body)")
        .expect("create fulltext index");

    let deleted = db
        .execute("DELETE FROM movies WHERE id BETWEEN 51 AND 150")
        .expect("bulk delete");
    assert_eq!(deleted.affected_rows(), 100);
    assert_eq!(ddb124_row_count(&db, "movies"), 200);
    assert_eq!(ddb124_row_count(&db, "reviews"), 200);
    assert!(db
        .execute("SELECT id FROM movies WHERE id = 100")
        .expect("read deleted row")
        .rows()
        .is_empty());
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM movies WHERE genre = 'genre3'")
            .expect("genre index count")
            .rows()[0]
            .values(),
        &[Value::Int64(28)]
    );
    assert_eq!(
        db.execute("SELECT id FROM movies WHERE body ILIKE '%needle 250%'")
            .expect("trigram lookup")
            .rows()
            .len(),
        1
    );
    assert_eq!(
        db.execute(
            "SELECT id FROM movies WHERE fulltext_match('movies_body_fts', 'needle') \
             ORDER BY id LIMIT 1"
        )
        .expect("fulltext lookup")
        .rows()
        .len(),
        1
    );
    db.verify_index("movies_genre_idx").expect("verify btree");
    db.verify_index("movies_body_trgm").expect("verify trigram");

    db.checkpoint().expect("checkpoint");
    drop(db);
    let db = Db::open(&path, config).expect("reopen");
    assert_eq!(ddb124_row_count(&db, "movies"), 200);
    assert_eq!(ddb124_row_count(&db, "reviews"), 200);
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM movies WHERE genre = 'genre3'")
            .expect("genre index count after reopen")
            .rows()[0]
            .values(),
        &[Value::Int64(28)]
    );
    assert_eq!(
        db.execute("SELECT id FROM movies WHERE id BETWEEN 40 AND 60")
            .expect("range after reopen")
            .rows()
            .len(),
        11
    );
}

