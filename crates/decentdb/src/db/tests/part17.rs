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

#[test]
fn bulk_range_delete_updates_paged_plain_partial_and_composite_indexes() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-partial-delete.ddb");
    let config = ddb124_config();
    let db = Db::create(&path, config.clone()).expect("create db");
    db.execute(
        "CREATE TABLE documents (
            id INT64 PRIMARY KEY,
            rank INT64 NOT NULL,
            label TEXT NOT NULL,
            category TEXT NOT NULL,
            payload TEXT NOT NULL
        )",
    )
    .expect("create documents");
    db.execute("CREATE INDEX documents_rank_idx ON documents(rank)")
        .expect("create rank index");
    db.execute("CREATE UNIQUE INDEX documents_label_idx ON documents(label)")
        .expect("create label index");
    db.execute("CREATE INDEX documents_category_partial ON documents(category) WHERE category <> ''")
        .expect("create partial index");
    db.execute("CREATE INDEX documents_rank_label_idx ON documents(rank, label)")
        .expect("create composite index");

    db.begin_transaction().expect("begin inserts");
    let padding = "p".repeat(256);
    for id in 1..=800 {
        let label = format!("label-{id:04}");
        let category = if id % 4 == 0 {
            String::new()
        } else {
            format!("cat-{}", id % 11)
        };
        db.execute(&format!(
            "INSERT INTO documents VALUES ({id}, {}, '{label}', '{category}', '{padding}')",
            id % 37
        ))
        .expect("insert document");
    }
    db.commit_transaction().expect("commit inserts");
    drop(db);

    let db = Db::open(&path, config.clone()).expect("reopen for bulk delete");
    let deleted = db
        .execute("DELETE FROM documents WHERE id BETWEEN 201 AND 600")
        .expect("bulk delete");
    assert_eq!(deleted.affected_rows(), 400);
    assert_eq!(ddb124_row_count(&db, "documents"), 400);

    let count = |sql: &str| -> i64 {
        match db
            .execute(sql)
            .expect("count query")
            .rows()[0]
            .values()[0]
        {
            Value::Int64(value) => value,
            ref other => panic!("unexpected count value {other:?}"),
        }
    };
    let remaining = |id: i64| id <= 200 || id >= 601;
    let expected_rank = (1..=800)
        .filter(|id| remaining(*id) && id % 37 == 5)
        .count() as i64;
    assert_eq!(
        count("SELECT COUNT(*) FROM documents WHERE rank = 5"),
        expected_rank
    );
    let expected_category = (1..=800)
        .filter(|id| remaining(*id) && id % 4 != 0 && id % 11 == 3)
        .count() as i64;
    assert_eq!(
        count("SELECT COUNT(*) FROM documents WHERE category = 'cat-3'"),
        expected_category
    );

    assert!(db
        .execute("SELECT id FROM documents WHERE label = 'label-0300'")
        .expect("read deleted unique label")
        .rows()
        .is_empty());
    assert_eq!(
        db.execute("SELECT id FROM documents WHERE label = 'label-0700'")
            .expect("read remaining unique label")
            .rows()[0]
            .values(),
        &[Value::Int64(700)]
    );
    assert_eq!(
        db.execute("SELECT id FROM documents WHERE rank = 5 AND label = 'label-0042'")
            .expect("composite lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(42)]
    );
    drop(db);

    let db = Db::open(&path, config).expect("reopen after bulk delete");
    assert_eq!(ddb124_row_count(&db, "documents"), 400);
    assert_eq!(
        db.execute("SELECT id FROM documents WHERE rank = 5 AND label = 'label-0042'")
            .expect("reopen composite lookup")
            .rows()[0]
            .values(),
        &[Value::Int64(42)]
    );
}

#[test]
fn bulk_range_delete_fk_restrict_checks_dense_child_index_ranges() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("bulk-fk-range.ddb");
    let config = ddb124_config();
    let db = Db::create(&path, config).expect("create db");
    db.execute("CREATE TABLE parents (id INT64 PRIMARY KEY)")
        .expect("create parents");
    db.execute(
        "CREATE TABLE child_simple (
            id INT64 PRIMARY KEY,
            parent_id INT64 NOT NULL REFERENCES parents(id)
        )",
    )
    .expect("create simple child");
    db.execute(
        "CREATE TABLE child_combo (
            parent_id INT64 NOT NULL REFERENCES parents(id),
            child_id INT64 NOT NULL,
            PRIMARY KEY (parent_id, child_id)
        )",
    )
    .expect("create composite child");
    db.execute("CREATE INDEX child_simple_parent_idx ON child_simple(parent_id)")
        .expect("create child parent index");

    db.begin_transaction().expect("begin inserts");
    for id in 1..=600 {
        db.execute(&format!("INSERT INTO parents VALUES ({id})"))
            .expect("insert parent");
    }
    for id in 1..=300 {
        db.execute(&format!(
            "INSERT INTO child_simple VALUES ({id}, {id})"
        ))
        .expect("insert simple child");
        db.execute(&format!(
            "INSERT INTO child_combo VALUES ({id}, {id})"
        ))
        .expect("insert composite child");
    }
    db.commit_transaction().expect("commit inserts");

    // Hydrate both child indexes so the restrict check executes the dense
    // INT64 and composite-prefix range prechecks.
    assert_eq!(
        db.execute("SELECT id FROM child_simple WHERE parent_id = 1")
            .expect("simple child index lookup")
            .rows()
            .len(),
        1
    );
    assert_eq!(
        db.execute("SELECT child_id FROM child_combo WHERE parent_id = 1")
            .expect("composite child index lookup")
            .rows()
            .len(),
        1
    );

    let deleted = db
        .execute("DELETE FROM parents WHERE id BETWEEN 401 AND 500")
        .expect("delete outside child range");
    assert_eq!(deleted.affected_rows(), 100);
    assert_eq!(ddb124_row_count(&db, "parents"), 500);

    let error = db
        .execute("DELETE FROM parents WHERE id BETWEEN 101 AND 200")
        .expect_err("FK restrict must reject delete overlapping child range");
    assert!(
        error.to_string().contains("foreign key"),
        "unexpected FK error: {error}"
    );
    assert_eq!(ddb124_row_count(&db, "parents"), 500);
    assert_eq!(ddb124_row_count(&db, "child_simple"), 300);
    assert_eq!(ddb124_row_count(&db, "child_combo"), 300);
}
