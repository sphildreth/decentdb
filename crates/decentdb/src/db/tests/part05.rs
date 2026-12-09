#[test]
fn paged_row_storage_insert_select_returning_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-insert-select-returning-after-reopen.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive table");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"loaded_table_count\":0"),
            "expected paged-backed tables to stay deferred at reopen, got: {json_open}"
        );
        assert!(
            json_open.contains("\"deferred_table_count\":2"),
            "expected both paged-backed tables to stay deferred at reopen, got: {json_open}"
        );

        let untouched_chunk_pointers = {
            let runtime_before = db.inner.engine.read().expect("engine runtime lock");
            let docs_before = runtime_before
                .persisted_tables
                .get("docs")
                .expect("persisted docs before insert");
            let page_store = PagerReadStore { db: &db };
            let manifest_before = read_overflow(&page_store, docs_before.pointer)
                .expect("read paged manifest before insert");
            let manifest_before = decode_paged_table_manifest_payload(&manifest_before)
                .expect("decode paged manifest before insert");
            assert!(
                manifest_before.chunks.len() > 2,
                "expected multiple docs chunks before insert"
            );
            manifest_before
                .chunks
                .iter()
                .take(manifest_before.chunks.len() - 1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        let returning = db
            .execute(
                "INSERT INTO docs \
                     SELECT doc_id + 96, doc_id + 1000, note \
                     FROM archive \
                     WHERE id = 1 \
                     RETURNING n",
            )
            .expect("insert select returning after reopen");
        assert_eq!(scalar_i64(&returning), 1001);

        let json_after = db
            .inspect_storage_state_json()
            .expect("json after insert select returning");
        assert!(
            json_after.contains("\"loaded_table_count\":0"),
            "expected INSERT .. SELECT RETURNING to avoid resident table loads, got: {json_after}"
        );
        assert!(
            json_after.contains("\"deferred_table_count\":2"),
            "expected INSERT .. SELECT RETURNING to keep both paged tables deferred, got: {json_after}"
        );

        untouched_chunk_pointers
    };

    let db = Db::open_or_create(&path, config).expect("reopen mutated db");
    let preserved_untouched = {
        let runtime_after = db.inner.engine.read().expect("engine runtime lock");
        let docs_after = runtime_after
            .persisted_tables
            .get("docs")
            .expect("persisted docs after insert");
        assert!(
            docs_after.pointer.is_table_paged_manifest(),
            "inserted table should remain paged"
        );
        let page_store = PagerReadStore { db: &db };
        let manifest_after = read_overflow(&page_store, docs_after.pointer)
            .expect("read paged manifest after insert");
        let manifest_after = decode_paged_table_manifest_payload(&manifest_after)
            .expect("decode paged manifest after insert");
        assert_eq!(
            manifest_after
                .chunks
                .iter()
                .map(|chunk| chunk.row_count)
                .sum::<usize>(),
            97,
            "paged manifest row counts should reflect the insert"
        );
        manifest_after
            .chunks
            .iter()
            .filter_map(|chunk| {
                untouched_chunk_pointers
                    .contains(&chunk.pointer)
                    .then_some(chunk.pointer)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        preserved_untouched, untouched_chunk_pointers,
        "untouched paged docs chunks should retain their original pointers after reopen-time INSERT .. SELECT RETURNING"
    );

    let inserted = db
        .execute("SELECT n FROM docs WHERE id = 97")
        .expect("point lookup after insert select");
    assert_eq!(scalar_i64(&inserted), 1001);
}

#[test]
fn paged_row_storage_union_all_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-union-all-after-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(1024);
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_open = db.inspect_storage_state_json().expect("json at reopen");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed tables to stay deferred at reopen, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected both paged-backed tables deferred at reopen, got: {json_open}"
    );

    let result = db
        .execute(
            "SELECT id FROM docs WHERE id = 1 \
                 UNION ALL \
                 SELECT doc_id FROM archive WHERE id = 2 \
                 ORDER BY id",
        )
        .expect("union all query after reopen");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(1)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(2)]);

    let json_after = db.inspect_storage_state_json().expect("json after union");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected UNION ALL to avoid resident table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected UNION ALL to keep both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_subquery_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-subquery-after-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(1024);
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_open = db.inspect_storage_state_json().expect("json at reopen");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed tables to stay deferred at reopen, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected both paged-backed tables deferred at reopen, got: {json_open}"
    );

    let result = db
        .execute(
            "SELECT id FROM docs \
                 WHERE id IN (SELECT doc_id FROM archive WHERE id = 2)",
        )
        .expect("subquery after reopen");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after subquery");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected subquery execution to avoid resident table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected subquery execution to keep both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_from_subquery_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-from-subquery-after-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(1024);
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_open = db.inspect_storage_state_json().expect("json at reopen");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed tables to stay deferred at reopen, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected both paged-backed tables deferred at reopen, got: {json_open}"
    );

    let result = db
        .execute(
            "SELECT q.id, archive.note \
                 FROM (SELECT id FROM docs WHERE id = 2) AS q \
                 JOIN archive ON archive.doc_id = q.id",
        )
        .expect("from-subquery join after reopen");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values()[0], Value::Int64(2));

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after from-subquery");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected FROM-subquery execution to avoid resident table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected FROM-subquery execution to keep both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_insert_returning_keeps_paged_runtime_state() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare seed insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert seed row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction().expect("begin sql transaction");
    let json_before = db
        .inspect_storage_state_json()
        .expect("inspect state at txn begin");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected no eager resident load at BEGIN, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred at BEGIN, got: {json_before}"
    );

    let inserted = db
        .execute_with_params(
            "INSERT INTO docs VALUES ($1, $2, $3) RETURNING n",
            &[
                Value::Int64(97),
                Value::Int64(9600),
                Value::Text("z".repeat(2048)),
            ],
        )
        .expect("insert inside shared sql transaction");
    assert_eq!(scalar_i64(&inserted), 9600);
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.tables.len(),
            1,
            "expected transaction runtime to load only the target table for INSERT RETURNING"
        );
        assert!(matches!(
            state.runtime.tables.get("docs"),
            Some(TableRowSource::Paged(_))
        ));
    }
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count inside shared txn")
        ),
        97
    );
    db.commit_transaction().expect("commit shared txn");

    let reopened = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen committed db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT COUNT(*) FROM docs")
                .expect("count after shared txn commit")
        ),
        97
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_insert_on_conflict_do_update_keeps_paged_runtime_state()
{
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-upsert-update.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            1,
            "expected paged table deferred at BEGIN"
        );
    }

    let returning = db
        .execute_with_params(
            "INSERT INTO docs VALUES (1, 100, $1) \
                 ON CONFLICT(id) DO UPDATE SET n = excluded.n + 1 \
                 RETURNING n",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("insert on conflict do update inside shared sql transaction");
    assert_eq!(scalar_i64(&returning), 101);
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.tables.len(),
            1,
            "expected transaction runtime to load only the target table for INSERT .. ON CONFLICT DO UPDATE"
        );
        assert!(matches!(
            state.runtime.tables.get("docs"),
            Some(TableRowSource::Paged(_))
        ));
    }
    db.commit_transaction().expect("commit shared txn");

    let reopened = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen committed db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT n FROM docs WHERE id = 1")
                .expect("point lookup after shared txn commit")
        ),
        101
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_insert_on_conflict_parent_key_update_keeps_paged_runtime_state()
 {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-upsert-parent-key.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, code INTEGER, body TEXT)")
            .expect("create parent");
        db.execute("CREATE UNIQUE INDEX parent_code_idx ON parent(code)")
            .expect("create parent code index");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_code INTEGER REFERENCES parent(code) ON UPDATE SET NULL, body TEXT)",
            )
            .expect("create child");
        let parent_body = "p".repeat(2048);
        let child_body = "c".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let parent_insert = txn
            .prepare("INSERT INTO parent VALUES ($1, $2, $3)")
            .expect("prepare parent insert");
        let child_insert = txn
            .prepare("INSERT INTO child VALUES ($1, $2, $3)")
            .expect("prepare child insert");
        for i in 0_i64..32_i64 {
            parent_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(parent_body.clone()),
                    ],
                )
                .expect("insert parent row");
            if i < 16 {
                child_insert
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(i + 1),
                            Value::Int64(i + 1),
                            Value::Text(child_body.clone()),
                        ],
                    )
                    .expect("insert child row");
            }
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected parent and child tables deferred at BEGIN"
        );
    }

    let returning = db
        .execute_with_params(
            "INSERT INTO parent VALUES (1, 1001, $1) \
                 ON CONFLICT(id) DO UPDATE SET code = excluded.code \
                 RETURNING code",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("parent-key upsert inside shared sql transaction");
    assert_eq!(scalar_i64(&returning), 1001);
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.tables.len(),
            2,
            "expected transaction runtime to load target and child tables for parent-key INSERT .. ON CONFLICT DO UPDATE"
        );
        assert!(matches!(
            state.runtime.tables.get("parent"),
            Some(TableRowSource::Paged(_))
        ));
        assert!(matches!(
            state.runtime.tables.get("child"),
            Some(TableRowSource::Paged(_))
        ));
    }
    db.commit_transaction().expect("commit shared txn");

    let reopened = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen committed db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT code FROM parent WHERE id = 1")
                .expect("parent after shared txn commit")
        ),
        1001
    );
    let child_parent = reopened
        .execute("SELECT parent_code FROM child WHERE id = 1")
        .expect("child after shared txn commit")
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(child_parent, Value::Null);
}

#[test]
fn paged_row_storage_shared_sql_transaction_insert_on_conflict_foreign_key_update_keeps_targeted_runtime_state()
 {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-upsert-foreign-key.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id), body TEXT)",
            )
            .expect("create child");
        let parent_body = "p".repeat(2048);
        let child_body = "c".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let parent_insert = txn
            .prepare("INSERT INTO parent VALUES ($1, $2)")
            .expect("prepare parent insert");
        let child_insert = txn
            .prepare("INSERT INTO child VALUES ($1, $2, $3)")
            .expect("prepare child insert");
        for i in 0_i64..96_i64 {
            parent_insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(i + 1), Value::Text(parent_body.clone())],
                )
                .expect("insert parent row");
            if i < 48 {
                child_insert
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(i + 1),
                            Value::Int64(i + 1),
                            Value::Text(child_body.clone()),
                        ],
                    )
                    .expect("insert child row");
            }
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected parent and child tables deferred at BEGIN"
        );
    }

    let returning = db
        .execute_with_params(
            "INSERT INTO child VALUES (1, 2, $1) \
                 ON CONFLICT(id) DO UPDATE SET parent_id = excluded.parent_id \
                 RETURNING parent_id",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("foreign-key upsert inside shared sql transaction");
    assert_eq!(scalar_i64(&returning), 2);
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.tables.len(),
            2,
            "expected transaction runtime to load target and parent tables for foreign-key INSERT .. ON CONFLICT DO UPDATE"
        );
        assert!(
            state.runtime.tables.contains_key("child"),
            "expected child table to be loaded for foreign-key upsert"
        );
        assert!(
            state.runtime.tables.contains_key("parent"),
            "expected parent table to be loaded for foreign-key validation"
        );
    }
    db.commit_transaction().expect("commit shared txn");

    let reopened = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen committed db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT parent_id FROM child WHERE id = 1")
                .expect("child after shared txn commit")
        ),
        2
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_insert_select_returning_keeps_paged_runtime_state() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-insert-select.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive table");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected both paged tables deferred at BEGIN"
        );
    }

    let inserted = db
        .execute(
            "INSERT INTO docs \
                 SELECT doc_id + 96, doc_id + 1000, note \
                 FROM archive \
                 WHERE id = 1 \
                 RETURNING n",
        )
        .expect("insert select returning inside shared sql transaction");
    assert_eq!(scalar_i64(&inserted), 1001);
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.tables.len(),
            2,
            "expected transaction runtime to load only target and source tables for INSERT .. SELECT RETURNING"
        );
        assert!(matches!(
            state.runtime.tables.get("docs"),
            Some(TableRowSource::Paged(_))
        ));
        assert!(matches!(
            state.runtime.tables.get("archive"),
            Some(TableRowSource::Paged(_))
        ));
    }
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count inside shared txn")
        ),
        97
    );
    db.commit_transaction().expect("commit shared txn");

    let reopened = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen committed db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT n FROM docs WHERE id = 97")
                .expect("point lookup after shared txn commit")
        ),
        1001
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_union_all_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-union-all.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(1024);
        let mut txn = db.transaction().expect("begin seed txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected both paged tables deferred at BEGIN"
        );
    }

    let result = db
        .execute(
            "SELECT id FROM docs WHERE id = 1 \
                 UNION ALL \
                 SELECT doc_id FROM archive WHERE id = 2 \
                 ORDER BY id",
        )
        .expect("shared transaction union all");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(1)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(2)]);

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after union");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected UNION ALL fast path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected UNION ALL fast path to keep both tables deferred in the transaction runtime"
        );
    }
    db.commit_transaction().expect("commit shared txn");
}

#[test]
fn paged_row_storage_shared_sql_transaction_subquery_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-subquery.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(1024);
        let mut txn = db.transaction().expect("begin seed txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected both paged tables deferred at BEGIN"
        );
    }

    let result = db
        .execute(
            "SELECT id FROM docs \
                 WHERE id IN (SELECT doc_id FROM archive WHERE id = 2)",
        )
        .expect("shared transaction subquery");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after subquery");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected subquery fast path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected subquery fast path to keep both tables deferred in the transaction runtime"
        );
    }
    db.commit_transaction().expect("commit shared txn");
}

#[test]
fn paged_row_storage_cte_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-cte-after-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert docs row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "WITH scoped AS (SELECT id, n FROM docs WHERE n >= 90) \
                 SELECT id FROM scoped WHERE n < 95 ORDER BY id",
        )
        .expect("query non-recursive cte");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::Int64(91),
            Value::Int64(92),
            Value::Int64(93),
            Value::Int64(94),
            Value::Int64(95),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after cte");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected non-recursive CTE query to avoid live-runtime table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected docs to remain deferred after non-recursive CTE query, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_values_cte_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-values-cte-after-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert docs row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "WITH threshold(v) AS (VALUES (90)) \
                 SELECT id FROM docs WHERE n >= (SELECT v FROM threshold) ORDER BY id LIMIT 3",
        )
        .expect("query VALUES CTE");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(91), Value::Int64(92), Value::Int64(93)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after values cte");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected VALUES CTE query to avoid live-runtime table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected docs to remain deferred after VALUES CTE query, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_cte_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-cte.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert docs row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            1,
            "expected docs deferred at BEGIN"
        );
    }

    let result = db
        .execute(
            "WITH scoped AS (SELECT id, n FROM docs WHERE n >= 90) \
                 SELECT id FROM scoped WHERE n < 95 ORDER BY id",
        )
        .expect("shared transaction CTE query");
    assert_eq!(result.rows().len(), 5);

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after cte");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected CTE fast path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            1,
            "expected CTE fast path to keep docs deferred in the transaction runtime"
        );
    }
    db.commit_transaction().expect("commit shared txn");
}

#[test]
fn paged_row_storage_shared_sql_transaction_from_subquery_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-from-subquery.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        let docs_body = "x".repeat(2048);
        let archive_note = "y".repeat(1024);
        let mut txn = db.transaction().expect("begin seed txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..96_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(docs_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i + 1),
                        Value::Text(format!("{archive_note}-{i}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected both paged tables deferred at BEGIN"
        );
    }

    let result = db
        .execute(
            "SELECT q.id, archive.note \
                 FROM (SELECT id FROM docs WHERE id = 2) AS q \
                 JOIN archive ON archive.doc_id = q.id",
        )
        .expect("shared transaction from-subquery");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values()[0], Value::Int64(2));

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after from-subquery");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected FROM-subquery fast path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected FROM-subquery fast path to keep both tables deferred in the transaction runtime"
        );
    }
    db.commit_transaction().expect("commit shared txn");
}

#[test]
fn dump_sql_keeps_deferred_paged_tables_unloaded_after_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("dump-sql-keeps-deferred-paged-tables-unloaded.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed table to stay deferred at open, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to stay deferred at open, got: {json_open}"
    );

    let dump = db.dump_sql().expect("dump sql");
    assert!(
        dump.contains("CREATE TABLE \"docs\""),
        "dump missing table DDL: {dump}"
    );
    assert!(
        dump.contains("INSERT INTO \"docs\""),
        "dump missing row inserts: {dump}"
    );

    let json_after = db.inspect_storage_state_json().expect("json after dump");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected dump_sql to avoid live materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected dump_sql to keep paged-backed table deferred, got: {json_after}"
    );
}

#[test]
fn dump_sql_in_shared_sql_transaction_includes_deferred_rows_without_loading_runtime() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("dump-sql-shared-transaction-deferred-rows.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("seed txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            1,
            "expected paged table deferred at BEGIN"
        );
    }

    let dump = db.dump_sql().expect("dump sql in shared txn");
    assert!(
        dump.contains("CREATE TABLE \"docs\""),
        "dump missing table DDL: {dump}"
    );
    assert!(
        dump.contains("INSERT INTO \"docs\""),
        "dump missing row inserts: {dump}"
    );

    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected dump_sql to keep the shared transaction runtime deferred"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            1,
            "expected dump_sql to leave the shared transaction table deferred"
        );
    }
    db.commit_transaction().expect("commit shared txn");
}

