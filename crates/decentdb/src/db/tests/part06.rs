#[test]
fn integrity_check_keeps_deferred_paged_tables_unloaded_after_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("integrity-check-keeps-deferred-paged-tables-unloaded.ddb");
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

    let result = db
        .execute("PRAGMA integrity_check")
        .expect("integrity check");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Text("ok".to_string())]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after integrity check");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected integrity_check to avoid live materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected integrity_check to keep paged-backed table deferred, got: {json_after}"
    );
}

#[test]
fn integrity_check_in_shared_sql_transaction_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("integrity-check-shared-transaction-deferred.ddb");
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

    let result = db
        .execute("PRAGMA integrity_check")
        .expect("integrity check");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Text("ok".to_string())]);

    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected integrity_check to keep the shared transaction runtime deferred"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            1,
            "expected integrity_check to leave the shared transaction table deferred"
        );
    }
    db.commit_transaction().expect("commit shared txn");
}

#[test]
fn bulk_load_keeps_deferred_paged_tables_unloaded_after_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("bulk-load-keeps-deferred-paged-tables-unloaded.ddb");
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

    let inserted = db
        .bulk_load_rows(
            "docs",
            &["id", "n", "body"],
            &[vec![
                Value::Int64(97),
                Value::Int64(9600),
                Value::Text("z".repeat(2048)),
            ]],
            BulkLoadOptions::default(),
        )
        .expect("bulk load rows");
    assert_eq!(inserted, 1);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after bulk load");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected bulk_load_rows to avoid live materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected bulk_load_rows to keep paged-backed table deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count after bulk load")
        ),
        97
    );
}

#[test]
fn exclusive_transaction_commit_redefers_paged_tables() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("exclusive-transaction-commit-redefers-paged-tables.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let db = Db::open_or_create(&path, config).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    let large_body = "x".repeat(2048);
    for i in 0_i64..64_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i + 1),
                    Value::Text(format!("body-{i}-{large_body}")),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit exclusive txn");

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after exclusive txn commit");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected exclusive transaction commit to redefer paged table, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected exclusive transaction commit to keep paged table deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count after exclusive txn commit")
        ),
        64
    );

    let mut duplicate_txn = db.transaction().expect("begin duplicate txn");
    let duplicate_insert = duplicate_txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare duplicate insert");
    let duplicate = duplicate_insert.execute_in(
        &mut duplicate_txn,
        &[Value::Int64(1), Value::Text("duplicate".to_string())],
    );
    assert!(
        duplicate.is_err(),
        "expected duplicate primary key insert to fail after index eviction"
    );
}

#[test]
fn nontransaction_view_read_redefers_paged_tables() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("nontransaction-view-read-redefers-paged-tables.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let db = Db::open_or_create(&path, config).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs");
    db.execute("CREATE VIEW doc_view AS SELECT id, body FROM docs")
        .expect("create view");
    let mut txn = db.transaction().expect("begin seed txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    let large_body = "x".repeat(2048);
    for i in 0_i64..64_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i + 1),
                    Value::Text(format!("body-{i}-{large_body}")),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit seed txn");

    let rows = db
        .execute("SELECT id, body FROM doc_view LIMIT 4")
        .expect("query view");
    assert_eq!(rows.rows().len(), 4);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after view read");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected nontransaction view read to redefer paged table, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected nontransaction view read to leave paged table deferred, got: {json_after}"
    );
}

#[test]
fn prepare_after_redefer_with_partial_unique_index_does_not_rebuild_missing_row_source() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("prepare-after-redefer-partial-unique-index.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let db = Db::open_or_create(&path, config).expect("open db");
    db.execute("CREATE TABLE Libraries (id INTEGER PRIMARY KEY, name TEXT NOT NULL, kind INTEGER NOT NULL)")
            .expect("create libraries");
    db.execute("CREATE UNIQUE INDEX Libraries_kind_unique ON Libraries (kind) WHERE kind != 3")
        .expect("create partial unique index");

    let large_name = "x".repeat(70_000);
    let insert = db
        .prepare("INSERT INTO Libraries (id, name, kind) VALUES ($1, $2, $3)")
        .expect("prepare first excluded row");
    insert
        .execute(&[
            Value::Int64(11),
            Value::Text(format!("Storage One {large_name}")),
            Value::Int64(3),
        ])
        .expect("insert excluded row");
    let json_after_first = db
        .inspect_storage_state_json()
        .expect("json after first insert");
    assert!(
        json_after_first.contains("\"deferred_table_count\":1"),
        "expected first insert to redefer paged table, got: {json_after_first}"
    );

    let prepared = db
        .prepare("INSERT INTO Libraries (id, name, kind) VALUES ($1, $2, $3)")
        .expect("prepare second excluded row after redefer");
    prepared
        .execute(&[
            Value::Int64(12),
            Value::Text(format!("Storage Two {large_name}")),
            Value::Int64(3),
        ])
        .expect("execute second excluded row after redefer");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM libraries WHERE kind = 3")
                .expect("count excluded rows")
        ),
        2
    );

    let duplicate =
        db.execute("INSERT INTO Libraries (id, name, kind) VALUES (13, 'Duplicate Covered', 1)");
    assert!(
        duplicate.is_ok(),
        "expected first covered row insert to succeed: {duplicate:?}"
    );
    let duplicate = db.execute(
        "INSERT INTO Libraries (id, name, kind) VALUES (14, 'Duplicate Covered Again', 1)",
    );
    assert!(
        duplicate.is_err(),
        "expected partial unique index to reject duplicate covered rows"
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_indexed_join_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-join.ddb");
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
        db.execute("CREATE INDEX idx_archive_doc_id ON archive(doc_id)")
            .expect("create archive join index");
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
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8",
        )
        .expect("shared transaction indexed join");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Text(format!("{}-7", "y".repeat(1024)))
        ]
    );

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after join");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected indexed join fast path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected indexed join fast path to keep both tables deferred in the transaction runtime"
        );
    }

    db.commit_transaction()
        .expect("commit shared sql transaction");
}

#[test]
fn paged_row_storage_shared_sql_transaction_indexed_left_join_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-left-join.ddb");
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
        db.execute("CREATE INDEX idx_archive_doc_id ON archive(doc_id)")
            .expect("create archive join index");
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
            if i < 48 {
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
            "SELECT docs.id, archive.note \
                 FROM docs \
                 LEFT JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 96",
        )
        .expect("shared transaction indexed left join");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(96), Value::Null]);

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after join");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected indexed left join fast path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected indexed left join fast path to keep both tables deferred in the transaction runtime"
        );
    }

    db.commit_transaction()
        .expect("commit shared sql transaction");
}

#[test]
fn paged_row_storage_shared_sql_transaction_generic_join_keeps_runtime_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-generic-join.ddb");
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
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id >= 8 AND docs.id < 10 \
                 ORDER BY docs.id",
        )
        .expect("shared transaction generic join");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Text(format!("{}-7", "y".repeat(1024)))
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(9),
            Value::Text(format!("{}-8", "y".repeat(1024)))
        ]
    );

    {
        let txn = db
            .inner
            .sql_txn
            .lock()
            .expect("lock shared txn slot after join");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected generic join path to avoid loading transaction tables"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected generic join path to keep both tables deferred in the transaction runtime"
        );
    }

    db.commit_transaction()
        .expect("commit shared sql transaction");
}

#[test]
fn paged_row_storage_exclusive_sql_transaction_uses_deferred_tables_on_demand() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-exclusive-sql-transaction.ddb");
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
    let mut txn = db.transaction().expect("begin exclusive sql transaction");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
        .expect("prepare insert in exclusive txn");
    insert
        .execute_in(
            &mut txn,
            &[
                Value::Int64(97),
                Value::Int64(9601),
                Value::Text("z".repeat(2048)),
            ],
        )
        .expect("insert inside exclusive sql transaction");
    let count = txn
        .prepare("SELECT COUNT(*) FROM docs")
        .expect("prepare count in exclusive txn");
    assert_eq!(
        scalar_i64(
            &count
                .execute_in(&mut txn, &[])
                .expect("count in exclusive txn")
        ),
        97
    );
    txn.commit().expect("commit exclusive txn");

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
                .expect("count after exclusive txn commit")
        ),
        97
    );
}

#[test]
fn paged_row_storage_update_loads_all_foreign_key_parents_for_validation() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-update-fk-parents.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE Users (Id INTEGER PRIMARY KEY, Name TEXT)")
            .expect("create users");
        db.execute("CREATE TABLE Songs (Id INTEGER PRIMARY KEY, Title TEXT)")
            .expect("create songs");
        db.execute(
            "CREATE TABLE UserSongs (\
                 Id INTEGER PRIMARY KEY, \
                 UserId INTEGER NOT NULL, \
                 SongId INTEGER NOT NULL, \
                 Note TEXT, \
                 FOREIGN KEY (UserId) REFERENCES Users(Id), \
                 FOREIGN KEY (SongId) REFERENCES Songs(Id))",
        )
        .expect("create user songs");
        db.execute("CREATE UNIQUE INDEX ux_user_songs_user_song ON UserSongs(UserId, SongId)")
            .expect("create user song unique index");
        db.execute("INSERT INTO Users VALUES (1, 'user')")
            .expect("insert user");
        db.execute("INSERT INTO Songs VALUES (1, 'old')")
            .expect("insert old song");
        db.execute("INSERT INTO Songs VALUES (2, 'new')")
            .expect("insert new song");
        db.execute("INSERT INTO UserSongs VALUES (1, 1, 1, 'liked')")
            .expect("insert user song");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction().expect("begin sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.deferred_tables.len(),
            3,
            "expected all seeded tables to start deferred"
        );
    }

    db.execute("UPDATE UserSongs SET SongId = 2 WHERE Id = 1")
        .expect("update child foreign key while unchanged parent fk is deferred");
    db.commit_transaction().expect("commit sql transaction");

    let result = db
        .execute("SELECT UserId, SongId, Note FROM UserSongs WHERE Id = 1")
        .expect("select updated user song");
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Text("liked".to_string())
        ]
    );
}

#[test]
fn paged_row_storage_indexed_join_projection_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-indexed-join.ddb");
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
        db.execute("CREATE INDEX idx_archive_doc_id ON archive(doc_id)")
            .expect("create archive join index");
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
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before join");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected join tables to stay deferred at reopen, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":2"),
        "expected both join tables deferred at reopen, got: {json_before}"
    );

    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8",
        )
        .expect("indexed join projection query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Text(format!("{}-7", "y".repeat(1024)))
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join projection to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_view_filter_indexed_join_chain_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-view-filtered-join-chain.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
            "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create albums");
        db.execute(
                "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT, duration_ms INTEGER NOT NULL)",
            )
            .expect("create songs");
        db.execute("CREATE INDEX idx_albums_artist ON albums (artist_id)")
            .expect("create albums artist index");
        db.execute("CREATE INDEX idx_songs_album ON songs (album_id)")
            .expect("create songs album index");
        db.execute(
            "CREATE VIEW v_artist_songs AS \
                 SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                        s.title AS song_title, s.duration_ms AS duration_ms \
                 FROM artists a JOIN albums al ON al.artist_id = a.id \
                 JOIN songs s ON s.album_id = al.id",
        )
        .expect("create view");

        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist 1");
        db.execute("INSERT INTO artists (id, name) VALUES (2, 'b')")
            .expect("insert artist 2");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')")
            .expect("insert album 1");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')")
            .expect("insert album 2");
        db.execute(
            "INSERT INTO songs (id, album_id, title, duration_ms) VALUES (100, 10, 's1', 1000)",
        )
        .expect("insert song 1");
        db.execute(
            "INSERT INTO songs (id, album_id, title, duration_ms) VALUES (101, 10, 's2', 2000)",
        )
        .expect("insert song 2");
        db.execute(
            "INSERT INTO songs (id, album_id, title, duration_ms) VALUES (200, 20, 's3', 3000)",
        )
        .expect("insert song 3");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db
        .inspect_storage_state_json()
        .expect("json before view query");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected view base tables to start deferred, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":3"),
        "expected all view base tables deferred at reopen, got: {json_before}"
    );

    let result = db
        .execute_with_params(
            "SELECT album_title, song_title, duration_ms \
                 FROM v_artist_songs WHERE artist_id = $1",
            &[Value::Int64(1)],
        )
        .expect("view filtered join query");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("a1".to_string()),
            Value::Text("s1".to_string()),
            Value::Int64(1000)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Text("a1".to_string()),
            Value::Text("s2".to_string()),
            Value::Int64(2000)
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after view query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected deferred view filtered join to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected deferred view filtered join to leave base tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_view_limit_indexed_join_chain_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-view-limit-join-chain.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
            "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create albums");
        db.execute(
                "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT, duration_ms INTEGER NOT NULL)",
            )
            .expect("create songs");
        db.execute("CREATE INDEX idx_albums_artist ON albums (artist_id)")
            .expect("create albums artist index");
        db.execute("CREATE INDEX idx_songs_album ON songs (album_id)")
            .expect("create songs album index");
        db.execute(
            "CREATE VIEW v_artist_songs AS \
                 SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                        s.title AS song_title, s.duration_ms AS duration_ms \
                 FROM artists a JOIN albums al ON al.artist_id = a.id \
                 JOIN songs s ON s.album_id = al.id",
        )
        .expect("create view");

        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist 1");
        db.execute("INSERT INTO artists (id, name) VALUES (2, 'b')")
            .expect("insert artist 2");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')")
            .expect("insert album 1");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')")
            .expect("insert album 2");
        db.execute(
            "INSERT INTO songs (id, album_id, title, duration_ms) VALUES (100, 10, 's1', 1000)",
        )
        .expect("insert song 1");
        db.execute(
            "INSERT INTO songs (id, album_id, title, duration_ms) VALUES (101, 10, 's2', 2000)",
        )
        .expect("insert song 2");
        db.execute(
            "INSERT INTO songs (id, album_id, title, duration_ms) VALUES (200, 20, 's3', 3000)",
        )
        .expect("insert song 3");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT artist_id, artist_name, album_title, song_title \
                 FROM v_artist_songs LIMIT 2",
        )
        .expect("view limit query");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s1".to_string())
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s2".to_string())
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after view limit query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected deferred view limit to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected deferred view limit to leave base tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_order_limit_offset_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-order-limit-offset.ddb");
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
        db.execute("CREATE INDEX idx_archive_doc_id ON archive(doc_id)")
            .expect("create archive join index");
        let docs_body = "x".repeat(2048);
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
                        Value::Text(format!("note-{i:02}")),
                    ],
                )
                .expect("insert archive row");
        }
        archive_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1001),
                    Value::Int64(8),
                    Value::Text("note-z".to_string()),
                ],
            )
            .expect("insert duplicate archive row");
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before join");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected join tables to stay deferred at reopen, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":2"),
        "expected both join tables deferred at reopen, got: {json_before}"
    );

    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8 \
                 ORDER BY archive.note DESC \
                 LIMIT 1 OFFSET 1",
        )
        .expect("indexed join projection query with ordering");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Text("note-07".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join ordering path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join ordering path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_multi_order_by_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-multi-order.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        db.execute("CREATE INDEX idx_archive_doc_id ON archive(doc_id)")
            .expect("create archive join index");
        db.execute("INSERT INTO docs (id, body) VALUES (8, 'doc-8')")
            .expect("insert doc row");
        for (id, note) in [(1000, "note-z"), (1001, "note-z"), (1002, "note-a")] {
            db.execute(&format!(
                "INSERT INTO archive (id, doc_id, note) VALUES ({id}, 8, '{note}')"
            ))
            .expect("insert archive row");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.id, archive.id AS archive_id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8 \
                 ORDER BY archive.note DESC, archive_id ASC",
        )
        .expect("indexed join projection query with multi-order");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Int64(1000),
            Value::Text("note-z".to_string())
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(8),
            Value::Int64(1001),
            Value::Text("note-z".to_string())
        ]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[
            Value::Int64(8),
            Value::Int64(1002),
            Value::Text("note-a".to_string())
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join multi-order path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join multi-order path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_distinct_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-distinct.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        db.execute("CREATE INDEX idx_archive_doc_id ON archive(doc_id)")
            .expect("create archive join index");
        db.execute("INSERT INTO docs (id, body) VALUES (8, 'doc-8')")
            .expect("insert doc row");
        for (id, note) in [(1000, "note-z"), (1001, "note-z"), (1002, "note-a")] {
            db.execute(&format!(
                "INSERT INTO archive (id, doc_id, note) VALUES ({id}, 8, '{note}')"
            ))
            .expect("insert archive row");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT DISTINCT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8 \
                 ORDER BY note DESC",
        )
        .expect("indexed join projection query with distinct");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Text("note-z".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(8), Value::Text("note-a".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join distinct path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join distinct path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_using_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-using.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, note TEXT)")
            .expect("create archive");
        db.execute("CREATE INDEX archive_id_idx ON archive(id)")
            .expect("create archive index");
        db.execute("INSERT INTO docs (id, body) VALUES (8, 'doc-8')")
            .expect("insert doc row");
        db.execute("INSERT INTO archive (id, note) VALUES (8, 'note-z')")
            .expect("insert archive row");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive USING (id) \
                 WHERE docs.id = 8 \
                 ORDER BY archive.note DESC",
        )
        .expect("indexed join using query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Text("note-z".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join using path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join using path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_using_wildcard_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-using-wildcard.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, note TEXT)")
            .expect("create archive");
        db.execute("CREATE INDEX archive_id_idx ON archive(id)")
            .expect("create archive index");
        db.execute("INSERT INTO docs (id, body) VALUES (8, 'doc-8')")
            .expect("insert doc row");
        db.execute("INSERT INTO archive (id, note) VALUES (8, 'note-z')")
            .expect("insert archive row");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT * \
                 FROM docs \
                 JOIN archive USING (id) \
                 WHERE docs.id = 8 \
                 ORDER BY note DESC",
        )
        .expect("indexed join using wildcard query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Text("doc-8".to_string()),
            Value::Text("note-z".to_string()),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join using wildcard to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join using wildcard to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_multi_column_using_wildcard_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-multi-column-using-wildcard.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute(
            "CREATE TABLE docs (pk INTEGER PRIMARY KEY, org_id INTEGER, id INTEGER, body TEXT)",
        )
        .expect("create docs");
        db.execute(
                "CREATE TABLE archive (archive_pk INTEGER PRIMARY KEY, org_id INTEGER, id INTEGER, note TEXT)",
            )
            .expect("create archive");
        db.execute("CREATE INDEX archive_org_id_id_idx ON archive(org_id, id)")
            .expect("create archive index");
        db.execute("INSERT INTO docs (pk, org_id, id, body) VALUES (1, 7, 8, 'doc-8')")
            .expect("insert doc row");
        db.execute("INSERT INTO archive (archive_pk, org_id, id, note) VALUES (1, 7, 8, 'note-z')")
            .expect("insert archive row");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT * \
                 FROM docs \
                 JOIN archive USING (org_id, id) \
                 ORDER BY note DESC",
        )
        .expect("indexed join multi-column using wildcard query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(7),
            Value::Int64(8),
            Value::Int64(1),
            Value::Text("doc-8".to_string()),
            Value::Int64(1),
            Value::Text("note-z".to_string()),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join multi-column using wildcard to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join multi-column using wildcard to leave both paged tables deferred, got: {json_after}"
    );
}

