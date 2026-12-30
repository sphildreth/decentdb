#[test]
fn prepared_paged_insert_exact_directory_reservation_failure_preserves_manifest() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, val TEXT NOT NULL)")
        .expect("create table");
    db.execute("CREATE UNIQUE INDEX t_val_unique ON t (val)")
        .expect("create unique secondary index");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    let mut params = vec![Value::Null, Value::Null];
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare seed batch");
        for row_id in 1..=PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 1 {
            params[0] = Value::Int64(row_id);
            params[1] = Value::Text(format!("value-{row_id}"));
            assert_eq!(batch.execute_mut(&mut params).expect("seed paged row"), 1);
        }
    }

    let (manifest_before_failure, indexes_before_failure) = {
        let runtime = &txn.state.as_ref().expect("active transaction").runtime;
        let Some(TableRowSource::Paged(manifest)) = runtime.tables.get("t") else {
            panic!("test table should use a paged manifest");
        };
        (manifest.as_ref().clone(), runtime.indexes.as_ref().clone())
    };
    let sparse_row_id = PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 3;
    crate::exec::force_next_paged_row_directory_reservation_failure("sparse paged row entries");
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare failing batch");
        params[0] = Value::Int64(sparse_row_id);
        params[1] = Value::Text("failed-exact-attempt".to_string());
        let error = batch
            .execute_mut(&mut params)
            .expect_err("exact directory reservation failure must abort the append");
        assert!(
            error.to_string().contains(
                "injected paged row directory reservation failure for sparse paged row entries"
            ),
            "unexpected error: {error}"
        );
    }
    let manifest_after_failure = {
        let runtime = &txn.state.as_ref().expect("active transaction").runtime;
        let Some(TableRowSource::Paged(manifest)) = runtime.tables.get("t") else {
            panic!("test table should retain its paged manifest");
        };
        manifest.as_ref().clone()
    };
    assert_eq!(manifest_after_failure, manifest_before_failure);
    let indexes_after_failure = &txn
        .state
        .as_ref()
        .expect("active transaction")
        .runtime
        .indexes;
    assert_eq!(indexes_after_failure.len(), indexes_before_failure.len());
    for (name, index_before) in &indexes_before_failure {
        let index_after = indexes_after_failure
            .get(name)
            .unwrap_or_else(|| panic!("runtime index {name} should remain present"));
        assert!(
            Arc::ptr_eq(index_after, index_before),
            "runtime index {name} must be unchanged"
        );
    }

    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare retry batch");
        params[0] = Value::Int64(sparse_row_id);
        params[1] = Value::Text("retry-exact".to_string());
        assert_eq!(batch.execute_mut(&mut params).expect("retry append"), 1);
    }
    let count = txn
        .prepare("SELECT COUNT(*) FROM t")
        .expect("prepare count");
    assert_eq!(
        scalar_i64(
            &txn.execute_prepared(&count, &[])
                .expect("count rows in same transaction")
        ),
        PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 2
    );
    txn.commit().expect("commit retried transaction");

    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t WHERE val = 'failed-exact-attempt'")
                .expect("check failed attempt")
        ),
        0
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t WHERE val = 'retry-exact'")
                .expect("check retry")
        ),
        1
    );
}

#[test]
fn autocommit_execute_mut_reuses_buffered_positional_params() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    let insert = db
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    let mut params = vec![Value::Int64(1), Value::Text("value-1".to_string())];
    insert
        .execute_mut(&mut params)
        .expect("insert row with mutable params");
    params[0] = Value::Int64(2);
    params[1] = Value::Text("value-2".to_string());
    insert
        .execute_mut(&mut params)
        .expect("insert second row with mutable params");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        2
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t WHERE val IN ('value-1', 'value-2')")
                .expect("lookup committed rows")
        ),
        2
    );
}

#[test]
fn exclusive_transaction_rollback_discards_persistent_changes() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    db.execute("INSERT INTO t VALUES (1, 'seed')")
        .expect("seed row");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    insert
        .execute_in(
            &mut txn,
            &[Value::Int64(2), Value::Text("transient".to_string())],
        )
        .expect("insert transient row");
    txn.rollback().expect("rollback txn");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        1
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t WHERE id = 2")
                .expect("count rolled back row")
        ),
        0
    );
}

#[test]
fn rebuild_indexes_persists_fresh_metadata_for_deferred_paged_tables() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("rebuild-indexes-fresh-metadata.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create table");
    db.execute("CREATE INDEX docs_name_idx ON docs(name)")
        .expect("create index");
    let mut txn = db.transaction().expect("begin seed txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare seed insert");
    let large_name = "x".repeat(2048);
    for i in 0_i64..40_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i + 1),
                    Value::Text(format!("name-{i}-{large_name}")),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit seed rows");
    let mut stale_runtime = db
        .runtime_for_metadata_inspection()
        .expect("runtime for stale setup");
    {
        let catalog = Arc::make_mut(&mut stale_runtime.catalog);
        catalog.schema_cookie = catalog.schema_cookie.wrapping_add(1);
        for index in catalog.indexes.values_mut() {
            index.fresh = false;
        }
    }
    db.persist_runtime_if_latest(stale_runtime, None, false)
        .expect("persist stale index metadata");

    let before = db.list_indexes().expect("list indexes before rebuild");
    assert!(
        before.iter().any(|index| !index.fresh),
        "test setup should leave at least one stale index: {before:?}"
    );

    db.rebuild_indexes().expect("rebuild indexes");

    let after = db.list_indexes().expect("list indexes after rebuild");
    assert!(
        after.iter().all(|index| index.fresh),
        "rebuild_indexes should mark every index fresh: {after:?}"
    );
    drop(db);

    let reopened = Db::open(&path, DbConfig::default()).expect("reopen db");
    let reopened_indexes = reopened.list_indexes().expect("list reopened indexes");
    assert!(
        reopened_indexes.iter().all(|index| index.fresh),
        "fresh index metadata should survive reopen: {reopened_indexes:?}"
    );
}

#[test]
fn checkpoint_compacts_large_persisted_payloads() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-compacts-large-payloads.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            persistent_pk_index: false,
            paged_row_storage: false,
            ..DbConfig::default()
        },
    )
    .expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..96_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(large_body.clone())],
            )
            .expect("insert large row");
    }
    txn.commit().expect("commit rows");

    let runtime_before = db
        .runtime_for_metadata_inspection()
        .expect("runtime before checkpoint");
    let docs_before = runtime_before
        .persisted_tables
        .get("docs")
        .expect("persisted docs table before checkpoint");
    assert!(
        docs_before.pointer.logical_len >= 64 * 1024,
        "test setup did not create a large enough payload"
    );
    assert!(
        !docs_before.pointer.is_compressed(),
        "normal commits should leave table payloads uncompressed"
    );

    db.checkpoint().expect("checkpoint");

    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after checkpoint");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs table after checkpoint");
    assert!(
        docs_after.pointer.is_compressed(),
        "checkpoint should compact large persisted payloads"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        96
    );
}

#[test]
fn checkpoint_wal_flushes_without_compacting_large_persisted_payloads() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-wal-skips-large-payload-compaction.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: false,
            ..DbConfig::default()
        },
    )
    .expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..96_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(large_body.clone())],
            )
            .expect("insert large row");
    }
    txn.commit().expect("commit rows");

    let runtime_before = db
        .runtime_for_metadata_inspection()
        .expect("runtime before checkpoint");
    let docs_before = runtime_before
        .persisted_tables
        .get("docs")
        .expect("persisted docs table before checkpoint");
    assert!(
        docs_before.pointer.logical_len >= 64 * 1024,
        "test setup did not create a large enough payload"
    );
    assert!(
        !docs_before.pointer.is_compressed(),
        "normal commits should leave table payloads uncompressed"
    );

    db.checkpoint_wal().expect("checkpoint wal");

    let storage = db.storage_info().expect("storage info");
    assert_eq!(storage.wal_end_lsn, 0);
    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after checkpoint");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs table after checkpoint");
    assert!(
        !docs_after.pointer.is_compressed(),
        "checkpoint_wal should flush WAL without compacting large payloads"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        96
    );
}

#[test]
fn pragma_wal_checkpoint_flushes_without_compacting_large_persisted_payloads() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("pragma-wal-checkpoint-skips-large-payload-compaction.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: false,
            ..DbConfig::default()
        },
    )
    .expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..96_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(large_body.clone())],
            )
            .expect("insert large row");
    }
    txn.commit().expect("commit rows");

    let runtime_before = db
        .runtime_for_metadata_inspection()
        .expect("runtime before checkpoint");
    let docs_before = runtime_before
        .persisted_tables
        .get("docs")
        .expect("persisted docs table before checkpoint");
    assert!(
        !docs_before.pointer.is_compressed(),
        "normal commits should leave table payloads uncompressed"
    );

    let checkpoint = db
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect("pragma wal checkpoint");
    assert_eq!(
        checkpoint.columns(),
        &[
            "busy".to_string(),
            "log".to_string(),
            "checkpointed".to_string()
        ]
    );
    let storage = db.storage_info().expect("storage info");
    assert_eq!(storage.wal_end_lsn, 0);

    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after checkpoint");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs table after checkpoint");
    assert!(
        !docs_after.pointer.is_compressed(),
        "PRAGMA wal_checkpoint should flush WAL without compacting large payloads"
    );
}

#[test]
fn save_as_flushes_wal_without_compacting_source_payloads() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("save-as-skips-large-payload-compaction.ddb");
    let snapshot_path = tempdir.path().join("snapshot.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: false,
            ..DbConfig::default()
        },
    )
    .expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..96_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(large_body.clone())],
            )
            .expect("insert large row");
    }
    txn.commit().expect("commit rows");

    db.save_as(&snapshot_path).expect("save as");

    let storage = db.storage_info().expect("source storage info");
    assert_eq!(storage.wal_end_lsn, 0);
    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after save_as");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs table after save_as");
    assert!(
        !docs_after.pointer.is_compressed(),
        "save_as should flush WAL without compacting the source payload"
    );

    let snapshot = Db::open(&snapshot_path, DbConfig::default()).expect("open snapshot");
    assert_eq!(
        scalar_i64(
            &snapshot
                .execute("SELECT COUNT(*) FROM docs")
                .expect("count snapshot docs")
        ),
        96
    );
}

#[test]
fn save_as_file_copy_preserves_checkpointed_snapshot_bytes() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("save-as-file-copy-source.ddb");
    let snapshot_path = tempdir.path().join("save-as-file-copy-snapshot.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");
    for id in 1..=32 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({id}, 'body-{id}')"
        ))
        .expect("insert row");
    }

    db.checkpoint_wal().expect("checkpoint wal");
    let before = db.storage_info().expect("storage before save_as");
    let source_bytes_before = std::fs::read(&path).expect("read source bytes before save_as");

    db.save_as(&snapshot_path).expect("save as");

    let after = db.storage_info().expect("storage after save_as");
    assert_eq!(
        before.wal_end_lsn, after.wal_end_lsn,
        "save_as should not checkpoint when already checkpointed"
    );
    assert_eq!(
        before.wal_file_size, after.wal_file_size,
        "save_as should not modify WAL when already checkpointed"
    );

    assert_eq!(
        std::fs::read(&path).expect("read source bytes after save_as"),
        source_bytes_before,
        "save_as should not mutate a checkpointed source database file"
    );
    assert_eq!(
        std::fs::read(&snapshot_path).expect("read snapshot bytes"),
        source_bytes_before
    );
    let snapshot = Db::open(&snapshot_path, DbConfig::default()).expect("open snapshot");
    assert_eq!(
        scalar_i64(
            &snapshot
                .execute("SELECT COUNT(*) FROM docs")
                .expect("count snapshot docs")
        ),
        32
    );
}

#[test]
fn bulk_load_checkpoint_flushes_wal_without_compacting_payloads() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("bulk-load-checkpoint-skips-large-payload-compaction.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: false,
            ..DbConfig::default()
        },
    )
    .expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let rows = (0_i64..96_i64)
        .map(|i| vec![Value::Int64(i), Value::Text(large_body.clone())])
        .collect::<Vec<_>>();

    let inserted = db
        .bulk_load_rows(
            "docs",
            &["id", "body"],
            &rows,
            BulkLoadOptions {
                checkpoint_on_complete: true,
            },
        )
        .expect("bulk load rows");
    assert_eq!(inserted, 96);

    let storage = db.storage_info().expect("storage info after bulk load");
    assert_eq!(storage.wal_end_lsn, 0);
    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after bulk load");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs table after bulk load");
    assert!(
        !docs_after.pointer.is_compressed(),
        "bulk-load completion checkpoint should flush WAL without compacting large payloads"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        96
    );
}

#[test]
fn checkpoint_preserves_large_payloads_with_persistent_pk_index() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("checkpoint-keeps-pk-payloads.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..96_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(large_body.clone())],
            )
            .expect("insert large row");
    }
    txn.commit().expect("commit rows");

    let runtime_before = db
        .runtime_for_metadata_inspection()
        .expect("runtime before checkpoint");
    let docs_before = runtime_before
        .persisted_tables
        .get("docs")
        .expect("persisted docs before checkpoint");
    assert!(
        docs_before.pointer.logical_len >= 64 * 1024,
        "test setup did not create a large enough payload"
    );
    assert!(
        !docs_before.pointer.is_compressed(),
        "persistent pk writes should keep payload uncompressed"
    );
    assert!(
        docs_before.pk_index_root.is_some(),
        "persistent pk writes should record a locator tree root"
    );

    db.checkpoint().expect("checkpoint");

    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after checkpoint");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs after checkpoint");
    assert!(
        !docs_after.pointer.is_compressed(),
        "checkpoint should not compact payloads with persistent pk roots"
    );
    assert!(
        docs_after.pk_index_root.is_some(),
        "checkpoint should preserve the persistent pk locator tree"
    );
}

#[test]
fn checkpoint_keeps_deferred_paged_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-keeps-deferred-paged-tables-unloaded.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create docs");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(i), Value::Text(large_body.clone())],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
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

    db.checkpoint().expect("checkpoint");

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after checkpoint");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected checkpoint compaction to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected checkpoint compaction to keep paged-backed table deferred, got: {json_after}"
    );
}

#[test]
fn refresh_engine_from_snapshot_reloads_when_reader_uses_older_lsn() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("refresh-engine-from-older-reader-snapshot.ddb");
    let config = DbConfig {
        defer_table_materialization: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("open db");

    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    let older_pointer = {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        runtime
            .persisted_tables
            .get("t")
            .expect("empty persisted table state")
            .pointer
    };
    assert_eq!(
        older_pointer.head_page_id, 0,
        "test setup should start with an empty persisted table"
    );

    let reader = db
        .inner
        .wal
        .begin_reader_with_pager(&db.inner.pager)
        .expect("begin reader");
    let older_snapshot_lsn = reader.snapshot_lsn();

    let insert = db
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare newer row insert");
    insert
        .execute(&[Value::Int64(1), Value::Text("x".repeat(70_000))])
        .expect("insert newer row");
    let newer_snapshot_lsn = db.inner.wal.latest_snapshot();
    assert!(
        newer_snapshot_lsn > older_snapshot_lsn,
        "test setup should advance the WAL while the reader holds the older snapshot"
    );
    assert_eq!(
        db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire),
        newer_snapshot_lsn
    );
    let newer_pointer = {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        runtime
            .persisted_tables
            .get("t")
            .expect("newer persisted table state")
            .pointer
    };
    assert_ne!(
        newer_pointer, older_pointer,
        "test setup should persist a newer table pointer"
    );
    assert!(
        newer_pointer.is_table_paged_manifest(),
        "test should exercise deferred paged table metadata"
    );

    db.refresh_engine_from_snapshot(older_snapshot_lsn)
        .expect("refresh from older reader snapshot");

    assert_eq!(
        db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire),
        older_snapshot_lsn
    );
    let runtime = db.inner.engine.read().expect("engine runtime lock");
    let state = runtime
        .persisted_tables
        .get("t")
        .expect("persisted table state");
    assert_eq!(
        state.pointer, older_pointer,
        "runtime table pointer must match the snapshot LSN, not the newer writer commit"
    );
    assert_ne!(
        state.pointer, newer_pointer,
        "runtime table pointer should not reuse newer writer metadata for an older snapshot"
    );
    drop(runtime);
    drop(reader);
}

#[test]
fn checkpoint_fold_refresh_reloads_after_post_checkpoint_external_commit() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-fold-post-commit-refresh.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).expect("open db");

    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    let mut txn = db.transaction().expect("begin seed txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare");
    let large_body = "x".repeat(4096);
    for id in 0_i64..256_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(large_body.clone())],
            )
            .expect("seed row");
    }
    txn.commit().expect("commit seed rows");
    let pre_checkpoint_lsn = db
        .inner
        .writer_last_commit_lsn
        .load(AtomicOrdering::Acquire);

    db.checkpoint_wal().expect("checkpoint wal");
    assert_eq!(
        db.inner.wal.latest_snapshot(),
        0,
        "test setup expects checkpoint to truncate the WAL"
    );

    let other = Db::open_or_create(&path, config).expect("open second db");
    let other_insert = other
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare");
    other_insert
        .execute(&[Value::Int64(10_000), Value::Text("newer".to_string())])
        .expect("post-checkpoint insert");
    let post_checkpoint_lsn = db.inner.wal.latest_snapshot();
    assert!(post_checkpoint_lsn > 0);
    assert!(
        post_checkpoint_lsn < pre_checkpoint_lsn,
        "test setup should reuse a lower numeric WAL LSN after checkpoint"
    );

    let result = db.execute("SELECT MAX(id) FROM t").expect("max id");
    assert_eq!(scalar_i64(&result), 10_000);
    assert_eq!(
        db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire),
        post_checkpoint_lsn,
        "post-checkpoint WAL commits must reload runtime metadata instead of reusing checkpoint-folded state"
    );
}

#[test]
fn storage_refresh_reloads_when_seen_checkpoint_reuses_lower_wal_lsn() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("storage-refresh-lower-post-checkpoint-lsn.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).expect("open db");

    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    let mut txn = db.transaction().expect("begin seed txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare");
    let large_body = "x".repeat(4096);
    for id in 0_i64..256_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(large_body.clone())],
            )
            .expect("seed row");
    }
    txn.commit().expect("commit seed rows");
    let pre_checkpoint_lsn = db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire);

    db.checkpoint_wal().expect("checkpoint wal");
    assert_eq!(
        db.inner
            .last_seen_checkpoint_epoch
            .load(AtomicOrdering::Acquire),
        db.inner.wal.checkpoint_epoch(),
        "explicit checkpoint should mark its epoch as seen"
    );
    assert_eq!(
        db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire),
        0,
        "explicit checkpoint that folds the hot runtime marks it current against the empty WAL"
    );

    db.begin_write().expect("begin write to observe checkpoint");
    db.rollback().expect("rollback write observation");
    assert_eq!(
        db.inner
            .last_seen_checkpoint_epoch
            .load(AtomicOrdering::Acquire),
        db.inner.wal.checkpoint_epoch(),
        "test setup should mark checkpoint epoch as seen"
    );
    assert_eq!(
        db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire),
        0,
        "observing the checkpoint through write setup should not reload runtime by itself"
    );

    let other = Db::open_or_create(&path, config).expect("open second db");
    let other_insert = other
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare");
    other_insert
        .execute(&[Value::Int64(10_001), Value::Text("newer".to_string())])
        .expect("post-checkpoint insert");
    let post_checkpoint_lsn = db.inner.wal.latest_snapshot();
    assert!(post_checkpoint_lsn > 0);
    assert!(
        post_checkpoint_lsn < pre_checkpoint_lsn,
        "test setup should reuse a lower numeric WAL LSN after checkpoint"
    );

    db.refresh_engine_from_storage()
        .expect("refresh from lower post-checkpoint LSN");
    assert_eq!(
        db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire),
        post_checkpoint_lsn,
        "storage refresh must not treat a lower post-checkpoint WAL LSN as already loaded"
    );
    let result = db.execute("SELECT MAX(id) FROM t").expect("max id");
    assert_eq!(scalar_i64(&result), 10_001);
}

#[test]
fn deferred_paged_secondary_index_point_lookup_stays_indexed_and_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-paged-secondary-index-point-lookup.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("open db");
    db.execute("CREATE TABLE bench (id INT64, val TEXT, f FLOAT64)")
        .expect("create bench");
    db.execute("CREATE INDEX bench_id_idx ON bench(id)")
        .expect("create id index");
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO bench VALUES ($1, $2, $3)")
        .expect("prepare insert");
    let large_body = "x".repeat(2048);
    for i in 0_i64..128_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i),
                    Value::Text(format!("value_{i}_{large_body}")),
                    Value::Float64(i as f64),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit rows");

    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let index = runtime
            .catalog
            .index("bench_id_idx")
            .expect("catalog index after redefer");
        assert!(
            index.fresh,
            "secondary index should stay fresh after redefer"
        );
        assert!(
            matches!(
                runtime.index("bench_id_idx"),
                Some(RuntimeIndex::Btree { .. })
            ),
            "runtime btree index should remain available for deferred lookups"
        );
        assert!(
            runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("bench")),
            "bench should be deferred after commit"
        );
    }

    let result = db
        .execute("SELECT id, val, f FROM bench WHERE id = 42")
        .expect("indexed point lookup");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(42),
            Value::Text(format!("value_42_{large_body}")),
            Value::Float64(42.0),
        ]
    );
    let json_after = db
        .inspect_storage_state_json()
        .expect("json after indexed lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "indexed deferred lookup should not materialize the table, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "indexed deferred lookup should keep the table deferred, got: {json_after}"
    );
}

#[test]
fn reopen_deferred_paged_secondary_index_lookup_hydrates_runtime_btree_index() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("reopened-deferred-paged-secondary-index-lookup.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        ..DbConfig::default()
    };
    let large_body = "x".repeat(2048);

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE bench (id INT64 PRIMARY KEY, lookup TEXT, body TEXT)")
            .expect("create bench");
        db.execute("CREATE INDEX bench_lookup_idx ON bench(lookup)")
            .expect("create lookup index");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO bench VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 1_i64..=128_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Text(format!("lookup-{i}")),
                        Value::Text(format!("body-{i}-{large_body}")),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint before reopen");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        assert!(
            runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("bench")),
            "bench should be deferred immediately after reopen"
        );
        assert!(
            runtime.index("bench_lookup_idx").is_none(),
            "reopen should stay lazy and avoid hydrating secondary btree indexes"
        );
    }

    let result = db
        .execute("SELECT id, lookup FROM bench WHERE lookup = 'lookup-127' ORDER BY id LIMIT 1")
        .expect("indexed point lookup after reopen");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(127), Value::Text("lookup-127".to_string()),]
    );

    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        if runtime.index("bench_lookup_idx").is_none() {
            assert!(
                runtime
                    .catalog
                    .index_roots
                    .contains_key("bench_lookup_idx"),
                "the lookup must be served by either a snapshot or a hydrated index"
            );
        } else {
            assert_eq!(
                runtime.deferred_paged_row_locator_cache_is_dense_for_tests("bench"),
                Some(true),
                "checkpoint/reopen hydration should rebuild the compact dense locator cache"
            );
        }
        assert!(
            runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("bench")),
            "the paged table should remain deferred"
        );
    }
    let json_after = db
        .inspect_storage_state_json()
        .expect("json after indexed lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "hydration should not keep the paged row source loaded, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "hydration should not materialize rows into memory, got: {json_after}"
    );
}

#[test]
fn checkpoint_compacts_paged_table_chunks_and_preserves_persistent_pk_index() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("checkpoint-compacts-paged-table.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs table");

    let large_body = "x".repeat(2048);
    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO docs VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..96_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(large_body.clone())],
            )
            .expect("insert large row");
    }
    txn.commit().expect("commit rows");

    let runtime_before = db
        .runtime_for_metadata_inspection()
        .expect("runtime before checkpoint");
    let docs_before = runtime_before
        .persisted_tables
        .get("docs")
        .expect("persisted docs before checkpoint");
    assert!(
        docs_before.pointer.is_table_paged_manifest(),
        "paged row storage should persist docs through a paged manifest"
    );
    assert!(
        docs_before.pk_index_root.is_some(),
        "paged row storage should preserve the persistent pk locator tree"
    );
    let page_store = PagerReadStore { db: &db };
    let manifest_before = read_overflow(&page_store, docs_before.pointer)
        .expect("read paged manifest before checkpoint");
    let manifest_before = decode_paged_table_manifest_payload(&manifest_before)
        .expect("decode paged manifest before checkpoint");
    assert!(
        manifest_before
            .chunks
            .iter()
            .any(|chunk| !chunk.pointer.is_compressed()),
        "normal paged writes should leave chunk payloads uncompressed"
    );
    assert!(
        runtime_before
            .has_checkpoint_compaction_candidates(&page_store, db.config())
            .expect("inspect checkpoint candidates before checkpoint"),
        "uncompressed paged chunks should be checkpoint compaction candidates"
    );

    db.checkpoint().expect("checkpoint");

    let runtime_after = db
        .runtime_for_metadata_inspection()
        .expect("runtime after checkpoint");
    let docs_after = runtime_after
        .persisted_tables
        .get("docs")
        .expect("persisted docs after checkpoint");
    assert!(
        docs_after.pointer.is_table_paged_manifest(),
        "checkpoint should preserve paged-table state"
    );
    assert!(
        docs_after.pk_index_root.is_some(),
        "checkpoint should preserve the persistent pk locator tree"
    );
    let manifest_after = read_overflow(&page_store, docs_after.pointer)
        .expect("read paged manifest after checkpoint");
    let manifest_after = decode_paged_table_manifest_payload(&manifest_after)
        .expect("decode paged manifest after checkpoint");
    assert!(
        manifest_after
            .chunks
            .iter()
            .any(|chunk| chunk.pointer.is_compressed()),
        "checkpoint should compact large paged chunk payloads"
    );
    assert!(
        !runtime_after
            .has_checkpoint_compaction_candidates(&page_store, db.config())
            .expect("inspect checkpoint candidates after checkpoint"),
        "compacted paged chunks should not force another pre-checkpoint compaction pass"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows after checkpoint")
        ),
        96
    );
    assert_eq!(
        scalar_text(
            &db.execute("SELECT body FROM docs WHERE id = 17")
                .expect("select row after checkpoint")
        ),
        large_body
    );
}

#[test]
fn persistent_pk_index_backfills_compressed_tables_and_keeps_point_lookup_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("persistent-pk-backfill.ddb");

    {
        let db = Db::open_or_create(
            &path,
            DbConfig {
                paged_row_storage: false,
                persistent_pk_index: false,
                ..DbConfig::default()
            },
        )
        .expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");

        let runtime = db
            .runtime_for_metadata_inspection()
            .expect("runtime after checkpoint");
        let seeded = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded after checkpoint");
        assert!(
            seeded.pointer.is_compressed(),
            "legacy checkpoint should compact the large payload before backfill"
        );
        assert!(
            seeded.pk_index_root.is_none(),
            "legacy checkpoint should not have a persistent pk root"
        );
    }

    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("reopen with persistent pk index");
    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let seeded = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded before backfill");
        assert!(
            seeded.pointer.is_compressed(),
            "open should not backfill every table eagerly"
        );
        assert!(
            seeded.pk_index_root.is_none(),
            "open should leave the missing persistent pk locator for on-demand backfill"
        );
    }

    assert_eq!(
        scalar_text(
            &db.execute("SELECT body FROM seeded WHERE id = 17")
                .expect("select row after targeted backfill")
        ),
        "x".repeat(2048)
    );
    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let seeded = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded after backfill");
        assert!(
            !seeded.pointer.is_compressed(),
            "targeted backfill should rewrite the large payload uncompressed"
        );
        assert!(
            seeded.pk_index_root.is_some(),
            "targeted backfill should attach a persistent pk locator tree"
        );
        assert!(
            runtime
                .catalog
                .tables
                .get("seeded")
                .and_then(|table| table.pk_index_root)
                .is_some(),
            "catalog state should retain the persistent pk locator root"
        );
    }

    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected backfilled table to stay deferred at open, got: {json_open}"
    );

    let result = db
        .execute("SELECT n FROM seeded WHERE id = 17")
        .expect("point lookup");
    assert_eq!(scalar_i64(&result), 17);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after point lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected persistent pk point lookup to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected seeded to remain deferred after point lookup, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after persistent pk point lookup, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_backfills_legacy_tables_and_keeps_wildcard_scan_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-backfill.ddb");

    {
        let legacy_config = DbConfig {
            paged_row_storage: false,
            ..DbConfig::default()
        };
        let db = Db::open_or_create(&path, legacy_config).expect("create legacy db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let seeded = runtime
            .persisted_tables
            .get("seeded")
            .expect("legacy persisted seeded");
        assert!(
            !seeded.pointer.is_table_paged_manifest(),
            "expected legacy setup to use single-payload table storage"
        );
    }

    let (pointer_after_backfill, checksum_after_backfill) = {
        let db = Db::open_or_create(&path, DbConfig::default())
            .expect("reopen legacy db with default paged storage");
        let state_after_backfill = {
            let runtime = db.inner.engine.read().expect("engine runtime lock");
            let seeded = runtime
                .persisted_tables
                .get("seeded")
                .expect("persisted seeded after paged backfill");
            assert!(
                seeded.pointer.is_table_paged_manifest(),
                "expected legacy table to be wrapped in paged manifest storage"
            );
            *seeded
        };

        let json_open = db.inspect_storage_state_json().expect("json snapshot");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at open, got: {json_open}"
        );

        let result = db.execute("SELECT * FROM seeded").expect("wildcard scan");
        assert_eq!(result.rows().len(), 96);
        assert_eq!(
            result.rows()[0].values(),
            &[
                Value::Int64(0),
                Value::Int64(0),
                Value::Text("x".repeat(2048)),
            ]
        );

        let json_after = db.inspect_storage_state_json().expect("json after scan");
        assert!(
            json_after.contains("\"loaded_table_count\":0"),
            "expected paged wildcard scan to avoid materialization, got: {json_after}"
        );
        assert!(
            json_after.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to remain deferred after scan, got: {json_after}"
        );

        (state_after_backfill.pointer, state_after_backfill.checksum)
    };

    let db = Db::open_or_create(&path, DbConfig::default())
        .expect("reopen already-backfilled db with default paged storage");
    let runtime = db.inner.engine.read().expect("engine runtime lock");
    let state_after_reopen = *runtime
        .persisted_tables
        .get("seeded")
        .expect("persisted seeded after second reopen");
    assert_eq!(
        state_after_reopen.pointer, pointer_after_backfill,
        "expected second reopen to keep the existing paged manifest pointer"
    );
    assert_eq!(
        state_after_reopen.checksum, checksum_after_backfill,
        "expected second reopen to keep the existing paged manifest checksum"
    );
}

#[test]
fn paged_row_storage_persists_new_large_tables_and_keeps_wildcard_scan_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-new-write.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");
    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let seeded = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded after paged write");
        assert!(
            seeded.pointer.is_table_paged_manifest(),
            "expected new large table to persist behind paged manifest storage"
        );
    }

    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to stay deferred at open, got: {json_open}"
    );

    let result = db.execute("SELECT * FROM seeded").expect("wildcard scan");
    assert_eq!(result.rows().len(), 96);
    assert_eq!(
        result.rows()[95].values(),
        &[
            Value::Int64(95),
            Value::Int64(95),
            Value::Text("x".repeat(2048)),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after scan");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged wildcard scan to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after scan, got: {json_after}"
    );
}

#[test]
fn single_row_insert_with_default_deferred_loading_completes() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("single-row-insert-default-deferred.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t1(a INT64)")
        .expect("create table");
    db.execute("INSERT INTO t1 VALUES (1)")
        .expect("single-row insert");
    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t1").expect("count rows")),
        1
    );
}


#[test]
fn persisted_table_row_count_survives_reopen_without_manifest_scan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("persisted_row_count.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .expect("create table");
        let insert = db
            .prepare("INSERT INTO t VALUES ($1, $2)")
            .expect("prepare insert");
        let mut txn = db.transaction().expect("begin");
        let mut params = vec![Value::Null, Value::Null];
        {
            let mut batch = txn
                .prepared_batch(&insert, params.len())
                .expect("prepare batch");
            for id in 1..=5_000_i64 {
                params[0] = Value::Int64(id);
                params[1] = Value::Text(format!("value-{id}"));
                assert_eq!(batch.execute_mut(&mut params).expect("insert row"), 1);
            }
        }
        txn.commit().expect("commit");
        db.checkpoint_wal().expect("checkpoint");
    }
    let db = Db::open(&path, DbConfig::default()).expect("reopen");
    let (persisted_row_count, stats_row_count, deferred) = {
        let runtime = db
            .inner
            .engine
            .read()
            .expect("engine runtime lock");
        (
            runtime
                .persisted_tables
                .get("t")
                .map(|state| state.row_count),
            runtime.catalog.table_stats.get("t").map(|stats| stats.row_count),
            runtime.deferred_tables.contains("t"),
        )
    };
    assert_eq!(persisted_row_count, Some(5_000));
    assert_eq!(stats_row_count, Some(5_000));
    assert!(deferred, "the reopened table should start deferred");
    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        5_000
    );
}

#[test]
fn deferred_row_id_projection_matches_generic_without_materializing_table() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fast_path = dir.path().join("deferred_lookup_fast.ddb");
    let generic_path = dir.path().join("deferred_lookup_generic.ddb");
    let row_count = 9_000_i64;

    for (path, disable_fast_paths) in [(&fast_path, false), (&generic_path, true)] {
        let db = Db::open_or_create(
            path,
            DbConfig {
                disable_fast_paths,
                ..DbConfig::default()
            },
        )
        .expect("open seed db");
        db.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL, grp INTEGER NOT NULL);
             CREATE UNIQUE INDEX items_label_idx ON items(label);
             CREATE INDEX items_grp_idx ON items(grp);",
        )
        .expect("create schema");
        let insert = db
            .prepare("INSERT INTO items VALUES ($1, $2, $3)")
            .expect("prepare insert");
        let mut txn = db.transaction().expect("begin");
        let mut params = vec![Value::Null, Value::Null, Value::Null];
        {
            let mut batch = txn
                .prepared_batch(&insert, params.len())
                .expect("prepare batch");
            for id in 1..=row_count {
                params[0] = Value::Int64(id);
                params[1] = Value::Text(format!("label-{id}"));
                params[2] = Value::Int64(id % 11);
                assert_eq!(batch.execute_mut(&mut params).expect("insert row"), 1);
            }
        }
        txn.commit().expect("commit");
        db.checkpoint_wal().expect("checkpoint");
    }

    let fast = Db::open(
        &fast_path,
        DbConfig {
            disable_fast_paths: false,
            ..DbConfig::default()
        },
    )
    .expect("reopen fast");
    let generic = Db::open(
        &generic_path,
        DbConfig {
            disable_fast_paths: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen generic");

    let before = fast.inspect_storage_state_json().expect("storage before");
    assert!(
        before.contains("\"loaded_table_count\":0")
            && before.contains("\"deferred_table_count\":1"),
        "expected a deferred table with no locator cache, got {before}"
    );

    let lookup = "SELECT id, label FROM items WHERE id = $1";
    let fast_result = fast
        .execute_with_params(lookup, &[Value::Int64(4_500)])
        .expect("fast deferred lookup");
    let generic_result = generic
        .execute_with_params(lookup, &[Value::Int64(4_500)])
        .expect("generic deferred lookup");
    let fast_rows: Vec<Vec<Value>> = fast_result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect();
    let generic_rows: Vec<Vec<Value>> = generic_result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect();
    assert_eq!(fast_rows, generic_rows);
    assert_eq!(
        fast_rows,
        vec![vec![
            Value::Int64(4_500),
            Value::Text("label-4500".to_string())
        ]]
    );

    assert_eq!(
        scalar_i64(&fast.execute("SELECT COUNT(*) FROM items").expect("count rows")),
        row_count
    );
    let after = fast.inspect_storage_state_json().expect("storage after");
    assert!(
        after.contains("\"loaded_table_count\":0")
            && after.contains("\"deferred_table_count\":1"),
        "point lookup and count must not materialize the deferred table, got {after}"
    );
}
