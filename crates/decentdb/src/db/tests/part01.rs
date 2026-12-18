#[test]
fn paged_row_source_heap_release_threshold_has_exact_boundaries() {
    assert!(!should_release_freed_paged_row_source_heap(0));
    assert!(!should_release_freed_paged_row_source_heap(
        PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD - 1
    ));
    assert!(should_release_freed_paged_row_source_heap(
        PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD
    ));
    assert!(should_release_freed_paged_row_source_heap(
        PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD + 1
    ));
}

#[test]
fn paged_row_source_heap_release_counts_only_threshold_crossings_when_enabled() {
    let db = Db::open_or_create(
        ":memory:",
        DbConfig {
            paged_row_storage: true,
            release_freed_memory_after_checkpoint: true,
            ..DbConfig::default()
        },
    )
    .expect("open paged database");
    reset_paged_row_source_heap_release_count();

    db.release_freed_heap_after_paged_row_source_drop(0);
    db.release_freed_heap_after_paged_row_source_drop(PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD - 1);
    assert_eq!(paged_row_source_heap_release_count(), 0);
    db.release_freed_heap_after_paged_row_source_drop(PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD);
    db.release_freed_heap_after_paged_row_source_drop(PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD + 1);
    assert_eq!(paged_row_source_heap_release_count(), 2);
    db.release_freed_heap_after_runtime_compaction(RESIDENT_COMMIT_HEAP_RELEASE_THRESHOLD);
    assert_eq!(paged_row_source_heap_release_count(), 3);

    let non_paged_db = Db::open_or_create(
        ":memory:",
        DbConfig {
            paged_row_storage: false,
            release_freed_memory_after_checkpoint: true,
            ..DbConfig::default()
        },
    )
    .expect("open resident database");
    reset_paged_row_source_heap_release_count();
    non_paged_db
        .release_freed_heap_after_paged_row_source_drop(PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD);
    assert_eq!(paged_row_source_heap_release_count(), 0);

    let release_disabled_db = Db::open_or_create(
        ":memory:",
        DbConfig {
            paged_row_storage: true,
            release_freed_memory_after_checkpoint: false,
            ..DbConfig::default()
        },
    )
    .expect("open heap-release-disabled database");
    reset_paged_row_source_heap_release_count();
    release_disabled_db
        .release_freed_heap_after_paged_row_source_drop(PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD);
    release_disabled_db
        .release_freed_heap_after_runtime_compaction(RESIDENT_COMMIT_HEAP_RELEASE_THRESHOLD);
    release_disabled_db.release_freed_heap_if_configured();
    assert_eq!(paged_row_source_heap_release_count(), 0);
}

impl PageStore for PagerReadStore<'_> {
    fn page_size(&self) -> u32 {
        self.db.config().page_size
    }

    fn allocate_page(&mut self) -> Result<PageId> {
        Err(DbError::internal(
            "PagerReadStore does not support page allocation",
        ))
    }

    fn free_page(&mut self, _page_id: PageId) -> Result<()> {
        Err(DbError::internal(
            "PagerReadStore does not support freeing pages",
        ))
    }

    fn read_page(&self, page_id: PageId) -> Result<Arc<[u8]>> {
        self.db.read_page(page_id)
    }

    fn advise_sequential(&self) -> Result<()> {
        self.db.advise_sequential()
    }

    fn write_page(&mut self, _page_id: PageId, _data: &[u8]) -> Result<()> {
        Err(DbError::internal(
            "PagerReadStore does not support writing pages",
        ))
    }
}

fn read_header_from_path(path: &Path) -> DatabaseHeader {
    let bytes = std::fs::read(path).expect("read database bytes");
    let mut header = [0_u8; DB_HEADER_SIZE];
    header.copy_from_slice(&bytes[..DB_HEADER_SIZE]);
    DatabaseHeader::decode(&header).expect("decode database header")
}

#[test]
fn runtime_has_stale_indexes_detects_only_missing_or_nonfresh_indexes() {
    let mut runtime = EngineRuntime::empty(1);
    let mut catalog = crate::catalog::CatalogState::empty(1);
    catalog.tables.insert(
        "movies".to_string(),
        TableSchema {
            name: "movies".to_string(),
            temporary: false,
            columns: vec![ColumnSchema {
                name: "id".to_string(),
                column_type: ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        },
    );
    catalog.indexes.insert(
        "movies_id_idx".to_string(),
        IndexSchema {
            name: "movies_id_idx".to_string(),
            table_name: "movies".to_string(),
            kind: IndexKind::Btree,
            unique: true,
            columns: vec![crate::catalog::IndexColumn {
                column_name: Some("id".to_string()),
                expression_sql: None,
            }],
            include_columns: vec![],
            predicate_sql: None,
            full_text: None,
            composite_key_v2: false,
            fresh: true,
        },
    );
    runtime.catalog = Arc::new(catalog.clone());
    runtime.indexes = Arc::new(BTreeMap::from([(
        "movies_id_idx".to_string(),
        Arc::new(RuntimeIndex::Btree {
            keys: RuntimeBtreeKeys::UniqueEncoded(Arc::new(BTreeMap::new()), BTreeSet::new()),
            covering: None,
        }),
    )]));

    assert!(!Db::runtime_has_stale_indexes(&runtime));

    let mut deferred_catalog = catalog.clone();
    deferred_catalog.tables.insert(
        "deferred_movies".to_string(),
        TableSchema {
            name: "deferred_movies".to_string(),
            temporary: false,
            columns: vec![ColumnSchema {
                name: "id".to_string(),
                column_type: ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        },
    );
    deferred_catalog.indexes.insert(
        "deferred_movies_id_idx".to_string(),
        IndexSchema {
            name: "deferred_movies_id_idx".to_string(),
            table_name: "deferred_movies".to_string(),
            kind: IndexKind::Btree,
            unique: true,
            columns: vec![crate::catalog::IndexColumn {
                column_name: Some("id".to_string()),
                expression_sql: None,
            }],
            include_columns: vec![],
            predicate_sql: None,
            full_text: None,
            composite_key_v2: false,
            fresh: true,
        },
    );
    runtime.catalog = Arc::new(deferred_catalog);
    runtime.deferred_tables = Arc::new(std::iter::once("deferred_movies".to_string()).collect());
    assert!(!Db::runtime_has_stale_indexes(&runtime));

    let mut stale_catalog = catalog.clone();
    stale_catalog
        .indexes
        .get_mut("movies_id_idx")
        .unwrap()
        .fresh = false;
    runtime.catalog = Arc::new(stale_catalog);
    assert!(Db::runtime_has_stale_indexes(&runtime));

    runtime.catalog = Arc::new(catalog);
    runtime.indexes = Arc::new(BTreeMap::new());
    assert!(Db::runtime_has_stale_indexes(&runtime));
}

#[test]
fn non_pk_unique_int64_runtime_index_falls_back_and_rebuilds_after_checkpoint() {
    fn assert_runtime_representation(db: &Db, expected_dense: bool) {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index("items_code_uq") else {
            panic!("unique secondary INT64 index should be loaded");
        };
        let RuntimeBtreeKeys::UniqueInt64(entries, _) = keys else {
            panic!("unique secondary INT64 index should use typed runtime keys");
        };
        assert_eq!(entries.is_dense_identity(), expected_dense);
    }

    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("unique-int64-runtime-rebuild.ddb");
    let config = DbConfig {
        defer_table_materialization: false,
        background_checkpoint_worker: false,
        ..DbConfig::default()
    };

    {
        let db = Db::create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, code INT64 NOT NULL, label TEXT)")
            .expect("create table");
        db.execute("CREATE UNIQUE INDEX items_code_uq ON items(code)")
            .expect("create unique index");

        db.execute("INSERT INTO items VALUES (1, 1, 'one'), (2, 2, 'two')")
            .expect("insert dense identity prefix");
        assert_runtime_representation(&db, true);

        // The missing key/row ID 3 forces the dense identity representation
        // through its sparse fallback. The following out-of-order row also
        // proves the secondary index does not assume key == primary row ID.
        db.execute("INSERT INTO items VALUES (4, 4, 'four')")
            .expect("insert gapped identity mapping");
        assert_runtime_representation(&db, false);
        db.execute("INSERT INTO items VALUES (3, 30, 'three')")
            .expect("insert out-of-order non-identity mapping");
        assert_eq!(
            scalar_i64(
                &db.execute("SELECT id FROM items WHERE code = 30")
                    .expect("lookup non-identity mapping")
            ),
            3
        );

        db.execute("INSERT INTO items VALUES (5, 30, 'duplicate')")
            .expect_err("duplicate secondary key should be rejected");
        assert_eq!(
            scalar_i64(
                &db.execute("SELECT COUNT(*) FROM items")
                    .expect("count rows")
            ),
            4
        );

        db.execute("UPDATE items SET code = 20 WHERE id = 2")
            .expect("update secondary key");
        assert!(
            db.execute("SELECT id FROM items WHERE code = 2")
                .expect("lookup removed key")
                .rows()
                .is_empty()
        );
        assert_eq!(
            scalar_i64(
                &db.execute("SELECT id FROM items WHERE code = 20")
                    .expect("lookup updated key")
            ),
            2
        );

        db.execute("DELETE FROM items WHERE id = 4")
            .expect("delete indexed row");
        db.execute("INSERT INTO items VALUES (6, 4, 'four-again')")
            .expect("reuse deleted unique key for a different row");
        assert_eq!(
            scalar_i64(
                &db.execute("SELECT id FROM items WHERE code = 4")
                    .expect("lookup reinserted key")
            ),
            6
        );
        db.execute("INSERT INTO items VALUES (7, 20, 'duplicate-update')")
            .expect_err("updated secondary key should remain unique");

        db.checkpoint().expect("checkpoint before reopen");
    }

    let db = Db::open(&path, config).expect("reopen checkpointed db");
    assert_runtime_representation(&db, false);
    for (code, expected_id) in [(1, 1), (4, 6), (20, 2), (30, 3)] {
        assert_eq!(
            scalar_i64(
                &db.execute_with_params(
                    "SELECT id FROM items WHERE code = $1",
                    &[Value::Int64(code)],
                )
                .expect("lookup rebuilt secondary index")
            ),
            expected_id
        );
    }
    assert!(
        db.execute("SELECT id FROM items WHERE code = 2")
            .expect("lookup old updated key after reopen")
            .rows()
            .is_empty()
    );
    db.execute("INSERT INTO items VALUES (8, 30, 'duplicate-reopen')")
        .expect_err("rebuilt secondary index should enforce uniqueness");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM items")
                .expect("count rows")
        ),
        4
    );
}

#[test]
fn nonunique_int64_runtime_index_rebuilds_dense_after_checkpoint() {
    fn assert_dense_runtime_index(db: &Db, expected_dense: bool) {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index("events_group_idx") else {
            panic!("non-unique INT64 index should be loaded");
        };
        let RuntimeBtreeKeys::NonUniqueInt64(entries, _) = keys else {
            panic!("non-unique INT64 index should use typed runtime keys");
        };
        assert_eq!(entries.is_dense(), expected_dense);
    }

    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("nonunique-int64-runtime-rebuild.ddb");
    let config = DbConfig {
        defer_table_materialization: false,
        background_checkpoint_worker: false,
        ..DbConfig::default()
    };

    {
        let db = Db::create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE events (id INT64 PRIMARY KEY, group_id INT64 NOT NULL)")
            .expect("create table");
        db.execute("CREATE INDEX events_group_idx ON events(group_id)")
            .expect("create index");
        db.execute("INSERT INTO events VALUES (1, 10), (2, 10), (3, 11), (4, 11), (5, 11)")
            .expect("insert grouped rows");
        assert_dense_runtime_index(&db, true);
        db.checkpoint().expect("checkpoint before reopen");
    }

    let db = Db::open(&path, config).expect("reopen checkpointed db");
    assert_dense_runtime_index(&db, true);
    let grouped = db
        .execute("SELECT group_id, COUNT(*) FROM events GROUP BY group_id ORDER BY group_id")
        .expect("grouped count through rebuilt index");
    assert_eq!(
        grouped
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![
            vec![Value::Int64(10), Value::Int64(2)],
            vec![Value::Int64(11), Value::Int64(3)],
        ]
    );

    db.execute("UPDATE events SET group_id = 11 WHERE id = 2")
        .expect("move row into existing posting");
    assert_dense_runtime_index(&db, true);
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM events WHERE group_id = 11")
                .expect("count moved row")
        ),
        4
    );

    db.execute("INSERT INTO events VALUES (6, 10)")
        .expect("insert into earlier key");
    assert_dense_runtime_index(&db, false);
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM events WHERE group_id = 10")
                .expect("count sparse fallback rows")
        ),
        2
    );
}

#[test]
fn queued_writes_batch_ready_commits_and_preserve_results() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("queued-group-commit.ddb");
    let mut config = DbConfig {
        write_queue_capacity: 32,
        write_queue_max_batch: 32,
        write_queue_max_group_delay_us: 50_000,
        ..DbConfig::default()
    };
    config.release_freed_memory_after_checkpoint = false;
    let db = Arc::new(Db::create(&path, config).expect("create db"));
    db.execute("CREATE TABLE queued_items (id INTEGER PRIMARY KEY, value TEXT)")
        .expect("create table");

    let writers = 8;
    let barrier = Arc::new(Barrier::new(writers + 1));
    let mut handles = Vec::new();
    for index in 0..writers {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            db.execute_queued_with_params(
                "INSERT INTO queued_items (id, value) VALUES ($1, $2)",
                &[
                    Value::Int64(i64::try_from(index).expect("index fits")),
                    Value::Text(format!("value-{index}")),
                ],
            )
            .expect("queued insert");
        }));
    }
    barrier.wait();
    for handle in handles {
        handle.join().expect("writer thread");
    }

    let result = db
        .execute("SELECT COUNT(*) FROM queued_items")
        .expect("count rows");
    assert_eq!(result.rows()[0].values()[0], Value::Int64(writers as i64));

    let metrics = db.write_queue_metrics();
    assert_eq!(metrics.admitted, writers as u64);
    assert_eq!(metrics.committed, writers as u64);
    assert!(metrics.group_commit_batches >= 1);
    assert!(
        metrics.group_commit_max_batch > 1,
        "expected at least one grouped batch, got {metrics:?}"
    );
    assert!(metrics.group_commit_syncs >= 1);
    assert!(metrics.physical_syncs_saved >= 1);
}

#[test]
fn queued_write_timeout_before_execution_has_no_effect() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("queued-timeout.ddb");
    let db = Arc::new(Db::create(&path, DbConfig::default()).expect("create db"));
    db.execute("CREATE TABLE queued_items (id INTEGER PRIMARY KEY)")
        .expect("create table");

    let writer_guard = db
        .inner
        .sql_write_lock
        .lock()
        .expect("writer lock should not be poisoned");
    let started = Arc::new(AtomicBool::new(false));
    let worker_db = Arc::clone(&db);
    let worker_started = Arc::clone(&started);
    let handle = thread::spawn(move || {
        worker_started.store(true, AtomicOrdering::Release);
        worker_db
            .execute_queued("INSERT INTO queued_items (id) VALUES (1)")
            .expect("first queued insert");
    });
    while !started.load(AtomicOrdering::Acquire) || db.write_queue_metrics().executed == 0 {
        thread::sleep(Duration::from_millis(1));
    }

    let error = db
        .execute_queued_batch_with_options(
            "INSERT INTO queued_items (id) VALUES (2)",
            &[],
            QueuedWriteOptions {
                timeout: Some(Duration::from_millis(10)),
                cancel_token: None,
            },
        )
        .expect_err("second queued insert should time out before execution");
    assert_eq!(error.code(), crate::DbErrorCode::Timeout);

    drop(writer_guard);
    handle.join().expect("writer thread");
    db.execute_queued("INSERT INTO queued_items (id) VALUES (3)")
        .expect("third queued insert drains canceled request");

    let result = db
        .execute("SELECT COUNT(*) FROM queued_items WHERE id IN (1, 3)")
        .expect("count committed rows");
    assert_eq!(result.rows()[0].values()[0], Value::Int64(2));
    let missing = db
        .execute("SELECT COUNT(*) FROM queued_items WHERE id = 2")
        .expect("count timed-out row");
    assert_eq!(missing.rows()[0].values()[0], Value::Int64(0));
}

#[test]
fn queued_execution_rejects_explicit_transaction_control() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("queued-transaction-control.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");

    let error = db
        .execute_queued_batch("BEGIN; CREATE TABLE t (id INTEGER); COMMIT")
        .expect_err("queued transaction control should be rejected");
    assert_eq!(error.code(), crate::DbErrorCode::Transaction);
}

#[test]
fn queued_execution_honors_cancel_before_admission() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("queued-cancel.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    let cancel_token = Arc::new(AtomicBool::new(true));

    let error = db
        .execute_queued_batch_with_options(
            "CREATE TABLE t (id INTEGER)",
            &[],
            QueuedWriteOptions {
                timeout: None,
                cancel_token: Some(cancel_token),
            },
        )
        .expect_err("pre-canceled queued write should not be admitted");
    assert_eq!(error.code(), crate::DbErrorCode::Canceled);
    assert_eq!(db.write_queue_metrics().canceled, 1);
}

#[test]
fn execute_batch_schema_only_ddl_is_single_commit_and_queryable() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("ddl-schema-batch.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");

    let before_lsn = db.inner.wal.latest_snapshot();
    let results = db
        .execute_batch(
            "CREATE TABLE artists (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL
             );
             CREATE INDEX idx_artists_name ON artists(name);
             CREATE VIEW artist_names AS
                SELECT id, name FROM artists;",
        )
        .expect("execute schema-only batch");
    assert_eq!(results.len(), 3);
    assert!(db.inner.wal.latest_snapshot() > before_lsn);

    db.execute("INSERT INTO artists (id, name) VALUES (1, 'Ada')")
        .expect("seed artist");
    db.execute("INSERT INTO artists (id, name) VALUES (2, 'Bob')")
        .expect("second artist");

    let count = db
        .execute("SELECT COUNT(*) FROM artist_names")
        .expect("query artist view");
    assert_eq!(scalar_i64(&count), 2);
}

fn benchmark_style_schema_batch(suffix: Option<&str>) -> String {
    const DDL: [&str; 9] = [
        "CREATE TABLE batch_artists (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE batch_albums (id INTEGER PRIMARY KEY, artist_id INTEGER, title TEXT)",
        "CREATE TABLE batch_songs (id INTEGER PRIMARY KEY, album_id INTEGER, artist_id INTEGER, title TEXT)",
        "CREATE INDEX batch_albums_artist_idx ON batch_albums(artist_id)",
        "CREATE INDEX batch_songs_album_idx ON batch_songs(album_id)",
        "CREATE INDEX batch_songs_artist_idx ON batch_songs(artist_id)",
        "CREATE INDEX batch_artists_name_idx ON batch_artists(name)",
        "CREATE INDEX batch_albums_title_idx ON batch_albums(title)",
        "CREATE VIEW batch_artist_songs AS SELECT a.id FROM batch_artists a JOIN batch_albums al ON al.artist_id = a.id JOIN batch_songs s ON s.album_id = al.id",
    ];
    let mut sql = String::from("BEGIN;\n");
    for statement in DDL {
        sql.push_str(statement);
        sql.push_str(";\n");
    }
    sql.push_str("COMMIT;");
    if let Some(suffix) = suffix {
        sql.push('\n');
        sql.push_str(suffix);
        sql.push(';');
    }
    sql
}

#[test]
fn explicit_schema_batch_splits_once_and_returns_every_result() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    reset_schema_batch_fixed_cost_counters();

    let results = db
        .execute_batch(&benchmark_style_schema_batch(None))
        .expect("execute benchmark-style schema batch");
    assert_eq!(results.len(), 11, "BEGIN + 9 DDL + COMMIT");
    assert_eq!(schema_batch_fixed_cost_counters(), (1, 0));
    assert_eq!(explicit_schema_batch_fast_path_count(), 1);
    assert!(!db.in_transaction().expect("transaction state"));
}

#[test]
fn explicit_schema_batch_preserves_post_commit_extended_suite_suffix() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    reset_schema_batch_fixed_cost_counters();

    let results = db
        .execute_batch(&benchmark_style_schema_batch(Some(
            "CREATE TABLE batch_write_events (id INTEGER PRIMARY KEY, payload TEXT)",
        )))
        .expect("execute schema batch with post-commit suffix");
    assert_eq!(results.len(), 12);
    assert_eq!(schema_batch_fixed_cost_counters(), (1, 1));
    db.execute("INSERT INTO batch_write_events VALUES (1, 'visible')")
        .expect("suffix table remains usable");
}

#[test]
fn single_split_batch_preserves_shared_parameter_semantics() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE parameter_items (id INTEGER PRIMARY KEY, value TEXT)")
        .expect("create table");
    reset_schema_batch_fixed_cost_counters();

    let results = db
        .execute_batch_with_params(
            "INSERT INTO parameter_items VALUES ($1, 'value');
             SELECT value FROM parameter_items WHERE id = $1;",
            &[Value::Int64(7)],
        )
        .expect("execute parameterized batch");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].affected_rows(), 1);
    assert_eq!(
        results[1].rows()[0].values(),
        &[Value::Text("value".to_string())]
    );
    assert_eq!(schema_batch_fixed_cost_counters().0, 1);
}

#[test]
fn explicit_schema_batch_failure_leaves_transaction_active_for_rollback() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    reset_schema_batch_fixed_cost_counters();

    db.execute_batch(
        "BEGIN;
         CREATE TABLE staged_batch_table (id INTEGER PRIMARY KEY);
         CREATE TABLE staged_batch_table (id INTEGER PRIMARY KEY);
         COMMIT;",
    )
    .expect_err("duplicate DDL should stop the batch");
    assert_eq!(schema_batch_fixed_cost_counters(), (1, 0));
    assert_eq!(explicit_schema_batch_fast_path_count(), 0);
    assert!(db.in_transaction().expect("transaction remains active"));
    db.rollback_transaction().expect("rollback failed batch");
    assert!(!db.in_transaction().expect("transaction rolled back"));
    db.execute("SELECT * FROM staged_batch_table")
        .expect_err("rolled-back DDL must not become visible");
}

#[test]
fn explicit_transaction_classifies_temp_and_persistent_ddl_from_local_runtime() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("explicit-transaction-schema-classification.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    reset_schema_batch_fixed_cost_counters();

    let results = db
        .execute_batch(
            "BEGIN;
             CREATE TEMP TABLE txn_temp_items (id INTEGER PRIMARY KEY, value TEXT);
             INSERT INTO txn_temp_items VALUES (1, 'temporary');
             CREATE TABLE txn_persistent_items (id INTEGER PRIMARY KEY, value TEXT);
             INSERT INTO txn_persistent_items VALUES (1, 'durable');
             COMMIT;",
        )
        .expect("execute mixed temp and persistent transaction");
    assert_eq!(results.len(), 6);
    assert_eq!(
        schema_batch_fixed_cost_counters(),
        (1, 0),
        "active writes must classify against transaction-local runtime only"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM txn_temp_items")
                .expect("query temp table")
        ),
        1
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM txn_persistent_items")
                .expect("query persistent table")
        ),
        1
    );
    db.checkpoint_wal().expect("checkpoint persistent schema");
    drop(db);

    let reopened = Db::open(&path, DbConfig::default()).expect("reopen db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT COUNT(*) FROM txn_persistent_items")
                .expect("persistent table survives reopen")
        ),
        1
    );
    reopened
        .execute("SELECT * FROM txn_temp_items")
        .expect_err("temp table must remain connection-local");
}

#[test]
fn zero_row_prepared_dml_does_not_commit_autocommit_wal_frame() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("zero-row-prepared-dml.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");

    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            value TEXT
         )",
    )
    .expect("create table");
    db.execute("INSERT INTO items (id, value) VALUES (1, 'one')")
        .expect("seed row");

    let before_noop = db.inner.wal.latest_snapshot();
    let deleted = db
        .execute_with_params("DELETE FROM items WHERE id = $1", &[Value::Int64(99)])
        .expect("delete missing row");
    assert_eq!(deleted.affected_rows(), 0);
    assert_eq!(db.inner.wal.latest_snapshot(), before_noop);

    let updated = db
        .execute_with_params(
            "UPDATE items SET value = $1 WHERE id = $2",
            &[Value::Text("missing".to_string()), Value::Int64(99)],
        )
        .expect("update missing row");
    assert_eq!(updated.affected_rows(), 0);
    assert_eq!(db.inner.wal.latest_snapshot(), before_noop);

    let deleted = db
        .execute_with_params("DELETE FROM items WHERE id = $1", &[Value::Int64(1)])
        .expect("delete existing row");
    assert_eq!(deleted.affected_rows(), 1);
    assert!(db.inner.wal.latest_snapshot() > before_noop);
}

#[test]
fn execute_batch_mixed_statements_fallback_to_per_statement_flow() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("ddl-then-dml-fallback.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");

    let results = db
        .execute_batch(
            "CREATE TABLE entities (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO entities (id, name) VALUES (1, 'value')",
        )
        .expect("mixed batch still executes");
    assert_eq!(results.len(), 2);

    let count = db
        .execute("SELECT COUNT(*) FROM entities")
        .expect("count inserted row");
    assert_eq!(scalar_i64(&count), 1);
}

#[test]
fn statement_cache_reuses_parsed_statement() {
    let mut cache = StatementCache::with_capacity(4);
    let first = cache.get_or_parse("SELECT 1").expect("parse");
    let second = cache.get_or_parse("SELECT 1").expect("cache hit");
    assert!(Arc::ptr_eq(&first, &second));
}

#[test]
fn statement_cache_evicts_oldest_entry_when_full() {
    let mut cache = StatementCache::with_capacity(1);
    let first = cache.get_or_parse("SELECT 1").expect("parse first");
    let _second = cache.get_or_parse("SELECT 2").expect("parse second");
    let first_again = cache.get_or_parse("SELECT 1").expect("reparse evicted");
    assert!(!Arc::ptr_eq(&first, &first_again));
}

#[test]
fn statement_cache_lru_promotes_on_hit() {
    let mut cache = StatementCache::with_capacity(2);
    let first = cache.get_or_parse("SELECT 1").expect("parse first");
    let second = cache.get_or_parse("SELECT 2").expect("parse second");
    let first_hit = cache.get_or_parse("SELECT 1").expect("cache hit");
    assert!(Arc::ptr_eq(&first, &first_hit));

    let _third = cache.get_or_parse("SELECT 3").expect("parse third");
    let first_again = cache.get_or_parse("SELECT 1").expect("first still cached");
    let second_again = cache.get_or_parse("SELECT 2").expect("reparse evicted");

    assert!(Arc::ptr_eq(&first, &first_again));
    assert!(!Arc::ptr_eq(&second, &second_again));
}

#[test]
fn simple_count_sql_fast_path_parser_accepts_only_plain_count_star() {
    let plan = parse_simple_count_star_sql("SELECT COUNT(*) FROM songs").expect("simple count");
    assert_eq!(plan.table_name, "songs");
    assert!(parse_simple_count_star_sql("SELECT COUNT(id) FROM songs").is_none());
    assert!(parse_simple_count_star_sql("SELECT COUNT(*) FROM songs WHERE id = 1").is_none());
}

#[test]
fn runtime_table_row_count_uses_known_metadata_without_reading_the_manifest() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let mut runtime = EngineRuntime::empty(1);
    let table_name = "songs".to_string();
    Arc::make_mut(&mut runtime.catalog).tables.insert(
        table_name.clone(),
        TableSchema {
            name: table_name.clone(),
            temporary: false,
            columns: vec![ColumnSchema {
                name: "id".to_string(),
                column_type: ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: Vec::new(),
                foreign_key: None,
            }],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        },
    );
    let unreadable_manifest = OverflowPointer {
        head_page_id: u32::MAX,
        logical_len: 64,
        flags: 0,
    }
    .with_table_paged_manifest(true);
    Arc::make_mut(&mut runtime.persisted_tables).insert(
        table_name.clone(),
        PersistedTableState {
            pointer: unreadable_manifest,
            checksum: 0,
            row_count: 37,
            tail: OverflowTailInfo::default(),
            pk_index_root: None,
        },
    );

    // A resident source is the most specific snapshot representation.
    Arc::make_mut(&mut runtime.tables).insert(table_name.clone(), TableData::default().into());
    assert_eq!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .expect("resident count"),
        0
    );
    Arc::make_mut(&mut runtime.tables).remove(&table_name);

    // The deliberately unreadable pointer makes this a direct assertion that
    // an exact hot state count does not materialize the paged manifest.
    assert_eq!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .expect("persisted state count"),
        37
    );

    Arc::make_mut(&mut runtime.persisted_tables)
        .get_mut(&table_name)
        .expect("persisted state")
        .row_count = 0;
    Arc::make_mut(&mut runtime.catalog)
        .table_stats
        .insert(table_name.clone(), TableStats { row_count: 12 });
    assert_eq!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .expect("analyzed count"),
        12
    );

    // Presence of zero-valued ANALYZE stats makes the otherwise ambiguous
    // zero state count authoritative without touching storage.
    Arc::make_mut(&mut runtime.catalog)
        .table_stats
        .insert(table_name.clone(), TableStats { row_count: 0 });
    assert_eq!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .expect("analyzed empty count"),
        0
    );

    // Without either source of exact metadata, zero plus a non-empty pointer
    // remains unknown and must conservatively attempt the storage fallback.
    Arc::make_mut(&mut runtime.catalog)
        .table_stats
        .remove(&table_name);
    assert!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .is_err()
    );

    {
        let state = Arc::make_mut(&mut runtime.persisted_tables)
            .get_mut(&table_name)
            .expect("persisted state");
        state.pointer = state.pointer.with_table_paged_manifest(false);
    }
    assert!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .is_err()
    );

    Arc::make_mut(&mut runtime.persisted_tables)
        .get_mut(&table_name)
        .expect("persisted state")
        .pointer = OverflowPointer {
        head_page_id: 0,
        logical_len: 0,
        flags: 0,
    };
    Arc::make_mut(&mut runtime.catalog)
        .table_stats
        .insert(table_name.clone(), TableStats { row_count: 12 });
    assert_eq!(
        db.runtime_table_row_count(&runtime, &table_name, None)
            .expect("empty pointer count"),
        0
    );
}

#[test]
fn simple_count_tracks_paged_updates_deletes_resurrection_and_reopen() -> Result<()> {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("simple-count-paged-mutations.ddb");
    let config = DbConfig {
        background_checkpoint_worker: false,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::create(&path, config.clone())?;
        db.execute("CREATE TABLE songs (id INT64 PRIMARY KEY, duration_ms INT64, title TEXT)")?;
        let mut txn = db.transaction()?;
        let insert = txn.prepare("INSERT INTO songs VALUES ($1, $2, $3)")?;
        let song_count = PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 2;
        for id in 1_i64..=song_count {
            insert.execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(id * 100),
                    Value::Text(format!("song-{id}")),
                ],
            )?;
        }
        txn.commit()?;
        assert_eq!(
            scalar_i64(&db.execute("SELECT COUNT(*) FROM songs")?),
            song_count
        );

        db.execute("UPDATE songs SET title = 'updated-with-overlay' WHERE id = 1")?;
        assert_eq!(
            scalar_i64(&db.execute("SELECT COUNT(*) FROM songs")?),
            song_count
        );

        db.execute("DELETE FROM songs WHERE id = 2")?;
        assert_eq!(
            scalar_i64(&db.execute("SELECT COUNT(*) FROM songs")?),
            song_count - 1
        );

        db.execute("INSERT INTO songs VALUES (2, 250, 'resurrected')")?;
        assert_eq!(
            scalar_i64(&db.execute("SELECT COUNT(*) FROM songs")?),
            song_count
        );

        let runtime = db.inner.engine.read().expect("runtime read lock");
        let state = runtime
            .persisted_table_state("songs")
            .expect("persisted songs state");
        assert!(state.pointer.is_table_paged_manifest());
        assert_eq!(state.row_count, song_count as usize);
        drop(runtime);
        db.checkpoint_wal()?;
    }

    let reopened = Db::open(&path, config)?;
    assert_eq!(
        scalar_i64(&reopened.execute("SELECT COUNT(*) FROM songs")?),
        PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 2
    );
    Ok(())
}

#[test]
fn scalar_int64_aggregates_stream_paged_tombstones_and_overlays_after_reopen() -> Result<()> {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("scalar-int64-paged-streaming.ddb");
    let config = DbConfig {
        background_checkpoint_worker: false,
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let song_count = PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 2;

    {
        let db = Db::create(&path, config.clone())?;
        db.execute("CREATE TABLE songs (id INT64 PRIMARY KEY, duration_ms INT64, body TEXT)")?;
        let body = "x".repeat(256);
        let mut txn = db.transaction()?;
        let insert = txn.prepare("INSERT INTO songs VALUES ($1, $2, $3)")?;
        for id in 1_i64..=song_count {
            let duration = if id == song_count {
                Value::Null
            } else {
                Value::Int64(10)
            };
            insert.execute_in(
                &mut txn,
                &[Value::Int64(id), duration, Value::Text(body.clone())],
            )?;
        }
        txn.commit()?;
        db.checkpoint_wal()?;
    }

    {
        let db = Db::open(&path, config.clone())?;
        let initial = db.execute(
            "SELECT COUNT(*), SUM(duration_ms), AVG(duration_ms), \
                 MIN(duration_ms), MAX(duration_ms) FROM songs",
        )?;
        assert_eq!(
            initial.rows()[0].values(),
            &[
                Value::Int64(song_count),
                Value::Int64((song_count - 1) * 10),
                Value::Float64(10.0),
                Value::Int64(10),
                Value::Int64(10),
            ]
        );
        let json = db.inspect_storage_state_json()?;
        assert!(json.contains("\"loaded_table_count\":0"), "{json}");
        assert!(json.contains("\"deferred_table_count\":1"), "{json}");

        db.execute("UPDATE songs SET duration_ms = 30 WHERE id = 1")?;
        db.execute("DELETE FROM songs WHERE id = 2")?;
        db.execute("INSERT INTO songs VALUES (2, 20, 'resurrected')")?;
        db.checkpoint_wal()?;
    }

    let db = Db::open(&path, config)?;
    let after_mutations = db.execute(
        "SELECT COUNT(*), SUM(duration_ms), AVG(duration_ms), \
             MIN(duration_ms), MAX(duration_ms) FROM songs",
    )?;
    let non_null_count = song_count - 1;
    let expected_sum = non_null_count * 10 + 30;
    assert_eq!(
        after_mutations.rows()[0].values(),
        &[
            Value::Int64(song_count),
            Value::Int64(expected_sum),
            Value::Float64(expected_sum as f64 / non_null_count as f64),
            Value::Int64(10),
            Value::Int64(30),
        ]
    );
    let json = db.inspect_storage_state_json()?;
    assert!(json.contains("\"loaded_table_count\":0"), "{json}");
    assert!(json.contains("\"deferred_table_count\":1"), "{json}");
    assert!(json.contains("\"rows_in_memory_count\":0"), "{json}");
    Ok(())
}

#[test]
fn runtime_table_row_count_honors_a_pinned_precommit_snapshot() -> Result<()> {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("simple-count-pinned-snapshot.ddb");
    let config = DbConfig {
        background_checkpoint_worker: false,
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::create(&path, config)?;
    db.execute("CREATE TABLE songs (id INT64 PRIMARY KEY)")?;
    db.execute("INSERT INTO songs VALUES (1), (2)")?;

    let reader = db.inner.wal.begin_reader_with_pager(&db.inner.pager)?;
    let pinned_lsn = reader.snapshot_lsn();
    db.execute("INSERT INTO songs VALUES (3)")?;

    db.refresh_engine_from_snapshot(pinned_lsn)?;
    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        assert_eq!(
            db.runtime_table_row_count(&runtime, "songs", Some(pinned_lsn))?,
            2
        );
    }
    drop(reader);

    assert_eq!(scalar_i64(&db.execute("SELECT COUNT(*) FROM songs")?), 3);
    Ok(())
}

#[test]
fn simple_grouped_count_sql_fast_path_parser_accepts_plain_grouped_count() {
    let plan = parse_simple_grouped_count_sql(
        "SELECT status, COUNT(*) FROM issues GROUP BY status ORDER BY status",
    )
    .expect("simple grouped count");
    assert_eq!(plan.table_name, "issues");
    assert_eq!(plan.group_column, "status");

    assert!(
        parse_simple_grouped_count_sql(
            "SELECT status, COUNT(id) FROM issues GROUP BY status ORDER BY status"
        )
        .is_none()
    );
    assert!(
        parse_simple_grouped_count_sql(
            "SELECT status, COUNT(*) FROM issues GROUP BY priority ORDER BY status"
        )
        .is_none()
    );
    assert!(
        parse_simple_grouped_count_sql(
            "SELECT status, COUNT(*) FROM issues GROUP BY status ORDER BY status DESC"
        )
        .is_none()
    );
    assert!(
        parse_simple_grouped_count_sql(
            "SELECT status, COUNT(*) FROM issues WHERE priority = 1 GROUP BY status ORDER BY status"
        )
        .is_none()
    );
}

#[test]
fn simple_grouped_count_sql_fast_path_executes_from_db() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("grouped-count-fast-path.ddb");
    let db = Db::open_or_create(path, DbConfig::default())?;
    db.execute("CREATE TABLE issues (id INT64 PRIMARY KEY, status TEXT)")?;
    db.execute("CREATE INDEX idx_issues_status ON issues (status)")?;
    db.execute("INSERT INTO issues (id, status) VALUES (1, 'open')")?;
    db.execute("INSERT INTO issues (id, status) VALUES (2, 'closed')")?;
    db.execute("INSERT INTO issues (id, status) VALUES (3, 'open')")?;

    let result =
        db.execute("SELECT status, COUNT(*) FROM issues GROUP BY status ORDER BY status;")?;

    assert_eq!(
        result.columns(),
        &["status".to_string(), "col2".to_string()]
    );
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![
            vec![Value::Text("closed".to_string()), Value::Int64(1)],
            vec![Value::Text("open".to_string()), Value::Int64(2)],
        ]
    );
    Ok(())
}

#[test]
fn simple_row_id_projection_sql_fast_path_parser_extracts_projection() {
    let plan =
        parse_simple_row_id_projection_sql("SELECT id, name, country FROM artists WHERE id = $1")
            .expect("simple rowid projection");
    assert_eq!(plan.table_name, "artists");
    assert_eq!(plan.projection_columns, vec!["id", "name", "country"]);
    assert_eq!(plan.filter_column, "id");
    assert_eq!(plan.param_index, 0);
    assert!(
        parse_simple_row_id_projection_sql("SELECT id, upper(name) FROM artists WHERE id = $1")
            .is_none()
    );
}

#[test]
fn simple_row_id_range_projection_sql_parser_extracts_bounds_and_limit() {
    let plan = parse_simple_row_id_range_projection_sql(
        "SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY id LIMIT $3",
    )
    .expect("simple rowid range projection");
    assert_eq!(plan.table_name, "users");
    assert_eq!(plan.projection_columns, vec!["name"]);
    assert_eq!(plan.filter_column, "id");
    assert_eq!(
        plan.lower_bound,
        Some(super::PreparedSimpleRangeBoundParam {
            inclusive: true,
            value: super::PreparedInt64Operand::Param(0),
        })
    );
    assert_eq!(
        plan.upper_bound,
        Some(super::PreparedSimpleRangeBoundParam {
            inclusive: false,
            value: super::PreparedInt64Operand::Param(1),
        })
    );
    assert_eq!(plan.limit, super::PreparedInt64Operand::Param(2));
    assert_eq!(plan.offset, None);

    let literal_plan = parse_simple_row_id_range_projection_sql(
        "SELECT id, title, rating FROM movies WHERE id > 500 ORDER BY id LIMIT 25 OFFSET 10",
    )
    .expect("literal rowid range projection");
    assert_eq!(
        literal_plan.lower_bound,
        Some(super::PreparedSimpleRangeBoundParam {
            inclusive: false,
            value: super::PreparedInt64Operand::Literal(500),
        })
    );
    assert_eq!(literal_plan.limit, super::PreparedInt64Operand::Literal(25));
    assert_eq!(
        literal_plan.offset,
        Some(super::PreparedInt64Operand::Literal(10))
    );

    let reversed = parse_simple_row_id_range_projection_sql(
        "SELECT name FROM users WHERE $1 <= id AND $2 > id ORDER BY id ASC LIMIT $3",
    )
    .expect("reversed range predicates");
    assert_eq!(reversed.lower_bound, plan.lower_bound);
    assert_eq!(reversed.upper_bound, plan.upper_bound);
    assert!(
        parse_simple_row_id_range_projection_sql(
            "SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY id DESC LIMIT $3"
        )
        .is_none()
    );
    assert!(
        parse_simple_row_id_range_projection_sql(
            "SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY name LIMIT $3"
        )
        .is_none()
    );
    assert!(
        parse_simple_row_id_range_projection_sql(
            "SELECT upper(name) FROM users WHERE id >= $1 AND id < $2 ORDER BY id LIMIT $3"
        )
        .is_none()
    );
}

#[test]
fn prepared_ordered_row_id_projection_plan_resolves_limit_offset() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.execute("CREATE TABLE movies (id INTEGER PRIMARY KEY, title TEXT, rating REAL)")?;
    let prepared =
        db.prepare("SELECT id, title, rating FROM movies ORDER BY id LIMIT 25 OFFSET 5")?;
    let plan = prepared
        .simple_ordered_row_id_projection
        .as_ref()
        .expect("prepared ordered rowid projection plan");
    assert_eq!(plan.table_name, "movies");
    assert_eq!(plan.order_column, "id");
    assert_eq!(plan.projection_indexes, vec![0, 1, 2]);
    assert_eq!(plan.column_names.as_ref(), &["id", "title", "rating"]);
    assert_eq!(plan.limit, Some(25));
    assert_eq!(plan.offset, 5);
    assert!(!plan.descending);
    Ok(())
}

#[test]
fn single_statement_fast_path_accepts_optional_trailing_semicolon_only() {
    assert_eq!(
        simple_single_statement_fast_path_sql(" SELECT id FROM artists WHERE id = $1; "),
        Some("SELECT id FROM artists WHERE id = $1")
    );
    assert!(simple_single_statement_fast_path_sql("").is_none());
    assert!(simple_single_statement_fast_path_sql("SELECT 1; SELECT 2").is_none());
    assert!(simple_single_statement_fast_path_sql("SELECT 1;;").is_none());
}

#[test]
fn drop_does_not_block_indefinitely() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("drop-checkpoint.ddb");
    let mut config = DbConfig {
        checkpoint_timeout_sec: 60,
        ..DbConfig::default()
    };
    config.wal_checkpoint_threshold_pages = u32::MAX;
    config.wal_checkpoint_threshold_bytes = u64::MAX;

    let db = Db::open_or_create(&path, config.clone())?;
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT NOT NULL)")?;
    for id in 0..256 {
        db.execute_with_params(
            "INSERT INTO docs (id, body) VALUES ($1, $2)",
            &[
                Value::Int64(id),
                Value::Text(format!("payload-{id}-{}", "x".repeat(256))),
            ],
        )?;
    }

    let started = Instant::now();
    drop(db);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "drop should not wait for the full checkpoint timeout"
    );

    let reopened = Db::open(&path, config)?;
    let result = reopened.execute("SELECT COUNT(*) FROM docs")?;
    assert_eq!(result.rows()[0].values(), &[Value::Int64(256)]);
    Ok(())
}

#[test]
fn split_sql_batch_preserves_legacy_trigger_body_statement() {
    let statements = split_sql_batch(
        "CREATE TRIGGER log_insert AFTER INSERT ON users
             FOR EACH ROW BEGIN
               SELECT decentdb_exec_sql('INSERT INTO audit_log (msg) VALUES (''user added'')');
             END;
             INSERT INTO users VALUES (1, 'Ada');",
    );
    assert_eq!(statements.len(), 2);
    assert_eq!(
            statements[0],
            "CREATE TRIGGER log_insert AFTER INSERT ON users
             FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO audit_log (msg) VALUES (''user added'')')"
        );
    assert_eq!(statements[1], "INSERT INTO users VALUES (1, 'Ada')");
}

#[test]
fn temp_schema_apply_is_shallow_when_unmutated() {
    let table = TableSchema {
        name: "temp_docs".to_string(),
        temporary: true,
        columns: vec![ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: true,
            unique: true,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        }],
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        primary_key_columns: vec!["id".to_string()],
        next_row_id: 1,
        pk_index_root: None,
    };
    let view = ViewSchema {
        name: "temp_view".to_string(),
        temporary: true,
        sql_text: "SELECT id FROM temp_docs".to_string(),
        column_names: vec!["id".to_string()],
        dependencies: vec!["temp_docs".to_string()],
    };
    let index = IndexSchema {
        name: "temp_docs_pk".to_string(),
        table_name: "temp_docs".to_string(),
        kind: IndexKind::Btree,
        unique: true,
        columns: Vec::new(),
        include_columns: Vec::new(),
        predicate_sql: None,
        full_text: None,
        composite_key_v2: false,
        fresh: false,
    };
    let state = TempSchemaState {
        schema_cookie: 7,
        tables: Arc::new(BTreeMap::from([(table.name.clone(), table)])),
        table_data: Arc::new(BTreeMap::from([(
            "temp_docs".to_string(),
            Arc::new(TableData::default()),
        )])),
        views: Arc::new(BTreeMap::from([(view.name.clone(), view)])),
        indexes: Arc::new(BTreeMap::from([(index.name.clone(), index)])),
    };
    let mut runtime = EngineRuntime::empty(1);

    state.apply_to_runtime(&mut runtime);

    assert_eq!(runtime.temp_schema_cookie, 7);
    assert!(Arc::ptr_eq(&state.tables, &runtime.temp_tables));
    assert!(Arc::ptr_eq(&state.table_data, &runtime.temp_table_data));
    assert!(Arc::ptr_eq(&state.views, &runtime.temp_views));
    assert!(Arc::ptr_eq(&state.indexes, &runtime.temp_indexes));
}

#[test]
fn pragma_page_size_query() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let result = db.execute("PRAGMA page_size").expect("pragma page_size");
    assert_eq!(result.columns(), &["page_size".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(i64::from(db.config().page_size))]
    );
}

#[test]
fn pragma_cache_size_query() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let result = db.execute("PRAGMA cache_size").expect("pragma cache_size");
    assert_eq!(result.columns(), &["cache_size".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(super::cache_size_pages(db.config()))]
    );
}

#[test]
fn pragma_integrity_check_query() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t(id INT PRIMARY KEY, val TEXT)")
        .expect("create table");
    db.execute("INSERT INTO t VALUES (1, 'a')")
        .expect("insert row");
    let result = db
        .execute("PRAGMA integrity_check")
        .expect("pragma integrity_check");
    assert_eq!(result.columns(), &["integrity_check".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Text("ok".to_string())]);
}

#[test]
fn pragma_database_list_query() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let result = db
        .execute("PRAGMA database_list")
        .expect("pragma database_list");
    assert_eq!(
        result.columns(),
        &["seq".to_string(), "name".to_string(), "file".to_string()]
    );
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Text("main".to_string()),
            Value::Text(":memory:".to_string())
        ]
    );
}

#[test]
fn enum_columns_store_label_ids_and_dump_labels() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("enum.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute(
        "CREATE TABLE tickets(
                id INT PRIMARY KEY,
                state ENUM('open', 'closed', 'blocked') NOT NULL
            )",
    )?;
    db.execute("INSERT INTO tickets VALUES (1, 'open'), (2, 'closed')")?;

    let result = db.execute("SELECT state FROM tickets ORDER BY id")?;
    let Value::Enum {
        enum_type_id,
        label_id,
    } = result.rows()[0].values()[0]
    else {
        panic!("expected enum value");
    };
    assert_ne!(enum_type_id, 0);
    assert_eq!(label_id, 0);
    assert_eq!(
        result.rows()[1].values()[0],
        Value::Enum {
            enum_type_id,
            label_id: 1
        }
    );
    assert!(
        db.execute("INSERT INTO tickets VALUES (3, 'missing')")
            .is_err()
    );

    let ddl = db.table_ddl("tickets")?;
    assert!(ddl.contains("ENUM('open', 'closed', 'blocked')"));
    let dump = db.dump_sql()?;
    assert!(dump.contains("\"state\" ENUM('open', 'closed', 'blocked') NOT NULL"));
    assert!(dump.contains("VALUES (1, 'open')"));
    drop(db);

    let reopened = Db::open(&path, DbConfig::default())?;
    reopened.execute("INSERT INTO tickets VALUES (3, 'blocked')")?;
    reopened.execute("UPDATE tickets SET state = 'closed' WHERE id = 3")?;
    assert!(
        reopened
            .execute("INSERT INTO tickets VALUES (4, 'missing')")
            .is_err()
    );
    let reopened_result = reopened.execute("SELECT state FROM tickets ORDER BY id")?;
    assert_eq!(
        reopened_result.rows()[0].values()[0],
        result.rows()[0].values()[0]
    );
    assert_eq!(
        reopened_result.rows()[2].values()[0],
        Value::Enum {
            enum_type_id,
            label_id: 1
        }
    );
    Ok(())
}

#[test]
fn macaddr_columns_store_binary_and_dump_text() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("macaddr.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE devices(id INT PRIMARY KEY, mac MACADDR UNIQUE)")?;
    db.execute(
        "INSERT INTO devices VALUES
                (1, '08:00:2b:01:02:03'),
                (2, '08:00:2b:01:02:03:04:05')",
    )?;

    let result = db.execute("SELECT mac FROM devices ORDER BY mac")?;
    assert_eq!(
        result.rows()[0].values()[0],
        Value::MacAddr {
            len: 6,
            bytes: [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0, 0]
        }
    );
    assert_eq!(
        result.rows()[1].values()[0],
        Value::MacAddr {
            len: 8,
            bytes: [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05]
        }
    );
    assert!(db.execute("INSERT INTO devices VALUES (3, 'bad')").is_err());
    let dump = db.dump_sql()?;
    assert!(dump.contains("\"mac\" MACADDR UNIQUE"));
    assert!(dump.contains("'08:00:2b:01:02:03'"));
    drop(db);

    let reopened = Db::open(&path, DbConfig::default())?;
    let reopened_result = reopened.execute("SELECT COUNT(*) FROM devices")?;
    assert_eq!(reopened_result.rows()[0].values(), &[Value::Int64(2)]);
    Ok(())
}

#[test]
fn prepared_update_and_delete_reuse_fast_paths_after_rollback_and_noop_skips_wal() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("prepared-rollback-reuse.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE parents(id INT64 PRIMARY KEY, status TEXT NOT NULL, val INT64 NOT NULL)")?;
    db.execute("CREATE INDEX idx_parents_status ON parents(status)")?;
    db.execute(
        "CREATE TABLE children(id INT64 PRIMARY KEY, parent_id INT64 NOT NULL REFERENCES parents(id))",
    )?;
    db.execute("CREATE INDEX idx_children_parent ON children(parent_id)")?;
    db.execute("INSERT INTO parents VALUES (1, 'pending', 10), (2, 'shipped', 20)")?;
    db.execute("INSERT INTO children VALUES (101, 1)")?;

    let update_stmt = db.prepare("UPDATE parents SET status = $1 WHERE id = $2")?;
    let delete_stmt = db.prepare("DELETE FROM parents WHERE id = $1")?;

    // Warm up inside a transaction that mutates state and rolls back.
    db.execute("BEGIN")?;
    update_stmt.execute(&[Value::Text("done".to_string()), Value::Int64(2)])?;
    delete_stmt.execute(&[Value::Int64(2)])?;
    db.execute("ROLLBACK")?;

    // No-op UPDATE and 0-row DELETE inside an explicit transaction after ROLLBACK
    // must hit the prepared fast paths, hydrate deferred indexes cleanly, and
    // avoid advancing the WAL snapshot.
    let lsn_before = db.inner.wal.latest_snapshot();
    db.execute("BEGIN")?;
    let res = update_stmt.execute(&[Value::Text("pending".to_string()), Value::Int64(1)])?;
    assert_eq!(res.affected_rows(), 1);
    let noop_del = delete_stmt.execute(&[Value::Int64(999)])?;
    assert_eq!(noop_del.affected_rows(), 0);
    db.execute("COMMIT")?;
    assert_eq!(db.inner.wal.latest_snapshot(), lsn_before);

    {
        let runtime = db.inner.engine.read().expect("engine read");
        assert!(runtime.can_reuse_prepared_simple_update(
            update_stmt
                .prepared_update
                .as_deref()
                .expect("prepared simple update"),
        ));
        assert!(runtime.can_reuse_prepared_simple_delete(
            delete_stmt
                .prepared_delete
                .as_deref()
                .expect("prepared simple delete"),
        ));
    }

    // Deleting row 2 after rollback removes it cleanly and stays durable.
    db.execute("BEGIN")?;
    let del_res = delete_stmt.execute(&[Value::Int64(2)])?;
    assert_eq!(del_res.affected_rows(), 1);
    db.execute("COMMIT")?;
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM parents")?.rows()[0].values(),
        &[Value::Int64(1)]
    );
    Ok(())
}

#[test]
fn canceling_indexed_updates_coalesce_and_swap_unique_keys_in_one_txn() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("delta-coalesce.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE scores(id INT64 PRIMARY KEY, rating FLOAT64 NOT NULL, code INT64 NOT NULL UNIQUE)")?;
    db.execute("CREATE INDEX idx_scores_rating ON scores(rating)")?;
    for id in 1..=10_i64 {
        db.execute_with_params(
            "INSERT INTO scores VALUES ($1, $2, $3)",
            &[
                Value::Int64(id),
                Value::Float64(id as f64 + 0.5),
                Value::Int64(id * 10),
            ],
        )?;
    }

    // Apply canceling +1.0 / -1.0 updates (exact binary powers avoid float rounding drift)
    // and verify unique index key reuse after delete+insert in one txn.
    db.execute("BEGIN")?;
    db.execute("UPDATE scores SET rating = rating + 1.0 WHERE id BETWEEN 1 AND 5")?;
    db.execute("UPDATE scores SET rating = rating - 1.0 WHERE id BETWEEN 1 AND 5")?;
    db.execute("DELETE FROM scores WHERE id = 10")?;
    db.execute("INSERT INTO scores VALUES (11, 10.5, 100)")?;
    db.execute("COMMIT")?;

    let rows = db.execute("SELECT id FROM scores WHERE rating = 3.5 ORDER BY id")?;
    assert_eq!(rows.rows().len(), 1);
    assert_eq!(rows.rows()[0].values(), &[Value::Int64(3)]);
    let swapped = db.execute("SELECT id FROM scores WHERE code = 100")?;
    assert_eq!(swapped.rows().len(), 1);
    assert_eq!(swapped.rows()[0].values(), &[Value::Int64(11)]);
    drop(db);

    let reopened = Db::open(&path, DbConfig::default())?;
    assert_eq!(
        reopened.execute("SELECT id FROM scores WHERE rating = 3.5")?.rows()[0].values(),
        &[Value::Int64(3)]
    );
    assert_eq!(
        reopened.execute("SELECT id FROM scores WHERE code = 100")?.rows()[0].values(),
        &[Value::Int64(11)]
    );
    Ok(())
}

#[test]
fn paged_single_column_float64_update_handles_base_and_overlay_updates() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("paged-float64-splice.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )?;
    db.execute("CREATE TABLE items(id INT64 PRIMARY KEY, title TEXT NOT NULL, box_office FLOAT64 NOT NULL)")?;
    let insert = db.prepare("INSERT INTO items VALUES ($1, $2, $3)")?;
    db.execute("BEGIN")?;
    for id in 1..=200_i64 {
        insert.execute(&[
            Value::Int64(id),
            Value::Text(format!("movie-{id}-payload-padding-for-paged-storage")),
            Value::Float64(id as f64 * 1.25),
        ])?;
    }
    db.execute("COMMIT")?;

    let update = db.prepare("UPDATE items SET box_office = $1 WHERE id = $2")?;
    // First update transitions base -> overlay; second update overwrites the overlay row in place.
    db.execute("BEGIN")?;
    update.execute(&[Value::Float64(999.5), Value::Int64(42)])?;
    update.execute(&[Value::Float64(1234.75), Value::Int64(42)])?;
    db.execute("COMMIT")?;

    let row = db.execute("SELECT title, box_office FROM items WHERE id = 42")?;
    assert_eq!(
        row.rows()[0].values(),
        &[
            Value::Text("movie-42-payload-padding-for-paged-storage".to_string()),
            Value::Float64(1234.75),
        ]
    );
    drop(db);

    let reopened = Db::open(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )?;
    let reopened_row = reopened.execute("SELECT title, box_office FROM items WHERE id = 42")?;
    assert_eq!(
        reopened_row.rows()[0].values(),
        &[
            Value::Text("movie-42-payload-padding-for-paged-storage".to_string()),
            Value::Float64(1234.75),
        ]
    );
    Ok(())
}

#[test]
fn parse_simple_ordered_limit_offset_select_matches_and_rejects() {
    let asc = parse_simple_ordered_limit_offset_select_sql(
        "SELECT id, title, rating FROM movies ORDER BY id LIMIT 25 OFFSET 500",
    )
    .expect("ordered limit offset asc");
    let expected_asc = parse_sql_statement(
        "SELECT id, title, rating FROM movies ORDER BY id LIMIT 25 OFFSET 500",
    )
    .expect("libpg_query asc");
    assert_eq!(asc, expected_asc);

    let desc = parse_simple_ordered_limit_offset_select_sql(
        "select id, title from movies order by id desc limit 10;",
    )
    .expect("ordered limit desc");
    let expected_desc = parse_sql_statement(
        "select id, title from movies order by id desc limit 10;",
    )
    .expect("libpg_query desc");
    assert_eq!(desc, expected_desc);

    assert!(
        parse_simple_ordered_limit_offset_select_sql(
            "SELECT id FROM movies WHERE id > 0 ORDER BY id LIMIT 10"
        )
        .is_none()
    );
    assert!(
        parse_simple_ordered_limit_offset_select_sql(
            "SELECT * FROM movies ORDER BY id LIMIT 10"
        )
        .is_none()
    );
}

#[test]
fn persist_runtime_retains_dirty_table_manifest_over_clean_bystanders() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("dirty-retention.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            retain_paged_row_sources_after_commit: false,
            ..DbConfig::default()
        },
    )?;
    db.execute("CREATE TABLE aaa_dirty(id INT64 PRIMARY KEY, body TEXT NOT NULL)")?;
    for i in 1..=5_usize {
        db.execute(&format!(
            "CREATE TABLE zzz_clean_{i}(id INT64 PRIMARY KEY, body TEXT NOT NULL)"
        ))?;
    }

    let padding = "x".repeat(512);
    db.execute("BEGIN")?;
    for id in 1..=200_i64 {
        db.execute_with_params(
            "INSERT INTO aaa_dirty VALUES ($1, $2)",
            &[Value::Int64(id), Value::Text(format!("{id}-{padding}"))],
        )?;
        for i in 1..=5_usize {
            db.execute_with_params(
                &format!("INSERT INTO zzz_clean_{i} VALUES ($1, $2)"),
                &[Value::Int64(id), Value::Text(format!("{i}-{id}-{padding}"))],
            )?;
        }
    }
    db.execute("COMMIT")?;

    // Execute a write whose table dependency set is broad-loaded (subquery touching clean tables),
    // while actually mutating only `aaa_dirty`.
    db.execute("BEGIN")?;
    db.execute(
        "DELETE FROM aaa_dirty WHERE id IN (SELECT id FROM zzz_clean_1 WHERE id = 200 UNION SELECT id FROM zzz_clean_2 WHERE id = 200 UNION SELECT id FROM zzz_clean_3 WHERE id = 200 UNION SELECT id FROM zzz_clean_4 WHERE id = 200 UNION SELECT id FROM zzz_clean_5 WHERE id = 200)",
    )?;
    db.execute("COMMIT")?;

    let mut runtime = db.inner.engine.write().expect("engine write");
    assert!(
        runtime.try_restore_deferred_tables_from_cache(&["aaa_dirty"], db.inner.config.page_size)?,
        "dirty written manifest must stay cached even when 5 clean tables were loaded"
    );
    Ok(())
}

#[test]
fn paged_raw_uuid_and_int64_index_builds_preserve_lookups_and_nulls() -> Result<()> {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("raw-paged-idx.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )?;
    db.execute(
        "CREATE TABLE tags(uid UUID PRIMARY KEY, group_uid UUID, rank INT64, label TEXT NOT NULL)",
    )?;
    db.execute("CREATE INDEX idx_tags_group_uid ON tags(group_uid)")?;
    db.execute("CREATE INDEX idx_tags_rank ON tags(rank)")?;

    db.execute("BEGIN")?;
    for i in 1..=200_i64 {
        let mut uid = [0_u8; 16];
        uid[0..8].copy_from_slice(&i.to_be_bytes());
        let group = if i % 5 == 0 {
            Value::Null
        } else {
            let mut gid = [0xAA_u8; 16];
            gid[8..16].copy_from_slice(&(i % 10).to_be_bytes());
            Value::Uuid(gid)
        };
        let rank = if i % 7 == 0 {
            Value::Null
        } else {
            Value::Int64(i % 12)
        };
        db.execute_with_params(
            "INSERT INTO tags VALUES ($1, $2, $3, $4)",
            &[
                Value::Uuid(uid),
                group,
                rank,
                Value::Text(format!("tag-{i}")),
            ],
        )?;
    }
    db.execute("COMMIT")?;
    drop(db);

    let reopened = Db::open(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )?;
    let mut target_uid = [0_u8; 16];
    target_uid[0..8].copy_from_slice(&42_i64.to_be_bytes());
    let pk_res = reopened.execute_with_params(
        "SELECT label FROM tags WHERE uid = $1",
        &[Value::Uuid(target_uid)],
    )?;
    assert_eq!(pk_res.rows().len(), 1);
    assert_eq!(pk_res.rows()[0].values(), &[Value::Text("tag-42".to_string())]);

    let mut target_gid = [0xAA_u8; 16];
    target_gid[8..16].copy_from_slice(&2_i64.to_be_bytes());
    let gid_res = reopened.execute_with_params(
        "SELECT COUNT(*) FROM tags WHERE group_uid = $1",
        &[Value::Uuid(target_gid)],
    )?;
    assert_eq!(gid_res.rows()[0].values(), &[Value::Int64(20)]);

    let rank_res = reopened.execute("SELECT COUNT(*) FROM tags WHERE rank = 3")?;
    let expected_rank_count = (1..=200_i64).filter(|i| i % 7 != 0 && i % 12 == 3).count() as i64;
    assert_eq!(
        rank_res.rows()[0].values(),
        &[Value::Int64(expected_rank_count)]
    );
    Ok(())
}

#[test]
fn concurrent_open_refreshes_pager_after_auto_checkpoint() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("concurrent_open_checkpoint.ddb");
    let config = DbConfig {
        wal_checkpoint_threshold_pages: 16,
        ..DbConfig::default()
    };

    let seed_db = Db::open_or_create(&path, config.clone())?;
    seed_db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")?;
    let payload = "x".repeat(6000);
    for id in 1..=4_i64 {
        seed_db.execute_with_params(
            "INSERT INTO docs (id, body) VALUES ($1, $2)",
            &[Value::Int64(id), Value::Text(payload.clone())],
        )?;
    }
    drop(seed_db);

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

    let writer_path = path.clone();
    let writer_config = config.clone();
    let writer_stop = std::sync::Arc::clone(&stop);
    let writer_ready = std::sync::Arc::clone(&ready);
    let writer_payload = payload.clone();
    let writer = std::thread::spawn(move || -> Result<()> {
        let db = Db::open_or_create(&writer_path, writer_config)?;
        writer_ready.store(true, std::sync::atomic::Ordering::Release);
        for id in 5..=160_i64 {
            if writer_stop.load(std::sync::atomic::Ordering::Acquire) && id > 64 {
                break;
            }
            db.execute_with_params(
                "INSERT INTO docs (id, body) VALUES ($1, $2)",
                &[Value::Int64(id), Value::Text(writer_payload.clone())],
            )?;
        }
        Ok(())
    });

    while !ready.load(std::sync::atomic::Ordering::Acquire) {
        std::thread::yield_now();
    }

    for _ in 0..60 {
        let reader = Db::open_or_create(&path, config.clone())?;
        let res = reader.execute("SELECT id, body FROM docs ORDER BY id DESC LIMIT 4")?;
        assert!(!res.rows().is_empty());
        for row in res.rows() {
            match &row.values()[1] {
                Value::Text(s) => assert_eq!(s.len(), 6000),
                other => panic!("unexpected body value: {other:?}"),
            }
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Release);
    writer
        .join()
        .map_err(|_| DbError::internal("writer thread panicked"))??;
    Ok(())
}

#[test]
fn commit_retaining_dirty_paged_manifest_does_not_trigger_spurious_heap_release() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("retained_dirty_manifest_heap.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        retain_paged_row_sources_after_commit: false,
        release_freed_memory_after_checkpoint: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config)?;
    db.execute("CREATE TABLE big_docs (id INT64 PRIMARY KEY, body TEXT NOT NULL, score INT64 NOT NULL)")?;
    let payload = "a".repeat(1200);
    db.execute("BEGIN")?;
    let insert = db.prepare("INSERT INTO big_docs (id, body, score) VALUES ($1, $2, $3)")?;
    for id in 1..=1200_i64 {
        insert.execute(&[
            Value::Int64(id),
            Value::Text(payload.clone()),
            Value::Int64(id % 10),
        ])?;
    }
    db.execute("COMMIT")?;

    reset_paged_row_source_heap_release_count();
    db.execute("BEGIN")?;
    db.execute("UPDATE big_docs SET score = score + 1 WHERE id BETWEEN 1 AND 10")?;
    db.execute("COMMIT")?;
    assert_eq!(
        paged_row_source_heap_release_count(),
        0,
        "retained dirty paged manifest bytes must not trigger spurious heap release"
    );
    Ok(())
}

#[test]
fn prepared_delete_with_multiple_secondary_indexes_reuses_fast_path_after_rollback() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("prepared_delete_multi_idx_rollback.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE orders (id INT64 PRIMARY KEY, status TEXT NOT NULL)")?;
    db.execute(
        "CREATE TABLE order_items (order_id INT64 NOT NULL REFERENCES orders(id), item_id INT64 NOT NULL, qty INT64 NOT NULL)",
    )?;
    db.execute("CREATE INDEX idx_oi_order ON order_items(order_id)")?;
    db.execute("CREATE INDEX idx_oi_item ON order_items(item_id)")?;
    db.execute("BEGIN")?;
    for oid in 1..=10_i64 {
        db.execute_with_params(
            "INSERT INTO orders (id, status) VALUES ($1, 'ok')",
            &[Value::Int64(oid)],
        )?;
        for item_id in 1..=3_i64 {
            db.execute_with_params(
                "INSERT INTO order_items (order_id, item_id, qty) VALUES ($1, $2, 1)",
                &[Value::Int64(oid), Value::Int64(item_id)],
            )?;
        }
    }
    db.execute("COMMIT")?;

    let delete_stmt = db.prepare("DELETE FROM order_items WHERE order_id = $1")?;
    db.execute("BEGIN")?;
    let rolled_back = delete_stmt.execute(&[Value::Int64(10)])?;
    assert_eq!(rolled_back.affected_rows(), 3);
    db.execute("ROLLBACK")?;

    db.execute("BEGIN")?;
    let deleted = delete_stmt.execute(&[Value::Int64(10)])?;
    assert_eq!(deleted.affected_rows(), 3);
    db.execute("COMMIT")?;

    {
        let runtime = db.inner.engine.read().expect("engine read");
        assert!(runtime.can_reuse_prepared_simple_delete(
            delete_stmt
                .prepared_delete
                .as_deref()
                .expect("prepared delete"),
        ));
        assert!(runtime.index("idx_oi_order").is_some());
        assert!(runtime.index("idx_oi_item").is_some());
        assert!(runtime.catalog.index("idx_oi_order").is_some_and(|i| i.fresh));
        assert!(runtime.catalog.index("idx_oi_item").is_some_and(|i| i.fresh));
    }
    let remaining = db.execute("SELECT COUNT(*) FROM order_items")?;
    assert_eq!(remaining.rows()[0].values(), &[Value::Int64(27)]);
    Ok(())
}

#[test]
fn resident_pk_batch_insert_enforces_uniqueness_and_persists() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("resident_pk_batch_insert.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)")?;
    let insert = db.prepare("INSERT INTO users (id, name, email) VALUES ($1, $2, $3)")?;

    // Ascending batch hits resident PK-only fast path.
    db.execute("BEGIN")?;
    let ascending = (1..=50_i64)
        .map(|i| {
            [
                Value::Int64(i),
                Value::Text(format!("u{i}")),
                Value::Text(format!("u{i}@x.test")),
            ]
        })
        .collect::<Vec<_>>();
    let inserted = db.execute_prepared_batch_with_builder(
        &insert,
        ascending.len(),
        3,
        |idx, params| {
            params[0] = ascending[idx][0].clone();
            params[1] = ascending[idx][1].clone();
            params[2] = ascending[idx][2].clone();
            Ok(())
        },
    )?;
    assert_eq!(inserted, 50);
    db.execute("COMMIT")?;

    // Out-of-order non-conflicting batch succeeds cleanly.
    db.execute("BEGIN")?;
    let scattered = [200_i64, 150, 175, 100];
    let inserted = db.execute_prepared_batch_with_builder(
        &insert,
        scattered.len(),
        3,
        |idx, params| {
            let id = scattered[idx];
            params[0] = Value::Int64(id);
            params[1] = Value::Text(format!("s{id}"));
            params[2] = Value::Text(format!("s{id}@x.test"));
            Ok(())
        },
    )?;
    assert_eq!(inserted, 4);
    db.execute("COMMIT")?;

    // Duplicate PK in batch errors and leaves committed state intact on rollback.
    db.execute("BEGIN")?;
    let dup = [300_i64, 25];
    let err = db.execute_prepared_batch_with_builder(
        &insert,
        dup.len(),
        3,
        |idx, params| {
            let id = dup[idx];
            params[0] = Value::Int64(id);
            params[1] = Value::Text(format!("d{id}"));
            params[2] = Value::Text(format!("d{id}@x.test"));
            Ok(())
        },
    );
    assert!(err.is_err(), "duplicate PK in batch must fail");
    db.execute("ROLLBACK")?;

    let cnt = db.execute("SELECT COUNT(*) FROM users")?;
    assert_eq!(cnt.rows()[0].values(), &[Value::Int64(54)]);
    let row = db.execute("SELECT name FROM users WHERE id = 175")?;
    assert_eq!(row.rows()[0].values(), &[Value::Text("s175".to_string())]);
    Ok(())
}

