#[test]
fn schema_snapshot_orders_top_level_collections_by_name() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE z_table (id INT PRIMARY KEY)")
        .expect("create z_table");
    db.execute("CREATE TABLE a_table (id INT PRIMARY KEY)")
        .expect("create a_table");
    db.execute("CREATE TEMP TABLE m_table (id INT PRIMARY KEY)")
        .expect("create m_table");
    db.execute("CREATE VIEW z_view AS SELECT id FROM z_table")
        .expect("create z_view");
    db.execute("CREATE VIEW a_view AS SELECT id FROM a_table")
        .expect("create a_view");
    db.execute("CREATE TEMP VIEW m_view AS SELECT id FROM m_table")
        .expect("create m_view");
    db.execute("CREATE INDEX z_index ON z_table(id)")
        .expect("create z_index");
    db.execute("CREATE INDEX a_index ON a_table(id)")
        .expect("create a_index");
    db.execute(
            "CREATE TRIGGER z_trigger AFTER INSERT ON z_table FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO z_table VALUES (1000)')",
        )
        .expect("create z_trigger");
    db.execute(
            "CREATE TRIGGER a_trigger AFTER INSERT ON a_table FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO a_table VALUES (1000)')",
        )
        .expect("create a_trigger");

    let snapshot = db.get_schema_snapshot().expect("schema snapshot");

    let table_names = snapshot
        .tables
        .iter()
        .map(|table| table.name.clone())
        .collect::<Vec<_>>();
    assert_sorted_names(&table_names);

    let view_names = snapshot
        .views
        .iter()
        .map(|view| view.name.clone())
        .collect::<Vec<_>>();
    assert_sorted_names(&view_names);

    let index_names = snapshot
        .indexes
        .iter()
        .map(|index| index.name.clone())
        .collect::<Vec<_>>();
    assert_sorted_names(&index_names);

    let trigger_names = snapshot
        .triggers
        .iter()
        .map(|trigger| trigger.name.clone())
        .collect::<Vec<_>>();
    assert_sorted_names(&trigger_names);
}

#[test]
fn tooling_metadata_fingerprint_ignores_row_counts_and_captures_spatial_types() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE sites (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                location GEOGRAPHY(POINT,4326),
                boundary GEOMETRY(POLYGON,0)
            )",
    )
    .expect("create sites");

    let metadata = db.get_tooling_metadata().expect("tooling metadata");
    assert_eq!(metadata.metadata_version, 1);
    assert_eq!(
        metadata.schema_fingerprint_algorithm,
        "sha256:decentdb-tooling-schema-v1"
    );
    assert_eq!(metadata.schema_fingerprint.len(), 64);
    assert!(metadata.capabilities.query_describe);
    assert!(metadata.capabilities.deterministic_json);

    let location_type = metadata
        .column_type_metadata
        .iter()
        .find(|column| column.table_name == "sites" && column.column_name == "location")
        .expect("location type metadata");
    assert_eq!(location_type.column_type, "GEOGRAPHY");
    assert_eq!(location_type.type_info.value_kind, "geography_ewkb");
    assert_eq!(location_type.type_info.c_value_tag, 10);
    let spatial = location_type
        .type_info
        .spatial
        .as_ref()
        .expect("location spatial metadata");
    assert_eq!(spatial.subtype, "POINT");
    assert_eq!(spatial.dimensions, "XY");
    assert_eq!(spatial.srid, 4326);
    let name_type = metadata
        .column_type_metadata
        .iter()
        .find(|column| column.table_name == "sites" && column.column_name == "name")
        .expect("name type metadata");
    assert_eq!(name_type.type_info.c_value_tag, 4);

    db.execute(
        "INSERT INTO sites (id, name, location)
             VALUES (1, 'austin', ST_GeogPoint(-97.7431, 30.2672))",
    )
    .expect("insert site");
    let after_insert = db.get_tooling_metadata().expect("metadata after insert");
    assert_eq!(
        metadata.schema_fingerprint, after_insert.schema_fingerprint,
        "data-only row-count changes must not alter the tooling schema fingerprint"
    );

    db.execute("CREATE INDEX sites_name_idx ON sites(name)")
        .expect("create index");
    let after_index = db.get_tooling_metadata().expect("metadata after index");
    assert_ne!(
        metadata.schema_fingerprint, after_index.schema_fingerprint,
        "schema/index changes must alter the tooling schema fingerprint"
    );
}

#[test]
fn describe_query_contract_infers_select_parameters_and_result_columns() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE users (
                id INT64 PRIMARY KEY,
                email TEXT NOT NULL,
                location GEOGRAPHY(POINT,4326)
            )",
    )
    .expect("create users");

    let contract = db
        .describe_query_contract(
            "SELECT id, email, ST_DWithin(location, $1, $2) AS nearby
                 FROM users
                 WHERE id = $3 AND email ILIKE $4",
        )
        .expect("describe select");
    assert_eq!(contract.contract_version, 1);
    assert_eq!(contract.statement_kind, "query");
    assert!(contract.read_only);
    assert_eq!(contract.parameters.len(), 4);
    assert_eq!(contract.parameters[0].name, "$1");
    assert_eq!(
        contract.parameters[0].type_name.as_deref(),
        Some("GEOGRAPHY")
    );
    assert_eq!(contract.parameters[1].name, "$2");
    assert_eq!(contract.parameters[1].type_name.as_deref(), Some("FLOAT64"));
    assert_eq!(contract.parameters[2].name, "$3");
    assert_eq!(contract.parameters[2].type_name.as_deref(), Some("INT64"));
    assert_eq!(
        contract.parameters[2].source_table.as_deref(),
        Some("users")
    );
    assert_eq!(contract.parameters[2].source_column.as_deref(), Some("id"));
    assert_eq!(contract.parameters[3].name, "$4");
    assert_eq!(contract.parameters[3].type_name.as_deref(), Some("TEXT"));

    assert_eq!(contract.result_columns.len(), 3);
    assert_eq!(contract.result_columns[0].name, "id");
    assert_eq!(
        contract.result_columns[0].type_name.as_deref(),
        Some("INT64")
    );
    assert_eq!(contract.result_columns[0].nullable, Some(false));
    assert_eq!(
        contract.result_columns[0].source_table.as_deref(),
        Some("users")
    );
    assert_eq!(
        contract.result_columns[0].source_column.as_deref(),
        Some("id")
    );
    assert_eq!(contract.result_columns[1].name, "email");
    assert_eq!(
        contract.result_columns[1].type_name.as_deref(),
        Some("TEXT")
    );
    assert_eq!(contract.result_columns[1].nullable, Some(false));
    assert_eq!(contract.result_columns[2].name, "nearby");
    assert_eq!(
        contract.result_columns[2].type_name.as_deref(),
        Some("BOOL")
    );
}

#[test]
fn describe_query_contract_infers_decimal_aggregate_types_including_windows() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE amounts (amount NUMERIC)")
        .expect("create table");

    let contract = db
        .describe_query_contract(
            "SELECT SUM(amount), AVG(amount), \
                    SUM(amount) OVER (), AVG(amount) OVER () FROM amounts",
        )
        .expect("describe aggregate query");

    assert_eq!(contract.result_columns.len(), 4);
    for column in &contract.result_columns {
        assert_eq!(column.type_name.as_deref(), Some("DECIMAL"));
    }
}

#[test]
fn describe_query_contract_infers_insert_returning_contracts() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE users (
                id INT64 PRIMARY KEY,
                email TEXT NOT NULL
            )",
    )
    .expect("create users");

    let contract = db
        .describe_query_contract(
            "INSERT INTO users (id, email) VALUES ($1, $2) RETURNING id, email",
        )
        .expect("describe insert returning");
    assert_eq!(contract.statement_kind, "insert");
    assert!(!contract.read_only);
    assert_eq!(contract.parameters.len(), 2);
    assert_eq!(contract.parameters[0].type_name.as_deref(), Some("INT64"));
    assert_eq!(
        contract.parameters[0].source_table.as_deref(),
        Some("users")
    );
    assert_eq!(contract.parameters[0].source_column.as_deref(), Some("id"));
    assert_eq!(contract.parameters[1].type_name.as_deref(), Some("TEXT"));
    assert_eq!(
        contract.parameters[1].source_table.as_deref(),
        Some("users")
    );
    assert_eq!(
        contract.parameters[1].source_column.as_deref(),
        Some("email")
    );
    assert_eq!(contract.result_columns.len(), 2);
    assert_eq!(contract.result_columns[0].name, "id");
    assert_eq!(
        contract.result_columns[0].type_name.as_deref(),
        Some("INT64")
    );
    assert_eq!(contract.result_columns[1].name, "email");
    assert_eq!(
        contract.result_columns[1].type_name.as_deref(),
        Some("TEXT")
    );
}

#[test]
fn write_transaction_page_allocation_stays_off_main_file_until_commit() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("txn-page-allocation.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    let initial_page_count = db
        .inner
        .pager
        .on_disk_page_count()
        .expect("initial page count");

    db.begin_write().expect("begin write txn");
    let page_id = db.allocate_page().expect("allocate staged page");
    assert!(page_id > initial_page_count);
    assert_eq!(
        db.inner
            .pager
            .on_disk_page_count()
            .expect("page count after staged allocation"),
        initial_page_count
    );
    assert_eq!(
        db.read_page(page_id).expect("read staged page").to_vec(),
        vec![0_u8; db.config().page_size as usize]
    );
    db.rollback().expect("rollback write txn");

    let reopened = Db::open_or_create(&path, DbConfig::default()).expect("reopen db");
    assert_eq!(
        reopened
            .inner
            .pager
            .on_disk_page_count()
            .expect("page count after rollback"),
        initial_page_count
    );
}

#[test]
fn freed_pages_are_reused_after_commit() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("freelist-reuse.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    db.begin_write().expect("begin allocate txn");
    let page_id = db.allocate_page().expect("allocate page");
    db.commit().expect("commit allocated page");

    db.begin_write().expect("begin free txn");
    db.free_page(page_id).expect("free page");
    db.commit().expect("commit freed page");

    db.begin_write().expect("begin reuse txn");
    let reused = db.allocate_page().expect("reuse page");
    assert_eq!(reused, page_id);
    db.rollback().expect("rollback reuse txn");
}

#[test]
fn checkpoint_truncates_tail_freelist_pages_and_resets_allocator_state() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("checkpoint-tail-truncation.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    db.begin_write().expect("begin allocate txn");
    let page3 = db.allocate_page().expect("allocate page 3");
    let page4 = db.allocate_page().expect("allocate page 4");
    let page5 = db.allocate_page().expect("allocate page 5");
    assert_eq!((page3, page4, page5), (3, 4, 5));
    db.commit().expect("commit allocated pages");

    db.begin_write().expect("begin free txn");
    db.free_page(page5).expect("free page 5");
    db.free_page(page4).expect("free page 4");
    db.commit().expect("commit freed tail pages");
    db.checkpoint().expect("checkpoint freed pages");

    assert_eq!(
        db.inner
            .pager
            .on_disk_page_count()
            .expect("page count after truncation"),
        3
    );
    assert_eq!(
        db.inner
            .pager
            .header_snapshot()
            .expect("header snapshot after truncation")
            .freelist
            .page_count,
        0
    );

    db.begin_write().expect("begin allocate after truncation");
    let reused = db.allocate_page().expect("allocate page after truncation");
    assert_eq!(reused, 4);
    db.rollback().expect("rollback post-truncation allocation");
}

fn dummy_prepared_insert(table_name: &str) -> PreparedSimpleInsert {
    PreparedSimpleInsert {
        table_name: table_name.to_string(),
        catalog_table_name: Some(table_name.to_string()),
        row_source_dependency_tables: Vec::new(),
        columns: vec![PreparedInsertColumn {
            name: "id".to_string(),
            column_type: crate::catalog::ColumnType::Int64,
            auto_increment: false,
        }],
        primary_auto_row_id_column_index: None,
        value_sources: vec![PreparedInsertValueSource::Null],
        required_columns: Vec::new(),
        generated_columns: Vec::new(),
        foreign_keys: Vec::new(),
        unique_indexes: Vec::new(),
        insert_indexes: Vec::new(),
        use_generic_validation: false,
        use_generic_index_updates: false,
        check_exprs: Vec::new(),
        check_dataset: crate::exec::Dataset::empty(),
        direct_positional_param_count: Some(1),
        has_auto_increment: false,
        compiled_index_state_epoch: 0,
    }
}

fn assert_sorted_names(names: &[String]) {
    let mut sorted = names.to_vec();
    sorted.sort();
    assert_eq!(names, sorted);
}

fn scalar_i64(result: &crate::QueryResult) -> i64 {
    match result.rows()[0].values()[0] {
        Value::Int64(value) => value,
        ref other => panic!("expected INT64 scalar, got {other:?}"),
    }
}

fn scalar_text(result: &crate::QueryResult) -> &str {
    match &result.rows()[0].values()[0] {
        Value::Text(value) => value,
        other => panic!("expected TEXT scalar, got {other:?}"),
    }
}

#[test]
fn concurrent_independent_handles_keep_paged_manifest_valid() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("independent-handles.ddb");
    let rows = 1_000_i64;

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open seed db");
        db.execute(
            "CREATE TABLE bench_read_under_write (id INT64 PRIMARY KEY, payload TEXT NOT NULL)",
        )
        .expect("create table");
        let mut inserted = 0_i64;
        while inserted < rows {
            let mut txn = db.transaction().expect("begin seed txn");
            let insert = txn
                .prepare("INSERT INTO bench_read_under_write (id, payload) VALUES ($1, $2)")
                .expect("prepare insert");
            for id in inserted..(inserted + 100).min(rows) {
                insert
                    .execute_in(
                        &mut txn,
                        &[Value::Int64(id + 1), Value::Text(format!("payload-{id}"))],
                    )
                    .expect("insert row");
            }
            txn.commit().expect("commit seed txn");
            inserted = (inserted + 100).min(rows);
        }
        db.checkpoint().expect("checkpoint seed db");
    }

    let reader_a = Db::open(&path, DbConfig::default()).expect("open reader a");
    let reader_b = Db::open(&path, DbConfig::default()).expect("open reader b");
    let writer = Db::open(&path, DbConfig::default()).expect("open writer");
    let barrier = Arc::new(Barrier::new(3));

    let reader_handles = [reader_a, reader_b]
        .into_iter()
        .enumerate()
        .map(|(reader_index, db)| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                let select = db
                    .prepare("SELECT payload FROM bench_read_under_write WHERE id = $1")
                    .expect("prepare reader select");
                barrier.wait();
                for op in 0..500_i64 {
                    let id = ((op * 17 + reader_index as i64) % rows) + 1;
                    let result = select
                        .execute(&[Value::Int64(id)])
                        .expect("reader point lookup");
                    assert_eq!(result.rows().len(), 1);
                }
            })
        })
        .collect::<Vec<_>>();

    let writer_barrier = Arc::clone(&barrier);
    let writer_handle = thread::spawn(move || {
        let update = writer
            .prepare("UPDATE bench_read_under_write SET payload = 'rw' WHERE id = $1")
            .expect("prepare writer update");
        writer_barrier.wait();
        for op in 0..80_i64 {
            let id = ((op * 31) % rows) + 1;
            let mut txn = writer.transaction().expect("begin writer txn");
            update
                .execute_in(&mut txn, &[Value::Int64(id)])
                .expect("writer update");
            txn.commit().expect("commit writer txn");
        }
    });

    for handle in reader_handles {
        handle.join().expect("reader thread");
    }
    writer_handle.join().expect("writer thread");

    let reopened = Db::open(&path, DbConfig::default()).expect("reopen after mixed workload");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT COUNT(*) FROM bench_read_under_write")
                .expect("count rows")
        ),
        rows
    );
    let point = reopened
        .prepare("SELECT payload FROM bench_read_under_write WHERE id = $1")
        .expect("prepare final point lookup");
    for id in [1_i64, 7, 127, 509, 1000] {
        let result = point
            .execute(&[Value::Int64(id)])
            .expect("final point lookup");
        assert_eq!(result.rows().len(), 1);
    }
}

/// ADR 0143 Phase A: `inspect_storage_state_json` exposes per-runtime
/// table residency so callers can verify lazy-load progress.
#[test]
fn inspect_storage_state_json_reports_table_memory_totals() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE m (id INTEGER PRIMARY KEY, label TEXT)")
        .expect("create m");
    let label = "value-with-enough-text-to-require-paged-row-storage".repeat(64);
    for i in 0..32 {
        db.prepare("INSERT INTO m (id, label) VALUES ($1, $2)")
            .expect("prepare insert")
            .execute(&[Value::Int64(i), Value::Text(label.clone())])
            .expect("insert m");
    }
    let json = db
        .inspect_storage_state_json()
        .expect("inspect storage state");
    assert!(
        json.contains("\"tables_in_memory_bytes\":"),
        "missing tables_in_memory_bytes: {json}"
    );
    assert!(
        json.contains("\"rows_in_memory_count\":"),
        "missing rows_in_memory_count: {json}"
    );
    assert!(
        json.contains("\"loaded_table_count\":"),
        "missing loaded_table_count: {json}"
    );
    assert!(
        json.contains("\"wal_resident_versions\":"),
        "missing wal_resident_versions: {json}"
    );
    assert!(
        json.contains("\"wal_on_disk_versions\":"),
        "missing wal_on_disk_versions: {json}"
    );
    // With default paged_row_storage: true, tables large enough to need
    // chunked storage stay deferred after autocommit inserts. Only small
    // single-payload tables stay resident in memory.
    assert!(
        json.contains("\"deferred_table_count\":1"),
        "expected one deferred table with paged_row_storage=true, got: {json}"
    );
    // 32 inserted rows are recorded in the WAL but not resident in memory
    // (paged row source keeps data on-disk).
    assert!(
        json.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows with paged_row_storage=true, got: {json}"
    );
}

#[test]
fn paged_row_storage_keeps_small_append_table_single_payload() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, amount FLOAT64)")
        .expect("create orders");
    let insert = db
        .prepare("INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for i in 0_i64..128_i64 {
        insert
            .execute(&[Value::Int64(i), Value::Int64(i % 16), Value::Float64(9.99)])
            .expect("insert order");
    }

    let runtime = db.inner.engine.read().expect("runtime lock");
    let state = runtime
        .persisted_tables
        .get("orders")
        .expect("orders persisted state");
    assert!(
        !state.pointer.is_table_paged_manifest(),
        "small append-only tables should avoid paged manifest overhead"
    );
    assert!(
        runtime.tables.contains_key("orders"),
        "small single-payload table should remain resident"
    );
    assert_eq!(runtime.deferred_table_names().count(), 0);
}

#[test]
fn paged_row_storage_converts_small_payload_after_chunk_threshold() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .expect("create docs");
    let insert = db
        .prepare("INSERT INTO docs (id, body) VALUES ($1, $2)")
        .expect("prepare insert");
    let body = "x".repeat(2048);
    for i in 0_i64..40_i64 {
        insert
            .execute(&[Value::Int64(i + 1), Value::Text(body.clone())])
            .expect("insert doc");
    }

    {
        let runtime = db.inner.engine.read().expect("runtime lock");
        let state = runtime
            .persisted_tables
            .get("docs")
            .expect("docs persisted state");
        assert!(
            state.pointer.is_table_paged_manifest(),
            "large append-only tables should convert to paged storage"
        );
        assert!(
            runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("docs")),
            "converted paged table should be re-deferred after write"
        );
    }

    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        40
    );
}

/// ADR 0143 Phase B: by default, re-opening a DB leaves persisted
/// tables in the deferred set until the first SQL statement runs,
/// then materializes them.
#[test]
fn default_defer_table_materialization_skips_eager_load_at_open() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("defer-load.ddb");

    // Seed a DB with a persisted table and close.
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..50 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {i})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with default defer");

    // At open, the table should not yet be loaded.
    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected 1 deferred table at open, got: {json_open}"
    );
    assert!(
        json_open.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows at open, got: {json_open}"
    );

    // Simple single-table expression projections now stream directly from
    // persisted rows instead of forcing resident materialization.
    let result = db
        .execute("SELECT n + 1 FROM seeded ORDER BY n LIMIT 1")
        .expect("query after defer");
    assert_eq!(scalar_i64(&result), 1);

    let offset_result = db
        .execute("SELECT n + 1 FROM seeded ORDER BY n DESC LIMIT 2 OFFSET 1")
        .expect("offset query after defer");
    assert_eq!(offset_result.rows().len(), 2);
    assert_eq!(offset_result.rows()[0].values(), &[Value::Int64(49)]);
    assert_eq!(offset_result.rows()[1].values(), &[Value::Int64(48)]);

    let json_after = db.inspect_storage_state_json().expect("json after");
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after first query, got: {json_after}"
    );
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected zero loaded tables after deferred expression projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after deferred expression projection, got: {json_after}"
    );
}

#[test]
fn temp_only_writes_do_not_load_deferred_persisted_tables() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("defer-temp-only-writes.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..50 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {i})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with default defer");
    let json_open = db.inspect_storage_state_json().expect("json at open");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected zero loaded tables at open, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected one deferred table at open, got: {json_open}"
    );

    db.execute("CREATE TEMP TABLE temp_data (id INTEGER PRIMARY KEY)")
        .expect("create temp table");
    db.execute("INSERT INTO temp_data SELECT 1 UNION ALL SELECT 2")
        .expect("insert into temp table");
    db.execute("CREATE TEMP VIEW temp_view AS SELECT id FROM temp_data")
        .expect("create temp view");

    let temp_count = db
        .execute("SELECT COUNT(*) FROM temp_data")
        .expect("count temp rows");
    assert_eq!(scalar_i64(&temp_count), 2);
    let temp_view_count = db
        .execute("SELECT COUNT(*) FROM temp_view")
        .expect("count temp view rows");
    assert_eq!(scalar_i64(&temp_view_count), 2);

    db.execute("DROP VIEW temp_view").expect("drop temp view");
    db.execute("DROP TABLE temp_data").expect("drop temp table");

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after temp writes");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected temp-only DDL and writes to avoid loading persisted tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred persisted table to remain deferred after temp-only DDL and writes, got: {json_after}"
    );
}

#[test]
fn filtered_expression_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-filtered-expression-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, name TEXT, body TEXT)")
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(format!("name-{i:03}")),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT UPPER(name) FROM seeded WHERE n >= 10 AND n <= 12 ORDER BY n LIMIT 1")
        .expect("filtered deferred expression projection");
    assert_eq!(scalar_text(&result), "NAME-010");

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after filtered deferred expression projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected filtered deferred expression projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after filtered expression projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after filtered deferred expression projection, got: {json_after}"
    );
}

#[test]
fn distinct_expression_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-distinct-expression-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, name TEXT, body TEXT)")
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(format!("name-{:02}", i % 4)),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT DISTINCT UPPER(name) FROM seeded")
        .expect("distinct deferred expression projection");
    assert_eq!(result.rows().len(), 4);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after distinct deferred expression projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected distinct deferred expression projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after distinct deferred expression projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after distinct deferred expression projection, got: {json_after}"
    );
}

#[test]
fn row_id_point_lookup_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-row-id.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..50 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {i})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected deferred table at open, got: {json_open}"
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
        "expected point lookup to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after deferred point lookup, got: {json_after}"
    );
}

#[test]
fn explain_row_id_lookup_reports_runtime_path_and_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-explain-row-id.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create seeded");
        let body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded (id, n, body) VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for i in 0_i64..128_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(i), Value::Int64(i), Value::Text(body.clone())],
                )
                .expect("insert");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let json_open = db.inspect_storage_state_json().expect("json open");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected zero loaded tables at open, got: {json_open}"
    );

    let explain = db
        .execute("EXPLAIN SELECT n FROM seeded WHERE Id = 17")
        .expect("explain point lookup");
    assert!(
        explain
            .explain_lines()
            .iter()
            .any(|line| line.contains("RowIdLookup(table=seeded, column=id")),
        "expected RowIdLookup in explain, got: {:?}",
        explain.explain_lines()
    );
    assert!(
        explain
            .explain_lines()
            .iter()
            .all(|line| !line.contains("TableScan(table=seeded)")),
        "did not expect TableScan in explain, got: {:?}",
        explain.explain_lines()
    );

    let json_after = db.inspect_storage_state_json().expect("json after explain");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected EXPLAIN to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after EXPLAIN, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after EXPLAIN, got: {json_after}"
    );
}

#[test]
fn simple_count_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-count.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..50 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {i})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db.execute("SELECT COUNT(*) FROM seeded").expect("count");
    assert_eq!(scalar_i64(&result), 50);

    let json_after = db.inspect_storage_state_json().expect("json after count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected count to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after deferred count, got: {json_after}"
    );
}

#[test]
fn simple_min_max_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-min-max.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..50 {
            let n = if i % 10 == 0 {
                "NULL".to_string()
            } else {
                i.to_string()
            };
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {n})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with defer");
    let max_result = db.execute("SELECT MAX(id) FROM seeded").expect("max");
    assert_eq!(scalar_i64(&max_result), 49);
    let min_result = db.execute("SELECT MIN(n) FROM seeded").expect("min");
    assert_eq!(scalar_i64(&min_result), 1);

    let json_after = db.inspect_storage_state_json().expect("json after min/max");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected min/max to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after min/max, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after deferred min/max, got: {json_after}"
    );
}

#[test]
fn prepared_row_id_point_lookup_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("prepared-deferred-row-id.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..50 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {i})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let prepared = db
        .prepare("SELECT n FROM seeded WHERE id = $1")
        .expect("prepare point lookup");
    let result = prepared
        .execute(&[Value::Int64(17)])
        .expect("execute prepared point lookup");
    assert_eq!(scalar_i64(&result), 17);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after prepared point lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected prepared point lookup to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after prepared deferred point lookup, got: {json_after}"
    );
}

#[test]
fn prepared_row_id_range_uses_deferred_locator_cache() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("prepared-deferred-row-id-range.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, body TEXT)")
        .expect("create users");

    let body = "x".repeat(1024);
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO users (id, name, body) VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for id in 1_i64..=256_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("u{id}")),
                    Value::Text(body.clone()),
                ],
            )
            .expect("insert");
    }
    txn.commit().expect("commit rows");

    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let users = runtime
            .persisted_tables
            .get("users")
            .expect("persisted users after commit");
        assert!(
            users.pointer.is_table_paged_manifest(),
            "expected benchmark-shaped table to use paged storage"
        );
        assert!(
            runtime.has_deferred_paged_row_locator_cache_for_tests("users"),
            "expected INT64 primary-key table to build a deferred locator cache"
        );
        assert_eq!(
            runtime.deferred_paged_row_locator_cache_is_dense_for_tests("users"),
            Some(true),
            "contiguous primary keys should avoid the deferred locator hash map"
        );
        assert_eq!(
            runtime.deferred_paged_row_locator_cache_sparse_len_for_tests("users"),
            Some(0)
        );
    }

    let prepared = db
        .prepare("SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY id LIMIT $3")
        .expect("prepare range lookup");
    assert!(
        prepared.simple_row_id_range_projection.is_some(),
        "expected prepared range lookup to cache the row-id range plan"
    );
    let result = prepared
        .execute(&[Value::Int64(10), Value::Int64(20), Value::Int64(3)])
        .expect("execute prepared range lookup");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(result.rows()[0].values(), &[Value::Text("u10".to_string())]);
    assert_eq!(result.rows()[2].values(), &[Value::Text("u12".to_string())]);

    let lower_limit = db
        .prepare("SELECT name FROM users WHERE id >= $1 LIMIT $2")
        .expect("prepare lower-bound range lookup");
    let result = lower_limit
        .execute(&[Value::Int64(200), Value::Int64(2)])
        .expect("execute lower-bound range lookup");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("u200".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("u201".to_string())]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after prepared range lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected prepared range lookup to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after prepared deferred range lookup, got: {json_after}"
    );
}

#[test]
fn deferred_ordered_projection_paged_limit_offset_keeps_deferred_state() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-ordered-projection-paged.ddb");
    let create_config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        persistent_pk_index: false,
        ..DbConfig::default()
    };
    let query_config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        persistent_pk_index: true,
        ..DbConfig::default()
    };
    let body = "x".repeat(2048);

    {
        let db = Db::open_or_create(&path, create_config).expect("create db");
        db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, body TEXT)")
            .expect("create users");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO users VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for id in 1_i64..=200_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Text(format!("user-{id}")),
                        Value::Text(body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint before reopen");
    }

    let db = Db::open_or_create(&path, query_config.clone()).expect("reopen with defer");
    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let table = runtime
            .catalog
            .table("users")
            .expect("users table after reopen");
        assert!(
            table.pk_index_root.is_none(),
            "legacy database should reopen before targeted primary-key locator backfill"
        );
        let pk_index = runtime
            .catalog
            .indexes
            .values()
            .find(|index| {
                index.table_name.eq_ignore_ascii_case("users")
                    && index.unique
                    && index.kind == IndexKind::Btree
                    && index.columns.len() == 1
                    && index.columns[0]
                        .column_name
                        .as_deref()
                        .is_some_and(|column| column.eq_ignore_ascii_case("id"))
            })
            .expect("primary-key btree index");
        assert!(
            runtime.index(&pk_index.name).is_none(),
            "reopen should stay lazy and avoid hydrating the primary-key btree"
        );
    };
    let explain = db
        .execute("EXPLAIN SELECT name FROM users ORDER BY id LIMIT 4 OFFSET 2")
        .expect("explain ordered projection");
    assert!(
        explain
            .explain_lines()
            .iter()
            .all(|line| !line.contains("TableScan(table=users)")),
        "expected no TableScan in explain, got: {:?}",
        explain.explain_lines()
    );
    assert!(
        explain
            .explain_lines()
            .iter()
            .all(|line| !line.contains("Sort")),
        "expected no Sort in explain, got: {:?}",
        explain.explain_lines()
    );

    let projected_key = db
        .execute("SELECT id FROM users ORDER BY id LIMIT 1")
        .expect("projected primary-key ordered projection");
    assert_eq!(projected_key.rows().len(), 1);
    assert_eq!(projected_key.rows()[0].values(), &[Value::Int64(1)]);

    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        let table = runtime
            .catalog
            .table("users")
            .expect("users table after ordered projection");
        assert!(
            table.pk_index_root.is_some(),
            "projected primary-key ordering should backfill the persistent locator"
        );
        let pk_index = runtime
            .catalog
            .indexes
            .values()
            .find(|index| {
                index.table_name.eq_ignore_ascii_case("users")
                    && index.unique
                    && index.kind == IndexKind::Btree
                    && index.columns.len() == 1
                    && index.columns[0]
                        .column_name
                        .as_deref()
                        .is_some_and(|column| column.eq_ignore_ascii_case("id"))
            })
            .expect("primary-key btree index");
        assert!(
            runtime.index(&pk_index.name).is_none(),
            "projected primary-key ordering should use the persistent locator without hydrating a runtime btree"
        );
    }

    let result = db
        .execute("SELECT name FROM users ORDER BY id LIMIT 4 OFFSET 2")
        .expect("simple ordered projection");
    assert_eq!(result.rows().len(), 4);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("user-3".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("user-4".to_string())]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Text("user-5".to_string())]
    );
    assert_eq!(
        result.rows()[3].values(),
        &[Value::Text("user-6".to_string())]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered projection, got: {json_after}"
    );

    drop(db);
    let reopened = Db::open_or_create(&path, query_config).expect("reopen after backfill");
    {
        let runtime = reopened.inner.engine.read().expect("engine runtime lock");
        let table = runtime
            .catalog
            .table("users")
            .expect("users table after backfill reopen");
        assert!(
            table.pk_index_root.is_some(),
            "targeted primary-key locator backfill should persist across reopen"
        );
    }
}

#[test]
fn prepared_row_id_join_uses_deferred_locator_cache() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("prepared-deferred-row-id-join.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE join_users (id INT64 PRIMARY KEY, name TEXT, body TEXT)")
        .expect("create join_users");
    db.execute("CREATE TABLE join_profiles (id INT64 PRIMARY KEY, bio TEXT, body TEXT)")
        .expect("create join_profiles");

    let body = "x".repeat(1024);
    let mut txn = db.transaction().expect("begin txn");
    let users = txn
        .prepare("INSERT INTO join_users (id, name, body) VALUES ($1, $2, $3)")
        .expect("prepare users");
    let profiles = txn
        .prepare("INSERT INTO join_profiles (id, bio, body) VALUES ($1, $2, $3)")
        .expect("prepare profiles");
    for id in 1_i64..=256_i64 {
        users
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("u{id}")),
                    Value::Text(body.clone()),
                ],
            )
            .expect("insert user");
        profiles
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("b{id}")),
                    Value::Text(body.clone()),
                ],
            )
            .expect("insert profile");
    }
    txn.commit().expect("commit rows");

    {
        let runtime = db.inner.engine.read().expect("engine runtime lock");
        for table_name in ["join_users", "join_profiles"] {
            let table = runtime
                .persisted_tables
                .get(table_name)
                .expect("persisted table after commit");
            assert!(
                table.pointer.is_table_paged_manifest(),
                "expected benchmark-shaped table {table_name} to use paged storage"
            );
            assert!(
                runtime.has_deferred_paged_row_locator_cache_for_tests(table_name),
                "expected INT64 primary-key table {table_name} to build a deferred locator cache"
            );
        }
    }

    let prepared = db
        .prepare(
            "SELECT u.name, p.bio \
                 FROM join_users AS u \
                 JOIN join_profiles AS p ON u.id = p.id \
                 WHERE u.id = $1",
        )
        .expect("prepare join lookup");
    assert!(
        prepared.simple_row_id_join_projection.is_some(),
        "expected prepared join lookup to cache the row-id join plan"
    );
    let result = prepared
        .execute(&[Value::Int64(42)])
        .expect("execute prepared join lookup");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("u42".to_string()),
            Value::Text("b42".to_string())
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after prepared join lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected prepared join lookup to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both join tables to remain deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after prepared deferred join lookup, got: {json_after}"
    );
}

#[test]
fn disabled_sync_write_does_not_buffer_runtime_mutations() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("disabled-sync-write.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");

    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create users");
    db.execute("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .expect("insert user");

    let runtime = db.inner.engine.read().expect("runtime read lock");
    assert!(
        !runtime.sync_capture_active(),
        "ordinary local writes should leave sync capture inactive"
    );
    assert!(
        runtime.sync_mutations.is_empty(),
        "ordinary local writes should not build sync mutation JSON"
    );
}

#[test]
fn repeated_autocommit_read_reuses_resident_paged_row_source() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("read-reuse-resident-paged-row-source.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        for i in 0..50 {
            db.execute(&format!(
                "INSERT INTO seeded (id, n, body) VALUES ({i}, {i}, '{large_body}')"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");
    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        let seeded = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted table");
        assert!(
            seeded.pointer.is_table_paged_manifest(),
            "expected seeded table to stay behind paged row storage"
        );
    }
    let statement =
        parse_sql_statement("SELECT n FROM seeded WHERE id = 1").expect("parse point lookup");
    assert!(
        db.load_statement_row_sources_at_latest_snapshot(&statement)
            .expect("load table before read")
    );

    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        assert!(
            !runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("seeded")),
            "table should be materialized before read"
        );
    }

    let result = db
        .execute("SELECT n FROM seeded WHERE id = 1")
        .expect("repeated read");
    assert_eq!(scalar_i64(&result), 1);
    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        assert!(
            !runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("seeded")),
            "hot read should keep row source resident on first execution"
        );
        let residency = db
            .inner
            .read_only_paged_row_source_residency
            .lock()
            .expect("residency lock");
        assert!(
            residency
                .table_touch_generation
                .keys()
                .any(|name| name.eq_ignore_ascii_case("seeded"))
        );
    }

    let result = db
        .execute("SELECT n FROM seeded WHERE id = 2")
        .expect("repeated read");
    assert_eq!(scalar_i64(&result), 2);
    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        assert!(
            !runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("seeded")),
            "repeated hot read should avoid re-deferral"
        );
        let residency = db
            .inner
            .read_only_paged_row_source_residency
            .lock()
            .expect("residency lock");
        assert_eq!(residency.table_touch_generation.len(), 1);
        assert!(
            residency
                .table_touch_generation
                .keys()
                .any(|name| name.eq_ignore_ascii_case("seeded"))
        );
    }
}

