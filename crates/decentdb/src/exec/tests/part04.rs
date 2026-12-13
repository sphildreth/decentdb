#[test]
fn sparse_paged_row_multi_deletions_do_not_decode_untouched_chunks() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse delete"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("deleted row chunk");
    let corrupt_chunk = (0..manifest.chunks.len())
        .find(|index| *index != changed_chunk)
        .expect("untouched chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[corrupt_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let deleted_row_ids = [1_i64, 2_i64, 3_i64].into_iter().collect::<BTreeSet<_>>();

    let updated = apply_paged_row_deletions_to_manifest(&corrupted_manifest, &deleted_row_ids)
        .expect("delete");
    for row_id in &deleted_row_ids {
        assert!(
            updated
                .row_by_id(*row_id)
                .expect("lookup deleted row")
                .is_none()
        );
    }
    assert_eq!(
        updated.row_count(),
        manifest.row_count() - deleted_row_ids.len()
    );
    assert!(Arc::ptr_eq(
        &updated.chunks[corrupt_chunk].payload,
        &corrupted_manifest.chunks[corrupt_chunk].payload
    ));
}

#[test]
fn sparse_paged_row_deletions_do_not_decode_changed_base_chunk() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse delete"
    );

    let deleted_row_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("deleted row chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[deleted_row_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let deleted_row_ids = [1_i64].into_iter().collect::<BTreeSet<_>>();

    let updated = apply_paged_row_deletions_to_manifest(&corrupted_manifest, &deleted_row_ids)
        .expect("delete");
    assert!(updated.row_by_id(1).expect("lookup deleted row").is_none());
    assert_eq!(
        updated.chunks[deleted_row_chunk].row_count,
        manifest.chunks[deleted_row_chunk].row_count - 1
    );
    assert!(Arc::ptr_eq(
        &updated.chunks[deleted_row_chunk].payload,
        &corrupted_manifest.chunks[deleted_row_chunk].payload
    ));
}

#[test]
fn rewrite_paged_manifest_update_reuses_changed_base_chunk_pointer() {
    let body = "x".repeat(2048);
    let initial = TableData::from_rows(
        (1_i64..=96_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
        false,
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    let page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read page manifest");
    let changed_chunk_index = page_manifest
        .chunk_index_for_row_id(6)
        .expect("changed row chunk");
    let changed_chunk_pointer = initial_manifest.chunks[changed_chunk_index].pointer;

    let mut row_changes = BTreeMap::new();
    row_changes.insert(
        6,
        Some(vec![Value::Int64(6), Value::Text("updated".to_string())]),
    );
    let updated_manifest =
        apply_paged_row_changes_to_manifest(&page_manifest, &row_changes).expect("update row");
    let (updated_state, persisted_chunks) =
        rewrite_paged_table_from_manifest(&mut store, initial_state, &updated_manifest)
            .expect("rewrite paged table from manifest");
    let updated_manifest_payload =
        crate::record::overflow::read_overflow(&store, updated_state.pointer)
            .expect("read updated manifest");
    let updated_persisted = decode_paged_table_manifest_payload(&updated_manifest_payload)
        .expect("decode updated manifest");
    let updated_page_manifest =
        TablePageManifest::from_chunks(persisted_chunks).expect("read persisted chunks");
    let row = updated_page_manifest
        .row_by_id(6)
        .expect("read updated row")
        .expect("updated row should exist");

    assert_eq!(
        updated_persisted.chunks[changed_chunk_index].pointer, changed_chunk_pointer,
        "overlay update should preserve the changed chunk base payload pointer"
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .tombstoned_row_ids
            .contains(&6)
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .overlay_pointer
            .is_some()
    );
    assert_eq!(
        row.values(),
        &[Value::Int64(6), Value::Text("updated".to_string())]
    );
}

#[test]
fn rewrite_paged_manifest_delete_reuses_changed_base_chunk_pointer() {
    let body = "x".repeat(2048);
    let initial = TableData::from_rows(
        (1_i64..=96_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
        false,
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    let page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read page manifest");
    let changed_chunk_index = page_manifest
        .chunk_index_for_row_id(6)
        .expect("deleted row chunk");
    let changed_chunk_pointer = initial_manifest.chunks[changed_chunk_index].pointer;
    let deleted_row_ids = [6_i64].into_iter().collect::<BTreeSet<_>>();

    let updated_manifest = apply_paged_row_deletions_to_manifest(&page_manifest, &deleted_row_ids)
        .expect("delete row");
    let (updated_state, persisted_chunks) =
        rewrite_paged_table_from_manifest(&mut store, initial_state, &updated_manifest)
            .expect("rewrite paged table from manifest");
    let updated_manifest_payload =
        crate::record::overflow::read_overflow(&store, updated_state.pointer)
            .expect("read updated manifest");
    let updated_persisted = decode_paged_table_manifest_payload(&updated_manifest_payload)
        .expect("decode updated manifest");
    let updated_page_manifest =
        TablePageManifest::from_chunks(persisted_chunks).expect("read persisted chunks");

    assert_eq!(
        updated_persisted.chunks[changed_chunk_index].pointer, changed_chunk_pointer,
        "delete should preserve the changed chunk base payload pointer"
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .tombstoned_row_ids
            .contains(&6)
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .overlay_pointer
            .is_none()
    );
    assert_eq!(updated_page_manifest.row_count(), 95);
    assert!(
        updated_page_manifest
            .row_by_id(6)
            .expect("read deleted row")
            .is_none()
    );
}

#[test]
fn persist_to_db_resident_paged_row_updates_preserves_untouched_chunk_pointers() {
    let body = "x".repeat(2048);
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=96_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, '{}')",
            body
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    let initial_state = runtime.persisted_tables["docs"];
    let store = DbTxnPageStore { db: &db };
    db.begin_write().expect("begin write transaction");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read manifest payload");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode manifest payload");
    let initial_page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let changed_chunk_index = initial_page_manifest
        .rows
        .entry_at(5)
        .expect("read initial page entry")
        .expect("initial page entry")
        .chunk_index as usize;
    let untouched_pointers = initial_manifest
        .chunks
        .iter()
        .enumerate()
        .filter_map(|(index, chunk)| (index != changed_chunk_index).then_some(chunk.pointer))
        .collect::<Vec<_>>();

    let updated_body = "y".repeat(2600);
    let statement = parse_sql_statement(&format!(
        "UPDATE docs SET body = '{}' WHERE id = 6",
        updated_body
    ))
    .expect("parse update");
    let crate::sql::ast::Statement::Update(update) = statement else {
        panic!("expected update statement");
    };
    let prepared = runtime
        .prepare_simple_update(&update)
        .expect("prepare update")
        .expect("expected prepared update");
    runtime
        .execute_prepared_simple_update(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared update");
    assert_eq!(
        runtime
            .paged_mutations
            .get("docs")
            .map(|m| m.updated_rows.len()),
        Some(1)
    );

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    let rewritten_state = runtime.persisted_tables["docs"];
    db.begin_write().expect("begin write transaction");
    let rewritten_manifest_payload =
        crate::record::overflow::read_overflow(&store, rewritten_state.pointer)
            .expect("read manifest payload");
    let rewritten_manifest = decode_paged_table_manifest_payload(&rewritten_manifest_payload)
        .expect("decode manifest payload");
    let rewritten_page_manifest =
        read_table_page_manifest_from_state(&store, rewritten_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    let preserved_untouched = rewritten_manifest
        .chunks
        .iter()
        .filter_map(|chunk| {
            untouched_pointers
                .contains(&chunk.pointer)
                .then_some(chunk.pointer)
        })
        .collect::<Vec<_>>();
    let updated_row = rewritten_page_manifest
        .row_by_id(6)
        .expect("read updated row")
        .expect("row should exist");

    assert_eq!(
        preserved_untouched, untouched_pointers,
        "persisted paged row updates should preserve untouched chunk pointers"
    );
    assert_eq!(
        updated_row.values(),
        &[Value::Int64(6), Value::Text(updated_body)]
    );
}

#[test]
fn persist_to_db_paged_row_delete_succeeds_after_materialized_snapshot() {
    let body = "x".repeat(2048);
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=96_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, '{}')",
            body
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    let initial_state = runtime.persisted_tables["docs"];
    let store = DbTxnPageStore { db: &db };
    db.begin_write().expect("begin write transaction");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read manifest payload");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode manifest payload");
    let initial_page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let changed_chunk_index = initial_page_manifest
        .rows
        .entry_at(5)
        .expect("read initial page entry")
        .expect("initial page entry")
        .chunk_index as usize;
    let untouched_pointers = initial_manifest
        .chunks
        .iter()
        .enumerate()
        .filter_map(|(index, chunk)| (index != changed_chunk_index).then_some(chunk.pointer))
        .collect::<Vec<_>>();

    let statement = parse_sql_statement("DELETE FROM docs WHERE id = 6").expect("parse delete");
    let crate::sql::ast::Statement::Delete(delete) = statement else {
        panic!("expected delete statement");
    };
    let prepared = runtime
        .prepare_simple_delete(&delete)
        .expect("prepare delete")
        .expect("expected prepared delete");
    runtime
        .execute_prepared_simple_delete(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared delete");

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    let rewritten_state = runtime.persisted_tables["docs"];
    db.begin_write().expect("begin write transaction");
    let rewritten_manifest_payload =
        crate::record::overflow::read_overflow(&store, rewritten_state.pointer)
            .expect("read manifest payload");
    let rewritten_manifest = decode_paged_table_manifest_payload(&rewritten_manifest_payload)
        .expect("decode manifest payload");
    let rewritten_page_manifest =
        read_table_page_manifest_from_state(&store, rewritten_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    let preserved_untouched = rewritten_manifest
        .chunks
        .iter()
        .filter_map(|chunk| {
            untouched_pointers
                .contains(&chunk.pointer)
                .then_some(chunk.pointer)
        })
        .collect::<Vec<_>>();

    assert_eq!(
        preserved_untouched, untouched_pointers,
        "materialized snapshot delete should preserve untouched chunk pointers"
    );
    assert_eq!(rewritten_page_manifest.row_count(), 95);
    assert!(
        rewritten_page_manifest
            .row_by_id(6)
            .expect("read deleted row")
            .is_none()
    );
}

#[test]
fn prepared_simple_update_multiple_assignments_updates_indexed_queries() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (
            id INT64 PRIMARY KEY,
            project_id INT64,
            status TEXT,
            title TEXT,
            updated_at INT64
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_status ON issues (status)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_project_status ON issues (project_id, status)",
    );

    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status, title, updated_at) VALUES (1, 10, 'open', 'issue-1', 100)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status, title, updated_at) VALUES (2, 10, 'closed', 'issue-2', 200)",
    );

    let statement =
        parse_sql_statement("UPDATE issues SET status = $1, updated_at = $2 WHERE id = $3")
            .expect("parse update");
    let crate::sql::ast::Statement::Update(update) = &statement else {
        panic!("expected update");
    };
    let prepared = runtime
        .prepare_simple_update(update)
        .expect("prepare update")
        .expect("expected prepared update");
    runtime
        .execute_prepared_simple_update(
            &prepared,
            &[
                Value::Text("resolved".to_string()),
                Value::Int64(300),
                Value::Int64(1),
            ],
            PAGE_SIZE,
        )
        .expect("execute prepared update");

    let statement = parse_sql_statement(
        "SELECT id, status FROM issues WHERE project_id = $1 AND status = $2 ORDER BY id",
    )
    .expect("parse indexed query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_simple_indexed_projection_query(
            query,
            &[Value::Int64(10), Value::Text("resolved".to_string())],
        )
        .expect("execute indexed projection")
        .expect("query should remain on indexed projection path");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![vec![Value::Int64(1), Value::Text("resolved".to_string())]]
    );

    let statement =
        parse_sql_statement("SELECT id, status FROM issues WHERE status = $1 ORDER BY id")
            .expect("parse status-only query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let old_status = runtime
        .try_execute_simple_indexed_projection_query(query, &[Value::Text("open".to_string())])
        .expect("execute old-status query")
        .expect("old status query should remain on indexed projection path");
    assert!(old_status.rows().is_empty());
}

#[test]
fn persist_to_db_single_payload_update_succeeds_after_cached_payload_miss() {
    let config = DbConfig {
        paged_row_storage: false,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=8_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, 'x')"
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    runtime.cache_payload_remove("docs");
    assert!(runtime.cached_payload("docs").is_none());

    let statement =
        parse_sql_statement("UPDATE docs SET body = 'updated' WHERE id = 4").expect("parse update");
    let crate::sql::ast::Statement::Update(update) = statement else {
        panic!("expected update");
    };
    let prepared = runtime
        .prepare_simple_update(&update)
        .expect("prepare update")
        .expect("expected prepared update");
    runtime
        .execute_prepared_simple_update(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared update");

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    assert!(runtime.cached_payload("docs").is_some());

    let updated = db
        .execute("SELECT body FROM docs WHERE id = 4")
        .expect("select updated row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned();
    assert_eq!(updated, Some(Value::Text("updated".to_string())));

    let untouched = db
        .execute("SELECT body FROM docs WHERE id = 3")
        .expect("select untouched row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned();
    assert_eq!(untouched, Some(Value::Text("x".to_string())));

    let mut reloaded_runtime = db.debug_engine_snapshot().expect("reload snapshot runtime");
    assert!(reloaded_runtime.cached_payload("docs").is_none());

    let reload_statement = parse_sql_statement("UPDATE docs SET body = 'again' WHERE id = 5")
        .expect("parse second update");
    let crate::sql::ast::Statement::Update(reload_update) = reload_statement else {
        panic!("expected update");
    };
    let reload_prepared = reloaded_runtime
        .prepare_simple_update(&reload_update)
        .expect("prepare second update")
        .expect("expected prepared second update");
    reloaded_runtime
        .execute_prepared_simple_update(&reload_prepared, &[], PAGE_SIZE)
        .expect("execute second update");

    db.begin_write().expect("begin write for second update");
    reloaded_runtime
        .persist_to_db(&db)
        .expect("persist second update");
    db.commit().expect("commit second write txn");

    let second = db
        .execute("SELECT body FROM docs WHERE id = 5")
        .expect("select second updated row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned();
    assert_eq!(second, Some(Value::Text("again".to_string())));
}

#[test]
fn persist_to_db_single_payload_delete_succeeds_after_cached_payload_miss() {
    let config = DbConfig {
        paged_row_storage: false,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=8_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, 'x')"
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    runtime.cache_payload_remove("docs");
    assert!(runtime.cached_payload("docs").is_none());

    let statement = parse_sql_statement("DELETE FROM docs WHERE id = 4").expect("parse delete");
    let crate::sql::ast::Statement::Delete(delete) = statement else {
        panic!("expected delete");
    };
    let prepared = runtime
        .prepare_simple_delete(&delete)
        .expect("prepare delete")
        .expect("expected prepared delete");
    runtime
        .execute_prepared_simple_delete(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared delete");

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    assert!(runtime.cached_payload("docs").is_some());
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM docs")
            .expect("count rows")
            .rows()
            .first()
            .and_then(|row| row.values().first())
            .cloned(),
        Some(Value::Int64(7))
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM docs WHERE id = 4")
            .expect("count deleted row")
            .rows()
            .first()
            .and_then(|row| row.values().first())
            .cloned(),
        Some(Value::Int64(0))
    );
}

#[test]
fn index_include_columns_round_trip_manifest_and_legacy_payloads() {
    let mut runtime = EngineRuntime::empty(13);
    execute_sql(
        &mut runtime,
        "CREATE TABLE cover_idx (id INT64 PRIMARY KEY, k TEXT, payload TEXT, flag BOOL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX cover_idx_k ON cover_idx (k) INCLUDE (payload, flag)",
    );

    let legacy = encode_runtime_payload(&runtime).expect("encode legacy runtime payload");
    let legacy_decoded = decode_runtime_payload(&legacy).expect("decode legacy runtime payload");
    assert_eq!(
        legacy_decoded.catalog.indexes["cover_idx_k"].include_columns,
        vec!["payload".to_string(), "flag".to_string()]
    );

    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest =
        encode_manifest_payload(&runtime, &runtime.persisted_tables).expect("encode manifest");
    let manifest_decoded =
        decode_manifest_payload(&store, &manifest).expect("decode manifest payload");
    assert_eq!(
        manifest_decoded.catalog.indexes["cover_idx_k"].include_columns,
        vec!["payload".to_string(), "flag".to_string()]
    );
}

#[test]
fn manifest_decode_without_index_include_section_defaults_to_empty_include_columns() {
    let mut runtime = EngineRuntime::empty(14);
    execute_sql(
        &mut runtime,
        "CREATE TABLE cover_legacy (id INT64 PRIMARY KEY, k TEXT, payload TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX cover_legacy_idx ON cover_legacy (k) INCLUDE (payload)",
    );
    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest =
        encode_manifest_payload(&runtime, &runtime.persisted_tables).expect("encode manifest");
    let legacy_manifest =
        drop_index_include_columns_section(&manifest).expect("drop include section");
    let decoded =
        decode_manifest_payload(&store, &legacy_manifest).expect("decode legacy manifest");
    assert!(
        decoded.catalog.indexes["cover_legacy_idx"]
            .include_columns
            .is_empty()
    );
}

#[test]
fn schema_entries_round_trip_manifest_and_legacy_payloads() {
    let mut runtime = EngineRuntime::empty(15);
    execute_sql(&mut runtime, "CREATE SCHEMA app");
    execute_sql(&mut runtime, "CREATE SCHEMA IF NOT EXISTS analytics");

    let legacy = encode_runtime_payload(&runtime).expect("encode legacy runtime payload");
    let legacy_decoded = decode_runtime_payload(&legacy).expect("decode legacy runtime payload");
    assert!(legacy_decoded.catalog.schemas.contains_key("app"));
    assert!(legacy_decoded.catalog.schemas.contains_key("analytics"));

    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest =
        encode_manifest_payload(&runtime, &runtime.persisted_tables).expect("encode manifest");
    let manifest_decoded =
        decode_manifest_payload(&store, &manifest).expect("decode manifest payload");
    assert!(manifest_decoded.catalog.schemas.contains_key("app"));
    assert!(manifest_decoded.catalog.schemas.contains_key("analytics"));
}

#[test]
fn manifest_template_patch_updates_next_row_id() {
    let mut runtime = EngineRuntime::empty(10);
    execute_sql(&mut runtime, "CREATE TABLE docs (id INT64 PRIMARY KEY)");
    runtime
        .catalog_mut()
        .tables
        .get_mut("docs")
        .expect("table should exist")
        .next_row_id = 42;
    let store = InMemoryPageStore::new(PAGE_SIZE);

    let first_payload = runtime
        .manifest_payload()
        .expect("build first manifest payload")
        .to_vec();
    let first = decode_manifest_payload(&store, &first_payload).expect("decode first payload");
    assert_eq!(first.catalog.tables["docs"].next_row_id, 42);

    runtime
        .catalog_mut()
        .tables
        .get_mut("docs")
        .expect("table should exist")
        .next_row_id = 99;
    let second_payload = runtime
        .manifest_payload()
        .expect("build second manifest payload")
        .to_vec();
    let second = decode_manifest_payload(&store, &second_payload).expect("decode second payload");
    assert_eq!(second.catalog.tables["docs"].next_row_id, 99);
}

#[test]
fn non_correlated_in_subquery_does_not_capture_outer_scope() {
    let mut runtime = EngineRuntime::empty(11);
    execute_sql(
        &mut runtime,
        "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, grp INT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 1)",
    );

    let statement = parse_sql_statement(
        "SELECT COUNT(*) FROM t WHERE grp IN (SELECT grp FROM t WHERE name = 'a')",
    )
    .expect("parse SQL");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute SQL");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
}

#[test]
fn correlated_exists_uses_outer_table_name_when_inner_table_is_aliased() {
    let mut runtime = EngineRuntime::empty(12);
    execute_sql(
        &mut runtime,
        "CREATE TABLE del_artists (Id INT64 PRIMARY KEY, LibraryId INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE del_contributors (Id INT64 PRIMARY KEY, ArtistId INT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO del_artists VALUES (1, 10), (2, 20)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO del_contributors VALUES (1, 1), (2, 2)",
    );

    let delete = parse_sql_statement(
        "DELETE FROM del_contributors WHERE EXISTS (\
             SELECT 1 FROM del_contributors AS c \
             INNER JOIN del_artists AS a ON c.ArtistId = a.Id \
             WHERE a.LibraryId = $1 AND del_contributors.Id = c.Id)",
    )
    .expect("parse delete");
    let result = runtime
        .execute_statement(&delete, &[Value::Int64(10)], PAGE_SIZE)
        .expect("execute delete");
    assert_eq!(result.affected_rows(), 1);

    let count = parse_sql_statement("SELECT COUNT(*) FROM del_contributors").expect("parse count");
    let result = runtime
        .execute_statement(&count, &[], PAGE_SIZE)
        .expect("execute count");
    assert_eq!(result.rows()[0].values(), &[Value::Int64(1)]);
}

#[test]
fn simple_count_star_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(16);
    execute_sql(
        &mut runtime,
        "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    );

    let statement = parse_sql_statement("SELECT COUNT(*) FROM t").expect("parse count");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute count");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
}

#[test]
fn engine_runtime_clone_is_shallow_when_unmutated() {
    let mut runtime = EngineRuntime::empty(17);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE people (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_name_idx ON docs (name)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, name) VALUES (1, 'alpha')",
    );
    execute_sql(
        &mut runtime,
        "CREATE TEMP TABLE temp_docs (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO temp_docs (id, name) VALUES (1, 'temp')",
    );

    let cloned = runtime.clone();

    assert!(Arc::ptr_eq(&runtime.catalog, &cloned.catalog));
    assert!(Arc::ptr_eq(&runtime.tables, &cloned.tables));
    assert!(Arc::ptr_eq(
        &runtime.temp_table_data,
        &cloned.temp_table_data
    ));
    assert!(Arc::ptr_eq(&runtime.indexes, &cloned.indexes));
    assert_eq!(Arc::strong_count(&runtime.catalog), 2);
    assert_eq!(Arc::strong_count(&runtime.tables), 2);
    assert_eq!(Arc::strong_count(&runtime.temp_table_data), 2);
    assert_eq!(Arc::strong_count(&runtime.indexes), 2);
}

#[test]
fn engine_runtime_cow_isolates_mutations() {
    let mut runtime = EngineRuntime::empty(18);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TEMP TABLE temp_docs (id INT64 PRIMARY KEY, name TEXT)",
    );

    let mut cloned = runtime.clone();
    execute_sql(&mut cloned, "CREATE INDEX docs_name_idx ON docs (name)");
    execute_sql(
        &mut cloned,
        "INSERT INTO docs (id, name) VALUES (1, 'alpha')",
    );
    execute_sql(
        &mut cloned,
        "INSERT INTO temp_docs (id, name) VALUES (1, 'temp')",
    );

    assert!(!Arc::ptr_eq(&runtime.catalog, &cloned.catalog));
    assert!(!Arc::ptr_eq(&runtime.tables, &cloned.tables));
    assert!(!Arc::ptr_eq(
        &runtime.temp_table_data,
        &cloned.temp_table_data
    ));
    assert!(!Arc::ptr_eq(&runtime.indexes, &cloned.indexes));
    assert!(!runtime.catalog.indexes.contains_key("docs_name_idx"));
    assert!(cloned.catalog.indexes.contains_key("docs_name_idx"));
    assert!(
        runtime
            .table_data("docs")
            .expect("original table data")
            .rows
            .is_empty()
    );
    assert_eq!(
        cloned
            .table_data("docs")
            .expect("cloned table data")
            .rows
            .len(),
        1
    );
    assert!(
        runtime
            .temp_table_data("temp_docs")
            .expect("original temp table data")
            .rows
            .is_empty()
    );
    assert_eq!(
        cloned
            .temp_table_data("temp_docs")
            .expect("cloned temp table data")
            .rows
            .len(),
        1
    );

    drop(cloned);

    assert_eq!(Arc::strong_count(&runtime.catalog), 1);
    assert_eq!(Arc::strong_count(&runtime.tables), 1);
    assert_eq!(Arc::strong_count(&runtime.temp_table_data), 1);
    assert_eq!(Arc::strong_count(&runtime.indexes), 1);
}

#[test]
fn engine_runtime_autocommit_select_does_not_grow_strong_counts_unboundedly() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, name TEXT)")
        .expect("create table");
    db.execute("INSERT INTO docs (id, name) VALUES (1, 'alpha')")
        .expect("insert row 1");
    db.execute("INSERT INTO docs (id, name) VALUES (2, 'beta')")
        .expect("insert row 2");
    db.execute("INSERT INTO docs (id, name) VALUES (3, 'gamma')")
        .expect("insert row 3");

    for _ in 0..100 {
        let result = db
            .execute("SELECT COUNT(*) FROM docs")
            .expect("execute autocommit select");
        assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
    }

    let snapshot = db.debug_engine_snapshot().expect("snapshot runtime");
    assert!(Arc::strong_count(&snapshot.catalog) <= 2);
    assert!(Arc::strong_count(&snapshot.tables) <= 2);
    assert!(Arc::strong_count(&snapshot.indexes) <= 2);
}

#[test]
fn cached_payloads_evicts_at_capacity() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(4);
    let mut runtime = EngineRuntime::from_config(20, &config);

    for key in ["a", "b", "c", "d", "e"] {
        runtime.cache_payload_insert(key.to_string(), Arc::new(vec![key.as_bytes()[0]]));
    }

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    assert_eq!(cache.len(), 4);
    assert!(!cache.contains_key("a"));
    assert!(cache.contains_key("e"));
}

#[test]
fn cached_payloads_lru_promotes_on_access() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(4);
    let mut runtime = EngineRuntime::from_config(21, &config);

    for key in ["a", "b", "c", "d"] {
        runtime.cache_payload_insert(key.to_string(), Arc::new(vec![key.as_bytes()[0]]));
    }
    assert!(runtime.cached_payload("a").is_some());

    runtime.cache_payload_insert("e".to_string(), Arc::new(vec![b'e']));

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    assert!(cache.contains_key("a"));
    assert!(!cache.contains_key("b"));
    assert!(cache.contains_key("e"));
}

#[test]
fn heap_bytes_cached_counter_accurate() {
    let data = TableData::from_rows(vec![
        StoredRow {
            row_id: 1,
            values: vec![
                Value::Int64(1),
                Value::Text("alpha".repeat(32)),
                Value::Blob(vec![0xAA; 128]),
            ],
        },
        StoredRow {
            row_id: 2,
            values: vec![Value::Text("beta".repeat(16)), Value::Bool(true)],
        },
    ]);

    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
    assert!(data.approximate_heap_bytes() > data.rows.len() * std::mem::size_of::<StoredRow>());
}

#[test]
fn heap_bytes_updates_on_mutation() {
    let mut data = TableData::default();
    assert_eq!(data.approximate_heap_bytes(), 0);

    data.push_row(StoredRow {
        row_id: 1,
        values: vec![Value::Int64(1), Value::Text("short".to_string())],
    });
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
    let after_insert = data.approximate_heap_bytes();

    data.replace_value(0, 1, Value::Text("long".repeat(128)))
        .expect("replace text value");
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
    assert!(data.approximate_heap_bytes() > after_insert);

    data.replace_row_values(0, vec![Value::Int64(1), Value::Blob(vec![0xBB; 256])])
        .expect("replace row values");
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());

    data.push_row(StoredRow {
        row_id: 2,
        values: vec![Value::Text("keep".repeat(32))],
    });
    data.retain_rows(|row| row.row_id == 2);
    assert_eq!(data.rows.len(), 1);
    assert_eq!(data.rows[0].row_id, 2);
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());

    let removed = data.remove_row(0);
    assert_eq!(removed.row_id, 2);
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
}

#[test]
fn payload_cache_touch_is_o1() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(512);
    let mut runtime = EngineRuntime::from_config(22, &config);

    for idx in 0..512 {
        let key = format!("k{idx:03}");
        runtime.cache_payload_insert(key, Arc::new(vec![idx as u8]));
    }

    let before: Vec<(String, u64)> = {
        let cache = runtime
            .payload_cache
            .lock()
            .expect("payload cache lock should not be poisoned");
        (0..512)
            .map(|idx| {
                let key = format!("k{idx:03}");
                let touch_gen = cache
                    .last_touch_gen(&key)
                    .expect("inserted cache key should have a touch generation");
                (key, touch_gen)
            })
            .collect()
    };

    assert!(runtime.cached_payload("k000").is_some());

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    for (key, touch_gen) in &before {
        let after_touch_gen = cache
            .last_touch_gen(key)
            .expect("cache key should remain present");
        if key == "k000" {
            assert_ne!(after_touch_gen, *touch_gen);
        } else {
            assert_eq!(after_touch_gen, *touch_gen);
        }
    }
}

#[test]
fn payload_cache_eviction_is_lru() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(512);
    let mut runtime = EngineRuntime::from_config(23, &config);

    for idx in 0..512 {
        let key = format!("k{idx:03}");
        runtime.cache_payload_insert(key, Arc::new(vec![idx as u8]));
    }
    assert!(runtime.cached_payload("k000").is_some());

    runtime.cache_payload_insert("k512".to_string(), Arc::new(vec![0xFF]));

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    assert_eq!(cache.len(), 512);
    assert!(cache.contains_key("k000"));
    assert!(!cache.contains_key("k001"));
    assert!(cache.contains_key("k512"));
}

#[test]
fn transaction_clone_is_cheap() {
    let mut runtime = EngineRuntime::empty(24);
    for idx in 0..1_000 {
        let table_name = format!("t{idx}");
        runtime
            .persisted_tables_mut()
            .insert(table_name.clone(), PersistedTableState::default());
        runtime.deferred_tables_mut().insert(table_name.clone());
        runtime.dirty_tables_mut().insert(table_name);
    }
    runtime.cache_payload_insert("payload".to_string(), Arc::new(vec![0xAA; 4096]));

    let cloned = runtime.clone();

    assert!(Arc::ptr_eq(
        &runtime.persisted_tables,
        &cloned.persisted_tables
    ));
    assert!(Arc::ptr_eq(
        &runtime.deferred_tables,
        &cloned.deferred_tables
    ));
    assert!(Arc::ptr_eq(&runtime.dirty_tables, &cloned.dirty_tables));
    assert!(Arc::ptr_eq(&runtime.payload_cache, &cloned.payload_cache));
    assert_eq!(Arc::strong_count(&runtime.persisted_tables), 2);
    assert_eq!(Arc::strong_count(&runtime.deferred_tables), 2);
    assert_eq!(Arc::strong_count(&runtime.dirty_tables), 2);

    runtime
        .persisted_tables_mut()
        .insert("new_table".to_string(), PersistedTableState::default());
    assert!(!Arc::ptr_eq(
        &runtime.persisted_tables,
        &cloned.persisted_tables
    ));
    assert!(!cloned.persisted_tables.contains_key("new_table"));
}

#[test]
fn cte_alias_shares_row_storage() {
    let runtime = EngineRuntime::empty(19);
    let original = Dataset::with_rows(
        vec![ColumnBinding::visible(
            Some("cte".to_string()),
            "id".to_string(),
        )],
        (0..1000).map(|id| vec![Value::Int64(id)]).collect(),
    );
    let mut ctes = BTreeMap::new();
    ctes.insert("cte".to_string(), original.clone());

    let aliased = runtime
        .evaluate_from_item_in_scope(
            &FromItem::Table {
                name: "cte".to_string(),
                alias: Some("alias_cte".to_string()),
            },
            &[],
            &ctes,
            &Dataset::empty(),
            &[],
        )
        .expect("resolve aliased cte");

    assert!(Arc::ptr_eq(&original.rows, &aliased.rows));
    assert_eq!(aliased.columns[0].table.as_deref(), Some("alias_cte"));
    assert_eq!(Arc::strong_count(&original.rows), 3);
}

#[test]
fn analyze_collects_table_and_index_stats() {
    let mut runtime = EngineRuntime::empty(12);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (1, 'a@example.com')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (2, 'a@example.com')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (3, 'b@example.com')",
    );

    execute_sql(&mut runtime, "ANALYZE docs");

    assert_eq!(
        runtime.catalog.table_stats.get("docs"),
        Some(&crate::catalog::TableStats { row_count: 3 })
    );
    assert_eq!(
        runtime.catalog.index_stats.get("docs_email_idx"),
        Some(&crate::catalog::IndexStats {
            entry_count: 3,
            distinct_key_count: 2,
        })
    );
}

#[test]
fn manifest_round_trip_preserves_analyze_stats() {
    let mut runtime = EngineRuntime::empty(13);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (1, 'a@example.com')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (2, 'b@example.com')",
    );
    execute_sql(&mut runtime, "ANALYZE");

    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest = encode_manifest_payload(&runtime, &runtime.persisted_tables)
        .expect("encode manifest payload");
    let decoded = decode_manifest_payload(&store, &manifest).expect("decode manifest payload");

    assert_eq!(
        decoded.catalog.table_stats.get("docs"),
        Some(&crate::catalog::TableStats { row_count: 2 })
    );
    assert_eq!(
        decoded.catalog.index_stats.get("docs_email_idx"),
        Some(&crate::catalog::IndexStats {
            entry_count: 2,
            distinct_key_count: 2,
        })
    );
}

fn execute_sql(runtime: &mut EngineRuntime, sql: &str) {
    let statement = parse_sql_statement(sql).expect("parse SQL");
    runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute SQL");
}

fn execute_query(runtime: &mut EngineRuntime, sql: &str, params: &[Value]) -> QueryResult {
    let statement = parse_sql_statement(sql).expect("parse query");
    runtime
        .execute_statement(&statement, params, PAGE_SIZE)
        .expect("execute query")
}

fn indexed_join_grouped_count_runtime(child_counts: &[i64]) -> EngineRuntime {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE parents (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE children (id INT64 PRIMARY KEY, parent_id INT64 NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_children_parent ON children (parent_id)",
    );

    let mut child_id = 1_i64;
    for (index, child_count) in child_counts.iter().copied().enumerate() {
        let parent_id = i64::try_from(index + 1).expect("test parent id fits INT64");
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO parents VALUES ({parent_id}, 'parent_{parent_id}')"),
        );
        for _ in 0..child_count {
            execute_sql(
                &mut runtime,
                &format!("INSERT INTO children VALUES ({child_id}, {parent_id})"),
            );
            child_id += 1;
        }
    }
    runtime
}

fn indexed_join_grouped_count_fast_and_generic(
    runtime: &EngineRuntime,
    sql: &str,
    expected_scalar_top_n_limit: Option<usize>,
) -> QueryResult {
    let statement = parse_sql_statement(sql).expect("parse grouped count SQL");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected grouped count query");
    };

    let plan = runtime
        .analyze_indexed_join_grouped_count_query(query, &[])
        .expect("analyze indexed grouped count")
        .expect("query should match indexed grouped count path");
    assert_eq!(
        plan.scalar_count_top_n_limit(),
        expected_scalar_top_n_limit,
        "unexpected scalar count top-N gate for {sql}"
    );

    let generic = super::dataset_to_result(
        runtime
            .evaluate_query(query, &[], &BTreeMap::new())
            .expect("generic grouped count executor"),
    );
    let fast = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("indexed grouped count execution")
        .expect("query should use indexed grouped count path");

    assert_eq!(
        fast.columns(),
        generic.columns(),
        "column mismatch for {sql}"
    );
    assert_eq!(
        fast.rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        generic
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        "row mismatch for {sql}"
    );
    fast
}

fn paged_row_source(rows: Vec<StoredRow>) -> TableRowSource {
    let payload = encode_table_payload(&TableData::from_rows(rows.clone()))
        .expect("encode paged test payload");
    let manifest =
        TablePageManifest::from_payload(Arc::new(payload)).expect("build paged test manifest");
    TableRowSource::Paged(Arc::new(manifest))
}

#[test]
fn general_grouped_group_concat_from_source() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE items (id INT64 PRIMARY KEY, cat TEXT, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO items (id, cat, name) VALUES (1, 'a', 'alpha')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO items (id, cat, name) VALUES (2, 'a', 'aplomb')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO items (id, cat, name) VALUES (3, 'b', 'bravo')",
    );

    let statement = parse_sql_statement(
        "SELECT cat, GROUP_CONCAT(name) AS names FROM items GROUP BY cat ORDER BY cat",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle GROUP_CONCAT");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("a".to_string()),
            Value::Text("alpha,aplomb".to_string())
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Text("b".to_string()),
            Value::Text("bravo".to_string())
        ]
    );
}

#[test]
fn general_grouped_having_with_order_by() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE sales (id INT64 PRIMARY KEY, region TEXT, amount INT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (1, 'east', 10)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (2, 'east', 20)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (3, 'west', 5)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (4, 'north', 15)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (5, 'north', 15)",
    );

    let statement = parse_sql_statement(
        "SELECT region, SUM(amount) AS total FROM sales GROUP BY region \
             HAVING SUM(amount) > 20 ORDER BY total DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle HAVING + ORDER BY");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("east".to_string()), Value::Int64(30)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("north".to_string()), Value::Int64(30)]
    );
}

#[test]
fn general_grouped_order_by_qualified_projected_column_uses_projection_value() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE director_stats (person_id INT64 PRIMARY KEY, films INT64, avg_rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO director_stats (person_id, films, avg_rating) VALUES \
             (1, 2, 6.0), (2, 2, 9.5), (3, 3, 8.0)",
    );

    let statement = parse_sql_statement(
        "SELECT d.person_id, d.films, d.avg_rating \
             FROM director_stats d \
             GROUP BY d.person_id, d.films, d.avg_rating \
             ORDER BY d.avg_rating DESC \
             LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle qualified ORDER BY projection");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(2), Value::Float64(9.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(3), Value::Int64(3), Value::Float64(8.0)]
    );
}

#[test]
fn grouped_cte_order_by_qualified_projected_column_uses_projection_value() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE director_stats (person_id INT64 PRIMARY KEY, films INT64, avg_rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO director_stats (person_id, films, avg_rating) VALUES \
             (1, 2, 6.0), (2, 2, 9.5), (3, 3, 8.0)",
    );

    let statement = parse_sql_statement(
        "WITH top_dirs AS ( \
             SELECT person_id, films, avg_rating FROM director_stats \
         ) \
         SELECT d.person_id, d.films, d.avg_rating \
         FROM top_dirs d \
         GROUP BY d.person_id, d.films, d.avg_rating \
         ORDER BY d.avg_rating DESC \
         LIMIT 2",
    )
    .expect("parse");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(2), Value::Float64(9.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(3), Value::Int64(3), Value::Float64(8.0)]
    );
}

#[test]
fn general_grouped_mixed_aggregates() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE metrics (id INT64 PRIMARY KEY, grp TEXT, val INT64)",
    );
    for (id, grp, val) in [(1, "x", 10), (2, "x", 20), (3, "x", 30), (4, "y", 5)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO metrics (id, grp, val) VALUES ({id}, '{grp}', {val})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) AS cnt, AVG(val) AS avg_val, MIN(val) AS mn, MAX(val) AS mx \
             FROM metrics GROUP BY grp ORDER BY grp",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle mixed aggregates");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("x".to_string()),
            Value::Int64(3),
            Value::Float64(20.0),
            Value::Int64(10),
            Value::Int64(30),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Text("y".to_string()),
            Value::Int64(1),
            Value::Float64(5.0),
            Value::Int64(5),
            Value::Int64(5),
        ]
    );
}


fn runtime_index_arc(db: &Db, name: &str) -> Arc<RuntimeIndex> {
    db.debug_engine_snapshot()
        .expect("engine snapshot")
        .indexes
        .get(name)
        .cloned()
        .unwrap_or_else(|| panic!("missing runtime index {name}"))
}

#[test]
fn view_and_trigger_ddl_do_not_rebuild_unrelated_runtime_indexes() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create a");
    db.execute("CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT, w INT64)")
        .expect("create b");
    db.execute("CREATE INDEX a_v_idx ON a(v)")
        .expect("index a");
    db.execute("CREATE INDEX b_v_idx ON b(v)")
        .expect("index b.v");
    db.execute("CREATE INDEX b_w_idx ON b(w)")
        .expect("index b.w");
    db.execute("INSERT INTO a VALUES (1, 'one'), (2, 'two')")
        .expect("seed a");
    db.execute("INSERT INTO b VALUES (1, 'one', 10), (2, 'two', 20)")
        .expect("seed b");

    let a_idx = runtime_index_arc(&db, "a_v_idx");
    let b_v_idx = runtime_index_arc(&db, "b_v_idx");
    let b_w_idx = runtime_index_arc(&db, "b_w_idx");
    let epoch_before = db
        .debug_engine_snapshot()
        .expect("snapshot")
        .index_state_epoch;

    db.execute("CREATE VIEW a_view AS SELECT id, v FROM a")
        .expect("create view");
    db.execute(
        "CREATE TRIGGER a_trg AFTER INSERT ON a FOR EACH ROW \
         EXECUTE FUNCTION decentdb_exec_sql('UPDATE b SET w = w')",
    )
    .expect("create trigger");
    db.execute("ALTER VIEW a_view RENAME TO a_view_2")
        .expect("rename view");
    db.execute("DROP VIEW a_view_2").expect("drop view");
    db.execute("DROP TRIGGER a_trg ON a").expect("drop trigger");

    assert!(
        Arc::ptr_eq(&a_idx, &runtime_index_arc(&db, "a_v_idx")),
        "CREATE VIEW / TRIGGER / DROP VIEW / DROP TRIGGER must not rebuild a_v_idx"
    );
    assert!(
        Arc::ptr_eq(&b_v_idx, &runtime_index_arc(&db, "b_v_idx")),
        "view/trigger DDL must not rebuild b_v_idx"
    );
    assert!(
        Arc::ptr_eq(&b_w_idx, &runtime_index_arc(&db, "b_w_idx")),
        "view/trigger DDL must not rebuild b_w_idx"
    );
    assert_eq!(
        epoch_before,
        db.debug_engine_snapshot()
            .expect("snapshot")
            .index_state_epoch,
        "view/trigger DDL must not invalidate compiled index state"
    );
}

#[test]
fn drop_table_and_drop_index_remove_only_affected_runtime_indexes() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT, w INT64)")
        .expect("create a");
    db.execute("CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create b");
    db.execute("CREATE INDEX a_v_idx ON a(v)")
        .expect("index a.v");
    db.execute("CREATE INDEX a_w_idx ON a(w)")
        .expect("index a.w");
    db.execute("CREATE INDEX b_v_idx ON b(v)")
        .expect("index b.v");
    db.execute("INSERT INTO a VALUES (1, 'one', 10), (2, 'two', 20)")
        .expect("seed a");
    db.execute("INSERT INTO b VALUES (1, 'one')")
        .expect("seed b");

    let a_w_idx = runtime_index_arc(&db, "a_w_idx");
    let b_v_idx = runtime_index_arc(&db, "b_v_idx");
    let epoch_before = db
        .debug_engine_snapshot()
        .expect("snapshot")
        .index_state_epoch;

    db.execute("DROP INDEX a_v_idx").expect("drop index");
    let after_drop_index = db.debug_engine_snapshot().expect("snapshot");
    assert!(!after_drop_index.catalog.indexes.contains_key("a_v_idx"));
    assert!(!after_drop_index.indexes.contains_key("a_v_idx"));
    assert!(
        Arc::ptr_eq(&a_w_idx, &runtime_index_arc(&db, "a_w_idx")),
        "DROP INDEX must not rebuild an unrelated index on the same table"
    );
    assert!(
        Arc::ptr_eq(&b_v_idx, &runtime_index_arc(&db, "b_v_idx")),
        "DROP INDEX must not rebuild an index on another table"
    );
    assert_ne!(
        epoch_before,
        after_drop_index.index_state_epoch,
        "DROP INDEX must invalidate compiled index state"
    );

    db.execute("DROP TABLE b").expect("drop table");
    let after_drop_table = db.debug_engine_snapshot().expect("snapshot");
    assert!(!after_drop_table.catalog.tables.contains_key("b"));
    assert!(!after_drop_table.indexes.contains_key("b_v_idx"));
    assert!(
        Arc::ptr_eq(&a_w_idx, &runtime_index_arc(&db, "a_w_idx")),
        "DROP TABLE must not rebuild indexes on unrelated tables"
    );
    assert!(
        db.execute("SELECT id FROM a WHERE w = 20")
            .expect("indexed select after drops")
            .rows()
            .len()
            == 1,
        "unrelated index must remain usable"
    );
}

#[test]
fn catalog_only_ddl_after_reopen_keeps_deferred_tables_deferred() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("ddl-deferred.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create a");
        db.execute("CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create b");
        db.execute("CREATE INDEX a_v_idx ON a(v)")
            .expect("index a");
        db.execute("INSERT INTO a VALUES (1, 'one'), (2, 'two')")
            .expect("seed a");
        db.execute("INSERT INTO b VALUES (1, 'one')")
            .expect("seed b");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open(&path, DbConfig::default()).expect("reopen");
    let deferred_before = db
        .debug_engine_snapshot()
        .expect("snapshot")
        .deferred_tables
        .clone();
    assert!(
        deferred_before.iter().any(|name| name.eq_ignore_ascii_case("a")),
        "reopened paged table a should be deferred: {deferred_before:?}"
    );

    db.execute("CREATE VIEW a_view AS SELECT id, v FROM a")
        .expect("create view");
    db.execute(
        "CREATE TRIGGER a_trg AFTER INSERT ON a FOR EACH ROW \
         EXECUTE FUNCTION decentdb_exec_sql('UPDATE b SET v = v')",
    )
    .expect("create trigger");
    db.execute("DROP INDEX a_v_idx").expect("drop index");
    db.execute("DROP TABLE b").expect("drop table");

    let deferred_after = db
        .debug_engine_snapshot()
        .expect("snapshot")
        .deferred_tables
        .clone();
    assert!(
        deferred_after.iter().any(|name| name.eq_ignore_ascii_case("a")),
        "catalog-only DDL must not materialize table a: {deferred_after:?}"
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM a")
            .expect("count a")
            .rows()[0]
            .values(),
        &[Value::Int64(2)]
    );
    db.execute("DROP VIEW a_view").expect("drop view");
    db.execute("DROP TRIGGER a_trg ON a").expect("drop trigger");

    // Wildcard projections still take the execution-fallback path so their
    // column names resolve correctly; that path may materialize row sources.
    db.execute("CREATE VIEW a_star AS SELECT * FROM a")
        .expect("create wildcard view");
    let star = db.execute("SELECT * FROM a_star").expect("query wildcard view");
    assert_eq!(star.columns(), &["id".to_string(), "v".to_string()]);
    assert_eq!(star.rows().len(), 2);
    db.execute("DROP VIEW a_star").expect("drop wildcard view");

    drop(db);
    let reopened = Db::open(&path, DbConfig::default()).expect("reopen after DDL");
    assert_eq!(
        reopened
            .execute("SELECT COUNT(*) FROM a")
            .expect("count a after reopen")
            .rows()[0]
            .values(),
        &[Value::Int64(2)]
    );
    assert!(
        reopened
            .execute("SELECT COUNT(*) FROM b")
            .expect_err("b was dropped")
            .to_string()
            .contains("unknown table")
    );
}

#[test]
fn sparse_rows_reinsert_over_tombstone_iterates_all_visible_rows() {
    use super::{RowLocatorV1, SparsePagedRows, TablePageEntry};

    let base = |row_id: i64, byte_offset: u32| TablePageEntry {
        row_id,
        chunk_index: 0,
        is_overlay: false,
        locator: RowLocatorV1 {
            byte_offset,
            byte_len: 8,
        },
    };
    let mut rows = SparsePagedRows::from_sorted(vec![base(1, 0), base(2, 16)]);
    rows.pending.insert(
        1,
        TablePageEntry {
            row_id: 1,
            chunk_index: 0,
            is_overlay: true,
            locator: RowLocatorV1 {
                byte_offset: 0,
                byte_len: 9,
            },
        },
    );
    rows.deleted.insert(1);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.entry_at(0).map(|entry| entry.row_id), Some(1));
    assert_eq!(rows.entry_at(1).map(|entry| entry.row_id), Some(2));
    let visible: Vec<i64> = rows.iter().map(|entry| entry.row_id).collect();
    assert_eq!(visible, vec![1, 2]);
}
