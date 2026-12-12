#[test]
fn composite_hashed_join_without_filter_uses_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (9, 20, "doc-z")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 9, "note-z"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id",
    )
    .expect("parse composite hashed join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };
    let [
        FromItem::Join {
            left,
            right,
            kind,
            constraint,
        },
    ] = select.from.as_slice()
    else {
        panic!("expected join from item");
    };

    let left_dataset = runtime
        .evaluate_from_item(left, &[], &BTreeMap::new())
        .expect("evaluate left input");
    let dataset = runtime
        .try_indexed_equi_join_with_right_table(
            &left_dataset,
            right,
            *kind,
            constraint,
            &BTreeMap::new(),
        )
        .expect("execute composite hashed equi-join")
        .expect("composite hashed join should stay on join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite hashed join result");

    assert_eq!(result.rows.len(), 3);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows[1],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(
        result.rows[2],
        vec![Value::Int64(9), Value::Text("note-z".to_string())]
    );
}

#[test]
fn composite_indexed_join_with_filter_uses_indexed_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_archive_org_doc ON archive(org_id, doc_id)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (3, 20, "doc-c")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 3, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
             WHERE docs.id = 2",
    )
    .expect("parse composite indexed join query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };

    let dataset = runtime
        .try_indexed_join(select, &[], &BTreeMap::new())
        .expect("execute composite indexed join query")
        .expect("composite indexed join query should stay on indexed join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite indexed join query result");

    assert_eq!(
        result.columns,
        vec![
            ColumnBinding::visible(None, "id".to_string()).with_type(ColumnType::Int64),
            ColumnBinding::visible(None, "note".to_string()).with_type(ColumnType::Text),
        ]
    );
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
}

#[test]
fn composite_hashed_join_with_filter_uses_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (3, 20, "doc-c")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 3, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
             WHERE docs.id = 2",
    )
    .expect("parse composite hashed join query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };

    let dataset = runtime
        .try_indexed_join(select, &[], &BTreeMap::new())
        .expect("execute composite hashed join query")
        .expect("composite hashed join query should stay on filtered join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite hashed join query result");

    assert_eq!(
        result.columns,
        vec![
            ColumnBinding::visible(None, "id".to_string()).with_type(ColumnType::Int64),
            ColumnBinding::visible(None, "note".to_string()).with_type(ColumnType::Text),
        ]
    );
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
}

#[test]
fn aggregate_join_query_uses_grouped_evaluation() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64, title TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (1, 'one')");
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (2, 'two')");
    execute_sql(&mut runtime, "INSERT INTO albums VALUES (10, 1, 'first')");
    execute_sql(&mut runtime, "INSERT INTO albums VALUES (20, 2, 'second')");
    execute_sql(&mut runtime, "INSERT INTO songs VALUES (100, 10, 'alpha')");
    execute_sql(&mut runtime, "INSERT INTO songs VALUES (101, 10, 'beta')");
    execute_sql(&mut runtime, "INSERT INTO songs VALUES (200, 20, 'gamma')");

    let statement = parse_sql_statement(
        "SELECT COUNT(*) \
             FROM songs AS s \
             INNER JOIN albums AS a ON s.album_id = a.id \
             WHERE a.artist_id = 1",
    )
    .expect("parse aggregate join query");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute aggregate join query");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
}

#[test]
fn base_table_join_filters_against_join_scope_before_projection() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE shares (id INT64 PRIMARY KEY, user_id INT64, share_unique_id TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO users VALUES (1, 'user-one')");
    execute_sql(&mut runtime, "INSERT INTO users VALUES (2, 'user-two')");
    execute_sql(&mut runtime, "INSERT INTO shares VALUES (10, 1, 'target')");
    execute_sql(&mut runtime, "INSERT INTO shares VALUES (20, 2, 'other')");

    let statement = parse_sql_statement(
        "SELECT s.id, u.name \
             FROM shares AS s \
             INNER JOIN users AS u ON s.user_id = u.id \
             WHERE s.share_unique_id = 'target' \
             LIMIT 1",
    )
    .expect("parse filtered join query");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute filtered join query");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(10), Value::Text("user-one".to_string())]
    );
}

#[test]
fn simple_indexed_left_join_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [(1000, 1, "note-a"), (1001, 2, "note-b")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs LEFT JOIN archive ON docs.id = archive.doc_id \
             ORDER BY docs.id ASC",
    )
    .expect("parse indexed left join without filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed left join without filter")
        .expect("indexed left join without filter should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(result.rows()[2].values(), &[Value::Int64(3), Value::Null]);
}

#[test]
fn simple_indexed_full_join_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    for id in 1..=2 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [(1000, 1, "note-a"), (1001, 99, "orphan")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note, COALESCE(docs.id, archive.doc_id) AS sort_key \
             FROM docs FULL JOIN archive ON docs.id = archive.doc_id \
             ORDER BY sort_key ASC",
    )
    .expect("parse indexed full join without filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed full join without filter")
        .expect("indexed full join without filter should stay on fast path");

    assert_eq!(
        result.columns(),
        &["id".to_string(), "note".to_string(), "sort_key".to_string()]
    );
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("note-a".to_string()),
            Value::Int64(1)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Null, Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[
            Value::Null,
            Value::Text("orphan".to_string()),
            Value::Int64(99)
        ]
    );
}

#[test]
fn legacy_runtime_payload_decode_still_round_trips() {
    let mut runtime = EngineRuntime::empty(7);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT, body TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email, body) VALUES (1, 'a@example.com', 'alphabet soup')",
    );

    let payload = encode_runtime_payload(&runtime).expect("encode legacy runtime payload");
    let decoded = decode_runtime_payload(&payload).expect("decode legacy runtime payload");

    assert_eq!(decoded.catalog.schema_cookie, runtime.catalog.schema_cookie);
    assert_eq!(decoded.tables["docs"], runtime.tables["docs"]);
    assert!(decoded.catalog.indexes.contains_key("docs_email_idx"));
}

#[test]
fn manifest_payload_decode_loads_per_table_rows() {
    let mut runtime = EngineRuntime::empty(9);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email, body) VALUES (1, 'a@example.com', 'alphabet soup')",
    );

    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let table_payload =
        encode_table_payload(runtime.tables["docs"].resident_data()).expect("encode table payload");
    let pointer =
        crate::record::overflow::write_overflow(&mut store, &table_payload, CompressionMode::Auto)
            .expect("write table payload");
    let tail = crate::record::overflow::read_uncompressed_overflow_tail(&store, pointer)
        .expect("read table tail")
        .expect("table tail");
    let mut table_states = runtime.persisted_tables.as_ref().clone();
    table_states.insert(
        "docs".to_string(),
        PersistedTableState {
            pointer,
            checksum: crate::storage::checksum::crc32c_parts(&[table_payload.as_slice()]),
            row_count: runtime.tables["docs"].resident_data().rows.len(),
            tail,
            pk_index_root: None,
        },
    );

    let manifest =
        encode_manifest_payload(&runtime, &table_states).expect("encode manifest payload");
    let decoded = decode_manifest_payload(&store, &manifest).expect("decode manifest payload");

    assert_eq!(decoded.catalog.schema_cookie, runtime.catalog.schema_cookie);
    // Table data is deferred — "docs" should not be in tables yet.
    assert!(decoded.deferred_tables.contains("docs"));
    assert!(!decoded.tables.contains_key("docs"));
    // Schema and persisted state (pointer, checksum) are available immediately.
    assert!(decoded.catalog.tables.contains_key("docs"));
    assert_eq!(
        decoded.persisted_tables["docs"].pointer,
        table_states["docs"].pointer
    );
    assert_eq!(
        decoded.persisted_tables["docs"].checksum,
        table_states["docs"].checksum
    );
}

#[test]
fn multi_chunk_paged_payload_reconstructs_legacy_table_payload() {
    let body = "x".repeat(2048);
    let data = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![
                    Value::Int64(row_id),
                    Value::Text(body.clone()),
                    Value::Int64(row_id * 10),
                ],
            })
            .collect(),
    );

    let encoded_chunks =
        encode_paged_table_chunks(&data, PAGE_SIZE).expect("encode paged table chunks");
    assert!(
        encoded_chunks.len() > 1,
        "expected large table to be split across multiple paged chunks"
    );
    let chunk_payloads = encoded_chunks
        .into_iter()
        .map(|chunk| Arc::new(chunk.payload))
        .collect::<Vec<_>>();

    let chunk_manifest = TablePageManifest::from_chunks(
        chunk_payloads
            .into_iter()
            .map(|payload| TablePageManifestChunk {
                pointer: OverflowPointer {
                    head_page_id: 0,
                    logical_len: 0,
                    flags: 0,
                },
                checksum: 0,
                row_count: 0,
                payload,
                tombstoned_row_ids: Arc::new(BTreeSet::new()),
                overlay_pointer: None,
                overlay_checksum: None,
                overlay_payload: None,
            })
            .collect(),
    )
    .expect("build chunk manifest");

    let reconstructed = encode_legacy_table_payload_from_manifest(&chunk_manifest)
        .expect("reconstruct legacy payload");
    let single_payload = encode_table_payload(&data).expect("encode legacy payload");

    assert_eq!(reconstructed, single_payload);
}

#[test]
fn deferred_row_lookup_reads_compressed_table_payload() {
    let data = TableData::from_rows(
        (1_i64..=4_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text("x".repeat(2048))],
            })
            .collect(),
    );
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let pointer = crate::record::overflow::write_overflow(
        &mut store,
        &payload,
        CompressionMode::AutoMinBytes(1),
    )
    .expect("write compressed table payload");
    assert!(
        pointer.is_compressed(),
        "expected compressed overflow pointer"
    );
    let state = PersistedTableState {
        pointer,
        checksum: crc32c_parts(&[payload.as_slice()]),
        row_count: data.rows.len(),
        ..PersistedTableState::default()
    };

    let row = read_deferred_row_by_id_from_table_payload(&store, state, 3)
        .expect("read deferred row")
        .expect("row should exist");
    assert_eq!(row.row_id, 3);
    assert_eq!(row.values, data.rows[2].values);
    assert!(
        read_deferred_row_by_id_from_table_payload(&store, state, 99)
            .expect("read missing deferred row")
            .is_none()
    );
}

#[test]
fn streaming_int64_pointer_scan_matches_materialized_scan_across_pages() {
    let data = TableData::from_rows(vec![
        StoredRow {
            row_id: 1,
            values: vec![
                Value::Int64(1),
                Value::Text("a".repeat(257)),
                Value::Int64(-8193),
            ],
        },
        StoredRow {
            row_id: 2,
            values: vec![Value::Int64(2), Value::Text("b".repeat(193)), Value::Null],
        },
        StoredRow {
            row_id: 3,
            values: vec![
                Value::Int64(3),
                Value::Text("c".repeat(129)),
                Value::Int64(i64::MAX),
            ],
        },
    ]);
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(64);
    let pointer =
        crate::record::overflow::write_overflow(&mut store, &payload, CompressionMode::Never)
            .expect("write uncompressed payload");
    assert!(
        store.allocated_page_count() > 3,
        "test payload should cross several overflow pages"
    );

    let mut materialized = Vec::new();
    let materialized_count =
        visit_table_payload_int64_column_from_bytes(&payload, 2, None, &mut |row_id, value| {
            materialized.push((row_id, value));
            Ok(())
        })
        .expect("scan materialized payload");
    let mut streamed = Vec::new();
    let streamed_count = visit_table_payload_int64_column_from_pointer(
        &store,
        pointer,
        2,
        None,
        &mut |row_id, value| {
            streamed.push((row_id, value));
            Ok(())
        },
    )
    .expect("stream overflow payload");

    assert_eq!(streamed_count, materialized_count);
    assert_eq!(streamed, materialized);
    assert_eq!(
        streamed,
        vec![(1, Some(-8193)), (2, None), (3, Some(i64::MAX))]
    );
}

#[test]
fn streaming_int64_pointer_scan_preserves_compression_and_tombstone_semantics() {
    let data = TableData::from_rows(
        (1_i64..=4_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![
                    Value::Int64(row_id),
                    Value::Text("compressible".repeat(128)),
                    Value::Int64(row_id * 100),
                ],
            })
            .collect(),
    );
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let pointer = crate::record::overflow::write_overflow(
        &mut store,
        &payload,
        CompressionMode::AutoMinBytes(1),
    )
    .expect("write compressed payload");
    assert!(pointer.is_compressed(), "test payload should compress");

    let tombstones = [2_i64];
    let mut materialized = Vec::new();
    visit_table_payload_int64_column_from_bytes(
        &payload,
        2,
        Some(&tombstones),
        &mut |row_id, value| {
            materialized.push((row_id, value));
            Ok(())
        },
    )
    .expect("scan materialized compressed payload");
    let mut streamed = Vec::new();
    visit_table_payload_int64_column_from_pointer(
        &store,
        pointer,
        2,
        Some(&tombstones),
        &mut |row_id, value| {
            streamed.push((row_id, value));
            Ok(())
        },
    )
    .expect("scan compressed pointer");

    assert_eq!(streamed, materialized);
    assert_eq!(streamed.len(), 3);
    assert!(!streamed.iter().any(|(row_id, _)| *row_id == 2));
}

#[test]
fn streaming_persisted_int64_scan_merges_base_tombstones_and_overlay() {
    let body = "x".repeat(2048);
    let data = TableData::from_rows(
        (1_i64..=96_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![
                    Value::Int64(row_id),
                    Value::Text(body.clone()),
                    Value::Int64(row_id * 10),
                ],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let chunks = encode_paged_table_chunks(&data, PAGE_SIZE).expect("encode paged chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &chunks,
        data.row_count(),
        false,
    )
    .expect("persist paged table");
    let manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read page manifest");
    let mut changes = BTreeMap::new();
    changes.insert(
        1,
        Some(vec![
            Value::Int64(1),
            Value::Text("updated".to_string()),
            Value::Int64(777),
        ]),
    );
    changes.insert(2, None);
    let updated =
        apply_paged_row_changes_to_manifest(&manifest, &changes).expect("apply sparse changes");
    assert!(updated.tombstoned_row_ids.contains(&1));
    assert!(updated.tombstoned_row_ids.contains(&2));
    assert!(
        updated
            .chunks
            .iter()
            .any(|chunk| chunk.overlay_payload.is_some())
    );
    let (updated_state, _) = rewrite_paged_table_from_manifest(&mut store, initial_state, &updated)
        .expect("persist sparse changes");

    let mut streamed = Vec::new();
    let count = visit_persisted_table_int64_column(&store, updated_state, 2, |row_id, value| {
        streamed.push((row_id, value));
        Ok(())
    })
    .expect("stream persisted table");

    assert_eq!(count, 95);
    assert_eq!(streamed.len(), 95);
    assert_eq!(
        streamed.iter().find(|(row_id, _)| *row_id == 1),
        Some(&(1, Some(777)))
    );
    assert!(!streamed.iter().any(|(row_id, _)| *row_id == 2));
    assert_eq!(
        streamed.iter().find(|(row_id, _)| *row_id == 96),
        Some(&(96, Some(960)))
    );
}

#[test]
fn streaming_int64_pointer_scan_rejects_row_and_chain_corruption() {
    let data = TableData::from_rows(vec![StoredRow {
        row_id: 1,
        values: vec![Value::Int64(7)],
    }]);
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(64);
    let pointer =
        crate::record::overflow::write_overflow(&mut store, &payload, CompressionMode::Never)
            .expect("write exact payload");

    let declared_too_long = OverflowPointer {
        logical_len: pointer.logical_len + 1,
        ..pointer
    };
    visit_table_payload_int64_column_from_pointer(
        &store,
        declared_too_long,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("short overflow chain should be rejected");

    let mut payload_with_extra_byte = payload.clone();
    payload_with_extra_byte.push(0);
    let physical_too_long = crate::record::overflow::write_overflow(
        &mut store,
        &payload_with_extra_byte,
        CompressionMode::Never,
    )
    .expect("write overlong physical payload");
    let declared_without_extra = OverflowPointer {
        logical_len: u32::try_from(payload.len()).expect("payload length"),
        ..physical_too_long
    };
    visit_table_payload_int64_column_from_pointer(
        &store,
        declared_without_extra,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("overlong overflow chain should be rejected");

    let row_len_offset = TABLE_PAYLOAD_MAGIC.len() + 4 + 8;
    let mut truncated_row = payload.clone();
    truncated_row[row_len_offset..row_len_offset + 4].copy_from_slice(&1_u32.to_le_bytes());
    let truncated_row_pointer =
        crate::record::overflow::write_overflow(&mut store, &truncated_row, CompressionMode::Never)
            .expect("write truncated row declaration");
    visit_table_payload_int64_column_from_pointer(
        &store,
        truncated_row_pointer,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("row-local truncation should be rejected");

    visit_table_payload_int64_column_from_pointer(&store, pointer, 1, None, &mut |_, _| Ok(()))
        .expect_err("column index beyond the encoded field count should be rejected");

    let mut trailing_int_payload = payload.clone();
    let row_body_offset = row_len_offset + 4;
    assert_eq!(trailing_int_payload[row_body_offset], 1, "one field");
    assert_eq!(trailing_int_payload[row_body_offset + 1], 1, "INT64 tag");
    trailing_int_payload[row_body_offset + 2] = 2;
    let trailing_pointer = crate::record::overflow::write_overflow(
        &mut store,
        &trailing_int_payload,
        CompressionMode::Never,
    )
    .expect("write trailing INT64 payload");
    visit_table_payload_int64_column_from_pointer(
        &store,
        trailing_pointer,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("INT64 payload trailing bytes should be rejected");

    let mut internally_tombstoned = payload;
    let raw_len = u32::from_le_bytes(
        internally_tombstoned[row_len_offset..row_len_offset + 4]
            .try_into()
            .expect("row length bytes"),
    );
    internally_tombstoned[row_len_offset..row_len_offset + 4]
        .copy_from_slice(&(raw_len | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG).to_le_bytes());
    let tombstoned_pointer = crate::record::overflow::write_overflow(
        &mut store,
        &internally_tombstoned,
        CompressionMode::Never,
    )
    .expect("write internally tombstoned payload");
    let mut visited = Vec::new();
    let count = visit_table_payload_int64_column_from_pointer(
        &store,
        tombstoned_pointer,
        0,
        None,
        &mut |row_id, value| {
            visited.push((row_id, value));
            Ok(())
        },
    )
    .expect("skip internal tombstone");
    assert_eq!(count, 0);
    assert!(visited.is_empty());

    let mut zero_progress_store = InMemoryPageStore::new(64);
    let zero_progress_page = zero_progress_store
        .allocate_page()
        .expect("allocate malicious overflow page");
    let mut zero_progress_bytes = vec![0_u8; 64];
    zero_progress_bytes[..4].copy_from_slice(&zero_progress_page.to_le_bytes());
    zero_progress_store
        .write_page(zero_progress_page, &zero_progress_bytes)
        .expect("write malicious zero-progress page");
    visit_table_payload_int64_column_from_pointer(
        &zero_progress_store,
        OverflowPointer {
            head_page_id: zero_progress_page,
            logical_len: 12,
            flags: 0,
        },
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("zero-length self-looping overflow chunk should be rejected");
}

#[test]
fn persist_paged_table_writes_multi_chunk_manifest() {
    let body = "x".repeat(2048);
    let data = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);

    let encoded_chunks =
        encode_paged_table_chunks(&data, PAGE_SIZE).expect("encode paged table chunks");
    let state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &encoded_chunks,
        data.rows.len(),
        false,
    )
    .expect("persist paged table");
    assert!(state.pointer.is_table_paged_manifest());
    assert_eq!(state.row_count, data.rows.len());

    let manifest_payload =
        crate::record::overflow::read_overflow(&store, state.pointer).expect("read manifest");
    let persisted_manifest =
        decode_paged_table_manifest_payload(&manifest_payload).expect("decode paged manifest");
    assert!(
        persisted_manifest.chunks.len() > 1,
        "expected persisted paged table to span multiple chunks"
    );

    let decoded_manifest =
        read_table_page_manifest_from_state(&store, state).expect("read paged table manifest");
    assert_eq!(decoded_manifest.row_count(), data.rows.len());
    let last_row = decoded_manifest
        .row_by_id(96)
        .expect("read row by id")
        .expect("row should exist");
    assert_eq!(
        last_row.values(),
        &[Value::Int64(95), Value::Text(body.clone())]
    );
}

#[test]
fn append_paged_table_chunks_preserves_existing_chunk_pointers() {
    let body = "x".repeat(2048);
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial = TableData::from_rows(
        (0_i64..48_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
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
    let initial_chunk_pointers = initial_manifest
        .chunks
        .iter()
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();

    let appended_rows = (48_i64..96_i64)
        .map(|row_id| StoredRow {
            row_id: row_id + 1,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let appended_chunks = encode_paged_table_chunks_from_rows(&appended_rows, PAGE_SIZE)
        .expect("encode appended chunks");
    let appended_state = append_paged_table_chunks(&mut store, initial_state, &appended_chunks, 96, false)
        .expect("append paged chunks");
    let appended_manifest_payload =
        crate::record::overflow::read_overflow(&store, appended_state.pointer)
            .expect("read appended manifest");
    let appended_manifest = decode_paged_table_manifest_payload(&appended_manifest_payload)
        .expect("decode appended manifest");

    assert!(
        appended_manifest.chunks.len() > initial_chunk_pointers.len(),
        "expected append path to add new chunk entries"
    );
    assert_eq!(
        appended_manifest.chunks[..initial_chunk_pointers.len()]
            .iter()
            .map(|chunk| chunk.pointer)
            .collect::<Vec<_>>(),
        initial_chunk_pointers,
        "append path should preserve existing paged chunk pointers"
    );
}

#[test]
fn append_only_paged_manifest_rewrite_preserves_untouched_chunk_pointers() {
    let body = "x".repeat(2048);
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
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
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let untouched_pointers = initial_manifest
        .chunks
        .iter()
        .take(initial_manifest.chunks.len() - 1)
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();

    let mut page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read manifest");
    for row_id in 96_i64..144_i64 {
        page_manifest
            .append_row(
                &StoredRow {
                    row_id: row_id + 1,
                    values: vec![Value::Int64(row_id), Value::Text(body.clone())],
                },
                PAGE_SIZE,
            )
            .expect("append row to paged manifest");
    }

    let (appended_state, persisted_chunks) =
        try_append_only_paged_table_from_manifest(&mut store, initial_state, &page_manifest)
            .expect("append-only paged manifest rewrite")
            .expect("append-only path should handle tail rewrite and new chunks");
    let appended_manifest_payload =
        crate::record::overflow::read_overflow(&store, appended_state.pointer)
            .expect("read appended manifest");
    let appended_manifest = decode_paged_table_manifest_payload(&appended_manifest_payload)
        .expect("decode appended manifest");
    let appended_page_manifest =
        read_table_page_manifest_from_state(&store, appended_state).expect("read appended");
    let preserved_untouched = appended_manifest
        .chunks
        .iter()
        .take(untouched_pointers.len())
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();
    let last_row = appended_page_manifest
        .row_by_id(144)
        .expect("read last row")
        .expect("last row should exist");

    assert_eq!(appended_state.row_count, 144);
    assert_eq!(persisted_chunks.len(), appended_manifest.chunks.len());
    assert_eq!(
        preserved_untouched, untouched_pointers,
        "append-only manifest rewrite should preserve chunks before the previous tail"
    );
    assert_eq!(
        last_row.values(),
        &[Value::Int64(143), Value::Text(body.clone())]
    );
}

#[test]
fn rewrite_paged_table_from_resident_preserves_untouched_chunk_pointers() {
    let body = "x".repeat(2048);
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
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
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let initial_untouched_pointers = initial_manifest
        .chunks
        .iter()
        .skip(1)
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();

    let mut updated = initial.clone();
    updated
        .replace_value(5, 0, Value::Int64(500))
        .expect("replace integer value");
    updated
        .replace_value(5, 1, Value::Text("y".repeat(2600)))
        .expect("replace text value");
    updated.remove_row(6);

    let rewritten_state =
        rewrite_paged_table_from_resident(&mut store, initial_state, &updated, PAGE_SIZE)
            .expect("rewrite paged table from resident rows");
    let rewritten_manifest_payload =
        crate::record::overflow::read_overflow(&store, rewritten_state.pointer)
            .expect("read rewritten manifest");
    let rewritten_manifest = decode_paged_table_manifest_payload(&rewritten_manifest_payload)
        .expect("decode rewritten manifest");
    let preserved_untouched = rewritten_manifest
        .chunks
        .iter()
        .filter_map(|chunk| {
            initial_untouched_pointers
                .contains(&chunk.pointer)
                .then_some(chunk.pointer)
        })
        .collect::<Vec<_>>();

    assert_eq!(rewritten_state.row_count, updated.rows.len());
    assert_eq!(
        preserved_untouched, initial_untouched_pointers,
        "unchanged paged chunks should retain their original pointers in order"
    );
}

#[test]
fn sparse_paged_row_changes_do_not_decode_untouched_chunks() {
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
        "expected multiple chunks to isolate sparse update"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("changed row chunk");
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
    let mut row_changes = BTreeMap::new();
    row_changes.insert(
        1,
        Some(vec![Value::Int64(1), Value::Text("updated".to_string())]),
    );

    let updated =
        apply_paged_row_changes_to_manifest(&corrupted_manifest, &row_changes).expect("update");
    let row = updated
        .row_by_id(1)
        .expect("lookup updated row")
        .expect("updated row");
    assert_eq!(row.values()[1], Value::Text("updated".to_string()));
    assert!(Arc::ptr_eq(
        &updated.chunks[corrupt_chunk].payload,
        &corrupted_manifest.chunks[corrupt_chunk].payload
    ));
}

#[test]
fn contiguous_paged_rows_use_compact_dense_directory_and_deferred_cache() {
    let body = "x".repeat(2048);
    let rows = (10_i64..=105_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(manifest.chunks.len() > 2, "expected multiple chunks");
    assert!(manifest.rows.is_dense());
    assert_eq!(std::mem::size_of::<super::RowLocatorV1>(), 8);
    assert!(
        manifest.rows.approximate_heap_bytes()
            <= rows.len() * 8 + manifest.chunks.len() * std::mem::size_of::<usize>(),
        "dense directory should use one eight-byte locator per row plus chunk ends"
    );
    assert_eq!(manifest.row_ids_in_range(8, 12), vec![10, 11, 12]);
    assert_eq!(manifest.row_ids_in_range(103, 110), vec![103, 104, 105]);
    for row_id in [10_i64, 58, 105] {
        let row = manifest
            .row_by_id(row_id)
            .expect("lookup row")
            .expect("row should exist");
        assert_eq!(row.row_id(), row_id);
        assert_eq!(row.values()[0], Value::Int64(row_id));
    }
    let full_row = manifest
        .full_query_row_by_id(58)
        .expect("decode full query row")
        .expect("full query row should exist");
    assert_eq!(full_row.values(), rows[48].values.as_slice());
    assert!(manifest.row_by_id(9).expect("lookup miss").is_none());
    assert!(manifest.row_by_id(106).expect("lookup miss").is_none());
    assert!(
        manifest
            .full_query_row_by_id(106)
            .expect("full query row miss")
            .is_none()
    );

    let state = PersistedTableState {
        pointer: OverflowPointer {
            head_page_id: 42,
            logical_len: 128,
            flags: 0,
        },
        checksum: 77,
        row_count: rows.len(),
        ..PersistedTableState::default()
    };
    let cache = super::build_deferred_paged_row_locator_cache(state, &manifest.chunks)
        .expect("build deferred cache");
    assert!(cache.locators.is_dense());
    assert_eq!(cache.locators.sparse_len(), 0);
    assert_eq!(cache.min_row_id(), Some(10));
    for row_id in [10_i64, 58, 105] {
        let cached = cache.locators.get(row_id).expect("cached locator");
        let (_, entry) = manifest
            .rows
            .entry_for_row_id(row_id)
            .expect("lookup directory")
            .expect("directory entry");
        assert_eq!(cached.locator, entry.locator);
        assert_eq!(
            cached.checksum,
            manifest.chunks[entry.chunk_index as usize].checksum
        );
    }
    assert!(cache.locators.get(9).is_none());
    assert!(cache.locators.get(106).is_none());
    assert!(cache.matches_state(state));
    assert!(!cache.matches_state(PersistedTableState {
        checksum: state.checksum.wrapping_add(1),
        ..state
    }));
}

#[test]
fn dense_paged_row_directory_grows_locators_amortized() {
    let mut directory = super::DensePagedRowDirectory::empty(1).expect("empty dense directory");
    let locator = super::RowLocatorV1 {
        byte_offset: 12,
        byte_len: 7,
    };
    let row_count = 16_385_usize;
    let mut capacity_growths = 0_usize;
    let mut previous_capacity = directory.locators.capacity();

    for offset in 0..row_count {
        assert!(
            directory
                .try_append(offset as i64 + 1, 0, false, locator)
                .expect("append dense locator")
        );
        if directory.locators.capacity() != previous_capacity {
            capacity_growths += 1;
            previous_capacity = directory.locators.capacity();
        }
    }
    assert_eq!(directory.locators.len(), row_count);
    assert!(
        capacity_growths <= usize::BITS as usize,
        "amortized growth should require logarithmically many allocations"
    );
    assert!(directory.locators.capacity() < row_count.saturating_mul(2));
    assert_eq!(
        directory
            .entry_at(row_count - 1)
            .expect("lookup appended locator")
            .expect("appended directory entry")
            .row_id,
        row_count as i64
    );
}

#[test]
fn prepared_paged_append_consumes_one_plan_without_replanning() {
    let mut manifest = TablePageManifest::from_rows(
        &[StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1), Value::Text("one".to_string())],
        }],
        PAGE_SIZE,
    )
    .expect("build manifest");
    let appended = StoredRow {
        row_id: 2,
        values: vec![Value::Int64(2), Value::Text("two".to_string())],
    };
    let mut encoded_values = Vec::new();

    super::reset_paged_row_append_plan_count();
    let prepared = manifest
        .try_prepare_append_row_with_scratch(&appended, PAGE_SIZE, &mut encoded_values)
        .expect("prepare append");
    assert_eq!(super::paged_row_append_plan_count(), 1);
    manifest
        .append_prepared_row_with_scratch(&appended, PAGE_SIZE, &encoded_values, prepared)
        .expect("consume prepared append");

    assert_eq!(super::paged_row_append_plan_count(), 1);
    assert_eq!(
        manifest
            .row_by_id(2)
            .expect("read appended row")
            .expect("appended row")
            .values(),
        appended.values.as_slice()
    );
}

#[test]
fn paged_manifest_heap_estimate_includes_overlay_and_chunk_metadata() {
    let rows = (1_i64..=8_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text("base".repeat(32))],
        })
        .collect::<Vec<_>>();
    let mut manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks.reserve(3);
    let mut overlay_payload = Vec::with_capacity(1024 * 1024 + 257);
    overlay_payload.extend_from_slice(b"overlay");
    chunks[0].overlay_payload = Some(Arc::new(overlay_payload));
    chunks[0].tombstoned_row_ids = Arc::new(BTreeSet::from([2_i64, 4_i64]));
    manifest.chunks = Arc::new(chunks);
    manifest.tombstoned_row_ids = Arc::new(BTreeSet::from([2_i64, 4_i64]));

    let expected_bytes = manifest
        .chunks
        .capacity()
        .saturating_mul(std::mem::size_of::<TablePageManifestChunk>())
        .saturating_add(manifest.chunks.iter().fold(0usize, |bytes, chunk| {
            bytes
                .saturating_add(chunk.payload.capacity())
                .saturating_add(
                    chunk
                        .overlay_payload
                        .as_ref()
                        .map_or(0, |payload| payload.capacity()),
                )
                .saturating_add(
                    chunk
                        .tombstoned_row_ids
                        .len()
                        .saturating_mul(std::mem::size_of::<i64>()),
                )
        }))
        .saturating_add(
            manifest
                .tombstoned_row_ids
                .len()
                .saturating_mul(std::mem::size_of::<i64>()),
        )
        .saturating_add(manifest.rows.approximate_heap_bytes());

    assert_eq!(manifest.approximate_heap_bytes(), expected_bytes);
    assert!(manifest.approximate_heap_bytes() >= 1024 * 1024);
}

#[test]
fn paged_row_locator_bounds_fail_as_corruption_without_panicking() {
    let error = TablePageManifest::row_bytes_from_locator(
        &[0_u8; 16],
        super::RowLocatorV1 {
            byte_offset: u32::MAX,
            byte_len: u32::MAX,
        },
    )
    .expect_err("oversized locator should fail");
    assert!(matches!(error, crate::DbError::Corruption { .. }));
}

#[test]
fn gapped_and_out_of_order_paged_rows_use_sparse_directories() {
    for row_ids in [vec![10_i64, 11, 13], vec![10_i64, 12, 11]] {
        let rows = row_ids
            .iter()
            .map(|row_id| StoredRow {
                row_id: *row_id,
                values: vec![Value::Int64(*row_id)],
            })
            .collect::<Vec<_>>();
        let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
        assert!(!manifest.rows.is_dense());
        for row_id in row_ids {
            assert!(
                manifest
                    .row_by_id(row_id)
                    .expect("lookup sparse row")
                    .is_some()
            );
        }
        let cache = super::build_deferred_paged_row_locator_cache(
            PersistedTableState::default(),
            &manifest.chunks,
        )
        .expect("build sparse deferred cache");
        assert!(!cache.locators.is_dense());
        assert_eq!(cache.locators.sparse_len(), rows.len());
    }
}

#[test]
fn paged_update_and_delete_fall_back_to_sparse_directories_and_locators() {
    let rows = (1_i64..=12_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(format!("row-{row_id}"))],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(manifest.rows.is_dense());

    let mut changes = BTreeMap::new();
    changes.insert(
        6,
        Some(vec![Value::Int64(6), Value::Text("updated".to_string())]),
    );
    let mut updated = apply_paged_row_changes_to_manifest(&manifest, &changes).expect("update");
    assert!(!updated.rows.is_dense());
    assert_eq!(
        updated
            .row_by_id(6)
            .expect("lookup updated row")
            .expect("updated row")
            .values()[1],
        Value::Text("updated".to_string())
    );
    for (chunk_index, chunk) in Arc::make_mut(&mut updated.chunks).iter_mut().enumerate() {
        chunk.pointer = OverflowPointer {
            head_page_id: 100 + u32::try_from(chunk_index).expect("chunk index"),
            logical_len: u32::try_from(chunk.payload.len()).expect("base payload length"),
            flags: 0,
        };
        if let Some(overlay_payload) = &chunk.overlay_payload {
            chunk.overlay_pointer = Some(OverflowPointer {
                head_page_id: 200 + u32::try_from(chunk_index).expect("chunk index"),
                logical_len: u32::try_from(overlay_payload.len()).expect("overlay payload length"),
                flags: 0,
            });
            chunk.overlay_checksum = Some(crc32c_parts(&[overlay_payload.as_slice()]));
        }
    }
    let update_cache = super::build_deferred_paged_row_locator_cache(
        PersistedTableState::default(),
        &updated.chunks,
    )
    .expect("build update cache");
    assert!(!update_cache.locators.is_dense());
    assert_eq!(update_cache.locators.sparse_len(), rows.len());
    let updated_locator = update_cache.locators.get(6).expect("updated locator");
    assert!(updated.chunks.iter().any(|chunk| {
        chunk.overlay_pointer == Some(updated_locator.pointer)
            && chunk.overlay_checksum == Some(updated_locator.checksum)
    }));

    let deleted_ids = [6_i64].into_iter().collect::<BTreeSet<_>>();
    let deleted = apply_paged_row_deletions_to_manifest(&manifest, &deleted_ids).expect("delete");
    assert!(!deleted.rows.is_dense());
    assert!(deleted.row_by_id(6).expect("lookup deleted row").is_none());
    let delete_cache = super::build_deferred_paged_row_locator_cache(
        PersistedTableState::default(),
        &deleted.chunks,
    )
    .expect("build delete cache");
    assert!(!delete_cache.locators.is_dense());
    assert_eq!(delete_cache.locators.sparse_len(), rows.len() - 1);
    assert!(delete_cache.locators.get(6).is_none());
}

#[test]
fn sparse_paged_row_update_does_not_decode_changed_base_chunk() {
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
        "expected multiple chunks to isolate sparse update"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("changed row chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[changed_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let mut row_changes = BTreeMap::new();
    row_changes.insert(
        1,
        Some(vec![Value::Int64(1), Value::Text("updated".to_string())]),
    );

    let updated =
        apply_paged_row_changes_to_manifest(&corrupted_manifest, &row_changes).expect("update");
    let row = updated
        .row_by_id(1)
        .expect("lookup updated row")
        .expect("updated row");
    assert_eq!(row.values()[1], Value::Text("updated".to_string()));
    assert!(
        updated.chunks[changed_chunk]
            .tombstoned_row_ids
            .contains(&1)
    );
    assert!(updated.chunks[changed_chunk].overlay_payload.is_some());
}

#[test]
fn sparse_paged_row_deletions_do_not_decode_untouched_chunks() {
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
    let deleted_row_ids = [1_i64].into_iter().collect::<BTreeSet<_>>();

    let updated = apply_paged_row_deletions_to_manifest(&corrupted_manifest, &deleted_row_ids)
        .expect("delete");
    assert!(updated.row_by_id(1).expect("lookup deleted row").is_none());
    assert!(Arc::ptr_eq(
        &updated.chunks[corrupt_chunk].payload,
        &corrupted_manifest.chunks[corrupt_chunk].payload
    ));
}

