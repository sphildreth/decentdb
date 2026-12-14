#[test]
fn metadata_inspection_keeps_deferred_paged_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("metadata-inspection-keeps-deferred-paged-tables-unloaded.ddb");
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
    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed table to stay deferred at open, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to stay deferred at open, got: {json_open}"
    );

    let tables = db.list_tables().expect("list tables");
    let seeded = tables
        .iter()
        .find(|table| table.name == "seeded")
        .expect("seeded table metadata");
    assert_eq!(seeded.row_count, 96);

    let described = db.describe_table("seeded").expect("describe seeded");
    assert_eq!(described.row_count, 96);

    let snapshot = db.get_schema_snapshot().expect("schema snapshot");
    let seeded_snapshot = snapshot
        .tables
        .iter()
        .find(|table| table.name == "seeded")
        .expect("seeded table in snapshot");
    assert_eq!(seeded_snapshot.row_count, 96);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after metadata");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected metadata inspection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected metadata inspection to keep paged-backed table deferred, got: {json_after}"
    );
}

#[test]
fn single_index_admin_paths_keep_deferred_paged_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("single-index-admin-paths-keep-deferred-paged-tables-unloaded.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, doc_id INTEGER, note TEXT)")
            .expect("create archive");
        db.execute("CREATE INDEX idx_docs_n ON docs(n)")
            .expect("create docs index");
        let large_body = "x".repeat(2048);
        let large_note = "y".repeat(1024);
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
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i),
                        Value::Text(large_note.clone()),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit rows");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed tables to stay deferred at open, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected both paged-backed tables deferred at open, got: {json_open}"
    );

    let verification = db.verify_index("idx_docs_n").expect("verify index");
    assert!(verification.valid);
    assert_eq!(verification.expected_entries, 96);
    assert_eq!(verification.actual_entries, 96);

    let json_after_verify = db.inspect_storage_state_json().expect("json after verify");
    assert!(
        json_after_verify.contains("\"loaded_table_count\":0"),
        "expected verify_index to avoid live materialization, got: {json_after_verify}"
    );
    assert!(
        json_after_verify.contains("\"deferred_table_count\":2"),
        "expected verify_index to keep both paged-backed tables deferred, got: {json_after_verify}"
    );

    db.rebuild_index("idx_docs_n").expect("rebuild index");

    let json_after_rebuild = db.inspect_storage_state_json().expect("json after rebuild");
    assert!(
        json_after_rebuild.contains("\"loaded_table_count\":0"),
        "expected rebuild_index to avoid live materialization, got: {json_after_rebuild}"
    );
    assert!(
        json_after_rebuild.contains("\"deferred_table_count\":2"),
        "expected rebuild_index to keep both paged-backed tables deferred, got: {json_after_rebuild}"
    );

    db.rebuild_indexes().expect("rebuild all indexes");

    let json_after_rebuild_all = db
        .inspect_storage_state_json()
        .expect("json after rebuild all");
    assert!(
        json_after_rebuild_all.contains("\"loaded_table_count\":0"),
        "expected rebuild_indexes to avoid live materialization, got: {json_after_rebuild_all}"
    );
    assert!(
        json_after_rebuild_all.contains("\"deferred_table_count\":2"),
        "expected rebuild_indexes to keep both paged-backed tables deferred, got: {json_after_rebuild_all}"
    );
}

#[test]
fn paged_row_storage_wildcard_ordered_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-wildcard-ordered-projection.ddb");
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
        for i in 0_i64..48_i64 {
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
    let result = db
        .execute("SELECT * FROM seeded ORDER BY n DESC LIMIT 2 OFFSET 1")
        .expect("ordered wildcard projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(46),
            Value::Int64(46),
            Value::Text("x".repeat(2048))
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(45),
            Value::Int64(45),
            Value::Text("x".repeat(2048))
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered wildcard projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged ordered wildcard projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after ordered wildcard projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged ordered wildcard projection, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_filtered_projection_with_offset_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-filtered-projection-offset.ddb");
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
        for i in 0_i64..48_i64 {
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
    let result = db
        .execute("SELECT n FROM seeded WHERE n >= 10 AND n <= 20 ORDER BY n DESC LIMIT 2 OFFSET 1")
        .expect("paged ordered filtered projection with offset");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(19)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(18)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after paged ordered filtered projection with offset");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged ordered filtered projection with offset to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after ordered filtered projection with offset, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged ordered filtered projection with offset, got: {json_after}"
    );
}

#[test]
fn persistent_pk_index_keeps_paged_row_storage_point_lookup_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-pk-lookup.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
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

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage + pk index");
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
        assert!(
            seeded.pk_index_root.is_some(),
            "expected paged-backed table to retain a persistent pk locator root"
        );
    }

    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to stay deferred at open, got: {json_open}"
    );

    let result = db
        .execute("SELECT n FROM seeded WHERE id = 95")
        .expect("point lookup");
    assert_eq!(scalar_i64(&result), 95);

    let json_after = db.inspect_storage_state_json().expect("json after lookup");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged point lookup to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after point lookup, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged point lookup, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_updates_and_deletes_preserve_untouched_chunks() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-update-delete.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

        let untouched_chunk_pointers = {
            let runtime_before = db.inner.engine.read().expect("engine runtime lock");
            let docs_before = runtime_before
                .persisted_tables
                .get("docs")
                .expect("persisted docs before mutation");
            let page_store = PagerReadStore { db: &db };
            let manifest_before = read_overflow(&page_store, docs_before.pointer)
                .expect("read paged manifest before mutation");
            let manifest_before = decode_paged_table_manifest_payload(&manifest_before)
                .expect("decode paged manifest before mutation");
            assert!(
                manifest_before.chunks.len() > 2,
                "expected multiple chunks before mutation"
            );
            manifest_before
                .chunks
                .iter()
                .skip(1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        db.execute(&format!(
            "UPDATE docs SET n = 500, body = '{}' WHERE id = 6",
            "y".repeat(2600)
        ))
        .expect("update docs row");
        db.execute("DELETE FROM docs WHERE id = 7")
            .expect("delete docs row");

        untouched_chunk_pointers
    };

    let db = Db::open_or_create(&path, config).expect("reopen mutated db");
    let preserved_untouched = {
        let runtime_after = db.inner.engine.read().expect("engine runtime lock");
        let docs_after = runtime_after
            .persisted_tables
            .get("docs")
            .expect("persisted docs after mutation");
        assert!(
            docs_after.pointer.is_table_paged_manifest(),
            "mutated table should remain paged"
        );
        assert!(
            docs_after.pk_index_root.is_some(),
            "mutated paged table should retain persistent pk locator root"
        );
        let page_store = PagerReadStore { db: &db };
        let manifest_after = read_overflow(&page_store, docs_after.pointer)
            .expect("read paged manifest after mutation");
        let manifest_after = decode_paged_table_manifest_payload(&manifest_after)
            .expect("decode paged manifest after mutation");
        assert_eq!(
            manifest_after
                .chunks
                .iter()
                .map(|chunk| chunk.row_count)
                .sum::<usize>(),
            95,
            "paged manifest row counts should reflect the delete"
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
        "unchanged paged chunks should retain their original pointers"
    );

    let updated = db
        .execute("SELECT n FROM docs WHERE id = 6")
        .expect("point lookup after update");
    assert_eq!(scalar_i64(&updated), 500);
    let deleted = db
        .execute("SELECT n FROM docs WHERE id = 7")
        .expect("point lookup after delete");
    assert!(
        deleted.rows().is_empty(),
        "deleted row should no longer be visible"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        95
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after mutation");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged point lookup to stay deferred after mutation, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_updates_and_deletes_after_reopen_preserve_untouched_chunks() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-update-delete-after-reopen.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at reopen, got: {json_open}"
        );

        let untouched_chunk_pointers = {
            let runtime_before = db.inner.engine.read().expect("engine runtime lock");
            let docs_before = runtime_before
                .persisted_tables
                .get("docs")
                .expect("persisted docs before mutation");
            let page_store = PagerReadStore { db: &db };
            let manifest_before = read_overflow(&page_store, docs_before.pointer)
                .expect("read paged manifest before mutation");
            let manifest_before = decode_paged_table_manifest_payload(&manifest_before)
                .expect("decode paged manifest before mutation");
            assert!(
                manifest_before.chunks.len() > 2,
                "expected multiple chunks before mutation"
            );
            manifest_before
                .chunks
                .iter()
                .skip(1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        db.execute(&format!(
            "UPDATE docs SET n = 500, body = '{}' WHERE id = 6",
            "y".repeat(2600)
        ))
        .expect("update docs row after reopen");
        db.execute("DELETE FROM docs WHERE id = 7")
            .expect("delete docs row after reopen");

        untouched_chunk_pointers
    };

    let db = Db::open_or_create(&path, config).expect("reopen mutated db");
    let preserved_untouched = {
        let runtime_after = db.inner.engine.read().expect("engine runtime lock");
        let docs_after = runtime_after
            .persisted_tables
            .get("docs")
            .expect("persisted docs after mutation");
        assert!(
            docs_after.pointer.is_table_paged_manifest(),
            "mutated table should remain paged"
        );
        assert!(
            docs_after.pk_index_root.is_some(),
            "mutated paged table should retain persistent pk locator root"
        );
        let page_store = PagerReadStore { db: &db };
        let manifest_after = read_overflow(&page_store, docs_after.pointer)
            .expect("read paged manifest after mutation");
        let manifest_after = decode_paged_table_manifest_payload(&manifest_after)
            .expect("decode paged manifest after mutation");
        assert_eq!(
            manifest_after
                .chunks
                .iter()
                .map(|chunk| chunk.row_count)
                .sum::<usize>(),
            95,
            "paged manifest row counts should reflect the delete"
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
        "unchanged paged chunks should retain their original pointers after reopen-time writes"
    );

    let updated = db
        .execute("SELECT n FROM docs WHERE id = 6")
        .expect("point lookup after reopen update");
    assert_eq!(scalar_i64(&updated), 500);
    let deleted = db
        .execute("SELECT n FROM docs WHERE id = 7")
        .expect("point lookup after reopen delete");
    assert!(
        deleted.rows().is_empty(),
        "deleted row should no longer be visible"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        95
    );
}

#[test]
fn paged_row_storage_prepared_insert_after_reopen_preserves_untouched_chunks() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-insert-after-reopen.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at reopen, got: {json_open}"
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
                "expected multiple chunks before insert"
            );
            manifest_before
                .chunks
                .iter()
                .take(manifest_before.chunks.len() - 1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        let insert = db
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert after reopen");
        insert
            .execute(&[
                Value::Int64(97),
                Value::Int64(9600),
                Value::Text("z".repeat(2048)),
            ])
            .expect("insert row after reopen");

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
        assert!(
            docs_after.pk_index_root.is_some(),
            "inserted paged table should retain persistent pk locator root"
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
        "untouched paged chunks should retain their original pointers after reopen-time insert"
    );

    let inserted = db
        .execute("SELECT n FROM docs WHERE id = 97")
        .expect("point lookup after reopen insert");
    assert_eq!(scalar_i64(&inserted), 9600);
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        97
    );
    let json_after = db
        .inspect_storage_state_json()
        .expect("json after insert reopen");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected inserted paged table to remain off the resident path, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected inserted paged table to remain deferred after reopen, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_prepared_insert_after_reopen_preserves_untouched_chunks_without_persistent_pk_index()
 {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-insert-after-reopen-without-pk-index.ddb");
    let config = DbConfig {
        persistent_pk_index: false,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at reopen, got: {json_open}"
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
                "expected multiple chunks before insert"
            );
            manifest_before
                .chunks
                .iter()
                .take(manifest_before.chunks.len() - 1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        let insert = db
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare insert after reopen");
        insert
            .execute(&[
                Value::Int64(97),
                Value::Int64(9600),
                Value::Text("z".repeat(2048)),
            ])
            .expect("insert row after reopen");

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
        assert!(
            docs_after.pk_index_root.is_none(),
            "non-persistent pk config should not write a pk locator root"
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
        "untouched paged chunks should retain their original pointers after reopen-time insert"
    );

    let inserted = db
        .execute("SELECT n FROM docs WHERE id = 97")
        .expect("point lookup after reopen insert");
    assert_eq!(scalar_i64(&inserted), 9600);
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        97
    );
    let json_after = db
        .inspect_storage_state_json()
        .expect("json after insert reopen");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected inserted paged table to remain off the resident path, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected inserted paged table to remain deferred after reopen, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_expression_insert_after_reopen_preserves_untouched_chunks() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-expression-insert-after-reopen.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at reopen, got: {json_open}"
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
                "expected multiple chunks before insert"
            );
            manifest_before
                .chunks
                .iter()
                .take(manifest_before.chunks.len() - 1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        db.execute_with_params(
            "INSERT INTO docs VALUES (97, 9600 + 1, $1)",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("insert expression row after reopen");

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
        assert!(
            docs_after.pk_index_root.is_some(),
            "inserted paged table should retain persistent pk locator root"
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
        "untouched paged chunks should retain their original pointers after reopen-time expression insert"
    );

    let inserted = db
        .execute("SELECT n FROM docs WHERE id = 97")
        .expect("point lookup after reopen insert");
    assert_eq!(scalar_i64(&inserted), 9601);
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        97
    );
    let json_after = db
        .inspect_storage_state_json()
        .expect("json after insert reopen");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected inserted paged table to remain off the resident path, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected inserted paged table to remain deferred after reopen, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_insert_returning_after_reopen_preserves_untouched_chunks() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-insert-returning-after-reopen.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at reopen, got: {json_open}"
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
                "expected multiple chunks before insert"
            );
            manifest_before
                .chunks
                .iter()
                .take(manifest_before.chunks.len() - 1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        let returning = db
            .execute_with_params(
                "INSERT INTO docs VALUES (97, 9600 + 1, $1) RETURNING n",
                &[Value::Text("z".repeat(2048))],
            )
            .expect("insert returning row after reopen");
        assert_eq!(scalar_i64(&returning), 9601);

        let json_after = db
            .inspect_storage_state_json()
            .expect("json after insert returning");
        assert!(
            json_after.contains("\"loaded_table_count\":0"),
            "expected generic INSERT RETURNING to avoid resident table loads, got: {json_after}"
        );
        assert!(
            json_after.contains("\"deferred_table_count\":1"),
            "expected inserted paged table to remain deferred after INSERT RETURNING, got: {json_after}"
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
        assert!(
            docs_after.pk_index_root.is_some(),
            "inserted paged table should retain persistent pk locator root"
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
        "untouched paged chunks should retain their original pointers after reopen-time INSERT RETURNING"
    );
}

#[test]
fn paged_row_storage_insert_on_conflict_do_nothing_after_reopen_preserves_untouched_chunks() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-insert-on-conflict-do-nothing-after-reopen.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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

    let untouched_chunk_pointers = {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        let json_open = db.inspect_storage_state_json().expect("json at reopen");
        assert!(
            json_open.contains("\"deferred_table_count\":1"),
            "expected paged-backed table to stay deferred at reopen, got: {json_open}"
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
                "expected multiple chunks before insert"
            );
            manifest_before
                .chunks
                .iter()
                .take(manifest_before.chunks.len() - 1)
                .map(|chunk| chunk.pointer)
                .collect::<Vec<_>>()
        };

        let affected = db
            .execute_with_params(
                "INSERT INTO docs VALUES (97, 9600 + 1, $1) ON CONFLICT(id) DO NOTHING",
                &[Value::Text("z".repeat(2048))],
            )
            .expect("insert on conflict do nothing after reopen");
        assert_eq!(affected.affected_rows(), 1);

        let json_after = db
            .inspect_storage_state_json()
            .expect("json after on conflict insert");
        assert!(
            json_after.contains("\"loaded_table_count\":0"),
            "expected INSERT .. ON CONFLICT DO NOTHING to avoid resident table loads, got: {json_after}"
        );
        assert!(
            json_after.contains("\"deferred_table_count\":1"),
            "expected inserted paged table to remain deferred after ON CONFLICT insert, got: {json_after}"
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
        "untouched paged chunks should retain their original pointers after reopen-time INSERT .. ON CONFLICT DO NOTHING"
    );
}

#[test]
fn paged_row_storage_insert_on_conflict_do_update_after_reopen_keeps_table_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-insert-on-conflict-do-update-after-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs table");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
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
    let json_open = db.inspect_storage_state_json().expect("json at reopen");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed table to stay deferred at reopen, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to stay deferred at reopen, got: {json_open}"
    );

    let returning = db
        .execute_with_params(
            "INSERT INTO docs VALUES (1, 100, $1) \
                 ON CONFLICT(id) DO UPDATE SET n = excluded.n + 1 \
                 RETURNING n",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("insert on conflict do update after reopen");
    assert_eq!(scalar_i64(&returning), 101);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after upsert update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected INSERT .. ON CONFLICT DO UPDATE to avoid resident table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected INSERT .. ON CONFLICT DO UPDATE to keep the paged table deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT n FROM docs WHERE id = 1")
                .expect("point lookup after upsert update")
        ),
        101
    );
    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM docs").expect("count docs")),
        96
    );
}

#[test]
fn paged_row_storage_insert_on_conflict_parent_key_update_with_setnull_fk_after_reopen_keeps_tables_deferred()
 {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-upsert-parent-key-update-setnull-fk.ddb");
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
        let mut txn = db.transaction().expect("begin txn");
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
    let json_open = db.inspect_storage_state_json().expect("json at reopen");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed tables to stay deferred at reopen, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected parent and child tables to stay deferred at reopen, got: {json_open}"
    );

    let returning = db
        .execute_with_params(
            "INSERT INTO parent VALUES (1, 1001, $1) \
                 ON CONFLICT(id) DO UPDATE SET code = excluded.code \
                 RETURNING code",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("parent-key upsert after reopen");
    assert_eq!(scalar_i64(&returning), 1001);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after parent-key upsert");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected parent-key upsert to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected parent-key upsert to keep parent and child deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT code FROM parent WHERE id = 1")
                .expect("lookup parent code")
        ),
        1001
    );
    let child_parent = db
        .execute("SELECT parent_code FROM child WHERE id = 1")
        .expect("lookup child parent")
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(child_parent, Value::Null);
}

#[test]
fn paged_row_storage_insert_on_conflict_foreign_key_update_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-upsert-foreign-key-update.ddb");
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
        let mut txn = db.transaction().expect("begin txn");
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
    let json_open = db.inspect_storage_state_json().expect("json at reopen");
    assert!(
        json_open.contains("\"loaded_table_count\":0"),
        "expected paged-backed tables to stay deferred at reopen, got: {json_open}"
    );
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected parent and child tables to stay deferred at reopen, got: {json_open}"
    );

    let returning = db
        .execute_with_params(
            "INSERT INTO child VALUES (1, 2, $1) \
                 ON CONFLICT(id) DO UPDATE SET parent_id = excluded.parent_id \
                 RETURNING parent_id",
            &[Value::Text("z".repeat(2048))],
        )
        .expect("foreign-key upsert after reopen");
    assert_eq!(scalar_i64(&returning), 2);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after foreign-key upsert");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected foreign-key upsert to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected parent and child tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT parent_id FROM child WHERE id = 1")
                .expect("lookup child parent id")
        ),
        2
    );
}

