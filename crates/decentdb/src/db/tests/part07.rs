#[test]
fn paged_row_storage_indexed_natural_join_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-natural-join.ddb");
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
            "CREATE TABLE archive (pk INTEGER PRIMARY KEY, org_id INTEGER, id INTEGER, note TEXT)",
        )
        .expect("create archive");
        db.execute("CREATE INDEX archive_org_id_id_idx ON archive(org_id, id)")
            .expect("create archive index");
        db.execute("INSERT INTO docs (pk, org_id, id, body) VALUES (1, 7, 8, 'doc-8')")
            .expect("insert doc row");
        db.execute("INSERT INTO archive (pk, org_id, id, note) VALUES (1, 7, 8, 'note-z')")
            .expect("insert archive row");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.pk, org_id, id, archive.note \
                 FROM docs NATURAL JOIN archive \
                 ORDER BY archive.note DESC",
        )
        .expect("indexed natural join query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Int64(7),
            Value::Int64(8),
            Value::Text("note-z".to_string()),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed natural join to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed natural join to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_without_filter_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-without-filter.ddb");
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
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..32_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(i + 1), Value::Text("x".repeat(2048))],
                )
                .expect("insert docs row");
            if i < 24 {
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

    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 ORDER BY docs.id ASC \
                 LIMIT 3",
        )
        .expect("indexed join without filter query");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("note-00".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-01".to_string())]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(3), Value::Text("note-02".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join without filter path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join without filter path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_composite_indexed_join_without_filter_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-composite-indexed-join-without-filter.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, org_id INTEGER, body TEXT)")
            .expect("create docs");
        db.execute(
                "CREATE TABLE archive (id INTEGER PRIMARY KEY, org_id INTEGER, doc_id INTEGER, note TEXT)",
            )
            .expect("create archive");
        db.execute("CREATE INDEX idx_archive_org_doc ON archive(org_id, doc_id)")
            .expect("create composite archive join index");
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3, $4)")
            .expect("prepare archive insert");
        for i in 0_i64..24_i64 {
            let doc_id = i + 1;
            let org_id = if i < 12 { 10 } else { 20 };
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(doc_id),
                        Value::Int64(org_id),
                        Value::Text("x".repeat(2048)),
                    ],
                )
                .expect("insert docs row");
            if i < 18 {
                archive_insert
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(1000 + i),
                            Value::Int64(org_id),
                            Value::Int64(doc_id),
                            Value::Text(format!("note-{i:02}")),
                        ],
                    )
                    .expect("insert archive row");
            }
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before join");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected composite join tables to stay deferred at reopen, got: {json_before}"
    );

    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
                 ORDER BY docs.id ASC \
                 LIMIT 3",
        )
        .expect("composite indexed join without filter query");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("note-00".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-01".to_string())]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(3), Value::Text("note-02".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected composite indexed join without filter path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected composite indexed join without filter path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_composite_indexed_join_with_filter_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-composite-indexed-join-with-filter.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, org_id INTEGER, body TEXT)")
            .expect("create docs");
        db.execute(
                "CREATE TABLE archive (id INTEGER PRIMARY KEY, org_id INTEGER, doc_id INTEGER, note TEXT)",
            )
            .expect("create archive");
        db.execute("CREATE INDEX idx_archive_org_doc ON archive(org_id, doc_id)")
            .expect("create composite archive join index");
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3, $4)")
            .expect("prepare archive insert");
        for i in 0_i64..16_i64 {
            let doc_id = i + 1;
            let org_id = if i < 8 { 10 } else { 20 };
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(doc_id),
                        Value::Int64(org_id),
                        Value::Text("x".repeat(1024)),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(1000 + i),
                        Value::Int64(org_id),
                        Value::Int64(doc_id),
                        Value::Text(format!("note-{i:02}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
                 WHERE docs.id = 2",
        )
        .expect("composite indexed join with filter query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Text("note-01".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected composite indexed join with filter path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected composite indexed join with filter path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_composite_hashed_join_with_filter_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-composite-hashed-join-with-filter.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, org_id INTEGER, body TEXT)")
            .expect("create docs");
        db.execute(
                "CREATE TABLE archive (id INTEGER PRIMARY KEY, org_id INTEGER, doc_id INTEGER, note TEXT)",
            )
            .expect("create archive");
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2, $3)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3, $4)")
            .expect("prepare archive insert");
        for i in 0_i64..16_i64 {
            let doc_id = i + 1;
            let org_id = if i < 8 { 10 } else { 20 };
            docs_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(doc_id),
                        Value::Int64(org_id),
                        Value::Text("x".repeat(1024)),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(1000 + i),
                        Value::Int64(org_id),
                        Value::Int64(doc_id),
                        Value::Text(format!("note-{i:02}")),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
                 WHERE docs.id = 2",
        )
        .expect("composite hashed join with filter query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Text("note-01".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected composite hashed join with filter path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected composite hashed join with filter path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_left_join_without_filter_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-left-join-without-filter.ddb");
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
        let mut txn = db.transaction().expect("begin txn");
        let docs_insert = txn
            .prepare("INSERT INTO docs VALUES ($1, $2)")
            .expect("prepare docs insert");
        let archive_insert = txn
            .prepare("INSERT INTO archive VALUES ($1, $2, $3)")
            .expect("prepare archive insert");
        for i in 0_i64..16_i64 {
            docs_insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(i + 1), Value::Text("x".repeat(1024))],
                )
                .expect("insert docs row");
            if i < 8 {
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
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.id, archive.note \
                 FROM docs \
                 LEFT JOIN archive ON docs.id = archive.doc_id \
                 ORDER BY docs.id DESC \
                 LIMIT 1",
        )
        .expect("indexed left join without filter query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(16), Value::Null]);

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed left join without filter path to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed left join without filter path to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_expression_projection_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-expression.ddb");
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
        for i in 0_i64..32_i64 {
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
    let result = db
        .execute(
            "SELECT docs.id, UPPER(archive.note) AS note_key \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8 \
                 ORDER BY note_key DESC \
                 LIMIT 1 OFFSET 1",
        )
        .expect("indexed join expression projection query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Text("NOTE-07".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join expression projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join expression projection to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_wildcard_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-wildcard.ddb");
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
    let result = db
        .execute(
            "SELECT * \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8",
        )
        .expect("indexed join wildcard query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Int64(7),
            Value::Text("x".repeat(2048)),
            Value::Int64(8),
            Value::Int64(8),
            Value::Text(format!("{}-7", "y".repeat(1024))),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join wildcard to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join wildcard to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_qualified_wildcard_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-qualified-wildcard.ddb");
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
    let result = db
        .execute(
            "SELECT archive.* \
                 FROM docs \
                 JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 8",
        )
        .expect("indexed join qualified wildcard query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Int64(8),
            Value::Text(format!("{}-7", "y".repeat(1024))),
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join qualified wildcard to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join qualified wildcard to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_left_join_projection_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-left-join.ddb");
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
                 LEFT JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 96",
        )
        .expect("indexed left join projection query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(96), Value::Null]);

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed left join projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed left join projection to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_left_join_expression_projection_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-left-join-expression.ddb");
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
        for i in 0_i64..32_i64 {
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
            if i < 16 {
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
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
        .execute(
            "SELECT docs.id, COALESCE(archive.note, 'missing') AS note_key \
                 FROM docs \
                 LEFT JOIN archive ON docs.id = archive.doc_id \
                 WHERE docs.id = 32",
        )
        .expect("indexed left join expression projection query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(32), Value::Text("missing".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed left join expression projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed left join expression projection to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_right_join_projection_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-right-join.ddb");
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
        archive_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1001),
                    Value::Int64(999),
                    Value::Text("orphan".to_string()),
                ],
            )
            .expect("insert unmatched archive row");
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
            "SELECT docs.n, archive.id \
                 FROM docs \
                 RIGHT JOIN archive ON docs.id = archive.doc_id \
                 WHERE archive.id = 1001",
        )
        .expect("indexed right join projection query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Null, Value::Int64(1001)]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed right join projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed right join projection to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_generic_join_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-generic-join.ddb");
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
                 WHERE docs.id >= 8 AND docs.id < 10 \
                 ORDER BY docs.id",
        )
        .expect("generic join query");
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

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic join execution to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected generic join execution to leave both paged tables deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after generic join execution, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_expression_filter_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-expression-filter.ddb");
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
                 WHERE docs.id + archive.doc_id >= 18 AND docs.id <= 10 \
                 ORDER BY docs.id",
        )
        .expect("indexed join expression filter query");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(9),
            Value::Text(format!("{}-8", "y".repeat(1024)))
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(10),
            Value::Text(format!("{}-9", "y".repeat(1024)))
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed join expression filter to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed join expression filter to leave both paged tables deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after indexed join expression filter, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_hashed_join_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-hashed-join.ddb");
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
                 WHERE docs.id + archive.doc_id >= 18 AND docs.id <= 10 \
                 ORDER BY docs.id",
        )
        .expect("hashed join query");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(9),
            Value::Text(format!("{}-8", "y".repeat(1024)))
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(10),
            Value::Text(format!("{}-9", "y".repeat(1024)))
        ]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected hashed join to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected hashed join to leave both paged tables deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after hashed join, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_generic_right_join_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-right-join.ddb");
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
        db.execute("CREATE INDEX archive_doc_idx ON archive (doc_id)")
            .expect("create archive doc index");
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
        archive_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1001),
                    Value::Int64(999),
                    Value::Text("orphan".to_string()),
                ],
            )
            .expect("insert unmatched archive row");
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
            "SELECT docs.id, archive.id \
                 FROM docs \
                 RIGHT JOIN archive ON docs.id = archive.doc_id \
                 WHERE archive.id >= 1000 \
                 ORDER BY archive.id",
        )
        .expect("generic right join query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Null, Value::Int64(1001)]
    );

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic right join execution to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected generic right join execution to leave both paged tables deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after generic right join execution, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_full_join_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-full-join.ddb");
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
        for i in 0_i64..2_i64 {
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
        }
        archive_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1000),
                    Value::Int64(1),
                    Value::Text(format!("{archive_note}-0")),
                ],
            )
            .expect("insert archive row");
        archive_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1001),
                    Value::Int64(99),
                    Value::Text("orphan".to_string()),
                ],
            )
            .expect("insert unmatched archive row");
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
            "SELECT docs.id, archive.note, COALESCE(docs.id, archive.doc_id) AS sort_key \
                 FROM docs \
                 FULL JOIN archive ON docs.id = archive.doc_id \
                 ORDER BY sort_key",
        )
        .expect("indexed full join projection query");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text(format!("{}-0", "y".repeat(1024))),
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

    let json_after = db.inspect_storage_state_json().expect("json after join");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed full join projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected indexed full join projection to leave both paged tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_benchmark_history_query_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-benchmark-history-query.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute(
            "CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    user_id INTEGER,
                    total_amount FLOAT64,
                    body TEXT
                )",
        )
        .expect("create orders");
        db.execute(
            "CREATE TABLE payments (
                    id INTEGER PRIMARY KEY,
                    order_id INTEGER,
                    status TEXT,
                    body TEXT
                )",
        )
        .expect("create payments");
        db.execute(
            "CREATE TABLE order_items (
                    id INTEGER PRIMARY KEY,
                    order_id INTEGER,
                    item_id INTEGER,
                    quantity INTEGER,
                    price FLOAT64,
                    body TEXT
                )",
        )
        .expect("create order_items");
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, body TEXT)")
            .expect("create items");
        db.execute("CREATE INDEX idx_orders_user_id ON orders(user_id)")
            .expect("create orders user index");
        db.execute("CREATE INDEX idx_payments_order_id ON payments(order_id)")
            .expect("create payments order index");
        db.execute("CREATE INDEX idx_order_items_order_id ON order_items(order_id)")
            .expect("create order_items order index");
        db.execute("CREATE INDEX idx_items_id ON items(id)")
            .expect("create items id index");

        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let order_insert = txn
            .prepare("INSERT INTO orders VALUES ($1, $2, $3, $4)")
            .expect("prepare order insert");
        let payment_insert = txn
            .prepare("INSERT INTO payments VALUES ($1, $2, $3, $4)")
            .expect("prepare payment insert");
        let order_item_insert = txn
            .prepare("INSERT INTO order_items VALUES ($1, $2, $3, $4, $5, $6)")
            .expect("prepare order item insert");
        let item_insert = txn
            .prepare("INSERT INTO items VALUES ($1, $2, $3)")
            .expect("prepare item insert");

        item_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1),
                    Value::Text("widget".to_string()),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert item 1");
        item_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(2),
                    Value::Text("gizmo".to_string()),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert item 2");

        order_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(10),
                    Value::Int64(7),
                    Value::Float64(42.0),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert order 10");
        order_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(11),
                    Value::Int64(7),
                    Value::Float64(84.0),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert order 11");

        payment_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Text("paid".to_string()),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert payment 1");
        payment_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(2),
                    Value::Int64(11),
                    Value::Text("paid".to_string()),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert payment 2");

        order_item_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Int64(1),
                    Value::Int64(2),
                    Value::Float64(5.0),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert order item 1");
        order_item_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(2),
                    Value::Int64(11),
                    Value::Int64(2),
                    Value::Int64(3),
                    Value::Float64(7.5),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert order item 2");
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let result = db
            .execute(
                "SELECT orders.id, orders.total_amount, payments.status, items.name, order_items.quantity, order_items.price \
                 FROM ((orders JOIN payments ON orders.id = payments.order_id) \
                 JOIN order_items ON orders.id = order_items.order_id) \
                 JOIN items ON order_items.item_id = items.id \
                 WHERE orders.user_id = 7 \
                 ORDER BY orders.id DESC",
            )
            .expect("benchmark history query");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(11),
            Value::Float64(84.0),
            Value::Text("paid".to_string()),
            Value::Text("gizmo".to_string()),
            Value::Int64(3),
            Value::Float64(7.5),
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after history query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected benchmark history query to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":4"),
        "expected benchmark history query to keep all tables deferred, got: {json_after}"
    );
}

