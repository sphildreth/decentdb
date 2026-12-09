#[test]
fn checkpoint_wal_read_refresh_preserves_paged_table_row_count_metadata() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-wal-preserves-paged-row-count.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let db = Db::open_or_create(&path, config).expect("create db");
    db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
        .expect("create seeded");
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO seeded (id, n, body) VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for i in 0_i64..64_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i),
                    Value::Int64(i * 10),
                    Value::Text("x".repeat(2048)),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit rows");

    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        let state = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded");
        assert!(state.pointer.is_table_paged_manifest());
        assert_eq!(state.row_count, 64);
        assert!(
            runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("seeded")),
            "default paged row storage should re-defer committed row sources"
        );
    }

    db.checkpoint_wal().expect("checkpoint wal");
    let count = db.execute("SELECT COUNT(*) FROM seeded").expect("count");
    assert_eq!(scalar_i64(&count), 64);

    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        let state = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded");
        assert_eq!(
            state.row_count, 64,
            "post-checkpoint snapshot refresh should not rebuild away hot row-count metadata"
        );
    }
}

#[test]
fn retain_paged_row_sources_after_commit_keeps_hot_transaction_rows_loaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("retain-paged-row-sources.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        retain_paged_row_sources_after_commit: true,
        ..DbConfig::default()
    };

    let db = Db::open_or_create(&path, config).expect("create db");
    db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
        .expect("create seeded");
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO seeded VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for i in 0_i64..32_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i),
                    Value::Int64(i * 10),
                    Value::Text("x".repeat(2048)),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit txn");

    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        let persisted = runtime
            .persisted_tables
            .get("seeded")
            .expect("persisted seeded");
        assert!(
            persisted.pointer.is_table_paged_manifest(),
            "hot retained table should still persist using paged row storage"
        );
        assert!(
            matches!(
                runtime.tables.get("seeded"),
                Some(TableRowSource::Resident(_))
            ),
            "hot retained table should stay loaded on the current handle"
        );
        assert!(
            !runtime
                .deferred_table_names()
                .any(|name| name.eq_ignore_ascii_case("seeded")),
            "hot retained table should not be re-deferred after commit"
        );
    }

    let json = db
        .inspect_storage_state_json()
        .expect("inspect retained state");
    assert!(
        json.contains("\"loaded_table_count\":1"),
        "expected retained row source to count as loaded, got: {json}"
    );
    assert!(
        json.contains("\"deferred_table_count\":0"),
        "expected no deferred tables with hot retention enabled, got: {json}"
    );

    db.checkpoint().expect("checkpoint");
    drop(db);
    let reopened = Db::open_or_create(&path, DbConfig::default()).expect("reopen default");
    let reopened_json = reopened
        .inspect_storage_state_json()
        .expect("inspect reopened state");
    assert!(
        reopened_json.contains("\"loaded_table_count\":0"),
        "default reopen should keep paged tables deferred, got: {reopened_json}"
    );
    assert!(
        reopened_json.contains("\"deferred_table_count\":1"),
        "default reopen should preserve deferred memory profile, got: {reopened_json}"
    );
}

#[test]
fn prepared_read_statement_schema_change_invalidates_stale_statement() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("prepared-read-schema-invalidates-when-stale.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
        .expect("create seeded");
    db.execute("INSERT INTO seeded (id, n) VALUES (1, 10)")
        .expect("insert");

    let prepared = db
        .prepare("SELECT n FROM seeded WHERE id = $1")
        .expect("prepare lookup");
    let lookup = prepared
        .execute(&[Value::Int64(1)])
        .expect("prepared lookup");
    assert_eq!(scalar_i64(&lookup), 10);

    db.execute("ALTER TABLE seeded ADD COLUMN note TEXT")
        .expect("add column");

    let stale_error = prepared
        .execute(&[Value::Int64(1)])
        .expect_err("stale prepared execute");
    assert!(
        stale_error
            .to_string()
            .contains("prepared statement is no longer valid because the schema changed"),
        "expected schema-change invalidation, got: {stale_error}"
    );

    let repaired = db
        .prepare("SELECT n FROM seeded WHERE id = $1")
        .expect("reprepare lookup");
    let lookup = repaired
        .execute(&[Value::Int64(1)])
        .expect("prepared lookup after re-prepare");
    assert_eq!(scalar_i64(&lookup), 10);
}

#[test]
fn simple_table_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-simple-projection.ddb");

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
    let result = db
        .execute("SELECT n FROM seeded")
        .expect("simple projection");
    assert_eq!(result.rows().len(), 50);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(0)]);
    assert_eq!(result.rows()[49].values(), &[Value::Int64(49)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after simple projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected simple projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after simple projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after simple projection, got: {json_after}"
    );
}

#[test]
fn wildcard_table_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-wildcard-projection.ddb");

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
    let result = db
        .execute("SELECT * FROM seeded")
        .expect("wildcard projection");
    assert_eq!(result.rows().len(), 50);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(0)]
    );
    assert_eq!(
        result.rows()[49].values(),
        &[Value::Int64(49), Value::Int64(49)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after wildcard projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected wildcard projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after wildcard projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after wildcard projection, got: {json_after}"
    );
}

#[test]
fn simple_filtered_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-filtered-projection.ddb");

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
    let result = db
        .execute("SELECT n FROM seeded WHERE n >= 10 AND n <= 12 ORDER BY n")
        .expect("filtered projection");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(10)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(11)]);
    assert_eq!(result.rows()[2].values(), &[Value::Int64(12)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after filtered projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected filtered projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after filtered projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after filtered projection, got: {json_after}"
    );
}

#[test]
fn expression_filtered_column_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-expression-filtered-column-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER, m INTEGER)")
            .expect("create seeded");
        for (id, n, m) in [(0, 1, 1), (1, 2, 4), (2, 3, 1), (3, 1, 0)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, n, m) VALUES ({id}, {n}, {m})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT n FROM seeded WHERE n + m >= 5")
        .expect("expression filtered column projection");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after expression filtered column projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected expression filtered column projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after expression filtered column projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after expression filtered column projection, got: {json_after}"
    );
}

#[test]
fn ordered_filtered_projection_with_offset_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-filtered-projection-offset.ddb");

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
    let result = db
        .execute("SELECT n FROM seeded WHERE n >= 10 AND n <= 20 ORDER BY n DESC LIMIT 2 OFFSET 1")
        .expect("ordered filtered projection with offset");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(19)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(18)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered filtered projection with offset");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered filtered projection with offset to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after ordered filtered projection with offset, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered filtered projection with offset, got: {json_after}"
    );
}

#[test]
fn distinct_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-distinct-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER)")
            .expect("create seeded");
        for i in 0..64 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp) VALUES ({i}, {})",
                i % 4
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT DISTINCT grp FROM seeded")
        .expect("distinct projection");
    assert_eq!(result.rows().len(), 4);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after distinct projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected distinct projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after distinct projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after distinct projection, got: {json_after}"
    );
}

#[test]
fn ordered_distinct_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-ordered-distinct-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER)")
            .expect("create seeded");
        for i in 0..64 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp) VALUES ({i}, {})",
                i % 4
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT DISTINCT grp FROM seeded ORDER BY grp DESC LIMIT 2 OFFSET 1")
        .expect("ordered distinct projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(1)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered distinct projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered distinct projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after ordered distinct projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered distinct projection, got: {json_after}"
    );
}

#[test]
fn distinct_filtered_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-distinct-filtered-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..64 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 4
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT DISTINCT grp FROM seeded WHERE n >= 10 AND n <= 19")
        .expect("distinct filtered projection");
    assert_eq!(result.rows().len(), 4);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after distinct filtered projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected distinct filtered projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after distinct filtered projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after distinct filtered projection, got: {json_after}"
    );
}

#[test]
fn distinct_expression_filtered_column_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-distinct-expression-filtered-column-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, m INTEGER)",
        )
        .expect("create seeded");
        for (id, grp, n, m) in [(0, 0, 1, 1), (1, 0, 2, 4), (2, 1, 3, 1), (3, 1, 2, 3)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT DISTINCT grp FROM seeded WHERE n + m >= 5 ORDER BY grp ASC")
        .expect("distinct expression filtered column projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(0)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(1)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after distinct expression filtered column projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected distinct expression filtered column projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after distinct expression filtered column projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after distinct expression filtered column projection, got: {json_after}"
    );
}

#[test]
fn ordered_distinct_filtered_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-ordered-distinct-filtered-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..64 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 4
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
            .execute(
                "SELECT DISTINCT grp FROM seeded WHERE n >= 10 AND n <= 20 ORDER BY grp DESC LIMIT 2 OFFSET 1",
            )
            .expect("ordered distinct filtered projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(1)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered distinct filtered projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered distinct filtered projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after ordered distinct filtered projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered distinct filtered projection, got: {json_after}"
    );
}

#[test]
fn ordered_distinct_filtered_projection_multi_order_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-ordered-distinct-filtered-projection-multi-order.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [
            (0, 0, 10),
            (1, 0, 11),
            (2, 1, 10),
            (3, 1, 11),
            (4, 2, 10),
            (5, 2, 11),
        ] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT DISTINCT grp, n FROM seeded \
                 WHERE n >= 10 AND n <= 11 \
                 ORDER BY grp DESC, n ASC LIMIT 4 OFFSET 1",
        )
        .expect("ordered distinct filtered projection multi-order");
    assert_eq!(result.rows().len(), 4);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(11)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(10)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(1), Value::Int64(11)]
    );
    assert_eq!(
        result.rows()[3].values(),
        &[Value::Int64(0), Value::Int64(10)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered distinct filtered projection multi-order");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered distinct filtered projection multi-order to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after ordered distinct filtered projection multi-order, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered distinct filtered projection multi-order, got: {json_after}"
    );
}

#[test]
fn qualified_wildcard_filtered_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-qualified-wildcard-projection.ddb");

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
    let result = db
        .execute("SELECT s.* FROM seeded AS s WHERE s.n >= 10 AND s.n <= 12 ORDER BY s.n")
        .expect("qualified wildcard filtered projection");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(10), Value::Int64(10)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(11), Value::Int64(11)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(12), Value::Int64(12)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after qualified wildcard filtered projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected qualified wildcard filtered projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after qualified wildcard filtered projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after qualified wildcard filtered projection, got: {json_after}"
    );
}

#[test]
fn wildcard_ordered_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-wildcard-ordered-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for i in 0..48 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({i}, {i})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT * FROM seeded ORDER BY n DESC LIMIT 2 OFFSET 1")
        .expect("ordered wildcard projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(46), Value::Int64(46)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(45), Value::Int64(45)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered wildcard projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered wildcard projection to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after ordered wildcard projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered wildcard projection, got: {json_after}"
    );
}

#[test]
fn simple_grouped_numeric_aggregate_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-aggregate.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT grp, COUNT(*), SUM(n) FROM seeded WHERE n >= 2 AND n <= 7 GROUP BY grp")
        .expect("grouped aggregate");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(3), Value::Int64(12)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(3), Value::Int64(15)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped aggregate, got: {json_after}"
    );
}

#[test]
fn simple_grouped_avg_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-avg.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, SUM(n) AS total, AVG(n) AS avg_n FROM seeded \
                 WHERE n >= 2 AND n <= 7 GROUP BY grp HAVING avg_n >= 4 \
                 ORDER BY avg_n DESC LIMIT 1",
        )
        .expect("grouped avg aggregate");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(15), Value::Float64(5.0)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped avg aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped avg aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped avg aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped avg aggregate, got: {json_after}"
    );
}

#[test]
fn simple_grouped_multi_column_numeric_aggregates_keep_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-multi-column-aggregate.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, m INTEGER)",
        )
        .expect("create seeded");
        for (id, grp, n, m) in [(0, 0, 2, 10), (1, 0, 4, 20), (2, 1, 6, 30), (3, 1, 8, 50)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, SUM(n) AS total_n, AVG(m) AS avg_m \
                 FROM seeded GROUP BY grp ORDER BY grp ASC",
        )
        .expect("grouped multi-column numeric aggregate");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(6), Value::Float64(15.0)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(14), Value::Float64(40.0)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped multi-column aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped multi-column aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped multi-column aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped multi-column aggregate, got: {json_after}"
    );
}

#[test]
fn simple_grouped_numeric_expression_aggregates_keep_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-expression-aggregate.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, m INTEGER)",
        )
        .expect("create seeded");
        for (id, grp, n, m) in [(0, 0, 2, 10), (1, 0, 4, 20), (2, 1, 6, 30), (3, 1, 8, 50)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, SUM(n + m) AS total, AVG(m - n) AS avg_delta \
                 FROM seeded GROUP BY grp HAVING SUM(n + m) >= 30 \
                 ORDER BY total DESC, grp ASC",
        )
        .expect("grouped numeric expression aggregate");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(94), Value::Float64(33.0)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(36), Value::Float64(12.0)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped expression aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped expression aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped expression aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped expression aggregate, got: {json_after}"
    );
}

#[test]
fn simple_grouped_expression_bucket_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-expression-bucket.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT n / 2 AS bucket, COUNT(*) FROM seeded GROUP BY n / 2 ORDER BY bucket")
        .expect("grouped expression count");
    assert_eq!(result.rows().len(), 5);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[4].values(),
        &[Value::Int64(4), Value::Int64(2)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped expression count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped expression count to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped expression count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped expression count, got: {json_after}"
    );
}

#[test]
fn simple_grouped_wrapped_group_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-wrapped-group-projection.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [(0, 0, 1), (1, 0, 4), (2, 1, 2), (3, 1, 3)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp + 1 AS next_grp, SUM(n) AS total FROM seeded \
                 GROUP BY grp ORDER BY next_grp DESC",
        )
        .expect("grouped wrapped group projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped group projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped wrapped group projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped wrapped group projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped wrapped group projection, got: {json_after}"
    );
}

#[test]
fn simple_grouped_wrapped_sum_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-wrapped-sum.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, -SUM(n) AS neg_total FROM seeded \
                 GROUP BY grp ORDER BY neg_total LIMIT 1",
        )
        .expect("grouped wrapped sum");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(-25)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped sum");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped wrapped sum to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped wrapped sum, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped wrapped sum, got: {json_after}"
    );
}

#[test]
fn simple_grouped_wrapped_min_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-wrapped-min.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, word TEXT)")
            .expect("create seeded");
        for (id, grp, word) in [
            (0, 0, "beta"),
            (1, 0, "alpha"),
            (2, 1, "gamma"),
            (3, 1, "delta"),
        ] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, word) VALUES ({id}, {grp}, '{word}')"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, UPPER(MIN(word)) AS upper_min FROM seeded \
                 GROUP BY grp ORDER BY upper_min DESC LIMIT 1",
        )
        .expect("grouped wrapped min");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("DELTA".to_string())]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped min");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped wrapped min to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped wrapped min, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped wrapped min, got: {json_after}"
    );
}

#[test]
fn simple_grouped_wrapped_min_having_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-wrapped-min-having.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, word TEXT)")
            .expect("create seeded");
        for (id, grp, word) in [
            (0, 0, "beta"),
            (1, 0, "alpha"),
            (2, 1, "gamma"),
            (3, 1, "delta"),
        ] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, word) VALUES ({id}, {grp}, '{word}')"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, UPPER(MIN(word)) AS upper_min FROM seeded \
                 GROUP BY grp HAVING UPPER(MIN(word)) >= 'DELTA' \
                 ORDER BY upper_min DESC",
        )
        .expect("grouped wrapped min with having");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("DELTA".to_string())]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped min with having");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped wrapped min with having to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped wrapped min with having, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped wrapped min with having, got: {json_after}"
    );
}

#[test]
fn simple_grouped_count_aggregate_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-count.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute("SELECT grp, COUNT(*) FROM seeded GROUP BY grp")
        .expect("grouped count");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped count to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped count, got: {json_after}"
    );
}

#[test]
fn simple_grouped_count_with_order_limit_offset_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-count-ordered.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, COUNT(*) AS c FROM seeded GROUP BY grp ORDER BY grp DESC LIMIT 1 OFFSET 1",
        )
        .expect("ordered grouped count");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered grouped count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered grouped count to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after ordered grouped count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered grouped count, got: {json_after}"
    );
}

#[test]
fn simple_grouped_numeric_multi_order_by_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-numeric-multi-order.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [(0, 0, 1), (1, 0, 4), (2, 1, 2), (3, 1, 3)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, SUM(n) AS total, AVG(n) AS avg FROM seeded \
                 GROUP BY grp HAVING SUM(n) >= 3 \
                 ORDER BY total DESC, grp ASC",
        )
        .expect("grouped numeric multi-order");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5), Value::Float64(2.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(5), Value::Float64(2.5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped numeric multi-order");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped numeric multi-order to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped numeric multi-order, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped numeric multi-order, got: {json_after}"
    );
}

#[test]
fn simple_grouped_wrapped_count_multi_order_by_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-wrapped-count-multi-order.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER)")
            .expect("create seeded");
        for (id, grp) in [(0, 1), (1, 1), (2, 0), (3, 0)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp) VALUES ({id}, {grp})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, COUNT(*) + 1 AS cnt FROM seeded \
                 GROUP BY grp HAVING COUNT(*) + 1 >= 3 \
                 ORDER BY cnt DESC, grp ASC",
        )
        .expect("grouped wrapped count multi-order");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(3)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(3)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped count multi-order");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped wrapped count multi-order to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped wrapped count multi-order, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped wrapped count multi-order, got: {json_after}"
    );
}

#[test]
fn simple_grouped_wrapped_group_count_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-wrapped-group-count.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create seeded");
        for id in 0..6 {
            db.execute(&format!("INSERT INTO seeded (id, n) VALUES ({id}, {id})"))
                .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT n / 2 + 1 AS bucket, COUNT(*) AS c FROM seeded \
                 GROUP BY n / 2 ORDER BY bucket DESC",
        )
        .expect("grouped wrapped group count");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(3), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(1), Value::Int64(2)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped group count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped wrapped group count to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped wrapped group count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped wrapped group count, got: {json_after}"
    );
}

#[test]
fn simple_grouped_multiple_count_rows_keep_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-multiple-count-rows.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER)")
            .expect("create seeded");
        for (id, grp) in [(0, 0), (1, 0), (2, 1)] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp) VALUES ({id}, {grp})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, COUNT(*) AS c, COUNT(*) + 1 AS c_plus_one \
                 FROM seeded GROUP BY grp ORDER BY grp ASC",
        )
        .expect("grouped repeated count");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2), Value::Int64(3)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(1), Value::Int64(2)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped repeated count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped repeated count to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped repeated count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped repeated count, got: {json_after}"
    );
}

#[test]
fn simple_grouped_count_having_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-count-having.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for i in 0..10 {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n) VALUES ({i}, {}, {i})",
                i % 2
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
            .execute(
                "SELECT grp, COUNT(*) AS c FROM seeded GROUP BY grp HAVING c >= 5 ORDER BY grp DESC LIMIT 1 OFFSET 1",
            )
            .expect("grouped count with having");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped count with having");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped count with having to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped count with having, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped count with having, got: {json_after}"
    );
}

