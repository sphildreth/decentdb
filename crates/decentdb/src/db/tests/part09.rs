#[test]
fn resident_scalar_filtered_aggregate_cache_invalidates_after_write() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("resident-scalar-filtered-aggregate-cache.ddb");
    let config = DbConfig {
        paged_row_storage: false,
        retain_paged_row_sources_after_commit: true,
        wal_checkpoint_threshold_pages: 0,
        wal_checkpoint_threshold_bytes: 0,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("create db");
    db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, amount FLOAT64)")
        .expect("create orders");
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO orders VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for i in 0_i64..16_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(i),
                    Value::Int64(i % 4),
                    Value::Float64(i as f64 + 0.5),
                ],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit rows");

    let aggregate = db
        .prepare("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = $1")
        .expect("prepare aggregate");
    let plan = aggregate
        .simple_scalar_filtered_aggregate
        .as_ref()
        .expect("prepared scalar aggregate plan");
    let result = aggregate
        .execute(&[Value::Int64(2)])
        .expect("resident aggregate");
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(4), Value::Float64(34.0)]
    );
    assert_eq!(
        plan.cache.lock().expect("cache lock").entries.len(),
        1,
        "expected resident aggregate execution to populate the cache"
    );
    let cached = aggregate
        .execute(&[Value::Int64(2)])
        .expect("cached resident aggregate");
    assert_eq!(cached.rows(), result.rows());
    assert_eq!(
        plan.cache.lock().expect("cache lock").entries.len(),
        1,
        "expected repeated resident aggregate execution to reuse the cache"
    );

    db.prepare("INSERT INTO orders VALUES ($1, $2, $3)")
        .expect("prepare autocommit insert")
        .execute(&[Value::Int64(100), Value::Int64(2), Value::Float64(10.0)])
        .expect("insert new matching row");
    let after_write = aggregate
        .execute(&[Value::Int64(2)])
        .expect("resident aggregate after write");
    assert_eq!(
        after_write.rows()[0].values(),
        &[Value::Int64(5), Value::Float64(44.0)]
    );
    assert_eq!(
        plan.cache.lock().expect("cache lock").entries.len(),
        2,
        "expected post-write aggregate to use a new snapshot cache key"
    );
}

#[test]
fn paged_row_storage_grouped_numeric_aggregate_with_order_limit_offset_keeps_deferred_table_unloaded()
 {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-sum-ordered.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, body TEXT)",
        )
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
                        Value::Int64(i % 2),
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
            .execute(
                "SELECT grp, COUNT(*) AS c, SUM(n) AS total FROM seeded WHERE n >= 10 AND n <= 19 GROUP BY grp ORDER BY grp DESC LIMIT 1 OFFSET 1",
            )
            .expect("ordered grouped aggregate");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5), Value::Int64(70)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered grouped aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered paged grouped aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after ordered grouped aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered paged grouped aggregate, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_grouped_numeric_aggregate_having_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-sum-having.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, body TEXT)",
        )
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
                        Value::Int64(i % 2),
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
            .execute(
                "SELECT grp, COUNT(*) AS c, SUM(n) AS total FROM seeded WHERE n >= 10 AND n <= 19 GROUP BY grp HAVING c = 5 AND total > 70 ORDER BY total DESC LIMIT 1",
            )
            .expect("grouped aggregate with having");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(5), Value::Int64(75)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped aggregate with having");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped aggregate with having to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped aggregate with having, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped aggregate with having, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_grouped_avg_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-grouped-avg.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, body TEXT)",
        )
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
                        Value::Int64(i % 2),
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
        .execute(
            "SELECT grp, SUM(n) AS total, AVG(n) AS avg_n FROM seeded \
                 WHERE n >= 10 AND n <= 19 GROUP BY grp HAVING avg_n >= 14 \
                 ORDER BY avg_n DESC LIMIT 1",
        )
        .expect("grouped avg aggregate");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(75), Value::Float64(15.0)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped avg aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped avg aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped avg aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped avg aggregate, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_grouped_expression_bucket_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-expression-bucket.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, body TEXT)",
        )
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
                        Value::Int64(i % 2),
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
        .execute(
            "SELECT n / 5 AS bucket, COUNT(*) AS c, SUM(n) AS total FROM seeded \
                 WHERE n >= 10 AND n <= 19 GROUP BY n / 5 ORDER BY bucket",
        )
        .expect("grouped expression aggregate");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(5), Value::Int64(60)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(3), Value::Int64(5), Value::Int64(85)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped expression aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped expression aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped expression aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped expression aggregate, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_grouped_wrapped_sum_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-wrapped-sum.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, body TEXT)",
        )
        .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for i in 0_i64..32_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i % 2),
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
        .execute(
            "SELECT grp, CAST(SUM(n) AS TEXT) AS total_text FROM seeded \
                 GROUP BY grp ORDER BY total_text DESC LIMIT 1",
        )
        .expect("grouped wrapped sum");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("256".to_string())]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped sum");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped wrapped sum to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped wrapped sum, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped wrapped sum, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_grouped_wrapped_max_expr_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-wrapped-max-expr.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, word TEXT, body TEXT)",
        )
        .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for (id, grp, word) in [
            (0_i64, 0_i64, "hi"),
            (1, 0, ""),
            (2, 1, "hello"),
            (3, 1, "zebra"),
        ] {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Int64(grp),
                        Value::Text(word.to_string()),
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
        .execute(
            "SELECT grp, LENGTH(MAX(NULLIF(word, ''))) AS longest FROM seeded \
                 GROUP BY grp ORDER BY longest DESC LIMIT 1",
        )
        .expect("grouped wrapped max expr");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped wrapped max expr");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped wrapped max expr to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped wrapped max expr, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped wrapped max expr, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_multi_column_grouped_count_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-count-multi.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp_a INTEGER, grp_b INTEGER, body TEXT)",
        )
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
                        Value::Int64(i % 2),
                        Value::Int64(i % 3),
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
        .execute("SELECT grp_a, grp_b, COUNT(*) FROM seeded GROUP BY grp_a, grp_b")
        .expect("multi-column grouped count");
    assert_eq!(result.rows().len(), 6);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(0), Value::Int64(16)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(1), Value::Int64(16)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(0), Value::Int64(2), Value::Int64(16)]
    );
    assert_eq!(
        result.rows()[3].values(),
        &[Value::Int64(1), Value::Int64(0), Value::Int64(16)]
    );
    assert_eq!(
        result.rows()[4].values(),
        &[Value::Int64(0), Value::Int64(1), Value::Int64(16)]
    );
    assert_eq!(
        result.rows()[5].values(),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(16)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after multi-column grouped count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected multi-column paged grouped count to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after multi-column grouped count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after multi-column grouped count, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_multi_column_grouped_numeric_aggregate_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-sum-multi.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
                "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp_a INTEGER, grp_b INTEGER, n INTEGER, body TEXT)",
            )
            .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3, $4, $5)")
            .expect("prepare insert");
        for i in 0_i64..96_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i % 2),
                        Value::Int64(i % 3),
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
        .execute("SELECT grp_a, grp_b, COUNT(*), SUM(n) FROM seeded GROUP BY grp_a, grp_b")
        .expect("multi-column grouped aggregate");
    assert_eq!(result.rows().len(), 6);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(16),
            Value::Int64(720)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(16),
            Value::Int64(736)
        ]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[
            Value::Int64(0),
            Value::Int64(2),
            Value::Int64(16),
            Value::Int64(752)
        ]
    );
    assert_eq!(
        result.rows()[3].values(),
        &[
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(16),
            Value::Int64(768)
        ]
    );
    assert_eq!(
        result.rows()[4].values(),
        &[
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(16),
            Value::Int64(784)
        ]
    );
    assert_eq!(
        result.rows()[5].values(),
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(16),
            Value::Int64(800)
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after multi-column grouped aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected multi-column paged grouped aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after multi-column grouped aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after multi-column paged grouped aggregate, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_expression_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-expression-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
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
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");

    let result = db
        .execute("SELECT n + 1 AS next_n FROM seeded ORDER BY n LIMIT 1")
        .expect("arithmetic projection");
    assert_eq!(scalar_i64(&result), 1);

    let json_after_arithmetic = db
        .inspect_storage_state_json()
        .expect("json after arithmetic projection");
    assert!(
        json_after_arithmetic.contains("\"loaded_table_count\":0"),
        "expected paged arithmetic projection to avoid materialization, got: {json_after_arithmetic}"
    );
    assert!(
        json_after_arithmetic.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after arithmetic projection, got: {json_after_arithmetic}"
    );
    assert!(
        json_after_arithmetic.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after arithmetic projection, got: {json_after_arithmetic}"
    );

    let upper_result = db
        .execute("SELECT UPPER(name) FROM seeded ORDER BY name LIMIT 1")
        .expect("function projection");
    assert_eq!(scalar_text(&upper_result), "NAME-000");

    let offset_result = db
        .execute("SELECT n + 1 AS next_n FROM seeded ORDER BY n DESC LIMIT 2 OFFSET 1")
        .expect("offset arithmetic projection");
    assert_eq!(offset_result.rows().len(), 2);
    assert_eq!(offset_result.rows()[0].values(), &[Value::Int64(95)]);
    assert_eq!(offset_result.rows()[1].values(), &[Value::Int64(94)]);

    let json_after_function = db
        .inspect_storage_state_json()
        .expect("json after function projection");
    assert!(
        json_after_function.contains("\"loaded_table_count\":0"),
        "expected paged function projection to avoid materialization, got: {json_after_function}"
    );
    assert!(
        json_after_function.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after function projection, got: {json_after_function}"
    );
    assert!(
        json_after_function.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after function projection, got: {json_after_function}"
    );
}

#[test]
fn paged_row_storage_projection_multi_order_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-projection-multi-order.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, body TEXT)",
        )
        .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for (id, grp, n) in [(0_i64, 0_i64, 2_i64), (1, 0, 1), (2, 1, 2), (3, 1, 1)] {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Int64(grp),
                        Value::Int64(n),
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
        .execute("SELECT grp, n FROM seeded ORDER BY grp DESC, n ASC LIMIT 3")
        .expect("projection multi-order");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(1)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(0), Value::Int64(1)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after projection multi-order");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged projection multi-order to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after projection multi-order, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after projection multi-order, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_virtual_generated_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-virtual-generated-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (
                    id INTEGER PRIMARY KEY,
                    qty INTEGER,
                    price FLOAT64,
                    total FLOAT64 GENERATED ALWAYS AS (price * qty) VIRTUAL,
                    body TEXT
                )",
        )
        .expect("create seeded");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO seeded (id, qty, price, body) VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for i in 0_i64..32_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i + 1),
                        Value::Float64(1.5),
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
        .execute("SELECT id, total FROM seeded WHERE id >= 2 AND id < 4 ORDER BY id")
        .expect("virtual generated projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Float64(4.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(3), Value::Float64(6.0)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after generated projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected virtual generated projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after generated projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after generated projection, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_filtered_expression_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-filtered-expression-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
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
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");
    let result = db
        .execute("SELECT n + 1 AS next_n FROM seeded WHERE n >= 10 AND n <= 12 ORDER BY n LIMIT 1")
        .expect("filtered arithmetic projection");
    assert_eq!(scalar_i64(&result), 11);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after filtered arithmetic projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged filtered expression projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after filtered expression projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after filtered expression projection, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_distinct_expression_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-distinct-expression-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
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
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");
    let result = db
        .execute("SELECT DISTINCT UPPER(name) FROM seeded")
        .expect("distinct expression projection");
    assert_eq!(result.rows().len(), 4);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after distinct expression projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged distinct expression projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after distinct expression projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged distinct expression projection, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_distinct_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-distinct-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, body TEXT)")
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
                        Value::Int64(i % 4),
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
        .execute("SELECT DISTINCT grp FROM seeded")
        .expect("paged distinct projection");
    assert_eq!(result.rows().len(), 4);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after paged distinct projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged distinct projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after distinct projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged distinct projection, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_ordered_distinct_projection_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-ordered-distinct-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, body TEXT)")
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
                        Value::Int64(i % 4),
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
        .execute("SELECT DISTINCT grp FROM seeded ORDER BY grp DESC LIMIT 2 OFFSET 1")
        .expect("ordered paged distinct projection");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(1)]);

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after ordered paged distinct projection");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected ordered paged distinct projection to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after ordered distinct projection, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after ordered paged distinct projection, got: {json_after}"
    );
}

#[test]
fn reader_handle_refreshes_after_external_checkpoint() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("checkpoint-refresh.ddb");
    let config = DbConfig::default();

    let setup = Db::open_or_create(&path, config.clone()).expect("open setup");
    setup
        .execute("CREATE TABLE t (id INTEGER)")
        .expect("create table");
    setup.begin_transaction().expect("begin seed txn");
    for i in 0_i64..100_i64 {
        setup
            .execute_with_params("INSERT INTO t VALUES ($1)", &[Value::Int64(i)])
            .expect("seed insert");
    }
    setup.commit_transaction().expect("commit seed");
    drop(setup);

    let reader = Db::open_or_create(&path, config.clone()).expect("open reader");
    assert_eq!(
        scalar_i64(
            &reader
                .execute("SELECT COUNT(*) FROM t")
                .expect("reader count before")
        ),
        100
    );

    let writer = Db::open_or_create(&path, config).expect("open writer");
    writer.begin_transaction().expect("begin writer txn");
    for i in 100_i64..200_i64 {
        writer
            .execute_with_params("INSERT INTO t VALUES ($1)", &[Value::Int64(i)])
            .expect("writer insert");
    }
    writer.commit_transaction().expect("commit writer");
    writer.checkpoint().expect("checkpoint writer");

    assert_eq!(
        scalar_i64(
            &reader
                .execute("SELECT COUNT(*) FROM t")
                .expect("reader count after")
        ),
        200
    );
}

#[test]
fn checkpoint_with_active_reader_retains_wal_versions_until_reader_drops() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-active-reader-retains-wal.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    db.execute("CREATE TABLE t (id INTEGER, val TEXT)")
        .expect("create table");
    for i in 0..512_i64 {
        db.execute_with_params(
            "INSERT INTO t VALUES ($1, $2)",
            &[Value::Int64(i), Value::Text("x".repeat(128))],
        )
        .expect("insert row");
    }

    assert!(
        db.inner.wal.version_count().expect("version count before") > 0,
        "expected inserts to populate the WAL before checkpoint"
    );

    let reader = db.inner.wal.begin_reader().expect("begin reader");
    db.checkpoint().expect("checkpoint with active reader");
    assert!(
        db.inner
            .wal
            .version_count()
            .expect("version count with reader")
            > 0,
        "checkpoint should retain WAL versions while a reader is active"
    );

    drop(reader);
    db.checkpoint().expect("checkpoint after reader drop");
    assert_eq!(
        db.inner
            .wal
            .version_count()
            .expect("version count after reader"),
        0,
        "checkpoint should truncate WAL after active readers are gone"
    );
}

#[test]
fn same_handle_explicit_txn_can_commit_after_checkpoint_truncates_wal() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("checkpoint-explicit-txn-rebase.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    db.execute("INSERT INTO t VALUES (1, 'before-checkpoint')")
        .expect("insert before checkpoint");
    db.checkpoint().expect("checkpoint");
    assert_eq!(
        db.inner.wal.latest_snapshot(),
        0,
        "checkpoint should truncate WAL"
    );

    db.begin_transaction().expect("begin transaction");
    db.execute("INSERT INTO t VALUES (2, 'after-checkpoint')")
        .expect("insert after checkpoint");
    db.commit_transaction()
        .expect("commit transaction after checkpoint");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        2
    );
}

#[test]
fn same_handle_prepared_explicit_txn_can_commit_after_checkpoint_truncates_wal() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-prepared-explicit-txn-rebase.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");
    db.execute("INSERT INTO t VALUES (1, 'before-checkpoint')")
        .expect("insert before checkpoint");
    db.checkpoint().expect("checkpoint");
    assert_eq!(
        db.inner.wal.latest_snapshot(),
        0,
        "checkpoint should truncate WAL"
    );

    db.begin_transaction().expect("begin transaction");
    let prepared = db
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    prepared
        .execute(&[Value::Int64(2), Value::Text("after-checkpoint".to_string())])
        .expect("execute prepared insert after checkpoint");
    db.commit_transaction()
        .expect("commit prepared transaction after checkpoint");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        2
    );
}

#[test]
fn prepared_after_schema_change_in_shared_transaction_uses_current_transaction_schema() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("shared-txn-schema-change-prepare.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");

    db.begin_transaction().expect("begin transaction");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("create table in shared transaction");

    let prepared = db
        .prepare("INSERT INTO t VALUES ($1)")
        .expect("prepare insert after schema change");

    {
        let txn = db.inner.sql_txn.lock().expect("lock sql transaction");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            prepared.schema_cookie, state.runtime.catalog.schema_cookie,
            "prepared insert should capture the shared transaction schema cookie"
        );
        assert_eq!(
            prepared.temp_schema_cookie, state.runtime.temp_schema_cookie,
            "prepared insert should capture the shared transaction temp schema cookie"
        );
    }

    prepared
        .execute(&[Value::Int64(1)])
        .expect("execute prepared insert after schema change");
    db.commit_transaction().expect("commit transaction");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        1
    );
}

#[test]
fn shared_wal_registry_entry_is_removed_when_last_handle_drops() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("shared-wal-registry-cleanup.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER)")
        .expect("create table");

    let canonical_path = crate::vfs::VfsHandle::for_path(&path)
        .canonicalize_path(&path)
        .expect("canonicalize path");
    assert!(crate::wal::shared::has_registry_entry_for_tests(
        &canonical_path
    ));

    drop(db);

    let deadline = Instant::now() + Duration::from_secs(2);
    while crate::wal::shared::has_registry_entry_for_tests(&canonical_path)
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(!crate::wal::shared::has_registry_entry_for_tests(
        &canonical_path
    ));
}

#[test]
fn checkpoint_preserves_unchanged_table_payload_pages() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("checkpoint-unchanged-table-payload.ddb");
    let config = DbConfig::default();

    let setup = Db::open_or_create(&path, config.clone()).expect("open setup");
    setup
        .execute("CREATE TABLE initial (id INTEGER, val TEXT)")
        .expect("create initial table");
    setup
        .execute_with_params(
            "INSERT INTO initial VALUES ($1, $2)",
            &[Value::Int64(1), Value::Text("seed".to_string())],
        )
        .expect("seed initial row");
    setup.checkpoint().expect("checkpoint setup");
    drop(setup);

    let writer = Db::open_or_create(&path, config).expect("open writer");
    writer
        .execute("CREATE TABLE new_table (id INTEGER, val TEXT)")
        .expect("create new table");
    writer.begin_transaction().expect("begin writer txn");
    for i in 0_i64..100_i64 {
        writer
            .execute_with_params(
                "INSERT INTO new_table VALUES ($1, $2)",
                &[Value::Int64(i), Value::Text(format!("value-{i}"))],
            )
            .expect("insert new row");
    }
    writer.commit_transaction().expect("commit writer");
    writer.checkpoint().expect("checkpoint writer");
    drop(writer);

    let reopened = Db::open_or_create(&path, DbConfig::default()).expect("reopen database");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT COUNT(*) FROM initial")
                .expect("count initial rows after checkpoint")
        ),
        1
    );
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT COUNT(*) FROM new_table")
                .expect("count new rows after checkpoint")
        ),
        100
    );
}

#[test]
fn schema_snapshot_projects_rich_schema_metadata() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
        .expect("create parent table");
    db.execute(
        "CREATE TABLE child (
                id INT PRIMARY KEY,
                parent_id INT REFERENCES parent(id) ON DELETE CASCADE ON UPDATE SET NULL,
                qty INT CHECK (qty > 0),
                price FLOAT64 NOT NULL,
                total_stored FLOAT64 GENERATED ALWAYS AS (price * qty) STORED,
                total_virtual FLOAT64 GENERATED ALWAYS AS (price * qty) VIRTUAL,
                CONSTRAINT child_parent_positive CHECK (parent_id IS NULL OR parent_id > 0),
                CHECK (qty < 1000)
            )",
    )
    .expect("create child table");
    db.execute("INSERT INTO parent VALUES (1)")
        .expect("insert parent row");
    db.execute("INSERT INTO child (id, parent_id, qty, price) VALUES (1, 1, 5, 3.0)")
        .expect("insert child row");

    db.execute("CREATE TEMP TABLE temp_data (id INT PRIMARY KEY)")
        .expect("create temp table");
    db.execute("INSERT INTO temp_data VALUES (7)")
        .expect("insert temp row");
    db.execute("CREATE VIEW child_view AS SELECT id, parent_id FROM child")
        .expect("create view");
    db.execute("CREATE TEMP VIEW temp_child_ids AS SELECT id FROM temp_data")
        .expect("create temp view");
    db.execute("CREATE INDEX child_parent_partial ON child(parent_id) WHERE parent_id IS NOT NULL")
        .expect("create partial index");
    db.execute(
            "CREATE TRIGGER child_after_insert AFTER INSERT ON child FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO parent VALUES (999)')",
        )
        .expect("create table trigger");
    db.execute(
            "CREATE TRIGGER child_view_insert INSTEAD OF INSERT ON child_view FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO child (id, parent_id, qty, price) VALUES (2000, NULL, 1, 1.0)')",
        )
        .expect("create view trigger");

    let snapshot = db.get_schema_snapshot().expect("schema snapshot");
    assert_eq!(snapshot.snapshot_version, 1);

    let child = snapshot
        .tables
        .iter()
        .find(|table| table.name == "child")
        .expect("child table in snapshot");
    assert!(!child.temporary);
    assert_eq!(child.row_count, 1);
    assert!(child.ddl.contains("CREATE TABLE \"child\""));
    assert!(
        child
            .checks
            .iter()
            .any(|check| check.name.as_deref() == Some("child_parent_positive"))
    );
    assert!(child.checks.iter().any(|check| check.name.is_none()));
    assert!(
        child
            .foreign_keys
            .iter()
            .any(|fk| fk.on_delete == "CASCADE" && fk.on_update == "SET NULL")
    );

    let qty_column = child
        .columns
        .iter()
        .find(|column| column.name == "qty")
        .expect("qty column");
    assert!(qty_column.checks.iter().any(|check| check.name.is_none()));

    let stored = child
        .columns
        .iter()
        .find(|column| column.name == "total_stored")
        .expect("stored generated column");
    assert_eq!(stored.generated_sql.as_deref(), Some("(price * qty)"));
    assert!(stored.generated_stored);

    let virtual_column = child
        .columns
        .iter()
        .find(|column| column.name == "total_virtual")
        .expect("virtual generated column");
    assert_eq!(
        virtual_column.generated_sql.as_deref(),
        Some("(price * qty)")
    );
    assert!(!virtual_column.generated_stored);

    let temp_table = snapshot
        .tables
        .iter()
        .find(|table| table.name == "temp_data")
        .expect("temp table in snapshot");
    assert!(temp_table.temporary);
    assert_eq!(temp_table.row_count, 1);
    assert!(temp_table.ddl.contains("CREATE TEMP TABLE"));

    let temp_view = snapshot
        .views
        .iter()
        .find(|view| view.name == "temp_child_ids")
        .expect("temp view in snapshot");
    assert!(temp_view.temporary);
    assert!(temp_view.ddl.contains("CREATE TEMP VIEW"));

    let partial_index = snapshot
        .indexes
        .iter()
        .find(|index| index.name == "child_parent_partial")
        .expect("partial index in snapshot");
    assert_eq!(
        partial_index.predicate_sql.as_deref(),
        Some("parent_id IS NOT NULL")
    );
    assert!(partial_index.ddl.contains("WHERE parent_id IS NOT NULL"));

    let table_trigger = snapshot
        .triggers
        .iter()
        .find(|trigger| trigger.name == "child_after_insert")
        .expect("table trigger in snapshot");
    assert_eq!(table_trigger.target_kind, "table");
    assert_eq!(table_trigger.timing, "after");
    assert_eq!(table_trigger.events, vec!["insert".to_string()]);
    assert_eq!(table_trigger.events_mask, 1);
    assert!(table_trigger.for_each_row);
    assert!(!table_trigger.temporary);
    assert!(table_trigger.ddl.contains("CREATE TRIGGER"));

    let view_trigger = snapshot
        .triggers
        .iter()
        .find(|trigger| trigger.name == "child_view_insert")
        .expect("view trigger in snapshot");
    assert_eq!(view_trigger.target_kind, "view");
    assert_eq!(view_trigger.timing, "instead_of");
}

