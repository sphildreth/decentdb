#[test]
fn simple_grouped_count_expr_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-count-expr.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [(0, 0, "1"), (1, 0, "NULL"), (2, 1, "5"), (3, 1, "7")] {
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
            "SELECT grp, COUNT(n) AS present, COUNT(n + 1) AS shifted \
                 FROM seeded GROUP BY grp HAVING COUNT(n) >= 1 \
                 ORDER BY present DESC, grp ASC",
        )
        .expect("grouped count expr");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(1), Value::Int64(1)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped count expr");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped count expr to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped count expr, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped count expr, got: {json_after}"
    );
}

#[test]
fn simple_grouped_count_distinct_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-count-distinct.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [
            (0, 0, "1"),
            (1, 0, "1"),
            (2, 0, "NULL"),
            (3, 1, "2"),
            (4, 1, "3"),
            (5, 1, "3"),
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
            "SELECT grp, COUNT(DISTINCT n) AS uniq, COUNT(DISTINCT n + 1) AS shifted \
                 FROM seeded GROUP BY grp HAVING COUNT(DISTINCT n) >= 1 \
                 ORDER BY uniq DESC, grp ASC",
        )
        .expect("grouped count distinct");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(1), Value::Int64(1)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped count distinct");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped count distinct to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped count distinct, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped count distinct, got: {json_after}"
    );
}

#[test]
fn simple_grouped_numeric_distinct_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("deferred-grouped-numeric-distinct.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [
            (0, 0, 1),
            (1, 0, 1),
            (2, 0, 2),
            (3, 1, 2),
            (4, 1, 3),
            (5, 1, 3),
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
            "SELECT grp, SUM(DISTINCT n) AS total, AVG(DISTINCT n + 1) AS shifted_avg \
                 FROM seeded GROUP BY grp HAVING SUM(DISTINCT n) >= 3 \
                 ORDER BY total DESC, grp ASC",
        )
        .expect("grouped numeric distinct");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(5), Value::Float64(3.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(3), Value::Float64(2.5)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped numeric distinct");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped numeric distinct to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped numeric distinct, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped numeric distinct, got: {json_after}"
    );
}

#[test]
fn simple_grouped_having_only_aggregate_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-having-only-aggregate.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .expect("create seeded");
        for (id, grp, n) in [(0, 0, 1), (1, 0, 4), (2, 1, 1)] {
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
            "SELECT grp, COUNT(*) AS c FROM seeded \
                 GROUP BY grp HAVING SUM(n) >= 3 ORDER BY grp ASC",
        )
        .expect("grouped having-only aggregate");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped having-only aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped having-only aggregate to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped having-only aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped having-only aggregate, got: {json_after}"
    );
}

#[test]
fn simple_grouped_count_with_expression_filter_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-count-expression-filter.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, m INTEGER)",
        )
        .expect("create seeded");
        for (id, grp, n, m) in [(0, 0, 1, 1), (1, 0, 2, 4), (2, 1, 3, 1), (3, 1, 1, 0)] {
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
            "SELECT grp, COUNT(*) AS c FROM seeded \
                 WHERE n + m >= 5 GROUP BY grp ORDER BY grp ASC",
        )
        .expect("grouped count with expression filter");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(1)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped count with expression filter");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped count with expression filter to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped count with expression filter, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped count with expression filter, got: {json_after}"
    );
}

#[test]
fn simple_grouped_numeric_with_expression_filter_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-numeric-expression-filter.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, m INTEGER)",
        )
        .expect("create seeded");
        for (id, grp, n, m) in [(0, 0, 1, 1), (1, 0, 2, 4), (2, 1, 3, 1), (3, 1, 1, 0)] {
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
            "SELECT grp, SUM(n) AS total FROM seeded \
                 WHERE n + m >= 4 GROUP BY grp ORDER BY grp ASC",
        )
        .expect("grouped numeric with expression filter");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(3)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped numeric with expression filter");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped numeric with expression filter to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped numeric with expression filter, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped numeric with expression filter, got: {json_after}"
    );
}

#[test]
fn simple_grouped_total_variance_bool_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("deferred-grouped-total-variance-bool.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute(
            "CREATE TABLE seeded (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER, flag BOOLEAN)",
        )
        .expect("create seeded");
        for (id, grp, n, flag) in [
            (0, 0, 1, true),
            (1, 0, 1, true),
            (2, 0, 3, false),
            (3, 1, 2, true),
            (4, 1, 4, true),
        ] {
            db.execute(&format!(
                "INSERT INTO seeded (id, grp, n, flag) VALUES ({id}, {grp}, {n}, {flag})"
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen with defer");
    let result = db
        .execute(
            "SELECT grp, TOTAL(DISTINCT n) AS total_n, VAR_SAMP(DISTINCT n) AS spread, \
                 BOOL_AND(DISTINCT flag) AS all_true \
                 FROM seeded GROUP BY grp HAVING TOTAL(DISTINCT n) >= 4 ORDER BY grp ASC",
        )
        .expect("grouped total variance bool");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Float64(4.0),
            Value::Float64(2.0),
            Value::Bool(false),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Float64(6.0),
            Value::Float64(2.0),
            Value::Bool(true),
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped total variance bool");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped total variance bool to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected deferred table to remain deferred after grouped total variance bool, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after grouped total variance bool, got: {json_after}"
    );
}

#[test]
fn defer_table_materialization_false_preserves_eager_load_at_open() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("eager-load.ddb");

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

    let db = Db::open_or_create(
        &path,
        DbConfig {
            defer_table_materialization: false,
            ..DbConfig::default()
        },
    )
    .expect("reopen with eager load");

    let json_open = db.inspect_storage_state_json().expect("json snapshot");
    assert!(
        json_open.contains("\"deferred_table_count\":0"),
        "expected zero deferred tables at open, got: {json_open}"
    );
    assert!(
        json_open.contains("\"rows_in_memory_count\":50"),
        "expected eager load to materialize rows at open, got: {json_open}"
    );
}

#[test]
fn per_table_load_matches_mixed_case_identifiers_case_insensitively() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("mixed-case.ddb");

    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE \"ArtistStaging\" (id INTEGER PRIMARY KEY, name TEXT)")
            .expect("create mixed-case table");
        db.execute("INSERT INTO \"ArtistStaging\" VALUES (1, 'alpha')")
            .expect("insert seed row");
        db.checkpoint().expect("checkpoint before close");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen");
    let json_open = db.inspect_storage_state_json().expect("json at open");
    assert!(
        json_open.contains("\"deferred_table_count\":1"),
        "expected deferred table at open, got: {json_open}"
    );

    let result = db
        .execute("SELECT UPPER(name) FROM ArtistStaging ORDER BY name LIMIT 1")
        .expect("query mixed-case table from unquoted SQL");
    assert_eq!(scalar_text(&result), "ALPHA");

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0,"),
        "expected mixed-case expression projection to stay deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1}"),
        "expected mixed-case table to remain deferred after query, got: {json_after}"
    );
}

/// ADR 0143 Phase B: per-table on-demand load - query only small table
/// should not materialize the large table.
#[test]
fn per_table_load_skips_large_table() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("per-table.ddb");

    // Seed the DB with both tables - small and large
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE small (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create small");
        db.execute("CREATE TABLE large (id INTEGER PRIMARY KEY, data TEXT)")
            .expect("create large");

        for i in 0..10 {
            db.execute(&format!("INSERT INTO small (id, n) VALUES ({i}, {i})"))
                .expect("insert small");
        }
        db.checkpoint().expect("checkpoint small");
        for i in 0..1000 {
            let data = format!("data-{}", i);
            db.execute(&format!(
                "INSERT INTO large (id, data) VALUES ({i}, '{}')",
                data
            ))
            .expect("insert large");
        }
        db.checkpoint().expect("checkpoint before close");
    }

    // Re-open with deferred materialization
    let cfg = DbConfig {
        defer_table_materialization: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, cfg).expect("reopen with defer");

    // At open, both tables should be deferred
    let json_open = db.inspect_storage_state_json().expect("json at open");
    assert!(
        json_open.contains("\"deferred_table_count\":2"),
        "expected 2 deferred tables at open, got: {json_open}"
    );

    // Query only the small table with a single-table expression
    // projection. The deferred expression path should answer from
    // persisted bytes without loading either table.
    let result = db
        .execute("SELECT n + 1 FROM small ORDER BY n LIMIT 1")
        .expect("query small");
    assert_eq!(scalar_i64(&result), 1);

    // After query both tables should still be deferred because the
    // executor streamed from persisted bytes instead of materializing
    // `small`. Use precise field assertions (with trailing comma) to
    // avoid the substring-match bug where `:10` matches `:1010`.
    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"deferred_table_count\":2}"),
        "expected both tables to remain deferred after small-only query, got: {json_after}"
    );
    assert!(
        json_after.contains("\"loaded_table_count\":0,"),
        "expected zero loaded tables after small-only query, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0,"),
        "expected zero resident rows after deferred expression projection, got: {json_after}"
    );
}

/// ADR 0143 Phase B+: safe expression subqueries can now stay on the
/// snapshot-local row-source path instead of forcing a live-runtime
/// load-all fallback.
#[test]
fn per_table_load_keeps_runtime_deferred_for_safe_subquery() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("subq.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("create db");
        db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create a");
        db.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create b");
        for i in 0..3 {
            db.execute(&format!("INSERT INTO a VALUES ({i},{i})"))
                .expect("ins a");
            db.execute(&format!("INSERT INTO b VALUES ({i},{i})"))
                .expect("ins b");
        }
        db.checkpoint().expect("checkpoint");
    }
    let cfg = DbConfig {
        defer_table_materialization: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, cfg).expect("reopen");
    db.execute("SELECT COUNT(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.n = a.n)")
        .expect("query with subquery");
    let json = db.inspect_storage_state_json().expect("json");
    assert!(
        json.contains("\"deferred_table_count\":2"),
        "expected both tables to remain deferred after safe subquery execution, got: {json}"
    );
    assert!(
        json.contains("\"loaded_table_count\":0,"),
        "expected safe subquery execution to avoid live-runtime table loads, got: {json}"
    );
}

#[test]
fn paged_row_storage_mixed_update_and_append_in_transaction_persists_update() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("mixed-update-append.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE ef_batch_entities (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create table");
        db.execute("INSERT INTO ef_batch_entities (name) VALUES ('pre-existing')")
            .expect("insert seed row");
    }

    {
        let db = Db::open_or_create(&path, config.clone()).expect("reopen db");
        db.begin_transaction().expect("begin transaction");
        db.execute("UPDATE ef_batch_entities SET name = 'updated' WHERE id = 1")
            .expect("update seed row");
        for i in 0..5 {
            db.execute(&format!(
                "INSERT INTO ef_batch_entities (name) VALUES ('add{i}')"
            ))
            .expect("insert appended row");
        }
        db.commit_transaction().expect("commit transaction");
    }

    let db = Db::open_or_create(&path, config).expect("reopen verify db");
    let count = db
        .execute("SELECT COUNT(*) FROM ef_batch_entities")
        .expect("count rows");
    assert_eq!(scalar_i64(&count), 6);

    let names = db
        .execute("SELECT name FROM ef_batch_entities ORDER BY id")
        .expect("read names");
    let names = names
        .rows()
        .iter()
        .map(|row| match &row.values()[0] {
            Value::Text(value) => value.as_str(),
            other => panic!("expected TEXT value, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(names, ["updated", "add0", "add1", "add2", "add3", "add4"]);
}

#[test]
fn paged_row_storage_alter_table_add_column_materializes_rows() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-alter-table.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE migration_contacts (id INTEGER PRIMARY KEY, display_name TEXT NOT NULL)",
        )
        .expect("create table");
        db.execute("INSERT INTO migration_contacts (display_name) VALUES ('Alice')")
            .expect("insert seed row");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("ALTER TABLE migration_contacts ADD slug TEXT NOT NULL DEFAULT 'pending'")
        .expect("add defaulted column");

    let row = db
        .execute("SELECT display_name, slug FROM migration_contacts WHERE id = 1")
        .expect("read altered row");
    assert_eq!(row.rows()[0].values()[0], Value::Text("Alice".to_string()));
    assert_eq!(
        row.rows()[0].values()[1],
        Value::Text("pending".to_string())
    );
}

#[test]
fn paged_row_storage_grouped_query_after_reopen_stays_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-grouped-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)")
            .expect("create sales");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO sales VALUES ($1, $2, $3)")
            .expect("prepare");
        let regions = ["east", "west", "north", "south"];
        for i in 0_i64..200_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Text(regions[(i as usize) % 4].to_string()),
                        Value::Int64((i % 50) + 1),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT region, GROUP_CONCAT(amount) AS amounts \
                 FROM sales GROUP BY region ORDER BY region",
        )
        .expect("grouped query after reopen");
    assert_eq!(result.rows().len(), 4);

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped query to re-defer sales after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected sales to be deferred again after grouped query, got: {json_after}"
    );
}

/// D-E1: Reopen-time grouped query with HAVING + ORDER BY on a paged table.
#[test]
fn paged_row_storage_grouped_having_order_by_after_reopen_stays_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-having-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, total INTEGER)")
            .expect("create orders");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO orders VALUES ($1, $2, $3)")
            .expect("prepare");
        let customers = ["alice", "bob", "carol"];
        for i in 0_i64..150_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Text(customers[(i as usize) % 3].to_string()),
                        Value::Int64((i % 100) + 10),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT customer, SUM(total) AS grand_total FROM orders \
                 GROUP BY customer HAVING SUM(total) > 2000 ORDER BY grand_total DESC",
        )
        .expect("grouped having query after reopen");
    assert!(!result.rows().is_empty());

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped HAVING query to re-defer orders after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected orders to be deferred again after grouped HAVING query, got: {json_after}"
    );
}

/// D-E1: Grouped query after reopen (autocommit path).
#[test]
fn paged_row_storage_grouped_query_autocommit_after_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-grouped-autocommit.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, kind TEXT, ts INTEGER)")
            .expect("create events");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO events VALUES ($1, $2, $3)")
            .expect("prepare");
        let kinds = ["login", "logout", "click", "view"];
        for i in 0_i64..120_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Text(kinds[(i as usize) % 4].to_string()),
                        Value::Int64(1700000000 + i * 60),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute("SELECT kind, COUNT(*) AS cnt FROM events GROUP BY kind ORDER BY kind")
        .expect("grouped query after reopen");
    assert_eq!(result.rows().len(), 4);

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected grouped query to keep events deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected events to remain deferred after grouped query, got: {json_after}"
    );
}

/// D-E1: Mixed aggregate projection not handled by current specialization
/// (GROUP_CONCAT + COUNT) exercises the general grouped path.
#[test]
fn paged_row_storage_mixed_aggregate_grouped_after_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-mixed-aggregate.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, level TEXT, msg TEXT)")
            .expect("create logs");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO logs VALUES ($1, $2, $3)")
            .expect("prepare");
        let levels = ["INFO", "WARN", "ERROR"];
        for i in 0_i64..90_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Text(levels[(i as usize) % 3].to_string()),
                        Value::Text(format!("message {}", i)),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT level, COUNT(*) AS cnt, GROUP_CONCAT(msg) AS messages \
                 FROM logs GROUP BY level ORDER BY level",
        )
        .expect("mixed aggregate grouped query after reopen");
    assert_eq!(result.rows().len(), 3);

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected mixed aggregate grouped query to re-defer logs after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected logs to be deferred again after mixed aggregate query, got: {json_after}"
    );
}

/// D-E2: Reopen-time INNER JOIN on paged tables stays deferred.
#[test]
fn paged_row_storage_inner_join_after_reopen_stays_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-inner-join-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)")
            .expect("create authors");
        db.execute("CREATE TABLE books (id INTEGER PRIMARY KEY, author_id INTEGER, title TEXT)")
            .expect("create books");
        for i in 0_i64..50_i64 {
            db.execute(&format!(
                "INSERT INTO authors VALUES ({}, 'author {}')",
                i + 1,
                i
            ))
            .expect("insert author");
        }
        for i in 0_i64..200_i64 {
            db.execute(&format!(
                "INSERT INTO books VALUES ({}, {}, 'book {}')",
                i + 1,
                (i % 50) + 1,
                i
            ))
            .expect("insert book");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT a.name, b.title FROM authors a INNER JOIN books b \
                 ON a.id = b.author_id ORDER BY a.name, b.title",
        )
        .expect("inner join after reopen");
    assert_eq!(result.rows().len(), 200);

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected inner join to re-defer tables after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both tables deferred after inner join, got: {json_after}"
    );
}

/// D-E2: Reopen-time LEFT JOIN on paged tables stays deferred.
#[test]
fn paged_row_storage_left_join_after_reopen_stays_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-left-join-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE deps (id INTEGER PRIMARY KEY, name TEXT)")
            .expect("create deps");
        db.execute("CREATE TABLE packages (id INTEGER PRIMARY KEY, dep_id INTEGER, version TEXT)")
            .expect("create packages");
        for i in 0_i64..30_i64 {
            db.execute(&format!("INSERT INTO deps VALUES ({}, 'dep {}')", i + 1, i))
                .expect("insert dep");
        }
        for i in 0_i64..100_i64 {
            db.execute(&format!(
                "INSERT INTO packages VALUES ({}, {}, '1.{}')",
                i + 1,
                (i % 30) + 1,
                i
            ))
            .expect("insert package");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT d.name, p.version FROM deps d LEFT JOIN packages p \
                 ON d.id = p.dep_id ORDER BY d.name, p.version",
        )
        .expect("left join after reopen");
    assert!(!result.rows().is_empty());

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected left join to re-defer tables after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both tables deferred after left join, got: {json_after}"
    );
}

/// D-E2: Reopen-time JOIN USING on paged tables stays deferred.
#[test]
fn paged_row_storage_join_using_after_reopen_stays_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-join-using-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            .expect("create users");
        db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, amount INTEGER)")
            .expect("create orders");
        for i in 0_i64..20_i64 {
            db.execute(&format!(
                "INSERT INTO users VALUES ({}, 'user {}')",
                i + 1,
                i
            ))
            .expect("insert user");
        }
        for i in 0_i64..80_i64 {
            db.execute(&format!(
                "INSERT INTO orders VALUES ({}, {}, {})",
                i + 1,
                (i % 20) + 1,
                (i % 100) + 10
            ))
            .expect("insert order");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT u.name, o.amount FROM users u INNER JOIN orders o \
                 ON u.id = o.user_id WHERE o.amount > 50 ORDER BY o.amount",
        )
        .expect("join with filter after reopen");
    assert!(!result.rows().is_empty());

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected join with filter to re-defer tables after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both tables deferred after join with filter, got: {json_after}"
    );
}

/// D-E2: Reopen-time FULL JOIN on paged tables stays deferred.
#[test]
fn paged_row_storage_full_join_after_reopen_stays_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-full-join-reopen.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, val TEXT)")
            .expect("create t1");
        db.execute("CREATE TABLE t2 (id INTEGER PRIMARY KEY, val TEXT)")
            .expect("create t2");
        for i in 0_i64..10_i64 {
            db.execute(&format!("INSERT INTO t1 VALUES ({}, 't1-{}')", i + 1, i))
                .expect("insert t1");
        }
        for i in 5_i64..15_i64 {
            db.execute(&format!("INSERT INTO t2 VALUES ({}, 't2-{}')", i + 1, i))
                .expect("insert t2");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");

    let result = db
        .execute(
            "SELECT t1.val, t2.val FROM t1 FULL JOIN t2 ON t1.id = t2.id \
                 ORDER BY t1.val, t2.val",
        )
        .expect("full join after reopen");
    assert!(!result.rows().is_empty());

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected full join to re-defer tables after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both tables deferred after full join, got: {json_after}"
    );
}

#[test]
#[cfg(feature = "bench-internals")]
fn read_page_without_writer_skips_write_txn_lock() {
    use crate::benchmark;

    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("skip_write_txn_lock.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, val TEXT NOT NULL)")
        .expect("create table");
    {
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO t (id, val) VALUES ($1, 'a')")
            .expect("prepare");
        for i in 1..=10 {
            insert
                .execute_in(&mut txn, &[Value::Int64(i)])
                .expect("insert");
        }
        txn.commit().expect("commit");
    }
    db.checkpoint().expect("checkpoint");

    benchmark::reset_read_path_counters();
    for _ in 0..20 {
        let page = db
            .read_page(crate::storage::page::CATALOG_ROOT_PAGE_ID)
            .expect("read catalog root page");
        assert_eq!(page.len(), DbConfig::default().page_size as usize);
    }
    let counters = benchmark::take_read_path_counters();
    assert_eq!(
        counters.write_txn_lock_count, 0,
        "read path should skip write_txn lock when no writer is active"
    );
}

#[test]
#[cfg(feature = "bench-internals")]
fn read_page_for_snapshot_counts_held_snapshot_lock() {
    use crate::benchmark;

    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("held_snapshot_counter.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY)")
        .expect("create table");
    db.execute("INSERT INTO t VALUES (1)").expect("insert");
    db.checkpoint().expect("checkpoint");

    let token = db.hold_snapshot().expect("hold snapshot");
    benchmark::reset_read_path_counters();
    let page = db
        .read_page_for_snapshot(token, crate::storage::page::CATALOG_ROOT_PAGE_ID)
        .expect("read page for snapshot");
    assert_eq!(page.len(), DbConfig::default().page_size as usize);
    db.release_snapshot(token).expect("release snapshot");

    let counters = benchmark::take_read_path_counters();
    assert_eq!(counters.held_snapshots_lock_count, 1);
    assert_eq!(
        counters.write_txn_lock_count, 0,
        "held-snapshot read should still skip write_txn lock when no writer is active"
    );
}

#[derive(Debug, Default)]
struct FastReadCoordinationCounts {
    coordination_reads: AtomicU64,
    coordination_writes: AtomicU64,
    coordination_locks: AtomicU64,
    database_header_reads: AtomicU64,
    database_catalog_reads: AtomicU64,
}

impl FastReadCoordinationCounts {
    fn reset(&self) {
        self.coordination_reads.store(0, AtomicOrdering::Release);
        self.coordination_writes.store(0, AtomicOrdering::Release);
        self.coordination_locks.store(0, AtomicOrdering::Release);
        self.database_header_reads.store(0, AtomicOrdering::Release);
        self.database_catalog_reads
            .store(0, AtomicOrdering::Release);
    }
}

#[derive(Debug)]
struct FastReadCountingVfs {
    inner: crate::vfs::os::OsVfs,
    counts: Arc<FastReadCoordinationCounts>,
}

impl FastReadCountingVfs {
    fn new(counts: Arc<FastReadCoordinationCounts>) -> Self {
        Self {
            inner: crate::vfs::os::OsVfs,
            counts,
        }
    }
}

impl crate::vfs::Vfs for FastReadCountingVfs {
    fn open(
        &self,
        path: &Path,
        mode: crate::vfs::OpenMode,
        kind: crate::vfs::FileKind,
    ) -> Result<Arc<dyn crate::vfs::VfsFile>> {
        let inner = crate::vfs::Vfs::open(&self.inner, path, mode, kind)?;
        Ok(Arc::new(FastReadCountingFile {
            inner,
            counts: Arc::clone(&self.counts),
        }))
    }

    fn file_exists(&self, path: &Path) -> Result<bool> {
        crate::vfs::Vfs::file_exists(&self.inner, path)
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        crate::vfs::Vfs::remove_file(&self.inner, path)
    }

    fn canonicalize_path(&self, path: &Path) -> Result<std::path::PathBuf> {
        crate::vfs::Vfs::canonicalize_path(&self.inner, path)
    }

    fn supports_file_locks(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct FastReadCountingFile {
    inner: Arc<dyn crate::vfs::VfsFile>,
    counts: Arc<FastReadCoordinationCounts>,
}

impl crate::vfs::VfsFile for FastReadCountingFile {
    fn kind(&self) -> crate::vfs::FileKind {
        self.inner.kind()
    }

    fn path(&self) -> &Path {
        self.inner.path()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        match self.inner.kind() {
            crate::vfs::FileKind::Coordination => {
                self.counts
                    .coordination_reads
                    .fetch_add(1, AtomicOrdering::Relaxed);
            }
            crate::vfs::FileKind::Database if offset == 0 && buf.len() == DB_HEADER_SIZE => {
                self.counts
                    .database_header_reads
                    .fetch_add(1, AtomicOrdering::Relaxed);
            }
            crate::vfs::FileKind::Database
                if offset
                    == crate::storage::page::page_offset(
                        crate::storage::page::CATALOG_ROOT_PAGE_ID,
                        crate::storage::page::DEFAULT_PAGE_SIZE,
                    ) =>
            {
                self.counts
                    .database_catalog_reads
                    .fetch_add(1, AtomicOrdering::Relaxed);
            }
            _ => {}
        }
        self.inner.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        if self.inner.kind() == crate::vfs::FileKind::Coordination {
            self.counts
                .coordination_writes
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.inner.write_at(offset, buf)
    }

    fn write_all_at_many(&self, writes: &[(u64, &[u8])]) -> Result<()> {
        if self.inner.kind() == crate::vfs::FileKind::Coordination {
            self.counts.coordination_writes.fetch_add(
                u64::try_from(writes.len()).unwrap_or(u64::MAX),
                AtomicOrdering::Relaxed,
            );
        }
        self.inner.write_all_at_many(writes)
    }

    fn advise_sequential(&self) -> Result<()> {
        self.inner.advise_sequential()
    }

    fn sync_data(&self) -> Result<()> {
        self.inner.sync_data()
    }

    fn sync_metadata(&self) -> Result<()> {
        self.inner.sync_metadata()
    }

    fn file_size(&self) -> Result<u64> {
        self.inner.file_size()
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.inner.set_len(len)
    }

    fn try_lock_range(
        &self,
        offset: u64,
        len: u64,
        exclusive: bool,
    ) -> Result<Option<Box<dyn crate::vfs::VfsFileLock>>> {
        if self.inner.kind() == crate::vfs::FileKind::Coordination {
            self.counts
                .coordination_locks
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.inner.try_lock_range(offset, len, exclusive)
    }
}

fn fast_read_coordination_config() -> DbConfig {
    DbConfig {
        background_checkpoint_worker: false,
        wal_checkpoint_threshold_pages: 0,
        wal_checkpoint_threshold_bytes: 0,
        ..DbConfig::default()
    }
}

#[test]
fn fresh_create_uses_known_empty_runtime_without_reader_admission() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("fresh-create-empty-runtime.ddb");
    let counts = Arc::new(FastReadCoordinationCounts::default());
    let vfs =
        crate::vfs::VfsHandle::from_vfs(Arc::new(FastReadCountingVfs::new(Arc::clone(&counts))));
    let config = fast_read_coordination_config();

    let db = Db::create_with_vfs(&path, config.clone(), vfs.clone())?;
    let header = db.header_info()?;
    assert_eq!(header.schema_cookie, 0);
    assert_eq!(
        header.catalog_root_page_id,
        crate::storage::page::CATALOG_ROOT_PAGE_ID
    );
    let schema = db.get_schema_snapshot()?;
    assert_eq!(schema.schema_cookie, 0);
    assert!(schema.tables.is_empty());
    assert!(schema.views.is_empty());
    assert!(schema.indexes.is_empty());
    assert!(schema.triggers.is_empty());
    assert_eq!(db.inner.last_runtime_lsn.load(AtomicOrdering::Acquire), 0);
    assert_eq!(
        counts.database_catalog_reads.load(AtomicOrdering::Acquire),
        0,
        "the bootstrapped empty catalog is already known at create time"
    );
    assert_eq!(
        counts.coordination_writes.load(AtomicOrdering::Acquire),
        1,
        "fresh creation should initialize coordination in one header-and-slot write without reader-slot publication"
    );

    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)")?;
    db.execute("INSERT INTO items VALUES (1, 'survives')")?;
    assert_eq!(scalar_i64(&db.execute("SELECT COUNT(*) FROM items")?), 1);
    db.checkpoint_wal()?;
    drop(db);
    super::evict_shared_wal(&path)?;

    counts.reset();
    let reopened = Db::open_existing_with_vfs(&path, config, vfs)?;
    assert_eq!(
        scalar_i64(&reopened.execute("SELECT COUNT(*) FROM items")?),
        1
    );
    assert!(
        counts.database_catalog_reads.load(AtomicOrdering::Acquire) > 0,
        "an existing database must still load its persisted catalog"
    );
    Ok(())
}

#[test]
fn fresh_main_file_with_stale_wal_uses_recovery_runtime_load() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("fresh-main-stale-wal.ddb");
    let counts = Arc::new(FastReadCoordinationCounts::default());
    let vfs =
        crate::vfs::VfsHandle::from_vfs(Arc::new(FastReadCountingVfs::new(Arc::clone(&counts))));
    let config = fast_read_coordination_config();

    let db = Db::create_with_vfs(&path, config.clone(), vfs.clone())?;
    db.execute("CREATE TABLE retained (id INTEGER PRIMARY KEY, value TEXT)")?;
    db.execute("INSERT INTO retained VALUES (1, 'from wal')")?;
    let stale_wal_lsn = db.inner.wal.latest_snapshot();
    assert!(stale_wal_lsn > 0);
    drop(db);
    super::evict_shared_wal(&path)?;
    std::fs::remove_file(&path).expect("remove only the database main file");

    counts.reset();
    let recovered = Db::create_with_vfs(&path, config, vfs)?;
    assert!(
        recovered
            .inner
            .last_runtime_lsn
            .load(AtomicOrdering::Acquire)
            >= stale_wal_lsn,
        "recovered runtime must be loaded at or beyond the stale WAL snapshot"
    );
    assert_eq!(
        scalar_i64(&recovered.execute("SELECT COUNT(*) FROM retained")?),
        1
    );
    let recovered_schema_cookie = recovered.get_schema_snapshot()?.schema_cookie;
    assert_eq!(
        recovered_schema_cookie,
        recovered.current_schema_cookie_at_snapshot(recovered.inner.wal.latest_snapshot())?,
        "recovered runtime schema cookie must match page-1 at the recovered WAL snapshot"
    );
    assert!(
        recovered_schema_cookie > 0,
        "recovery must not reset the catalog schema cookie to the freshly initialized main header"
    );

    recovered.execute("INSERT INTO retained VALUES (2, 'post recovery dml')")?;
    let after_dml_schema_cookie = recovered.get_schema_snapshot()?.schema_cookie;
    assert_eq!(
        after_dml_schema_cookie, recovered_schema_cookie,
        "DML after recovery must preserve the recovered schema cookie"
    );
    assert_eq!(
        after_dml_schema_cookie,
        recovered.current_schema_cookie_at_snapshot(recovered.inner.wal.latest_snapshot())?,
        "post-recovery DML must keep runtime and page-1 schema cookies aligned"
    );

    recovered.execute("CREATE TABLE recovered_schema_cookie_advance (id INTEGER PRIMARY KEY)")?;
    let after_ddl_schema_cookie = recovered.get_schema_snapshot()?.schema_cookie;
    assert!(
        after_ddl_schema_cookie > after_dml_schema_cookie,
        "DDL after recovery must advance the recovered schema cookie monotonically"
    );
    assert_eq!(
        after_ddl_schema_cookie,
        recovered.current_schema_cookie_at_snapshot(recovered.inner.wal.latest_snapshot())?,
        "post-recovery DDL must keep runtime and page-1 schema cookies aligned"
    );
    assert!(
        counts.database_catalog_reads.load(AtomicOrdering::Acquire) > 0,
        "a recovered non-empty WAL must decode its catalog"
    );
    assert!(
        counts.coordination_writes.load(AtomicOrdering::Acquire) > 2,
        "stale-WAL recovery must retain normal reader-slot coordination"
    );
    Ok(())
}

#[test]
fn process_coordination_refreshes_independent_wal_handle() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("process_refresh.ddb");
    let config = DbConfig {
        background_checkpoint_worker: false,
        wal_checkpoint_threshold_pages: 0,
        wal_checkpoint_threshold_bytes: 0,
        ..DbConfig::default()
    };

    let db1 = Db::open_or_create(&path, config.clone())?;
    db1.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")?;
    super::evict_shared_wal(&path)?;
    let db2 = Db::open_or_create(&path, config)?;

    db1.execute("INSERT INTO t VALUES (1, 'alpha')")?;
    let count = scalar_i64(&db2.execute("SELECT COUNT(*) FROM t")?);
    assert_eq!(count, 1);

    let coordination = db2.execute("SELECT * FROM sys.process_coordination")?;
    assert_eq!(coordination.rows()[0].values()[1], Value::Bool(true));
    Ok(())
}

#[test]
fn observed_current_resident_fast_reads_skip_process_reader_slots() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("resident-fast-read-no-slot.ddb");
    let counts = Arc::new(FastReadCoordinationCounts::default());
    let vfs =
        crate::vfs::VfsHandle::from_vfs(Arc::new(FastReadCountingVfs::new(Arc::clone(&counts))));
    let db = Db::create_with_vfs(&path, fast_read_coordination_config(), vfs)?;
    db.execute(
        "CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT, country TEXT, formed_year INT64)",
    )?;
    db.execute("CREATE TABLE songs (id INTEGER PRIMARY KEY, artist_id INT64, title TEXT)")?;
    db.execute("INSERT INTO artists VALUES (1, 'Ada', 'US', 1995)")?;
    db.execute("INSERT INTO songs VALUES (1, 1, 'one')")?;
    db.execute("INSERT INTO songs VALUES (2, 1, 'two')")?;
    db.checkpoint_wal()?;

    counts.reset();
    let count = scalar_i64(&db.execute("SELECT COUNT(*) FROM songs")?);
    assert_eq!(count, 2);
    let artist = db.execute_with_params(
        "SELECT id, name, country, formed_year FROM artists WHERE id = $1",
        &[Value::Int64(1)],
    )?;
    assert_eq!(
        artist.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("Ada".to_string()),
            Value::Text("US".to_string()),
            Value::Int64(1995),
        ]
    );
    assert_eq!(
        counts.coordination_writes.load(AtomicOrdering::Acquire),
        0,
        "resident observed-current reads must not allocate or clear process reader slots"
    );
    assert_eq!(
        counts.coordination_locks.load(AtomicOrdering::Acquire),
        0,
        "resident observed-current reads must not lock process reader slots"
    );
    assert_eq!(
        counts.database_header_reads.load(AtomicOrdering::Acquire),
        0,
        "explicit checkpoint should mark the current runtime without a timed header reread"
    );
    assert!(
        counts.coordination_reads.load(AtomicOrdering::Acquire) >= 2,
        "the seqlock-style before/after coordination header checks should remain active"
    );
    Ok(())
}

#[test]
fn observed_current_fast_read_falls_back_after_external_commit() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("resident-fast-read-external-commit.ddb");
    let counts = Arc::new(FastReadCoordinationCounts::default());
    let vfs =
        crate::vfs::VfsHandle::from_vfs(Arc::new(FastReadCountingVfs::new(Arc::clone(&counts))));
    let config = fast_read_coordination_config();
    let db1 = Db::create_with_vfs(&path, config.clone(), vfs.clone())?;
    db1.execute(
        "CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT, country TEXT, formed_year INT64)",
    )?;
    super::evict_shared_wal(&path)?;
    let db2 = Db::open_or_create_with_vfs(&path, config, vfs)?;

    db1.execute("INSERT INTO artists VALUES (1, 'Ada', 'US', 1995)")?;
    counts.reset();
    let count = scalar_i64(&db2.execute("SELECT COUNT(*) FROM artists")?);
    assert_eq!(count, 1);
    let artist = db2.execute_with_params(
        "SELECT id, name, country, formed_year FROM artists WHERE id = $1",
        &[Value::Int64(1)],
    )?;
    assert_eq!(artist.rows()[0].values()[1], Value::Text("Ada".to_string()));
    assert_eq!(
        counts.coordination_writes.load(AtomicOrdering::Acquire),
        0,
        "fenced reader fallback must not publish a process reader slot"
    );
    assert!(
        counts.coordination_locks.load(AtomicOrdering::Acquire) > 0,
        "external coordination changes must take the shared reader-admission fence"
    );

    db1.execute("INSERT INTO artists VALUES (2, 'Grace', 'UK', 1998)")?;
    db1.checkpoint_wal()?;
    counts.reset();
    let count = scalar_i64(&db2.execute("SELECT COUNT(*) FROM artists")?);
    assert_eq!(count, 2);
    let artist = db2.execute_with_params(
        "SELECT id, name, country, formed_year FROM artists WHERE id = $1",
        &[Value::Int64(2)],
    )?;
    assert_eq!(
        artist.rows()[0].values()[1],
        Value::Text("Grace".to_string())
    );
    assert_eq!(
        counts.coordination_writes.load(AtomicOrdering::Acquire),
        0,
        "fenced reader fallback after an external checkpoint must not publish a process reader slot"
    );
    assert!(
        counts.coordination_locks.load(AtomicOrdering::Acquire) > 0,
        "external checkpoints must take the shared reader-admission fence"
    );
    Ok(())
}

