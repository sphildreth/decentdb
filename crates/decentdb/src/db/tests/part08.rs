#[test]
fn paged_row_storage_benchmark_history_query_wildcard_projection_expands_in_standard_path() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-benchmark-history-query-wildcard.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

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

    db.execute("INSERT INTO items VALUES (1, 'widget', 'x')")
        .expect("insert item");
    db.execute("INSERT INTO orders VALUES (10, 7, 42.0, 'x')")
        .expect("insert order");
    db.execute("INSERT INTO payments VALUES (1, 10, 'paid', 'x')")
        .expect("insert payment");
    db.execute("INSERT INTO order_items VALUES (1, 10, 1, 2, 5.0, 'x')")
        .expect("insert order item");

    let result = db
        .execute(
            "SELECT orders.*, orders.total_amount, payments.status, items.name, order_items.quantity, order_items.price \
                 FROM ((orders JOIN payments ON orders.id = payments.order_id) \
                 JOIN order_items ON orders.id = order_items.order_id) \
                 JOIN items ON order_items.item_id = items.id \
                 WHERE orders.user_id = 7 \
                 ORDER BY orders.id DESC",
        )
        .expect("wildcard benchmark history query");

    assert_eq!(result.columns().len(), 9);
    assert_eq!(result.rows().len(), 1);
}

#[test]
fn paged_row_storage_benchmark_report_query_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-benchmark-report-query.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, body TEXT)")
            .expect("create items");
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
        db.execute(
            "CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    status TEXT,
                    body TEXT
                )",
        )
        .expect("create orders");
        db.execute("CREATE INDEX idx_orders_status ON orders(status)")
            .expect("create orders status index");
        db.execute("CREATE INDEX idx_order_items_order_id ON order_items(order_id)")
            .expect("create order_items order index");
        db.execute("CREATE INDEX idx_items_id ON items(id)")
            .expect("create items id index");

        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let item_insert = txn
            .prepare("INSERT INTO items VALUES ($1, $2, $3)")
            .expect("prepare item insert");
        let order_insert = txn
            .prepare("INSERT INTO orders VALUES ($1, $2, $3)")
            .expect("prepare order insert");
        let order_item_insert = txn
            .prepare("INSERT INTO order_items VALUES ($1, $2, $3, $4, $5, $6)")
            .expect("prepare order item insert");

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
                    Value::Text("paid".to_string()),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert order 10");
        order_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(11),
                    Value::Text("paid".to_string()),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert order 11");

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
                "SELECT items.name, SUM(order_items.quantity) AS total_quantity, SUM(order_items.quantity * order_items.price) AS revenue \
                 FROM ((items JOIN order_items ON items.id = order_items.item_id) \
                 JOIN orders ON order_items.order_id = orders.id) \
                 WHERE orders.status = 'paid' \
                 GROUP BY items.id, items.name \
                 ORDER BY revenue DESC \
                 LIMIT 2",
            )
            .expect("benchmark report query");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("gizmo".to_string()),
            Value::Int64(3),
            Value::Float64(22.5),
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after report query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected benchmark report query to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected benchmark report query to keep all tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_generic_literal_update_after_reopen_keeps_table_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-literal-update.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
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
                .expect("insert docs row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("UPDATE docs SET n = 777 WHERE n >= 90")
        .expect("generic literal update");

    let json_after = db.inspect_storage_state_json().expect("json after update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic literal update to re-defer docs after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected docs to be deferred again after generic literal update, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs WHERE n = 777")
                .expect("count updated rows")
        ),
        6
    );
}

#[test]
fn paged_row_storage_generic_expression_update_after_reopen_keeps_table_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-expression-update.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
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
                .expect("insert docs row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("UPDATE docs SET n = n + 10 WHERE n >= 90")
        .expect("generic expression update");

    let json_after = db.inspect_storage_state_json().expect("json after update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic expression update to re-defer docs after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected docs to be deferred again after generic expression update, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT n FROM docs WHERE id = 91")
                .expect("read updated docs row")
        ),
        100
    );
}

#[test]
fn paged_row_storage_generic_foreign_key_update_after_reopen_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-foreign-key-update.ddb");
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
        for i in 0_i64..64_i64 {
            parent_insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(i + 1), Value::Text(parent_body.clone())],
                )
                .expect("insert parent row");
            if i < 32 {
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
    db.execute("UPDATE child SET parent_id = parent_id + 1 WHERE id = 1")
        .expect("generic foreign-key update");

    let json_after = db.inspect_storage_state_json().expect("json after update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic foreign-key update to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected parent and child tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT parent_id FROM child WHERE id = 1")
                .expect("read updated child row")
        ),
        2
    );
}

#[test]
fn paged_row_storage_shared_sql_transaction_generic_foreign_key_update_keeps_targeted_runtime_state()
 {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-shared-sql-transaction-foreign-key-update.ddb");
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
        let mut txn = db.transaction().expect("seed txn");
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
    db.begin_transaction()
        .expect("begin shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert!(
            state.runtime.tables.is_empty(),
            "expected no transaction-local table loads at BEGIN"
        );
        assert_eq!(
            state.runtime.deferred_tables.len(),
            2,
            "expected parent and child tables deferred at BEGIN"
        );
    }

    db.execute("UPDATE child SET parent_id = parent_id + 1 WHERE id = 1")
        .expect("generic foreign-key update inside shared sql transaction");
    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let super::SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        assert_eq!(
            state.runtime.tables.len(),
            2,
            "expected transaction runtime to load child and parent tables for generic foreign-key update validation"
        );
        assert!(
            state.runtime.tables.contains_key("child"),
            "expected child table to be loaded for generic foreign-key update"
        );
        assert!(
            state.runtime.tables.contains_key("parent"),
            "expected parent table to be loaded for generic foreign-key update validation"
        );
    }
    db.commit_transaction().expect("commit shared txn");

    let reopened = Db::open_or_create(
        &path,
        DbConfig {
            paged_row_storage: true,
            ..DbConfig::default()
        },
    )
    .expect("reopen committed db");
    assert_eq!(
        scalar_i64(
            &reopened
                .execute("SELECT parent_id FROM child WHERE id = 1")
                .expect("child after shared txn commit")
        ),
        2
    );
}

#[test]
fn paged_row_storage_generic_delete_after_reopen_keeps_table_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-generic-delete.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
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
                .expect("insert docs row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("DELETE FROM docs WHERE n >= 90 AND n < 93")
        .expect("generic delete");

    let json_after = db.inspect_storage_state_json().expect("json after delete");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic delete to re-defer docs after commit, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected docs to be deferred again after generic delete, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM docs")
                .expect("count docs rows")
        ),
        93
    );
}

#[test]
fn paged_row_storage_generic_parent_key_update_with_setnull_fk_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-parent-key-update-setnull-fk.ddb");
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
        for i in 0_i64..96_i64 {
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
    db.execute("UPDATE parent SET code = code + 1000 WHERE id = 1")
        .expect("generic parent-key update");

    let json_after = db.inspect_storage_state_json().expect("json after update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic parent-key update with setnull fk to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both parent and child tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT code FROM parent WHERE id = 1")
                .expect("read updated parent code")
        ),
        1001
    );
    let child_parent_code = db
        .execute("SELECT parent_code FROM child WHERE id = 1")
        .expect("read updated child row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned()
        .expect("child parent code");
    assert!(matches!(child_parent_code, Value::Null));
}

#[test]
fn paged_row_storage_generic_delete_with_restrict_fk_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-delete-restrict-fk.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE RESTRICT, body TEXT)",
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
    db.execute("DELETE FROM parent WHERE id = 96")
        .expect("generic delete with restrict fk");

    let json_after = db.inspect_storage_state_json().expect("json after delete");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic delete with restrict fk to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both parent and child tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM parent")
                .expect("count parent rows")
        ),
        95
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM child")
                .expect("count child rows")
        ),
        48
    );
}

#[test]
fn paged_row_storage_generic_delete_with_composite_restrict_fk_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-delete-composite-restrict-fk.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (a INTEGER, b INTEGER, body TEXT, PRIMARY KEY(a, b))")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_a INTEGER, parent_b INTEGER, body TEXT, \
                 FOREIGN KEY(parent_a, parent_b) REFERENCES parent(a, b) ON DELETE RESTRICT)",
            )
            .expect("create child");
        db.execute("CREATE INDEX parent_a_idx ON parent(a)")
            .expect("create parent lookup index");
        db.execute("CREATE INDEX child_parent_ab_idx ON child(parent_a, parent_b)")
            .expect("create child composite fk index");
        let parent_body = "p".repeat(2048);
        let child_body = "c".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let parent_insert = txn
            .prepare("INSERT INTO parent VALUES ($1, $2, $3)")
            .expect("prepare parent insert");
        let child_insert = txn
            .prepare("INSERT INTO child VALUES ($1, $2, $3, $4)")
            .expect("prepare child insert");
        for i in 0_i64..96_i64 {
            parent_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(1000 + i),
                        Value::Text(parent_body.clone()),
                    ],
                )
                .expect("insert parent row");
            if i < 48 {
                child_insert
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(i + 1),
                            Value::Int64(i + 1),
                            Value::Int64(1000 + i),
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
    db.execute("DELETE FROM parent WHERE a = 96")
        .expect("composite restrict delete");

    let json_after = db.inspect_storage_state_json().expect("json after delete");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected composite restrict delete to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both parent and child tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM parent")
                .expect("count parent rows")
        ),
        95
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM child")
                .expect("count child rows")
        ),
        48
    );
}

#[test]
fn paged_row_storage_composite_foreign_key_insert_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-composite-foreign-key-insert.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (a INTEGER, b INTEGER, body TEXT, PRIMARY KEY(a, b))")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_a INTEGER, parent_b INTEGER, body TEXT, \
                 FOREIGN KEY(parent_a, parent_b) REFERENCES parent(a, b) ON DELETE RESTRICT)",
            )
            .expect("create child");
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO parent VALUES ($1, $2, $3)")
            .expect("prepare parent insert");
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(1),
                    Value::Int64(2),
                    Value::Text("p".repeat(2048)),
                ],
            )
            .expect("insert parent row");
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("INSERT INTO child VALUES (1, 1, 2, 'child')")
        .expect("insert child row");

    let json_after = db.inspect_storage_state_json().expect("json after insert");
    assert!(
        !json_after.contains("\"loaded_table_count\":2"),
        "expected composite foreign-key insert to avoid loading both parent and child resident at once, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1")
            || json_after.contains("\"deferred_table_count\":2"),
        "expected at least one table to remain deferred after insert, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM child")
                .expect("count child rows")
        ),
        1
    );
}

#[test]
fn paged_row_storage_generic_delete_with_cascade_fk_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-delete-cascade-fk.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE, body TEXT)",
            )
            .expect("create child");
        db.execute(
                "CREATE TABLE grandchild (id INTEGER PRIMARY KEY, child_id INTEGER REFERENCES child(id) ON DELETE CASCADE, body TEXT)",
            )
            .expect("create grandchild");
        let parent_body = "p".repeat(2048);
        let child_body = "c".repeat(2048);
        let grandchild_body = "g".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let parent_insert = txn
            .prepare("INSERT INTO parent VALUES ($1, $2)")
            .expect("prepare parent insert");
        let child_insert = txn
            .prepare("INSERT INTO child VALUES ($1, $2, $3)")
            .expect("prepare child insert");
        let grandchild_insert = txn
            .prepare("INSERT INTO grandchild VALUES ($1, $2, $3)")
            .expect("prepare grandchild insert");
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
                grandchild_insert
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(i + 1),
                            Value::Int64(i + 1),
                            Value::Text(grandchild_body.clone()),
                        ],
                    )
                    .expect("insert grandchild row");
            }
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("DELETE FROM parent WHERE id = 1")
        .expect("generic delete with cascade fk");

    let json_after = db.inspect_storage_state_json().expect("json after delete");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic delete with cascade fk to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected parent, child, and grandchild tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM parent")
                .expect("count parent rows")
        ),
        95
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM child")
                .expect("count child rows")
        ),
        47
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM grandchild")
                .expect("count grandchild rows")
        ),
        47
    );
}

#[test]
fn paged_row_storage_explicit_sql_transaction_delete_with_cascade_fk_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-explicit-sql-txn-delete-cascade-fk.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE, body TEXT)",
            )
            .expect("create child");
        db.execute(
                "CREATE TABLE grandchild (id INTEGER PRIMARY KEY, child_id INTEGER REFERENCES child(id) ON DELETE CASCADE, body TEXT)",
            )
            .expect("create grandchild");
        let parent_body = "p".repeat(2048);
        let child_body = "c".repeat(2048);
        let grandchild_body = "g".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let parent_insert = txn
            .prepare("INSERT INTO parent VALUES ($1, $2)")
            .expect("prepare parent insert");
        let child_insert = txn
            .prepare("INSERT INTO child VALUES ($1, $2, $3)")
            .expect("prepare child insert");
        let grandchild_insert = txn
            .prepare("INSERT INTO grandchild VALUES ($1, $2, $3)")
            .expect("prepare grandchild insert");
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
                grandchild_insert
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(i + 1),
                            Value::Int64(i + 1),
                            Value::Text(grandchild_body.clone()),
                        ],
                    )
                    .expect("insert grandchild row");
            }
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.execute("BEGIN").expect("begin explicit sql txn");
    db.execute("DELETE FROM parent WHERE id = 1")
        .expect("explicit sql txn delete with cascade fk");
    db.execute("COMMIT").expect("commit explicit sql txn");

    let json_after = db.inspect_storage_state_json().expect("json after delete");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected explicit SQL transaction delete with cascade fk to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected parent, child, and grandchild tables to remain deferred, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM parent")
                .expect("count parent rows")
        ),
        95
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM child")
                .expect("count child rows")
        ),
        47
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM grandchild")
                .expect("count grandchild rows")
        ),
        47
    );
}

#[test]
fn paged_row_storage_generic_delete_with_restrict_fk_violation_redefers_tables() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-generic-delete-restrict-fk-violation.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create parent");
        db.execute(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE RESTRICT, body TEXT)",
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
    let err = db
        .execute("DELETE FROM parent WHERE id = 1")
        .expect_err("restrict fk delete should fail");
    assert!(
        err.to_string().contains("violates a foreign key"),
        "expected fk violation, got: {err}"
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after failed delete");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected failed generic delete with restrict fk to re-defer loaded tables, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both parent and child tables to remain deferred after failed delete, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM parent")
                .expect("count parent rows")
        ),
        96
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM child")
                .expect("count child rows")
        ),
        48
    );
}

#[test]
fn generic_direct_update_after_reopen_only_loads_referenced_deferred_table() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("generic-direct-update-targeted-load.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create archive");
        let large_body = "x".repeat(2048);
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
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before update");
    assert!(
        json_before.contains("\"deferred_table_count\":2"),
        "expected both tables deferred at reopen, got: {json_before}"
    );

    db.execute("UPDATE docs SET n = n + 1 WHERE id = 6")
        .expect("generic direct update");

    let json_after = db.inspect_storage_state_json().expect("json after update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected generic expression update to avoid resident table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both paged tables to remain deferred after generic expression update, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT n FROM docs WHERE id = 6")
                .expect("read updated docs row")
        ),
        6
    );
}

#[test]
fn generic_prepared_update_after_reopen_only_loads_referenced_deferred_table() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("generic-prepared-update-targeted-load.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create docs");
        db.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .expect("create archive");
        let large_body = "x".repeat(2048);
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
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert docs row");
            archive_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i + 1),
                        Value::Int64(i),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert archive row");
        }
        txn.commit().expect("commit seed txn");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before update");
    assert!(
        json_before.contains("\"deferred_table_count\":2"),
        "expected both tables deferred at reopen, got: {json_before}"
    );

    let prepared = db
        .prepare("UPDATE docs SET n = n + 1 WHERE id = $1")
        .expect("prepare generic update");
    prepared
        .execute(&[Value::Int64(6)])
        .expect("execute generic prepared update");

    let json_after = db.inspect_storage_state_json().expect("json after update");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected prepared generic expression update to avoid resident table loads, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected both paged tables to remain deferred after prepared expression update, got: {json_after}"
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT n FROM docs WHERE id = 6")
                .expect("read updated docs row")
        ),
        6
    );
}

#[test]
fn paged_row_storage_grouped_count_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-grouped-count.ddb");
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
        .execute("SELECT grp, COUNT(*) FROM seeded GROUP BY grp")
        .expect("grouped count");
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(32)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(32)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(2), Value::Int64(32)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped count to avoid resident materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped count, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped count, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_indexed_join_grouped_count_keeps_deferred_tables_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-indexed-join-grouped-count.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
                "CREATE TABLE songs (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT, body TEXT)",
            )
            .expect("create songs");
        db.execute("CREATE INDEX idx_songs_artist ON songs (artist_id)")
            .expect("create song artist index");
        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist 1");
        db.execute("INSERT INTO artists (id, name) VALUES (2, 'b')")
            .expect("insert artist 2");
        let large_body = "x".repeat(2048);
        for (id, artist_id) in [(1, 1), (2, 1), (3, 2)] {
            db.execute_with_params(
                "INSERT INTO songs (id, artist_id, title, body) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Int64(id),
                    Value::Int64(artist_id),
                    Value::Text(format!("s{id}")),
                    Value::Text(large_body.clone()),
                ],
            )
            .expect("insert song");
        }
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");
    let result = db
        .execute(
            "SELECT a.id, a.name, COUNT(s.id) AS song_count \
                 FROM artists a JOIN songs s ON s.artist_id = a.id \
                 GROUP BY a.id, a.name ORDER BY song_count DESC LIMIT 10",
        )
        .expect("indexed grouped count");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Int64(2)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(2),
            Value::Text("b".to_string()),
            Value::Int64(1)
        ]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after indexed grouped count");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected indexed grouped count to use cloned row sources only, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":2"),
        "expected base tables to remain deferred after indexed grouped count, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_grouped_numeric_aggregate_keeps_deferred_table_unloaded() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-row-storage-grouped-sum.ddb");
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
        .execute("SELECT grp, COUNT(*), SUM(n) FROM seeded WHERE n >= 10 AND n <= 19 GROUP BY grp")
        .expect("grouped aggregate");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5), Value::Int64(70)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(5), Value::Int64(75)]
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after grouped aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected paged grouped aggregate to avoid materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected paged-backed table to remain deferred after grouped aggregate, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after paged grouped aggregate, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_scalar_filtered_aggregate_keeps_deferred_table_unloaded() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-scalar-filtered-aggregate.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    user_id INTEGER,
                    amount FLOAT64,
                    body TEXT
                )",
        )
        .expect("create orders");
        let large_body = "x".repeat(2048);
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO orders VALUES ($1, $2, $3, $4)")
            .expect("prepare insert");
        for i in 0_i64..128_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(i),
                        Value::Int64(i % 4),
                        Value::Float64(i as f64 + 0.5),
                        Value::Text(large_body.clone()),
                    ],
                )
                .expect("insert row");
        }
        txn.commit().expect("commit rows");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen with paged storage");
    let aggregate = db
        .prepare("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = $1")
        .expect("prepare aggregate");
    assert!(
        aggregate.simple_scalar_filtered_aggregate.is_some(),
        "expected prepared scalar aggregate cache plan"
    );
    let result = aggregate
        .execute(&[Value::Int64(2)])
        .expect("scalar filtered aggregate");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(32), Value::Float64(2064.0)]
    );
    let plan = aggregate
        .simple_scalar_filtered_aggregate
        .as_ref()
        .expect("prepared scalar aggregate plan");
    assert_eq!(
        plan.cache.lock().expect("cache lock").entries.len(),
        1,
        "expected first aggregate execution to populate the cache"
    );
    let cached = aggregate
        .execute(&[Value::Int64(2)])
        .expect("cached scalar filtered aggregate");
    assert_eq!(cached.rows(), result.rows());
    assert_eq!(
        plan.cache.lock().expect("cache lock").entries.len(),
        1,
        "expected repeated aggregate execution to reuse the cached key"
    );

    let json_after = db
        .inspect_storage_state_json()
        .expect("json after scalar filtered aggregate");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected scalar filtered aggregate to keep table deferred, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":1"),
        "expected scalar filtered aggregate to keep one deferred table, got: {json_after}"
    );
    assert!(
        json_after.contains("\"rows_in_memory_count\":0"),
        "expected zero resident rows after scalar filtered aggregate, got: {json_after}"
    );
}

