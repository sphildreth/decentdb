#[test]
fn legacy_composite_index_keeps_legacy_bytes_and_falls_back_for_range() {
    let config = DbConfig {
        defer_table_materialization: false,
        paged_row_storage: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open");
    db.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INT64 NOT NULL, cents INT64 NOT NULL)",
    )
    .expect("table");
    db.execute(
        "INSERT INTO orders SELECT value, 1, value % 1000 FROM generate_series(1, 500)",
    )
    .expect("seed");
    db.execute("CREATE INDEX idx_orders_customer ON orders(customer_id, id)")
        .expect("composite index");
    {
        let mut runtime = db.inner.engine.write().expect("runtime lock");
        Arc::make_mut(&mut runtime.catalog)
            .indexes
            .get_mut("idx_orders_customer")
            .expect("index schema")
            .composite_key_v2 = false;
        runtime
            .rebuild_index("idx_orders_customer", db.inner.config.page_size)
            .expect("rebuild legacy index");
        let index = runtime
            .catalog
            .index("idx_orders_customer")
            .expect("legacy index");
        assert!(!index.composite_key_v2);
        let values = vec![Value::Int64(1), Value::Int64(128)];
        let legacy_key = crate::record::row::Row::new(values)
            .encode()
            .expect("legacy Row::encode key");
        let new_key = crate::record::key::encode_composite_index_key(&[
            Value::Int64(1),
            Value::Int64(128),
        ])
        .expect("new key");
        assert_ne!(
            legacy_key, new_key,
            "legacy and order-preserving composite encodings must differ"
        );
    }
    let equality = db
        .execute("SELECT id FROM orders WHERE customer_id = 1 AND id = 128")
        .expect("legacy equality query");
    assert_eq!(
        equality
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![vec![Value::Int64(128)]]
    );
    let range = db
        .execute("SELECT id FROM orders WHERE customer_id = 1 AND id <= 128 ORDER BY id")
        .expect("legacy range query");
    assert_eq!(range.rows().len(), 128);
    let plan = db
        .execute("EXPLAIN SELECT id FROM orders WHERE customer_id = 1 AND id <= 128 ORDER BY id")
        .expect("explain legacy range")
        .rows()
        .iter()
        .flat_map(|row| row.values().iter())
        .filter_map(|value| match value {
            Value::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !plan.contains("IndexRangeScan(table=orders, index=idx_orders_customer"),
        "legacy keys must not use the bounded range plan:\n{plan}"
    );
    assert!(plan.contains("Sort("), "legacy range must still sort:\n{plan}");
}
