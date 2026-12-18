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

#[test]
fn concurrent_open_refreshes_pager_after_auto_checkpoint() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("concurrent_open_checkpoint.ddb");
    let config = DbConfig {
        wal_checkpoint_threshold_pages: 16,
        ..DbConfig::default()
    };

    let seed_db = Db::open_or_create(&path, config.clone())?;
    seed_db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")?;
    let payload = "x".repeat(6000);
    for id in 1..=4_i64 {
        seed_db.execute_with_params(
            "INSERT INTO docs (id, body) VALUES ($1, $2)",
            &[Value::Int64(id), Value::Text(payload.clone())],
        )?;
    }
    drop(seed_db);

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

    let writer_path = path.clone();
    let writer_config = config.clone();
    let writer_stop = std::sync::Arc::clone(&stop);
    let writer_ready = std::sync::Arc::clone(&ready);
    let writer_payload = payload.clone();
    let writer = std::thread::spawn(move || -> Result<()> {
        let db = Db::open_or_create(&writer_path, writer_config)?;
        writer_ready.store(true, std::sync::atomic::Ordering::Release);
        for id in 5..=160_i64 {
            if writer_stop.load(std::sync::atomic::Ordering::Acquire) && id > 64 {
                break;
            }
            db.execute_with_params(
                "INSERT INTO docs (id, body) VALUES ($1, $2)",
                &[Value::Int64(id), Value::Text(writer_payload.clone())],
            )?;
        }
        Ok(())
    });

    while !ready.load(std::sync::atomic::Ordering::Acquire) {
        std::thread::yield_now();
    }

    for _ in 0..60 {
        let reader = Db::open_or_create(&path, config.clone())?;
        let res = reader.execute("SELECT id, body FROM docs ORDER BY id DESC LIMIT 4")?;
        assert!(!res.rows().is_empty());
        for row in res.rows() {
            match &row.values()[1] {
                Value::Text(s) => assert_eq!(s.len(), 6000),
                other => panic!("unexpected body value: {other:?}"),
            }
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Release);
    writer
        .join()
        .map_err(|_| DbError::internal("writer thread panicked"))??;
    Ok(())
}

#[test]
fn commit_retaining_dirty_paged_manifest_does_not_trigger_spurious_heap_release() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("retained_dirty_manifest_heap.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        retain_paged_row_sources_after_commit: false,
        release_freed_memory_after_checkpoint: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config)?;
    db.execute(
        "CREATE TABLE big_docs (id INT64 PRIMARY KEY, body TEXT NOT NULL, score INT64 NOT NULL)",
    )?;
    let payload = "a".repeat(1200);
    db.execute("BEGIN")?;
    let insert = db.prepare("INSERT INTO big_docs (id, body, score) VALUES ($1, $2, $3)")?;
    for id in 1..=1200_i64 {
        insert.execute(&[
            Value::Int64(id),
            Value::Text(payload.clone()),
            Value::Int64(id % 10),
        ])?;
    }
    db.execute("COMMIT")?;

    reset_paged_row_source_heap_release_count();
    db.execute("BEGIN")?;
    db.execute("UPDATE big_docs SET score = score + 1 WHERE id BETWEEN 1 AND 10")?;
    db.execute("COMMIT")?;
    assert_eq!(
        paged_row_source_heap_release_count(),
        0,
        "retained dirty paged manifest bytes must not trigger spurious heap release"
    );
    Ok(())
}

#[test]
fn prepared_delete_with_multiple_secondary_indexes_reuses_fast_path_after_rollback() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("prepared_delete_multi_idx_rollback.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE orders (id INT64 PRIMARY KEY, status TEXT NOT NULL)")?;
    db.execute(
        "CREATE TABLE order_items (order_id INT64 NOT NULL REFERENCES orders(id), item_id INT64 NOT NULL, qty INT64 NOT NULL)",
    )?;
    db.execute("CREATE INDEX idx_oi_order ON order_items(order_id)")?;
    db.execute("CREATE INDEX idx_oi_item ON order_items(item_id)")?;
    db.execute("BEGIN")?;
    for oid in 1..=10_i64 {
        db.execute_with_params(
            "INSERT INTO orders (id, status) VALUES ($1, 'ok')",
            &[Value::Int64(oid)],
        )?;
        for item_id in 1..=3_i64 {
            db.execute_with_params(
                "INSERT INTO order_items (order_id, item_id, qty) VALUES ($1, $2, 1)",
                &[Value::Int64(oid), Value::Int64(item_id)],
            )?;
        }
    }
    db.execute("COMMIT")?;

    let delete_stmt = db.prepare("DELETE FROM order_items WHERE order_id = $1")?;
    db.execute("BEGIN")?;
    let rolled_back = delete_stmt.execute(&[Value::Int64(10)])?;
    assert_eq!(rolled_back.affected_rows(), 3);
    db.execute("ROLLBACK")?;

    db.execute("BEGIN")?;
    let deleted = delete_stmt.execute(&[Value::Int64(10)])?;
    assert_eq!(deleted.affected_rows(), 3);
    db.execute("COMMIT")?;

    {
        let runtime = db.inner.engine.read().expect("engine read");
        assert!(runtime.can_reuse_prepared_simple_delete(
            delete_stmt
                .prepared_delete
                .as_deref()
                .expect("prepared delete"),
        ));
        assert!(runtime.index("idx_oi_order").is_some());
        assert!(runtime.index("idx_oi_item").is_some());
        assert!(runtime.catalog.index("idx_oi_order").is_some_and(|i| i.fresh));
        assert!(runtime.catalog.index("idx_oi_item").is_some_and(|i| i.fresh));
    }
    let remaining = db.execute("SELECT COUNT(*) FROM order_items")?;
    assert_eq!(remaining.rows()[0].values(), &[Value::Int64(27)]);
    Ok(())
}

#[test]
fn resident_pk_batch_insert_enforces_uniqueness_and_persists() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("resident_pk_batch_insert.ddb");
    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute(
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)",
    )?;
    let insert = db.prepare("INSERT INTO users (id, name, email) VALUES ($1, $2, $3)")?;

    // Ascending batch hits resident PK-only fast path.
    db.execute("BEGIN")?;
    let ascending = (1..=50_i64)
        .map(|i| {
            [
                Value::Int64(i),
                Value::Text(format!("u{i}")),
                Value::Text(format!("u{i}@x.test")),
            ]
        })
        .collect::<Vec<_>>();
    let inserted = db.execute_prepared_batch_with_builder(
        &insert,
        ascending.len(),
        3,
        |idx, params| {
            params[0] = ascending[idx][0].clone();
            params[1] = ascending[idx][1].clone();
            params[2] = ascending[idx][2].clone();
            Ok(())
        },
    )?;
    assert_eq!(inserted, 50);
    db.execute("COMMIT")?;

    // Out-of-order non-conflicting batch succeeds cleanly.
    db.execute("BEGIN")?;
    let scattered = [200_i64, 150, 175, 100];
    let inserted = db.execute_prepared_batch_with_builder(
        &insert,
        scattered.len(),
        3,
        |idx, params| {
            let id = scattered[idx];
            params[0] = Value::Int64(id);
            params[1] = Value::Text(format!("s{id}"));
            params[2] = Value::Text(format!("s{id}@x.test"));
            Ok(())
        },
    )?;
    assert_eq!(inserted, 4);
    db.execute("COMMIT")?;

    // Duplicate PK in batch errors and leaves committed state intact on rollback.
    db.execute("BEGIN")?;
    let dup = [300_i64, 25];
    let err = db.execute_prepared_batch_with_builder(
        &insert,
        dup.len(),
        3,
        |idx, params| {
            let id = dup[idx];
            params[0] = Value::Int64(id);
            params[1] = Value::Text(format!("d{id}"));
            params[2] = Value::Text(format!("d{id}@x.test"));
            Ok(())
        },
    );
    assert!(err.is_err(), "duplicate PK in batch must fail");
    db.execute("ROLLBACK")?;

    let cnt = db.execute("SELECT COUNT(*) FROM users")?;
    assert_eq!(cnt.rows()[0].values(), &[Value::Int64(54)]);
    let row = db.execute("SELECT name FROM users WHERE id = 175")?;
    assert_eq!(row.rows()[0].values(), &[Value::Text("s175".to_string())]);
    Ok(())
}

#[test]
fn paged_overlay_update_remains_visible_to_range_select_and_delete() -> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("paged_overlay_update_delete.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config)?;
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, label TEXT NOT NULL)")?;
    db.execute("BEGIN")?;
    let insert = db.prepare("INSERT INTO items (id, label) VALUES ($1, $2)")?;
    let big_pad = "p".repeat(128);
    for id in 1..=200_i64 {
        insert.execute(&[Value::Int64(id), Value::Text(format!("item-{id}-{big_pad}"))])?;
    }
    db.execute("COMMIT")?;

    // Single-row update creates a chunk overlay entry and adds row id 200 to base tombstoned_row_ids.
    let updated = db.execute("UPDATE items SET label = 'updated-200' WHERE id = 200")?;
    assert_eq!(updated.affected_rows(), 1);

    let range = db.execute("SELECT id, label FROM items WHERE id >= 199 ORDER BY id LIMIT 10")?;
    assert_eq!(range.rows().len(), 2);
    assert_eq!(range.rows()[1].values()[0], Value::Int64(200));
    assert_eq!(
        range.rows()[1].values()[1],
        Value::Text("updated-200".to_string())
    );

    let deleted = db.execute("DELETE FROM items WHERE id = 200")?;
    assert_eq!(deleted.affected_rows(), 1);

    let count = db.execute("SELECT COUNT(*) FROM items")?;
    assert_eq!(count.rows()[0].values(), &[Value::Int64(199)]);
    Ok(())
}

#[test]
fn reader_reloads_deferred_runtime_when_post_auto_checkpoint_lsn_matches_pre_checkpoint_lsn()
-> Result<()> {
    let dir = tempfile::tempdir().map_err(|e| DbError::internal(format!("tempdir: {e}")))?;
    let path = dir.path().join("equal_lsn_post_auto_checkpoint.ddb");
    let config = DbConfig {
        wal_checkpoint_threshold_pages: 16,
        defer_table_materialization: true,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let writer = Db::open_or_create(&path, config.clone())?;
    writer.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")?;
    let payload = "x".repeat(6000);
    let mut next_id = 1_i64;
    let insert = writer.prepare("INSERT INTO docs (id, body) VALUES ($1, $2)")?;

    // Advance until the first auto-checkpoint truncates the WAL to 0.
    while writer.inner.wal.checkpoint_epoch() == 0 || writer.inner.wal.latest_snapshot() != 0 {
        assert!(next_id <= 100, "expected initial auto-checkpoint");
        insert.execute(&[Value::Int64(next_id), Value::Text(payload.clone())])?;
        next_id += 1;
    }

    // Open reader before capturing (lsn_before, epoch_before) so any open-time
    // backfill runs prior to the measured pre-checkpoint WAL offset.
    let reader = Db::open_or_create(&path, config)?;
    if writer.inner.wal.latest_snapshot() != 0 {
        writer.checkpoint_wal()?;
    }

    // Perform 2 single-row inserts and pin reader at that (lsn_before, epoch_before).
    let epoch_before = writer.inner.wal.checkpoint_epoch();
    for _ in 0..2 {
        insert.execute(&[Value::Int64(next_id), Value::Text(payload.clone())])?;
        next_id += 1;
    }
    let lsn_before = writer.inner.wal.latest_snapshot();
    assert!(lsn_before > 0);
    assert_eq!(writer.inner.wal.checkpoint_epoch(), epoch_before);

    let initial = reader.execute("SELECT id, body FROM docs ORDER BY id DESC LIMIT 4")?;
    assert_eq!(initial.rows()[0].values()[0], Value::Int64(next_id - 1));
    assert_eq!(
        reader
            .inner
            .last_runtime_lsn
            .load(std::sync::atomic::Ordering::Acquire),
        lsn_before
    );
    assert_eq!(
        reader
            .inner
            .last_seen_checkpoint_epoch
            .load(std::sync::atomic::Ordering::Acquire),
        epoch_before
    );

    // Advance writer until the next auto-checkpoint truncates the WAL.
    while writer.inner.wal.checkpoint_epoch() <= epoch_before
        || writer.inner.wal.latest_snapshot() != 0
    {
        assert!(next_id <= 200, "expected subsequent auto-checkpoint");
        insert.execute(&[Value::Int64(next_id), Value::Text(payload.clone())])?;
        next_id += 1;
    }

    // Issue post-checkpoint single-row inserts until the WAL LSN matches lsn_before
    // (or exceeds it if page layouts differ).
    let mut matched_lsn = false;
    while writer.inner.wal.latest_snapshot() < lsn_before {
        insert.execute(&[Value::Int64(next_id), Value::Text(payload.clone())])?;
        next_id += 1;
        if writer.inner.wal.latest_snapshot() == lsn_before {
            matched_lsn = true;
            break;
        }
    }
    let lsn_after = writer.inner.wal.latest_snapshot();
    let epoch_after = writer.inner.wal.checkpoint_epoch();
    assert!(epoch_after > epoch_before);
    assert!(
        matched_lsn,
        "expected post-checkpoint WAL LSN {lsn_after} to match pre-checkpoint {lsn_before}"
    );

    // Trigger pager refresh through begin_write/rollback first, mimicking the race
    // where raw pager state advances before the reader refreshes its engine runtime.
    reader.begin_write()?;
    reader.rollback()?;

    let refreshed = reader.execute("SELECT id, body FROM docs ORDER BY id DESC LIMIT 4")?;
    assert_eq!(refreshed.rows()[0].values()[0], Value::Int64(next_id - 1));
    for row in refreshed.rows() {
        match &row.values()[1] {
            Value::Text(s) => assert_eq!(s.len(), 6000),
            other => panic!("unexpected body value: {other:?}"),
        }
    }
    assert_eq!(
        reader
            .inner
            .last_seen_checkpoint_epoch
            .load(std::sync::atomic::Ordering::Acquire),
        epoch_after
    );
    assert_eq!(
        reader
            .inner
            .last_runtime_lsn
            .load(std::sync::atomic::Ordering::Acquire),
        lsn_after
    );
    Ok(())
}
