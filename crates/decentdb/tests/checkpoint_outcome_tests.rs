use decentdb::{Db, DbConfig};

#[test]
fn checkpoint_outcome_reports_reader_skips_and_normal_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).unwrap();
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, v TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a')").unwrap();

    let first = db.checkpoint_wal_with_outcome().unwrap();
    assert!(!first.skipped, "{first:?}");

    let snapshot = db.hold_snapshot().unwrap();
    db.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    let held = db.checkpoint_wal_with_outcome().unwrap();
    assert!(held.skipped, "{held:?}");
    assert_eq!(held.reason, Some("active_reader"), "{held:?}");

    db.release_snapshot(snapshot).unwrap();
    let drained = db.checkpoint_wal_with_outcome().unwrap();
    assert!(!drained.skipped, "{drained:?}");

    // Third checkpoint on an already-clean WAL hits the fast no-op path.
    let clean = db.checkpoint_wal_with_outcome().unwrap();
    assert!(!clean.skipped, "{clean:?}");
    assert_eq!(clean.checkpoint_lsn, 0);
}

#[test]
fn shared_wal_autocheckpoint_invalidates_sibling_handle_caches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared_autockp.ddb");
    let config = DbConfig {
        wal_checkpoint_threshold_pages: 8,
        paged_row_storage: true,
        ..DbConfig::default()
    };

    let db1 = Db::create(&path, config.clone()).unwrap();
    db1.execute("CREATE TABLE kv (id INT64 PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    for i in 1..=10 {
        db1.execute_with_params(
            "INSERT INTO kv VALUES ($1, $2)",
            &[
                decentdb::Value::Int64(i),
                decentdb::Value::Text(format!("initial-{i}-{}", "x".repeat(400))),
            ],
        )
        .unwrap();
    }
    db1.checkpoint_wal().unwrap();

    // Second handle opens the same path (reusing SharedWalInner) and caches pre-checkpoint state.
    let db2 = Db::open(&path, config).unwrap();
    let before = db2.execute("SELECT val FROM kv WHERE id = 1").unwrap();
    assert!(
        before.rows()[0].values()[0]
            .as_text()
            .unwrap()
            .starts_with("initial-1-")
    );

    // Trigger auto-checkpoint on handle 1 via multiple dirty commits without explicit checkpoint.
    for round in 0..16 {
        let updated = format!("updated-{round}-{}", "y".repeat(400));
        db1.execute_with_params(
            "UPDATE kv SET val = $1 WHERE id = 1",
            &[decentdb::Value::Text(updated)],
        )
        .unwrap();
    }

    // Sibling handle 2 must observe the latest committed value across auto-checkpoints.
    let after = db2.execute("SELECT val FROM kv WHERE id = 1").unwrap();
    assert!(
        after.rows()[0].values()[0]
            .as_text()
            .unwrap()
            .starts_with("updated-15-")
    );

    drop(db2);
    drop(db1);
    let reopened = Db::open(&path, DbConfig::default()).unwrap();
    let persisted = reopened.execute("SELECT val FROM kv WHERE id = 1").unwrap();
    assert!(
        persisted.rows()[0].values()[0]
            .as_text()
            .unwrap()
            .starts_with("updated-15-")
    );
}

#[test]
fn multi_run_non_contiguous_pipelined_checkpoint_preserves_all_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipelined_multirun.ddb");
    let config = DbConfig {
        wal_checkpoint_threshold_pages: 0,
        paged_row_storage: false,
        ..DbConfig::default()
    };
    let db = Db::create(&path, config.clone()).unwrap();
    // Write > 512 KiB of non-contiguous dirty pages directly through raw page transactions
    // (skipping odd pages so multiple non-contiguous runs exceed COPYBACK_BATCH_BYTES).
    let page_size = db.config().page_size as usize;
    db.begin_write().unwrap();
    let mut allocated = Vec::new();
    for _ in 0..201 {
        let pid = db.allocate_page().unwrap();
        allocated.push(pid);
    }
    for (idx, &pid) in allocated.iter().enumerate() {
        let mut page = vec![0_u8; page_size];
        page[..8].copy_from_slice(&(idx as u64 + 1).to_le_bytes());
        db.write_page(pid, &page).unwrap();
    }
    db.commit().unwrap();
    db.checkpoint_wal().unwrap();

    // Now overwrite only every second page (> 150 non-contiguous pages, > 512 KiB total copyback).
    db.begin_write().unwrap();
    let mut expected_pages = Vec::new();
    for (idx, &pid) in allocated.iter().enumerate() {
        if idx % 2 == 0 {
            let mut page = vec![0_u8; page_size];
            page[..8].copy_from_slice(&(0xDEAD_0000 + idx as u64).to_le_bytes());
            db.write_page(pid, &page).unwrap();
            expected_pages.push((pid, 0xDEAD_0000 + idx as u64));
        } else {
            expected_pages.push((pid, idx as u64 + 1));
        }
    }
    // Also allocate extra pages so total copyback strictly exceeds COPYBACK_BATCH_BYTES (512 KiB).
    for extra in 0..64_u64 {
        let pid = db.allocate_page().unwrap();
        let mut page = vec![0_u8; page_size];
        page[..8].copy_from_slice(&(0xBEEF_0000 + extra).to_le_bytes());
        db.write_page(pid, &page).unwrap();
        expected_pages.push((pid, 0xBEEF_0000 + extra));
    }
    db.commit().unwrap();

    let outcome = db.checkpoint_wal_with_outcome().unwrap();
    assert!(!outcome.skipped, "{outcome:?}");
    drop(db);

    let reopened = Db::open(&path, config).unwrap();
    for (pid, marker) in expected_pages {
        let page = reopened.read_page(pid).unwrap();
        let actual = u64::from_le_bytes(page[..8].try_into().unwrap());
        assert_eq!(
            actual, marker,
            "page {pid} content mismatch after multi-run pipelined checkpoint"
        );
    }
}
