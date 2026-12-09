#[test]
fn allocate_page_rejects_page_id_exhaustion_without_reusing_max_staged_page() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.begin_write()?;

    let max_page_id = PageId::MAX;
    db.write_page_owned(max_page_id, vec![0_u8; db.config().page_size as usize])?;
    let error = db
        .allocate_page()
        .expect_err("allocation beyond the maximum page id must fail");
    match error {
        DbError::Constraint { message } => assert_eq!(
            message,
            format!(
                "database page-id space exhausted; maximum page id {max_page_id} is already allocated"
            )
        ),
        other => panic!("expected page-id exhaustion constraint, got {other:?}"),
    }

    let txn = db
        .inner
        .write_txn
        .lock()
        .map_err(|_| DbError::internal("write transaction lock poisoned"))?;
    assert_eq!(txn.staged_pages.len(), 1);
    assert!(txn.staged_pages.contains_key(&max_page_id));
    drop(txn);
    db.rollback()?;
    Ok(())
}

#[test]
fn coordinated_checkpoint_refreshes_cached_page_count_before_allocation() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("coordinated-page-count-refresh.ddb");
    let config = DbConfig {
        background_checkpoint_worker: false,
        wal_checkpoint_threshold_pages: 0,
        wal_checkpoint_threshold_bytes: 0,
        ..DbConfig::default()
    };

    let db1 = Db::create(&path, config.clone())?;
    db1.begin_write()?;
    assert_eq!(db1.allocate_page()?, 3);
    db1.commit()?;
    db1.checkpoint_wal()?;

    super::evict_shared_wal(&path)?;
    let db2 = Db::open(&path, config)?;
    assert_eq!(db2.inner.pager.cached_page_count(), 3);

    db1.begin_write()?;
    assert_eq!(db1.allocate_page()?, 4);
    db1.commit()?;
    db1.checkpoint_wal()?;

    db2.begin_write()?;
    assert_eq!(
        db2.inner.pager.cached_page_count(),
        4,
        "checkpoint generation refresh must observe the external main-file growth"
    );
    assert_eq!(
        db2.allocate_page()?,
        5,
        "allocation must not collide with the externally checkpointed page"
    );
    db2.rollback()?;
    Ok(())
}
