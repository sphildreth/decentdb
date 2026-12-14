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

fn seed_trigram_lazy_cache_fixture(db: &Db) -> Result<()> {
    db.execute(
        "CREATE TABLE artist (\
             id INT64 PRIMARY KEY, \
             name TEXT NOT NULL)",
    )?;
    db.execute("CREATE INDEX idx_artist_name_trgm ON artist USING trigram(name)")?;
    db.execute("CREATE INDEX idx_artist_name_btree ON artist (name)")?;
    db.execute("CREATE INDEX idx_artist_lower_name ON artist (LOWER(name))")?;
    db.execute("CREATE TABLE release_group (id INT64 PRIMARY KEY, name TEXT NOT NULL)")?;
    db.execute(
        "CREATE INDEX idx_rg_name_fts ON release_group USING fulltext (name) \
         WITH (prefix = '2,3', stopwords = 'none')",
    )?;

    let mut insert = String::from("INSERT INTO artist (id, name) VALUES ");
    for row_index in 0..4_000_i64 {
        if row_index > 0 {
            insert.push(',');
        }
        let name = if row_index < 7 {
            format!("Radiohead Tribute {row_index}")
        } else {
            format!("Artist {row_index:04} filler filler")
        };
        insert.push_str(&format!("({}, '{name}')", row_index + 1));
    }
    db.execute(&insert)?;

    let mut insert = String::from("INSERT INTO release_group (id, name) VALUES ");
    for row_index in 0..1_000_i64 {
        if row_index > 0 {
            insert.push(',');
        }
        insert.push_str(&format!(
            "({}, 'Release Group {:04}')",
            row_index + 1,
            row_index + 1
        ));
    }
    db.execute(&insert)?;
    db.checkpoint_wal()?;
    Ok(())
}

#[test]
fn trigram_runtime_index_materializes_lazily_and_only_the_requested_index() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("trigram-lazy-materialization.ddb");
    let config = DbConfig::default();
    {
        let db = Db::create(&path, config.clone())?;
        seed_trigram_lazy_cache_fixture(&db)?;
    }

    let db = Db::open(&path, config)?;
    let before = db.debug_engine_snapshot()?;
    assert!(
        before.index("idx_artist_name_trgm").is_none(),
        "trigram runtime index must start unmaterialized after a cold open"
    );
    for unrelated in ["idx_artist_name_btree", "idx_artist_lower_name", "idx_rg_name_fts"] {
        assert!(
            before.index(unrelated).is_none(),
            "unrelated runtime index {unrelated} must start unmaterialized"
        );
    }

    let result = db.execute(
        "SELECT id, name FROM artist WHERE name ILIKE '%radiohead%' ORDER BY id LIMIT 20",
    )?;
    assert_eq!(result.rows().len(), 7);

    let after = db.debug_engine_snapshot()?;
    match after.index("idx_artist_name_trgm") {
        Some(RuntimeIndex::Trigram { index }) => {
            assert!(
                index.entry_count() > 0,
                "lazily materialized trigram index must contain postings"
            );
        }
        _ => panic!("first trigram query must lazily materialize the requested runtime index"),
    }
    assert!(
        after.deferred_table_names().any(|name| name == "artist"),
        "lazy trigram materialization must leave the table row source deferred"
    );
    for unrelated in ["idx_artist_name_btree", "idx_artist_lower_name", "idx_rg_name_fts"] {
        assert!(
            after.index(unrelated).is_none(),
            "trigram lazy materialization must not build unrelated index {unrelated}"
        );
    }

    for _ in 0..3 {
        let warm = db.execute(
            "SELECT id, name FROM artist WHERE name ILIKE '%radiohead%' ORDER BY id LIMIT 20",
        )?;
        assert_eq!(warm.rows().len(), 7);
    }
    Ok(())
}
