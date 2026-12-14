fn analyze_test_config() -> DbConfig {
    DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        background_checkpoint_worker: false,
        ..DbConfig::default()
    }
}

fn analyze_index_roots(db: &Db) -> (BTreeMap<String, PageId>, BTreeMap<String, PageId>) {
    let runtime = db.inner.engine.read().expect("engine runtime lock");
    (
        runtime.catalog.index_roots.clone(),
        runtime.catalog.native_index_roots.clone(),
    )
}

fn analyze_index_stats(db: &Db) -> BTreeMap<String, crate::catalog::IndexStats> {
    let runtime = db.inner.engine.read().expect("engine runtime lock");
    runtime.catalog.index_stats.clone()
}

fn analyze_table_row_count(db: &Db, table_name: &str) -> Option<i64> {
    let runtime = db.inner.engine.read().expect("engine runtime lock");
    runtime
        .catalog
        .table_stats
        .get(table_name)
        .map(|stats| stats.row_count)
}

#[test]
fn analyze_refreshes_index_stats_without_rewriting_clean_roots() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("analyze-clean-roots.ddb");
    let config = analyze_test_config();

    let expected_stats = {
        let db = Db::create(&path, config.clone()).expect("create db");
        db.execute(
            "CREATE TABLE docs (
                id INT64 PRIMARY KEY,
                email TEXT,
                body TEXT,
                geog GEOGRAPHY(POINT,4326)
            )",
        )
        .expect("create docs");
        for id in 1..=10 {
            db.execute(&format!(
                "INSERT INTO docs VALUES (
                    {id},
                    'user{id}@example.com',
                    'alpha beta needle {id}',
                    ST_GeogPoint({}, {})
                )",
                -97.0 + f64::from(id) * 0.1,
                30.0 + f64::from(id) * 0.1
            ))
            .expect("insert doc");
        }
        for sql in [
            "CREATE INDEX docs_email_idx ON docs (email)",
            "CREATE INDEX docs_body_trgm ON docs USING trigram (body)",
            "CREATE INDEX docs_body_fts ON docs USING fulltext (body)",
            "CREATE INDEX docs_geog_spatial ON docs USING spatial (geog)",
        ] {
            db.execute(sql).expect("create index");
        }

        let roots_before = analyze_index_roots(&db);
        crate::exec::reset_persisted_index_rewrite_count();
        db.execute("ANALYZE docs").expect("analyze docs");
        assert_eq!(
            crate::exec::persisted_index_rewrite_count(),
            0,
            "ANALYZE must not rewrite clean index snapshots"
        );
        assert_eq!(
            analyze_index_roots(&db),
            roots_before,
            "ANALYZE changed clean index roots"
        );

        assert_eq!(analyze_table_row_count(&db, "docs"), Some(10));
        let stats = analyze_index_stats(&db);
        assert_eq!(
            stats.get("docs_email_idx"),
            Some(&crate::catalog::IndexStats {
                entry_count: 10,
                distinct_key_count: 10,
            }),
            "B-tree statistics are inaccurate"
        );
        let fulltext_stats = stats
            .get("docs_body_fts")
            .copied()
            .expect("fulltext statistics should be collected");
        assert_eq!(fulltext_stats.entry_count, 10);
        assert!(
            fulltext_stats.distinct_key_count > 0,
            "fulltext term count should be positive"
        );
        assert_eq!(
            stats.get("docs_geog_spatial"),
            Some(&crate::catalog::IndexStats {
                entry_count: 10,
                distinct_key_count: 10,
            }),
            "spatial statistics are inaccurate"
        );
        // Trigram indexes intentionally carry no catalog statistics; the
        // snapshot itself must remain present and untouched.
        assert!(!stats.contains_key("docs_body_trgm"));
        assert!(roots_before.0.contains_key("docs_body_trgm"));
        stats
    };

    let db = Db::open(&path, config).expect("reopen db");
    assert_eq!(
        analyze_index_stats(&db),
        expected_stats,
        "statistics should persist across close/reopen"
    );
    assert_eq!(analyze_table_row_count(&db, "docs"), Some(10));

    let roots_before = analyze_index_roots(&db);
    crate::exec::reset_persisted_index_rewrite_count();
    db.execute("ANALYZE").expect("analyze all tables");
    assert_eq!(
        crate::exec::persisted_index_rewrite_count(),
        0,
        "reopened ANALYZE must not rewrite clean index snapshots"
    );
    assert_eq!(analyze_index_roots(&db), roots_before);
    assert_eq!(analyze_index_stats(&db), expected_stats);
}

#[test]
fn analyze_stats_track_dml_and_survive_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("analyze-dml-stats.ddb");
    let config = analyze_test_config();

    let expected_stats = {
        let db = Db::create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT)")
            .expect("create docs");
        db.execute("CREATE INDEX docs_email_idx ON docs (email)")
            .expect("create index");
        for id in 1..=5 {
            db.execute(&format!(
                "INSERT INTO docs VALUES ({id}, 'user{id}@example.com')"
            ))
            .expect("insert doc");
        }
        db.execute("ANALYZE docs").expect("analyze docs");
        assert_eq!(analyze_table_row_count(&db, "docs"), Some(5));
        assert_eq!(
            analyze_index_stats(&db).get("docs_email_idx"),
            Some(&crate::catalog::IndexStats {
                entry_count: 5,
                distinct_key_count: 5,
            })
        );

        for id in 6..=10 {
            db.execute(&format!(
                "INSERT INTO docs VALUES ({id}, 'user{id}@example.com')"
            ))
            .expect("insert doc");
        }
        db.execute("ANALYZE docs").expect("re-analyze docs");
        assert_eq!(analyze_table_row_count(&db, "docs"), Some(10));
        let stats = analyze_index_stats(&db);
        assert_eq!(
            stats.get("docs_email_idx"),
            Some(&crate::catalog::IndexStats {
                entry_count: 10,
                distinct_key_count: 10,
            }),
            "ANALYZE must refresh statistics after DML"
        );
        stats
    };

    let db = Db::open(&path, config).expect("reopen db");
    assert_eq!(analyze_table_row_count(&db, "docs"), Some(10));
    assert_eq!(
        analyze_index_stats(&db),
        expected_stats,
        "refreshed statistics should persist across close/reopen"
    );
    let count = db
        .execute("SELECT COUNT(*) FROM docs")
        .expect("count docs");
    assert_eq!(count.rows()[0].values()[0], Value::Int64(10));
}
