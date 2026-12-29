#[test]
fn reopened_deferred_rowid_projection_keeps_fenced_reader_protection() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("resident-fast-read-reopen.ddb");
    let counts = Arc::new(FastReadCoordinationCounts::default());
    let vfs =
        crate::vfs::VfsHandle::from_vfs(Arc::new(FastReadCountingVfs::new(Arc::clone(&counts))));
    let config = fast_read_coordination_config();
    {
        let db = Db::create_with_vfs(&path, config.clone(), vfs.clone())?;
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT, country TEXT, formed_year INT64)")?;
        db.execute("INSERT INTO artists VALUES (1, 'Ada', 'US', 1995)")?;
        db.checkpoint_wal()?;
    }
    super::evict_shared_wal(&path)?;
    let reopened = Db::open_or_create_with_vfs(&path, config, vfs)?;

    counts.reset();
    let artist = reopened.execute_with_params(
        "SELECT id, name, country, formed_year FROM artists WHERE id = $1",
        &[Value::Int64(1)],
    )?;
    assert_eq!(artist.rows()[0].values()[1], Value::Text("Ada".to_string()));
    assert_eq!(
        counts.coordination_writes.load(AtomicOrdering::Acquire),
        0,
        "deferred storage-backed row lookup must not publish a process reader slot"
    );
    assert!(
        counts.coordination_locks.load(AtomicOrdering::Acquire) > 0,
        "deferred storage-backed row lookup must take the shared reader-admission fence"
    );
    Ok(())
}

#[test]
fn observed_current_count_fast_read_respects_security_fallback() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("resident-fast-read-security.ddb");
    let counts = Arc::new(FastReadCoordinationCounts::default());
    let vfs =
        crate::vfs::VfsHandle::from_vfs(Arc::new(FastReadCountingVfs::new(Arc::clone(&counts))));
    let db = Db::create_with_vfs(&path, fast_read_coordination_config(), vfs)?;
    db.execute("CREATE TABLE employees (id INTEGER PRIMARY KEY, tenant_id TEXT, name TEXT)")?;
    db.execute("INSERT INTO employees VALUES (1, 'tenant-a', 'Ada')")?;
    db.execute("INSERT INTO employees VALUES (2, 'tenant-b', 'Grace')")?;
    db.execute("CREATE POLICY tenant_filter ON employees USING tenant_id = current_tenant()")?;
    db.execute("SET AUDIT CONTEXT tenant_id = 'tenant-a'")?;
    db.checkpoint_wal()?;

    counts.reset();
    let count = scalar_i64(&db.execute("SELECT COUNT(*) FROM employees")?);
    assert_eq!(count, 1);
    assert!(
        counts.coordination_writes.load(AtomicOrdering::Acquire) > 0,
        "active security rules must bypass the readerless count shortcut"
    );
    Ok(())
}

#[test]
fn open_repairs_current_header_with_empty_coordination_identity() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("repair-empty-identity.ddb");

    let db = Db::open_or_create(&path, DbConfig::default())?;
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")?;
    db.execute("INSERT INTO t VALUES (1, 'alpha')")?;
    db.checkpoint()?;
    drop(db);

    let original_header = read_header_from_path(&path);
    assert!(!original_header.has_empty_database_id());

    let mut damaged_header = original_header.clone();
    damaged_header.database_id = [0_u8; 16];
    let mut bytes = std::fs::read(&path).expect("read database bytes");
    bytes[..DB_HEADER_SIZE].copy_from_slice(&damaged_header.encode());
    std::fs::write(&path, bytes).expect("write damaged header");
    assert!(read_header_from_path(&path).has_empty_database_id());

    let reopened = Db::open_or_create(&path, DbConfig::default())?;
    let result = reopened.execute("SELECT value FROM t WHERE id = 1")?;
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("alpha".to_string())]
    );
    drop(reopened);

    assert!(!read_header_from_path(&path).has_empty_database_id());
    Ok(())
}

#[test]
fn process_reader_slot_blocks_external_checkpoint_truncation() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("process_reader_retention.ddb");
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
    let token = db2.hold_snapshot()?;

    db1.execute("INSERT INTO t VALUES (1, 'held')")?;
    db1.checkpoint_wal()?;
    let wal_path = {
        let mut path = path.as_os_str().to_os_string();
        path.push(".wal");
        std::path::PathBuf::from(path)
    };
    let held_len = std::fs::metadata(&wal_path)
        .expect("stat wal with process reader")
        .len();
    assert!(
        held_len > crate::wal::format::WAL_HEADER_SIZE,
        "process reader should prevent WAL truncation, got {held_len}"
    );

    db2.release_snapshot(token)?;
    db1.checkpoint_wal()?;
    let released_len = std::fs::metadata(&wal_path)
        .expect("stat wal after release")
        .len();
    assert_eq!(released_len, crate::wal::format::WAL_HEADER_SIZE);
    Ok(())
}

#[test]
fn read_page_with_active_writer_still_sees_staged_page() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("staged_visible.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, val TEXT NOT NULL)")
        .expect("create table");
    {
        let mut txn = db.transaction().expect("begin txn");
        let insert = txn
            .prepare("INSERT INTO t (id, val) VALUES ($1, 'a')")
            .expect("prepare");
        for i in 1..=5 {
            insert
                .execute_in(&mut txn, &[Value::Int64(i)])
                .expect("insert");
        }
        txn.commit().expect("commit");
    }
    db.checkpoint().expect("checkpoint");

    let mut txn = db.transaction().expect("begin txn");
    let update = txn
        .prepare("UPDATE t SET val = 'staged' WHERE id = 1")
        .expect("prepare");
    update.execute_in(&mut txn, &[]).expect("update");

    // The staged page should still be visible via the read path before commit.
    let select = txn
        .prepare("SELECT val FROM t WHERE id = 1")
        .expect("prepare select");
    let result = select.execute_in(&mut txn, &[]).expect("select");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("staged".to_string())]
    );
    txn.commit().expect("commit");
}

#[test]
fn repeated_open_create_table_insert_keeps_header_valid() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("reopen_schema_header.ddb");

    for table_id in 0..5 {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute(&format!(
            "CREATE TABLE table_{table_id} (id INTEGER PRIMARY KEY, val TEXT)"
        ))
        .expect("create table");
        for row_id in 0..3 {
            db.execute(&format!(
                "INSERT INTO table_{table_id} VALUES ({row_id}, 'val_{row_id}')"
            ))
            .expect("insert row");
        }
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen db");
    for table_id in 0..5 {
        let result = db
            .execute(&format!("SELECT COUNT(*) FROM table_{table_id}"))
            .expect("count rows");
        assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
    }
}

// -------- Plan cache tests (Phase 1A) ----------

#[test]
fn plan_cache_caches_repeated_prepares() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_basic.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    let prep1 = db.prepare("SELECT * FROM t WHERE id = 1").expect("prepare");
    let prep2 = db.prepare("SELECT * FROM t WHERE id = 1").expect("prepare");
    let summary = db.plan_cache_summary().expect("summary");
    assert!(summary.total_hits >= 1);
    assert!(summary.total_misses >= 1);
    let _ = prep1;
    let _ = prep2;
}

#[test]
fn plan_cache_ddl_invalidates_eagerly() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_ddl.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("create table");

    let _ = db.prepare("SELECT * FROM t").expect("prepare");
    let before = db.plan_cache_summary().expect("summary");
    assert!(before.total_entries >= 1);

    db.execute("ALTER TABLE t ADD COLUMN val TEXT")
        .expect("alter table");
    let after = db.plan_cache_summary().expect("summary");
    assert_eq!(after.total_entries, 0);
}

#[test]
fn plan_cache_audit_context_does_not_evict() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_audit.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("create table");

    let _ = db.prepare("SELECT * FROM t").expect("prepare");
    let before = db.plan_cache_summary().expect("summary");
    let hits_before = before.total_hits;
    let entries_before = before.total_entries;
    assert!(entries_before >= 1);

    db.execute("SET AUDIT CONTEXT actor = 'tester'")
        .expect("audit context");
    let after = db.plan_cache_summary().expect("summary");
    assert_eq!(
        after.total_entries, entries_before,
        "audit context must not evict the plan cache"
    );

    let _ = db.prepare("SELECT * FROM t").expect("prepare");
    let after2 = db.plan_cache_summary().expect("summary");
    assert!(
        after2.total_hits > hits_before,
        "expected at least one new hit on re-prepare after audit context write"
    );
}

#[test]
fn plan_cache_pragma_flush_resets() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_flush.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("create table");
    let _ = db.prepare("SELECT * FROM t").expect("prepare");
    assert!(db.plan_cache_summary().expect("summary").total_entries >= 1);
    db.execute("PRAGMA flush_plan_cache").expect("pragma");
    assert_eq!(db.plan_cache_summary().expect("summary").total_entries, 0);
}

#[test]
fn plan_cache_pragma_flush_local_resets() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_flush_local.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("create table");
    let _ = db
        .prepare("SELECT * FROM t WHERE id = $1")
        .expect("prepare");
    assert!(db.plan_cache_summary().expect("summary").total_entries >= 1);
    db.execute("PRAGMA flush_plan_cache = local")
        .expect("pragma");
    let summary = db.plan_cache_summary().expect("summary");
    assert_eq!(summary.total_entries, 0);
    assert_eq!(summary.total_hits, 0);
    assert_eq!(summary.total_misses, 0);
}

#[test]
fn plan_cache_summary_api_works() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_view.ddb");
    let db = Db::create(&path, DbConfig::default()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("create table");
    let _ = db.prepare("SELECT * FROM t").expect("prepare");
    let result = db
        .execute("SELECT * FROM sys.plan_cache_summary")
        .expect("summary view");
    assert_eq!(result.rows().len(), 1);
    let result = db
        .execute("SELECT * FROM sys.plan_cache")
        .expect("entries view");
    let _ = result;
}

#[test]
fn plan_cache_doctor_reports_disabled_cache() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("plan_cache_doctor.ddb");
    let mut config = DbConfig::default();
    config.with_plan_cache(|cfg| cfg.enabled = false);
    let db = Db::create(&path, config).expect("create db");
    let result = db
        .execute("SELECT * FROM sys.doctor_findings")
        .expect("doctor findings");
    assert!(
        result.rows().iter().any(|row| matches!(
            row.values().first(),
            Some(Value::Text(id)) if id == "plan-cache.disabled"
        )),
        "disabled plan cache should be visible through sys.doctor_findings"
    );
}

#[test]
fn resident_delete_tombstones_persist_and_survive_reopen() {
    // ADR 0200: deletes on a resident table persist as in-place payload
    // tombstones. Verify same-transaction visibility, post-commit visibility,
    // durability across reopen, and that survivors/aggregates stay correct.
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("resident-tombstones.ddb");
    let resident_config = || DbConfig {
        paged_row_storage: false,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, resident_config()).expect("create db");
        db.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT NOT NULL, n INTEGER NOT NULL)",
        )
        .expect("create table");
        db.execute("CREATE INDEX ix_t_n ON t(n)")
            .expect("create index");
        for id in 1_i64..=200 {
            db.execute(&format!(
                "INSERT INTO t (id, label, n) VALUES ({id}, 'row-{id}', {})",
                id % 10
            ))
            .expect("insert");
        }
        db.checkpoint().expect("checkpoint");

        // Delete a scattered set inside one explicit transaction; deletions must
        // be visible to later statements in the same transaction.
        db.begin_transaction().expect("begin");
        for id in [3_i64, 17, 42, 99, 150, 200] {
            db.execute(&format!("DELETE FROM t WHERE id = {id}"))
                .expect("delete");
            let still = db
                .execute(&format!("SELECT COUNT(*) FROM t WHERE id = {id}"))
                .expect("select deleted");
            assert_eq!(
                scalar_i64(&still),
                0,
                "row {id} must be gone mid-transaction"
            );
        }
        let count_in_txn = db.execute("SELECT COUNT(*) FROM t").expect("count in txn");
        assert_eq!(scalar_i64(&count_in_txn), 194);
        db.commit_transaction().expect("commit");

        let count = db.execute("SELECT COUNT(*) FROM t").expect("count");
        assert_eq!(scalar_i64(&count), 194);
        // Index-driven lookup must not resurface a deleted row.
        let by_index = db
            .execute("SELECT COUNT(*) FROM t WHERE n = 0")
            .expect("count by index");
        // ids divisible by 10 -> 10,20,...,200 == 20 rows; deleted ids 150 and
        // 200 both have n=0, so 20 - 2 = 18 remain.
        assert_eq!(scalar_i64(&by_index), 18);
    }

    // Reopen: tombstoned rows must remain absent and survivors intact.
    {
        let db = Db::open_or_create(&path, resident_config()).expect("reopen db");
        let count = db
            .execute("SELECT COUNT(*) FROM t")
            .expect("count after reopen");
        assert_eq!(scalar_i64(&count), 194);
        for id in [3_i64, 17, 42, 99, 150, 200] {
            let r = db
                .execute(&format!("SELECT COUNT(*) FROM t WHERE id = {id}"))
                .expect("select");
            assert_eq!(
                scalar_i64(&r),
                0,
                "deleted row {id} reappeared after reopen"
            );
        }
        let survivor = db
            .execute("SELECT label FROM t WHERE id = 4")
            .expect("survivor");
        assert_eq!(scalar_text(&survivor), "row-4");

        // A second round of deletes (now over an already-tombstoned payload)
        // must also persist correctly and reopen cleanly.
        db.execute("DELETE FROM t WHERE id < 50")
            .expect("bulk delete");
        let count = db
            .execute("SELECT COUNT(*) FROM t")
            .expect("count after bulk");
        // 194 survivors minus ids in 1..=49 still present. Deleted-already in
        // 1..50: 3,17,42 (3 rows). So 49 - 3 = 46 removed now.
        assert_eq!(scalar_i64(&count), 148);
        db.checkpoint().expect("checkpoint after bulk delete");
    }

    {
        let db = Db::open_or_create(&path, resident_config()).expect("reopen db 2");
        let count = db
            .execute("SELECT COUNT(*) FROM t")
            .expect("count after reopen 2");
        assert_eq!(scalar_i64(&count), 148);
        let gone = db
            .execute("SELECT COUNT(*) FROM t WHERE id < 50")
            .expect("count low ids");
        assert_eq!(scalar_i64(&gone), 0);
    }
}

#[test]
fn resident_delete_rollback_restores_rows() {
    // A rolled-back transaction must not tombstone anything.
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("resident-tombstone-rollback.ddb");
    let resident_config = || DbConfig {
        paged_row_storage: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, resident_config()).expect("create db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
        .expect("create table");
    for id in 1_i64..=50 {
        db.execute(&format!("INSERT INTO t (id, v) VALUES ({id}, 'v{id}')"))
            .expect("insert");
    }
    db.checkpoint().expect("checkpoint");

    db.begin_transaction().expect("begin");
    db.execute("DELETE FROM t WHERE id <= 25").expect("delete");
    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count")),
        25
    );
    db.rollback_transaction().expect("rollback");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count")),
        50,
        "rollback must restore all rows"
    );
    drop(db);
    let db = Db::open_or_create(&path, resident_config()).expect("reopen");
    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count")),
        50,
        "rolled-back delete must not persist"
    );
}

#[derive(Clone, Copy, Debug)]
enum BootstrapSyncBehavior {
    Block,
    Error,
    Panic,
    Pass,
}

#[derive(Debug)]
struct BootstrapSyncTestState {
    behavior: BootstrapSyncBehavior,
    fail_wal_open: bool,
    sync_entered: AtomicBool,
    sync_finished: AtomicBool,
    sync_calls: AtomicU64,
    wal_open_calls: AtomicU64,
    wal_create_new_calls: AtomicU64,
    wal_opens_during_sync: AtomicU64,
    wal_recovery_opens_during_sync: AtomicU64,
    inject_wal_acquire_race: AtomicBool,
    wal_race_injected: AtomicBool,
    wal_file_exists_calls: AtomicU64,
    database_reads_during_sync: AtomicU64,
    database_file_sizes_during_sync: AtomicU64,
    database_other_ops_during_sync: AtomicU64,
    canonicalize_calls_during_sync: AtomicU64,
    sync_thread: Mutex<Option<std::thread::ThreadId>>,
    released: Mutex<bool>,
    wake: Condvar,
}

impl BootstrapSyncTestState {
    fn new(behavior: BootstrapSyncBehavior, fail_wal_open: bool) -> Self {
        Self {
            behavior,
            fail_wal_open,
            sync_entered: AtomicBool::new(false),
            sync_finished: AtomicBool::new(false),
            sync_calls: AtomicU64::new(0),
            wal_open_calls: AtomicU64::new(0),
            wal_create_new_calls: AtomicU64::new(0),
            wal_opens_during_sync: AtomicU64::new(0),
            wal_recovery_opens_during_sync: AtomicU64::new(0),
            inject_wal_acquire_race: AtomicBool::new(false),
            wal_race_injected: AtomicBool::new(false),
            wal_file_exists_calls: AtomicU64::new(0),
            database_reads_during_sync: AtomicU64::new(0),
            database_file_sizes_during_sync: AtomicU64::new(0),
            database_other_ops_during_sync: AtomicU64::new(0),
            canonicalize_calls_during_sync: AtomicU64::new(0),
            sync_thread: Mutex::new(None),
            released: Mutex::new(false),
            wake: Condvar::new(),
        }
    }

    fn wait_until_sync_enters(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut released = self.released.lock().expect("release lock");
        while !self.sync_entered.load(AtomicOrdering::Acquire) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "bootstrap sync did not start");
            let (guard, timeout) = self
                .wake
                .wait_timeout(released, remaining)
                .expect("wait for bootstrap sync");
            released = guard;
            assert!(
                !timeout.timed_out() || self.sync_entered.load(AtomicOrdering::Acquire),
                "bootstrap sync did not start"
            );
        }
    }

    fn release_sync(&self) {
        *self.released.lock().expect("release lock") = true;
        self.wake.notify_all();
    }

    fn wait_until_wal_opens(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.wal_open_calls.load(AtomicOrdering::Acquire) == 0 {
            assert!(
                Instant::now() < deadline,
                "database initialization did not overlap bootstrap sync"
            );
            thread::yield_now();
        }
    }
}

#[derive(Debug)]
struct BootstrapSyncTestVfs {
    inner: crate::vfs::mem::MemVfs,
    state: Arc<BootstrapSyncTestState>,
    concurrent_bootstrap_sync: bool,
}

impl BootstrapSyncTestVfs {
    fn new(state: Arc<BootstrapSyncTestState>, concurrent_bootstrap_sync: bool) -> Self {
        Self {
            inner: crate::vfs::mem::MemVfs::default(),
            state,
            concurrent_bootstrap_sync,
        }
    }

    fn maybe_inject_competing_wal(&self, path: &Path) -> Result<()> {
        if !self
            .state
            .inject_wal_acquire_race
            .swap(false, AtomicOrdering::AcqRel)
        {
            return Ok(());
        }
        drop(crate::vfs::Vfs::open(
            &self.inner,
            path,
            crate::vfs::OpenMode::CreateNew,
            crate::vfs::FileKind::Wal,
        )?);
        // Publish completion only after the competing WAL exists. Observing an
        // attempted CreateNew does not establish that the injection finished.
        self.state
            .wal_race_injected
            .store(true, AtomicOrdering::Release);
        Ok(())
    }
}

impl crate::vfs::Vfs for BootstrapSyncTestVfs {
    fn open(
        &self,
        path: &Path,
        mode: crate::vfs::OpenMode,
        kind: crate::vfs::FileKind,
    ) -> Result<Arc<dyn crate::vfs::VfsFile>> {
        if kind == crate::vfs::FileKind::Wal {
            if mode == crate::vfs::OpenMode::CreateNew {
                self.state
                    .wal_create_new_calls
                    .fetch_add(1, AtomicOrdering::Relaxed);
                self.maybe_inject_competing_wal(path)?;
            }
            if self.concurrent_bootstrap_sync
                && matches!(self.state.behavior, BootstrapSyncBehavior::Block)
            {
                let deadline = Instant::now() + Duration::from_secs(5);
                while !self.state.sync_entered.load(AtomicOrdering::Acquire) {
                    assert!(
                        Instant::now() < deadline,
                        "WAL initialization waited too long for bootstrap sync to start"
                    );
                    thread::yield_now();
                }
            }
            self.state
                .wal_open_calls
                .fetch_add(1, AtomicOrdering::Relaxed);
            if self.state.sync_entered.load(AtomicOrdering::Acquire)
                && !self.state.sync_finished.load(AtomicOrdering::Acquire)
            {
                self.state
                    .wal_opens_during_sync
                    .fetch_add(1, AtomicOrdering::Relaxed);
                if mode != crate::vfs::OpenMode::CreateNew {
                    self.state
                        .wal_recovery_opens_during_sync
                        .fetch_add(1, AtomicOrdering::Relaxed);
                }
            }
            if self.state.fail_wal_open {
                return Err(DbError::internal("injected WAL open failure"));
            }
        }
        let inner = crate::vfs::Vfs::open(&self.inner, path, mode, kind)?;
        Ok(Arc::new(BootstrapSyncTestFile {
            inner,
            state: Arc::clone(&self.state),
        }))
    }

    fn file_exists(&self, path: &Path) -> Result<bool> {
        if path.as_os_str().to_string_lossy().ends_with(".wal")
            && self
                .state
                .inject_wal_acquire_race
                .load(AtomicOrdering::Acquire)
        {
            let call = self
                .state
                .wal_file_exists_calls
                .fetch_add(1, AtomicOrdering::AcqRel);
            if call == 0 {
                // Reproduce the old check/open race: an initial observation
                // sees no WAL, then the competing actor wins creation before
                // the acquisition itself.
                return Ok(false);
            }
            self.maybe_inject_competing_wal(path)?;
        }
        crate::vfs::Vfs::file_exists(&self.inner, path)
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        crate::vfs::Vfs::remove_file(&self.inner, path)
    }

    fn canonicalize_path(&self, path: &Path) -> Result<std::path::PathBuf> {
        if self.state.sync_entered.load(AtomicOrdering::Acquire)
            && !self.state.sync_finished.load(AtomicOrdering::Acquire)
        {
            self.state
                .canonicalize_calls_during_sync
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        crate::vfs::Vfs::canonicalize_path(&self.inner, path)
    }

    fn concurrent_bootstrap_sync_reservation(
        &self,
    ) -> Option<Box<dyn crate::vfs::BootstrapSyncReservation + '_>> {
        self.concurrent_bootstrap_sync
            .then(|| Box::new(()) as Box<dyn crate::vfs::BootstrapSyncReservation>)
    }
}

#[derive(Debug)]
struct BootstrapSyncTestFile {
    inner: Arc<dyn crate::vfs::VfsFile>,
    state: Arc<BootstrapSyncTestState>,
}

impl BootstrapSyncTestFile {
    fn record_main_file_overlap(&self, counter: &AtomicU64) {
        if self.inner.kind() == crate::vfs::FileKind::Database
            && self.state.sync_entered.load(AtomicOrdering::Acquire)
            && !self.state.sync_finished.load(AtomicOrdering::Acquire)
        {
            counter.fetch_add(1, AtomicOrdering::Relaxed);
        }
    }
}

impl crate::vfs::VfsFile for BootstrapSyncTestFile {
    fn kind(&self) -> crate::vfs::FileKind {
        self.inner.kind()
    }

    fn path(&self) -> &Path {
        self.inner.path()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.record_main_file_overlap(&self.state.database_reads_during_sync);
        self.inner.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.record_main_file_overlap(&self.state.database_other_ops_during_sync);
        self.inner.write_at(offset, buf)
    }

    fn write_all_at_many(&self, writes: &[(u64, &[u8])]) -> Result<()> {
        self.record_main_file_overlap(&self.state.database_other_ops_during_sync);
        self.inner.write_all_at_many(writes)
    }

    fn advise_sequential(&self) -> Result<()> {
        self.record_main_file_overlap(&self.state.database_other_ops_during_sync);
        self.inner.advise_sequential()
    }

    fn sync_data(&self) -> Result<()> {
        if self.inner.kind() != crate::vfs::FileKind::Database {
            return self.inner.sync_data();
        }
        self.state.sync_calls.fetch_add(1, AtomicOrdering::Relaxed);
        *self.state.sync_thread.lock().expect("sync thread lock") =
            Some(std::thread::current().id());
        self.state.sync_entered.store(true, AtomicOrdering::Release);
        self.state.wake.notify_all();

        match self.state.behavior {
            BootstrapSyncBehavior::Block => {
                let mut released = self.state.released.lock().expect("release lock");
                while !*released {
                    released = self.state.wake.wait(released).expect("sync wait");
                }
                self.inner.sync_data()?;
                self.state
                    .sync_finished
                    .store(true, AtomicOrdering::Release);
                Ok(())
            }
            BootstrapSyncBehavior::Error => {
                self.state
                    .sync_finished
                    .store(true, AtomicOrdering::Release);
                Err(DbError::io(
                    "injected bootstrap sync error",
                    std::io::Error::other("injected bootstrap sync error"),
                ))
            }
            BootstrapSyncBehavior::Panic => panic!("injected bootstrap sync panic"),
            BootstrapSyncBehavior::Pass => {
                self.inner.sync_data()?;
                self.state
                    .sync_finished
                    .store(true, AtomicOrdering::Release);
                Ok(())
            }
        }
    }

    fn sync_metadata(&self) -> Result<()> {
        self.record_main_file_overlap(&self.state.database_other_ops_during_sync);
        self.inner.sync_metadata()
    }

    fn file_size(&self) -> Result<u64> {
        self.record_main_file_overlap(&self.state.database_file_sizes_during_sync);
        self.inner.file_size()
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.record_main_file_overlap(&self.state.database_other_ops_during_sync);
        self.inner.set_len(len)
    }

    fn try_lock_range(
        &self,
        offset: u64,
        len: u64,
        exclusive: bool,
    ) -> Result<Option<Box<dyn crate::vfs::VfsFileLock>>> {
        self.record_main_file_overlap(&self.state.database_other_ops_during_sync);
        self.inner.try_lock_range(offset, len, exclusive)
    }
}

#[test]
fn capability_enabled_create_overlaps_initialization_and_joins_bootstrap_sync() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("concurrent-bootstrap-sync.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Block,
        false,
    ));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(
        Arc::clone(&state),
        true,
    )));
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let create_path = path.clone();
    let create_vfs = vfs.clone();
    let create_thread = thread::spawn(move || {
        let result = Db::create_with_vfs(&create_path, open_path_test_config(), create_vfs);
        result_tx.send(result).expect("send create result");
    });
    let create_thread_id = create_thread.thread().id();

    state.wait_until_sync_enters();
    state.wait_until_wal_opens();
    assert!(
        result_rx.try_recv().is_err(),
        "create must not return before the durability worker joins"
    );
    assert_eq!(
        state
            .database_reads_during_sync
            .load(AtomicOrdering::Acquire),
        0,
        "fresh initialization must not read the main file during sync"
    );
    assert_eq!(
        state
            .database_file_sizes_during_sync
            .load(AtomicOrdering::Acquire),
        0,
        "fresh initialization must use the known two-page bootstrap length"
    );
    assert_eq!(
        state
            .database_other_ops_during_sync
            .load(AtomicOrdering::Acquire),
        0,
        "the worker sync must be the only main-file operation during overlap"
    );
    assert_eq!(
        state
            .canonicalize_calls_during_sync
            .load(AtomicOrdering::Acquire),
        0,
        "fresh initialization must reuse the canonical path resolved before overlap"
    );

    let second_create = Db::create_with_vfs(&path, open_path_test_config(), vfs.clone());
    assert!(
        second_create.is_err(),
        "same-path CreateNew should fail without waiting on the sync worker"
    );

    state.release_sync();
    let db = result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("create should finish after sync release")?;
    create_thread.join().expect("create thread");
    assert_eq!(state.sync_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(state.wal_opens_during_sync.load(AtomicOrdering::Acquire), 1);
    assert_ne!(
        *state.sync_thread.lock().expect("sync thread lock"),
        Some(create_thread_id),
        "bootstrap sync should not run on the create caller"
    );
    db.execute("CREATE TABLE ready (id INTEGER PRIMARY KEY)")?;
    Ok(())
}

#[test]
fn wal_created_at_fresh_acquisition_waits_for_bootstrap_sync_before_recovery() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("wal-create-race-bootstrap-sync.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Block,
        false,
    ));
    state
        .inject_wal_acquire_race
        .store(true, AtomicOrdering::Release);
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(
        Arc::clone(&state),
        true,
    )));
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let create_thread = {
        let path = path.clone();
        let vfs = vfs.clone();
        thread::spawn(move || {
            result_tx
                .send(Db::create_with_vfs(&path, open_path_test_config(), vfs))
                .expect("send create result");
        })
    };

    state.wait_until_sync_enters();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !state.wal_race_injected.load(AtomicOrdering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "fresh WAL acquisition did not complete the competing WAL injection"
        );
        thread::yield_now();
    }
    assert_eq!(state.wal_create_new_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(
        state
            .wal_recovery_opens_during_sync
            .load(AtomicOrdering::Acquire),
        0,
        "a WAL that wins the CreateNew race must not be opened for recovery during main-file sync"
    );
    assert!(
        result_rx.try_recv().is_err(),
        "create must join its bootstrap sync before retrying WAL recovery"
    );

    state.release_sync();
    let db = result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("create should retry after bootstrap sync")?;
    create_thread.join().expect("create thread");
    assert!(state.wal_open_calls.load(AtomicOrdering::Acquire) >= 2);
    assert_eq!(
        state
            .wal_recovery_opens_during_sync
            .load(AtomicOrdering::Acquire),
        0
    );
    db.execute("CREATE TABLE recovered_after_race (id INTEGER PRIMARY KEY)")?;
    Ok(())
}

#[test]
fn concurrent_bootstrap_sync_error_precedes_initialization_error() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("bootstrap-sync-error-precedence.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Error,
        true,
    ));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(
        Arc::clone(&state),
        true,
    )));

    let error = Db::create_with_vfs(&path, open_path_test_config(), vfs)
        .expect_err("bootstrap sync failure must prevent Db return");
    assert!(matches!(error, DbError::Io { .. }));
    assert!(error.to_string().contains("injected bootstrap sync error"));
    assert_eq!(state.sync_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(state.wal_open_calls.load(AtomicOrdering::Acquire), 1);
}

#[test]
fn bootstrap_sync_worker_panic_is_a_typed_internal_error() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("bootstrap-sync-panic.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Panic,
        false,
    ));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(state, true)));

    let error = Db::create_with_vfs(&path, open_path_test_config(), vfs)
        .expect_err("worker panic must prevent Db return");
    assert!(matches!(error, DbError::Internal { .. }));
    assert!(error.to_string().contains("bootstrap sync worker panicked"));
}

#[test]
fn bootstrap_sync_spawn_failure_falls_back_to_inline_sync_before_initialization() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("bootstrap-sync-spawn-fallback.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Pass,
        false,
    ));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(
        Arc::clone(&state),
        true,
    )));
    let caller_thread = std::thread::current().id();
    force_next_bootstrap_sync_spawn_failure();

    let db = Db::create_with_vfs(&path, open_path_test_config(), vfs)?;
    assert_eq!(state.sync_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(
        *state.sync_thread.lock().expect("sync thread lock"),
        Some(caller_thread),
        "fallback sync must run inline on the create caller"
    );
    assert!(state.sync_finished.load(AtomicOrdering::Acquire));
    assert_eq!(state.wal_open_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(state.wal_opens_during_sync.load(AtomicOrdering::Acquire), 0);
    drop(db);
    Ok(())
}

#[test]
fn custom_vfs_without_capability_keeps_bootstrap_sync_inline() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("inline-custom-bootstrap-sync.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Pass,
        false,
    ));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(
        Arc::clone(&state),
        false,
    )));
    let caller_thread = std::thread::current().id();

    let db = Db::create_with_vfs(&path, open_path_test_config(), vfs)?;
    assert_eq!(
        *state.sync_thread.lock().expect("sync thread lock"),
        Some(caller_thread)
    );
    assert_eq!(state.sync_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(state.wal_opens_during_sync.load(AtomicOrdering::Acquire), 0);
    drop(db);
    Ok(())
}

#[test]
fn orphan_wal_sidecar_defers_recovery_until_bootstrap_sync_joins() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("orphan-wal-bootstrap-sync.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Pass,
        false,
    ));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(BootstrapSyncTestVfs::new(
        Arc::clone(&state),
        true,
    )));
    let mut wal_path = path.as_os_str().to_os_string();
    wal_path.push(".wal");
    drop(vfs.open(
        Path::new(&wal_path),
        crate::vfs::OpenMode::CreateNew,
        crate::vfs::FileKind::Wal,
    )?);
    state.wal_create_new_calls.store(0, AtomicOrdering::Release);
    let db = Db::create_with_vfs(&path, open_path_test_config(), vfs)?;
    assert_ne!(
        *state.sync_thread.lock().expect("sync thread lock"),
        Some(std::thread::current().id()),
        "an orphan WAL should be detected atomically while the scoped worker owns bootstrap sync"
    );
    assert_eq!(state.sync_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(state.wal_create_new_calls.load(AtomicOrdering::Acquire), 1);
    assert_eq!(
        state
            .wal_recovery_opens_during_sync
            .load(AtomicOrdering::Acquire),
        0,
        "existing-WAL recovery must wait until bootstrap sync joins"
    );
    assert_eq!(
        state
            .database_reads_during_sync
            .load(AtomicOrdering::Acquire),
        0
    );
    drop(db);
    Ok(())
}

#[test]
fn failpoint_install_serializes_with_reserved_concurrent_bootstrap_sync() -> Result<()> {
    let _failpoint_guard = crate::vfs::faulty::test_failpoint_lock()
        .lock()
        .expect("failpoint test lock");
    crate::vfs::faulty::clear_failpoints()?;

    let temp = TempDir::new().expect("tempdir");
    let path = temp
        .path()
        .join("bootstrap-sync-failpoint-install-race.ddb");
    let state = Arc::new(BootstrapSyncTestState::new(
        BootstrapSyncBehavior::Block,
        false,
    ));
    let inner: Arc<dyn crate::vfs::Vfs> =
        Arc::new(BootstrapSyncTestVfs::new(Arc::clone(&state), true));
    let vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(crate::vfs::faulty::FaultyVfs::wrap(inner)));
    let (create_tx, create_rx) = std::sync::mpsc::channel();
    let create_thread = {
        let path = path.clone();
        let vfs = vfs.clone();
        thread::spawn(move || {
            create_tx
                .send(Db::create_with_vfs(&path, open_path_test_config(), vfs))
                .expect("send create result");
        })
    };
    state.wait_until_sync_enters();

    let (install_started_tx, install_started_rx) = std::sync::mpsc::channel();
    let (install_result_tx, install_result_rx) = std::sync::mpsc::channel();
    let install_thread = thread::spawn(move || {
        install_started_tx.send(()).expect("send install start");
        let result = crate::vfs::faulty::install_failpoint(crate::vfs::faulty::Failpoint {
            label: "db.fsync".to_string(),
            trigger_on: 1,
            action: crate::vfs::faulty::FailAction::Error,
        });
        install_result_tx.send(result).expect("send install result");
    });
    install_started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("installer should start");
    assert!(
        install_result_rx
            .recv_timeout(Duration::from_millis(50))
            .is_err(),
        "failpoint install must wait for the reserved sync operation"
    );

    state.release_sync();
    let db = create_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("create should finish after sync release")?;
    create_thread.join().expect("create thread");
    install_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("install should resume after reservation release")?;
    install_thread.join().expect("install thread");
    assert!(
        crate::vfs::faulty::failpoint_logs()?.is_empty(),
        "a failpoint installed after the completed sync must not claim a skipped hit"
    );
    crate::vfs::faulty::clear_failpoints()?;
    drop(db);
    Ok(())
}

#[derive(Debug, Default)]
struct OpenPathVfsCounts {
    database_open_attempts: std::sync::atomic::AtomicU64,
    wal_open_attempts: std::sync::atomic::AtomicU64,
    database_header_reads: std::sync::atomic::AtomicU64,
    database_data_syncs: std::sync::atomic::AtomicU64,
    database_metadata_syncs: std::sync::atomic::AtomicU64,
    database_file_size_calls: std::sync::atomic::AtomicU64,
    canonicalize_calls: std::sync::atomic::AtomicU64,
}

impl OpenPathVfsCounts {
    fn reset(&self) {
        self.database_open_attempts
            .store(0, AtomicOrdering::Release);
        self.wal_open_attempts.store(0, AtomicOrdering::Release);
        self.database_header_reads.store(0, AtomicOrdering::Release);
        self.database_data_syncs.store(0, AtomicOrdering::Release);
        self.database_metadata_syncs
            .store(0, AtomicOrdering::Release);
        self.database_file_size_calls
            .store(0, AtomicOrdering::Release);
        self.canonicalize_calls.store(0, AtomicOrdering::Release);
    }
}

#[derive(Debug)]
struct OpenPathCountingVfs {
    inner: crate::vfs::mem::MemVfs,
    counts: Arc<OpenPathVfsCounts>,
}

impl OpenPathCountingVfs {
    fn new(counts: Arc<OpenPathVfsCounts>) -> Self {
        Self {
            inner: crate::vfs::mem::MemVfs::default(),
            counts,
        }
    }
}

impl crate::vfs::Vfs for OpenPathCountingVfs {
    fn open(
        &self,
        path: &Path,
        mode: crate::vfs::OpenMode,
        kind: crate::vfs::FileKind,
    ) -> Result<Arc<dyn crate::vfs::VfsFile>> {
        if kind == crate::vfs::FileKind::Database {
            self.counts
                .database_open_attempts
                .fetch_add(1, AtomicOrdering::Relaxed);
        } else if kind == crate::vfs::FileKind::Wal {
            self.counts
                .wal_open_attempts
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        let inner = crate::vfs::Vfs::open(&self.inner, path, mode, kind)?;
        Ok(Arc::new(OpenPathCountingFile {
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
        self.counts
            .canonicalize_calls
            .fetch_add(1, AtomicOrdering::Relaxed);
        crate::vfs::Vfs::canonicalize_path(&self.inner, path)
    }

    // Exercise the native-path open flow while retaining deterministic,
    // process-local test storage.
    fn is_memory(&self) -> bool {
        false
    }

    fn concurrent_bootstrap_sync_reservation(
        &self,
    ) -> Option<Box<dyn crate::vfs::BootstrapSyncReservation + '_>> {
        Some(Box::new(()))
    }
}

#[derive(Debug)]
struct OpenPathCountingFile {
    inner: Arc<dyn crate::vfs::VfsFile>,
    counts: Arc<OpenPathVfsCounts>,
}

impl crate::vfs::VfsFile for OpenPathCountingFile {
    fn kind(&self) -> crate::vfs::FileKind {
        self.inner.kind()
    }

    fn path(&self) -> &Path {
        self.inner.path()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        if self.inner.kind() == crate::vfs::FileKind::Database
            && offset == 0
            && buf.len() == DB_HEADER_SIZE
        {
            self.counts
                .database_header_reads
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.inner.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, buf)
    }

    fn write_all_at_many(&self, writes: &[(u64, &[u8])]) -> Result<()> {
        self.inner.write_all_at_many(writes)
    }

    fn advise_sequential(&self) -> Result<()> {
        self.inner.advise_sequential()
    }

    fn sync_data(&self) -> Result<()> {
        if self.inner.kind() == crate::vfs::FileKind::Database {
            self.counts
                .database_data_syncs
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.inner.sync_data()
    }

    fn sync_metadata(&self) -> Result<()> {
        if self.inner.kind() == crate::vfs::FileKind::Database {
            self.counts
                .database_metadata_syncs
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.inner.sync_metadata()
    }

    fn file_size(&self) -> Result<u64> {
        if self.inner.kind() == crate::vfs::FileKind::Database {
            self.counts
                .database_file_size_calls
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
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
        self.inner.try_lock_range(offset, len, exclusive)
    }
}

fn open_path_test_config() -> DbConfig {
    DbConfig {
        process_coordination: crate::config::ProcessCoordinationMode::SingleProcessUnsafe,
        background_checkpoint_worker: false,
        wal_checkpoint_threshold_pages: 0,
        wal_checkpoint_threshold_bytes: 0,
        ..DbConfig::default()
    }
}

#[test]
fn create_and_existing_open_each_open_the_database_file_once() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("single-main-file-open.ddb");
    let counts = Arc::new(OpenPathVfsCounts::default());
    let counting_vfs = Arc::new(OpenPathCountingVfs::new(Arc::clone(&counts)));
    let vfs = crate::vfs::VfsHandle::from_vfs(counting_vfs);

    let db = Db::create_with_vfs(&path, open_path_test_config(), vfs.clone())?;
    assert_eq!(
        counts.database_open_attempts.load(AtomicOrdering::Acquire),
        1
    );
    assert_eq!(
        counts.database_header_reads.load(AtomicOrdering::Acquire),
        0,
        "a freshly constructed header should be reused"
    );
    assert_eq!(
        counts.database_data_syncs.load(AtomicOrdering::Acquire),
        1,
        "fresh database creation must retain its durable data-and-length barrier"
    );
    assert_eq!(
        counts.database_metadata_syncs.load(AtomicOrdering::Acquire),
        0
    );
    assert_eq!(
        counts
            .database_file_size_calls
            .load(AtomicOrdering::Acquire),
        0,
        "fresh pager initialization should use the known two-page bootstrap length"
    );
    drop(db);

    counts.reset();
    let reopened = Db::open_existing_with_vfs(&path, open_path_test_config(), vfs)?;
    assert_eq!(
        counts.database_open_attempts.load(AtomicOrdering::Acquire),
        1
    );
    assert_eq!(
        counts.database_header_reads.load(AtomicOrdering::Acquire),
        1,
        "existing databases must still validate their persisted header"
    );
    assert_eq!(
        counts
            .database_file_size_calls
            .load(AtomicOrdering::Acquire),
        1,
        "WAL initialization should consume the pager's cached page count"
    );
    drop(reopened);
    Ok(())
}

#[test]
fn optimized_open_path_preserves_existing_and_malformed_file_failures() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let existing_path = temp.path().join("already-exists.ddb");
    let malformed_path = temp.path().join("malformed.ddb");
    let counts = Arc::new(OpenPathVfsCounts::default());
    let counting_vfs = Arc::new(OpenPathCountingVfs::new(Arc::clone(&counts)));
    let vfs = crate::vfs::VfsHandle::from_vfs(counting_vfs);

    drop(Db::create_with_vfs(
        &existing_path,
        open_path_test_config(),
        vfs.clone(),
    )?);
    counts.reset();
    let error = Db::create_with_vfs(&existing_path, open_path_test_config(), vfs.clone())
        .expect_err("CreateNew must reject an existing database");
    assert!(matches!(error, DbError::Io { .. }));
    assert_eq!(
        counts.database_open_attempts.load(AtomicOrdering::Acquire),
        1
    );
    assert_eq!(
        counts.database_header_reads.load(AtomicOrdering::Acquire),
        0
    );

    let malformed = vfs.open(
        &malformed_path,
        crate::vfs::OpenMode::CreateNew,
        crate::vfs::FileKind::Database,
    )?;
    crate::vfs::write_all_at(malformed.as_ref(), 0, &[0_u8; DB_HEADER_SIZE])?;
    drop(malformed);
    counts.reset();
    let error = Db::open_existing_with_vfs(&malformed_path, open_path_test_config(), vfs)
        .expect_err("malformed persisted headers must still be rejected");
    assert!(matches!(error, DbError::Corruption { .. }));
    assert_eq!(
        counts.database_open_attempts.load(AtomicOrdering::Acquire),
        1
    );
    assert_eq!(
        counts.database_header_reads.load(AtomicOrdering::Acquire),
        1
    );
    Ok(())
}

#[test]
fn optimized_open_path_preserves_create_sync_and_existing_open_read_failpoints() -> Result<()> {
    let _failpoint_guard = crate::vfs::faulty::test_failpoint_lock()
        .lock()
        .expect("failpoint test lock");
    crate::vfs::faulty::clear_failpoints()?;

    let temp = TempDir::new().expect("tempdir");
    let create_path = temp.path().join("create-sync-failure.ddb");
    let open_path = temp.path().join("open-read-failure.ddb");
    let counts = Arc::new(OpenPathVfsCounts::default());
    let counting_vfs = Arc::new(OpenPathCountingVfs::new(Arc::clone(&counts)));
    let raw_vfs = crate::vfs::VfsHandle::from_vfs(counting_vfs.clone());
    let faulty_vfs = crate::vfs::VfsHandle::from_vfs(Arc::new(
        crate::vfs::faulty::FaultyVfs::wrap(counting_vfs),
    ));

    crate::vfs::faulty::install_failpoint(crate::vfs::faulty::Failpoint {
        label: "db.fsync".to_string(),
        trigger_on: 1,
        action: crate::vfs::faulty::FailAction::Error,
    })?;
    let error = Db::create_with_vfs(&create_path, open_path_test_config(), faulty_vfs.clone())
        .expect_err("the durable create barrier failure must be surfaced");
    assert!(matches!(error, DbError::Io { .. }));
    assert_eq!(
        counts.database_open_attempts.load(AtomicOrdering::Acquire),
        1
    );
    assert_eq!(
        counts.database_header_reads.load(AtomicOrdering::Acquire),
        0
    );
    assert_eq!(
        counts.wal_open_attempts.load(AtomicOrdering::Acquire),
        0,
        "sync failure must retain inline ordering and prevent WAL initialization"
    );
    assert_eq!(
        crate::vfs::faulty::failpoint_logs()?
            .into_iter()
            .filter(|entry| entry.label == "db.fsync")
            .collect::<Vec<_>>(),
        vec![crate::vfs::faulty::FailpointLogEntry {
            label: "db.fsync".to_string(),
            hit: 1,
            outcome: "error".to_string(),
        }],
        "the owner thread must observe the create sync failpoint exactly once"
    );

    let drop_sync_path = temp.path().join("create-drop-sync.ddb");
    crate::vfs::faulty::clear_failpoints()?;
    counts.reset();
    crate::vfs::faulty::install_failpoint(crate::vfs::faulty::Failpoint {
        label: "db.fsync".to_string(),
        trigger_on: 1,
        action: crate::vfs::faulty::FailAction::DropSync,
    })?;
    drop(Db::create_with_vfs(
        &drop_sync_path,
        open_path_test_config(),
        faulty_vfs.clone(),
    )?);
    assert_eq!(
        crate::vfs::faulty::failpoint_logs()?
            .into_iter()
            .filter(|entry| entry.label == "db.fsync")
            .collect::<Vec<_>>(),
        vec![crate::vfs::faulty::FailpointLogEntry {
            label: "db.fsync".to_string(),
            hit: 1,
            outcome: "drop_sync".to_string(),
        }],
        "dropped create sync must be decided exactly once on its owner thread"
    );
    assert_eq!(
        counts.wal_open_attempts.load(AtomicOrdering::Acquire),
        1,
        "successful dropped-sync injection should allow initialization only afterward"
    );

    crate::vfs::faulty::clear_failpoints()?;
    drop(Db::create_with_vfs(
        &open_path,
        open_path_test_config(),
        raw_vfs,
    )?);
    counts.reset();
    crate::vfs::faulty::install_failpoint(crate::vfs::faulty::Failpoint {
        label: "db.read".to_string(),
        trigger_on: 1,
        action: crate::vfs::faulty::FailAction::Error,
    })?;
    let error = Db::open_existing_with_vfs(&open_path, open_path_test_config(), faulty_vfs)
        .expect_err("existing database header read failures must be surfaced");
    assert!(matches!(error, DbError::Io { .. }));
    assert_eq!(
        counts.database_open_attempts.load(AtomicOrdering::Acquire),
        1
    );

    crate::vfs::faulty::clear_failpoints()?;
    Ok(())
}

#[test]
fn cached_page_count_drives_allocation_after_checkpoint_growth_and_tail_truncation() -> Result<()> {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("cached-page-count-allocation.ddb");
    let counts = Arc::new(OpenPathVfsCounts::default());
    let counting_vfs = Arc::new(OpenPathCountingVfs::new(Arc::clone(&counts)));
    let vfs = crate::vfs::VfsHandle::from_vfs(counting_vfs);
    let db = Db::create_with_vfs(&path, open_path_test_config(), vfs)?;

    db.begin_write()?;
    let page3 = db.allocate_page()?;
    let page4 = db.allocate_page()?;
    let page5 = db.allocate_page()?;
    assert_eq!((page3, page4, page5), (3, 4, 5));
    db.commit()?;
    db.checkpoint_wal()?;
    assert_eq!(db.inner.pager.cached_page_count(), 5);

    counts.reset();
    db.begin_write()?;
    assert_eq!(db.allocate_page()?, 6);
    assert_eq!(
        counts
            .database_file_size_calls
            .load(AtomicOrdering::Acquire),
        0,
        "tail allocation should consume the checkpoint-refreshed cached count"
    );
    db.rollback()?;

    db.begin_write()?;
    db.free_page(page5)?;
    db.free_page(page4)?;
    db.commit()?;
    db.checkpoint_wal()?;
    assert_eq!(db.inner.pager.cached_page_count(), 3);
    assert_eq!(
        db.inner.pager.header_snapshot()?.freelist.page_count,
        0,
        "truncated tail pages must be removed from the freelist"
    );

    counts.reset();
    db.begin_write()?;
    assert_eq!(db.allocate_page()?, 4);
    assert_eq!(
        counts
            .database_file_size_calls
            .load(AtomicOrdering::Acquire),
        0,
        "post-truncation allocation should use the exact cached tail"
    );
    db.rollback()?;
    Ok(())
}

