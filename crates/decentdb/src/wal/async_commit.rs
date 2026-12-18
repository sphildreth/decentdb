//! Background WAL flusher for `WalSyncMode::AsyncCommit`.
//!
//! Implements:
//! - design/adr/0135-async-commit-wal-group-commit.md
//!
//! Under `AsyncCommit` mode, commit calls return as soon as the WAL frame is
//! written; this module owns a single background thread per `SharedWalInner`
//! that periodically calls `sync_data` to advance a `durable_lsn` watermark.
//! The VFS contract includes file-length durability, so the same barrier
//! covers both ordinary WAL writes and allocation growth. Callers that need a hard
//! durability barrier use [`AsyncCommitState::flush_to_durable`].
//!
//! Shutdown is cooperative: dropping the state signals the flusher via a
//! `Mutex<bool>` + `Condvar`, joins the thread, and performs a final
//! synchronous flush so no committed work is lost on clean close.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::error::{DbError, Result};
use crate::vfs::VfsFile;

#[cfg(test)]
type BeforeForegroundFlushHook = Box<dyn FnOnce()>;

#[cfg(test)]
std::thread_local! {
    static FORCE_REBASE_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BEFORE_FOREGROUND_FLUSH_HOOK: std::cell::RefCell<Option<BeforeForegroundFlushHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn force_rebase_error_for_current_thread(force: bool) {
    FORCE_REBASE_ERROR.with(|state| state.set(force));
}

/// Shared state between the WAL writer, foreground sync barriers, and the
/// background flusher thread.
#[derive(Debug)]
pub(crate) struct AsyncCommitState {
    inner: Arc<AsyncCommitInner>,
    flusher: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Debug)]
struct AsyncCommitInner {
    /// Most recently written WAL end LSN. Compared against `durable_lsn` to
    /// decide whether a background flush is needed.
    dirty_lsn: AtomicU64,
    /// Highest WAL LSN known to be on stable storage.
    durable_lsn: AtomicU64,
    /// Monotonic counter incremented under `flush_lock` on each rebase so
    /// concurrent `flush_to_durable` calls detect superseded pre-rebase targets.
    rebase_epoch: AtomicU64,
    /// Serializes foreground barriers with the background flusher so exactly
    /// one thread decides which dirty range a physical sync covers.
    flush_lock: Mutex<()>,
    /// Flush interval in milliseconds. At least 1.
    interval_ms: u32,
    /// Shutdown signal (`Mutex<bool>` + `Condvar`) used exclusively by `Drop` to
    /// wake `flusher_loop` promptly out of its interval sleep.
    shutdown: (Mutex<bool>, Condvar),
    /// Backing file the flusher operates on. Held as `Arc<dyn VfsFile>` so
    /// the flusher does not depend on `SharedWalInner`'s lifetime — the state
    /// outlives its referent in the Drop ordering of SharedWalInner.
    file: Arc<dyn VfsFile>,
}

impl AsyncCommitState {
    pub(crate) fn new(file: Arc<dyn VfsFile>, initial_lsn: u64, interval_ms: u32) -> Result<Self> {
        let interval_ms = interval_ms.max(1);
        let inner = Arc::new(AsyncCommitInner {
            dirty_lsn: AtomicU64::new(initial_lsn),
            durable_lsn: AtomicU64::new(initial_lsn),
            rebase_epoch: AtomicU64::new(0),
            flush_lock: Mutex::new(()),
            interval_ms,
            shutdown: (Mutex::new(false), Condvar::new()),
            file,
        });

        let flusher_inner = Arc::clone(&inner);
        let handle = thread::Builder::new()
            .name("decentdb-wal-flusher".to_string())
            .spawn(move || flusher_loop(flusher_inner))
            .map_err(|source| DbError::io("spawn wal flusher thread", source))?;

        Ok(Self {
            inner,
            flusher: Mutex::new(Some(handle)),
        })
    }

    /// Records that the WAL has been extended to `new_end_lsn`. Called from
    /// the writer in place of a synchronous durability barrier.
    pub(crate) fn note_write(&self, new_end_lsn: u64) {
        // Use fetch_max so out-of-order calls (which shouldn't happen because
        // commits are serialized by the write lock, but defensive) cannot
        // regress the watermark.
        self.inner
            .dirty_lsn
            .fetch_max(new_end_lsn, Ordering::AcqRel);
        // No notify here: the flusher polls on its interval and only Drop
        // notifies the shutdown condvar.
    }

    /// Makes every commit acknowledged before this call durable on disk. Returns
    /// `Ok(true)` if a physical WAL `sync_data` covered `dirty_lsn` in the
    /// current rebase epoch, or `Ok(false)` if there was nothing dirty to flush
    /// (or a concurrent checkpoint rebase superseded the pre-call WAL epoch
    /// without a post-rebase dirty write).
    pub(crate) fn flush_to_durable(&self) -> Result<bool> {
        let epoch_before = self.inner.rebase_epoch.load(Ordering::Acquire);
        let target = self.inner.dirty_lsn.load(Ordering::Acquire);
        let durable_before = self.inner.durable_lsn.load(Ordering::Acquire);
        if durable_before >= target
            && self.inner.rebase_epoch.load(Ordering::Acquire) == epoch_before
        {
            return Ok(false);
        }
        #[cfg(test)]
        if let Some(hook) = BEFORE_FOREGROUND_FLUSH_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
        if perform_flush(&self.inner)? {
            return Ok(true);
        }
        let epoch_after = self.inner.rebase_epoch.load(Ordering::Acquire);
        let durable_after = self.inner.durable_lsn.load(Ordering::Acquire);
        Ok(epoch_after == epoch_before && durable_after >= target)
    }

    /// Rebase async durability watermarks after a successful logical WAL
    /// truncate. The caller holds the WAL write lock, so no commit can publish
    /// a new lower post-truncate LSN while the counters are being reset.
    pub(crate) fn rebase_clean_lsn(&self, clean_lsn: u64) -> Result<()> {
        #[cfg(test)]
        if FORCE_REBASE_ERROR.with(std::cell::Cell::get) {
            return Err(DbError::internal("injected async-commit rebase failure"));
        }
        let _flush_guard = self
            .inner
            .flush_lock
            .lock()
            .map_err(|_| DbError::internal("async-commit flush lock poisoned"))?;
        self.inner.rebase_epoch.fetch_add(1, Ordering::AcqRel);
        self.inner.dirty_lsn.store(clean_lsn, Ordering::Release);
        self.inner.durable_lsn.store(clean_lsn, Ordering::Release);
        Ok(())
    }

    /// Conservatively sync an externally recovered WAL tail before checkpoint
    /// copyback. The local async watermarks cannot prove durability for bytes
    /// another process may have acknowledged under `AsyncCommit`, so this
    /// serializes with the background flusher and durably syncs both the WAL
    /// bytes and their addressing file length.
    pub(crate) fn sync_for_checkpoint_tail(&self) -> Result<()> {
        let _flush_guard = self
            .inner
            .flush_lock
            .lock()
            .map_err(|_| DbError::internal("async-commit flush lock poisoned"))?;
        self.inner.file.sync_data()
    }

    /// Highest LSN currently on disk, for diagnostics/tests.
    #[allow(dead_code)]
    pub(crate) fn durable_lsn(&self) -> u64 {
        self.inner.durable_lsn.load(Ordering::Acquire)
    }
}

impl Drop for AsyncCommitState {
    fn drop(&mut self) {
        // Wake the flusher out of its interval sleep.
        {
            let (lock, cvar) = &self.inner.shutdown;
            let mut shutdown = lock
                .lock()
                .expect("async-commit shutdown lock should not be poisoned");
            *shutdown = true;
            cvar.notify_all();
        }
        // Join cleanly so the final flush below races nothing.
        if let Some(handle) = self
            .flusher
            .lock()
            .expect("async-commit flusher slot should not be poisoned")
            .take()
        {
            let _ = handle.join();
        }
        // Final synchronous flush — guarantees that a clean close never loses
        // commits even if the last interval tick had not fired.
        let _ = perform_flush(&self.inner);
    }
}

fn flusher_loop(inner: Arc<AsyncCommitInner>) {
    let interval = Duration::from_millis(inner.interval_ms as u64);
    let (lock, cvar) = &inner.shutdown;
    loop {
        {
            let guard = lock
                .lock()
                .expect("async-commit shutdown lock should not be poisoned");
            let (guard, _) = cvar
                .wait_timeout_while(guard, interval, |shutdown| !*shutdown)
                .expect("async-commit shutdown cvar should not be poisoned");
            if *guard {
                return;
            }
        }
        let _ = perform_flush(&inner);
    }
}

fn perform_flush(inner: &AsyncCommitInner) -> Result<bool> {
    let _flush_guard = inner
        .flush_lock
        .lock()
        .map_err(|_| DbError::internal("async-commit flush lock poisoned"))?;
    let target = inner.dirty_lsn.load(Ordering::Acquire);
    if inner.durable_lsn.load(Ordering::Acquire) >= target {
        return Ok(false);
    }
    inner.file.sync_data()?;
    inner.durable_lsn.store(target, Ordering::Release);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tempfile::TempDir;

    use super::{AsyncCommitState, BEFORE_FOREGROUND_FLUSH_HOOK};
    use crate::config::{DbConfig, WalSyncMode};
    use crate::error::Result;
    use crate::vfs::mem::MemVfs;
    use crate::vfs::{FileKind, OpenMode, Vfs, VfsFile, faulty};
    use crate::{Db, DbError};

    #[derive(Debug)]
    struct CountingSyncFile {
        inner: Arc<dyn VfsFile>,
        sync_data_calls: AtomicUsize,
    }

    impl CountingSyncFile {
        fn new(name: &str) -> Arc<Self> {
            let vfs = MemVfs::default();
            let inner = vfs
                .open(Path::new(name), OpenMode::CreateNew, FileKind::Wal)
                .expect("create mem wal file");
            Arc::new(Self {
                inner,
                sync_data_calls: AtomicUsize::new(0),
            })
        }

        fn sync_count(&self) -> usize {
            self.sync_data_calls.load(Ordering::Acquire)
        }
    }

    impl VfsFile for CountingSyncFile {
        fn kind(&self) -> FileKind {
            self.inner.kind()
        }

        fn path(&self) -> &Path {
            self.inner.path()
        }

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
            self.inner.read_at(offset, buf)
        }

        fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
            self.inner.write_at(offset, buf)
        }

        fn advise_sequential(&self) -> Result<()> {
            self.inner.advise_sequential()
        }

        fn sync_data(&self) -> Result<()> {
            self.sync_data_calls.fetch_add(1, Ordering::AcqRel);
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
    }

    struct FailpointCleanup;

    impl Drop for FailpointCleanup {
        fn drop(&mut self) {
            let _ = faulty::clear_failpoints();
        }
    }

    #[test]
    fn checkpoint_preflush_failure_happens_before_database_copyback() {
        let _failpoint_guard = faulty::test_failpoint_lock()
            .lock()
            .expect("failpoint test lock");
        faulty::clear_failpoints().expect("clear failpoints");
        let _cleanup = FailpointCleanup;
        let tempdir = TempDir::new().expect("tempdir");
        let path = tempdir.path().join("checkpoint-preflush-fails.ddb");
        let db = Db::create(
            &path,
            DbConfig {
                wal_sync_mode: WalSyncMode::AsyncCommit {
                    interval_ms: 60_000,
                },
                wal_checkpoint_threshold_pages: 0,
                wal_checkpoint_threshold_bytes: 0,
                background_checkpoint_worker: false,
                ..DbConfig::default()
            },
        )
        .expect("create db");
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create table");
        db.execute("INSERT INTO t (id, v) VALUES (1, 'still-in-wal')")
            .expect("insert row");

        faulty::install_failpoint(faulty::Failpoint {
            label: "wal.fsync".to_string(),
            trigger_on: 1,
            action: faulty::FailAction::Error,
        })
        .expect("install async preflush failure");
        faulty::install_failpoint(faulty::Failpoint {
            label: "db.write_page".to_string(),
            trigger_on: 1,
            action: faulty::FailAction::Error,
        })
        .expect("install database-copyback sentinel");
        let error = db
            .checkpoint_wal()
            .expect_err("async preflush failure must fail checkpoint");
        assert!(matches!(error, DbError::Io { .. }));
        let logs = faulty::failpoint_logs().expect("failpoint log");
        assert!(
            logs.iter()
                .any(|entry| { entry.label == "wal.fsync" && entry.outcome == "error" }),
            "checkpoint should fail at the foreground WAL data-and-length sync: {logs:?}"
        );
        assert!(
            logs.iter().all(|entry| entry.label != "db.write_page"),
            "checkpoint copied database pages before the async WAL preflush completed: {logs:?}"
        );
    }

    #[test]
    fn checkpoint_rebases_async_watermarks_for_next_small_commit_sync() {
        let _failpoint_guard = faulty::test_failpoint_lock()
            .lock()
            .expect("failpoint test lock");
        faulty::clear_failpoints().expect("clear failpoints");
        let _cleanup = FailpointCleanup;
        let tempdir = TempDir::new().expect("tempdir");
        let path = tempdir.path().join("checkpoint-rebases-async.ddb");
        let db = Db::create(
            &path,
            DbConfig {
                wal_sync_mode: WalSyncMode::AsyncCommit {
                    interval_ms: 60_000,
                },
                wal_checkpoint_threshold_pages: 0,
                wal_checkpoint_threshold_bytes: 0,
                background_checkpoint_worker: false,
                ..DbConfig::default()
            },
        )
        .expect("create db");
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create table");
        db.execute("INSERT INTO t (id, v) VALUES (1, 'before')")
            .expect("insert before checkpoint");
        db.checkpoint_wal().expect("checkpoint WAL");

        faulty::clear_failpoints().expect("clear checkpoint sync logs");
        db.execute("INSERT INTO t (id, v) VALUES (2, 'after')")
            .expect("insert after checkpoint");
        faulty::install_failpoint(faulty::Failpoint {
            label: "wal.fsync".to_string(),
            trigger_on: 1,
            action: faulty::FailAction::Error,
        })
        .expect("install second-tail sync failure");
        let error = db
            .sync()
            .expect_err("post-checkpoint async sync must flush the new low-offset WAL tail");
        assert!(matches!(error, DbError::Io { .. }));
        let logs = faulty::failpoint_logs().expect("failpoint logs");
        assert!(
            logs.iter()
                .any(|entry| entry.label == "wal.fsync" && entry.outcome == "error"),
            "Db::sync skipped the post-checkpoint WAL tail after watermark rebase: {logs:?}"
        );
    }

    #[test]
    fn refresh_rebases_async_watermarks_after_external_checkpoint_truncation() {
        let _failpoint_guard = faulty::test_failpoint_lock()
            .lock()
            .expect("failpoint test lock");
        faulty::clear_failpoints().expect("clear failpoints");
        let _cleanup = FailpointCleanup;
        let tempdir = TempDir::new().expect("tempdir");
        let path = tempdir.path().join("external-checkpoint-rebases-async.ddb");
        let config = DbConfig {
            wal_sync_mode: WalSyncMode::AsyncCommit {
                interval_ms: 60_000,
            },
            wal_checkpoint_threshold_pages: 0,
            wal_checkpoint_threshold_bytes: 0,
            background_checkpoint_worker: false,
            ..DbConfig::default()
        };
        let owner = Db::create(&path, config.clone()).expect("create owner");
        owner
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create table");
        owner
            .execute("INSERT INTO t (id, v) VALUES (1, 'before')")
            .expect("insert before external open");

        crate::evict_shared_wal(&path).expect("evict shared WAL to simulate independent opener");
        let peer = Db::open(&path, config).expect("open independent async peer");
        owner.checkpoint_wal().expect("owner checkpoints WAL");

        faulty::clear_failpoints().expect("clear checkpoint sync logs");
        peer.execute("INSERT INTO t (id, v) VALUES (2, 'after')")
            .expect("peer refreshes external checkpoint then inserts");
        faulty::install_failpoint(faulty::Failpoint {
            label: "wal.fsync".to_string(),
            trigger_on: 1,
            action: faulty::FailAction::Error,
        })
        .expect("install peer sync failure");
        let error = peer
            .sync()
            .expect_err("peer sync must flush low-offset tail after external rebase");
        assert!(matches!(error, DbError::Io { .. }));
        let logs = faulty::failpoint_logs().expect("failpoint logs");
        assert!(
            logs.iter()
                .any(|entry| entry.label == "wal.fsync" && entry.outcome == "error"),
            "peer Db::sync skipped the low-offset WAL tail after external checkpoint rebase: {logs:?}"
        );
    }

    #[test]
    fn rebase_and_foreground_flush_do_not_wake_background_flusher_early() {
        let file = CountingSyncFile::new("no-early-wake.wal");
        let state = AsyncCommitState::new(Arc::clone(&file) as Arc<dyn VfsFile>, 128, 60_000)
            .expect("create async commit state");

        state.rebase_clean_lsn(0).expect("rebase clean lsn");
        state.note_write(64);
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(
            file.sync_count(),
            0,
            "rebase_clean_lsn must not wake background flusher before interval expires"
        );
        assert_eq!(state.durable_lsn(), 0);

        assert!(
            state.flush_to_durable().expect("foreground flush succeeds"),
            "foreground flush should sync post-rebase dirty tail"
        );
        assert_eq!(file.sync_count(), 1);
        assert_eq!(state.durable_lsn(), 64);

        state.note_write(96);
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(
            file.sync_count(),
            1,
            "foreground flush must not wake background flusher before interval expires"
        );
        assert_eq!(state.durable_lsn(), 64);

        drop(state);
        assert_eq!(
            file.sync_count(),
            2,
            "Drop must wake background flusher promptly and perform final flush"
        );
    }

    #[test]
    fn flush_to_durable_handles_concurrent_rebase_without_spinning_or_false_positive() {
        let file = CountingSyncFile::new("concurrent-rebase.wal");
        let state = Arc::new(
            AsyncCommitState::new(Arc::clone(&file) as Arc<dyn VfsFile>, 0, 60_000)
                .expect("create async commit state"),
        );

        state.note_write(500);
        let state_for_hook = Arc::clone(&state);
        BEFORE_FOREGROUND_FLUSH_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                state_for_hook
                    .rebase_clean_lsn(100)
                    .expect("concurrent external rebase");
            }));
        });
        assert!(
            !state
                .flush_to_durable()
                .expect("concurrent rebase supersedes old target cleanly"),
            "must return false when concurrent rebase establishes an unsynced external tail"
        );
        assert_eq!(file.sync_count(), 0);
        assert_eq!(state.durable_lsn(), 100);

        state.note_write(600);
        let state_for_hook = Arc::clone(&state);
        BEFORE_FOREGROUND_FLUSH_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                state_for_hook
                    .rebase_clean_lsn(0)
                    .expect("concurrent truncate rebase");
                state_for_hook.note_write(80);
            }));
        });
        assert!(
            state
                .flush_to_durable()
                .expect("flush covers post-rebase dirty write"),
            "must return true when a physical sync flushed post-rebase dirty bytes"
        );
        assert_eq!(file.sync_count(), 1);
        assert_eq!(state.durable_lsn(), 80);
    }
}
