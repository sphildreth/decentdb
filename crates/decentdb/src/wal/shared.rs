//! Shared WAL acquisition keyed by canonical database path.
//!
//! Implements:
//! - design/adr/0117-shared-wal-registry.md

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::config::DbConfig;
use crate::error::{DbError, Result};
use crate::storage::PagerHandle;
use crate::vfs::{FileKind, OpenMode, VfsHandle};

use super::coordination::ProcessCoordinator;
use super::index_sidecar::{WalIndexBackendKind, WalIndexSidecar};
use super::reader_registry::ReaderRegistry;
use super::recovery;
use super::{AutoCheckpointConfig, SharedWalInner, WalHandle, WalWriteState};

pub(crate) fn acquire(
    vfs: &VfsHandle,
    db_path: &Path,
    config: &DbConfig,
    pager: &PagerHandle,
    process_coordinator: Option<ProcessCoordinator>,
) -> Result<WalHandle> {
    if vfs.is_memory() {
        return build_handle(vfs, None, db_path, config, pager, process_coordinator);
    }

    let canonical_path = vfs.canonicalize_path(db_path)?;
    let registry = registry();
    let existing = {
        let registry_guard = registry
            .lock()
            .map_err(|_| DbError::internal("shared wal registry lock poisoned"))?;
        registry_guard.get(&canonical_path).and_then(Weak::upgrade)
    };
    if let Some(existing) = existing {
        if process_coordinator.is_some() && existing.process_coordinator.is_none() {
            return Err(DbError::transaction(
                "existing same-process WAL handle was opened without process coordination",
            ));
        }
        let handle = WalHandle { inner: existing };
        handle.register_pager(pager)?;
        let _reader = handle.begin_reader()?;
        let on_disk_header = pager.header_from_disk()?;
        pager.refresh_from_disk(on_disk_header)?;
        return Ok(handle);
    }

    let handle = build_handle(
        vfs,
        Some(canonical_path.clone()),
        &canonical_path,
        config,
        pager,
        process_coordinator,
    )?;
    registry
        .lock()
        .map_err(|_| DbError::internal("shared wal registry lock poisoned"))?
        .insert(canonical_path, Arc::downgrade(&handle.inner));
    Ok(handle)
}

/// Acquires a WAL only when its path can be atomically created by this call.
///
/// The returned file handle is carried directly into initialization so there
/// is no check/open gap in which an orphan WAL can appear. A pre-existing
/// path or live same-process registry entry returns `Ok(None)` without reading
/// or recovering the WAL against the caller's pager.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) fn acquire_fresh(
    vfs: &VfsHandle,
    db_path: &Path,
    config: &DbConfig,
    pager: &PagerHandle,
    process_coordinator: Option<ProcessCoordinator>,
) -> Result<Option<WalHandle>> {
    if vfs.is_memory() {
        return Ok(None);
    }

    let canonical_path = vfs.canonicalize_path(db_path)?;
    let registry = registry();
    {
        let registry_guard = registry
            .lock()
            .map_err(|_| DbError::internal("shared wal registry lock poisoned"))?;
        if registry_guard
            .get(&canonical_path)
            .and_then(Weak::upgrade)
            .is_some()
        {
            return Ok(None);
        }
    }

    let wal_path = wal_path_for_db(&canonical_path);
    let file = match vfs.open(&wal_path, OpenMode::CreateNew, FileKind::Wal) {
        Ok(file) => file,
        Err(DbError::Io { source, .. }) if source.kind() == std::io::ErrorKind::AlreadyExists => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let handle = build_handle_from_file(
        vfs,
        Some(canonical_path.clone()),
        &canonical_path,
        config,
        pager,
        process_coordinator,
        file,
        true,
    )?;
    registry
        .lock()
        .map_err(|_| DbError::internal("shared wal registry lock poisoned"))?
        .insert(canonical_path, Arc::downgrade(&handle.inner));
    Ok(Some(handle))
}

fn build_handle(
    vfs: &VfsHandle,
    canonical_path: Option<PathBuf>,
    db_path: &Path,
    config: &DbConfig,
    pager: &PagerHandle,
    process_coordinator: Option<ProcessCoordinator>,
) -> Result<WalHandle> {
    let wal_path = wal_path_for_db(db_path);
    let mode = if vfs.file_exists(&wal_path)? {
        OpenMode::OpenExisting
    } else {
        OpenMode::OpenOrCreate
    };
    let file = vfs.open(&wal_path, mode, FileKind::Wal)?;
    build_handle_from_file(
        vfs,
        canonical_path,
        db_path,
        config,
        pager,
        process_coordinator,
        file,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_handle_from_file(
    vfs: &VfsHandle,
    canonical_path: Option<PathBuf>,
    db_path: &Path,
    config: &DbConfig,
    pager: &PagerHandle,
    process_coordinator: Option<ProcessCoordinator>,
    file: Arc<dyn crate::vfs::VfsFile>,
    fresh: bool,
) -> Result<WalHandle> {
    // Hold the cross-process writer lock across header reconciliation, WAL
    // recovery, and recovered-WAL publication so a concurrent opener cannot
    // observe a mid-commit/mid-checkpoint WAL or publish a stale `wal_end_lsn`
    // over a newer commit.
    let _open_writer_guard = process_coordinator
        .as_ref()
        .map(|coordinator| coordinator.lock_writer())
        .transpose()?;
    // A freshly-created WAL belongs to a database file whose header was just
    // written by this process; no external writer can have advanced it yet.
    // Existing WALs still reconcile the on-disk header with the cross-process
    // writer lock held, which is what keeps recovery coherent across openers.
    if !fresh && _open_writer_guard.is_some() {
        let on_disk_header = pager.header_from_disk()?;
        pager.refresh_from_disk(on_disk_header)?;
    }

    let backend_kind = WalIndexBackendKind::for_runtime(
        config.wal_index_hot_set_pages,
        process_coordinator.is_some(),
    );
    let mut index_sidecar = match backend_kind {
        WalIndexBackendKind::InMemory => None,
        WalIndexBackendKind::PagedSidecar => Some(WalIndexSidecar::open(vfs, db_path)?),
    };
    let (index, end_lsn, recovered_max_page_id) = recovery::initialize_or_recover(
        &file,
        pager,
        config.page_size,
        config.wal_index_hot_set_pages,
        index_sidecar.as_mut(),
    )?;
    let allocated_len = file.file_size()?;

    let async_commit = match config.wal_sync_mode {
        crate::config::WalSyncMode::AsyncCommit { interval_ms } => Some(
            super::async_commit::AsyncCommitState::new(Arc::clone(&file), end_lsn, interval_ms)?,
        ),
        _ => None,
    };
    let published_coordination = process_coordinator
        .as_ref()
        .map(|coordinator| {
            coordinator.publish_recovered_wal(end_lsn, pager.header_snapshot()?.last_checkpoint_lsn)
        })
        .transpose()?;
    drop(_open_writer_guard);
    let (observed_coord_wal_generation, observed_coord_checkpoint_generation) =
        if let Some(snapshot) = published_coordination {
            (snapshot.wal_generation, snapshot.checkpoint_generation)
        } else if let Some(coordinator) = &process_coordinator {
            let snapshot = coordinator.snapshot()?;
            (snapshot.wal_generation, snapshot.checkpoint_generation)
        } else {
            (0, 0)
        };

    let coordinated_nonempty_tail = process_coordinator.is_some() && end_lsn > 0;

    let inner = Arc::new(SharedWalInner {
        canonical_path,
        file,
        page_size: config.page_size,
        sync_mode: config.wal_sync_mode,
        index: Mutex::new(index),
        index_sidecar: index_sidecar.take().map(Mutex::new),
        wal_index_hot_set_pages: config.wal_index_hot_set_pages,
        wal_end_lsn: AtomicU64::new(end_lsn),
        max_page_count: AtomicU32::new(recovered_max_page_id),
        allocated_len: AtomicU64::new(allocated_len),
        write_lock: Mutex::new(WalWriteState::new()),
        reader_registry: ReaderRegistry::default(),
        retained_snapshot_lsn: AtomicU64::new(u64::MAX),
        checkpoint_pending: AtomicBool::new(false),
        checkpoint_tail_sync_needed: AtomicBool::new(coordinated_nonempty_tail),
        checkpoint_tail_locally_synced: AtomicBool::new(!coordinated_nonempty_tail),
        checkpoint_epoch: AtomicU64::new(0),
        async_commit,
        resident_versions_per_page: config.wal_resident_versions_per_page,
        auto_checkpoint: AutoCheckpointConfig::from_db_config(config),
        pages_since_checkpoint: AtomicU32::new(0),
        checkpoint_scratch: Mutex::new(Vec::new()),
        materialize_scratch: Mutex::new(Vec::with_capacity(config.page_size as usize)),
        background_checkpoint_worker: config.background_checkpoint_worker,
        bg_checkpointer: std::sync::OnceLock::new(),
        process_coordinator,
        observed_coord_wal_generation: AtomicU64::new(observed_coord_wal_generation),
        observed_coord_checkpoint_generation: AtomicU64::new(observed_coord_checkpoint_generation),
        attached_pagers: Mutex::new(vec![pager.downgrade()]),
    });

    if let Some(sidecar) = &inner.index_sidecar {
        let mut index = inner
            .index
            .lock()
            .map_err(|_| DbError::internal("wal index lock poisoned"))?;
        let mut sidecar = sidecar
            .lock()
            .map_err(|_| DbError::internal("wal index sidecar lock poisoned"))?;
        let wal = WalHandle {
            inner: Arc::clone(&inner),
        };
        wal.spill_excess_hot_pages_locked(&mut index, &mut sidecar)?;
    }

    Ok(WalHandle { inner })
}

fn wal_path_for_db(db_path: &Path) -> PathBuf {
    let mut path = db_path.as_os_str().to_os_string();
    path.push(".wal");
    PathBuf::from(path)
}

fn registry() -> &'static Mutex<HashMap<PathBuf, Weak<SharedWalInner>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Weak<SharedWalInner>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(test)]
pub(crate) fn has_registry_entry_for_tests(path: &Path) -> bool {
    registry()
        .lock()
        .expect("shared wal registry lock should not be poisoned")
        .contains_key(path)
}

impl Drop for SharedWalInner {
    fn drop(&mut self) {
        // Stop the background checkpoint worker (ADR 0058) before tearing
        // down the rest of the WAL state. The worker holds a `Weak` to us,
        // so it cannot itself prolong our lifetime, but joining here makes
        // teardown ordering observable and avoids leaving an orphan thread
        // on processes that load and unload many `Db` instances.
        if let Some(bg) = self.bg_checkpointer.take() {
            drop(bg);
        }
        let Some(canonical_path) = self.canonical_path.as_ref() else {
            return;
        };
        let mut registry = registry()
            .lock()
            .expect("shared wal registry lock should not be poisoned");
        let should_remove = registry
            .get(canonical_path)
            .is_some_and(|entry| entry.upgrade().is_none());
        if should_remove {
            registry.remove(canonical_path);
            if registry.is_empty() {
                registry.shrink_to_fit();
            }
        }
    }
}

pub(crate) fn evict(vfs: &VfsHandle, db_path: &Path) -> Result<()> {
    if vfs.is_memory() {
        return Ok(());
    }

    let canonical_path = vfs.canonicalize_path(db_path)?;
    let mut registry = registry()
        .lock()
        .map_err(|_| DbError::internal("shared wal registry lock poisoned"))?;
    registry.remove(&canonical_path);
    if registry.is_empty() {
        registry.shrink_to_fit();
    }
    Ok(())
}
