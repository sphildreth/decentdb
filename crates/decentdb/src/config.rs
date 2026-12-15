//! Engine configuration surface for DecentDB.

use std::fmt;
use std::path::PathBuf;

use crate::error::{DbError, Result};
use crate::extensions::ExtensionTrustAnchor;
use crate::storage::page;
use zeroize::Zeroize;

/// Cross-process WAL coordination mode for native on-disk databases.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessCoordinationMode {
    /// Enable process coordination when the VFS can provide the required
    /// local-file locks. In-memory databases remain process-local.
    Auto,
    /// Require process coordination. Open fails if the selected VFS cannot
    /// provide the coordination contract.
    Required,
    /// Bypass process coordination. Safe only when one OS process can access
    /// the database file.
    SingleProcessUnsafe,
}

impl ProcessCoordinationMode {
    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Required => "required",
            Self::SingleProcessUnsafe => "single_process_unsafe",
        }
    }
}

/// WAL sync policy used by the engine.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WalSyncMode {
    /// Durability-first mode. Commits must sync the WAL fully.
    Full,
    /// Reduced sync overhead for environments that can tolerate weaker flush
    /// behavior.
    Normal,
    /// Group-commit mode: commits are acknowledged as soon as the WAL frame is
    /// written; a background flusher thread fsyncs the WAL on the configured
    /// interval. Trades up to `interval_ms` of post-crash durability for
    /// dramatically lower commit latency. Atomicity, consistency, and
    /// isolation are unaffected. Use [`crate::Db::sync`] for an explicit
    /// durability barrier.
    ///
    /// See `design/adr/0135-async-commit-wal-group-commit.md`.
    AsyncCommit {
        /// Interval between background fsync ticks, in milliseconds. Smaller
        /// values reduce the durability window at the cost of more wakeups.
        /// Must be at least 1 ms.
        interval_ms: u32,
    },
    /// Test-only mode with no durability guarantees.
    TestingOnlyUnsafeNoSync,
}

/// Application-supplied encryption key material for local TDE.
///
/// DecentDB owns a copy of these bytes so it can derive per-file encryption
/// keys while the database handle is open. Debug output is intentionally
/// redacted.
#[derive(Clone, Eq, PartialEq)]
pub struct EncryptionKey {
    bytes: Vec<u8>,
}

impl EncryptionKey {
    /// Copies raw application key bytes into an engine-owned key buffer.
    ///
    /// The key must not be empty. Callers should use high-entropy key bytes
    /// from their KMS or platform secret store.
    pub fn from_bytes(bytes: impl AsRef<[u8]>) -> Result<Self> {
        let bytes = bytes.as_ref();
        if bytes.is_empty() {
            return Err(DbError::internal("encryption key must not be empty"));
        }
        Ok(Self {
            bytes: bytes.to_vec(),
        })
    }

    pub(crate) fn expose_secret(&self) -> &[u8] {
        &self.bytes
    }
}

impl fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptionKey")
            .field("len", &self.bytes.len())
            .field("redacted", &true)
            .finish()
    }
}

impl Drop for EncryptionKey {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}

/// How the supplied key material is converted into a v2 TDE master key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EncryptionKdf {
    /// High-entropy key material expanded with HKDF-SHA256.
    RawHkdf,
    /// Passphrase-derived key using Argon2id.
    Argon2id {
        /// Memory cost in KiB.
        memory_kib: u32,
        /// Iterations.
        iterations: u32,
        /// Parallelism.
        parallelism: u32,
    },
}

impl EncryptionKdf {
    /// Argon2id defaults targeting 64 MiB, 3 iterations, one lane.
    pub const DEFAULT_ARGON2ID: Self = Self::Argon2id {
        memory_kib: 65_536,
        iterations: 3,
        parallelism: 1,
    };
}

/// Local transparent data encryption configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DbEncryptionConfig {
    /// Application-owned encryption key material or passphrase bytes.
    pub key: EncryptionKey,
    /// Key-derivation mode for new v2 encrypted files.
    pub kdf: EncryptionKdf,
}

impl DbEncryptionConfig {
    /// Creates a TDE configuration from high-entropy raw key bytes.
    pub fn from_key_bytes(bytes: impl AsRef<[u8]>) -> Result<Self> {
        Ok(Self {
            key: EncryptionKey::from_bytes(bytes)?,
            kdf: EncryptionKdf::RawHkdf,
        })
    }

    /// Creates a TDE configuration from a passphrase using Argon2id defaults.
    pub fn from_passphrase(passphrase: impl AsRef<[u8]>) -> Result<Self> {
        Ok(Self {
            key: EncryptionKey::from_bytes(passphrase)?,
            kdf: EncryptionKdf::DEFAULT_ARGON2ID,
        })
    }
}

/// Engine configuration applied at database create/open time.
///
/// ```
/// use decentdb::{DbConfig, WalSyncMode};
///
/// let config = DbConfig::default();
/// assert_eq!(config.page_size, 4096);
/// assert_eq!(config.wal_sync_mode, WalSyncMode::Full);
/// ```
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DbConfig {
    /// Database page size in bytes.
    pub page_size: u32,
    /// Page-cache budget in MiB.
    pub cache_size_mb: usize,
    /// Maximum number of cached overflow payloads.
    pub cached_payloads_max_entries: usize,
    /// Test-only switch that forces read/query execution through the generic
    /// `evaluate_query` path, bypassing prepared and specialized fast paths.
    ///
    /// This is intended for differential testing of fast paths against the
    /// generic executor and is not a performance-tuning option. Setting
    /// `DDB_DISABLE_FAST_PATHS=1` (or `true`) in the environment enables the
    /// same behavior at database open time.
    ///
    /// Default: `false`.
    pub disable_fast_paths: bool,
    /// Maximum number of reusable page-sized buffers retained by each pager.
    ///
    /// The pool only recycles buffers already created by pager hot paths and
    /// never allocates during recycle. `0` disables pooling.
    ///
    /// Default: `256`.
    pub page_pool_max: usize,
    /// WAL durability mode.
    pub wal_sync_mode: WalSyncMode,
    /// Cross-process WAL coordination mode for native on-disk databases.
    ///
    /// Default: `ProcessCoordinationMode::Auto`.
    pub process_coordination: ProcessCoordinationMode,
    /// Maximum time a process-coordination writer/checkpoint lock acquisition
    /// waits before returning `DbError::Timeout`. `0` means fail immediately
    /// with `DbError::Busy`.
    ///
    /// Default: `30_000`.
    pub process_coordination_timeout_ms: u64,
    /// Checkpoint timeout in seconds.
    pub checkpoint_timeout_sec: u64,
    /// Posting threshold above which trigram candidates are capped.
    pub trigram_postings_threshold: usize,
    /// Directory used for temporary files.
    pub temp_dir: PathBuf,

    /// Optional local transparent data encryption for database, WAL, and sync
    /// journal files.
    ///
    /// When set, DecentDB wraps the configured VFS and encrypts all logical
    /// bytes after a small plaintext per-file TDE prefix. Existing plaintext
    /// databases cannot be opened with encryption enabled without an explicit
    /// migration/export step.
    ///
    /// Default: `None`.
    pub encryption: Option<DbEncryptionConfig>,

    /// Open the handle for reads only. Write statements, bulk loads, and
    /// checkpoints fail with `database is read-only`.
    ///
    /// Default: `false`.
    pub read_only: bool,

    /// Optional maximum SQL text length accepted for a statement.
    ///
    /// This bounds planner/parser work before execution. `None` disables it.
    pub max_query_bytes: Option<usize>,

    /// Optional maximum rows a generic sort/group working set may hold.
    ///
    /// Applies to executor sort paths that materialize a temporary row vector.
    /// `None` disables it.
    pub max_temp_rows: Option<usize>,

    /// Optional maximum number of rows a single result may materialize.
    ///
    /// Exceeding the budget returns a constraint error instead of building an
    /// unbounded `QueryResult`. `None` disables the row budget.
    pub max_result_rows: Option<usize>,

    /// Optional approximate maximum bytes a single result may materialize.
    ///
    /// Text/blob cell payloads plus a small per-cell overhead are counted.
    /// `None` disables the byte budget.
    pub max_result_bytes: Option<u64>,

    /// Optional logical database byte quota.
    ///
    /// When set, page allocation that would grow the logical database beyond
    /// this size fails with a constraint error before the write is committed.
    /// Reads continue to work. `None` disables the quota.
    pub max_database_bytes: Option<u64>,

    /// Trigger an automatic checkpoint when the in-memory WAL has accumulated
    /// at least this many distinct dirty page versions since the last
    /// checkpoint. `0` disables the page-count trigger. The trigger only
    /// fires when there are no active readers; otherwise the WAL is allowed
    /// to keep growing until readers complete (per ADR 0019).
    ///
    /// Default: `4096` (≈ 16 MB at the default 4 KB page size).
    ///
    /// See ADR 0137 — Size-Based Auto-Checkpoint Trigger.
    pub wal_checkpoint_threshold_pages: u32,

    /// Trigger an automatic checkpoint when the WAL has grown by at least
    /// this many bytes since the last checkpoint. `0` disables the
    /// byte-count trigger. Bounds writer-side memory growth on workloads
    /// that touch many distinct pages without exceeding the page-count
    /// threshold (e.g. wide-row inserts on large pages).
    ///
    /// Default: `64 * 1024 * 1024` (64 MB).
    ///
    /// See ADR 0137 — Size-Based Auto-Checkpoint Trigger.
    pub wal_checkpoint_threshold_bytes: u64,

    /// On Linux/glibc, allow the database to call `malloc_trim(0)` after every
    /// successful configured checkpoint and after thresholded row-source,
    /// runtime-compaction, or WAL-demotion releases. No-op on other platforms
    /// regardless of value. Despite the legacy field name, `false` is the
    /// global opt-out for DecentDB's proactive heap-release calls.
    ///
    /// Defaults to `true` on Linux/glibc and `false` elsewhere. On
    /// long-lived embedders the default removes the dominant cause of
    /// observed RSS growth (allocator fragmentation amplifying transient
    /// per-commit allocations).
    ///
    /// See ADR 0138 — Post-Checkpoint Heap Release.
    pub release_freed_memory_after_checkpoint: bool,

    /// Run auto-checkpoints on a dedicated background thread instead of
    /// blocking the writer's commit hot path.
    ///
    /// When `true` (default), `Db::open` / `Db::create` spawn a per-WAL
    /// worker thread that wakes when `wal_checkpoint_threshold_pages` or
    /// `wal_checkpoint_threshold_bytes` is exceeded. The writer signals
    /// the worker via a condvar and returns immediately. When `false`,
    /// the writer falls back to running `checkpoint::checkpoint()`
    /// synchronously on the commit thread (the Phase 1 / ADR 0137 default).
    ///
    /// See ADR 0058 — Background / Incremental Checkpoint Worker.
    pub background_checkpoint_worker: bool,

    /// Maximum number of page-version chains kept resident in the WAL
    /// index. `0` (default) preserves the historical behavior of an
    /// unbounded in-memory index. Non-zero values request that the
    /// engine spill cold chains to a `<db>.wal-idx` sidecar file.
    ///
    /// The current ADR 0141 slice spills reader-free latest full-page
    /// versions into the sidecar and promotes those pages back into the
    /// in-memory hot set on demand. Multi-version reader history and
    /// delta-dependent latest versions still stay resident, and recovery
    /// still rebuilds the index in memory before post-open spill.
    /// Cross-process coordinated databases currently keep the index in memory
    /// even when this value is non-zero: the sidecar is a process-local cache
    /// and is disabled until it has a shared generation/locking protocol.
    ///
    /// See ADR 0141 — Paged On-Disk WAL Index.
    pub wal_index_hot_set_pages: u32,

    /// Number of most-recent WAL versions to keep resident per page before
    /// the M4 demotion pass is allowed to convert older cold versions to
    /// `WalVersionPayload::OnDisk`.
    ///
    /// Default: `16`.
    ///
    /// See ADR 0140 — `WalVersion` Discriminated Payload.
    pub wal_resident_versions_per_page: u32,

    /// When `true`, `Db::open` skips the eager materialization of all
    /// table row data into memory, leaving each table in the
    /// `deferred_tables` set. Tables are then materialized on first
    /// access — when ADR 0143 Phase B can prove the active statement's
    /// table set is conservatively exhaustive, only those tables are
    /// loaded; otherwise all deferred tables are loaded as a fallback.
    ///
    /// Default: `true`. Deferred materialization now pins a single WAL
    /// snapshot across the runtime refresh and the first-use overflow
    /// payload read, avoiding the old `overflow payload length mismatch`
    /// race under concurrent checkpoints. Set this to `false` to restore
    /// the old eager-at-open behavior for callers that prefer immediate
    /// full materialization.
    ///
    /// See ADR 0143 — On-Disk Row-Scan Executor.
    pub defer_table_materialization: bool,

    /// When `true`, the engine persists a row-id -> table-payload-byte-range
    /// locator B+Tree for base tables and consults it for deferred
    /// primary-key point/range reads before falling back to full table scans.
    ///
    /// Default: `false`. Existing databases and callers keep the historical
    /// low-write-amplification path until they explicitly opt in.
    ///
    /// See ADR 0144 — Persistent Primary-Key Locator Index.
    pub persistent_pk_index: bool,

    /// When `true`, persisted base tables are stored behind a table-level
    /// paged-row manifest instead of a single table payload pointer. The
    /// current Phase D persistence slice writes one manifest chunk per table
    /// and backfills legacy tables on open; later slices will extend that
    /// manifest to true append-only multi-chunk storage.
    ///
    /// Default: `true`. Set to `false` to keep the legacy single-payload
    /// resident table materialization path for compatibility testing.
    ///
    /// See ADR 0145 — Paged Table Row Source.
    pub paged_row_storage: bool,

    /// Keep paged row sources resident on the current handle after successful
    /// write commits instead of immediately returning them to the deferred set.
    ///
    /// Default: `false`. The default preserves the low-memory profile where
    /// committed paged tables can be dropped and reloaded on demand. Set this
    /// to `true` for hot-read workloads that bulk load data and then run many
    /// reads on the same handle, accepting higher process memory in exchange
    /// for avoiding repeated row-source reloads. Write-hot decoded manifests
    /// are also cached separately to keep single-row DML cheap at the default
    /// setting.
    pub retain_paged_row_sources_after_commit: bool,

    /// If non-zero, `Db::open` will run a synchronous checkpoint when the
    /// existing WAL file size on disk exceeds this threshold (in MiB).
    /// This drops the in-memory WAL page-version index and lets steady-
    /// state RSS approach the configured `cache_size_mb` rather than
    /// growing with the size of an uncheckpointed WAL.
    ///
    /// Default: `16` MiB. Set to `0` to disable.
    ///
    /// See ADR 0143 — engine-memory plan, open-time checkpoint heuristic.
    pub auto_checkpoint_on_open_mb: u32,

    /// Advertises that high-level bindings may use the engine-owned write
    /// queue for normal execution paths.
    ///
    /// The native Rust direct APIs remain direct unless callers explicitly use
    /// the queued execution APIs. This preserves low-contention direct-path
    /// behavior while letting bindings opt into a consistent queue contract.
    ///
    /// Default: `false`.
    pub write_queue_enabled: bool,

    /// Maximum number of admitted queued write requests waiting for execution.
    /// Must be at least `1`; `Db::open` and `Db::create` clamp `0` to `1`.
    ///
    /// Default: `1024`.
    pub write_queue_capacity: usize,

    /// Default queued-write timeout in milliseconds. `0` means no default
    /// timeout; callers can still pass an explicit per-call timeout.
    ///
    /// Default: `0`.
    pub write_queue_default_timeout_ms: u64,

    /// When `true`, queued commits under synchronous WAL modes may share one
    /// physical WAL sync, and callers receive success only after the covering
    /// sync completes.
    ///
    /// Default: `true`.
    pub write_queue_strict_group_commit: bool,

    /// Maximum number of ready queued requests drained by one queue executor
    /// pass before yielding to waiters.
    ///
    /// Default: `64`.
    pub write_queue_max_batch: usize,

    /// Optional delay used to collect more ready queued writes before a strict
    /// group-commit sync. The default `0` avoids sleeping on the single-writer
    /// path and only batches work already ready in the queue.
    ///
    /// Default: `0`.
    pub write_queue_max_group_delay_us: u64,

    /// Default per-watch event queue capacity for reactive subscriptions.
    ///
    /// Default: `1024`.
    pub reactive_watch_queue_capacity: usize,

    /// Maximum per-watch event queue capacity accepted from callers.
    ///
    /// Default: `8192`.
    pub reactive_watch_queue_max_capacity: usize,

    /// Maximum row-level changes retained in one reactive commit event before
    /// degrading to table-level invalidation. `0` disables row-change capture
    /// limits.
    ///
    /// Default: `4096`.
    pub reactive_max_row_changes_per_event: usize,

    /// Connection-level allowlist for enabled Lua extension packages.
    ///
    /// Installed packages are inert until enabled in the database and allowed
    /// by the connection. Each entry must match the extension name and exact
    /// `sha256:...` package content hash.
    ///
    /// Default: empty, so no Lua extension code executes.
    pub extension_trust_anchors: Vec<ExtensionTrustAnchor>,

    /// Development-only override that allows unsigned extension installation
    /// and execution without a name/hash allowlist.
    ///
    /// This is intentionally off by default. Production callers should prefer
    /// exact `extension_trust_anchors`.
    pub extension_unsigned_development_mode: bool,

    /// Optional runtime tracing configuration. Disabled by default.
    pub tracing: crate::tracing::RuntimeTracingConfig,

    /// Connection-local plan cache configuration. See
    /// DDB-46 and ADR 0190-0193. Defaults to enabled with a conservative
    /// 256 KiB budget.
    pub plan_cache: crate::plan_cache::PlanCacheConfig,
}

impl DbConfig {
    /// Returns whether fast paths are disabled by configuration or by the
    /// `DDB_DISABLE_FAST_PATHS` environment variable.
    ///
    /// The environment value is read when a database handle is opened.
    #[must_use]
    pub fn fast_paths_disabled(&self) -> bool {
        if self.disable_fast_paths {
            return true;
        }
        std::env::var("DDB_DISABLE_FAST_PATHS").is_ok_and(|value| {
            let value = value.trim();
            value == "1" || value.eq_ignore_ascii_case("true")
        })
    }

    /// Returns the named balanced durable profile used by applications that can
    /// spend more memory on the page cache than the default profile.
    ///
    /// The profile preserves full durable WAL sync and uses a 16 MiB cache.
    #[must_use]
    pub fn balanced() -> Self {
        Self {
            cache_size_mb: 16,
            retain_paged_row_sources_after_commit: false,
            ..Self::default()
        }
    }

    /// Returns the constrained-host durable profile with the historical 4 MiB
    /// cache behavior.
    #[must_use]
    pub fn low_memory() -> Self {
        Self {
            cache_size_mb: 4,
            retain_paged_row_sources_after_commit: false,
            ..Self::default()
        }
    }

    /// Returns the high-memory durable tuning profile used for explicit
    /// benchmark and power-user comparisons.
    ///
    /// This profile is intentionally not the default: it preserves full WAL
    /// sync, but raises memory use and changes row-source/checkpoint behavior
    /// for hot read workloads.
    #[must_use]
    pub fn tuned_durable() -> Self {
        Self {
            cache_size_mb: 64,
            retain_paged_row_sources_after_commit: true,
            paged_row_storage: false,
            wal_checkpoint_threshold_pages: 0,
            wal_checkpoint_threshold_bytes: 0,
            ..Self::default()
        }
    }

    /// Returns the recommended profile for single-process embedded
    /// applications that perform a mix of reads and autocommit writes on a
    /// hot working set of tables.
    ///
    /// This profile preserves full durable WAL sync and retains loaded row
    /// sources across autocommit commits so that repeated single-row
    /// inserts/updates/deletes on the same table do not reload the table
    /// from disk on every statement (the dominant cost of the default
    /// `balanced`/`low_memory` profiles for autocommit write workloads). It
    /// uses the legacy single-payload row source (`paged_row_storage =
    /// false`), which has the cheapest incremental persist path for
    /// autocommit writes while still producing compact on-disk files, and
    /// disables the size-based auto-checkpoint triggers so bulk loads are
    /// not interrupted mid-flight.
    ///
    /// Resident memory is bounded by the 32 MiB page cache plus the retained
    /// row sources for the hot working set. The [`DbConfig::low_memory`] /
    /// [`DbConfig::balanced`] profiles remain available for long-lived
    /// handles that touch many tables and must keep resident memory minimal
    /// between statements. For bulk loads, prefer an explicit transaction
    /// regardless of profile.
    #[must_use]
    pub fn embedded_fast() -> Self {
        Self {
            cache_size_mb: 32,
            retain_paged_row_sources_after_commit: true,
            paged_row_storage: false,
            wal_checkpoint_threshold_pages: 0,
            wal_checkpoint_threshold_bytes: 0,
            ..Self::default()
        }
    }

    pub(crate) fn validate_for_create(&self) -> Result<()> {
        if page::is_supported_page_size(self.page_size) {
            Ok(())
        } else {
            Err(DbError::internal(format!(
                "unsupported page size {}; supported sizes are 4096, 8192, 16384",
                self.page_size
            )))
        }
    }

    #[doc(hidden)]
    pub fn set_cached_payloads_max_entries_for_tests(&mut self, entries: usize) {
        self.cached_payloads_max_entries = entries;
    }

    /// Configures the connection-local plan cache.
    pub fn with_plan_cache<F: FnOnce(&mut crate::plan_cache::PlanCacheConfig)>(
        &mut self,
        f: F,
    ) -> &mut Self {
        f(&mut self.plan_cache);
        self
    }

    /// Returns the current plan cache configuration.
    pub fn plan_cache(&self) -> &crate::plan_cache::PlanCacheConfig {
        &self.plan_cache
    }
}

impl Default for DbConfig {
    fn default() -> Self {
        Self {
            page_size: page::DEFAULT_PAGE_SIZE,
            cache_size_mb: 4,
            cached_payloads_max_entries: 1024,
            disable_fast_paths: false,
            page_pool_max: 256,
            wal_sync_mode: WalSyncMode::Full,
            process_coordination: ProcessCoordinationMode::Auto,
            process_coordination_timeout_ms: 30_000,
            checkpoint_timeout_sec: 30,
            trigram_postings_threshold: 100_000,
            temp_dir: default_temp_dir(),
            encryption: None,
            read_only: false,
            wal_checkpoint_threshold_pages: 4096,
            wal_checkpoint_threshold_bytes: 64 * 1024 * 1024,
            release_freed_memory_after_checkpoint: cfg!(all(
                target_os = "linux",
                target_env = "gnu"
            )),
            background_checkpoint_worker: true,
            wal_index_hot_set_pages: 0,
            wal_resident_versions_per_page: 16,
            defer_table_materialization: true,
            persistent_pk_index: false,
            paged_row_storage: true,
            retain_paged_row_sources_after_commit: false,
            max_query_bytes: None,
            max_temp_rows: None,
            max_result_rows: None,
            max_result_bytes: None,
            max_database_bytes: None,
            auto_checkpoint_on_open_mb: 16,
            write_queue_enabled: false,
            write_queue_capacity: 1024,
            write_queue_default_timeout_ms: 0,
            write_queue_strict_group_commit: true,
            write_queue_max_batch: 64,
            write_queue_max_group_delay_us: 0,
            reactive_watch_queue_capacity: 1024,
            reactive_watch_queue_max_capacity: 8192,
            reactive_max_row_changes_per_event: 4096,
            extension_trust_anchors: Vec::new(),
            extension_unsigned_development_mode: false,
            tracing: crate::tracing::RuntimeTracingConfig::default(),
            plan_cache: crate::plan_cache::PlanCacheConfig::default(),
        }
    }
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
fn default_temp_dir() -> PathBuf {
    PathBuf::from("/tmp")
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn default_temp_dir() -> PathBuf {
    std::env::temp_dir()
}

#[cfg(test)]
mod tests {
    use super::{DbConfig, ProcessCoordinationMode, WalSyncMode};
    use crate::storage::page;

    #[test]
    fn default_config_matches_spec_requirements() {
        let config = DbConfig::default();

        assert_eq!(config.page_size, page::DEFAULT_PAGE_SIZE);
        assert_eq!(config.cache_size_mb, 4);
        assert_eq!(config.cached_payloads_max_entries, 1024);
        assert!(!config.disable_fast_paths);
        assert_eq!(config.page_pool_max, 256);
        assert_eq!(config.wal_sync_mode, WalSyncMode::Full);
        assert_eq!(config.process_coordination, ProcessCoordinationMode::Auto);
        assert_eq!(config.process_coordination_timeout_ms, 30_000);
        assert_eq!(config.checkpoint_timeout_sec, 30);
        assert_eq!(config.trigram_postings_threshold, 100_000);
        assert!(!config.temp_dir.as_os_str().is_empty());
        assert!(config.encryption.is_none());
        assert_eq!(config.wal_checkpoint_threshold_pages, 4096);
        assert_eq!(config.wal_checkpoint_threshold_bytes, 64 * 1024 * 1024);
        assert_eq!(config.wal_resident_versions_per_page, 16);
        assert!(config.defer_table_materialization);
        assert!(!config.persistent_pk_index);
        assert!(config.paged_row_storage);
        assert!(!config.retain_paged_row_sources_after_commit);
        assert!(!config.write_queue_enabled);
        assert_eq!(config.write_queue_capacity, 1024);
        assert_eq!(config.write_queue_default_timeout_ms, 0);
        assert!(config.write_queue_strict_group_commit);
        assert_eq!(config.write_queue_max_batch, 64);
        assert_eq!(config.write_queue_max_group_delay_us, 0);
        assert_eq!(config.reactive_watch_queue_capacity, 1024);
        assert_eq!(config.reactive_watch_queue_max_capacity, 8192);
        assert_eq!(config.reactive_max_row_changes_per_event, 4096);
        assert!(config.extension_trust_anchors.is_empty());
        assert!(!config.extension_unsigned_development_mode);
        // Default depends on platform; just assert the field is reachable.
        let _ = config.release_freed_memory_after_checkpoint;
    }

    #[test]
    fn named_profiles_preserve_durable_sync_and_cache_contracts() {
        let balanced = DbConfig::balanced();
        assert_eq!(balanced.cache_size_mb, 16);
        assert_eq!(balanced.wal_sync_mode, WalSyncMode::Full);
        assert!(balanced.paged_row_storage);
        assert!(!balanced.retain_paged_row_sources_after_commit);

        let low_memory = DbConfig::low_memory();
        assert_eq!(low_memory.cache_size_mb, 4);
        assert_eq!(low_memory.wal_sync_mode, WalSyncMode::Full);
        assert!(low_memory.paged_row_storage);
        assert!(!low_memory.retain_paged_row_sources_after_commit);

        let tuned = DbConfig::tuned_durable();
        assert_eq!(tuned.cache_size_mb, 64);
        assert_eq!(tuned.wal_sync_mode, WalSyncMode::Full);
        assert!(tuned.retain_paged_row_sources_after_commit);
        assert!(!tuned.paged_row_storage);
        assert_eq!(tuned.wal_checkpoint_threshold_pages, 0);
        assert_eq!(tuned.wal_checkpoint_threshold_bytes, 0);
    }
}
