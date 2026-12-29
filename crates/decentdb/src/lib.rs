#![deny(unsafe_op_in_unsafe_fn)]
#![deny(unused_must_use)]
#![warn(missing_docs)]
//! DecentDB core engine.
//!
//! Phase 0 establishes the stable top-level API surface and the bootstrap
//! database file format entry points used by later storage slices.
//!
//! # Examples
//!
//! Configuration defaults:
//!
//! ```
//! use decentdb::{DbConfig, WalSyncMode};
//! let config = DbConfig::default();
//! assert_eq!(config.page_size, 4096);
//! assert_eq!(config.wal_sync_mode, WalSyncMode::Full);
//! ```
//!
//! Opening an in-memory database with `open_or_create`:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Opening a database with `open`:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open(":memory:", DbConfig::default())?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Creating a database with `create`:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::create(":memory:", DbConfig::default())?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Executing DDL and a query:
//!
//! ```
//! use decentdb::{Db, DbConfig, Value};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)")?;
//! let result = db.execute("SELECT 1")?;
//! assert_eq!(result.rows()[0].values()[0], Value::Int64(1));
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Parameterized execution:
//!
//! ```
//! use decentdb::{Db, DbConfig, Value};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT)")?;
//! db.execute_with_params(
//!     "INSERT INTO t VALUES ($1, $2)",
//!     &[Value::Int64(1), Value::Text("Ada".into())],
//! )?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Preparing and reusing a statement:
//!
//! ```
//! use decentdb::{Db, DbConfig, Value};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute("CREATE TABLE t (id INT64 PRIMARY KEY)")?;
//! let statement = db.prepare("INSERT INTO t VALUES ($1)")?;
//! statement.execute(&[Value::Int64(1)])?;
//! statement.execute(&[Value::Int64(2)])?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Executing a batch:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute_batch("CREATE TABLE t (id INT64); INSERT INTO t VALUES (1);")?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Explicit transaction commit:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute("CREATE TABLE t (id INT64)")?;
//! db.begin_transaction()?;
//! db.execute("INSERT INTO t VALUES (1)")?;
//! db.commit_transaction()?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Explicit transaction rollback:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute("CREATE TABLE t (id INT64)")?;
//! db.begin_transaction()?;
//! db.execute("INSERT INTO t VALUES (1)")?;
//! db.rollback_transaction()?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Savepoints:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! db.execute("CREATE TABLE t (id INT64)")?;
//! db.begin_transaction()?;
//! db.create_savepoint("before_insert")?;
//! db.execute("INSERT INTO t VALUES (1)")?;
//! db.rollback_to_savepoint("before_insert")?;
//! db.commit_transaction()?;
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Bulk-load options:
//!
//! ```
//! use decentdb::BulkLoadOptions;
//! let options = BulkLoadOptions::default();
//! # let _ = options;
//! ```
//!
//! Structured engine errors expose a stable code:
//!
//! ```
//! use decentdb::{Db, DbError};
//! let error = DbError::sql("bad query");
//! assert_eq!(error.code(), decentdb::DbErrorCode::Sql);
//! ```
//!
//! Query results expose columns and rows:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! let result = db.execute("SELECT 1 AS one")?;
//! assert_eq!(result.columns(), &["one"]);
//! assert_eq!(result.rows().len(), 1);
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Prepared statement metadata:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! let statement = db.prepare("SELECT 1")?;
//! let result = statement.execute(&[])?;
//! assert_eq!(result.rows().len(), 1);
//! # Ok::<(), decentdb::DbError>(())
//! ```
//!
//! Closing a `Db` handle releases its resources:
//!
//! ```
//! use decentdb::{Db, DbConfig};
//! let db = Db::open_or_create(":memory:", DbConfig::default())?;
//! drop(db);
//! # Ok::<(), decentdb::DbError>(())
//! ```

#[allow(missing_docs)]
pub mod backup;
#[cfg(feature = "bench-internals")]
#[allow(missing_docs)]
pub mod benchmark;
#[allow(missing_docs)]
mod branch;
#[cfg(any(all(target_arch = "wasm32", target_os = "unknown"), test))]
#[allow(missing_docs)]
mod browser_result;
#[allow(missing_docs)]
mod btree;
#[allow(missing_docs)]
mod c_api;
pub mod cancel;
#[allow(missing_docs)]
mod catalog;
mod config;
mod db;
#[allow(missing_docs)]
mod doctor;
#[allow(missing_docs)]
mod error;
#[allow(missing_docs)]
mod exec;
#[allow(missing_docs)]
mod extensions;
#[allow(missing_docs)]
mod json;
#[cfg(test)]
mod json_tests;
#[allow(missing_docs)]
mod metadata;
#[allow(missing_docs)]
pub mod migrations;
#[allow(missing_docs)]
pub(crate) mod plan_cache;
mod planner;
#[allow(missing_docs)]
mod quota;
#[allow(missing_docs)]
mod reactive;
#[allow(missing_docs)]
mod record;
#[allow(missing_docs)]
mod search;
#[allow(missing_docs)]
mod security;
pub(crate) mod spatial;
#[allow(missing_docs)]
mod sql;
#[allow(missing_docs)]
mod storage;
#[allow(missing_docs)]
mod sync;
#[cfg(feature = "test-internals")]
pub mod testing;
#[allow(missing_docs)]
mod tooling;
#[allow(missing_docs)]
mod tracing;
#[allow(missing_docs)]
mod vfs;
#[allow(missing_docs)]
mod wal;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod wasm;
#[allow(missing_docs)]
mod write_queue;

/// Internal entry points for coverage-guided fuzz targets (`fuzz/` crate).
///
/// Only available with the `fuzz-internals` feature; not part of the stable
/// API surface. Every function here must tolerate arbitrary malformed input
/// and return a typed error instead of panicking.
#[cfg(feature = "fuzz-internals")]
#[doc(hidden)]
pub mod fuzzing {
    use crate::error::Result;
    use crate::record::row::Row;

    /// Decode a row from raw bytes, returning the column count on success.
    pub fn row_decode(bytes: &[u8]) -> Result<usize> {
        Row::decode(bytes).map(|row| row.values().len())
    }

    /// Decode the `INT64` value at `column_index` from raw row bytes.
    pub fn row_decode_int64_at(bytes: &[u8], column_index: usize) -> Result<Option<i64>> {
        Row::decode_int64_at(bytes, column_index)
    }

    /// Decode a varint-encoded `u64` from raw bytes.
    pub fn decode_varint_u64(bytes: &[u8]) -> Result<(u64, usize)> {
        crate::record::decode_varint_u64(bytes)
    }
}

pub use crate::branch::{
    BranchDiffReport, BranchInfo, BranchLogEntry, BranchMergeChange, BranchMergeConflict,
    BranchMergeOperation, BranchMergeReport, BranchRestoreReport, BranchRowDiff, BranchTableDiff,
    BranchTableDiffStatus, NamedSnapshot,
};
pub use crate::config::{
    DbConfig, DbEncryptionConfig, EncryptionKey, ProcessCoordinationMode, WalSyncMode,
};
pub use crate::db::BulkLoadSession;
pub use crate::db::{
    Db, PreparedAggregateCacheMetrics, PreparedStatement, PreparedStatementBatch, QueryCursor,
    SearchIndexWarmupReport, SqlTransaction, evict_shared_wal,
};
pub use crate::doctor::{
    DoctorCategory, DoctorCheckSelection, DoctorCollectedFacts, DoctorDatabaseSummary,
    DoctorEvidence, DoctorEvidenceValue, DoctorFinding, DoctorFix, DoctorFixStatus,
    DoctorHighestSeverity, DoctorIndexVerification, DoctorMode, DoctorOptions, DoctorPathMode,
    DoctorRecommendation, DoctorReport, DoctorSeverity, DoctorStatus, DoctorSummary,
    render_markdown, run_doctor, sort_findings,
};
pub use crate::error::{
    DIAGNOSTIC_VERSION, DbDiagnostic, DbDiagnosticAuditContext, DbDiagnosticContext,
    DbDiagnosticOpenOptions, DbDiagnosticParameter, DbDiagnosticPath, DbDiagnosticPathKind,
    DbDiagnosticRedaction, DbDiagnosticSyncToken, DbDoctorHandoff, DbDoctorHandoffKind, DbError,
    DbErrorCode, Result,
};
pub use crate::exec::{BulkLoadOptions, BulkLoadStreamOptions, QueryResult, QueryRow};
pub use crate::extensions::{
    Ed25519SignatureVerifier, ExtensionDependencyRecord, ExtensionFunctionManifest,
    ExtensionManager, ExtensionManifest, ExtensionNullHandling, ExtensionPackageDependency,
    ExtensionPackageFile, ExtensionPermissions, ExtensionRuntimeLimits, ExtensionSignature,
    ExtensionSignatureVerifier, ExtensionSqlType, ExtensionTrustAnchor, ExtensionValidationOptions,
    ExtensionValidationReport, InstalledExtensionPackage, SUPPORTED_EXTENSION_API_VERSION,
    validate_extension_package,
};
pub use crate::metadata::{
    CheckConstraintInfo, ColumnInfo, ForeignKeyInfo, HeaderInfo, IndexInfo, IndexVerification,
    QueryContract, QueryParameterInfo, QueryResultColumnInfo, SchemaColumnInfo, SchemaIndexInfo,
    SchemaSnapshot, SchemaTableInfo, SchemaTriggerInfo, SchemaViewInfo, StorageInfo, TableInfo,
    ToolingCapabilities, ToolingColumnTypeMetadata, ToolingMetadata, ToolingSpatialTypeInfo,
    ToolingTypeInfo, TriggerInfo, ViewInfo,
};
pub use crate::plan_cache::{PlanCacheConfig, PlanCacheSummary};
pub use crate::reactive::{
    ChangeSource, ChangeStreamEvent, ChangeStreamOptions, InitialWatchEvent, InvalidationEvent,
    LaggedWatchEvent, QueryWatchOptions, RangeWatchOptions, ReactiveMetricsSnapshot,
    ReactiveSubscriptionSnapshot, RowChange, RowChangeDetail, RowOperation, TableChange,
    TableWatchOptions, WatchEvent, WatchHandle, WatchKind,
};
pub use crate::record::value::Value;
pub use crate::storage::DB_FORMAT_VERSION;
pub use crate::sync::{
    ApplyChangesetOptions, CreateChangesetOptions, CreateShapeOptions, InspectChangesetOptions,
    InvertChangesetOptions, SYNC_CHANGESET_VERSION, SYNC_CONTRACT_VERSION,
    SYNC_RELAY_PROTOCOL_VERSION, SYNC_SHAPE_STREAM_VERSION, ShapeAckOptions, SyncChangeBatch,
    SyncChangeset, SyncChangesetApplyResult, SyncChangesetCapabilities, SyncChangesetCheckpoint,
    SyncChangesetCompatibility, SyncChangesetHistory, SyncChangesetInspection, SyncChangesetLimits,
    SyncChangesetRecord, SyncChangesetSource, SyncChangesetSourceKind, SyncCompatibilityMode,
    SyncConflict, SyncConflictPolicy, SyncConflictPolicyConfig, SyncDoctorSeverity, SyncHandshake,
    SyncImportSummary, SyncJournalIntegrityReport, SyncJournalIssue, SyncJournalRecord,
    SyncOperationalDoctorReport, SyncPeer, SyncPeerLag, SyncPeerScopeBinding, SyncPrincipal,
    SyncPruneSummary, SyncRelayHello, SyncRelaySession, SyncRelayStatus, SyncRetentionReport,
    SyncRunDirection, SyncRunSummary, SyncScope, SyncSession, SyncShape, SyncShapeCheckpoint,
    SyncShapeClient, SyncShapeDelivery, SyncStatus, SyncSubjectKind,
};
pub use crate::tracing::RuntimeTracingConfig;
pub use crate::tracing::config::SqlTextMode;
pub use crate::wal::checkpoint::CheckpointOutcome;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use crate::wasm::WebDb;
pub use crate::write_queue::{QueuedWriteOptions, WriteQueueMetricsSnapshot};
pub use backup::{
    BACKUP_FORMAT_VERSION, BackupCreateOptions, BackupFile, BackupIncrement, BackupManifest,
    BackupRestoreReport, BackupRestoreTarget, BackupRetentionOptions, backup_retention,
    read_manifest, restore_backup, verify_backup,
};
pub use cancel::CancellationToken;
pub use migrations::{
    AppliedMigration, MigrationApplyReport, MigrationCheck, MigrationFile, MigrationOptions,
    MigrationRevertReport, MigrationStatusEntry, MigrationValidationReport, create_migration_file,
    load_migration_directory, load_migration_file,
};

/// Returns the DecentDB crate version.
#[must_use]
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::version;

    #[test]
    fn test_version() {
        assert!(!version().is_empty());
    }
}
