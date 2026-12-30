# Rust API Reference

The native Rust API lives in the `decentdb` crate, published on
[crates.io](https://crates.io/crates/decentdb) with API documentation on
[docs.rs](https://docs.rs/decentdb).

!!! note "Version scope"
    This page tracks the repository's `main` branch. The latest published
    crate is **3.2.0** ([docs.rs](https://docs.rs/decentdb/3.2.0/decentdb/));
    sections that were previously marked **Unreleased** are part of 3.1.0.

## Installation

```bash
cargo add decentdb
# or pin the current release
cargo add decentdb@3.2.0
```

Rust 1.100.1 or newer is required. Rust applications should depend on the
published crate rather than a Git or path dependency.

Building the crate compiles the bundled PostgreSQL parser and, with default
features, vendored Lua 5.4, so a C/C++ toolchain and libclang are required:

- Debian/Ubuntu: `sudo apt install build-essential clang libclang-dev`
- macOS: install the Xcode Command Line Tools
- Windows: install Visual Studio Build Tools plus LLVM

The default `lua-extensions` feature builds vendored Lua 5.4. Disable it when
extensions are not needed (the parser still requires a native toolchain):

```bash
cargo add decentdb --no-default-features
```

## Opening a database

```rust
use decentdb::{Db, DbConfig};

let db = Db::create("app.ddb", DbConfig::default())?;
let reopened = Db::open("app.ddb", DbConfig::default())?;
let auto = Db::open_or_create("auto.ddb", DbConfig::default())?;
# Ok::<(), decentdb::DbError>(())
```

Use `:memory:` for the in-memory VFS:

```rust
use decentdb::{Db, DbConfig};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE cache (id INT64 PRIMARY KEY, value TEXT)")?;
# Ok::<(), decentdb::DbError>(())
```

## Executing SQL

```rust
use decentdb::{Db, DbConfig, Value};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)")?;
db.execute_with_params(
    "INSERT INTO users (id, name) VALUES ($1, $2)",
    &[Value::Int64(1), Value::Text("Ada".to_string())],
)?;

let result = db.execute("SELECT id, name FROM users ORDER BY id")?;
assert_eq!(result.columns(), &["id", "name"]);
assert_eq!(result.rows().len(), 1);
# Ok::<(), decentdb::DbError>(())
```

`Db::execute_batch` and `Db::execute_batch_with_params` accept semicolon-delimited batches.

## Statement cancellation and deadlines

!!! note "Availability"
    Statement cancellation is available in the published 3.1.0 crate.

`CancellationToken` is cloneable and may be signalled from another thread while a
statement runs. Long scans, joins, sorts, aggregates, and subqueries check the
active token cooperatively and return `DbError::Canceled` instead of running to
completion.

```rust
use std::time::Duration;
use decentdb::{CancellationToken, Db, DbConfig};

let db = Db::open(":memory:", DbConfig::default())?;
let token = CancellationToken::with_deadline(Duration::from_secs(5));
let result = db.execute_cancellable("SELECT * FROM large_table", &token);
// Err(DbError::Canceled { .. }) when the deadline passes.
# Ok::<(), decentdb::DbError>(())
```

A token can also be cancelled explicitly:

```rust
let token = CancellationToken::new();
let from_other_thread = token.clone();
std::thread::spawn(move || from_other_thread.cancel());
let _ = db.execute_cancellable("SELECT * FROM large_table", &token);
```

Available forms are `Db::execute_cancellable`,
`Db::execute_with_params_cancellable`, `Db::execute_batch_cancellable`, and
`PreparedStatement::execute_cancellable`. Tokens are cheap `Arc` clones; the
lifetime is caller-managed and a token may be reused after
`CancellationToken::reset`. Cancellation is cooperative and never leaves a
partial transaction committed: the normal statement savepoint rolls the
statement back before `DbError::Canceled` is returned.

The C ABI does not yet expose a statement-cancellation handle; embedders that
need it should use the Rust API or serialize statements through the write queue.

## Local data security

TDE is configured through `DbConfig::encryption`:

```rust
use decentdb::{Db, DbConfig, DbEncryptionConfig};

let config = DbConfig {
    encryption: Some(DbEncryptionConfig::from_key_bytes(
        b"application-managed high entropy key bytes",
    )?),
    ..DbConfig::default()
};

let db = Db::create("secure.ddb", config.clone())?;
let reopened = Db::open("secure.ddb", config)?;
# Ok::<(), decentdb::DbError>(())
```

Audit context is handle-local and can be set through Rust or SQL:

```rust
use decentdb::Value;

db.set_audit_context_value("tenant_id", Value::Text("tenant-a".to_string()))?;
db.set_audit_context_value("actor", Value::Text("alice@example.com".to_string()))?;
let snapshot = db.audit_context_snapshot()?;
db.clear_audit_context_value("actor")?;
# Ok::<(), decentdb::DbError>(())
```

The SQL security surface includes `SET AUDIT CONTEXT`, `CREATE POLICY`,
`ALTER/DROP POLICY`, `CREATE MASK`, and `ALTER/DROP MASK`. See
[Local Data Security](../user-guide/security.md) for the full contract.

## Explicit transactions

The Rust engine now supports explicit handle-local SQL transactions:

```rust
use decentdb::{Db, DbConfig};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")?;

db.begin_transaction()?;
db.execute("INSERT INTO items (id, name) VALUES (1, 'Ada')")?;
db.commit_transaction()?;
# Ok::<(), decentdb::DbError>(())
```

Available helpers:
- `Db::begin_transaction()` (deferred; acquires cross-process writer lock on first write)
- `Db::begin_immediate_transaction()` (acquires cross-process writer lock before taking the snapshot, preventing read-then-write conflicts)
- `Db::commit_transaction()`
- `Db::rollback_transaction()`
- `Db::in_transaction()`

For read-then-write snapshot conflicts against concurrent writer processes,
DecentDB returns `DbError::transaction_conflict(...)` (`subcode =
"transaction.conflict"`, `retryable = true`, `SQLSTATE 40001`).

## Streaming cursors (`QueryCursor`)

Use `Db::execute_cursor` or `PreparedStatement::execute_cursor` to iterate over
query results with bounded memory instead of materializing the full
`QueryResult`:

```rust
use decentdb::{Db, DbConfig, Value};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")?;
db.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')")?;

let mut cursor = db.execute_cursor("SELECT id, name FROM items", &[])?;
assert_eq!(cursor.columns(), &["id", "name"]);

while let Some(row) = cursor.next_row()? {
    let _id = &row.values()[0];
}
# Ok::<(), decentdb::DbError>(())
```

- `QueryCursor::columns(&self) -> &[String]` returns output column names.
- `QueryCursor::next_row(&mut self) -> Result<Option<QueryRow>>` advances one row.
- `QueryCursor::fetch_chunk(&mut self, max_rows: usize) -> Result<Vec<QueryRow>>`
  fetches bounded batches.
- `QueryCursor::is_streaming(&self) -> bool` reports whether rows are streamed
  lazily.
- `QueryCursor::affected_rows(&self) -> u64` returns affected row counts for
  non-streaming/DML results.
- `QueryCursor` also implements `Iterator<Item = Result<QueryRow>>`.

Plain single-table scans (with optional column projections, literal `LIMIT`, and
`OFFSET`) stream lazily under a WAL snapshot reader—one chunk at a time for
paged tables, or directly from resident slices without allocating a full result
vector. Complex queries (joins, `GROUP BY`, `ORDER BY`, CTEs, views, RLS/masking,
or chunks with overlays) transparently fall back to a materialized cursor.
Dropping a cursor early immediately releases its snapshot reader so checkpoints
can proceed.

## Branching and time travel

The Rust API exposes the same branch workflow used by the CLI:

- `Db::snapshot_create`, `snapshot_list`, `snapshot_delete`
- `Db::execute_batch_at_snapshot`, `execute_batch_at_snapshot_lsn`
- `Db::branch_create`, `branch_list`, `branch_rename`, `branch_delete`
- `Db::execute_batch_on_branch`
- `Db::branch_commit`, `branch_log`
- `Db::branch_diff`
- `Db::branch_restore`
- `Db::branch_merge`

Report types such as `BranchDiffReport`, `BranchRestoreReport`, and
`BranchMergeReport` are serializable for tooling.

## Reactive subscriptions

The Rust API exposes in-process reactive watches:

- `Db::watch_table(TableWatchOptions)`
- `Db::watch_range(RangeWatchOptions)`
- `Db::watch_query(sql, params, QueryWatchOptions)`
- `Db::change_stream(ChangeStreamOptions)`
- `Db::reactive_metrics()`
- `Db::reactive_subscriptions()`

Query watches deliver an initial `QueryResult`, then invalidation events for
committed changes to dependent tables. Table, range, and change-stream watches
deliver initial snapshot metadata followed by committed events with LSN
boundaries. Watch queues are bounded; a slow consumer receives `WatchEvent::Lagged`
and should resynchronize from a fresh query.

```rust
use std::time::Duration;

use decentdb::{Db, DbConfig, TableWatchOptions, WatchEvent};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)")?;

let watch = db.watch_table(TableWatchOptions {
    tables: vec!["users".to_string()],
    queue_capacity: None,
})?;

assert!(matches!(
    watch.recv_timeout(Duration::from_secs(1))?,
    Some(WatchEvent::Initial(_))
));

db.execute("INSERT INTO users (id, name) VALUES (1, 'Ada')")?;

if let Some(WatchEvent::Invalidate(event)) =
    watch.recv_timeout(Duration::from_secs(1))?
{
    assert_eq!(event.tables, vec!["users"]);
}
# Ok::<(), decentdb::DbError>(())
```

## Lua extensions

The Rust API exposes the Lua extension package lifecycle through
`Db::extensions()` and open-time trust through `DbConfig`.

```rust
use decentdb::{
    Db, DbConfig, ExtensionTrustAnchor, ExtensionValidationOptions,
};

let report = decentdb::validate_extension_package(
    "./text_tools",
    ExtensionValidationOptions::unsigned_development(),
)?;
let hash = report.content_hash.expect("validated package hash");

let mut config = DbConfig::default();
config.extension_trust_anchors.push(ExtensionTrustAnchor::new(
    "text_tools",
    hash,
));

let db = Db::open_or_create("app.ddb", config)?;
db.extensions().install_with_options(
    "./text_tools",
    ExtensionValidationOptions::unsigned_development(),
)?;
db.extensions().enable("text_tools")?;

let result = db.execute("SELECT slugify('Hello, DecentDB')")?;
assert_eq!(result.rows().len(), 1);
# Ok::<(), decentdb::DbError>(())
```

Lifecycle helpers include `validate_package`, `install`, `install_with_options`,
`enable`, `disable`, `purge`, `list`, `show`, `dependencies`, and
`rebuild_dependents`.

Use `DbConfig::extension_unsigned_development_mode` only for local package
authoring. Production connections should pass exact `ExtensionTrustAnchor`
entries for the package content hashes they allow to execute.

## Metadata and maintenance

The crate exposes structured inspection helpers for the CLI and higher-level bindings:

- `Db::storage_info()`
- `Db::header_info()`
- `Db::list_tables()`
- `Db::describe_table(name)`
- `Db::list_indexes()`
- `Db::list_views()`
- `Db::list_triggers()`
- `Db::get_schema_snapshot()`
- `Db::get_tooling_metadata()`
- `Db::describe_query_contract(sql)`
- `Db::verify_index(name)`
- `Db::dump_sql()`

`get_tooling_metadata()` returns the versioned schema contract used by external
tooling, including a deterministic schema fingerprint and native type metadata.
`describe_query_contract(sql)` parses and analyzes a statement without executing
it, returning parameter and result-column metadata plus diagnostics for unknown
inference.

Maintenance helpers:

- `Db::checkpoint()`
- `Db::begin_bulk_load(...)` / `BulkLoadSession::push_row` / `BulkLoadSession::finish`
  for bounded-memory streaming ingestion (available in 3.1.0). Each
  batch is committed as paged chunks; see the example below. The target table
  must be empty and have no secondary indexes, foreign keys, CHECK constraints,
  triggers, or generated columns.
- `Db::bulk_load_rows(...)`
- `Db::rebuild_index(name)`
- `Db::rebuild_indexes()`
- `Db::save_as(path)`
- `decentdb::evict_shared_wal(path)`

## Backup and restore

!!! note "Availability"
    The Rust backup/restore methods are available in the published 3.1.0 crate.

Backup and point-in-time restore are available without the CLI:

- `Db::backup_create(dir, &BackupCreateOptions)` writes a checkpointed base
  backup plus manifest.
- `Db::backup_incremental(dir, &BackupCreateOptions)` captures the current WAL
  as the next restore point.
- `Db::backup_verify(dir)` verifies manifest hashes and base metadata.
- `Db::backup_restore(dir, dest, &BackupRestoreTarget, config)` restores to a
  new path by marker, LSN, or timestamp.
- `Db::backup_retention_with_policy(dir, &BackupRetentionOptions)` prunes old
  increments, snapshots, branches, and sync-journal history.

See [Backup and Restore](../user-guide/backup-restore.md) for the on-disk
layout, restore targets, and retention semantics.

## Sync and changesets

Local-first sync is exposed through `Db::sync_*` methods. Common entry points
are `sync_init_replica`, `sync_set_enabled`, `sync_status`,
`sync_create_changeset`, `sync_apply_changeset`, `sync_inspect_changeset`,
`sync_invert_changeset`, and the peer, scope, shape, and relay helpers. See
[Local-first sync](../user-guide/sync/index.md) for the protocol and
operational model.

## Resource governance and diagnostics

- `Db::quota_usage()` reports logical database/WAL bytes and quota percentage
  (available in 3.1.0).
- `Db::plan_cache_summary()` and `Db::flush_plan_cache()` inspect and reset the
  per-handle plan cache.
- `DbError::diagnostic()` returns the structured, redacted diagnostic payload
  suitable for logs and support handoff.

See [Resource Governance](../user-guide/resource-governance.md),
[Performance Tuning](../user-guide/performance.md), and
[Error Diagnostics](../user-guide/error-diagnostics.md).

## Results

`Db::execute*` returns `QueryResult`.

```rust
use decentdb::{Db, DbConfig, Value};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)")?;
db.execute("INSERT INTO users (id, name) VALUES (1, 'Ada')")?;

let result = db.execute("SELECT id, name FROM users")?;
assert_eq!(result.rows()[0].values(), &[
    Value::Int64(1),
    Value::Text("Ada".to_string()),
]);
# Ok::<(), decentdb::DbError>(())
```

For `EXPLAIN`, `QueryResult::explain_lines()` returns the rendered plan rows.

## Error handling

All fallible operations return `decentdb::Result<T>`, which aliases `std::result::Result<T, DbError>`.

`DbError` exposes stable numeric categories through `DbError::numeric_code()` for:

- I/O failures
- corruption
- constraint violations
- transaction errors
- SQL errors
- internal engine errors
- panic boundaries

## Related Native Surfaces

- [C/C++ ABI](c-cpp.md) documents the stable `include/decentdb.h` surface for
  C callers and C++ callers that want to consume DecentDB through C linkage.

### Streaming bulk ingestion

!!! note "Availability"
    `begin_bulk_load` and `BulkLoadStreamOptions` are available in the published
    3.1.0 crate.

```rust
use decentdb::{BulkLoadStreamOptions, Db, DbConfig, Value};

let db = Db::open_or_create("import.ddb", DbConfig::default())?;
db.execute("CREATE TABLE events(id INT64 PRIMARY KEY, payload TEXT)")?;
let mut loader = db.begin_bulk_load(
    "events",
    &["id", "payload"],
    BulkLoadStreamOptions { batch_size: 10_000, checkpoint_every_batches: 10 },
)?;
for id in 1..=1_000_000i64 {
    loader.push_row(&[Value::Int64(id), Value::Text(format!("event-{id}"))])?;
}
let inserted = loader.finish()?;
# Ok::<(), decentdb::DbError>(())
```

`push_row` buffers at most `batch_size` rows; each full batch commits one
transaction and appends new paged chunks without loading earlier chunks. Peak
memory therefore follows the batch size, not the table size. `finish` flushes
the final batch, checkpoints when requested, and returns the committed row
count. Every batch is covered by the normal WAL/crash-recovery path.
