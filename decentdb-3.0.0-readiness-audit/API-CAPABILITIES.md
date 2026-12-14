# API-CAPABILITIES — public engine surface for an embedding application

Scope: released **3.0.0** (`8290ddb`) and the checked-out post-3.0.0 branch
(`e460f6d`). Unprefixed line numbers refer to HEAD; release-specific references
are written `v3.0.0:<path>`. A capability marked **HEAD-only** does not exist in the released
crate and must not be assumed by an application pinned to `3.0.0`.

Legend:

- **STABLE** — public, re-exported from `crates/decentdb/src/lib.rs`, no feature
  gate.
- **STABLE-C-ABI** — stable through `include/decentdb.h`; not a Rust API.
- **HEAD-only** — present only after the 3.0.0 tag.
- **EXPERIMENTAL** — behind `bench-internals`, `test-internals`,
  `fuzz-internals`, or wasm.
- **INTERNAL** — `pub(crate)`/private; not for applications.
- **MISSING** — no public API in either revision.
- **WORKAROUND** — achievable with public APIs, but not as a first-class
  feature.

Root re-exports: `crates/decentdb/src/lib.rs:271-349` at HEAD; the 3.0.0 list
omits backup, quota, cancel, and the newer metadata types.

## A. Opening, configuration, and durability

| Capability | API | 3.0.0 | HEAD | Notes |
|---|---|---|---|---|
| Create/open | `Db::create`, `Db::open`, `Db::open_or_create` (`db.rs:1497/1675/1716`) | STABLE | STABLE | `DbConfig` required. |
| Profiles | `DbConfig::{default,balanced,low_memory,tuned_durable,embedded_fast}` (`config.rs:499-560`) | STABLE | STABLE | Default is durability-first, 4 MiB cache. |
| Cache | `cache_size_mb`, `cached_payloads_max_entries` | STABLE | STABLE | Fixed per open. |
| WAL sync | `WalSyncMode::{Full,Normal,AsyncCommit,TestingOnlyUnsafeNoSync}` (`config.rs:38-60`) | STABLE | STABLE | `Full` default; no `Deferred` variant despite ADR 0212 prose. |
| Read-only | `DbConfig::read_only` (`config.rs:227` HEAD) | **MISSING** | STABLE | Probe: writes fail with `database is read-only`. |
| Process coordination | `ProcessCoordinationMode::{Auto,Required,SingleProcessUnsafe}` | STABLE | STABLE | One writer, many readers. |
| Explicit transaction | `Db::transaction() -> SqlTransaction` (`db.rs:1475`) | STABLE | STABLE | Exclusive handle; `Drop` rolls back. |
| SQL transaction slot | `begin_transaction` / `commit_transaction` / `rollback_transaction` / `in_transaction` (`db.rs:1736-1819`) | STABLE | STABLE | Does not expose `prepared_batch`. |
| Savepoints | `Db::create_savepoint/release_savepoint/rollback_to_savepoint` (`db.rs:1821-1903`) | STABLE | STABLE | SQL `SAVEPOINT` too. |
| Checkpoint | `Db::checkpoint()` / `checkpoint_wal()` (`db.rs:2480/2487`) | STABLE | STABLE | Returns `Ok` when pinned by a reader. |
| Checkpoint diagnostics | `checkpoint_wal_with_outcome() -> CheckpointOutcome` (`db.rs:2492` HEAD) | **MISSING** | STABLE | `skipped`, `reason`, reader LSNs. |
| Durability barrier | `Db::sync()` (`db.rs:2548`) | STABLE | STABLE | Needed for `AsyncCommit`. |
| WAL thresholds | `wal_checkpoint_threshold_pages/bytes`, `background_checkpoint_worker`, `auto_checkpoint_on_open_mb` | STABLE | STABLE | Skipped while readers pin versions. |
| Paged store | `paged_row_storage`, `defer_table_materialization`, `retain_paged_row_sources_after_commit` | STABLE | STABLE | Defaults on; write path still materializes. |
| Result/temp budgets | `max_result_rows`, `max_result_bytes`, `max_temp_rows`, `max_query_bytes` | **MISSING** | STABLE | HEAD-only guardrails. |
| Quota | `Db::quota_usage`, `max_database_bytes` | **MISSING** | STABLE | HEAD-only. |

## B. Bulk ingestion

| Capability | API | 3.0.0 | HEAD | Limitations |
|---|---|---|---|---|
| Prepare | `Db::prepare(&str) -> PreparedStatement` (`db.rs:3871`) | STABLE | STABLE | Schema-cookie invalidation. |
| Execute prepared | `PreparedStatement::execute(&[Value])`, `execute_mut`, `execute_in`, `execute_in_mut` | STABLE | STABLE | Full `QueryResult`. |
| Transaction handle | `Db::transaction()`; `SqlTransaction::prepare/execute_prepared/prepared_batch/commit/rollback` | STABLE | STABLE | One exclusive transaction per `Db` handle. |
| Plan-once row batch | `SqlTransaction::prepared_batch(&prepared, param_count)` (`db.rs:809` v3.0.0, `:852` HEAD); `PreparedStatementBatch::execute_mut(&mut [Value]) -> Result<u64>` | STABLE | STABLE | One row per call; the transaction/table is the memory bound. |
| Batched commits | Application loop: new `transaction()` + `prepared_batch` + `commit()` every N rows | STABLE | STABLE | No engine knob; caller owns cadence. |
| Native bulk append | `Db::bulk_load_rows(table, columns, &[Vec<Value>], BulkLoadOptions)` (`db.rs:3667` v3.0.0, `:3883` HEAD) | STABLE | STABLE | Slice-sized input; 6.7 KB/row peak; table reload per call. |
| Bulk options | 3.0.0 `{batch_size,sync_interval,disable_indexes,checkpoint_on_complete}` (`exec/mod.rs:1771`); HEAD `{checkpoint_on_complete}` (`:1887`) | STABLE | STABLE | `disable_indexes` inert in 3.0.0; removed at HEAD. |
| Typed batch (C ABI) | `ddb_stmt_execute_batch_i64`, `..._i64_text_f64`, `..._typed` (`include/decentdb.h:328-348`) | STABLE-C-ABI | STABLE-C-ABI | Not a Rust API. |
| Deferred secondary indexes | Create table without indexes, load, `CREATE INDEX` | WORKAROUND | WORKAROUND | One build; memory-bound (ENG-006). |
| Deferred constraints | `ALTER TABLE ... ADD CONSTRAINT` after load | WORKAROUND | WORKAROUND | 3.0.0 UNIQUE is O(n²); use unique index. |
| Progress | — | **MISSING** | **MISSING** | Caller counts rows. |
| Cancellation | — / `CancellationToken` + `execute_cancellable` | **MISSING** | STABLE | HEAD token is statement-scoped; no token on bulk/DDL. |
| Explicit checkpoint cadence | `Db::checkpoint_wal()` in caller loop | STABLE | STABLE | Bounds WAL, not table RSS. |
| Bounded WAL | thresholds + explicit checkpoint | STABLE | STABLE | Reader snapshots can pin WAL. |

### Minimal fast ingest (both revisions)

```rust
use decentdb::{Db, DbConfig, Value};

let db = Db::open_or_create("import.ddb", DbConfig::default())?;
db.execute("CREATE TABLE events (id INT64 PRIMARY KEY, name TEXT NOT NULL, score FLOAT64)")?;

let batch_rows = 100_000usize;
let mut id = 0i64;
let mut in_batch = 0usize;
let mut txn = db.transaction()?;
let stmt = txn.prepare("INSERT INTO events (id, name, score) VALUES ($1, $2, $3)")?;
let mut batch = txn.prepared_batch(&stmt, 3)?;
loop {
    // Replace this with the next row from a CSV/JSON/Arrow source.
    id += 1;
    let mut params = [
        Value::Int64(id),
        Value::Text(format!("user-{id:012}")),
        Value::Float64((id % 10_000) as f64 / 100.0),
    ];
    batch.execute_mut(&mut params)?;
    in_batch += 1;
    if in_batch == batch_rows {
        drop(batch);
        txn.commit()?;
        db.checkpoint_wal()?; // explicit WAL bound; optional cadence
        if id >= 1_000_000 { break; }
        txn = db.transaction()?;
        let stmt = txn.prepare("INSERT INTO events (id, name, score) VALUES ($1, $2, $3)")?;
        batch = txn.prepared_batch(&stmt, 3)?;
        in_batch = 0;
    }
}
# Ok::<(), decentdb::DbError>(())
```

Caveat: this is the fastest measured public path (1M in 1.45 s / 130 MB at HEAD),
but memory still grows with the table. See `FINDINGS.md` ENG-011.

## C. Query execution and results

| Capability | API | 3.0.0 | HEAD | Limitations |
|---|---|---|---|---|
| Execute SQL | `Db::execute`, `execute_with_params` (`db.rs:2553/2558`) | STABLE | STABLE | Whole result materialized. |
| Result | `QueryResult::{columns,rows,affected_rows,explain_lines}` (`exec/row.rs:34-117`) | STABLE | STABLE | `rows: Vec<QueryRow>`; no cursor. |
| Row | `QueryRow::values() -> &[Value]` (`exec/row.rs:28`) | STABLE | STABLE | Owned values; BLOB is `Vec<u8>`. |
| Incremental iteration | — | **MISSING** | **MISSING** | Rust API has no `fetch(n)`/iterator. |
| Cursor (C ABI) | `ddb_stmt_step` (`:350`), `ddb_stmt_fetch_row_views` (`:397`) | STABLE-C-ABI | STABLE-C-ABI | Cursor over an already materialized `QueryResult`; first step executes all rows. |
| LIMIT/OFFSET | SQL | STABLE | STABLE | Deep OFFSET slow; 3.0.0 much worse. |
| Keyset paging | `WHERE pk > $1 LIMIT n` | WORKAROUND | WORKAROUND | Fast without `ORDER BY`; explicit `ORDER BY pk` is slow. |
| Result budgets | `max_result_rows` / `max_result_bytes` | **MISSING** | STABLE | Error, not a stream. |
| Prepared reuse | `Db::prepare` | STABLE | STABLE | — |
| Cancellation | — / `CancellationToken`, `execute_cancellable` (`db.rs:2664` HEAD) | **MISSING** | STABLE | Cooperative checkpoints. |
| Column metadata | `Db::describe_query_contract(sql) -> QueryContract` (`db.rs:4353`) | STABLE | STABLE | Separate parse; textual types. |
| Incremental BLOB | — | **MISSING** | **MISSING** | `Value::Blob(Vec<u8>)` is all-or-nothing. |
| Snapshot hold | `hold_snapshot` / `release_snapshot` / `read_page_for_snapshot` | STABLE | STABLE | Pins WAL; raw pages. |
| Snapshot SQL | `execute_batch_at_snapshot_lsn`, `execute_batch_at_snapshot` | STABLE | STABLE | Read-only. |
| EXPLAIN | SQL `EXPLAIN [ANALYZE]`; `explain_lines()` | STABLE | STABLE | Text only. |
| Read-only connection | — / `DbConfig::read_only` | **MISSING** | STABLE | HEAD probe verified. |

### Bounded page loop (both revisions)

```rust
use decentdb::{Db, Value};

let db = Db::open("app.ddb", decentdb::DbConfig::default())?;
// The PK is a dense INT64 row id; without ORDER BY this uses the PK range path.
let stmt = db.prepare("SELECT id, name, score FROM events WHERE id > $1 LIMIT 1000")?;
let mut last = 0i64;
loop {
    let page = stmt.execute(&[Value::Int64(last)])?;
    if page.rows().is_empty() { break; }
    for row in page.rows() {
        // Convert this page to the presentation/columnar layer here.
        let _ = row.values();
    }
    last = match page.rows().last().and_then(|r| r.values().first()) {
        Some(Value::Int64(v)) => *v,
        _ => break,
    };
}
# Ok::<(), decentdb::DbError>(())
```

`ORDER BY id` makes this query ~1,000× slower on 1M rows and materializes the
table (ENG-012/013). If SQL-level ordering is mandatory, create an index and
verify the plan, or accept the cost.

## D. Maintenance and metadata

| Capability | API | 3.0.0 | HEAD | Limitations |
|---|---|---|---|---|
| Create/rebuild index | SQL `CREATE INDEX`; `Db::rebuild_index(name)`, `rebuild_indexes()` | STABLE | STABLE | In-memory build; no spill. |
| `ANALYZE` | SQL | STABLE | STABLE | 0.27 s / 1M. |
| Schema introspection | `list_tables`, `describe_table`, `list_indexes`, `list_views`, `list_triggers`, `get_schema_snapshot`, `get_tooling_metadata` | STABLE | STABLE | Metadata refresh after DDL works. |
| DDL text | `table_ddl`, `view_ddl`, `dump_sql`, `dump_sql_at_snapshot_lsn` | STABLE | STABLE | Dump materializes a string. |
| Index verify | `Db::verify_index(name) -> IndexVerification` | STABLE | STABLE | Public API compares entry **counts** only. |
| Integrity | SQL `PRAGMA integrity_check` / `quick_check` | STABLE | STABLE | Not a full page-checksum audit. |
| Doctor | `run_doctor(path, options)` | STABLE | STABLE | Path-based; optional index verification. |
| Storage stats | `Db::storage_info() -> StorageInfo` | STABLE | STABLE | `wal_file_size`, `wal_end_lsn`, `last_checkpoint_lsn`, `active_readers`, `wal_versions`. |
| Plan cache | `plan_cache_summary`, `plan_cache_entries`, `flush_plan_cache` | STABLE | STABLE | Connection-local. |
| Backup/PITR | `backup_create`, `restore_backup`, `verify_backup`, CLI `backup` | **MISSING** | STABLE | HEAD-only. |
| Save-as | `Db::save_as` | STABLE | STABLE | File copy; not a snapshot API. |
| Quota | `quota_usage`, `max_database_bytes` | **MISSING** | STABLE | HEAD-only. |

## E. C ABI (stable surface for bindings)

Relevant exports in `include/decentdb.h`:

- open/prepare/bind/step: `ddb_db_open*`, `ddb_db_prepare`, `ddb_stmt_bind_*`,
  `ddb_stmt_step`, `ddb_stmt_column_count`, `ddb_stmt_column_name_copy`,
  `ddb_stmt_value_copy`, `ddb_stmt_row_view`.
- bounded row views: `ddb_stmt_fetch_row_views`,
  `ddb_stmt_fetch_rows_i64_text_f64`.
- typed batch insert: `ddb_stmt_execute_batch_i64`,
  `..._i64_text_f64`, `..._typed`.
- transactions: `ddb_db_begin`, `ddb_db_commit`, `ddb_db_rollback`,
  `ddb_db_in_transaction`.
- checkpoint/sync: `ddb_db_checkpoint`.
- query contract: `ddb_db_describe_query_json`.

The “cursor” is a row index over a fully materialized `QueryResult`
(`crates/decentdb/src/c_api.rs:228-238`, `:3571`); bounded fetch does not bound
engine memory.

## F. What does not exist (either revision)

1. A true streaming/incremental bulk-append API (iterator/`Read`/channel).
2. A true streaming query cursor in Rust; engine-native result paging.
3. Incremental BLOB read/write handles.
4. Progress callbacks/channels for ingest, index build, or DDL.
5. External merge sort or disk-spilling index/constraint builds.
6. Deferred index/constraint **engine flags** (only SQL workarounds).
7. Parallel index construction or constraint validation.
8. Structured/JSON `EXPLAIN` output.

## G. HEAD-only capabilities (do not attribute to 3.0.0)

- read-only open (`DbConfig::read_only`);
- statement cancellation (`CancellationToken`, `*_cancellable`);
- result/query/temp/database budgets (`max_result_rows`, `max_result_bytes`,
  `max_temp_rows`, `max_query_bytes`, `max_database_bytes`);
- checkpoint outcome diagnostics;
- backup/PITR, quota, JSONB, vector/hybrid search, TDE v2, rekey;
- `BulkLoadOptions` incremental index maintenance and streaming CLI CSV.

## H. Proposed Decent Bench need → existing API

| Need | 3.0.0 reality |
|---|---|
| Plan-once bulk insert | **Provided**: `SqlTransaction::prepared_batch`. |
| Configurable commit boundaries | **Provided**: `Db::transaction`/`commit`. |
| Deferred indexes | **Workaround**: load, then `CREATE INDEX`. |
| Deferred constraints | **Workaround**: `ALTER TABLE`; avoid 3.0.0 UNIQUE. |
| Bounded WAL | **Provided**: explicit `checkpoint_wal`; thresholds + immediate checkpoints. |
| Bounded table memory on ingest | **Not provided** (ENG-010/011). |
| Streaming result cursor | **Not provided**; use LIMIT/keyset. |
| Bounded result fetch | **LIMIT/keyset**; C ABI row-views over materialized result. |
| Typed column metadata | **Provided** via `describe_query_contract` (separate). |
| Read-only connection | **Not in 3.0.0**; HEAD-only. |
| Cooperative cancel | **Not in 3.0.0**; HEAD-only, statement-scoped. |
| Incremental BLOB | **Not provided**. |
| Atomic import journal | **Provided**: same transaction as data. |
| Backup/PITR | **Not in 3.0.0**; file copy/`save_as` only. |

