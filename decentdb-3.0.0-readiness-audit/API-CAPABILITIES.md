# API-CAPABILITIES — what DecentDB 3.0.0 exposes to an embedding application

Scope: **released 3.0.0** (`v3.0.0` = `8290ddb`). APIs that exist only at HEAD (`backup`, `restore`,
quota, JSONB, vector, TDE v2) are marked **[HEAD-ONLY]** and are not available in 3.0.0.

Legend:

- **STABLE** — `pub` item re-exported from `crates/decentdb/src/lib.rs`, documented, no feature gate.
- **STABLE-C-ABI** — stable through `include/decentdb.h`, not available from Rust.
- **EXPERIMENTAL / FEATURE-GATED** — behind `bench-internals`, `test-internals`, `fuzz-internals`, or wasm.
- **INTERNAL** — `pub(crate)` or private module; not reachable from an embedding crate.
- **MISSING** — no public API.

Root re-exports: `crates/decentdb/src/lib.rs:174-349`.

---

## A. Bulk ingestion

| Capability | API | Class | Limitations |
|---|---|---|---|
| Prepared statement | `Db::prepare(&self, sql: &str) -> Result<PreparedStatement>` (`db.rs:3864`) | STABLE | Bound to schema cookie; recreate after DDL. |
| Execute prepared | `PreparedStatement::execute(&self, params: &[Value]) -> Result<QueryResult>` (`db.rs:736`) | STABLE | Result fully materialized. `execute_mut` consumes params. |
| Execute prepared in transaction | `PreparedStatement::execute_in(&self, txn: &mut SqlTransaction, params: &[Value])` (`db.rs:764`); `execute_in_mut` (`db.rs:778`) | STABLE | — |
| Exclusive transaction handle | `Db::transaction(&self) -> Result<SqlTransaction<'_>>` (`db.rs:1475`); `SqlTransaction::commit(self) -> Result<u64>` (`db.rs:866`); `rollback` (`db.rs:881`) | STABLE | One exclusive transaction per `Db` handle; `Drop` rolls back. |
| Shared transaction slot | `begin_transaction` / `commit_transaction` / `rollback_transaction` / `in_transaction` (`db.rs:1736-1819`); savepoints (`db.rs:1821-1903`) | STABLE | Cannot be combined with `prepared_batch` (needs the exclusive handle). |
| Incremental plan-once insert | `SqlTransaction::prepared_batch(&mut self, prepared, param_count) -> Result<PreparedStatementBatch>` (`db.rs:852`); `PreparedStatementBatch::execute_mut(&mut self, params: &mut [Value]) -> Result<u64>` (`db.rs:908`) | STABLE | One row per call; no progress/cancel; memory grows with the transaction. |
| Bulk append | `Db::bulk_load_rows(&self, table, columns, rows: &[Vec<Value>], options) -> Result<u64>` (`db.rs:3876`) | STABLE | Requires the full slice; rebuilds all indexes per call; ignores `disable_indexes`/`batch_size`/`sync_interval`; ~6.7 KB peak RSS per input row. |
| Bulk options | `BulkLoadOptions { batch_size, sync_interval, disable_indexes, checkpoint_on_complete }` (`exec/mod.rs:1818-1832`) | STABLE | Only `checkpoint_on_complete` is honored. |
| Batched SQL | `Db::execute_batch(&self, sql) -> Result<Vec<QueryResult>>` (`db.rs:2646`) | STABLE | Parses/executes statements sequentially; every result materialized. |
| Typed batch insert | `ddb_stmt_execute_batch_i64`, `..._i64_text_f64`, `..._typed` (`include/decentdb.h:328-348`) | STABLE-C-ABI | Not available from Rust. Still one prepared insert per row internally. |
| Transaction boundaries | Caller-controlled via `Db::transaction` / `begin_transaction` | STABLE | Commit cadence is application policy; each commit fsyncs under `Full`. |
| Deferred secondary index construction | — | **MISSING** | No API. Workaround: create table without indexes, load, `CREATE INDEX` (costs one build). |
| Deferred constraint validation (engine flag) | — | **MISSING** | SQL-only `ALTER TABLE ... ADD CONSTRAINT` (validates existing rows). |
| Efficient insert into indexed tables | `prepared_batch` / prepared insert | STABLE | Incremental index maintenance; ~377k rows/s at 1M rows with 3 indexes. |
| Checkpoint control | `Db::checkpoint_wal(&self)` (`db.rs:2487`); `Db::checkpoint(&self)` (`db.rs:2480`) | STABLE | `checkpoint_wal` returns `Ok` but does nothing while a reader holds a snapshot (ENG-015). Blocks up to `checkpoint_timeout_sec`. |
| Bounded WAL growth | `DbConfig::wal_checkpoint_threshold_pages` (`config.rs:262`), `..._bytes` (`:273`), `background_checkpoint_worker` (`:300`), `auto_checkpoint_on_open_mb` (`:386`) | STABLE | Thresholds are skipped while readers exist; a single transaction can grow WAL to the dataset size. |
| Progress reporting | — | **MISSING** | No callback, channel, or polling API for bulk load / index build. |
| Cooperative cancellation | `CancellationToken::new/with_deadline/cancel/is_cancelled/reset` (`cancel.rs:26-84`); `Db::execute_cancellable`, `execute_with_params_cancellable`, `execute_batch_cancellable` (`db.rs:2657-2692`); `PreparedStatement::execute_cancellable` (`db.rs:754`) | STABLE | Statement-scoped only. No token on `bulk_load_rows`, `rebuild_index*`, or DDL. |

### Minimal prepared-batch ingest

```rust
use decentdb::{Db, DbConfig, Value};

let db = Db::open_or_create("import.ddb", DbConfig::default())?;
db.execute("CREATE TABLE events (id INT64 PRIMARY KEY, name TEXT NOT NULL, score FLOAT64)")?;

let mut txn = db.transaction()?;
let stmt = txn.prepare("INSERT INTO events (id, name, score) VALUES ($1, $2, $3)")?;
let mut batch = txn.prepared_batch(&stmt, 3)?;
let mut params = vec![Value::Int64(1), Value::Text("a".into()), Value::Float64(1.5)];
for id in 1..=1_000_000_i64 {
    // params are consumed in place by execute_mut
    batch.execute_mut(&mut params)?;
    params[0] = Value::Int64(id + 1);
    params[1] = Value::Text(format!("user-{id}"));
    params[2] = Value::Float64((id % 1000) as f64 / 100.0);
}
drop(batch);
txn.commit()?;
db.checkpoint_wal()?;
# Ok::<(), decentdb::DbError>(())
```

Measured: 844k rows/s at 1M narrow rows, 177 MB peak RSS; 377k rows/s with three secondary indexes,
428 MB peak RSS.

### Transaction batching (commit every N rows)

```rust
# use decentdb::{Db, Value};
# let db = Db::open_or_create(":memory:", decentdb::DbConfig::default())?;
# db.execute("CREATE TABLE t (id INT64 PRIMARY KEY)")?;
let batch_rows = 100_000;
let mut id = 0_i64;
while id < 1_000_000 {
    let mut txn = db.transaction()?;
    let stmt = txn.prepare("INSERT INTO t VALUES ($1)")?;
    let mut batch = txn.prepared_batch(&stmt, 1)?;
    for _ in 0..batch_rows.min(1_000_000 - id) {
        id += 1;
        batch.execute_mut(&mut [Value::Int64(id)])?;
    }
    drop(batch);
    txn.commit()?;
}
# Ok::<(), decentdb::DbError>(())
```

Measured at 1M narrow rows: 100k-row commits = 1.83 s / 129 MB; 10k-row commits = 6.9 s / 142 MB;
single transaction = 1.19 s / 177 MB. Committing more often does **not** bound peak memory much,
because the table row source is re-materialized per write transaction.

---

## B. Query execution

| Capability | API | Class | Limitations |
|---|---|---|---|
| Execute SQL | `Db::execute(&self, sql) -> Result<QueryResult>` (`db.rs:2546`); `execute_with_params` (`db.rs:2551`) | STABLE | Positional `$n`; whole result materialized. |
| Result container | `QueryResult::columns(&self) -> &[String]`, `rows(&self) -> &[QueryRow]`, `affected_rows`, `explain_lines` (`exec/row.rs:100-117`) | STABLE | `rows: Vec<QueryRow>`; no iterator/cursor. |
| Row access | `QueryRow::values(&self) -> &[Value]` (`exec/row.rs:28`) | STABLE | Owned values; blobs are `Vec<u8>`. |
| Incremental result iteration | — | **MISSING** | — |
| Streaming query cursor | — | **MISSING** | C ABI `ddb_stmt_step` iterates an already materialized `QueryResult` (`c_api.rs:228-238`, `:3568`). |
| Bounded fetching | `LIMIT/OFFSET`; C ABI `ddb_stmt_fetch_row_views(..., max_rows, ...)` (`decentdb.h:397`) | STABLE | Rust has no `fetch(n)`. `OFFSET` is quadratic (ENG-013). |
| Hard result caps | `DbConfig::max_result_rows`, `max_result_bytes`, `max_temp_rows` (`config.rs:228-244`) | STABLE | Caps return a constraint error, not a truncated page. |
| Typed column metadata | `Db::describe_query_contract(&self, sql) -> Result<QueryContract>` (`db.rs:4335`); `QueryContract`/`QueryResultColumnInfo` (`metadata.rs:240-276`) | STABLE | Separate re-parse, not returned with `QueryResult`; types are textual. |
| Prepared reuse | `Db::prepare`, `PreparedStatement` | STABLE | Schema-cookie invalidation. |
| Parameterized execution | `execute_with_params`, `PreparedStatement::execute` | STABLE | — |
| Query cancellation | `execute_cancellable(sql, &CancellationToken)` (`db.rs:2657`) | STABLE | Cooperative checkpoints only. |
| Incremental BLOB retrieval | — | **MISSING** | No blob handle/range read in Rust or C ABI; `Value::Blob(Vec<u8>)` is all-or-nothing. |
| Read-only connection | — | **MISSING** | No `DbConfig` flag, no VFS open mode, no C ABI flag. |
| Snapshot hold | `Db::hold_snapshot() -> Result<u64>`, `release_snapshot(token)`, `read_page_for_snapshot(token, page_id)` (`db.rs:4069-4105`) | STABLE | Opaque reader id; pins WAL retention; raw page access. |
| Named snapshots | `snapshot_create/list/get/delete` (`db.rs:4108-4150`) | STABLE | Blocking checkpoint internally; refuses during an active SQL transaction. |
| Snapshot-scoped SQL | `execute_batch_at_snapshot_lsn(&self, sql, lsn)` (`db.rs:2771`), `..._with_params` (`db.rs:2780`), `execute_batch_at_snapshot` (`db.rs:3015`) | STABLE | Read-only statements only; LSN must be within WAL. |
| EXPLAIN | SQL `EXPLAIN [ANALYZE]`; lines via `QueryResult::explain_lines()` | STABLE | Text lines only, no structured plan. |

### Bounded page fetch (Rust)

```rust
# use decentdb::{Db, Value};
# let db = Db::open_or_create(":memory:", decentdb::DbConfig::default())?;
# db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, payload TEXT)")?;
let stmt = db.prepare("SELECT id, payload FROM t WHERE id > $1 ORDER BY id LIMIT $2")?;
let mut last = 0_i64;
loop {
    let page = stmt.execute(&[Value::Int64(last), Value::Int64(1000)])?;
    if page.rows().is_empty() { break; }
    for row in page.rows() { /* consume */ }
    last = match page.rows().last().and_then(|r| r.values().first()) {
        Some(Value::Int64(v)) => *v,
        _ => break,
    };
}
# Ok::<(), decentdb::DbError>(())
```

**Warning:** with 3.0.0, `ORDER BY id LIMIT 1000` is O(rows × 1000) (ENG-011). Omitting `ORDER BY`
makes the same predicate fast (`IndexRangeScan`, ~0.37 ms/page) but the order is then an implementation
detail, not a SQL guarantee.

### Cancellable query

```rust
# use decentdb::{Db, CancellationToken};
# use std::time::Duration;
# let db = Db::open_or_create(":memory:", decentdb::DbConfig::default())?;
let token = CancellationToken::with_deadline(Duration::from_secs(2));
let result = db.execute_cancellable("SELECT * FROM huge_table", &token);
# let _ = result;
# Ok::<(), decentdb::DbError>(())
```

---

## C. Maintenance and metadata

| Capability | API | Class | Limitations |
|---|---|---|---|
| Index rebuild | `Db::rebuild_index(&self, name)` (`db.rs:3937`), `Db::rebuild_indexes(&self)` (`db.rs:3978`); SQL `ALTER INDEX ... REBUILD` | STABLE | Writer lock; loads affected row sources; no progress/cancel. |
| Index create | SQL `CREATE [UNIQUE] INDEX` (BTREE, trigram, fulltext, spatial, vector) | STABLE | Build is in-memory (ENG-006). |
| Constraint add | SQL `ALTER TABLE ... ADD CONSTRAINT ... CHECK / FOREIGN KEY / UNIQUE` | STABLE | Validates existing rows; UNIQUE is O(n²) (ENG-012). |
| Statistics | SQL `ANALYZE [table]`; planner stats persisted | STABLE | Measured 0.31 s / 1M rows. |
| DB stats | `Db::storage_info() -> StorageInfo` (`db.rs:1905`), `header_info()` (`db.rs:1926`), `Db::read_header_info(path)` (`db.rs:1428`) | STABLE | Point-in-time. |
| Quota usage | `Db::quota_usage()` (`db.rs:1943`) | **[HEAD-ONLY]** | Not in 3.0.0. |
| Schema introspection | `list_tables` (`db.rs:4207`), `describe_table` (`:4239`), `list_indexes` (`:4278`), `list_views` (`:4284`), `list_triggers` (`:4311`), `table_ddl`/`view_ddl` (`:4264/:4297`), `get_schema_snapshot` (`:4322`), `get_tooling_metadata` (`:4328`) | STABLE | `list_tables` computes row counts; first metadata call on a write handle after a large checkpoint can reload row sources (measured 24.8 s at 17.8M rows). |
| Index verification | `Db::verify_index(&self, name) -> IndexVerification` (`db.rs:4350`) | STABLE | Compares entry **counts** only (ENG-019). |
| Integrity check | SQL `PRAGMA integrity_check` / `quick_check` | STABLE | Checks row width/index presence; not page checksums. |
| Doctor | `run_doctor(path, DoctorOptions)` (`doctor.rs:1079`) | STABLE | Path-based; optional index verification; `fix` mutates. |
| EXPLAIN | SQL `EXPLAIN`, `EXPLAIN ANALYZE` | STABLE | Text only. |
| Runtime tracing | `DbConfig::tracing` (`config.rs:470`); read via `sys.slow_queries`, `sys.lock_waits`, `sys.sessions`, `sys.index_usage` | STABLE (SQL) | `RuntimeTracingConfig` type is not re-exported; `tracing_reset` is the only Rust-side method (`db.rs:3039`). |
| WAL/coordination stats | `storage_info()` (`wal_file_size`, `wal_versions`, `active_readers`); SQL `sys.process_coordination` | STABLE | `inspect_storage_state_json` (`db.rs:4163`) is hand-built JSON. |
| Backup / restore / PITR | `backup_create`, `backup_incremental`, `backup_restore`, `verify_backup`, `restore_backup` (`backup.rs`) | **[HEAD-ONLY]** | Not in 3.0.0. |
| Export | `Db::save_as` (`db.rs:1975`), `dump_sql` (`db.rs:4375`), `dump_sql_at_snapshot_lsn` (`db.rs:4381`) | STABLE | Full materialized string for dumps. |

---

## D. C ABI surface (stable, for bindings)

Relevant exports in `include/decentdb.h`:

- Open/prepare/bind/step: `ddb_db_open*` (`:177-192`), `ddb_db_prepare` (`:256`),
  `ddb_stmt_bind_*` (`:267-327`), `ddb_stmt_step` (`:350`), `ddb_stmt_column_count` (`:351`),
  `ddb_stmt_value_copy` (`:384`), `ddb_stmt_row_view` (`:388`).
- Bounded row-views: `ddb_stmt_fetch_row_views` (`:397`), `ddb_stmt_fetch_rows_i64_text_f64` (`:404`).
- Typed batch insert: `ddb_stmt_execute_batch_i64` (`:328`), `..._i64_text_f64` (`:333`),
  `..._typed` (`:341`).
- Transactions: `ddb_db_begin`/`commit`/`rollback`/`in_transaction` (`:471-474`).
- Checkpoint/sync: `ddb_db_checkpoint` (`:470`), plus sync JSON entry points.
- Query contract: `ddb_db_describe_query_json` (`:519`).

The "cursor" is a row index over a fully materialized `QueryResult` (`c_api.rs:228-238`): first
`ddb_stmt_step` runs the entire query. `ddb_stmt_fetch_row_views` caps the number of rows handed to the
caller per call, not the engine's working set.

---

## E. Internal or feature-gated (do not integrate)

- `EngineRuntime::bulk_load_rows` — `pub(crate)` (`exec/bulk_load.rs:10`).
- `EngineRuntime::rebuild_indexes` — `pub(crate)` (`exec/indexes.rs:471`).
- `crate::benchmark` — feature `bench-internals` (`lib.rs:176-178`).
- `crate::testing` — feature `test-internals` (`lib.rs:229-230`).
- `crate::fuzzing` — feature `fuzz-internals` (`lib.rs:249-269`).
- `RuntimeTracingConfig` — field-accessible through `DbConfig::tracing` but the type is not nameable.

## F. Capabilities that do not exist in 3.0.0

1. Streaming/incremental bulk ingestion (an iterator/sender/callback variant).
2. True streaming query cursor in Rust; engine-native result paging or random access.
3. Deferred index construction flag or API.
4. Deferred constraint validation API (only SQL `ALTER TABLE ADD CONSTRAINT`).
5. Progress reporting for ingest/index/constraint operations.
6. Cancellation for bulk load, index build, or DDL.
7. Incremental BLOB read/write handle.
8. Read-only connection mode.
9. Typed batch insertion from Rust (C ABI only).
10. Structured `EXPLAIN` output.
11. Backup/restore/PITR in the released 3.0.0 (HEAD only).
12. External merge sort / disk-spilling sorts (documented but not implemented).

## G. Capability matrix vs the Decent Bench proposal

| Proposed need | 3.0.0 reality |
|---|---|
| Streaming ingest with backpressure | **Missing.** `prepared_batch` is incremental but not bounded. |
| Configurable commit boundaries | **Provided** (`Db::transaction`). |
| Deferred indexes | **Workaround only** (load without indexes, then `CREATE INDEX`). |
| Deferred constraints | **SQL only**, UNIQUE is O(n²). |
| Progress snapshots | **Missing**; application must count rows itself. |
| Cooperative cancel | **Provided for statements**, missing for ingest/DDL. |
| Bounded result fetch | **LIMIT/OFFSET** (slow deep offsets) and C ABI row-views over a materialized result. |
| Typed column metadata | **Provided** via `describe_query_contract` (separate call). |
| Read-only GUI connection | **Missing** as an engine mode; works by convention. |
| Snapshot isolation for readers | **Provided** (WAL snapshots, `hold_snapshot`, as-of LSN). |
| Incremental BLOB retrieval | **Missing**. |
| Atomic import journal | **Provided**: any table row, including a journal row, can commit in the same transaction as the data. |
