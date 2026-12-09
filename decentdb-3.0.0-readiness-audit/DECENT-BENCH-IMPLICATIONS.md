# DECENT-BENCH-IMPLICATIONS — what the rewrite should keep, simplify, remove, or defer

This assessment is derived only from verified 3.0.0 behavior in `FINDINGS.md` and `BENCHMARKS.md`.
It does not create ADRs or propose implementation work beyond identifying engine dependencies.

## 1. Bottom line

The proposed architecture is directionally right — one writer process, read-only GUI reads, a Rust
ingest spine, application-visible progress — but two of its load-bearing assumptions are false for
DecentDB 3.0.0:

1. **Bounded-memory ingestion does not exist.** Peak RSS during a write transaction is ~2× the source
   bytes for wide rows (30.2 GB for a 15 GB source) and ~6.7 KB per row for `bulk_load_rows`.
2. **Ordered result paging does not exist in a usable form.** `ORDER BY … LIMIT k` is O(rows × k)
   (3.28 s for 100 rows at 1M), and deep `OFFSET` is worse (32 s for 100 rows at offset 1,000).

Everything else can be built on existing APIs, with the specific workarounds below.

## 2. Component-by-component assessment

| Proposed component | Classification | Evidence and recommendation |
|---|---|---|
| New `BulkIngest` engine API | **REQUIRES ENGINE CHANGES** (only for bounded memory); otherwise **UNNECESSARY** | `SqlTransaction::prepared_batch` already provides plan-once, row-at-a-time ingestion at 844k rows/s without indexes and 377k rows/s with three indexes. A new API is unnecessary for throughput. It is required only if "arbitrary size in constant RSS" is a hard acceptance gate; today the transaction working set is proportional to the table. |
| Dedicated ingest library | **REQUIRED** | The engine exposes no parser, mapper, progress, cancellation, commit-cadence policy, or journal. The official CLI is bin-only, CSV-only, fully materializing, and not reusable. A `studio-ingest` crate is justified. |
| Dedicated writer process | **REQUIRED** (correctness, not only isolation) | A second concurrent writer fails immediately with `transaction conflict: WAL advanced from 0 to 77157`; it does not queue. The one-writer rule must be enforced by process ownership. Crash isolation and detached execution are additional benefits. |
| Separate read-only GUI connection | **ALREADY PROVIDED BY DECENTDB** (with restrictions) | Cross-process readers work: 0 errors during sustained 1M-row ingestion, p95 0.057 ms, and they see committed data. There is **no read-only open mode**, so "read-only" is a discipline, not an enforcement. Reads are not blocked by ingestion; a schema change briefly blocks them (max 35 ms measured). |
| Deferred index construction | **ALREADY PROVIDED BY DECENTDB** (as a sequence) | Create the table without secondary indexes, load with `prepared_batch`, then `CREATE INDEX`. 1M rows: 0.9 s load + ~2.9 s for three indexes, versus 2.65 s load with indexes present. There is no engine flag and no atomic "indexes valid" marker; `CREATE INDEX` is synchronous and the planner never sees a partial index. |
| Deferred constraint validation | **REQUIRES ENGINE CHANGES for UNIQUE**; **OPTIONAL** for FK/CHECK | FK on 1M rows: 1.56 s. CHECK on 300k: 3.67 s. `ALTER TABLE ADD CONSTRAINT UNIQUE` is O(n²) (32 s at 10k, >60 s at 30k). Use `CREATE UNIQUE INDEX` instead, or validate before load. |
| External durable job journal | **UNNECESSARY for correctness**; **OPTIONAL** for UX/audit | A journal row commits atomically with the data in the same engine transaction (verified: 100k rows + 1 journal row survive SIGKILL together; aborted transaction leaves neither). An external journal file reintroduces the failure window the proposal wanted to eliminate. Keep an external mirror only for cross-database job history or UI display. |
| Application-managed result paging | **REQUIRED** (today) and **REQUIRES ENGINE CHANGES** for ordered paging | There is no Rust cursor. `QueryResult` holds all rows. Keyset paging without `ORDER BY` is fast (0.37 ms/page) but its order is an implementation detail. Ordered paging (`ORDER BY … LIMIT`) is O(rows × k); `OFFSET` is quadratic. The GUI must use bounded `LIMIT` pages and cannot promise ordering at scale until the engine's top-K path is fixed. |
| Application-managed WAL control | **ALREADY PROVIDED BY DECENTDB**; **OPTIONAL** policy layer | `checkpoint_wal`, size thresholds, background checkpoint worker, `StorageInfo::{wal_file_size, active_readers}` exist. The application must still: commit in batches, checkpoint between batches, and keep reader snapshots short. `checkpoint_wal()` returns `Ok` without reclaiming while a reader holds a snapshot (verified 80 MB → 80 MB), so a policy layer is useful for diagnostics and backpressure. |
| Application-level cancellation | **ALREADY PROVIDED for queries**; **REQUIRED at batch boundaries for ingest** | `CancellationToken` + `execute_cancellable` cover queries. `prepared_batch` is an application-controlled loop, so checking a token between rows/batches needs no engine support. `bulk_load_rows`, `CREATE INDEX`, and constraint DDL cannot be cancelled; avoid them in long jobs or accept that cancel waits for completion. |
| Application-managed BLOB handles | **REQUIRES ENGINE CHANGES** | There is no incremental BLOB read/write in Rust or the C ABI. `Value::Blob(Vec<u8>)` is all-or-nothing. Until the engine adds a handle/range API, the application must either keep large binaries out of query result sets (project them separately by row id) or accept full materialization. |
| Arrow conversion layer | **REQUIRED at the application boundary** | The engine returns row-oriented `QueryRow` values. Converting to Arrow batches is application work. Because the engine already materializes the full result, converting a 1M-row result doubles peak memory; convert **page by page** (bounded `LIMIT` fetches) and drop each `QueryResult` before the next page. There is no engine columnar/zero-copy result API. |

## 3. Mandatory requirements for a 3.0.0-based rewrite

1. **Enforce one writer process.** Do not open a second writable handle. Treat the observed
   `transaction conflict` as a correctness failure, not a retryable lock.
2. **Use `prepared_batch` for ingestion.** Do not use `bulk_load_rows` as the primary path. Do not use
   the CLI import path.
3. **Separate load from secondary-index creation.** Create the table without secondary indexes, load,
   then `CREATE INDEX`. This is the supported "deferred index" pattern.
4. **Budget memory at ~2× source bytes (plus index RSS).** A 15 GB import needs ~31 GB RAM on 3.0.0.
   If the host cannot supply that, the import must be split into independent database files/shards, or
   the engine must change (P0 below).
5. **Store import checkpoint metadata as a normal table row, in the same transaction as the rows.**
   Commit `(job_id, committed_rows, phase)` with the data. This eliminates the "rows committed, journal
   not updated" window without an external journal.
6. **Page results with bounded `LIMIT` only.** Never use deep `OFFSET`. Do not rely on `ORDER BY` for
   pages larger than a few rows until ENG-011 is fixed. If stable order is mandatory, validate the
   observed PK-range-scan order and pin the engine version, or wait for the engine fix.
7. **Keep reader snapshots short and monitor WAL.** A GUI tab holding a long transaction can pin the
   WAL and silently prevent checkpoint reclamation. Poll `StorageInfo::{active_readers, wal_file_size}`
   and surface a warning/backpressure state.
8. **Do not use `ALTER TABLE ADD CONSTRAINT UNIQUE` after load.** Use `CREATE UNIQUE INDEX`.
9. **Do not promise incremental BLOB streaming.** No API exists; either fetch blobs by row id in
   separate bounded queries or keep large payloads outside the result path.

## 4. Optional enhancements

- External job-history mirror (for audit/UI across databases) in addition to the in-DB journal row.
- A WAL/reader-pressure policy layer that pauses new batches when `wal_file_size` exceeds a threshold
  or an old reader is detected.
- Arrow batches per page, with an explicit `Value` → Arrow type mapping table and per-page memory cap.
- A "database-ready" verification step combining `PRAGMA integrity_check`, count checks,
  `verify_index` (counts only, so add a sampled key check), and a reopen test.
- Same-process reader pool for small queries, while the writer stays in the worker process.

## 5. What to remove or reconsider from the proposal

| Proposal item | Reconsideration |
|---|---|
| "Import a source of arbitrary size in constant RSS" | Not achievable on 3.0.0. Restate as "bounded per batch" only if the engine gains a spilling/paged write path. |
| `BulkLoadOptions.batch_size` as a tuning lever | It is a no-op; the only real batch is the caller's slice. Remove it from the design assumptions. |
| `--disableIndexes` / deferred-index flag | No-op. Replace with explicit schema sequencing. |
| External journal as the source of truth | Unnecessary; use an in-DB journal row. Keep an external copy only as a mirror. |
| Cursor-based result streaming | Not available. Do not design an API around a Rust cursor until one exists. |
| "Worker owns the writer, GUI is read-only" | Correct, but the read-only property is not enforced by the engine; enforce it by not exposing write methods in the GUI's DB wrapper. |
| Arrow IPC as the default data plane for all results | Acceptable for bounded pages; converting full materialized results doubles memory. Make batch size explicit and measured. |
| Parallel index build as a near-term fix | Not the bottleneck. Fix O(n·k) top-K, O(n²) unique validation, and quadratic bulk-load rebuilds first. |

## 6. Engine work implied by this assessment (prioritized)

These are findings for review, not implementation requests.

- **P0 — Bounded-memory write path.** A streaming/spilling row source for write transactions, or an
  ingest API with engine-owned backpressure. Evidence: 30.2 GB peak for 15 GB source; OOM under
  `ulimit -v` at 1 GB for an 805 MB dataset.
- **P0 — Fix ordered top-K.** Replace `push_bounded_projection_ordered_query_row`'s O(k) rescan per
  input row with a heap (`O(n log k)`) or full sort + truncate, and avoid per-comparison coercion.
  Evidence: 3.28 s for `ORDER BY score LIMIT 100` at 1M; at 100k, 333 ms for top-100 vs 154 ms for a
  full sort; 46.8% of cycles in `coerce_comparison_pair`.
- **P1 — Deferred UNIQUE validation.** Build the index first or use a hash set during validation.
  Evidence: 32 s at 10k rows, >60 s at 30k, quadratic.
- **P1 — Streaming/ordered result cursor (Rust and C ABI).** The C ABI "cursor" materializes first.
  Evidence: 368 MB peak for a 1M-row `SELECT *`; first row is available only after full execution.
- **P1 — Make `checkpoint_wal` report "not reclaimed"** when readers pin the WAL. Evidence: `Ok` in
  0.028 ms, WAL unchanged at 80 MB.
- **P2 — Read-only open mode.** Prevent accidental writes from the GUI process.
- **P2 — Incremental BLOB handle.**
- **P2 — Correct `bulk_load_rows` (or deprecate it):** stream rows, honor `disable_indexes`, avoid the
  per-row catalog clone, don't load all tables, and don't rebuild indexes per call.
- **P3 — Parallel index/constraint builds** after the algorithmic fixes; the measurements do not show
  parallelization as the primary limiter.

## 7. Recommended integration shape for the rewrite

```
UI (read handle, bounded LIMIT pages, no writes)
        │  snapshot reads, p95 sub-ms today
        ▼
Worker process (single writer)
  ├── parser: streaming, bounded (own crate; do not reuse CLI)
  ├── mapper: typed Value rows, page-sized
  ├── ingest: prepared_batch inside explicit transactions
  │     commit every N rows; checkpoint when no reader pins WAL
  ├── journal: _import_journal row in each data transaction
  ├── indexes: created after load with CREATE INDEX
  └── verify: integrity_check + count + reopen + sampled index check
```

This shape uses only public 3.0.0 APIs and the verified fast paths. It does **not** meet the
proposal's constant-RSS or ordered-grid requirements; those need the P0 engine work above.
