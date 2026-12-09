# FINDINGS — DecentDB 3.0.0 historical issue validation

Audit target: DecentDB **3.0.0** (tag `v3.0.0`, commit `8290ddb`), checked-out HEAD `5d7db4c` (`v3.0.0-10-g5d7db4c-dirty`).
All source line numbers refer to the audited working tree unless stated otherwise.

> **Release distinction.** The released 3.0.0 tag is `8290ddb`. HEAD is ten commits past it and the
> working tree is dirty. Backup/PITR, quota/resource governance, JSONB, vector search, TDE v2 and
> `rekey` exist **only after the tag** (`git cat-file -e v3.0.0:crates/decentdb/src/backup.rs`
> fails; `quota.rs` is absent at the tag). No capability in this document is attributed to 3.0.0
> unless it exists at `8290ddb`. The ingestion, index, and ordered-scan hot paths investigated here
> are byte-identical or functionally identical between the tag and HEAD (see §0).

## 0. Release delta relevant to the historical findings

| Path | v2.18.0 → v3.0.0 | v3.0.0 → HEAD |
|---|---|---|
| `crates/decentdb/src/exec/bulk_load.rs` | **no diff** (identical file) | no diff |
| `crates/decentdb/src/exec/indexes.rs` | changed for index features; in-memory build retained | no diff |
| `crates/decentdb/src/exec/ddl.rs` | changed for DDL features; staged-row clone retained | 1 line (`"vector"` access method) |
| `crates/decentdb/src/exec/constraints.rs` | refactors; unique fallback retained | no diff |
| `crates/decentdb-cli/src/commands/mod.rs` | changed for CLI features; `parse_csv_file` still materializes | uncommitted `rekey` additions only |
| `crates/decentdb/src/exec/simple_queries.rs` | ordered row-id projection present | unrelated additions |

`git diff v2.18.0 v3.0.0 -- crates/decentdb/src/exec/bulk_load.rs` is empty. The 3.0.0 changelog frames
the release as a toolchain/benchmark-integrity release, not a storage/index performance release
(`docs/about/changelog.md:55-60`). The historical findings were therefore **not addressed by the
3.0.0 release**; they are inherited from v2.18.x. The earlier assessment's belief that 3.0.0
corrected them is not supported by the source.

The genuinely useful ingestion primitive, `SqlTransaction::prepared_batch`, is not new either: it is
present in v2.18.0 (`git show v2.18.0:crates/decentdb/src/db.rs | grep prepared_batch`) and was
introduced around v2.14 (`c9ec45a`, 2026-06-18). Paged row storage/deferred materialization date to
v2.10 (`eb4bf84`, `5ada797`).

### Design documents vs implementation

| Document | Claim | Implementation reality |
|---|---|---|
| ADR 0017 / 0027 (bulk load) | Batched iterator load, deferred durability, `disableIndexes` rebuilds at the end, external sorting may be needed for larger-than-memory loads | The public API takes a slice; `batch_size`/`sync_interval`/`disable_indexes` are inert; indexes rebuild after every call. No streaming or external sort. |
| ADR 0019 (WAL retention for readers) | Never truncate frames needed by an active reader; a long reader can grow the WAL until disk exhaustion | Implemented: checkpoint early-returns and only warns (`wal/checkpoint.rs:68-88`). |
| ADR 0022 (external merge sort) | K-way external merge sort with spilling | Not implemented; sorts are in-memory `Vec::sort_by` with an optional row cap (`exec/runtime_eval.rs:198-240`). The user guide still advertises spilling. |
| ADR 0037 (group commit) | Deferred post-1.0; full fsync default | Superseded by ADR 0135 (`WalSyncMode::AsyncCommit`) and the write queue; `Full` remains the default. |
| ADR 0137 / 0058 (size-based checkpoint + background worker) | Periodic checkpoint triggers, skipped while readers exist | Implemented and default-on (`config.rs:262-317`). |
| ADR 0143 / 0145 (deferred materialization, paged row source) | Avoid whole-table decode on open; paged row source | Implemented and default-on (`config.rs:328-365`), but write/index/DDL paths still materialize (ENG-010). |
| ADR 0219 (`ORDER BY NULLS`) | PostgreSQL-compatible NULL placement | Implemented; not relevant to the complexity finding. |

The ADR set therefore describes several capabilities (streaming batch load, external sort) that the
3.0.0 code does not implement. The audit treats the code, not the ADRs, as authoritative.

---

## ENG-001 — `bulk_load_rows(&[Vec<Value>])` requires the entire dataset in memory

**Status: NOT FIXED.**

**Evidence**

- Public signature: `Db::bulk_load_rows(&self, table_name: &str, columns: &[&str], rows: &[Vec<Value>], options: BulkLoadOptions) -> Result<u64>` — `crates/decentdb/src/db.rs:3876-3881`.
- Internal implementation consumes a slice and iterates it row by row: `crates/decentdb/src/exec/bulk_load.rs:10-17`, `:32-70`.
- There is no iterator, `Read`, channel, callback, or sender variant in the public API (`crates/decentdb/src/lib.rs:296` re-exports only `BulkLoadOptions`; `grep -R "bulk_load" crates/decentdb/src/lib.rs crates/decentdb/src/db.rs` shows one public method).
- The deferred-materialization branch additionally loads **all** runtime row sources before the load (`crates/decentdb/src/db.rs:3894-3900`), so the working set includes every table, not just the target.

**Test coverage.** `crates/decentdb/src/exec/bulk_load_tests.rs` covers row/column mapping, triggers,
invalid options, and the deferred flag, but never a slice larger than a small fixture. No test
asserts bounded memory.

**Runtime verification** (1M narrow rows, 4 MiB cache, `Full` sync, no indexes):

| Strategy | Input shape | Wall | Peak RSS | RSS / row |
|---|---|---:|---:|---:|
| `bulk_load_single` | one 1M-row `Vec` | 6.15 s | **6,653 MB** | **~6.7 KB** |
| `bulk_load_single` | one 500k-row `Vec` | 3.01 s | 3,336 MB | ~6.7 KB |
| `bulk_load_single` | one 250k-row `Vec` | 1.61 s | 1,678 MB | ~6.7 KB |
| `bulk_load` | 100k-row slices ×10 | 5.27 s | 779 MB | ~0.8 KB per row *per call* |
| `prepared_batch` | one transaction, row-at-a-time | 1.19 s | 177 MB | ~0.18 KB |

The 6.7 KB/row figure is the measured peak for the public bulk-load path and scales linearly with the
single-call slice length. A 15 GB dataset (~17.8M wide rows) passed as one slice would require on the
order of 100 GB at this rate; the API is unusable for the proposed workload.

**Remaining limitation.** The caller must materialize the whole dataset (or chunk it manually, which
triggers ENG-002). Peak memory is linear in the slice, not the batch size.

**Decent Bench impact.** Must not use `bulk_load_rows` as the primary ingest API. The measurement also
invalidates the historical proposal's premise that chunks of 256 rows are the problem: chunking with
`bulk_load_rows` is slow (ENG-002), and single-call bulk load is memory-prohibitive.

---

## ENG-002 — `bulk_load_rows()` rebuilds all indexes at the end of every invocation

**Status: NOT FIXED.**

**Evidence**

- Unconditional `self.rebuild_indexes(page_size)?;` at the end of every call: `crates/decentdb/src/exec/bulk_load.rs:71`.
- `rebuild_indexes` clones the catalog index list and rebuilds every index into a new `BTreeMap<String, Arc<RuntimeIndex>>`: `crates/decentdb/src/exec/indexes.rs:471-486`.
- `BulkLoadOptions.batch_size` is only validated non-zero (`crates/decentdb/src/exec/bulk_load.rs:18-21`); it never chunks anything, so "batch size" is a caller-side chunk count that multiplies the rebuild cost.
- The primary-key runtime index (`pk_<table>_<pk>`) is included in `catalog.indexes`, so every call rebuilds at least the PK index even when the application created no secondary indexes.

**Runtime verification** (100k narrow rows, indexes pre-created, `Full` sync):

| Bulk-load call size | Calls | Ingest time | Throughput |
|---:|---:|---:|---:|
| 256 rows | 391 | **42.0 s** | 2.4k rows/s |
| 1,000 | 100 | 10.8 s | 9.1k rows/s |
| 10,000 | 10 | 1.69 s (median of 3) | 52k rows/s |
| 50,000 | 2 | not measured with indexes pre-created | — |
| 100,000 | 1 | not measured with indexes pre-created | — |

The same data loaded row-at-a-time with `prepared_batch` (indexes maintained incrementally) takes
**0.27 s** at 100k rows. Bulk-load chunking is strictly worse: it is quadratic in the number of calls
and pays the index rebuild each time.

At 1M rows with three indexes, 100 × 10k bulk-load calls took **118 s** (10 × 100k calls took
16.6 s) versus **2.65 s** for `prepared_batch`. The cost is dominated by rebuilding all three indexes
on every call.

**Test coverage.** `bulk_load_tests.rs` checks that a load updates indexes, but there is no test that
counts rebuilds or asserts that two successive calls are not quadratic.

**Remaining limitation.** No batched variant that defers index maintenance across calls.

**Decent Bench impact.** A batched import built on `bulk_load_rows` will be quadratic. Use
`prepared_batch` or load-then-`CREATE INDEX`.

---

## ENG-003 — `BulkLoadOptions.disable_indexes` is accepted but not honored

**Status: NOT FIXED.**

**Evidence**

- Field declared: `crates/decentdb/src/exec/mod.rs:1818-1832`.
- `grep -R "disable_indexes" crates/decentdb/src crates/decentdb-cli/src` returns only the declaration,
  the default, test literals, and the CLI plumbing. It is never read by `exec/bulk_load.rs`.
- Indexes are unconditionally rebuilt at `crates/decentdb/src/exec/bulk_load.rs:71`.
- The user guide advertises the opposite: `docs/user-guide/performance.md:371-373` says
  `--disableIndexes` "skips index updates during load. Rebuild indexes after the import."
- `batch_size` and `sync_interval` are also only zero-checked (`crates/decentdb/src/exec/bulk_load.rs:18-21`); neither drives chunking or intermediate syncs.

**Runtime verification** (100k rows, index pre-created, `bulk_load`, batch 10,000):

| Option | Ingest time |
|---|---:|
| default | 1.58 s |
| `--disable_indexes` | 1.58 s |

Identical within noise. The CLI comparison is the same: `decentdb bulk-load --disableIndexes` 0.46 s
vs 0.46 s without, both on a table with a unique index.

**Test coverage.** `bulk_load_tests.rs:228-285` constructs options with `disable_indexes: false` only.

**Remaining limitation.** There is no working "load without index maintenance" switch.

**Decent Bench impact.** `--disableIndexes` must not be used as a performance lever; deferred index
construction must be implemented as "create the table without indexes, load, then `CREATE INDEX`".

---

## ENG-004 — the bulk-load row loop repeatedly clones catalog metadata

**Status: NOT FIXED.**

**Evidence**

- Per row: `self.catalog.tables.get(table_name).cloned()` at `crates/decentdb/src/exec/bulk_load.rs:34-39`.
- The cloned `staged_table` is only used to advance `next_row_id`; it is written back at `:47-51`.
- `source_row.clone()` at `:44` clones the entire incoming row before `build_insert_row_values`.

**Runtime verification.** The 1M no-index bulk-load profile is dominated by row decode/UTF-8
validation (25%) and index rebuild (3.2%) rather than catalog cloning. Even in a single call,
`bulk_load` takes 5.0 s of ingest for 1M rows versus 0.91 s for `prepared_batch` (~5.5×); with
10k-row calls it takes 19.3 s (~21×) because each call rebuilds the PK index. The per-row catalog
clone is on that path.

**Test coverage.** None specific.

**Remaining limitation.** Still a per-row catalog `TableSchema` clone (columns, constraints, indexes).

**Decent Bench impact.** Avoid the bulk-load path; `prepared_batch` resolves the insert plan once.

---

## ENG-005 — `validate_existing_rows_with_staged_table` clones resident rows

**Status: NOT FIXED.**

**Evidence**

- `crates/decentdb/src/exec/ddl.rs:1608-1636`.
- It inserts the staged table schema, then does
  `runtime.tables.get(table_name)...resident_data().rows.clone()` at `:1617-1623`, then validates the
  cloned `Vec<StoredRow>` row by row (`:1624-1626`).
- `resident_data()` is only valid for the `Resident` row-source variant; `Paged` hits
  `unreachable!("paged row sources are not resident table data")` (`crates/decentdb/src/exec/table_data.rs:710-716`).
  The DDL path therefore materializes the table before this call, defeating deferred materialization.
- The clone is a deep clone: `StoredRow` contains `Vec<Value>`.

**Runtime verification.** Deferred FK validation on 1M child rows: 1.56 s, peak RSS 266 MB (the table
itself is ~30 MB of payload). The peak is consistent with a resident row vector plus a second cloned
copy and validation state. Deferred `CHECK` validation on 300k rows took 3.67 s.

**Test coverage.** `crates/decentdb/src/exec/ddl.rs` tests cover constraint addition semantics; no
test asserts that validation streams without cloning.

**Remaining limitation.** Validation is O(rows) in memory and time, with a full clone.

**Decent Bench impact.** Adding constraints after a large import doubles memory; do it before load or
accept the spike.

---

## ENG-006 — `build_runtime_index` builds complete in-memory structures

**Status: NOT FIXED.**

**Evidence**

- `build_runtime_index` constructs `UniqueInt64Keys`, `BTreeMap<[u8;16], i64>`, `BTreeSet`, trigram
  postings and covering payloads from `source.rows()`: `crates/decentdb/src/exec/indexes.rs:5-120`
  (the function extends to ~line 300; the in-memory collections are the core).
- `rebuild_indexes` swaps the whole `BTreeMap<String, Arc<RuntimeIndex>>` in at `crates/decentdb/src/exec/indexes.rs:471-486`.
- There is no external-sort, spill, on-disk index-build path, or temporary-file use in
  `crates/decentdb/src/exec` (`grep` for `external_sort`/`spill` finds only key-encoding spill, not
  index build).

**Runtime verification** (1M narrow rows, 4 MiB cache):

| Index | Build time | Peak RSS | RSS retained after build |
|---|---:|---:|---:|
| unique B-tree | 0.93 s | 181 MB | 107 MB |
| non-unique B-tree | 0.94 s | 145 MB | 71 MB |
| composite B-tree | 1.05 s | 153 MB | 79 MB |
| trigram | 2.52 s | 269 MB | 198 MB |
| ANALYZE stats | 0.31 s | 86 MB | 88 MB |

The retained RSS is roughly 70–200 MB per 1M rows per index. Three secondary indexes on 1M rows drove
ingest peak RSS from 177 MB (no indexes) to 428 MB. At 100M rows the same indexes would need roughly
7–20 GB resident, independent of cache size.

**Test coverage.** Index correctness tests exist; no memory-bound test.

**Remaining limitation.** Index size and build memory are bounded by RAM; cold opens/rebuilds must
reconstruct them.

**Decent Bench impact.** Index-heavy imports scale memory with `rows × indexes`. Index count must be
treated as a first-class memory budget input.

---

## ENG-007 — index construction and constraint validation are single-threaded

**Status: NOT FIXED.**

**Evidence**

- No `rayon`, `par_iter`, or worker pool in `crates/decentdb/src/exec` (`grep -R "rayon\|par_iter"` is empty).
- The only `std::thread` uses in the engine are the WAL group-commit/sync path
  (`crates/decentdb/src/wal/mod.rs:1331`) and the bootstrap file sync (`crates/decentdb/src/db.rs:1583`),
  plus the background checkpoint worker.
- `rebuild_indexes` is a sequential `for index in indexes` loop (`crates/decentdb/src/exec/indexes.rs:474-479`).
- `validate_existing_rows_with_staged_table` is a sequential `try_for_each` (`crates/decentdb/src/exec/ddl.rs:1624-1626`).

**Runtime verification.** 1M-row index builds consume ~100% of one core (CPU% ~99 in the harness
process) and their wall time equals user+sys time. No worker threads are created during build.

**Test coverage.** None for parallelism.

**Remaining limitation.** Build time is one core regardless of host width.

**Decent Bench impact.** Parallelism is **not** the primary fix: the dominant verified problems are
algorithmic (O(n·k) top-K, O(n²) unique validation, quadratic bulk-load rebuilds). Parallel index build
would help after those are fixed, not instead of fixing them.

---

## ENG-008 — the official CLI `parse_csv_file` path materializes the entire CSV

**Status: NOT FIXED.**

**Evidence**

- `fn parse_csv_file(path: &Path) -> Result<(Vec<String>, Vec<Vec<Value>>)>` does
  `fs::read_to_string(path)` (`crates/decentdb-cli/src/commands/mod.rs:6976-6991`) and
  `.collect::<Vec<Vec<Value>>>()` (`:6989`).
- Both `run_import` (`:2515`) and `run_bulk_load` (`:2544`) call it before touching the engine.
- `import`/`bulk-load` accept **CSV only**; `run_import` hard-rejects JSON (`:2511-2512`).
- The parser is line-oriented and does not support quoted multi-line fields, BOMs, or configurable
  delimiters; every field is `.trim()`ed, so spaces inside quoted fields are lost.

**Runtime verification** (official CLI, `bulk-load`, 4 MiB cache, `Full` sync):

| Rows | CSV size | Wall | Max RSS |
|---:|---:|---:|---:|
| 100,000 | 4.3 MB | 0.33 s | 59 MB |
| 1,000,000 | 44 MB | 3.19 s | 415 MB |
| 5,000,000 | 227 MB | 16.52 s | **2,014 MB** |

Memory is ~9× the CSV size, confirming full materialization.

**Test coverage.** CLI tests cover command dispatch and some import behavior, not streaming/memory.

**Remaining limitation.** No streaming parser or streaming load; no reuse as a library (the CLI is
bin-only, `publish = false`).

**Decent Bench impact.** Do not reuse the CLI import path for large files. A Rust ingest library must
own parsing.

---

## ENG-009 — efficient streaming bulk ingestion requires a new engine-level API

**Status: SUPERSEDED.**

**Evidence**

- The engine now exposes an incremental, plan-once insertion API:
  - `Db::transaction() -> SqlTransaction` (`crates/decentdb/src/db.rs:1475`).
  - `SqlTransaction::prepare()` (`db.rs:803`) and `execute_prepared*` (`db.rs:764/778`).
  - `SqlTransaction::prepared_batch(&mut self, prepared: &PreparedStatement, param_count: usize) -> PreparedStatementBatch` (`db.rs:852`).
  - `PreparedStatementBatch::execute_mut(&mut self, params: &mut [Value]) -> Result<u64>` (`db.rs:908-958`).
- The batch handle resolves a `PreparedSimpleInsert` plan once, reuses candidate/encoded buffers, caches
  `next_row_id`, and applies index updates incrementally. The caller supplies one row per call; no
  `Vec<Vec<Value>>` is required.

**Runtime verification** (narrow, no secondary indexes, one transaction):

| Rows | prepared_batch | txn_handle (prepare once, execute per row) | txn_sql (execute_with_params per row) |
|---:|---:|---:|---:|
| 10k | 248k rows/s | — | — |
| 100k | **710k rows/s** | 552k rows/s | 86k rows/s |
| 1M | **844k rows/s** | 711k rows/s | — |

With three secondary indexes, `prepared_batch` still achieved 377k rows/s at 1M rows.

**Remaining limitation.** "Streaming" here means **incremental API calls**, not bounded engine memory.
The row source and indexes still grow with the transaction's rows; peak RSS was 177 MB at 1M narrow
rows and 1.7 GB at 1M wide rows. There is no engine-level backpressure, progress, or cancellation on
this path. A new API is **not** required to avoid `bulk_load_rows`; it *is* required if "constant RSS
for arbitrary input" is a hard requirement (see ENG-016).

**Test coverage.** `crates/decentdb/src/exec/dml_more_tests.rs` covers prepared-batch buffer reuse;
`db/tests/part01.rs` covers ordered prepared projections. No memory test.

**Decent Bench impact.** Use `prepared_batch`; do not design a new bulk API merely for throughput.

---

## ENG-010 — index and constraint paths defeat paged storage and deferred materialization

**Status: PARTIALLY FIXED.**

**Evidence**

- Paged row storage and deferred materialization now exist and are on by default:
  `DbConfig::paged_row_storage = true`, `defer_table_materialization = true`
  (`crates/decentdb/src/config.rs:592-620`), implemented in
  `crates/decentdb/src/exec/table_data.rs:590-780` and `crates/decentdb/src/exec/manifest.rs`.
- Read-only statements can load only their target tables (`ensure_tables_loaded_for_statement_at_snapshot`,
  `crates/decentdb/src/db.rs:5186-5198`).
- **But** the write paths still materialize:
  - `bulk_load_rows` with deferred materialization calls `load_all_runtime_row_sources_at_snapshot`
    (`db.rs:3894-3900`) — every table.
  - `rebuild_index`/`rebuild_indexes` load the affected/all deferred row sources (`db.rs:3954-3968`,
    `:3994-4008`).
  - `refresh_and_ensure_all_tables_loaded` is used on the non-deferred path (`db.rs:3920`, `:4008`).
  - `validate_existing_rows_with_staged_table` clones resident rows after materialization (ENG-005).
  - `build_runtime_index` iterates the full row source (ENG-006).
- Consequence: after a checkpoint, the first metadata/write call on the same handle can reload the
  whole table. Measured: `list_indexes()` on the handle that had just loaded 17.8M wide rows took
  24.8 s and was preceded by a full row-source reconstruction; a fresh process listed the same catalog
  in <0.01 s.

**Runtime verification.** Lifecycle at 1M wide rows: peak during load 1,715 MB, after commit 73 MB,
after checkpoint 59 MB, after reopen 40 MB. The paged/deferred machinery does bound **steady state**,
but not the peak of a write, index build, or constraint validation.

**Test coverage.** Paged/deferred behavior is covered by the paged-table and deferred-materialization
tests; no test asserts "no full materialization during DDL/index build".

**Remaining limitation.** Deferred materialization is a read-path optimization, not a write-path bound.

**Decent Bench impact.** The worker cannot assume that a write, index build, or constraint addition
keeps memory at the batch size. It must budget for table-sized working sets.

---

# Additional material findings

## ENG-011 — ordered scans and `ORDER BY … LIMIT k` are O(rows × k) (P0)

**Status: NEW / NOT FIXED (no known tracking issue).**

**Evidence**

- `ORDER BY` with a bound pushes each candidate into a fixed-size buffer and, once full, scans the
  entire buffer to find the current worst row for **every subsequent input row**:
  `crates/decentdb/src/exec/mod.rs:10665-10697` (`push_bounded_projection_ordered_query_row`).
  That is O(k) per input row → O(n·k) per query.
- Each comparison runs through `compare_query_rows_by_projection_order` →
  `compare_values_with_runtime_collation` → `coerce_comparison_pair`, which are expensive.
- `ORDER BY id` (the primary key) is planned as `OrderedRowIdScan` / `IndexOrderScan`
  (`crates/decentdb/src/planner/mod.rs:1740`, `:2234`) but still accumulates through the same bounded
  push path; the plan does not eliminate the top-K scan.
- Full sorting without `LIMIT` uses `sort_dataset_by_projection_order` (O(n log n)) —
  `crates/decentdb/src/exec/runtime_eval.rs:198-240`.

**Runtime verification** (1M narrow rows, no secondary indexes, warm cache):

| Query | Rows returned | p50 | Peak RSS |
|---|---:|---:|---:|
| `SELECT * FROM events` | 1,000,000 | 0.67 s | 368 MB |
| `SELECT * FROM events ORDER BY id LIMIT 10` | 10 | ~0.3 s (query only) | — |
| `SELECT * FROM events ORDER BY id LIMIT 100` | 100 | 3.28 s | 142 MB |
| `SELECT * FROM events ORDER BY score LIMIT 100` | 100 | 3.28 s | 142 MB |
| `SELECT * FROM events ORDER BY score` (no LIMIT) | 1,000,000 | not run at 1M; 154 ms at 100k | 42 MB at 100k |
| `SELECT * FROM events WHERE id > $1 LIMIT 100` (keyset, no ORDER BY) | 100 | **0.37 ms** | 11 MB |

At 100k rows `ORDER BY id LIMIT 100` was 333 ms; `ORDER BY id LIMIT 1000` was 2.85 s; the full sort of
100k rows was **154 ms** — returning fewer rows is 2× slower than returning all of them.

Perf profile of `ORDER BY id LIMIT 1000` at 100k rows: 46.8% `coerce_comparison_pair`, 18.2%
`compare_values_with_runtime_collation`, 14.6% `compare_query_rows_by_projection_order`, 8.4%
`push_bounded_projection_ordered_query_row`.

**Test coverage.** Ordered-query correctness tests exist; no performance/complexity guard. A
`sql_crm_perf_regression_tests.rs` exists but does not cover ordered top-K complexity.

**Remaining limitation.** Any grid page that orders by a column and fetches more than a handful of rows
is unusable at scale. `OFFSET` compounds it (ENG-013).

**Decent Bench impact.** **P0.** The results grid cannot be built on `ORDER BY … LIMIT/OFFSET` against
3.0.0 for large tables. Until fixed, the only fast path is an unordered/limited PK range scan, which
does not provide a contractual order.

## ENG-012 — deferred `UNIQUE` constraint validation is O(n²) (P1)

**Status: NEW / NOT FIXED.**

**Evidence**

- `ALTER TABLE … ADD CONSTRAINT … UNIQUE` inserts the staged table and calls
  `validate_existing_rows_with_staged_table` (`crates/decentdb/src/exec/ddl.rs:1198-1200`), which
  validates every row (`:1617-1626`).
- For each row, `validate_row_inner` checks unique indexes (`crates/decentdb/src/exec/constraints.rs:119-170`).
- `unique_index_row_ids` returns `None` when the index is not `fresh` or has no runtime index
  (`constraints.rs:548-566`). A newly added constraint's index is not built yet, so validation falls
  back to scanning the entire row source for each row (`constraints.rs:140-168`) → O(n²).

**Runtime verification** (deferred `ADD CONSTRAINT … UNIQUE`, 3 reps):

| Rows | Build/validate time |
|---:|---:|
| 2,000 | 1.30 s |
| 5,000 | 8.24 s |
| 10,000 | 32.2 s |
| 30,000 | > 60 s (timed out) |
| 300,000 | > 300 s (timed out) |

Doubling rows quadrupled time. For comparison, `CREATE UNIQUE INDEX` on 1M rows took 0.93 s (it builds
the index once and detects duplicates during the build). Deferred FK validation on 1M rows took 1.56 s;
deferred CHECK on 300k took 3.67 s.

**Test coverage.** Semantics are tested; no complexity test for large deferred unique validation.

**Remaining limitation.** Deferred unique constraints are not usable at scale. `CREATE UNIQUE INDEX`
is the practical alternative, but it is index DDL rather than a named table constraint.

**Decent Bench impact.** Do not use `ALTER TABLE ADD CONSTRAINT UNIQUE` after ingestion. Create the
unique index before load (incremental maintenance) or after load with `CREATE UNIQUE INDEX`.

## ENG-013 — result sets are fully materialized, including the C ABI "cursor" (P1)

**Status: NEW / NOT FIXED.**

**Evidence**

- `QueryResult` owns `rows: Vec<QueryRow>` and only exposes `columns()`/`rows()`/`affected_rows()`
  (`crates/decentdb/src/exec/row.rs:34-117`). There is no iterator, `next()`, cursor, or fetch API.
- `dc_api`'s `StmtHandle` stores `result: Option<QueryResult>` and `ddb_stmt_step` advances an index
  into `result.rows()` after `execute_stmt_if_needed` runs the whole query
  (`crates/decentdb/src/c_api.rs:228-238`, `:3568-3590`). `ddb_stmt_fetch_row_views(..., max_rows, ...)`
  is bounded fetching **from an already materialized result** (`c_api.rs:3826`).
- `max_result_rows` / `max_result_bytes` are hard caps that return a constraint error, not paging
  controls (`crates/decentdb/src/config.rs:234-244`).

**Runtime verification** (1M rows): `SELECT *` returned 1M rows in 0.67 s with 368 MB peak RSS; a
1M-row result necessarily lives in memory before the first row is visible. Deep `OFFSET` pagination
(100 rows/page) was p50 6.26 s and max 31.96 s at 1M rows; keyset without `ORDER BY` was 0.37 ms/page.

**Test coverage.** Result-budget tests (`tests/result_budget_tests.rs`) cover the caps. No cursor tests.

**Remaining limitation.** No engine-native streaming or random-access paging. `LIMIT/OFFSET` is the
only random access and is quadratic in offset; keyset works but only without `ORDER BY` (ENG-011).

**Decent Bench impact.** **P1.** The GUI must page with `LIMIT` and must not rely on `OFFSET` beyond
shallow pages. A true streaming result API (or a bounded cursor) is required for "millions of rows
without retaining them".

## ENG-014 — no read-only connection mode (P2)

**Status: NEW / NOT FIXED.**

**Evidence**

- `DbConfig` has no `read_only` field (`crates/decentdb/src/config.rs:169-459`); `OpenMode` is
  `CreateNew | OpenExisting | OpenOrCreate` (`crates/decentdb/src/vfs/mod.rs:43-47`); the C ABI open
  options list has no read-only flag (`include/decentdb.h:178-188`).
- Read-only is a per-statement classification (`statement_is_read_only`), not a connection mode.

**Runtime verification.** A second process can open the database read/write while a writer is active
and executes reads successfully; but nothing prevents it from writing. Simultaneous writers fail with
`transaction conflict: WAL advanced from 0 to 77157` (see BENCHMARKS §8), which is the only practical
guard.

**Test coverage.** None for a read-only mode.

**Remaining limitation.** The GUI process can accidentally write; one-writer safety depends on
application discipline or a separate writer process.

**Decent Bench impact.** The dedicated writer process remains required for correctness, not just crash
isolation. A real read-only open flag would be a useful P2 hardening.

## ENG-015 — checkpoints silently no-op under active readers; WAL grows to dataset size (P1)

**Status: NEW / NOT FIXED.**

**Evidence**

- Checkpoint returns early without copy-back/truncation when any local/process reader or held snapshot
  exists; it only records warnings (`crates/decentdb/src/wal/checkpoint.rs:68-88`).
- ADR 0019 documents that a long reader can grow the WAL until disk exhaustion
  (`design/adr/0019-wal-retention-for-active-readers.md:21-37`).
- Auto-checkpoint triggers are skipped while readers exist (`crates/decentdb/src/config.rs:253-258`).

**Runtime verification.** With a 1M-row writer and a reader holding a snapshot for 15 s:
WAL grew from 32 B to **80 MB**; `checkpoint_wal()` while the reader held returned `Ok` in **0.028 ms**
but the WAL remained 80 MB; after the reader released, the same checkpoint truncated to 32 B in 89 ms.
For the 15 GB import, WAL peaked at **14.70 GB** (the full dataset) because a single transaction does
not checkpoint mid-flight.

**Test coverage.** Checkpoint/reader tests exist; no test asserts that `checkpoint_wal` reports
"did not reclaim" to the caller.

**Remaining limitation.** Checkpoint success is not a reclamation guarantee. Applications must track
`StorageInfo::active_readers`, bound snapshot lifetime, and budget 2× dataset disk during import.

**Decent Bench impact.** The worker must commit in bounded batches, checkpoint between batches when no
reader holds a snapshot, and monitor WAL size; a GUI reader holding a long transaction can pin the WAL.

## ENG-016 — ingest memory scales with total dataset size (P0)

**Status: NEW / NOT FIXED.**

**Evidence / measurements** (default `DbConfig`, `Full` sync, one transaction, prepared inserts):

| Dataset | Rows | Source | Peak RSS | Peak / source |
|---|---:|---:|---:|---:|
| narrow | 100k | 6.6 MB | 35 MB | 5.3× |
| narrow | 1M | 66 MB | 177 MB | 2.7× |
| wide (700 B body + 64 B blob) | 100k | 80.5 MB | 189 MB | 2.3× |
| wide | 1M | 805 MB | 1,715 MB | 2.1× |
| wide | 3.5M | 2.95 GB | 5,960 MB | 2.0× |
| wide | 17.8M | 15.0 GB | **30,242 MB** | 2.0× |

Lifecycle: after commit the row sources are released — 1M wide dropped from 1,715 MB peak to 73 MB
after commit, 59 MB after checkpoint, 40 MB after reopen. So the **steady state is bounded**, but the
**transaction working set is proportional to the table** (it is re-materialized on each write
transaction; batching commits therefore does not bound it).

Constrained-memory probes:
- 1M wide (805 MB source) under a 1 GB address-space limit: failed with
  `failed to reserve 1 entries for dense chunk ranges: ... memory allocator returned an error`.
- 3.5M wide (2.95 GB source) under a 3 GB address-space limit: aborted (`memory allocation of 65536 bytes failed`).

**Test coverage.** No memory-bound test exists for ingestion. The engine's own benchmark
`memory_footprint` measures steady/reopen RSS, not the peak during a large load.

**Remaining limitation.** No spilling, no chunked on-disk row source for the write path. The engine
cannot ingest a dataset substantially larger than available RAM.

**Decent Bench impact.** **P0.** The rewrite's "arbitrary size in constant RSS" goal cannot be met on
3.0.0. Minimum realistic budget is ~2× source size (plus indexes). This alone prevents
`READY` for the proposed architecture.

## ENG-017 — `bulk_load_rows` materializes every table under deferred materialization (P1)

**Status: NEW / NOT FIXED.**

**Evidence.** `crates/decentdb/src/db.rs:3894-3900` calls
`load_all_runtime_row_sources_at_snapshot` before invoking the bulk loader; `rebuild_indexes` does the
same for all deferred tables (`db.rs:3994-4008`). A bulk load into one table therefore loads every
other table in the database.

**Runtime verification.** On a database with only `events`, this is invisible. The code path is
unconditional; no runtime measurement with multiple tables was performed (see Limitations). Rated
PARTIAL from source evidence only.

**Test coverage.** No test asserts that bulk load touches only the target table.

**Decent Bench impact.** Importing into a multi-table database can unexpectedly load unrelated large
tables.

## ENG-018 — documentation overstates capabilities (P2)

**Status: NEW.**

**Evidence**

- `docs/user-guide/performance.md:348-350` says "External merge sort can spill to disk". The sort
  implementation is an in-memory `Vec::sort_by` with an optional `max_temp_rows` error
  (`crates/decentdb/src/exec/runtime_eval.rs:198-240`); no external merge sort or spill file exists in
  `crates/decentdb/src/exec`.
- `docs/user-guide/performance.md:371-373` documents `--disableIndexes` as skipping index updates; it
  is ignored (ENG-003).
- `docs/user-guide/performance.md:374-376` documents `--batchSize` as controlling rows per batch; it is
  never used by the engine (ENG-002).
- Published first-page/point-read numbers are not representative of ordered/aggregate queries
  (`docs/user-guide/performance.md:506-521` reports read p95 ~0.001 ms, measured as point lookups).

**Test coverage.** Not applicable (documentation/implementation mismatch). A documentation test does
not exist that would catch the claim drift.

**Decent Bench impact.** Do not derive architecture from the performance guide's sort/bulk claims;
treat them as unimplemented.

## ENG-019 — `verify_index` compares entry counts only (P2)

**Status: NEW.**

**Evidence.** `Db::verify_index` rebuilds the index and compares `runtime_index_entry_count`
(`crates/decentdb/src/db.rs:4350-4373`). An index with the right number of wrong keys would pass.

**Test coverage.** `verify_index` tests assert count equality only; there is no test that corrupts a
key while preserving the entry count.

**Decent Bench impact.** Post-import integrity checks should combine `PRAGMA integrity_check`,
`verify_index`, and a sampled data comparison; count equality alone is weak.

---

## Status summary

| ID | Status | Primary evidence |
|---|---|---|
| ENG-001 | NOT FIXED | `db.rs:3876`; 6.7 KB/row measured |
| ENG-002 | NOT FIXED | `exec/bulk_load.rs:71`; 118 s vs 2.65 s at 1M |
| ENG-003 | NOT FIXED | field never read; 1.58 s vs 1.58 s |
| ENG-004 | NOT FIXED | `exec/bulk_load.rs:34-39` |
| ENG-005 | NOT FIXED | `exec/ddl.rs:1617-1623` |
| ENG-006 | NOT FIXED | `exec/indexes.rs:5-120`, `:471`; 428 MB at 1M/3 indexes |
| ENG-007 | NOT FIXED | sequential loops; no rayon |
| ENG-008 | NOT FIXED | CLI `mod.rs:6976-6991`; 2.0 GB RSS at 5M rows |
| ENG-009 | SUPERSEDED | `SqlTransaction::prepared_batch` `db.rs:852`; 844k rows/s |
| ENG-010 | PARTIALLY FIXED | paged storage default; write paths still materialize |
| ENG-011 | NEW (P0) | `exec/mod.rs:10665-10697`; 3.28 s vs 0.37 ms |
| ENG-012 | NEW (P1) | `constraints.rs:548-566`; 32 s at 10k rows |
| ENG-013 | NEW (P1) | `exec/row.rs:34-117`; C ABI `c_api.rs:3568` |
| ENG-014 | NEW (P2) | no read-only open |
| ENG-015 | NEW (P1) | `wal/checkpoint.rs:68-88`; checkpoint no-op under reader |
| ENG-016 | NEW (P0) | 30.2 GB RSS for 15 GB source |
| ENG-017 | NEW (P1) | `db.rs:3894-3900` |
| ENG-018 | NEW (P2) | docs vs `runtime_eval.rs` |
| ENG-019 | NEW (P2) | `db.rs:4350-4373` |

**Totals for the ten historical findings:** 0 FIXED, 1 PARTIALLY FIXED (ENG-010), 8 NOT FIXED,
1 SUPERSEDED (ENG-009), 0 UNVERIFIED.

## Audit limitations

- All performance numbers are from one host (AMD Ryzen 9 3900X, btrfs, 62 GiB RAM). Absolute values
  will differ; the ratios and asymptotic shapes are the transferable evidence.
- The 15 GB run was a single observation, not three repetitions.
- ENG-017 is source-derived, not measured with multiple large tables.
- OS-crash/power-loss durability was **not** tested; crash tests used SIGKILL of a process while the
  OS stayed up.
- The working tree is dirty and HEAD is ten commits past the release. Hot paths for ENG-001..010 were
  diffed against the tag and are unchanged; new features (backup/quota/JSONB/vector) are excluded from
  the capability claims.
