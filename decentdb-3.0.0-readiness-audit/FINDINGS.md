# FINDINGS — historical issues and additional material findings

Audit scope: released **DecentDB 3.0.0** (`v3.0.0` = commit `8290ddb`) and the
checked-out post-3.0.0 branch (HEAD `e460f6d`). Line numbers for the release use
`v3.0.0:<path>:<line>`; HEAD uses the working tree.

## 0. Release distinction

The tag is annotated: `v3.0.0` is tag object `b68278b`, peeling to commit
`8290ddb`. HEAD is 12 commits past it. The branch contains a large unreleased
feature bundle (read-only opens, `CancellationToken`, result budgets,
backup/PITR, quota, JSONB, vector, format 16, bulk-load incremental index
maintenance, streaming CSV CLI). None of those are part of the 3.0.0 release.
The 3.0.0 changelog describes a toolchain/benchmark-integrity release, not a
storage/index rewrite.

| Area | v3.0.0 | HEAD |
|---|---|---|
| `exec/bulk_load.rs` | per-call `rebuild_indexes`, per-row catalog clone | incremental index updates, one catalog clone |
| CLI CSV import | `parse_csv_file` materializes the file | `csv_stream::read_csv` + 10k `bulk_load_rows` calls |
| Read-only open | absent | `DbConfig::read_only` |
| Cancellation | absent | `CancellationToken` + `*_cancellable` |
| Result budgets | absent | `max_result_rows`, `max_result_bytes`, `max_temp_rows` |
| UNIQUE constraint over existing rows | resident-row scan, O(n²) | index rebuild, O(n) |
| Backup/PITR, quota, JSONB, vector | absent | present |

## 1. Status summary

| ID | Released 3.0.0 | HEAD |
|---|---|---|
| ENG-001 | NOT FIXED | NOT FIXED |
| ENG-002 | NOT FIXED | **FIXED** |
| ENG-003 | NOT FIXED | **SUPERSEDED** (option removed; incremental maintenance) |
| ENG-004 | NOT FIXED | **FIXED** |
| ENG-005 | NOT FIXED | NOT FIXED |
| ENG-006 | NOT FIXED | NOT FIXED |
| ENG-007 | NOT FIXED | NOT FIXED |
| ENG-008 | NOT FIXED | **PARTIALLY FIXED** |
| ENG-009 | **SUPERSEDED** | **SUPERSEDED** |
| ENG-010 | **PARTIALLY FIXED** | **PARTIALLY FIXED** |

Released counts: **0 FIXED, 1 PARTIALLY FIXED, 8 NOT FIXED, 1 SUPERSEDED,
0 UNVERIFIED.**

HEAD counts: **2 FIXED, 2 PARTIALLY FIXED, 4 NOT FIXED, 2 SUPERSEDED,
0 UNVERIFIED.**

Additional findings ENG-011…ENG-019 are documented in §12.

---

## ENG-001 — `bulk_load_rows(&[Vec<Value>])` requires the entire dataset in memory

**Status: NOT FIXED in 3.0.0 and at HEAD.**

Source:

- Public signature `Db::bulk_load_rows(&self, table_name, columns, rows: &[Vec<Value>], options)`
  — `v3.0.0:crates/decentdb/src/db.rs:3667`, HEAD `crates/decentdb/src/db.rs:3883`.
- The inner loop consumes the slice: `v3.0.0:crates/decentdb/src/exec/bulk_load.rs:10`,
  HEAD `crates/decentdb/src/exec/bulk_load.rs:10`.
- There is no iterator, `Read`, callback, channel, or streaming variant in the
  public API. `BulkLoadOptions` at HEAD has only `checkpoint_on_complete`.

Runtime (HEAD, 4 MiB cache, `Full` sync, no secondary indexes):

| Call shape | Ingest | Peak RSS | RSS / row |
|---|---:|---:|---:|
| one 100k-row slice | 0.63 s | 683 MB | 6.8 KB |
| one 1M-row slice | 6.22 s | 6,653 MB | 6.7 KB |
| 10 × 100k slices | 4.36 s | 786 MB | 0.8 KB per call |
| `prepared_batch`, one transaction | 0.99 s | 177 MB | 0.18 KB |

Peak RSS is linear in the slice length (6.7–6.8 KB per input row), not in a
batch limit. A 15 GB dataset passed as one slice would need roughly 100 GB at
this rate; chunking avoids the single allocation but not the table-sized write
path (ENG-010/011).

Tests: `crates/decentdb/src/exec/bulk_load_tests.rs` covers row/column mapping,
empty input, partial columns, views, type coercion, NULLs, triggers, and order.
No test asserts a memory bound or uses a large slice.

Remaining limitation: callers must chunk manually and still pay the write-path
memory cost.

Decent Bench impact: do not use `bulk_load_rows` as the primary ingest API.

---

## ENG-002 — `bulk_load_rows()` rebuilds indexes at the end of every invocation

**Status: NOT FIXED in 3.0.0; FIXED at HEAD (unreleased).**

Evidence:

- 3.0.0 unconditionally calls `self.rebuild_indexes(page_size)?` at the end of
  every call: `v3.0.0:crates/decentdb/src/exec/bulk_load.rs:71`.
- `rebuild_indexes` rebuilds every catalog index: `v3.0.0:crates/decentdb/src/exec/indexes.rs:471`.
- HEAD removed the call. It prepares index updates per row and applies them
  after the row append: `crates/decentdb/src/exec/bulk_load.rs:60-64`.
- The fix is part of commit `e460f6d` (body: “fix(load): drop deprecated
  bulk-load config flags … indexes update incrementally”). It is **not in
  `v3.0.0`**.

Runtime, narrow table, three secondary indexes pre-created, `Full` sync:

| Rows | Calls | v3.0.0 ingest | HEAD ingest |
|---:|---:|---:|---:|
| 100k | 391 (256 rows) | **43.65 s** | **11.49 s** |
| 100k | 100 (1k) | 14.50 s | 3.23 s |
| 100k | 10 (10k) | 1.58 s | 1.56 s |
| 1M | 100 (10k) | **136.84 s** | **33.90 s** |
| 1M | 10 (100k) | 17.45 s | 10.20 s |

For comparison, `prepared_batch` does 1M rows with the same three indexes in
2.99 s (v3.0.0) / 3.19 s (HEAD), and `txn_batches` in 3.71 s (HEAD).

Tests: `bulk_load_tests.rs` checks that a load updates indexes, but no test
asserts that successive calls avoid rebuilding. The 3.0.0 “invalid options”
test was deleted at HEAD along with the options.

Remaining limitation: even at HEAD, repeated `bulk_load_rows` calls are slower
than `prepared_batch` because each call reloads the target row source.

Decent Bench impact: 3.0.0 must not use `bulk_load_rows` for batched imports;
HEAD improves it but still does not make it the fastest path.

---

## ENG-003 — `BulkLoadOptions.disable_indexes` is accepted but not honored

**Status: NOT FIXED in 3.0.0; SUPERSEDED at HEAD.**

Evidence:

- 3.0.0 declares `disable_indexes` in `BulkLoadOptions`
  (`v3.0.0:crates/decentdb/src/exec/mod.rs:1771-1784`) and plumbs it from the
  CLI (`v3.0.0:crates/decentdb-cli/src/commands/mod.rs:2144`), but the engine
  never reads it. `v3.0.0:crates/decentdb/src/exec/bulk_load.rs:71` rebuilds
  indexes regardless.
- The 3.0.0 user guide claimed `--disableIndexes` “skips index updates during
  load” (`v3.0.0:docs/user-guide/performance.md:374`). That claim is false.
- HEAD removed `disable_indexes`, `batch_size`, and `sync_interval` from
  `BulkLoadOptions`; only `checkpoint_on_complete` remains
  (`crates/decentdb/src/exec/mod.rs:1887`). Indexes are always maintained
  incrementally.

Runtime (100k rows, indexes pre-created, 10k `bulk_load_rows` calls):

| Option | v3.0.0 ingest |
|---|---:|
| default | 1.853 s |
| `--disable_indexes` | 1.834 s |

The difference is ~1% (noise); the flag has no effect. The CLI `--disableIndexes` comparison showed the same.

Tests: 3.0.0 tests only construct the field with `false`. There is no test that
compares indexed and unindexed loading with the flag set.

Remaining limitation: there is no “load without index maintenance” switch in
3.0.0. The supported workaround is to create the table without secondary
indexes, load, then `CREATE INDEX`.

Decent Bench impact: never use `--disableIndexes` as a performance lever. Use
deferred index construction (create after load) if loading into a new table.

---

## ENG-004 — the bulk-load row loop repeatedly clones catalog metadata

**Status: NOT FIXED in 3.0.0; FIXED at HEAD.**

Evidence:

- 3.0.0 clones the staged table inside the row loop:
  `v3.0.0:crates/decentdb/src/exec/bulk_load.rs:34-39`, and clones the incoming
  row with `source_row.clone()` at `:44` because
  `build_insert_row_values` takes `Vec<Value>`.
- HEAD clones the table once before the loop
  (`crates/decentdb/src/exec/bulk_load.rs:25-30`) and passes `source_row` by
  reference; `build_insert_row_values` now takes `&[Value]`
  (`crates/decentdb/src/exec/dml.rs:6098`).

The source diff is unambiguous. Runtime attribution is harder because the
per-call index rebuild dominates 3.0.0; profiling at old HEAD showed decode and
index rebuild, not catalog cloning, as the largest costs. The fix removes
avoidable metadata work but is not by itself the source of the large speedup
between 3.0.0 and HEAD (ENG-002 is).

Tests: none specific.

Remaining limitation at HEAD: the loop still performs two catalog
`tables.get(...)` lookups per row to read `next_row_id`; this is a map lookup,
not a clone.

Decent Bench impact: no application workaround; use `prepared_batch`, which does
not clone the table per row.

---

## ENG-005 — `validate_existing_rows_with_staged_table` clones resident table rows

**Status: NOT FIXED in 3.0.0 and at HEAD.**

Evidence:

- `v3.0.0:crates/decentdb/src/exec/ddl.rs:1608` and HEAD
  `crates/decentdb/src/exec/ddl.rs:1600` are effectively the same function.
- It calls `runtime.tables.get(table_name).resident_data().rows.clone()`
  before validating every row. `resident_data()` is only valid for a resident
  row source; paged sources panic (`exec/table_data.rs:746`), so the DDL path
  must have materialized the table first.
- The function is used by `ALTER TABLE ... ADD FOREIGN KEY` (call site at
  `exec/ddl.rs:1200` in both revisions). CHECK validation also uses
  `resident_data()` directly and therefore materializes; UNIQUE at HEAD uses
  `rebuild_index` instead.

Runtime: adding an FK over 1M narrow rows takes 1.45 s (v3.0.0) / 1.47 s
(HEAD) with 260 MB peak RSS. That memory is table-sized and includes the clone;
the clone is not separately measurable because the table is resident anyway.

Tests: `crates/decentdb/tests/sql_ddl_constraints_tests.rs` covers FK/CHECK
behavior and failures; no test asserts borrowed validation or bounded memory.

Remaining limitation: large `ALTER TABLE ... ADD FOREIGN KEY` operations
materialize and clone the table. Prefer declaring FKs before load, or validate
in the application.

Decent Bench impact: create FK constraints before ingestion; do not rely on
post-load `ALTER TABLE ADD FOREIGN KEY` for 15 GB tables.

---

## ENG-006 — `build_runtime_index` constructs complete in-memory index structures

**Status: NOT FIXED in 3.0.0 and at HEAD.**

Evidence:

- `build_runtime_index` at `v3.0.0:crates/decentdb/src/exec/indexes.rs:5` and
  HEAD `crates/decentdb/src/exec/indexes.rs:5` iterates the row source and
  inserts every key into in-memory `BTreeMap`/typed maps. There is no external
  sort, spill file, or run merge.
- B-tree, trigram, spatial, and fulltext runtime indexes are all memory
  resident. `RuntimeIndex` lives in `EngineRuntime` and is retained after
  build.
- `ANALYZE` also builds its statistics in memory.

Runtime (HEAD; v3.0.0 is statistically identical):

| Operation | Rows | Build | Peak RSS |
|---|---:|---:|---:|
| unique B-tree | 1M | 0.82–0.88 s | 178 MB |
| non-unique B-tree | 1M | 0.90–0.95 s | 144 MB |
| composite B-tree | 1M | 1.00–1.09 s | 152 MB |
| trigram | 1M | 1.55–1.59 s | 264 MB |
| `ANALYZE` | 1M | 0.27 s | 86 MB |
| unique B-tree | 3.5M wide | 9.56 s | 3,045 MB |
| trigram (after unique) | 3.5M wide | 17.48 s | 3,760 MB |

Peak RSS is roughly table size plus index size; it is not bounded by a cache or
temporary-memory budget. On a 15 GB table a single B-tree index is expected to
need well over 15 GB, and a trigram index more.

Tests: index tests cover correctness and persistence, not memory or spilling.

Remaining limitation: index construction is RAM-bound; there is no disk-backed
build.

Decent Bench impact: index large tables only on a host with enough RAM, or
accept table-sized index-build memory. This is a P1 engine work item for
arbitrary-size imports.

---

## ENG-007 — index construction and constraint validation are single-threaded

**Status: NOT FIXED in 3.0.0 and at HEAD.**

Evidence:

- `build_runtime_index` is a sequential `for row in source.rows()` loop.
- There is no rayon/thread-pool dependency in the engine's index/constraint
  paths (`rg rayon` finds no use in `exec/`).
- Measured CPU during index builds is ~98–99% of one core (1M unique 98.3%,
  trigram 99.1%, FK validation 96.7%).
- CHECK validation is also sequential (`exec/ddl.rs` loop).

Parallelizing a single index build would need a partitioned key extraction and
merge; parallelizing multiple indexes is simpler but not currently attempted.
The current 1M build times (0.8–1.6 s) are not the dominant ingest cost; the
lack of parallelism matters at 100M+ rows.

Tests: none for parallel execution (there is none).

Decent Bench impact: not a blocker at the measured scales; plan for longer
index builds on very large tables. Parallelization is P2, not P0.

---

## ENG-008 — the official CLI `parse_csv_file` path materializes the entire CSV file

**Status: NOT FIXED in 3.0.0; PARTIALLY FIXED at HEAD.**

Evidence:

- 3.0.0 `run_import`/`run_bulk_load` call `parse_csv_file`
  (`v3.0.0:crates/decentdb-cli/src/commands/mod.rs:2101`, `:2133`), which reads
  the file into a `Vec<Vec<Value>>` (`:5924`); the whole CSV is resident before
  the single `bulk_load_rows` call.
- HEAD added `crates/decentdb-cli/src/csv_stream.rs` and
  `stream_csv_into_table` (`crates/decentdb-cli/src/commands/mod.rs:2590`),
  which reads incrementally and calls `bulk_load_rows` every 10,000 rows.
  `run_import`/`run_bulk_load` use it.
- The REPL `.import` path still uses a private `parse_csv_file`
  (`crates/decentdb-cli/src/repl.rs:1228`), so the materializing parser still
  exists for that command.
- The HEAD streaming path trades memory for time: 5M rows = 163 s / 777 MB,
  versus 16.78 s / 1,964 MB at 3.0.0. The 10k `bulk_load_rows` calls each
  reload the table row source, so the CLI path is superlinear (ENG-011).

Runtime (official CLI, 5-column CSV, `Full` sync):

| Rows | v3.0.0 CLI | v3.0.0 RSS | HEAD CLI | HEAD RSS |
|---:|---:|---:|---:|---:|
| 100k | 0.47 s | 58 MB | 0.47 s | 33 MB |
| 1M | 4.38 s | 405 MB | 9.04 s | 126 MB |
| 5M | 16.78 s | 1,964 MB | **163.00 s** | 777 MB |

Tests: `csv_stream.rs` unit tests cover quoting, BOM, CRLF, delimiters, and
blank lines. No large-file memory test exists.

Remaining limitation: HEAD streaming is bounded per CSV row but not in engine
memory; it is much slower than the 3.0.0 materializing path, and not reusable as
a library.

Decent Bench impact: do not build the ingest library on the CLI. Use
`prepared_batch` in batched transactions (ENG-009/011).

---

## ENG-009 — efficient streaming bulk ingestion requires a new engine-level API

**Status: SUPERSEDED in 3.0.0 and at HEAD by `SqlTransaction::prepared_batch`.**

Evidence:

- `v3.0.0:crates/decentdb/src/db.rs:809` and HEAD `:852` expose
  `prepared_batch`; `PreparedStatementBatch::execute_mut` executes one row with
  reused plan/state.
- Measured at 1M narrow rows, no indexes, `Full` sync:

| Strategy | v3.0.0 | HEAD |
|---|---:|---:|
| `prepared_batch`, one transaction | 0.92 s / 177 MB | 0.99 s / 177 MB |
| `txn_batches` (100k-row commits) | 1.43 s / 130 MB | 1.45 s / 130 MB |
| `txn_handle` (per-row execute in txn) | 1.16 s / 177 MB | 1.13 s / 177 MB |
| `txn_sql` (re-execute SQL per row) | 0.99 s / 37.5 MB | 1.07 s / 37.7 MB |
| `bulk_load_rows` 10k chunks | 17.85 s / 206 MB | 10.32 s / 205 MB |

`prepared_batch` is plan-once, row-at-a-time, and available in 3.0.0. No new
“BulkIngest” API is needed for throughput.

What `prepared_batch` does **not** provide is a table-independent streaming
append: each transaction still materializes the target row source (ENG-010/
ENG-011). At 10M rows it takes 62 s / 1.15 GB, and at 17.8M wide rows 265 s /
15.8 GB. A true streaming append API would be an ergonomic/scale improvement,
not a requirement for the 1M-row use case.

Tests: `crates/decentdb/tests/sql_transactions_prepared_tests.rs` covers
prepared transactions and batch execution; no memory-bound test.

Decent Bench impact: use `prepared_batch` + explicit commit boundaries now; do
not wait for a new API for 1M-row-scale imports. For 15 GB, see ENG-010/011.

---

## ENG-010 — index and constraint paths may defeat paged row storage and deferred table materialization

**Status: PARTIALLY FIXED in 3.0.0; PARTIALLY FIXED at HEAD.**

Evidence:

- Paged row storage and deferred materialization are on by default:
  `v3.0.0:crates/decentdb/src/config.rs:542-544`; HEAD `:623-625`.
- Index build streams `source.rows()` rather than materializing a `Vec`, so
  paged rows are decoded incrementally. However, the runtime index itself is
  in-memory (ENG-006).
- The write path still materializes the target table row source. In
  `Db::bulk_load_rows`, the deferred branch calls
  `load_runtime_table_row_sources_at_snapshot` for the target table
  (`crates/decentdb/src/db.rs:3902-3918`); `prepared_batch` inside a
  transaction similarly loads the table row source.
- DDL `ALTER TABLE ... ADD FOREIGN KEY` calls `resident_data()` and clones
  rows (ENG-005); CHECK validation uses `resident_data()`.
- Runtime proof: 3.5M wide rows (2.95 GB source), `txn_batches` with
  checkpoint after every 100k rows:
  - v3.0.0: 76.4 s, **3,074 MB peak RSS**, WAL peak 96 MB.
  - HEAD: 82.6 s, **3,072 MB peak RSS**, WAL peak 96 MB.
  - Under a 2 GiB address-space limit the load fails at about 2.2M rows.
  - 17.8M wide rows (15.0 GB source), v3.0.0: 265 s, **15,801 MB peak RSS**,
  WAL peak 832 MB, DB 15.35 GB.

Steady-state after close/reopen is small (wide 1M: 40 MB), so this is a write
working-set issue, not a leak. But the write working set is the whole table,
not the batch.

Tests: paged/deferred tests cover correctness, not write-path residency.

Remaining limitation: there is no public “append to paged table without loading
it” path. The application cannot bound memory by batch size alone; it can only
bound WAL growth with explicit checkpoints.

Decent Bench impact: this is the primary engine deficiency for the proposed
15 GB/bounded-memory import. See ENG-011 and the P0 recommendation in
`REPORT.md`.

---

## 11. Additional material findings

### ENG-011 — batched ingestion is table-sized in memory and superlinear in time

**Status: NOT FIXED in 3.0.0 or at HEAD.**

The best existing public path (`prepared_batch` + explicit commits) still
materializes the target table row source per transaction. Measured HEAD:

| Dataset | Rows | Ingest | Peak RSS | WAL peak | Throughput |
|---|---:|---:|---:|---:|---:|
| narrow, no indexes, 100k commits | 1M | 1.45 s | 130 MB | 80 MB | 690k rows/s |
| narrow, no indexes, 100k commits | 10M | 62.16 s | 1,155 MB | 740 MB | 161k rows/s |
| narrow, 3 indexes, 100k commits | 10M | 91.35 s | 3,393 MB | 740 MB | 109k rows/s |
| wide, no indexes, 100k commits | 3.5M | 81.40 s | 3,351 MB | 3.04 GB | 43k rows/s |
| wide, no indexes, 100k commits + checkpoint every batch | 3.5M | 82.61 s | 3,072 MB | 96 MB | 42k rows/s |
| wide, no indexes, 1M commits + checkpoint every batch (v3.0.0) | 17.8M | 265.23 s | 15,801 MB | 832 MB | 67k rows/s |
| wide, one transaction (`prepared_batch`) | 3.5M | 14.1–20.7 s | 5,960 MB | 2.90 GB | 170–248k rows/s |

The 10M/1M ratio is 43× for 10× rows; the 3.5M-wide/1M-wide ratio is 21× for
3.5× rows. The exact exponent depends on row width, indexes, and checkpoint
cadence, but the direction is consistent: per-transaction table reload and
index state retention make batched ingestion superlinear.

Checkpointing bounds the WAL (96 MB with per-batch checkpoints versus 3.04 GB
without) but does **not** bound table working-set memory. Under `ulimit -v 2 GiB`
a 3 GB wide load fails at ~2.2M rows with
`failed to reserve 2200000 entries for dense row locators`.

Decent Bench impact: for 800 MB–3 GB, 1–3 GB RSS is workable on a 16 GB host;
for 15 GB, the import needs ~16 GB RSS and about 4.5 minutes. A bounded-memory
15 GB import requires an engine streaming-append path.

### ENG-012 — no true streaming query cursor; `QueryResult` is fully materialized

**Status: NOT FIXED in 3.0.0 or at HEAD.**

- Rust `QueryResult` stores `rows: Vec<QueryRow>` and exposes only
  `rows(&self) -> &[QueryRow]` (`crates/decentdb/src/exec/row.rs:34-117`).
  There is no iterator, `fetch(n)`, cursor, or disk-backed result.
- The C ABI `ddb_stmt_step`/`ddb_stmt_fetch_row_views` looks cursor-like, but
  the first step executes the whole statement and stores a `QueryResult`
  (`crates/decentdb/src/c_api.rs:3571`); `fetch` returns slices of that
  materialized vector.
- Runtime: 1M-row full scan 548 ms, 364 MB peak (v3.0.0) / 523 ms, 364 MB
  (HEAD); 1M wide scan 1.69 s, 872 MB. `LIMIT 100` is 0.85–0.90 ms, 11.7 MB.
- `max_result_rows` (HEAD only) returns a constraint error; it does not stream.

Tests: result/pagination tests cover LIMIT/OFFSET and row values; no cursor.

Decent Bench impact: page with keyset predicates; never request an unbounded
result for the GUI. See ENG-013.

### ENG-013 — ordered result paging and deep OFFSET are expensive in 3.0.0

**Status: PARTIALLY FIXED at HEAD; NOT FIXED in 3.0.0.**

Measured (`ORDER BY id LIMIT 100 OFFSET n`, narrow 1M):

| Pattern | v3.0.0 | HEAD |
|---|---:|---:|
| `OFFSET 0/100/1000`, p50 | 2,588 ms | 504 ms |
| max (offset 1000) | 12,478 ms | 580 ms |
| keyset `WHERE id > ? ORDER BY id LIMIT 100` | 1,633 ms/page | 620 ms/page |
| keyset `WHERE id > ? LIMIT 100` (no ORDER BY) | 0.554 ms/page | 0.547 ms/page |
| `ORDER BY score DESC LIMIT 100` | 1,506 ms | 1,316 ms |
| `ORDER BY score` (all rows) | 1,905 ms | 2,172 ms |

The explicit `ORDER BY id` defeats the primary-key range fast path in both
revisions and materializes the table (364 MB peak). Omitting `ORDER BY` uses
the PK index and is ~1,000× faster, but SQL does not guarantee the order.
HEAD improves deep OFFSET substantially but still materializes.

Tests: `querybench` measures these shapes; no planner regression test asserts
index-ordered keyset.

Decent Bench impact: use the implicit PK order for “next page” if the UI can
accept it, or create an index and verify the plan; avoid OFFSET.

### ENG-014 — checkpoint silently skips reclamation while a reader holds a snapshot

**Status: PARTIALLY FIXED at HEAD (diagnostics only); NOT FIXED in 3.0.0.**

- A held reader pins the WAL at 80 MB in both revisions. A checkpoint during
  the hold returns `Ok` in 0.04 ms (v3.0.0) / 0.19 ms (HEAD) and leaves the WAL
  at 80 MB. After the reader drains, checkpoint truncates to 32 B in ~100 ms.
- HEAD adds `Db::checkpoint_wal_with_outcome()` and `CheckpointOutcome`
  (`crates/decentdb/src/wal/checkpoint.rs:35-44`), exposing `skipped`, `reason`,
  and reader LSNs. 3.0.0 has no outcome; `checkpoint_wal()` just returns `Ok`.
- The WAL can grow while a long reader is open; ADR 0019 documents this. It is
  application policy to bound snapshot lifetime.

Tests: `wal/checkpoint_tests.rs`, `wal/coordination.rs` cover pinned-reader
retention; `crates/decentdb/tests/checkpoint_outcome_tests.rs` at HEAD covers
outcomes.

Decent Bench impact: keep read snapshots short; on HEAD inspect the outcome and
retry/alert; on 3.0.0 compare WAL size before/after.

### ENG-015 — 3.0.0 has no read-only mode, cancellation, or result budgets

**Status: RELEASE GAP (present at HEAD only).**

- `DbConfig::read_only` is absent at `v3.0.0:crates/decentdb/src/config.rs` and
  present at HEAD `:227`. Probe (HEAD, 1M-row DB): SELECT works, INSERT fails
  with `database is read-only`.
- `CancellationToken` and `execute_cancellable` are absent at 3.0.0 and present
  at HEAD (`crates/decentdb/src/cancel.rs`, `db.rs:2664`). Probe: a full sort
  canceled after 5 ms returned `operation canceled` at 581 ms (before the
  ~1.3 s full sort).
- `max_result_rows`/`max_result_bytes`/`max_temp_rows` are absent at 3.0.0 and
  present at HEAD (`config.rs:240-250`). Probe: `SELECT * FROM events` with
  `max_result_rows=100` fails with `result row budget exceeded … 1000000 rows,
  limit 100`.
- Backup/PITR, quota, JSONB, vector, and TDE v2 are also HEAD-only.

Tests: `crates/decentdb/tests/read_only_tests.rs` (HEAD) and cancellation unit
tests. No 3.0.0 equivalents.

Decent Bench impact: if the rewrite must enforce read-only GUI connections or
cancel imports/queries, it needs either the unreleased branch or engine work.
On 3.0.0, use a separate reader connection by convention and kill the worker
process for cancellation.

### ENG-016 — 3.0.0 UNIQUE constraint validation is O(n²); HEAD fixes it

**Status: NOT FIXED in 3.0.0; FIXED at HEAD.**

- 3.0.0 `ALTER TABLE ... ADD CONSTRAINT UNIQUE` inserts the index schema, then
  scans resident rows and calls `validate_row` for each row
  (`v3.0.0:crates/decentdb/src/exec/ddl.rs:1272-1285`), which re-scans for
  uniqueness; the result is quadratic.
- HEAD replaces the scan with `rebuild_index` (`crates/decentdb/src/exec/ddl.rs:1272-1288`),
  which builds the unique B-tree once and reports duplicate keys.

Measured (narrow FK child table):

| Rows | v3.0.0 | HEAD |
|---:|---:|---:|
| 2,000 | 1.33 s | 0.004 s |
| 5,000 | 8.31 s | 0.006 s |
| 10,000 | 33.76 s | 0.010 s |

Workaround on 3.0.0: use `CREATE UNIQUE INDEX`; at 1M rows it takes 0.88 s.

Tests: `sql_ddl_constraints_tests.rs` covers uniqueness failures; no
complexity test.

Decent Bench impact: do not use `ALTER TABLE ADD UNIQUE` on 3.0.0 for large
tables; use a unique index after load.

### ENG-017 — public `verify_index` compares entry counts only

**Status: NOT FIXED in 3.0.0 or at HEAD.**

- `Db::verify_index` at `v3.0.0:crates/decentdb/src/db.rs:4087` and HEAD `:4368`
  rebuilds the index and compares `runtime_index_entry_count` values. An index
  with the correct number of wrong entries passes.
- HEAD added a `content_signature` to the internal `EngineRuntime::verify_index`
  (`exec/indexes.rs:505-520`), but the public `Db::verify_index` still uses only
  counts; the signature is not exposed through `IndexVerification`.
- `PRAGMA integrity_check` is broader but not a full page-checksum audit.

Tests: index verification tests use count mismatches; no corruption test with
equal counts.

Decent Bench impact: treat `verify_index` as a smoke check, not proof of index
correctness. For critical imports, rebuild the index after load or compare query
results against a known checksum.

### ENG-018 — CHECK constraints materially slow ingestion

**Status: NOT FIXED (by design); performance limitation.**

- With `ALTER TABLE ... ADD CONSTRAINT CHECK (score >= 0)` before load, HEAD
  ingests 1M narrow rows in 11.50 s (131 MB) versus 1.45 s without the CHECK.
- A 300k-row `ALTER TABLE ADD CHECK` validation takes 3.36 s (v3.0.0) / 3.54 s
  (HEAD).
- Each row evaluates the expression through the generic evaluator; there is no
  compiled predicate fast path.

Tests: constraint tests cover correctness.

Decent Bench impact: avoid CHECK constraints during bulk load if the source is
already trusted; otherwise budget ~8× insert time.

### ENG-019 — the official CLI ingestion logic is not reusable as a library

**Status: NOT FIXED.**

- `run_import`/`run_bulk_load`/`stream_csv_into_table` and `parse_csv_file` are
  private functions in the `decentdb-cli` binary crate
  (`crates/decentdb-cli/src/commands/mod.rs`, `repl.rs`); there is no library
  target or public ingest module.
- The CLI hardcodes 10,000-row batches (HEAD) or one materialized call
  (3.0.0), exposes no progress callback/API, and has no checkpoint cadence
  control beyond end-of-import.
- Reusing the CLI would mean copying code, not linking a stable library.

Tests: CLI tests exercise commands, not ingestion as a library.

Decent Bench impact: write a small ingest library over the public engine APIs;
do not depend on the CLI.

---

## 12. Positive verifications (not deficiencies)

- **Atomic import journal:** a journal row inserted in the same transaction as
  100k data rows survives SIGKILL after commit; `journal_rows=1` and
  `row_count=100000` on reopen, `integrity_check=ok`, writable. This removes
  the need for an external durable job journal for resume.
- **Crash recovery:** SIGKILL during transaction, commit, checkpoint, index
  build, and FK validation all reopen with correct committed counts,
  `integrity_check=ok`, and writable databases; recovery 0.4–96 ms.
- **One writer / many readers:** 1/2/4 reader processes run concurrently with a
  50k-row/50-commit writer with zero errors; readers see row counts grow from
  100k to 150k; writer wall time is unchanged (1.15–1.18 s).
- **Schema refresh:** readers observe a new column after `ALTER TABLE` without
  reconnect (columns 5→6), though DDL briefly blocks readers (max 176 ms).
- **Index build under readers:** a 100k-row `CREATE INDEX` (73–75 ms) does not
  measurably block readers (max 1.1 ms).
- **Failed validation consistency:** a failed FK validation leaves the database
  consistent (`integrity_check=ok`), constraints absent, and subsequent writes
  successful.

