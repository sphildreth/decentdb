# BENCHMARKS — DecentDB 3.0.0 bulk ingest, memory, indexes, concurrency, and recovery

All numbers were produced by the isolated harness in `scripts/harness/` using only DecentDB's public
Rust APIs, in `--release` builds, on the hardware in `environment.json`. Raw records are in
`results/benchmarks.json`, `results/benchmarks.csv`, and the per-category JSONL files.

## 1. Method

### 1.1 Build and configuration

- Engine: DecentDB 3.0.0, path dependency on `crates/decentdb`, default features (including
  `lua-extensions`), `cargo build --release --offline`.
- Profile: `opt-level = 3`, `debug = 1`, no LTO, 16 codegen units (workspace default). Debug info is
  present for `perf` symbolization; it does not change optimization.
- Harness: `audit-harness` (Rust 2024), single-threaded except for the RSS sampler thread and the
  explicit thread/process tests.
- Default engine config unless stated: `DbConfig::default()` — `cache_size_mb = 4`,
  `page_size = 4096`, `WalSyncMode::Full`, `paged_row_storage = true`,
  `defer_table_materialization = true`, background checkpoint worker enabled, auto-checkpoint at
  4,096 pages / 64 MB.
- **Durability was not relaxed.** Every measurement uses `WalSyncMode::Full` unless the table row says
  otherwise. No `TestingOnlyUnsafeNoSync` or `AsyncCommit` runs are reported.
- Cross-process coordination: `ProcessCoordinationMode::Auto` (default).
- Filesystem: btrfs on NVMe (`/dev/nvme1n1p1`), 62 GiB RAM, 24 logical cores (12 physical).
- Fresh database files per run; the harness deletes `.ddb`, `.ddb.wal`, `.ddb.wal-idx` first.
- "Final DB" sizes below come from runs that ended with `--checkpoint end`. A run without a
  checkpoint leaves committed data in the WAL (e.g. 80 MB WAL for 1M narrow rows with an 8 KB main
  file); its `file_len(db)+file_len(wal)` is the meaningful footprint.
- Warm cache: page cache is warm after the first run of a dataset. Cold-cache measurements were not
  separately isolated; the 15 GB run necessarily exceeded page cache and is treated as
  storage-influenced.

### 1.2 Datasets

| Name | Schema | Rows | Approx. source |
|---|---|---:|---:|
| narrow | `events(id INT64 PK, name TEXT NOT NULL, flag BOOL, score FLOAT64, note TEXT NULL)` | 10k / 100k / 1M | 0.66 MB / 6.6 MB / 66 MB |
| wide | `metrics(id INT64 PK, uid UUID, title TEXT, body TEXT, amount DECIMAL(18,4), created TIMESTAMP, active BOOL, payload BYTEA, tag TEXT NULL)` with 700 B body + 64 B blob | 100k / 1M / 3.5M / 17.8M | 80.5 MB / 805 MB / 2.95 GB / 15.0 GB |
| fk | `parent(id PK, label)` + `child(id PK, parent_id, payload)`; 10 children per parent | 300k / 1M children | ~30 MB / ~100 MB |

Data is generated incrementally from SplitMix64 with seed 42; integer IDs start at 1 (contiguous,
matching the engine's dense row-id fast path). Text includes multi-byte Unicode. No synthetic dataset
is stored on disk; only the resulting database is.

Index configurations:

- `none`: only the implicit primary-key index.
- `pre`: `CREATE UNIQUE INDEX events_name_uq ON events(name)`, `CREATE INDEX events_score_idx(score)`,
  `CREATE INDEX events_flag_score_idx(flag, score)` (narrow); analogous indexes for wide.
- `deferred`: table without secondary indexes, load, then the same `CREATE INDEX` statements.

### 1.3 Metrics

- Wall clock from before `Db::create`/`Db::open` to after `drop(Db)`, unless a phase is named.
- RSS sampled from `/proc/self/status` (`VmRSS`) every 20 ms; peak is `max(samples, VmHWM)`.
- CPU from `getrusage(RUSAGE_SELF)` user+sys, divided by wall time.
- WAL and DB sizes from `StorageInfo` and file metadata.
- Every ingest run also verifies `SELECT COUNT(*)` and every index with `Db::verify_index`.
- Ingest medians use three process runs where marked; otherwise one run is stated.

### 1.4 Repetitions and reporting

- Three process runs: 10k/100k/1M `prepared_batch` scaling; 100k `prepared_batch` with indexes;
  100k index builds; 100k unique-validation scaling. Query modes at 100k use three query
  repetitions in one process (plus 1,000 point probes for the point-lookup rows).
- One run: the 1M wide/3.5M wide/15 GB scaling, 1M bulk-load variants, and 1M query modes. These are
  too expensive for three repetitions within the audit window and are labelled accordingly.
- Medians are reported for repeated runs; no fastest-run selection.

### 1.5 Documented limits, profiles, and guarantees

| Topic | 3.0.0 reality | Evidence |
|---|---|---|
| Maximum database size | No documented or enforced hard maximum in 3.0.0. Internal page ids are `u32`; at 4 KiB pages that is ~16 TiB arithmetic, not a published guarantee. (HEAD-only adds an optional `max_database_bytes` quota, not present at the tag.) | `crates/decentdb/src/storage/page.rs:8-10`; `config.rs:246-251` (HEAD) |
| Page sizes | 4,096 / 8,192 / 16,384 bytes; default 4,096. | `config.rs:561-569` |
| `DbConfig::default()` | 4 MiB cache; `WalSyncMode::Full`; `process_coordination=Auto`; 30 s checkpoint timeout; 4,096-page / 64 MiB auto-checkpoint; background worker on; deferred materialization and paged row storage on; row sources re-deferred after commit. | `config.rs:592-620` |
| `balanced()` | 16 MiB cache, otherwise default/durable. | `config.rs:493-497` |
| `low_memory()` | 4 MiB cache, durable. | `config.rs:503-507` |
| `tuned_durable()` | 64 MiB cache; retains row sources; `paged_row_storage=false`; auto-checkpoint disabled. | `config.rs:517-526` |
| `embedded_fast()` | 32 MiB cache; retains row sources; `paged_row_storage=false`; auto-checkpoint disabled. | `config.rs:550-558` |
| Durability: `Full` | WAL sync completes before commit returns. Default. | `config.rs:38-41`; `docs/architecture/wal.md` |
| Durability: `Normal` | Per-commit data sync with reduced metadata sync. | `config.rs:42-43` |
| Durability: `AsyncCommit { interval_ms }` | Acknowledges before fsync; up to the interval of committed data may be lost on crash; call `Db::sync()` for a barrier. | `config.rs:44-57` |
| Durability: `TestingOnlyUnsafeNoSync` | No durability; test-only. Not used in this audit. | `config.rs:58-59` |
| Concurrency | One writer, many readers. Writers do not block readers; readers use per-reader snapshots. Cross-process coordination uses a `<db>.coord` sidecar with OS locks and reader slots. | `docs/architecture/overview.md`; `docs/user-guide/write-concurrency.md` |
| Cross-process modes | `Auto` (enable when locks exist), `Required` (fail otherwise), `SingleProcessUnsafe` (bypass). | `config.rs:11-34`; `config.rs:601` |
| Checkpoint with readers | Copy-back/truncation deferred until readers drain; no forced truncation; auto-triggers skipped. | `wal/checkpoint.rs:68-88`; `config.rs:253-258` |

### 1.6 Existing benchmarks in the repository

- `crates/decentdb-benchmark`: 13 scenarios (durable commit single/batch, complex ecommerce, point
  lookup warm/cold, range scan, checkpoint, recovery reopen, read-under-write, queued writer,
  storage efficiency, memory footprint). It has **no bulk-load, import, CSV, ordered-query, or
  deferred-constraint scenario** (`grep -riE "bulk|ingest|import|csv"` returns nothing).
- `crates/decentdb-benches/benches/embedded_compare.rs`: published native-vs-SQLite/DuckDB lane;
  100k inserts/reads, 1k commits, 1k joins, 10k range scans, 10k aggregates, 4 readers, 5 runs.
  `data/bench_summary.json` records `decentdb_balanced` at 2,553,816 rows/s insert, 7.62 ms commit
  p95, 4.02 MB database; `decentdb_tuned` at 3,147,021 rows/s. These inserts use a schema without the
  three secondary indexes used in this audit, and the lane does not measure bulk load, memory during
  load, ordered paging, or constraints.
- `crates/decentdb-benches/benches/release_metrics.rs`: a 10,000-row in-memory `bulk_load` timing
  (no disk, durability, batch variation, or memory).
- `benchmarks/rust-baseline`: music-library bulk load with prepared inserts, 250k rows max, records
  per-step RSS. Its checked-in results are untracked/absent; the 2026-08-02 full run reports
  seed_songs at 2.75M rows @ 1.58M rows/s, 151 MB peak RSS, 161 MB DB.
- `benchmarks/python_embedded_compare`: Python cross-engine workload A/B/C; `load_data` is untimed
  setup, so it does not report ingest throughput.

The audit's harness is the only measurement in the repository that covers bulk-load strategies,
memory lifecycle, ordered pagination complexity, deferred constraint validation, and SIGKILL
recovery from the same public-API baseline.

## 2. Ingest strategy results (narrow schema, no secondary indexes)

100k rows, one transaction, `Full` sync. `prepared_batch` is the median of three runs; other rows are
single runs.

| Strategy | Batch | Wall | Ingest phase | Rows/s | Peak RSS |
|---|---:|---:|---:|---:|---:|
| `prepared_batch` | 10k | 0.14 s | 0.10 s | **710,280** | 35 MB |
| `txn_handle` (prepare once) | 10k | 0.18 s | 0.12 s | 552,000 | 35 MB |
| `txn_sql` (`execute_with_params`) | — | 1.17 s | 1.13 s | 85,800 | 40 MB |
| `txn_batches` (commit each batch) | 10k | 0.32 s | 0.18 s | 311,000 | 32 MB |
| `bulk_load` | 10k | 0.66 s | 0.62 s | 151,000 | 94 MB |
| `bulk_load` | 100k (one call) | 0.66 s | 0.63 s | 151,000 | 682 MB |
| `bulk_load_single` | 100k (all rows) | 1.07 s | 0.85 s | 94,000 | 706 MB |
| individual autocommit (`prepared` per row) | — | not completed at 100k | — | — | — |

Autocommit-per-row was measured only at 10k in the smoke test: 121 ms wall, 82k rows/s including
schema setup, with 10k fsyncs. It is omitted from the 100k table because the fsync cost (one commit per
row under `Full`) makes it two orders of magnitude slower and not competitive.

### 2.1 Scale (prepared_batch, no indexes, medians of 3)

| Rows | Wall | Ingest | Rows/s | Peak RSS | Final DB |
|---:|---:|---:|---:|---:|---:|
| 10k | 0.04 s | 0.02 s | 248,000 | 19 MB | 1.1 MB |
| 100k | 0.14 s | 0.10 s | 710,000 | 35 MB | 8.0 MB |
| 1M | 1.19 s | 0.91 s | **844,000** | 177 MB | 76 MB |

### 2.2 With three secondary indexes present

| Rows | Strategy | Wall | Ingest | Rows/s | Peak RSS |
|---:|---|---:|---:|---:|---:|
| 10k | prepared_batch | 0.08 s | 0.03 s | 124,000 | 20 MB |
| 100k | prepared_batch | 0.48 s | 0.27 s | 207,000 | 65 MB |
| 1M | prepared_batch | — | 2.65 s | 377,000 | 428 MB |
| 100k | bulk_load 10k | 1.91 s | 1.69 s | 52,000 | 140 MB |
| 1M | bulk_load 100k | 16.6 s ingest | 16.6 s | 52,000 | 1,194 MB |
| 1M | bulk_load 10k (100 calls) | 120.8 s | 118.4 s | 8,300 | 612 MB |

The bulk-load index-rebuild pathology is the dominant cost here: ten calls over 1M rows rebuild all
three indexes ten times.

### 2.3 Batch-size sweep, bulk_load vs txn_batches (100k rows)

| Batch | bulk_load, no indexes | bulk_load, indexes pre | txn_batches, no indexes |
|---:|---:|---:|---:|
| 256 | 9.87 s (391 calls) | **42.3 s** | 3.98 s (391 commits) |
| 1,000 | 2.81 s (100) | 11.0 s | 1.23 s |
| 10,000 | 0.66 s (10) | 1.69 s | 0.32 s |
| 50,000 | 0.56 s (2) | — | 0.14 s |
| 100,000 | 0.66 s (1) | 0.49 s | 0.14 s |

Larger `bulk_load` batches are faster up to the point where the single-call slice itself dominates
memory. `txn_batches` is consistently faster and uses less memory than `bulk_load` at every batch size.

## 3. Memory behavior

### 3.1 Lifecycle (one transaction, wide rows, payload 700 + blob 64)

| Dataset | Source | Peak (load) | After commit | After checkpoint | After close | After reopen |
|---|---:|---:|---:|---:|---:|---:|
| narrow 100k | 6.6 MB | 35 MB | 24 MB | 20 MB | 19 MB | 19 MB |
| narrow 1M | 66 MB | 177 MB | 42 MB | 31 MB | 22 MB | 22 MB |
| wide 100k | 80.5 MB | 189 MB | 31 MB | 25 MB | 23 MB | 23 MB |
| wide 1M | 805 MB | **1,715 MB** | 73 MB | 59 MB | 40 MB | 40 MB |

Steady state is bounded and small; the transaction working set is not. The row source is re-materialized
on each write transaction, so committing in batches does not remove the table-sized peak (1M narrow:
single transaction 177 MB, 100k-row commits 129 MB, 10k-row commits 142 MB).

### 3.2 Peak scaling with dataset size (one transaction, wide)

| Rows | Source | Peak RSS | Peak / source | Ingest | Checkpoint | Final DB |
|---:|---:|---:|---:|---:|---:|---:|
| 100k | 80.5 MB | 189 MB | 2.3× | 0.37 s | 0.06 s | 82 MB |
| 1M | 805 MB | 1,715 MB | 2.1× | 3.67 s | 0.47 s | 823 MB |
| 3.5M | 2.95 GB | 5,960 MB | 2.0× | 12.7 s | 1.64 s | 2.88 GB |
| 17.8M | 15.0 GB | **30,242 MB** | 2.0× | 64.5 s | 9.3 s | 14.64 GB |

The 15 GB run took 98.7 s wall, 180,369 rows/s, 145 MB/s source throughput, 97.7% CPU, peak WAL
14.70 GB. It required ~31 GB of RAM and ~31 GB of transient disk (DB + WAL). This is not bounded memory
and is not a dataset larger than RAM on the audit host, but it would not fit on a 32 GB machine.

### 3.3 `bulk_load_rows` per-call memory

| Rows in one call | Peak RSS | Per row |
|---:|---:|---:|
| 250k | 1,678 MB | 6.7 KB |
| 500k | 3,336 MB | 6.7 KB |
| 1M | 6,653 MB | 6.7 KB |

Ten 100k calls at 1M rows peak at 779 MB (per-call), confirming the per-row overhead is a property of
the call, not the harness. `prepared_batch` uses ~0.18 KB/row at 1M narrow rows.

### 3.4 Constrained-memory probes

| Dataset | Limit | Result |
|---|---:|---|
| 1M wide (805 MB source) | 1 GB address space (`ulimit -v`) | Failed: `failed to reserve 1 entries for dense chunk ranges: ... memory allocator returned an error` (exit 101) |
| 3.5M wide (2.95 GB source) | 3 GB address space | Aborted: `memory allocation of 65536 bytes failed` (SIGABRT) |

These establish that the engine cannot process a dataset of roughly its own size under a memory limit
of that size. No test was run with a dataset "substantially larger than RAM" because the audit host has
62 GiB and the measured ratio is ~2×; a 15 GB dataset already needs 31 GB.

## 4. Index and constraint construction

### 4.1 Index build (1M narrow rows, existing table, fresh DB per kind)

| Index | Build | Peak RSS | Retained after build |
|---|---:|---:|---:|
| unique B-tree | 0.93 s | 181 MB | 107 MB |
| non-unique B-tree | 0.94 s | 145 MB | 71 MB |
| composite B-tree | 1.05 s | 153 MB | 79 MB |
| trigram | 2.52 s | 269 MB | 198 MB |
| `ANALYZE` | 0.31 s | 86 MB | 88 MB |

100k-row medians: unique 90.8 ms, non-unique 84.4 ms, composite 89.5 ms, trigram 266 ms, `ANALYZE`
31 ms.

Builds are in-memory (ENG-006); retained RSS grows with rows × indexes. There is no external sort or
temporary-file spill.

### 4.2 Constraint validation

| Constraint / rows | Method | Time | Peak RSS |
|---|---|---:|---:|
| FK, 1M children | `ALTER TABLE ADD CONSTRAINT` | 1.56 s | 266 MB |
| FK, 300k children + 1 invalid | `ALTER TABLE ADD CONSTRAINT` | 0.16 s (fails) | 94 MB |
| CHECK, 300k | `ALTER TABLE ADD CONSTRAINT` | 3.67 s | 94 MB |
| CHECK, 100k (3 reps) | `ALTER TABLE ADD CONSTRAINT` | 967 ms median | 44 MB |
| UNIQUE, 2k | `ALTER TABLE ADD CONSTRAINT` | 1.30 s | 12 MB |
| UNIQUE, 5k | `ALTER TABLE ADD CONSTRAINT` | 8.24 s | 13 MB |
| UNIQUE, 10k | `ALTER TABLE ADD CONSTRAINT` | 32.2 s | 15 MB |
| UNIQUE, 30k | `ALTER TABLE ADD CONSTRAINT` | >60 s (timeout) | — |

Failed FK validation leaves the database consistent: `PRAGMA integrity_check` = `ok`, existing rows
(including the invalid one) preserved, subsequent writes succeed, and the constraint is absent
(`results/indexes.jsonl`, `build=failed` record).

## 5. Query execution

Datasets: `q100k` and `q1m` (narrow, no secondary indexes, checkpointed). p50/p95 are across the
repetitions in one process; peak RSS is the process peak.

| Query | Rows | 100k p50 | 100k peak | 1M p50 | 1M peak |
|---|---:|---:|---:|---:|---:|
| `SELECT *` (full scan) | all | 51.5 ms | 48 MB | 672 ms | 368 MB |
| PK point lookup (`WHERE id = $1`, 1000 probes) | 1 | 0.062 ms | 11 MB | 0.124 ms | 11 MB |
| keyset, no ORDER BY (`WHERE id > $1 LIMIT 100`) | 100/page | 0.35 ms | 11 MB | 0.37 ms | 11 MB |
| keyset with ORDER BY | 100/page | 339 ms | 63 MB | **3,435 ms** | 368 MB |
| `ORDER BY score LIMIT 100` | 100 | 333 ms | 25 MB | **3,280 ms** | 142 MB |
| `ORDER BY score` (full sort, no LIMIT) | all | **154 ms** | 42 MB | not measured | — |
| `OFFSET` page (offset 0/100/1000, 100 rows) | 100 | p50 616 ms, max 3,156 ms | 48 MB | p50 6,263 ms, max **31,959 ms** | 369 MB |
| `GROUP BY flag` (2 groups) | 2 | 48 ms | 12 MB | 454 ms | 12 MB |
| `GROUP BY name` (1M groups) | 10 | 122 ms | 54 MB | 1,411 ms | 435 MB |
| `SELECT DISTINCT flag` | 2 | 43 ms | 12 MB | 431 ms | 12 MB |

Key observations:

1. Point reads are excellent: 62–124 µs at 1M rows.
2. Full scans are ~1.5M rows/s and materialize the whole result (368 MB at 1M rows).
3. **Ordered results are the failure mode.** `ORDER BY … LIMIT 100` is ~3.3 s at 1M rows. At 100k,
   the same query takes 333 ms while sorting all 100k rows without LIMIT takes 154 ms — returning
   fewer rows is slower than returning all of them. The bounded top-K push is O(n·k)
   (`exec/mod.rs:10665-10697`).
4. Deep `OFFSET` is quadratic: 31.96 s for 100 rows at offset 1,000 of 1M. This is worse than the
   `ORDER BY` cost alone.
5. Keyset without `ORDER BY` is the only fast page shape (0.37 ms), but it relies on `IndexRangeScan`
   returning PK order; that ordering is not a documented SQL guarantee.
6. `GROUP BY`/`DISTINCT` materialize their working sets; 1M distinct groups used 435 MB.

### 5.1 Cursor and streaming validation

- Rust: `QueryResult::rows()` returns a slice of a fully materialized `Vec<QueryRow>`. There is no
  `next_row`/cursor API. "Time to first row" equals the full query time (measured as the query time
  above).
- C ABI: `ddb_stmt_step` runs the entire query before the first step (`c_api.rs:3568`); it advances an
  index into the materialized result. `ddb_stmt_fetch_row_views` caps rows handed to the caller but not
  engine memory.
- Multiple simultaneous cursors: possible at the statement-handle level, but each holds its own
  materialized `QueryResult`; memory multiplies.
- Cursor cleanup: `ddb_stmt_free` / `drop(QueryResult)`.

## 6. Index/constraint/deferred-index sequencing

| Path | 100k ready time | 1M ready time | Notes |
|---|---:|---:|---|
| Load with 3 indexes present (`prepared_batch`) | 0.48 s | 2.65 s (+verify) | Incremental index maintenance per row. |
| Load without indexes, then create 3 | 0.14 s load + ~0.27 s builds | 0.9 s load + ~2.9 s builds | Lower load memory (35 MB vs 65 MB at 100k). |
| Load with `bulk_load` then index | 0.66 s + builds | 5.3 s + builds | Bulk load rebuilds PK index internally anyway. |

Deferred index construction is not an engine feature; it is the application-level sequence
"create table without indexes → load → `CREATE INDEX`". It works, is faster for large loads, and
reduces memory, but there is no atomic "indexes valid" marker. The index is usable immediately after
`CREATE INDEX` returns; there is no window in which the planner can see a partially built index because
the DDL is synchronous.

## 7. Durability and crash recovery

SIGKILL of the writer process; the OS stayed up. The first pass used an invalid writability probe (an
oversized integer literal was rejected by the auto-increment cast, not by corruption); the matrix was
re-run with a valid probe and `results/crash.jsonl` contains the corrected run.

| Crash point | Rows requested | Rows after reopen | Journal rows | Integrity | Writable | Recovery open |
|---|---:|---:|---:|---|---:|---:|
| After commit, before external journal write (`tx_commit --journal`) | 100,000 | 100,000 | **1** | ok | yes | 13.4 ms |
| Before commit (`tx_abort`) | 100,000 | 0 | absent | ok | yes | 0.4 ms |
| Mid batched import (killed 32 ms after first commit) | 500,000 | 10,000 (exactly one batch) | — | ok | yes | 1.3 ms |
| Mid checkpoint (1M rows) | 1,000,000 | 1,000,000 | — | ok | yes | 94.3 ms |
| Mid `CREATE INDEX` (1M rows) | 1,000,000 | 1,000,000 | — | ok | yes | 0.4 ms |
| Mid FK validation (1M rows) | 1,000,000 | 1,000,000 | — | ok | yes | 0.5 ms |

Conclusions:

- Committed transactions survive SIGKILL; uncommitted work is discarded.
- A row written to `_import_journal` in the **same transaction** as the data commits atomically with
  it. This is sufficient for crash-safe resumable imports without engine changes.
- DDL (index creation, constraint addition) is atomic: after a kill, the object is absent and the data
  is intact.
- Recovery time was bounded by WAL replay (94 ms after a mid-checkpoint kill at 1M rows).
- **Not tested:** OS crash or power loss. `WalSyncMode::Full` is the documented guarantee, but no
  physical power-cut test was performed. Do not claim empirical power-loss durability from this audit.

## 8. Concurrency and process coordination

Cross-process, on-disk database, `ProcessCoordinationMode::Auto`. Writer = separate process; readers =
separate processes; each reader executes point lookups plus a periodic `COUNT(*)`.

| Scenario | Writer result | Reader result |
|---|---|---|
| Writer only, 50k rows / 50 commits | 1.097 s, p50 commit 16.8 ms | — |
| 1 writer + 2 readers | 1.108 s, p50 17.0 ms | 42–44k queries each, 0 errors, p50 0.045 ms, p95 0.057 ms, p99 0.065 ms, max 2.8 ms; each reader observed the row count grow **100,000 → 150,000** during the run |
| 1 writer + 1 long reader holding a snapshot | 1M rows / 100 commits in 9.56 s | 392k queries, 0 errors, p95 0.052 ms |
| Readers during `ALTER TABLE ADD COLUMN` | writer p95 54.6 ms | count 100k → 130k, `describe_table` columns 5 → 6, 0 errors, max latency 35–56 ms |
| Readers during `CREATE INDEX` (100k) | index 83.7 ms | max latency 0.31 ms, 0 errors |
| Readers during FK validation (1M child rows) | `ALTER TABLE` 1.39 s | 113,801 queries, 0 errors, p50 0.062 ms, max 0.337 ms |
| Two writers started simultaneously | writer 1: 20k rows in 318 ms; writer 2: **failed immediately** with `transaction conflict: WAL advanced from 0 to 77157` | — |
| Writer killed while readers stay connected | killed; 114k committed rows | readers continued, 0 errors; reopen 1.4 ms; integrity ok |

Conclusions:

- One-writer / many-readers **is supported** across processes. Readers are not blocked by sustained
  ingestion and observe committed data: both readers saw `COUNT(*)` advance from 100,000 to 150,000
  during the writer's 50k-row run with zero errors.
- A schema change (`ALTER TABLE`) briefly blocks readers: max 35–56 ms in this test. Adding an FK
  over 1M existing rows (1.39 s) did not measurably block readers (max 0.337 ms). Readers'
  `describe_table` refreshed from 5 to 6 columns without reopening the handle. `CREATE INDEX` did not
  measurably block readers.
- A second concurrent writer does **not** queue or wait cleanly; it fails with a transaction conflict.
  The application must guarantee a single writer (or route all writes through one process/queue).
- Long readers pin the WAL. With a 1M-row writer and a 15 s snapshot: WAL grew to 80 MB;
  `checkpoint_wal()` while the reader held returned `Ok` in 0.028 ms but did not reclaim; after release,
  checkpoint truncated to 32 B in 89 ms.
- `StorageInfo::active_readers` and `wal_file_size` are the observable signals; there is no
  "checkpoint skipped" return value.

## 9. Official CLI ingestion

CSV, `Full` sync, default 4 MiB cache, `bulk-load` (`--batchSize 10000`), fresh database per run.

| Rows | CSV | Wall | Max RSS | Rows/s | Final DB |
|---:|---:|---:|---:|---:|---:|
| 100,000 | 4.3 MB | 0.33 s | 59 MB | 303k | 6.2 MB |
| 1,000,000 | 44 MB | 3.19 s | 415 MB | 313k | 62 MB |
| 5,000,000 | 227 MB | 16.52 s | **2,014 MB** | 303k | 316 MB |

- `--disableIndexes`: 0.46 s vs 0.46 s (no effect).
- `import` (always checkpoints): 0.34 s at 100k vs `bulk-load` 0.33 s.
- Parsing is fully materializing: `fs::read_to_string` + `Vec<Vec<Value>>`
  (`crates/decentdb-cli/src/commands/mod.rs:6976-6991`).
- CSV only; no JSON import; no quoted multi-line fields; no delimiter/BOM handling.
- No progress output (only the final count), no cancellation, no transaction-boundary flag.
- Not reusable as a library: the crate has only a `[[bin]]`, no `lib.rs`, and `publish = false`.

The CLI reaches ~300k rows/s, faster than the harness's `bulk_load` at the same batch size (151k
rows/s) because it calls `bulk_load_rows` once with the whole file and therefore pays the PK-index
rebuild once. Memory is ~9× the CSV size.

## 10. Profiling

`perf record -e cycles:u -F 499`, release binary with debug info. Saved reports:
`results/perf_sort.txt`, `results/perf_order_by_id.txt`, `results/perf_bulk_load.txt`,
`results/perf_prepared_batch.txt`.

### 10.1 `ORDER BY score LIMIT 100`, 1M rows (3.28 s)

| Symbol | Overhead |
|---|---:|
| `exec::expressions::coerce_comparison_pair` | 39.2% |
| `exec::expressions::compare_values_with_runtime_collation` | 16.9% |
| `exec::compare_query_rows_by_projection_order` | 13.3% |
| `exec::push_bounded_projection_ordered_query_row` | 8.4% |
| `Value::clone` | 5.9% |
| `exec::expressions::compare_values` | 5.0% |

98% of samples are in the bounded top-K comparison path. This is CPU-bound, single-threaded, and
algorithmic (O(n·k)), not I/O-bound.

### 10.2 `bulk_load` 1M rows (19 s)

| Symbol | Overhead |
|---|---:|
| `record::row::Row::decode` | 14.0% |
| `Value::text_from_bytes` | 10.6% |
| `manifest::DensePagedRowDirectory::entry_at` | 8.8% |
| `manifest::TablePageManifest::row_at_position` | 5.7% |
| `cfree` | 5.5% |
| `storage::checksum::crc32c_hw` | 4.8% |
| `malloc` | 4.5% |
| `exec::indexes::build_runtime_index` | 3.2% |

Row decode/UTF-8 validation and repeated paged-directory traversal dominate; PK-index rebuild is 3.2%
on its own despite no user indexes.

### 10.3 `prepared_batch` 3M rows (narrow, no indexes)

| Symbol | Overhead |
|---|---:|
| `__memmove_avx_unaligned_erms` | 10.5% |
| `_int_malloc` | 5.0% |
| `exec::dml::cast_prepared_owned_value` | 4.3% |
| `apply_prepared_simple_insert_candidate...` | 3.5% |
| `Row::decode` | 3.4% |
| `DensePagedRowDirectory::entry_at` | 3.3% |
| `Row::encode_values_into_with_overflow` | 3.2% |
| `Value::text_from_bytes` | 3.0% |
| `cfree` | 2.8% |

The fast path is allocation/memory-bandwidth bound (memmove + malloc/cfree/realloc ≈ 20%), not
synchronization-bound. CPU utilization was 96–101% (one core). Parallelizing index builds or
validation would not address this; reducing per-row allocation/encoding would.

## 11. Skipped or incomplete measurements

| Item | Status | Reason |
|---|---|---|
| Individual inserts in individual transactions at 100k/1M | Skipped | 10k smoke run showed ~82k rows/s including setup; one fsync per row under `Full` is not a competitive strategy and would take minutes at 1M. |
| Byte-based batch limits for wide rows | Partially covered | Wide runs use 100k-row batches at ~800 B/row; no explicit byte-limit sweep. |
| 15 GB with indexes | Skipped | Indexes would add tens of GB of RAM on top of the 31 GB measured without indexes. |
| Cold-cache vs warm-cache 1M runs | Not isolated | Page cache state was not dropped between runs; the 15 GB run exceeded cache and is storage-influenced. |
| Multiple-table ENG-017 measurement | Not run | Source-path finding only; would need a second large table. |
| OS crash / power loss | Not tested | Only process SIGKILL. Full-sync durability is documented, not empirically power-cut verified. |
| Same-process multi-handle concurrency | Not run | Cross-process (the proposed architecture) was the priority. |
| Incremental BLOB retrieval | Not applicable | API does not exist. |
| C ABI typed-batch throughput | Not benchmarked | C ABI path exists; Rust `prepared_batch` is the relevant embedding API and was measured. |

## 12. Interpretation

- The engine's fast path is genuinely fast: ~844k rows/s for plan-once inserts without indexes,
  ~377k rows/s with three indexes, 62–124 µs point reads, 0.37 ms keyset pages.
- The engine's slow paths are catastrophically slow and are exactly the ones the proposal's
  architecture relies on: ordered result pages, `OFFSET`, deferred unique constraints, and
  `bulk_load_rows`.
- Memory is proportional to the dataset during a write transaction (~2× source for wide rows,
  ~6.7 KB/row for `bulk_load_rows`). It is not constant-RSS ingestion.
- Correctness/durability under process crash is solid, and atomic application metadata in the same
  transaction works.
