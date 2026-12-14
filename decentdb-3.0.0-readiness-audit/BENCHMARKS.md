# BENCHMARKS — methodology, results, and interpretation

All numbers are from the audit host described in `environment.json`. The
released engine is an archived `v3.0.0` tree built into
`.tmp/target-v3.0.0/release`; HEAD is the checked-out tree built into
`target/release`. Both use `--release` (`opt-level=3`, no LTO) and
`WalSyncMode::Full` unless a row explicitly says otherwise. Every ingest starts
from a fresh database. Source rows are generated one at a time with a
deterministic splitmix64 seed (42); the harness never holds the dataset.

## 1. Datasets and schemas

| Name | Columns | Row width (source) | Rows used |
|---|---|---:|---:|
| narrow | `id INT64 PK, name TEXT, flag BOOL, score FLOAT64, note TEXT?` | ~69 B | 10k, 100k, 1M, 10M |
| wide | `id INT64 PK, uid UUID, title TEXT, body TEXT, amount DECIMAL, created TIMESTAMP, active BOOL, payload BYTEA, tag TEXT?`, body ~700 B, blob 64 B | ~845 B | 100k, 1M, 3.5M, 17.8M |
| fk | `parent(id PK,label)`, `child(id PK,parent_id,payload)` | ~60 B | 1M |

Index configurations:

- `none`: primary key only.
- `pre`: three secondary indexes created before load
  (unique `name`/`uid`, non-unique `score`/`created`, composite `(flag,score)`/
  `(active,created)`).
- `deferred`: load with no secondary indexes, then `CREATE INDEX` the same
  three after load.
- Constraint variants: `--enforce_fk` adds the FK before load; `--enforce_check`
  adds `CHECK (score >= 0)` before load; `unique_constraint` and `fk` use
  `ALTER TABLE ADD CONSTRAINT` after load.

Engine configuration: `DbConfig::default()` = 4 MiB cache, `Full` sync,
`process_coordination=Auto`, paged row storage and deferred materialization on,
64 MiB/4096-page auto-checkpoint thresholds, 4096-byte pages. Temp dirs are
per-run and included in `temp_bytes`.

## 2. How measurements are taken

- The isolated harness is in `scripts/harness`; it depends on the engine by path
  and uses only public Rust APIs.
- RSS is sampled every 20 ms from `/proc/self/status` (`VmRSS`) plus the
  process `VmHWM`; peak is the maximum of the samples and HWM.
- CPU is `getrusage(RUSAGE_SELF)` user+sys divided by wall time.
- `ingest_ms` is the timed ingest phase; `wall_ms` includes open/schema,
  checkpoint, count verification, index verification, and close. Throughput
  tables use `ingest_ms` so index verification does not depress ingest numbers.
- CLI RSS is `/usr/bin/time -f %M` max RSS of the CLI child.
- The harness verifies row counts and calls `verify_index` for every index after
  each ingest. Verification is not part of `ingest_ms`.
- Repetitions: 3 for 10k/100k/1M prepared-batch and 100k index builds; single
  observations for the 3.5M/10M/15GB and CLI 5M runs, as labelled. Medians are
  reported where repetitions exist.

## 3. Ingestion — strategy comparison

### 3.1 Narrow, 100k and 1M rows, no secondary indexes

Median ingest; peak RSS; v3.0.0 / HEAD.

| Strategy | 100k v3.0.0 | 100k HEAD | 1M v3.0.0 | 1M HEAD |
|---|---:|---:|---:|---:|
| `prepared_batch` (one txn) | 0.10 s / 35 MB | 0.11 s / 35 MB | **0.92 s / 177 MB** | **0.99 s / 177 MB** |
| `txn_handle` (per-row in txn) | — | — | 1.16 s / 177 MB | 1.13 s / 177 MB |
| `txn_batches` 100k commits | 0.19 s / 31 MB | 0.20 s / 33 MB | **1.43 s / 130 MB** | **1.45 s / 130 MB** |
| `txn_sql` (SQL per row in txn) | 0.99 s / 38 MB | 1.07 s / 38 MB | — | — |
| `bulk_load` 10k calls | 0.77 s / 96 MB | 1.02 s / 96 MB | 17.85 s / 206 MB | 10.32 s / 205 MB |
| `bulk_load` 100k calls | 0.62 s / 683 MB | 0.63 s / 683 MB | 4.93 s / 788 MB | 4.36 s / 786 MB |
| `bulk_load_single` | — | — | 5.97 s / **6,654 MB** | 6.22 s / **6,653 MB** |
| `autocommit` per row | 37.65 s / 35 MB (10k) | — | — | — |

The fast path is `prepared_batch`; `txn_batches` is slightly slower but peaks
lower at 1M. `bulk_load_single` is memory-prohibitive (6.7 KB/row).

### 3.2 Narrow, three secondary indexes pre-created

| Strategy | v3.0.0 100k | HEAD 100k | v3.0.0 1M | HEAD 1M |
|---|---:|---:|---:|---:|
| `prepared_batch` | 0.31 s / 61 MB | 0.29 s / 61 MB | **2.99 s / 417 MB** | **3.19 s / 417 MB** |
| `txn_batches` 100k commits | — | — | — | 3.71 s / 418 MB |
| `bulk_load` 10k calls | 1.58 s / 143 MB | 1.56 s / 144 MB | **136.84 s / 637 MB** | **33.90 s / 652 MB** |
| `bulk_load` 100k calls | 0.81 s / 705 MB | 1.00 s / 706 MB | 17.45 s / 1,203 MB | 10.20 s / 1,213 MB |

3.0.0's 136.8 s at 100 × 10k calls is the per-call index rebuild; HEAD's 33.9 s
is incremental maintenance, still slower than prepared_batch because each call
reloads the table.

### 3.3 Bulk-load batch-size tradeoff (100k narrow rows)

| Batch | v3.0.0 none | HEAD none | v3.0.0 pre | HEAD pre |
|---:|---:|---:|---:|---:|
| 256 | 10.57 s / 41 MB | 4.93 s / 41 MB | 43.65 s / 88 MB | 11.49 s / 90 MB |
| 1,000 | 2.53 s / 43 MB | 1.32 s / 41 MB | 14.50 s / 88 MB | 3.23 s / 91 MB |
| 10,000 | 0.77 s / 96 MB | 1.02 s / 96 MB | 1.58 s / 143 MB | 1.56 s / 144 MB |
| 50,000 | 0.50 s / 358 MB | 0.52 s / 358 MB | 0.79 s / 394 MB | 0.92 s / 395 MB |
| 100,000 | 0.62 s / 683 MB | 0.63 s / 683 MB | 0.81 s / 705 MB | 1.00 s / 706 MB |

Memory grows ~6.8 KB per row in the call slice; larger batches are faster but
not free. 10k is the knee for narrow rows on this host.

### 3.4 Deferred indexes and FK/CHECK-enforced loads

| Case | v3.0.0 | HEAD |
|---|---:|---:|
| 1M load, no indexes, then 3 indexes | 4.98 s load + 2.16 s build / 787 MB | 6.00 s load + 2.94 s build / 787 MB |
| 1M FK schema, `prepared_batch` | 0.79 s / 141 MB | 0.84 s / 141 MB |
| 1M FK schema, `bulk_load` 10k | 17.57 s / 207 MB | 8.63 s / 196 MB |
| 1M FK declared before load, `txn_batches` | — | 1.53 s / 133 MB |
| 1M CHECK declared before load, `txn_batches` | — | **11.50 s / 131 MB** |

Deferred index construction is one build and is much cheaper than loading with
indexes on 3.0.0. FK validation is cheap; CHECK is ~8× insert cost.

## 4. Ingestion — scale and memory

### 4.1 Narrow scale (HEAD unless noted)

| Rows | Strategy | Ingest | Peak RSS | WAL peak | DB |
|---:|---|---:|---:|---:|---:|
| 1M | `txn_batches` 100k | 1.45 s | 130 MB | 80 MB | 72 MB |
| 10M | `txn_batches` 100k | 62.16 s | 1,155 MB | 740 MB | 718 MB |
| 10M | `txn_batches` 100k, 3 indexes | 91.35 s | 3,393 MB | 740 MB | 718 MB |

### 4.2 Wide (3.5M rows, 2.95 GB source)

| Strategy | v3.0.0 | HEAD |
|---|---:|---:|
| `prepared_batch`, one transaction | 14.11 s / 5,960 MB / 2.90 GB WAL | 20.69 s / 5,960 MB / 2.89 GB WAL |
| `txn_batches` 100k, checkpoint at end | — | 81.40 s / 3,351 MB / 3.04 GB WAL |
| `txn_batches` 100k, checkpoint every batch | 76.38 s / 3,074 MB / 96 MB WAL | 82.61 s / 3,072 MB / 96 MB WAL |
| `txn_batches` 10k, checkpoint at end (HEAD) | — | terminated after 7 min at >3 GB RSS; no completion |

Checkpointing every batch bounds WAL to ~96 MB at no measurable time cost, but
does **not** bound table working-set memory (~3 GB).

### 4.3 15 GB scale (v3.0.0)

17.8M wide rows (15.02 GB source), `txn_batches` with 1M-row commits and a
checkpoint after every commit:

- ingest: **265.23 s**, 67.1k rows/s, 48.8 MB/s;
- peak RSS: **15,801 MB** (15.4 GiB; ~1.05× source);
- WAL peak: 832 MB; final DB: 15.35 GB;
- CPU: 95.8% of one core;
- total wall including PK verification: 293.5 s.

### 4.4 Constrained memory

`ulimit -v 2097152` (2 GiB address space), 3.5M wide, 100k commits + checkpoint
every batch:

- v3.0.0 and HEAD both fail at ~2.2M rows with
  `failed to reserve 2200000 entries for dense row locators: memory allocation
  failed because the memory allocator returned an error`.

The unconstrained peak is 3.07–3.08 GB, so a 3 GB table cannot be processed in
a 2 GiB process even with explicit WAL checkpoints.

### 4.5 Lifecycle memory (HEAD; v3.0.0 is equivalent)

| Dataset | Peak during one txn | After commit | After checkpoint | After reopen |
|---|---:|---:|---:|---:|
| narrow 100k | 36 MB | 26 MB | 21 MB | 20 MB |
| narrow 1M | 177 MB | 43 MB | 32 MB | 23 MB |
| wide 100k | 189 MB | 32 MB | 25 MB | 23 MB |
| wide 1M | 1,715 MB | 74 MB | 60 MB | 40 MB |

WAL stayed at the 16 MiB preallocation during the uncommitted transaction and
grew to 832 MB at commit for wide 1M, then truncated to 32 B at checkpoint.
Steady-state after reopen is small; the peak is the write working set.

## 5. Index and constraint performance

### 5.1 Index build (same at both revisions within noise)

| Index | 100k | 1M | 1M peak |
|---|---:|---:|---:|
| unique B-tree | 0.08–0.10 s | 0.82–0.88 s | 178 MB |
| non-unique B-tree | 0.08 s | 0.90–0.95 s | 144 MB |
| composite B-tree | 0.08 s | 1.00–1.09 s | 152 MB |
| trigram | 0.17 s | 1.55–1.59 s | 264 MB |
| `ANALYZE` | 0.03 s | 0.27 s | 86 MB |

3.5M wide (v3.0.0, existing table): unique 9.56 s / 3,045 MB; trigram (after
unique) 17.48 s / 3,760 MB. CPU ~98–99% of one core. No external sort or
temporary spill.

### 5.2 Constraints

| Operation | v3.0.0 | HEAD |
|---|---:|---:|
| FK validation, 1M rows | 1.45 s / 260 MB | 1.47 s / 260 MB |
| FK validation failure, 300k + bad row | 0.13 s, failure, DB consistent/writable | 0.14 s, same |
| CHECK validation, 300k rows | 3.36 s / 92 MB | 3.54 s / 92 MB |
| UNIQUE constraint, 2k | 1.33 s | 0.004 s |
| UNIQUE constraint, 5k | 8.31 s | 0.006 s |
| UNIQUE constraint, 10k | **33.76 s** | **0.010 s** |

3.0.0 UNIQUE is O(n²); 10k is already 34 s. Use `CREATE UNIQUE INDEX` (1M in
0.88 s) instead.

## 6. Query execution and paging

Narrow 1M rows, no secondary indexes, HEAD/v3.0.0:

| Query | v3.0.0 | HEAD | Peak RSS (both) |
|---|---:|---:|---:|
| Full scan | 548 ms | 523 ms | 364 MB |
| `SELECT ... LIMIT 100` | 0.85 ms | 0.90 ms | 12 MB |
| Point lookup | 0.137 ms p50 | 0.120 ms p50 | 11 MB |
| `ORDER BY score DESC LIMIT 100` | 1,506 ms | 1,316 ms | 141–206 MB |
| `ORDER BY score` (all) | 1,905 ms | 2,172 ms | 286 MB |
| `GROUP BY flag` | 427 ms | 536 ms | 12 MB |
| `GROUP BY name LIMIT 10` | 1,398 ms | 1,804 ms | 435 MB |
| `DISTINCT flag` | 368 ms | 352 ms | 12 MB |
| `OFFSET 1000 LIMIT 100` (max) | **12,478 ms** | **580 ms** | 364 MB |
| Keyset with `ORDER BY id` | 1,633 ms/page | 620 ms/page | 364 MB |
| Keyset without `ORDER BY` | 0.554 ms/page | 0.547 ms/page | 12 MB |
| Join (10k rows) | 251 ms | 244 ms | 75 MB |
| Wide scan (1M wide rows) | 1,689 ms | 1,676 ms | 872 MB |

The full scan/wide scan numbers are the materialized `QueryResult`; `LIMIT`
avoids it. The explicit `ORDER BY id` keyset path is ~1,000× slower than the
implicit PK order and materializes the table.

## 7. Concurrency and process coordination

Cross-process, `process_coordination=auto`, one writer + N reader processes,
100k preload + 50k writer rows / 50 commits:

| Scenario | v3.0.0 | HEAD |
|---|---:|---:|
| writer only | 1,151 ms | 1,116 ms |
| 1 reader | 1,175 ms; 39,785 q; p95 0.060 ms | 1,225 ms; 44,008 q; p95 0.059 ms |
| 2 readers | 1,176 ms; 36,617/36,370 q; 0 errors | 1,192 ms; 40,376/41,628 q; 0 errors |
| 4 readers | 1,178 ms; 29–31k q each; 0 errors | 1,155 ms; 33–34k q each; 0 errors |
| DDL under 2 readers | writer 1,798 ms; reader max 140 ms | writer 2,004 ms; reader max 176 ms |
| Index build under 2 readers | 73 ms; reader max 1.1 ms | 75 ms; reader max 0.59 ms |
| Two writers | second fails: `transaction conflict: WAL advanced` | same |
| Writer SIGKILL while readers | readers continue; reopen integrity ok | same |
| Long reader (1M writer rows) | WAL pinned at 80 MB; held checkpoint 0.04 ms | WAL 80 MB; held checkpoint 0.19 ms |
| Checkpoint after reader drains | 100.6 ms to 32 B | 99.0 ms to 32 B |

Readers see commits (counts 100k→150k). DDL briefly blocks readers; index build
does not. A held reader pins WAL; a checkpoint silently does nothing. One writer
must be enforced by process ownership.

## 8. Durability and crash recovery

SIGKILL tests, disposable databases, reopen + `PRAGMA integrity_check` + count
+ index verification + write test:

| Kill point | v3.0.0 result | HEAD result |
|---|---|---|
| after commit, before external journal | 100k rows + journal row survive; integrity ok; recovery 13.1 ms | 100k + journal; 12.9 ms |
| before commit | 0 rows; integrity ok; 0.44 ms | 0 rows; 0.52 ms |
| after first 10k batch | 10k committed rows; 1.33 ms | 20k committed rows; 2.15 ms |
| mid-checkpoint (1M) | 1M rows; 96 ms | 1M; 96.5 ms |
| mid-index-build (1M) | 1M; 0.50 ms | 1M; 0.47 ms |
| mid-FK-validation (1M) | 1M; 0.49 ms | 1M; 0.45 ms |

All recovered databases were writable, unique/PK indexes verified, and the
failed-validation case left the constraint absent with consistent data. This is
process-crash durability with the OS running; no power-loss/OS-crash test was
performed.

The atomic journal test is the important one: a `_import_journal` row inserted
in the same transaction as the data is present after the crash. No external
journal is needed for resume; a duplicate-row window cannot occur if the
journal row and data commit atomically.

## 9. Official CLI vs direct Rust

| Rows | v3.0.0 CLI | v3.0.0 RSS | HEAD CLI | HEAD RSS | Direct `txn_batches` 1M (HEAD) |
|---:|---:|---:|---:|---:|---:|
| 100k | 0.47 s | 58 MB | 0.47 s | 33 MB | 0.20 s / 33 MB |
| 1M | 4.38 s | 405 MB | 9.04 s | 126 MB | 1.45 s / 130 MB |
| 5M | 16.78 s | **1,964 MB** | **163.00 s** | 777 MB | not run (1M 1.45 s; 10M 62 s) |

3.0.0 is faster but materializes; HEAD is memory-lighter but superlinear because
it calls `bulk_load_rows` every 10k rows. The direct `prepared_batch` path is
faster than both and lower-memory than 3.0.0. The CLI has no library surface.

## 10. Profiling

`perf record -e cycles:u` on HEAD:

**`ORDER BY score DESC LIMIT 100`, 1M rows** (`results/head/perf_sort.txt`):

- 23.7% `coerce_comparison_pair`
- 21.0% `__memmove_avx_unaligned_erms`
- 10.7% `compare_values_with_runtime_collation`
- 5.1% `Value::clone`
- 4.6% sort closure
- 4.6% table-payload row visit
- 3.2% `Row::decode`

This is CPU/memory-bandwidth-bound in comparison/coercion and copying, not
storage I/O. A parallel sort would have to address the comparison/coercion and
copy volume, not just thread count.

**`txn_batches`, 1M narrow** (`results/head/perf_ingest.txt`):

- 13.3% unresolved (kernel/loader)
- 8.1% `memmove`
- 6.8% CRC32C
- 4.4% `cast_prepared_owned_value`
- 4.3% prepared-insert apply
- 3.8% dense paged directory build
- 3.0% `Row::decode`, 2.6% cursor read, 2.6% malloc, 2.5% directory entry,
  2.3% memcmp, 2.3% text decode

Ingest is CPU/syscall-bound with WAL checksums, page copying, and row
materialization; there is no single hotspot that parallelization would remove.

## 11. Skipped or incomplete measurements

- 3.5M-wide `txn_batches` with 10k commits (HEAD) was terminated after 7 minutes
  at >3 GB RSS; the 100k result is reported instead.
- 15 GB was run only for v3.0.0 with 1M-row commits + per-batch checkpoints; HEAD
  was not run at 15 GB (same prepared-batch path; 10M/3.5M HEAD numbers are
  reported).
- Index builds at 15 GB were not run; 3.5M-wide and 1M numbers are reported.
- OS crash/power loss was not tested; only SIGKILL with the OS running.
- Cold-cache measurements were not taken; the host page cache and btrfs
  compression make I/O numbers warm-cache. Relative CPU/memory findings are
  unaffected; absolute MB/s may be optimistic.
- No 3-repeat runs for the 3.5M/10M/15GB scale points (single observations).
- No cross-host comparison; treat absolute numbers as this-host measurements.

## 12. Interpretation

1. The engine has a very good plan-once row insert path (`prepared_batch`) in
   both revisions: 1M rows/s-scale at 1M, 130–177 MB.
2. `bulk_load_rows` is the wrong tool: slice-sized input memory, per-call
   index rebuild in 3.0.0, and table reload per call.
3. The fundamental scale limit is the write path materializing the target table
   row source: memory is ~1× source (with checkpoints) and time grows
   superlinearly with the number of transactions. This is independent of batch
   size once the table dominates.
4. Checkpoints control WAL, not table RSS. A 2 GiB process cannot load a 3 GB
   table even with per-batch checkpoints.
5. Query results are materialized; paging must be application-driven. The fast
   keyset path requires omitting `ORDER BY id`, which is a SQL-semantics
   compromise; explicit `ORDER BY`/OFFSET is slow (especially in 3.0.0).
6. Cross-process one-writer/many-readers, crash recovery, atomic journaling,
   and schema refresh are strong and sufficient for the proposed worker/GUI
   split, with the read-only/cancellation caveats in `FINDINGS.md`.

