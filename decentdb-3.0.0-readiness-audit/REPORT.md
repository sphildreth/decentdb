# DecentDB 3.0.0 — Engine Performance and Architecture Readiness Audit

**Audit date:** 2026-12-09
**Released version audited:** 3.0.0, tag `v3.0.0`, commit `8290ddb` (2026-12-08)
**Checked-out tree:** branch `work/ddb-2026-12-sprint`, HEAD `5d7db4c` (`v3.0.0-10-g5d7db4c-dirty`)
**Previous baseline:** v2.18.0 (`38649b0`)
**Verdict:** **ENGINE WORK REQUIRED**

---

## 1. Executive summary

DecentDB 3.0.0 is a solid, durable embedded engine with an excellent row-at-a-time insert path, but
the belief that it corrected the v2.18.x bulk-import and index limitations is **not supported by the
source or by measurement**. The 3.0.0 release was a toolchain/benchmark-integrity release; the
bulk-load path is byte-identical to v2.18.0 (`git diff v2.18.0 v3.0.0 --
crates/decentdb/src/exec/bulk_load.rs` is empty), and the index-build/constraint-validation
algorithms are unchanged.

Of the ten historical findings:

| Status | Count |
|---|---:|
| FIXED | **0** |
| PARTIALLY FIXED | **1** (ENG-010) |
| NOT FIXED | **8** (ENG-001…008) |
| SUPERSEDED | **1** (ENG-009, by `prepared_batch`) |
| UNVERIFIED | **0** |

Nine additional material findings were discovered (ENG-011…019), including two that block the Decent
Bench rewrite's core goals:

1. **Ordered top-K is O(rows × limit).** `ORDER BY … LIMIT 100` at 1M rows takes **3.28 s**, and
   `ORDER BY … LIMIT 100` at 100k takes 333 ms while sorting all 100k rows without `LIMIT` takes only
   154 ms — returning fewer rows is slower. Deep `OFFSET` is worse: **31.96 s** for 100 rows at
   offset 1,000 of 1M. This breaks the results grid's paging model.
2. **Ingestion memory scales with the dataset, not the batch.** A 15 GB wide-row import peaked at
   **30.2 GB RSS** (~2× source); an 805 MB import failed under a 1 GB address-space limit. The
   proposal's "arbitrary size in constant RSS" property cannot be met on 3.0.0.

The good news is equally clear. `SqlTransaction::prepared_batch` is a genuinely fast, plan-once,
row-at-a-time API: **844k rows/s** at 1M rows without secondary indexes and **377k rows/s** with three
indexes. Cross-process one-writer/many-readers works: readers sustained 42–44k queries during a
50k-row ingest and 392k during a 1M-row ingest, with p95 ≈ 0.05 ms and zero errors. Point reads are 62 µs at 100k and 124 µs at 1M rows. SIGKILL tests at
six different crash points all reopened with `integrity_check = ok`, correct committed row counts, and
writable databases. A journal row committed in the same transaction as the data survives atomically —
so crash-safe resumable imports do **not** require an external journal or engine changes.

**Readiness:** the rewrite can be built on 3.0.0 only if it accepts ~2× source memory and abandons
ordered/large result paging at scale. Those are not acceptable constraints for a performance-first,
bounded-memory rewrite, so the verdict is **ENGINE WORK REQUIRED**, with the P0 items in §7.

---

## 2. Baseline and release distinction

- Working tree is dirty: 12 modified and 13 untracked paths, plus this audit directory. The uncommitted
  changes add `rekey`/TDE key rotation, backup/PITR, release tooling, and docs; they do not touch
  import, bulk-load, index, or ordered-query code.
- HEAD is 10 commits past the tag. Backup/PITR, quota/resource governance, JSONB, vector search, and
  TDE v2 exist **only after the tag** (`backup.rs` and `quota.rs` are absent at `v3.0.0`). They are
  explicitly excluded from capability claims.
- Hot-path parity with the tag: `exec/bulk_load.rs` is identical; `exec/ddl.rs` differs by one line
  (`"vector"` access method); `indexes.rs`/`constraints.rs` retain the in-memory build, clone, and
  unique-scan behaviors; `simple_queries.rs`'s ordered projection exists at the tag. Measurements
  therefore describe 3.0.0 behavior.
- The 3.0.0 changelog confirms the framing: toolchain modernization, benchmark-integrity fixes,
  `ORDER BY NULLS` semantics, coordination-sidecar fix. No storage/index performance work is claimed.

Hardware/software: AMD Ryzen 9 3900X (12C/24T), 62 GiB RAM, Fedora 45, kernel 7.3.8, btrfs on NVMe,
Rust 1.100.1, release build (`opt-level=3`, no LTO, debug info). Full details in `environment.json`.

---

## 3. Historical findings — one-line results

| ID | Status | Finding → current reality |
|---|---|---|
| ENG-001 | **NOT FIXED** | `bulk_load_rows(&[Vec<Value>])` still requires the full slice; measured **6.7 KB peak RSS per input row**. |
| ENG-002 | **NOT FIXED** | Unconditional `rebuild_indexes` per call; 100 × 10k calls over 1M indexed rows = **118 s** vs 2.65 s for `prepared_batch`. |
| ENG-003 | **NOT FIXED** | `disable_indexes` is never read; 1.58 s vs 1.58 s. |
| ENG-004 | **NOT FIXED** | Per-row `catalog.tables.get(...).cloned()` and `source_row.clone()` remain. |
| ENG-005 | **NOT FIXED** | `validate_existing_rows_with_staged_table` still deep-clones resident rows (`ddl.rs:1617-1623`). |
| ENG-006 | **NOT FIXED** | `build_runtime_index` builds in-memory maps; 3 indexes on 1M rows = 428 MB RSS. |
| ENG-007 | **NOT FIXED** | Sequential index build/validation; no rayon/worker pool; ~100% of one core. |
| ENG-008 | **NOT FIXED** | CLI `parse_csv_file` reads the whole file and collects all rows; 5M rows → 2.0 GB RSS. |
| ENG-009 | **SUPERSEDED** | `SqlTransaction::prepared_batch` is the existing plan-once API; no new API needed for throughput. |
| ENG-010 | **PARTIALLY FIXED** | Paged storage/deferred materialization are default and bound steady-state RSS, but write/index/DDL paths still materialize whole tables. |

Full evidence, line numbers, tests, and runtime data: `FINDINGS.md`.

---

## 4. Key performance results

### 4.1 Ingest (narrow, no secondary indexes, one transaction, `Full` sync)

| Rows | `prepared_batch` | `bulk_load` (10k batch) | `bulk_load_single` |
|---:|---:|---:|---:|
| 10k | 248k rows/s, 19 MB | — | — |
| 100k | **710k rows/s, 35 MB** | 151k rows/s, 94 MB | 94k rows/s, 706 MB |
| 1M | **844k rows/s, 177 MB** | 190k rows/s, 779 MB | 163k rows/s, **6,653 MB** |

With three secondary indexes, `prepared_batch` at 1M rows: 377k rows/s, 428 MB peak. Bulk-load with
256-row calls at 100k indexed rows: **2.4k rows/s** (42 s), versus 207k rows/s for `prepared_batch`.

### 4.2 Scale and memory (wide rows, ~845 B source per row)

| Rows | Source | Wall | Rows/s | Peak RSS | WAL peak | Final DB |
|---:|---:|---:|---:|---:|---:|---:|
| 100k | 80.5 MB | 0.58 s | 172k | 189 MB | 16 MB | 82 MB |
| 1M | 805 MB | 5.55 s | 180k | 1,715 MB | 832 MB | 823 MB |
| 3.5M | 2.95 GB | 19.1 s | 183k | 5,960 MB | 2.90 GB | 2.88 GB |
| 17.8M | 15.0 GB | 98.7 s | 180k | **30,242 MB** | 14.70 GB | 14.64 GB |

Steady state is bounded (1M wide drops to 40 MB after reopen), but the write transaction working set is
~2× source. Under `ulimit -v 1 GB`, an 805 MB dataset failed; under 3 GB, a 2.95 GB dataset aborted.

### 4.3 Query (narrow, no secondary indexes)

| Query | 100k | 1M |
|---|---:|---:|
| Point lookup | 0.062 ms p50 | 0.124 ms p50 |
| Full scan | 51.5 ms / 48 MB | 672 ms / 368 MB |
| Keyset, no `ORDER BY` (100 rows) | 0.35 ms | 0.37 ms |
| Keyset with `ORDER BY` | 339 ms | **3,435 ms** |
| `ORDER BY score LIMIT 100` | 333 ms | **3,280 ms** |
| `ORDER BY score` (all rows) | 154 ms | not run |
| `OFFSET 1000 LIMIT 100` | 3.16 s | **31.96 s** |
| `GROUP BY flag` | 48 ms | 454 ms |
| `DISTINCT flag` | 43 ms | 431 ms |

The full-sort row is the proof: returning 100 rows costs more than returning 1M because the bounded
top-K path is O(n·k) (`exec/mod.rs:10665-10697`). Perf attributes 98% of that time to the comparison/
coercion path.

### 4.4 Indexes and constraints

| Operation | 1M rows |
|---|---:|
| Unique B-tree build | 0.93 s / 181 MB peak |
| Non-unique B-tree | 0.94 s / 145 MB |
| Composite | 1.05 s / 153 MB |
| Trigram | 2.52 s / 269 MB |
| `ANALYZE` | 0.31 s / 86 MB |
| Deferred FK validation | 1.56 s / 266 MB |
| Deferred CHECK (300k) | 3.67 s |
| Deferred UNIQUE, 2k/5k/10k | 1.30 s / 8.24 s / 32.2 s (**O(n²)**) |

Failed FK validation leaves the database consistent (`integrity_check = ok`, writes succeed,
constraint absent).

### 4.5 Concurrency and recovery

- 1 writer + 2 readers (50k rows/50 commits): writer 1.11 s, readers 42–44k queries, 0 errors,
  p95 0.057 ms, no slowdown versus writer-only (1.10 s); both readers observed the row count grow
  100,000 → 150,000.
- 1 writer + 1 long reader (1M rows/100 commits): writer 9.56 s, reader 392k queries, 0 errors,
  p95 0.052 ms.
- `ALTER TABLE` briefly blocks readers (max 35–56 ms); readers' `describe_table` refreshed from 5 to
  6 columns without reopening. `CREATE INDEX` and FK validation over 1M rows did not measurably block
  readers (max 0.34 ms).
- **A second simultaneous writer fails immediately** with `transaction conflict: WAL advanced`, not a
  clean queue. One writer must be enforced by process ownership.
- A held reader snapshot pinned the WAL at 80 MB; `checkpoint_wal()` returned `Ok` in 0.028 ms without
  reclaiming; after release, checkpoint truncated to 32 B in 89 ms.
- Six SIGKILL points (after commit, before commit, mid-batch, mid-checkpoint, mid-index-build,
  mid-FK-validation): all reopened with correct counts, `integrity_check = ok`, and writable.
  Recovery 0.4–94 ms. A journal row committed with the data survives atomically.

### 4.6 Official CLI vs direct Rust

| Rows | CLI `bulk-load` | CLI max RSS | Direct `prepared_batch` |
|---:|---:|---:|---:|
| 100k | 0.33 s | 59 MB | 0.14 s (`bulk_load` 0.66 s) |
| 1M | 3.19 s | 415 MB | 1.19 s (`bulk_load` 5.27 s) |
| 5M | 16.52 s | **2,014 MB** | not run (would need ~1 GB) |

The CLI is competitive with a single `bulk_load_rows` call but is fully materializing, CSV-only,
unconfigurable for durability/checkpointing, and not reusable as a library. `--disableIndexes` is a
no-op (0.46 s vs 0.46 s).

---

## 5. Critical remaining issues

### P0 — must be fixed before committing to the proposed architecture

1. **Bounded-memory ingestion.** Peak RSS is ~2× source (30.2 GB for 15 GB) and `bulk_load_rows` is
   6.7 KB/row. Evidence: `BENCHMARKS.md` §3, constrained-memory probes. Needed because the rewrite's
   acceptance property is constant-RSS ingest; existing `prepared_batch` is incremental but not
   bounded.
2. **Ordered top-K / result paging.** `ORDER BY … LIMIT k` is O(n·k), and `OFFSET` is worse. Evidence:
   3.28 s for 100 ordered rows at 1M; 31.96 s at offset 1,000; full sort is faster than top-100.
   Needed for the results grid, which is a core feature of the rewrite.

### P1 — fix before depending on the feature

3. **Deferred UNIQUE constraint validation is O(n²)** (32 s at 10k rows). Use `CREATE UNIQUE INDEX`
   as a workaround; fix the validation path.
4. **No streaming/ordered result cursor.** `QueryResult` materializes; the C ABI "cursor" is an index
   over a materialized result (368 MB for a 1M-row scan).
5. **Checkpoint no-ops under readers without reporting it.** WAL can grow to the dataset size; the
   caller cannot distinguish "reclaimed" from "skipped" except by polling file size.
6. **`bulk_load_rows` is unsafe to keep as a supported import API** (materializes, quadratic rebuilds,
   plaintext no-op flags, loads all deferred tables). Either fix or document as deprecated.

### P2 — hardening and correctness

7. Read-only open mode (GUI cannot be prevented from writing today).
8. Incremental BLOB handle.
9. `verify_index` should compare keys, not only entry counts.
10. Correct the performance guide claims (external merge sort, `disableIndexes`, `batchSize`).

---

## 6. Recommended engine integration strategy

Use only the verified fast paths, and do not design around capabilities that do not exist:

1. **Worker process is the only writer.** The GUI opens a read handle and never calls a write API. This
   is required by the engine's immediate `transaction conflict` behavior, not just for crash isolation.
2. **Ingest with `prepared_batch` inside explicit transactions.** Commit every N rows (100k rows was
   reasonable: 1.83 s/1M, 129 MB). Do not use `bulk_load_rows` or the CLI import path.
3. **Create secondary indexes after load** with `CREATE INDEX`; use `CREATE UNIQUE INDEX` instead of
   deferred unique constraints. Add FK/CHECK before load if possible; deferred FK/CHECK is acceptable
   at ~1.5–3.7 s per million/300k rows.
4. **Store import checkpoint metadata in an `_import_journal` table, in the same transaction as the
   data.** This is verified atomic under SIGKILL; an external journal is only a UX mirror.
5. **Page with bounded `LIMIT`.** Never deep `OFFSET`. Do not rely on ordered paging at scale until
   ENG-011 is fixed; if order is non-negotiable, treat it as an engine dependency.
6. **Budget ~2× source memory plus indexes** and enforce a preflight check. On hosts that cannot
   supply it, shard/segment the import or wait for the P0 engine work.
7. **Monitor `active_readers` and `wal_file_size`.** Keep GUI read snapshots short; checkpoint between
   batches when no reader is active.
8. **Verify after import** with `PRAGMA integrity_check`, exact counts, `verify_index` plus sampled key
   checks, and a close/reopen cycle.

This is sufficient for a functional, durable, single-writer rewrite. It is **not** sufficient for the
"constant RSS / arbitrary size / millions of ordered rows" performance thesis that motivates the
rewrite.

---

## 7. Prioritized engine work

| Priority | Work | Why | Evidence the current implementation is insufficient |
|---|---|---|---|
| **P0** | Streaming/spilling write path or engine-owned ingest with backpressure | The rewrite's core bounded-memory property | 15 GB source → 30.2 GB peak; 805 MB dataset fails under 1 GB limit; 6.7 KB/row `bulk_load` |
| **P0** | Replace bounded top-K O(n·k) with a heap or full sort + truncate; remove per-comparison coercion | Ordered grid pages are unusable | 3.28 s for 100 rows at 1M; at 100k, 333 ms top-100 vs 154 ms full sort; 46.8% cycles in `coerce_comparison_pair` |
| **P1** | Fix deferred UNIQUE validation (build index or hash set before validating) | `ALTER TABLE ADD CONSTRAINT UNIQUE` unusable | 32 s at 10k rows, >60 s at 30k, quadratic |
| **P1** | True streaming result cursor (Rust and C ABI) | Millions-row results without full materialization | `QueryResult` owns all rows; C ABI step executes fully first; 368 MB for 1M-row scan |
| **P1** | Report checkpoint reclamation status; bound WAL under readers | Prevent silent disk exhaustion | `Ok` in 0.028 ms with 80 MB WAL unchanged |
| **P1** | Fix or deprecate `bulk_load_rows` (stream, honor flags, no per-call rebuild, no all-table load) | It is the documented bulk path and is unsafe at scale | Quadratic rebuilds; 6.7 KB/row; no-op flags; loads all tables |
| **P2** | Read-only open mode | Enforce GUI read-only role | No `DbConfig`/VFS/C ABI read-only mode |
| **P2** | Incremental BLOB handle | Large binary retrieval | Only all-or-nothing `Value::Blob` |
| **P2** | Key-level `verify_index` | Stronger post-import integrity | Compares entry counts only |
| **P3** | Parallel index/constraint builds | Throughput after algorithmic fixes | Single-threaded, but not the primary bottleneck measured |

No engine change is recommended merely to match an architectural assumption. Each item above is backed
by a measured failure of an existing public path.

---

## 8. Evidence quality and limitations

- One host, one filesystem, one engine build. Ratios and asymptotic shapes are the transferable
  results; absolute throughput will vary.
- Three process repetitions for 10k/100k/1M prepared-batch scaling, 100k index builds, and
  unique-validation scaling; query modes at 100k used three in-process repetitions. The 15 GB run, 3.5M-wide run, and 1M bulk-load variants are single runs.
- OS crash/power loss was **not** tested; only process SIGKILL with the OS alive. Full-sync durability
  is documented and exercised, but not power-cut-verified.
- ENG-017 is source-derived; it was not measured with a second large table.
- The audit did not run the engine's own `decentdb-benchmark` suite or the Python cross-engine
  comparison; those cover different workloads (durable commit latency, point/range reads, storage
  efficiency) and do not exercise bulk ingest, ordered paging, or constraint validation.
- No production code, tests, formats, APIs, ADRs, or version files were modified. The harness and
  scripts live only under `decentdb-3.0.0-readiness-audit/`.

---

## 9. Final verdict

**ENGINE WORK REQUIRED.**

DecentDB 3.0.0 provides a durable, correct, concurrency-safe engine and a fast incremental insert API,
but it does **not** provide the bounded-memory ingestion or usable ordered result paging that the
Decent Bench rewrite is premised on. The historical v2.18.x limitations were not corrected in 3.0.0;
eight remain exactly as described, one is partially addressed, and one is superseded by an existing
API. The rewrite can proceed on the verified fast paths only as an interim design with documented
memory and paging restrictions; the P0 engine work above is required before committing to the
performance-first, constant-memory architecture.
