# DecentDB 3.0.0 — Engine Performance and Architecture Readiness Audit

**Audit date:** 2026-12-09
**Released version audited:** 3.0.0, tag `v3.0.0` (tag object `b68278b`), commit
`8290ddb` (2026-12-08)
**Checked-out tree:** branch `work/ddb-2026-12-sprint`, HEAD `e460f6d`
(`v3.0.0-12-ge460f6d`), clean at audit start; the audit directory is the only
changed path
**Verdict:** **ENGINE WORK REQUIRED** for the proposed performance-first,
bounded-memory, 15 GB-capable architecture. See §7 for the narrower
3 GB/READY-WITH-CONDITIONS path.

---

## 1. Executive summary

The belief that DecentDB 3.0.0 corrected the v2.18.x bulk-import limitations is
**not supported for the released tag**. The 3.0.0 release was a
toolchain/benchmark-integrity release. Its `bulk_load_rows` still takes a slice,
still rebuilds every index at the end of every call, still ignores
`disable_indexes`, and still clones catalog metadata per row. The CLI still
materializes the whole CSV. Those are the historical findings, unchanged in
`v3.0.0`.

The checked-out branch is materially better, but it is **not 3.0.0**. Twelve
post-tag commits add incremental bulk index maintenance, streaming CLI parsing,
read-only opens, cancellation, result budgets, backup/PITR, a new database
format, and a UNIQUE-constraint fix. Several historical findings are fixed
there. None of that can be attributed to the released crate.

The good news is that the engine already contains a fast ingest primitive in
both revisions: `SqlTransaction::prepared_batch`. With explicit batched
commits it loads 1M narrow rows in **1.43 s (3.0.0) / 1.45 s (HEAD)** at
**130 MB** peak RSS, and 1M rows with three secondary indexes in **3.0 s /
417 MB**. A new `BulkIngest` API is not needed for throughput.

The bad news is scale. The write path materializes the target table row source,
so memory grows with the table, not the batch. Measured HEAD:

- 10M narrow rows: **62 s, 1.15 GB**;
- 3.5M wide rows (2.95 GB source): **81 s, 3.35 GB** (3.1 GB with per-batch
  checkpoints);
- 17.8M wide rows (15.0 GB source, released 3.0.0): **265 s, 15.8 GB RSS**;
- a 3 GB wide load under a 2 GiB address-space limit fails at ~2.2M rows.

Per-batch checkpoints bound the WAL (3.04 GB → 96 MB) but not table RSS. This
violates the primary acceptance criterion for a bounded-memory 15 GB import.
The requested “process datasets substantially larger than RAM” property is not
present in 3.0.0 or at HEAD.

Query results are fully materialized. `LIMIT 100` is fast (0.85 ms, 12 MB), but
a 1M-row scan is 364 MB and a 1M-row wide scan is 872 MB. There is no Rust
cursor. Deep OFFSET is 12.5 s at 1M in 3.0.0 (580 ms at HEAD); keyset with
`ORDER BY id` is 1.63 s/page (3.0.0) / 0.62 s (HEAD), while the same keyset
without `ORDER BY` is 0.55 ms. The GUI must page with keyset/LIMIT and cannot
rely on native streaming.

Concurrency and durability are strong. One writer + 1/2/4 reader processes ran
with zero errors and no writer slowdown; readers observed new commits. SIGKILL
at six points reopened with `integrity_check=ok`, correct committed counts, and
writable databases. An import-journal row committed in the same transaction as
100k data rows survived atomically. A separate external journal is unnecessary.

**Readiness:** the rewrite can use existing public APIs for a 800 MB–3 GB,
1–3 GB-RSS scope, but not for the stated 15 GB/bounded-memory target. The
released tag also lacks read-only enforcement and cancellation; the branch adds
them but is unreleased.

---

## 2. Baseline and release distinction

| Item | Value |
|---|---|
| Branch | `work/ddb-2026-12-sprint` |
| HEAD | `e460f6d` (`v3.0.0-12-ge460f6d`) |
| Release tag | `v3.0.0` (annotated object `b68278b`) |
| Release commit | `8290ddb` (2026-12-08) |
| Commits after release | 12 |
| Working tree | clean; audit directory untracked |
| Format version | 14 at `v3.0.0`; 16 at HEAD |
| Rust | 1.100.1, edition 2024 |
| Host | Ryzen 9 3900X, 62 GiB RAM, Fedora 45, kernel 7.3.8, btrfs/zstd on NVMe |

The 12 post-tag commits are not a small delta. Commit `9f0dd56` (message:
CI checks) bundles a large feature set including read-only opens, cancellation,
result budgets, backup/PITR, quota, JSONB, vector, format 16, and more. Commit
`e460f6d` (message: Go Windows fix) also contains the bulk-load incremental
index change and the streaming CLI CSV parser. Commit messages are not a
reliable capability map; `git diff v3.0.0..HEAD` is.

This audit measured both trees. Every result is tagged with its engine commit in
`results/`. Capabilities marked HEAD-only are not part of 3.0.0.

---

## 3. Historical findings — results

| ID | Released 3.0.0 | HEAD | One-line result |
|---|---|---|---|
| ENG-001 | **NOT FIXED** | **NOT FIXED** | `bulk_load_rows` still takes `&[Vec<Value>]`; 6.7 KB peak RSS per input row (1M single call = 6.65 GB). |
| ENG-002 | **NOT FIXED** | **FIXED** | 3.0.0 rebuilds all indexes per call (1M/3 indexes/10k calls = 136.8 s); HEAD updates incrementally (33.9 s). |
| ENG-003 | **NOT FIXED** | **SUPERSEDED** | 3.0.0 accepts `disable_indexes` but never reads it; HEAD removed the option and maintains indexes incrementally. |
| ENG-004 | **NOT FIXED** | **FIXED** | Per-row `catalog.tables.get().cloned()` and `source_row.clone()` removed at HEAD. |
| ENG-005 | **NOT FIXED** | **NOT FIXED** | `validate_existing_rows_with_staged_table` still clones `resident_data().rows` for `ADD FOREIGN KEY`. |
| ENG-006 | **NOT FIXED** | **NOT FIXED** | Index build is in-memory; 3.5M wide unique = 3.0 GB, trigram = 3.8 GB peak. No external sort. |
| ENG-007 | **NOT FIXED** | **NOT FIXED** | Index/constraint paths are sequential; CPU ~99% of one core. |
| ENG-008 | **NOT FIXED** | **PARTIALLY FIXED** | 3.0.0 CLI materializes CSV (5M = 2.0 GB); HEAD streams but is 163 s for 5M (superlinear). REPL parser still materializes. |
| ENG-009 | **SUPERSEDED** | **SUPERSEDED** | `prepared_batch` is the plan-once API; 1M in 1.43–1.45 s / 130 MB. A true streaming append is still missing. |
| ENG-010 | **PARTIALLY FIXED** | **PARTIALLY FIXED** | Paged storage/deferred defaults exist, but the write path materializes the whole table: 15 GB source = 15.8 GB RSS. |

Released counts: **0 FIXED, 1 PARTIALLY FIXED, 8 NOT FIXED, 1 SUPERSEDED,
0 UNVERIFIED.**

HEAD counts: **2 FIXED, 2 PARTIALLY FIXED, 4 NOT FIXED, 2 SUPERSEDED,
0 UNVERIFIED.**

Additional material findings: **ENG-011…ENG-019** (table-sized write working
set, no native cursor, ordered/OFFSET paging costs, pinned-reader checkpoint
silence, HEAD-only read-only/cancel/budgets, 3.0.0 O(n²) UNIQUE, count-only
index verification, CHECK cost, CLI not reusable). Details in `FINDINGS.md`.

---

## 4. Key performance results

All numbers use the default 4 MiB cache and `WalSyncMode::Full`. “Ingest” is the
timed ingest phase; verification/checkpoint/close are excluded unless stated.

### 4.1 Ingestion — fast path

| Dataset | Strategy | v3.0.0 | HEAD |
|---|---|---:|---:|
| 1M narrow, no indexes | `prepared_batch`, one txn | 0.92 s / 177 MB | 0.99 s / 177 MB |
| 1M narrow, no indexes | `txn_batches`, 100k commits | **1.43 s / 130 MB** | **1.45 s / 130 MB** |
| 1M narrow, 3 indexes | `prepared_batch` | 2.99 s / 417 MB | 3.19 s / 417 MB |
| 1M narrow, 3 indexes | `txn_batches`, 100k commits | — | 3.71 s / 418 MB |
| 1M FK declared | `txn_batches`, 100k commits | — | 1.53 s / 133 MB |
| 1M CHECK declared | `txn_batches`, 100k commits | — | **11.50 s / 131 MB** |
| 1M narrow, no indexes | `bulk_load` 10k calls | 17.85 s / 206 MB | 10.32 s / 205 MB |
| 1M narrow, 3 indexes | `bulk_load` 10k calls | **136.84 s / 637 MB** | 33.90 s / 652 MB |
| 1M narrow, no indexes | `bulk_load_single` | 5.97 s / **6,654 MB** | 6.22 s / **6,653 MB** |

The fast path is `prepared_batch`. `bulk_load_rows` is not competitive and has a
6.7 KB/row single-call memory penalty.

### 4.2 Scale and memory

| Dataset | Rows | Strategy | Ingest | Peak RSS | WAL peak |
|---|---:|---|---:|---:|---:|
| narrow | 10M | `txn_batches` 100k | 62.16 s | 1,155 MB | 740 MB |
| narrow, 3 indexes | 10M | `txn_batches` 100k | 91.35 s | 3,393 MB | 740 MB |
| wide, 2.95 GB | 3.5M | `prepared_batch` one txn (v3.0.0) | 14.11 s | 5,960 MB | 2.90 GB |
| wide, 2.95 GB | 3.5M | `txn_batches` 100k, checkpoint every batch (v3.0.0) | 76.38 s | **3,074 MB** | 96 MB |
| wide, 2.95 GB | 3.5M | same (HEAD) | 82.61 s | **3,072 MB** | 96 MB |
| wide, 15.0 GB | 17.8M | `txn_batches` 1M, checkpoint every batch (v3.0.0) | **265.23 s** | **15,801 MB** | 832 MB |
| wide, 2.95 GB | 3.5M | under `ulimit -v 2 GiB` | fails at ~2.2M rows | — | — |

Memory is ~1× source with per-batch checkpoints, not batch-bounded. Checkpoints
bound WAL only. This is the central scale deficiency.

### 4.3 Query and paging (narrow 1M, no secondary indexes)

| Query | v3.0.0 | HEAD | Peak RSS |
|---|---:|---:|---:|
| Full scan | 548 ms | 523 ms | 364 MB |
| `LIMIT 100` | 0.85 ms | 0.90 ms | 12 MB |
| Point lookup p50 | 0.137 ms | 0.120 ms | 11 MB |
| `ORDER BY score DESC LIMIT 100` | 1,506 ms | 1,316 ms | 141–206 MB |
| `OFFSET 1000 LIMIT 100` max | **12,478 ms** | **580 ms** | 364 MB |
| Keyset with `ORDER BY id` | 1,633 ms/page | 620 ms/page | 364 MB |
| Keyset without `ORDER BY` | 0.554 ms/page | 0.547 ms/page | 12 MB |
| Wide scan (1M wide) | 1,689 ms | 1,676 ms | 872 MB |

### 4.4 Index and constraints

| Operation | v3.0.0 | HEAD |
|---|---:|---:|
| 1M unique B-tree | 0.88 s / 178 MB | 0.82 s / 178 MB |
| 1M trigram | 1.59 s / 264 MB | 1.55 s / 264 MB |
| 3.5M wide unique | 9.56 s / 3,045 MB | — |
| 3.5M wide trigram | 17.48 s / 3,760 MB | — |
| FK validation 1M | 1.45 s / 260 MB | 1.47 s / 260 MB |
| CHECK validation 300k | 3.36 s / 92 MB | 3.54 s / 92 MB |
| UNIQUE constraint 10k | **33.76 s** | **0.010 s** |

### 4.5 Concurrency and recovery

- 1 writer + 1/2/4 readers: writer 1.15–1.23 s, no slowdown; readers 30–44k
  queries each, zero errors, p95 0.06–0.09 ms; counts grew 100k→150k.
- DDL under readers: writer ~1.8–2.0 s; readers briefly blocked (max 140–176 ms);
  schema refreshed 5→6 columns without reconnect.
- Index build under readers: 73–75 ms; reader max 0.6–1.1 ms.
- Two writers: second fails immediately with `transaction conflict: WAL
  advanced`; one writer must be process-owned.
- Held reader: WAL pinned at 80 MB; checkpoint during hold returns `Ok` without
  reclaiming (0.04 ms v3.0.0 / 0.19 ms HEAD); after drain it truncates in
  ~100 ms.
- SIGKILL at six points: all reopen `integrity_check=ok`, correct committed
  counts, writable; recovery 0.4–96 ms. Journal row committed with data
  survives (`journal_rows=1`).

### 4.6 CLI

| Rows | v3.0.0 CLI | v3.0.0 RSS | HEAD CLI | HEAD RSS |
|---:|---:|---:|---:|---:|
| 100k | 0.47 s | 58 MB | 0.47 s | 33 MB |
| 1M | 4.38 s | 405 MB | 9.04 s | 126 MB |
| 5M | **16.78 s** | **1,964 MB** | **163.00 s** | 777 MB |

3.0.0 materializes; HEAD streams but is superlinear because each 10k
`bulk_load_rows` call reloads the table. Direct `prepared_batch` is faster than
both.

---

## 5. Critical remaining issues

### P0 — must be fixed before the 15 GB/bounded-memory architecture

1. **Table-sized write working set / streaming append gap.** The engine
   materializes the target table row source on every write transaction. With
   checkpoints, 3.5M wide (2.95 GB) uses 3.07–3.08 GB RSS and 17.8M wide
   (15.0 GB) uses 15.8 GB; a 2 GiB process fails at ~2.2M rows. Evidence:
   `BENCHMARKS.md` §4; `results/constrained_memory.json`.
   This directly violates the rewrite’s primary bounded-memory criterion.

### P1 — fix before depending on the feature at scale

2. **Index/constraint builds are in-memory and RAM-bound.** 3.5M wide unique =
   3.0 GB, trigram = 3.8 GB; 15 GB tables would need >15 GB. No external sort or
   spill. Evidence: `BENCHMARKS.md` §5; ENG-006.
3. **No native bounded result cursor.** A 1M scan is 364 MB; wide scan 872 MB;
   Rust `QueryResult` is a `Vec`; C ABI step materializes then indexes. The GUI
   must page manually. ENG-012/013.
4. **3.0.0 lacks read-only, cancellation, and result budgets.** HEAD has them
   (verified by probe), but they are unreleased. If the architecture requires
   them on 3.0.0, engine work or a release is required. ENG-015.

### P2 — correctness/performance quality

5. **3.0.0 UNIQUE constraint validation is O(n²)** (10k = 33.8 s). Workaround:
   `CREATE UNIQUE INDEX`; fixed at HEAD. ENG-016.
6. **`verify_index` compares counts only.** Equal-count corruption passes; the
   HEAD content signature is internal. ENG-017.
7. **CHECK constraints cost ~8× insert time** (1M = 11.5 s). ENG-018.
8. **Explicit `ORDER BY pk` keyset is ~1,000× slower than implicit PK order**
   and materializes the table; deep OFFSET is 12.5 s at 1M in 3.0.0.
9. **The CLI is not a library** and its HEAD streaming path is superlinear
   (5M = 163 s). ENG-019.

---

## 6. Recommended engine integration strategy

If the rewrite proceeds on released 3.0.0 within a 800 MB–3 GB scope:

1. **Ingest with `SqlTransaction::prepared_batch`**, not `bulk_load_rows`.
   Commit every 100k–1M rows; call `checkpoint_wal()` at each commit or every
   few commits (bounds WAL; no measurable time cost).
2. **Write an `_import_journal` row in the same transaction as each batch**;
   resume from the journal. Do not build an external journal.
3. **Create secondary indexes after load**, once. Use `CREATE UNIQUE INDEX`,
   not `ALTER TABLE ADD UNIQUE`, on 3.0.0. Declare FKs/CHECKs before load if
   possible.
4. **Page results by keyset with `LIMIT`**, 100–1,000 rows. Avoid OFFSET and
   avoid `ORDER BY pk` on the fast path; verify plans if ordering is required.
   Convert each page to Arrow immediately.
5. **Use a separate writer worker process** (optional for correctness, useful
   for crash isolation/detached work) and reader-only handles in the GUI. On
   3.0.0 read-only is by convention; on HEAD set `read_only=true`.
6. **Cancel imports by terminating the worker on 3.0.0**; use
   `CancellationToken` on HEAD.
7. **Bound the scope or fund P0.** For 15 GB/bounded memory, do not commit to
   the architecture on 3.0.0.

If the rewrite can adopt the unreleased branch, it inherits incremental bulk
index maintenance, streaming CLI, read-only, cancellation, budgets, and the
UNIQUE fix. It still does not solve P0 table-sized write memory.

---

## 7. Final readiness verdict

**ENGINE WORK REQUIRED.**

The released 3.0.0 provides a fast, durable, concurrent engine and an excellent
plan-once insert path, but it does not provide bounded-memory ingestion for
datasets of the proposed size. A 15 GB wide import needs ~15.8 GB RSS and
~4.5 minutes on this host; a 3 GB import needs ~3.1 GB and fails under 2 GiB.
The primary acceptance criterion — process datasets substantially larger than
RAM with bounded memory — is not met. The historical bulk-load findings are
also largely unchanged in the release.

A narrower verdict applies if the rewrite caps its dataset at ~3 GB and accepts
~3 GB RSS: **READY WITH CONDITIONS** using `prepared_batch`, batched commits,
per-batch checkpoints, deferred indexes, keyset paging, and a same-transaction
journal. In that scope the existing public APIs are sufficient and no new bulk
API is required. The conditions are documented in
`DECENT-BENCH-IMPLICATIONS.md` §2.

If the target is 15 GB or datasets larger than RAM, the P0 streaming-append
work must land first. P1 items (external index build, native cursor, released
read-only/cancel/budgets) should follow before those features are depended on.

### Prioritized engine work

| Priority | Item | Evidence |
|---|---|---|
| **P0** | Streaming append that does not materialize the whole table; table-independent RSS | 3.1 GB for 3 GB; 15.8 GB for 15 GB; 2 GiB limit fails at 2.2M rows |
| **P1** | External/disk-backed index and constraint build | 3.5M wide unique 3.0 GB, trigram 3.8 GB; 1M trigram 264 MB |
| **P1** | Native bounded result cursor / lazy C ABI step | 1M scan 364 MB; wide scan 872 MB; `QueryResult: Vec` |
| **P1** | Release/backport read-only, cancellation, result budgets | 3.0.0 probe: capabilities absent; HEAD probe: work |
| **P2** | Index-ordered keyset planning; faster top-K/OFFSET | 0.55 ms without ORDER BY vs 0.62–1.63 s with; 12.5 s OFFSET |
| **P2** | Parallel/multi-index build; CHECK fast path | CPU ~99% one core; CHECK 11.5 s vs 1.45 s |
| **P3** | Public index content verification; progress API; BLOB handles | Count-only verify; no progress; all-or-nothing BLOB |

### What would change the verdict

- A P0 streaming append that keeps 15 GB under a few hundred MB RSS and
  linear time would move the verdict to **READY WITH CONDITIONS** for the full
  scope.
- Releasing the HEAD read-only/cancellation/budget APIs plus P0 would remove
  the remaining integration caveats.
- Capping the rewrite at 3 GB/3 GB RSS is sufficient for **READY WITH
  CONDITIONS** today, but it is a scope decision, not an engine capability.

