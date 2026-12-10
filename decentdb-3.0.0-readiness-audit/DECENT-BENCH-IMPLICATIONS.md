# DECENT-BENCH-IMPLICATIONS — what to keep, simplify, remove, or reconsider

This is an actionable reading of the measured engine behavior, not a design
document. It separates mandatory integration requirements from optional
enhancements and from engine work that must be done before the architecture can
meet its own acceptance criteria.

## 1. Component-by-component classification

| Proposed component | Classification | Why |
|---|---|---|
| New `BulkIngest` engine API | **ALREADY PROVIDED (throughput)** / **REQUIRES ENGINE CHANGES (bounded table memory)** | `SqlTransaction::prepared_batch` is plan-once and does 1M rows in 1.45 s / 130 MB with batched commits. It still materializes the table (3.5M wide = 3.1 GB; 17.8M wide = 15.8 GB). A true streaming append that does not load the table is the P0 gap. |
| Dedicated ingest library | **REQUIRED (application-level), not engine** | The CLI is not a library and its HEAD streaming path is 163 s for 5M rows. Wrap `prepared_batch` + commit/checkpoint cadence + progress + journal in the app. |
| Dedicated writer process | **OPTIONAL** | Not needed for correctness or throughput: 1 writer + 4 readers showed no writer slowdown (1.15–1.18 s) and zero reader errors. Useful for crash isolation, detached execution, and a single writer-owner policy. |
| Separate read-only GUI connection | **SUPPORTED WITH RESTRICTIONS in 3.0.0** / **ALREADY PROVIDED at HEAD** | 3.0.0 has multiple reader handles/processes and snapshot isolation, but no read-only flag; enforcement is by convention. HEAD has `DbConfig::read_only` (verified). |
| Deferred index construction | **ALREADY PROVIDED (workaround)** | Create the table without secondary indexes, load, then `CREATE INDEX`. 1M/3 indexes: 0.88–1.59 s each. Memory is index/table-sized; no external sort. |
| Deferred constraint validation | **ALREADY PROVIDED (SQL workaround)** | `ALTER TABLE ... ADD CONSTRAINT` validates after load. 3.0.0 UNIQUE is O(n²) (10k = 33.8 s); use `CREATE UNIQUE INDEX` instead. FK is 1.45 s/1M; CHECK is ~8× insert cost. |
| External durable job journal | **UNNECESSARY** | A journal row in the same transaction as the data survives SIGKILL atomically (`journal_rows=1`, 100k rows, integrity ok). Keep the journal in DecentDB. |
| Application-managed result paging | **REQUIRED** | `QueryResult` is a materialized `Vec<QueryRow>`; Rust has no cursor. C ABI “step” is a cursor over a materialized result. Use `LIMIT`/keyset and page sizes of 100–1,000. |
| Application-managed WAL control | **ALREADY PROVIDED; caller must use it** | `checkpoint_wal` + thresholds exist. Per-batch checkpoints bound WAL to ~96 MB on a 3 GB load at no measurable time cost. A held reader pins WAL (80 MB measured); checkpoints silently skip in 3.0.0. |
| Application-level cancellation | **REQUIRES ENGINE CHANGES in 3.0.0** / **ALREADY PROVIDED at HEAD (statement-scoped)** | 3.0.0 has no token; kill the worker process to cancel. HEAD cancellation returned in 581 ms on a 1M sort after a 5 ms signal. |
| Application-managed BLOB handles | **REQUIRED (engine API missing)** | Values are all-or-nothing `Vec<u8>`. Chunk large BLOBs into rows/columns or accept full materialization. |
| Arrow conversion layer | **REQUIRED (application-level)** | Convert `QueryRow` pages to Arrow batches; no engine Arrow API. Convert per page, not per result. |

## 2. Mandatory requirements for the rewrite

These are not optional if the rewrite is to be correct and predictable on the
released 3.0.0:

1. **Use `prepared_batch` in explicit transactions; do not use
   `bulk_load_rows` as the primary ingest path.**
   - 1M narrow, 3 indexes: 2.99 s (3.0.0) / 3.19 s (HEAD) versus 136.8 s /
     33.9 s for 100 × 10k `bulk_load_rows`.
   - 1M narrow, no indexes: 1.45 s with 100k commits and 130 MB.

2. **Choose a commit cadence and a checkpoint cadence.**
   - Commit every 100k–1M rows (narrow/wide respectively) to amortize
     per-transaction table reload.
   - Call `checkpoint_wal()` after each commit or every few commits. On the
     3 GB wide load this cut WAL from 3.04 GB to 96 MB with no measurable time
     change.
   - Monitor `storage_info().wal_file_size`; a long reader prevents reclamation.

3. **Never request an unbounded result set for the UI.**
   - Use `LIMIT` and keyset predicates; page size 100–1,000.
   - Without `ORDER BY`, the PK range path is 0.55 ms/page and 12 MB; with
     `ORDER BY id`, 0.62 s (HEAD) / 1.63 s (3.0.0) per 100 rows and 364 MB.
   - If the UI needs a non-PK sort, materialize/index the sort key or accept a
     full-sort cost; do not use deep OFFSET (3.0.0 max 12.5 s at offset 1,000).

4. **Put import checkpoint metadata in the same DecentDB transaction as the
   rows.**
   - A separate external journal introduces a commit/journal failure window.
   - The engine’s atomic transaction already provides the crash-safe resume
     primitive. On resume, read the journal row for the last committed batch and
     skip/rewind accordingly.

5. **Defer secondary indexes for new tables; avoid 3.0.0 `ALTER TABLE ADD
   UNIQUE`.**
   - Load without indexes, then build each index once. Use a unique index, not a
     unique constraint, on 3.0.0.

6. **Enforce one writer by ownership, not by hoping the engine queues.**
   - A second writer fails with `transaction conflict: WAL advanced`; it does not
     wait. The worker process should own the only writer handle; the GUI should
     open reader handles only.

7. **Document the 3.0.0 read-only/cancellation gap.**
   - 3.0.0 has no read-only flag; a GUI “reader” can write if a bug calls a write.
   - 3.0.0 has no cancellation token; import cancel means terminating the worker
     process and relying on WAL recovery.

## 3. Optional enhancements (only if they buy measured value)

- **Upgrade to the unreleased branch/next release** for read-only opens,
  statement cancellation, result budgets, backup/PITR, and the 4–10× faster
  `bulk_load_rows` with pre-created indexes. This is the cheapest way to close
  several 3.0.0 gaps, but the branch is not 3.0.0.
- **Dedicated ingest library** over `prepared_batch` with:
  - CSV/JSON/Arrow sources that stream rows;
  - a batch size in rows/bytes;
  - commit and checkpoint cadence;
  - progress events (rows, bytes, WAL size, elapsed);
  - cancellation via a flag/process kill on 3.0.0 or a `CancellationToken` on
    HEAD;
  - same-transaction journal rows;
  - resume by reading the journal.
- **Writer worker process** for crash isolation and detached execution. It also
  makes the single-writer rule structural. It is not needed for throughput.
- **Arrow conversion layer** that converts one page at a time and releases the
  `QueryRow` values immediately. Avoid building a full-columnar copy of a
  million-row result.
- **BLOB chunking** (application-level) for values larger than a few MB.
- **Query plan checks** in CI for the keyset path: assert that `WHERE id > ?`
  uses the PK range path and that adding `ORDER BY id` does not silently fall
  back to a full scan.

## 4. What to remove or simplify from the proposed design

- **Remove the external durable job journal.** Replace it with an
  `_import_journal` table written in the same transaction as each batch. The
  SIGKILL test proves atomicity; an external journal only adds a failure window.
- **Do not build a new engine-level `BulkIngest` API just for throughput.**
  `prepared_batch` already provides plan-once execution. Wrap it.
- **Do not build an application-managed WAL subsystem.** `checkpoint_wal` and
  thresholds exist; call them and handle pinned-reader outcomes.
- **Do not build a dedicated read database or copy.** Cross-process readers work
  without blocking the writer; use one database and reader connections.
- **Do not reuse the CLI as a library.** Its ingest functions are private,
  hardcode 10k batches, and the HEAD streaming path is superlinear.
- **Do not page with OFFSET.** Keyset is the only measured fast path.
- **Do not assume `verify_index` is a full audit.** It compares entry counts;
  rebuild critical indexes after import or checksum query results.

## 5. Recommended integration shape

```text
┌──────────────────────────────┐        ┌──────────────────────────────┐
│ GUI process (reader only)    │        │ Writer/import worker         │
│ Db::open (HEAD: read_only)   │        │ Db::open (one writer)        │
│ LIMIT/keyset pages           │        │ prepared_batch + commit      │
│ Arrow conversion per page    │        │ checkpoint every N commits   │
│ snapshot reads               │        │ journal row in same txn      │
└──────────────┬───────────────┘        └──────────────┬───────────────┘
               │ WAL snapshot reads                    │ WAL appends
               └─────────────── one .ddb + .wal ───────┘
```

- **Writer worker** owns the only writer handle; it is optional for correctness
  but recommended for crash isolation and cancellation-by-process.
- **GUI reader** uses a separate process/handle; on 3.0.0 it is read-write by
  capability, so keep write APIs out of the GUI code path. On HEAD, set
  `read_only=true`.
- **Ingest library** lives in the worker, uses `prepared_batch` with a
  row/byte batch and commit/checkpoint cadence, writes journal rows in the same
  transaction, and reports progress.
- **Query layer** pages by keyset, caps page size, and converts pages to Arrow
  batches. Full-table exports are implemented as repeated keyset pages, not one
  query.
- **Maintenance** builds secondary indexes after load, runs `ANALYZE`, and
  verifies counts/index rebuilds as needed.
- **WAL policy** checkpoints at controlled boundaries; tracks
  `storage_info().wal_file_size` and `checkpoint_wal_with_outcome()` on HEAD.
  On 3.0.0, a `checkpoint_wal()` return of `Ok` does not prove reclamation.

## 6. Engine work — prioritized

| Priority | Work | Why / evidence |
|---|---|---|
| **P0** | Streaming append path that does not materialize the whole target table; bounded table working set independent of dataset size | 3.5M wide = 3.1 GB RSS; 17.8M wide = 15.8 GB RSS; 2 GiB limit fails at 2.2M rows even with per-batch checkpoints. This violates the primary bounded-memory acceptance criterion for 15 GB. |
| **P1** | Disk-backed/external index and constraint build | Unique 3.5M wide = 3.0 GB peak; trigram = 3.8 GB; 15 GB would need >15 GB. No spill. |
| **P1** | Native bounded result cursor / incremental fetch in Rust (and make C ABI step truly lazy) | Full scan 1M = 364 MB; wide scan = 872 MB; `QueryResult` is `Vec`. GUI must page manually today. |
| **P1** | Release the HEAD read-only, cancellation, and result-budget APIs (or backport) | 3.0.0 has no enforcement/token/budget; probes verified they work at HEAD. |
| **P2** | Index-ordered keyset support (`ORDER BY pk` uses the PK range path) | 0.55 ms without ORDER BY vs 0.62 s (HEAD) / 1.63 s (3.0.0) with it; 364 MB peak. |
| **P2** | Parallel/multi-index construction; CHECK predicate fast path | CPU ~99% one core; CHECK 1M = 11.5 s vs 1.45 s. Parallelism helps large multi-index builds; CHECK needs compilation/fast evaluation. |
| **P3** | Public index verification with content signature; progress callbacks; incremental BLOB | `verify_index` counts only; no progress API; BLOB is all-or-nothing. |

P0 is the only item that blocks the stated 15 GB/bounded-memory goal. P1 items
block specific features (huge index builds, true result streaming, read-only/
cancel on 3.0.0). P2/P3 are quality/scale improvements; they should not delay a
rewrite that can page and batch.

## 7. Decision guidance

- If the rewrite targets **800 MB–3 GB** and can accept **1–3 GB RSS**, use
  released 3.0.0 with `prepared_batch`, batched commits, per-batch checkpoints,
  keyset paging, and a same-transaction journal. This is workable today.
- If it targets **15 GB** or must process datasets larger than RAM, **do not
  commit to the architecture on 3.0.0** until P0 is implemented. The current
  write path needs ~1× source RSS and ~4.5 minutes for 15 GB on this host, and
  fails under a 2 GiB limit.
- If it needs enforced read-only GUI connections or import cancellation, use
  the unreleased HEAD (or wait for a release containing it); 3.0.0 cannot
  provide either.
- Do not add a new bulk API, external journal, dedicated WAL manager, or
  dedicated read database to compensate for 3.0.0 limitations that existing
  APIs already cover. Favor the smallest integration that uses
  `prepared_batch`, `checkpoint_wal`, `CREATE INDEX`, and keyset paging.

