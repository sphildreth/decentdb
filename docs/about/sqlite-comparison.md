# DecentDB vs. SQLite: Honest Comparison Guide

This page tracks DecentDB's current behavior, strengths, trade-offs, and
automated regression checks against Python's stdlib `sqlite3` (WAL mode,
`synchronous=FULL`, 64 MiB cache) using the same durability stance
(`paged_row_storage=true;wal_sync_mode=full;cache_size=64MB`).

## Automated CI Regression Gate

Every PR can run the deterministic comparison gate:

```bash
python scripts/ci_sqlite_regression_gate.py --rows 20000
```

It validates:

1. **Correctness parity:** qualified `GROUP BY` over indexed foreign keys
   (`DDB-132`), `DISTINCT`, `LEFT JOIN` aggregates, and `RANK()` window
   functions match `sqlite3` row-for-row.
2. **Multi-process durability:** three competing writer processes using
   `BEGIN IMMEDIATE` and `Connection.retrying_transaction(...)` commit with
   zero lost rows and exact ledger sum conservation (`DDB-131`, `DDB-136`,
   `DDB-142`).
3. **Latency guardrails:** point lookups (hits and misses—explicitly guarding
   against the 2,000x point-miss regression captured in `DDB-143`), indexed
   range scans, grouped `SELECT`, bulk `INSERT`, and bulk `DELETE`.

For full multi-workload profiling, run:

```bash
python bindings/python/benchmarks/bench_complex.py --workload all --json-output .tmp/bench_complex.json
```

(Default database files are written under `.tmp/bench_complex_*` so the
repository root stays clean.)

## Where DecentDB Leads vs. Trails (Smoke-Scale Reference)

Numbers vary by hardware and workload scale; regenerate locally with
`bench_complex.py` for your target dataset size.

- **Typically faster than `sqlite3` (`wal_full`):** complex multi-table
  reporting queries, MovieDB bulk loads & UUID point reads, fulltext BM25,
  window ranking/frames, recursive/multi-CTE queries, `INSERT/UPDATE RETURNING`,
  and final file size on the Showdown smoke dataset.
- **Typically slower or close to `sqlite3` (`wal_full`):** small-batch
  `DELETE` operations, filtered range scans on smoke scale, and `UPSERT` where
  DecentDB is within ~1.0–1.3x.
- **Large-table tracking:** larger 1M-row / `glm52` scale losses are tracked
  honestly in Hamstik (`DDB-137`–`DDB-140`, `DDB-143`, `DDB-147`–`DDB-149`).

## Intentional SQL Dialect Differences

DecentDB targets PostgreSQL-compatible SQL conventions (`$1` parameters in the
core engine with `?` / `:name` translation in Python, strict typing, explicit
`BEGIN IMMEDIATE` semantics, native `UUID`/`DECIMAL`/`TIMESTAMPTZ` types, and
`RETURNING`). Differences from SQLite-only pragmas or dynamic type affinity are
intentional design choices rather than missing compatibility work.

## Durability & Multi-Process Concurrency

- **Single process, many readers, one writer:** native and fast; in-process
  write queue batches concurrent thread writes safely.
- **Multiple writer processes:** supported with
  `process_coordination="required"` using a `.coord` sidecar file. Use
  `BEGIN IMMEDIATE` / `Connection.retrying_transaction(...)` for
  read-modify-write transactions. Network filesystems and cloud-synced folders
  remain unsupported for coordinated writes.

## Maturity Criteria (Beta → Production/Stable)

- [x] Structured retryable conflict diagnostics (`transaction.conflict`,
  `SQLSTATE 40001`), `BEGIN IMMEDIATE`, and Python `retrying_transaction` helper
- [x] Automated SQLite correctness and latency regression gate script wired into CI
- [x] Cross-OS (`ubuntu-latest`, `macos-latest`, `windows-latest`) CI matrix
  for cross-process coordination tests
- [x] Engine-level streaming `QueryCursor` for plain single-table scans with
  bounded `fetch_chunk` and snapshot release on early drop
- [ ] Sustained multi-night 30-minute cross-OS soak green across all platforms (`DDB-136`)
- [ ] 10M-row RSS ceiling verification and C ABI streaming integration (`DDB-84`)
- [ ] Paired-trial nightly `glm52` / 1M-row release scorecard gate (`DDB-143`)
