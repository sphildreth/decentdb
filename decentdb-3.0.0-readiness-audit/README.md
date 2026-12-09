# DecentDB 3.0.0 Readiness Audit

Evidence-based assessment of whether DecentDB 3.0.0 is ready for a ground-up, performance-first
rewrite of Decent Bench.

- **Engine audited:** DecentDB 3.0.0 (`v3.0.0`, commit `8290ddb`), checked out at HEAD `5d7db4c`
  (`v3.0.0-10-g5d7db4c-dirty`).
- **Verdict:** **ENGINE WORK REQUIRED** (see `REPORT.md`).
- **Historical findings:** 0 fixed, 1 partially fixed, 8 not fixed, 1 superseded, 0 unverified.
- **Additional findings:** 9 (ENG-011…019), including two P0 blockers.

## Documents

| File | Contents |
|---|---|
| [`REPORT.md`](REPORT.md) | Executive summary, counts, key results, critical issues, recommended strategy, final verdict, prioritized engine work. |
| [`FINDINGS.md`](FINDINGS.md) | ENG-001…ENG-010 with status, exact source citations, commits, tests, runtime evidence, remaining limitations, and impact; plus ENG-011…019. |
| [`BENCHMARKS.md`](BENCHMARKS.md) | Methodology, dataset/config definitions, ingest/memory/index/query/concurrency/crash/CLI results, profiling, skipped tests, interpretation. |
| [`API-CAPABILITIES.md`](API-CAPABILITIES.md) | Public Rust and C ABI inventory with signatures, classifications, limitations, and usage examples. |
| [`DECENT-BENCH-IMPLICATIONS.md`](DECENT-BENCH-IMPLICATIONS.md) | Component-by-component classification (required / optional / already provided / requires engine changes) and the recommended integration shape. |
| [`environment.json`](environment.json) | Host, toolchain, repository, and build metadata. |
| [`results/benchmarks.json`](results/benchmarks.json) | All raw records by category plus ingest medians. |
| [`results/benchmarks.csv`](results/benchmarks.csv) | Flattened machine-readable table (ingest, query, index, lifecycle). |
| [`results/cli_ingest.json`](results/cli_ingest.json) | Official CLI throughput/RSS and parser behavior. |
| [`results/constrained_memory.json`](results/constrained_memory.json) | `ulimit -v` failure evidence for 805 MB / 2.95 GB datasets. |
| `results/perf_*.txt` | `perf report` symbol tables for ordered top-K, `bulk_load`, and `prepared_batch`. |
| [`results/*.jsonl`](results/) | Per-category raw harness output (`benchmarks`, `queries`, `indexes`, `lifecycle`, `concurrency`, `crash`). |
| `scripts/harness/` | Isolated Rust harness; depends on the engine by path only. |
| `scripts/run_benchmarks.sh` | Reproduces the measurement matrix. |
| `scripts/analyze_results.py` | Aggregates JSONL into `benchmarks.json` / `benchmarks.csv`. |

## Reproduce

```bash
# from the repository root
cd decentdb-3.0.0-readiness-audit
./scripts/run_benchmarks.sh            # full matrix (includes a ~15 GB / ~31 GB RSS run)
QUICK=1 ./scripts/run_benchmarks.sh    # skips 15 GB, 5M-row CLI, and perf
```

The harness is built into `<repo>/target/release/audit-harness`; databases and synthetic CSVs go to
`<repo>/.tmp/audit/` (not committed). The runner deletes and recreates result JSONL files, but not the
existing `benchmarks.json`/`.csv` until aggregation at the end.

Requirements: Linux x86_64, Rust 1.100.1, `perf` (optional), ~80 GB free disk and ~40 GB RAM for the
full matrix. `ulimit -v` probes deliberately fail and write their stderr to `results/limit_*.err`.

## What was measured

- Bulk ingestion: autocommit, shared transaction, prepared handle, `prepared_batch`, `bulk_load` at
  batch sizes 256/1k/10k/50k/100k, single-call bulk load, batched commits; narrow, wide, and FK
  schemas; 10k → 17.8M rows (15 GB source).
- Memory: RSS sampled every 20 ms through create/schema/load/commit/checkpoint/close/reopen; peak
  scaling; constrained-memory probes.
- Indexes/constraints: unique/non-unique/composite/trigram builds, `ANALYZE`, deferred FK/CHECK/
  UNIQUE validation, failed-validation consistency.
- Queries: scan, point, keyset (with/without `ORDER BY`), `OFFSET`, sorts, group, distinct, joins,
  result materialization, cancellation and metadata surfaces.
- Concurrency: 1 writer + N readers across processes, DDL/index under read, two writers, long reader
  pinning the WAL, writer SIGKILL with readers connected.
- Durability: SIGKILL at six points; reopen, `integrity_check`, counts, index verification,
  writability, recovery time; atomic journal row in the data transaction.
- CLI: CSV `import`/`bulk-load` at 100k/1M/5M rows, `--disableIndexes` comparison, parser and
  reusability inspection.
- Profiling: `perf record` on ordered top-K, `bulk_load`, and `prepared_batch`.

## Important caveats

- Numbers are from one host (Ryzen 9 3900X, btrfs/NVMe, 62 GiB RAM); treat ratios and asymptotic
  behavior as the transferable findings.
- The 15 GB, 3.5M-wide, and 1M bulk-load runs are single observations; smaller configurations were
  repeated three times.
- OS crash / power loss was not tested. Crash tests use SIGKILL with the OS running.
- Backup/PITR, quota, JSONB, vector search, and TDE v2 exist only after the `v3.0.0` tag and are not
  part of the 3.0.0 capability claims.
- No production code, tests, public APIs, database formats, ADRs, or version files were modified. The
  audit directory is the only addition to the repository.
