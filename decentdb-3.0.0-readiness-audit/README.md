# DecentDB 3.0.0 Readiness Audit

Evidence-based assessment of whether DecentDB can support a ground-up,
performance-first rewrite of Decent Bench.

- **Released engine:** DecentDB `3.0.0`, tag `v3.0.0` (annotated object
  `b68278b`), commit `8290ddb` (2026-12-08). Format 14.
- **Checked-out branch:** `work/ddb-2026-12-sprint`, HEAD `e460f6d`
  (`v3.0.0-12-ge460f6d`). Format 16. Contains unreleased fixes and features;
  they are labelled HEAD-only and are **not** attributed to 3.0.0.
- **Verdict:** **ENGINE WORK REQUIRED** for the proposed 15 GB/bounded-memory
  architecture. A 3 GB-scoped rewrite could proceed **READY WITH CONDITIONS**
  using existing APIs. See `REPORT.md` §7.
- **Historical findings:** released 3.0.0 = 0 fixed, 1 partially fixed,
  8 not fixed, 1 superseded. HEAD = 2 fixed, 2 partially fixed, 4 not fixed,
  2 superseded.

## Documents

| File | Contents |
|---|---|
| [`REPORT.md`](REPORT.md) | Executive summary, baseline, counts, key results, critical issues, integration strategy, verdict, prioritized engine work. |
| [`FINDINGS.md`](FINDINGS.md) | ENG-001…ENG-010 with status for both revisions, source line evidence, tests, runtime data, remaining limitations, Decent Bench impact; additional ENG-011…ENG-019. |
| [`BENCHMARKS.md`](BENCHMARKS.md) | Methodology, schemas, ingest/index/query/memory/concurrency/crash/CLI results, profiling, limitations, interpretation. |
| [`API-CAPABILITIES.md`](API-CAPABILITIES.md) | Public Rust and C ABI inventory with 3.0.0/HEAD columns, limitations, and usage examples. |
| [`DECENT-BENCH-IMPLICATIONS.md`](DECENT-BENCH-IMPLICATIONS.md) | Component classifications, mandatory vs optional requirements, recommended integration shape, prioritized engine work. |
| [`environment.json`](environment.json) | Host, toolchain, repository, build, and engine configuration. |
| [`results/benchmarks.json`](results/benchmarks.json) | All raw records by engine/category plus ingest medians and CLI. |
| [`results/benchmarks.csv`](results/benchmarks.csv) | Flattened machine-readable table. |
| [`results/cli_ingest.json`](results/cli_ingest.json) | CLI throughput/RSS summary. |
| [`results/constrained_memory.json`](results/constrained_memory.json) | `ulimit -v 2 GiB` failure evidence. |
| `results/v3.0.0/*.jsonl`, `results/head/*.jsonl` | Per-engine raw harness output (`benchmarks`, `scale`, `queries`, `indexes`, `lifecycle`, `concurrency`, `crash`, `cli`). |
| `results/v3.0.0/limit_3_5m_wide.err`, `results/head/...` | Constrained-memory stderr. |
| `results/head/perf_sort.txt`, `perf_ingest.txt` | `perf report` symbols for ordered top-100 and batched ingest. |
| `scripts/harness/` | Isolated Rust harness (public API only; not a workspace member). |
| `scripts/run_matrix.sh` | Main matrix for one engine (`ENGINE=head|v3.0.0`). |
| `scripts/run_scale.sh` | 10M/3.5M/constraint/constrained-memory scale runs. |
| `scripts/aggregate.py` | Rebuilds `results/benchmarks.json` and `.csv` from JSONL. |

## Reproduce

The audit requires Linux x86-64, Rust 1.100.1, `perf` (optional), ~50 GB free
disk for the 15 GB run, and enough RAM for the measured working set (15.8 GB for
the 15 GB wide run). The released tree is archived from the tag; no production
file is modified.

```bash
# from the repository root
cd decentdb-3.0.0-readiness-audit

# 1. Build HEAD harness + CLI
(cd scripts/harness && \
  AUDIT_GIT_COMMIT=$(git -C ../../../ rev-parse HEAD) \
  CARGO_TARGET_DIR=../../../target cargo build --release --offline --features head)
(cd .. && cargo build --release --offline -p decentdb-cli)

# 2. Archive and build the released tag
mkdir -p ../.tmp/audit/engine-v3.0.0
git -C .. archive 'v3.0.0^{tree}' | tar -x -C ../.tmp/audit/engine-v3.0.0
rm -rf ../.tmp/audit/harness-v3.0.0 && cp -a scripts/harness ../.tmp/audit/harness-v3.0.0
sed -i 's#path = "../../../crates/decentdb"#path = "../engine-v3.0.0/crates/decentdb"#' \
  ../.tmp/audit/harness-v3.0.0/Cargo.toml
(cd ../.tmp/audit/harness-v3.0.0 && \
  AUDIT_GIT_COMMIT=$(git -C ../../../ rev-parse 'v3.0.0^{}') \
  CARGO_TARGET_DIR="$(git -C .. rev-parse --show-toplevel)/.tmp/target-v3.0.0" \
  cargo build --release --offline)
(cd ../.tmp/audit/engine-v3.0.0 && \
  CARGO_TARGET_DIR="$(git -C .. rev-parse --show-toplevel)/.tmp/target-v3.0.0" \
  cargo build --release --offline -p decentdb-cli)

# 3. Main matrices (each ~5-15 minutes; 15 GB scale is separate)
ENGINE=head     FULL=1 ./scripts/run_matrix.sh
ENGINE=v3.0.0   FULL=1 ./scripts/run_matrix.sh

# 4. Scale runs (10M narrow, 3.5M wide, constraints; set FULL=1 for 15 GB)
ENGINE=head     FULL=0 ./scripts/run_scale.sh
ENGINE=v3.0.0   FULL=0 ./scripts/run_scale.sh

# 5. Aggregate
python3 scripts/aggregate.py
```

Databases and synthetic CSVs are written to `<repo>/.tmp/audit/` and are not
committed. No production code was modified; the audit directory is the only
changed path.

## Measurement caveats

- One host: Ryzen 9 3900X, 62 GiB RAM, Fedora 45, btrfs/zstd on NVMe. Treat
  ratios and asymptotic behavior as transferable; absolute MB/s is host- and
  cache-dependent.
- Warm OS page cache; no deliberate cache drop. No OS-crash/power-loss test;
  crash tests use SIGKILL with the OS running.
- Largest runs are single observations. 10k/100k/1M prepared-batch and 100k
  index builds were repeated three times; medians are in `benchmarks.json`.
- The 15 GB scale run is v3.0.0 only; HEAD was measured at 10M narrow and 3.5M
  wide (same `prepared_batch` path).
- The 3.5M-wide 10k-commit run was terminated after 7 minutes at >3 GB RSS; the
  100k-commit result is reported instead.
- `temp_bytes` is measured per run directory; the engine did not create
  temporary files in these workloads.
- No production code, tests, public APIs, database formats, ADRs, or version
  files were modified.
