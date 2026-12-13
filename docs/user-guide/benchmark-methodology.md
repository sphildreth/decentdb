# Benchmark Methodology

This page documents how the published DecentDB benchmark numbers are produced.
It is the reference for every chart in the README and the
[benchmark snapshot](benchmarks.md).

## Reproduction environment

The accepted release snapshot was collected on:

| Item | Value |
| --- | --- |
| CPU | AMD Ryzen 9 3900X, 12 cores |
| OS | Linux |
| Process state | warm process |
| Storage state | reused storage |
| OS page cache | not measured (`unknown_os_cache`) |
| Statistical runs | 5 |
| Latency capture | nanoseconds, reported as milliseconds |
| Size measurement | database + WAL after checkpoint |

Benchmark numbers are machine-sensitive. Do not compare p95 values across
different CPUs, storage, or OS cache states without recording that difference.
The accepted snapshot is the release benchmark lane, not a local diagnostic run.

## Chart normalization

README bars are normalized against SQLite (`sqlite_wal_full` = 1.0). Latency
metrics are inverted so a higher bar always means better. The charted metrics
are:

`read_p95_ms`, `join_p95_ms`, `range_scan_p95_ms`, `aggregate_p95_ms`,
`concurrent_read_p95_ms`, `commit_p95_ms`, and `insert_rows_per_sec`.

## Engine profiles

| Profile | Durability | Cache | Coordination | Notes |
| --- | --- | --- | --- | --- |
| `decentdb_balanced_durable` | `wal_sync_full` | 16 MB | `single_process_unsafe` | Balanced embedded profile |
| `decentdb_low_memory_durable` | `wal_sync_full` | 4 MB | `single_process_unsafe` | Constrained-host profile |
| `decentdb_tuned_durable` | `wal_sync_full` | 64 MB | `single_process_unsafe` | Retains paged row sources, disables WAL autocheckpoint |
| `sqlite_wal_full` | WAL + `synchronous=FULL` | SQLite default | single process | `wal_autocheckpoint=0` benchmark tuning |
| `duckdb_engine_default` | engine default | DuckDB default | single process | Forced to one thread for connection parity |

Native cross-engine rows use `process_coordination=single_process_unsafe`
because this is a single-process embedded comparison. Cross-process
coordination is validated separately and is not represented by these bars.

## Metric definitions

All native DecentDB statements are prepared once and reused. Point reads,
joins, range scans, and concurrent reads use the prepared plan cache only; no
prepared result cache can skip execution. The aggregate metric is audited
separately below.

### Point read — `read_p95_ms`

```sql
SELECT name FROM users WHERE id = ?;
```

- Dataset: 100,000 `users` rows.
- Operations: 100,000 point lookups using a deterministic permutation.
- State: warm process, prepared statement.
- Cache: prepared plan cache; no result cache.
- Durability/coordination: profile durability, `single_process_unsafe`.

### Join — `join_p95_ms`

```sql
SELECT u.name, p.bio
FROM join_users u
JOIN join_profiles p ON u.id = p.id
WHERE u.id = ?;
```

- Dataset: 10,000 `join_users` and 10,000 `join_profiles` rows.
- Operations: 1,000 lookups.
- State: warm process, prepared statement.
- Cache: prepared plan cache; no result cache.
- Durability/coordination: profile durability, `single_process_unsafe`.

### Range scan — `range_scan_p95_ms`

```sql
SELECT name FROM users
WHERE id >= ? AND id < ?
ORDER BY id
LIMIT ?;
```

- Dataset: 100,000 `users` rows; each query scans a 100-id window and returns at most 50 rows.
- Operations: 10,000 queries.
- State: warm process, prepared statement.
- Cache: prepared plan cache; no result cache.
- Durability/coordination: profile durability, `single_process_unsafe`.

### Aggregate — `aggregate_p95_ms`

```sql
SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = ?;
```

- Dataset: 10,000 `orders` seed rows, one row per distinct user.
- Operations: 10,000 executions over 10,000 distinct `user_id` values.
- State: warm process, prepared statement.
- Cache: prepared scalar aggregate cache is keyed by snapshot, table state, row
  count, and parameter value with a 256-entry limit. The workload deliberately
  exceeds that limit, so the metric cannot be dominated by cache hits. The
  harness records `aggregate_cache_hits`, `aggregate_cache_misses`, and
  `aggregate_cache_hit_rate`, and marks the metric valid only when the hit rate
  is at most 1%.
- Durability/coordination: profile durability, `single_process_unsafe`.

This native aggregate is **not** the same workload as the Python harness
Aggregate metric. See the reconciliation table below.

### Durable commit — `commit_p95_ms`

```sql
INSERT INTO orders (id, user_id, amount) VALUES (?, ?, ?);
```

- Operations: 1,000 single-row auto-commit inserts with full durability.
- State: warm process, prepared statement.
- Cache: commits are writes; no prepared read cache participates.
- Durability/coordination: `wal_sync_full`, `single_process_unsafe`.

### Insert throughput — `insert_rows_per_sec`

```sql
INSERT INTO users (id, name) VALUES (?, ?);
```

- Operations: 100,000 rows inside one explicit transaction.
- Timing scope: transaction body, excluding begin/prepare and the final commit;
  durable commit cost is reported separately.
- Cache: no read cache participates.
- Durability/coordination: profile durability, `single_process_unsafe`.

### Concurrent read — `concurrent_read_p95_ms`

```sql
SELECT name FROM users WHERE id = ?;
```

- Threads: 4, each performing 25,000 prepared point lookups.
- Dataset: 100,000 `users` rows.
- State: warm process.
- Cache: prepared plan cache; no result cache.
- Durability/coordination: profile durability, `single_process_unsafe`.

## Native and Python harness reconciliation

The native harness uses the Rust API directly. The Python harness drives the
Python binding through FFI and measures end-to-end Python operation latency.
The overlapping metrics are shown side by side at the Python harness 500-op
sweep point:

| Metric | Native balanced (p95) | Python 500-op mean | Explanation |
| --- | --- | --- | --- |
| Point read | 0.001112 ms | 22.04 µs | Python binding/FFI crossing and row materialization dominate the native ~1.1 µs engine path. |
| Range scan (50 rows) | 0.010786 ms | 34.57 µs | Same FFI/materialization overhead; the Python range workload performs multiple cursor operations. |
| Join | 0.001276 ms | 273.11 µs | The Python workload joins larger application tables and materializes full rows; the native metric is a prepared point join. |
| Aggregate | 0.9765 ms | 172.30 µs | **Not comparable.** Native runs `COUNT(*)/SUM` for 10,000 distinct users; Python workload A groups a time range by status. |
| Insert / commit | 2.143M rows/s; 4.32 ms commit p95 | Python harness has update/delete metrics, not a native-style insert loop | Different workload shapes; do not convert between them. |

The Python snapshot is in `docs/assets/benchmarks/python-embedded-compare/`.
The native summary is `data/bench_summary.json`.

## Benchmark integrity

DDB-4 removed executor paths gated on the project's benchmark schemas. Fast
paths now dispatch only on query shape, and
`scripts/check_no_benchmark_schema_paths.py` fails CI if benchmark table or
column names reappear in production executor sources.

## Reproduce

```bash
# Native summary (5 runs per engine/profile)
cargo bench -p decentdb-benches --bench embedded_compare

# Optional Python harness
cd benchmarks/python_embedded_compare
python comparison_runner.py --engines sqlite,duckdb,decentdb --workload workload_a

# Merge, render, and validate the published assets
cd ../..
python scripts/aggregate_benchmarks.py \
  --native-summary data/bench_summary.json \
  --python-embedded-compare-results benchmarks/python_embedded_compare/out/results_merged.json \
  --output data/bench_summary.json
python scripts/make_readme_chart.py
python scripts/visualize_alternative.py
python scripts/validate_release_benchmark_narrative.py \
  --summary data/bench_summary.json \
  --min-tuned-sqlite-wins 3
```
