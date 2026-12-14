# Benchmarks

This page collects the current Python embedded comparison charts and a plain-language summary of where DecentDB is leading or trailing in the pack.

## Benchmark snapshot metadata

<!-- BENCHMARK_AUTOGEN_METADATA_START -->
- Document updated: 2026-12-08 21:19:05 UTC
- Ranking snapshot: final sweep point at `500` operations from the exported benchmark bundles in `docs/assets/benchmarks/python-embedded-compare/`
<!-- BENCHMARK_AUTOGEN_METADATA_END -->

### Engine version stamps

| Engine | Version stamp | Source |
| --- | --- | --- |
| DecentDB | 3.1.0 | Workspace package version |
| SQLite (`SQLite_wal_full`) | 3.52.0 | Benchmark-reported engine version |
| DuckDB | 1.5.1 | Benchmark-reported engine version |
| H2 (`JDBC`) | 2.2.224 | Benchmark-reported engine version |
| Apache Derby (`JDBC`) | 10.16.1000001.1901046 | Installed `derby.jar` manifest |
| HSQLDB (`JDBC`) | 2.7.4 | Installed `hsqldb.jar` manifest specification version |

## Native aggregate metric and prepared caches

The native `embedded_compare` harness measures a prepared `COUNT(*)`/`SUM(amount)`
aggregate over the `orders` table. An earlier revision executed that query only
100 distinct `user_id` values, all of which fit in the prepared scalar aggregate
cache (256 entries). The reported p95 was therefore mostly a cache hit
(`0.0005 ms`) rather than aggregate execution.

The corrected workload uses `10,000` distinct `user_id` values over `10,000`
executions, so a cache entry cannot be reused. The harness also records
`aggregate_cache_hits`, `aggregate_cache_misses`, and
`aggregate_cache_hit_rate` in `data/bench_summary.json`; the run asserts that the
hit rate stays at or below 1% and labels the metric `valid` or
`not_applicable`. Point-read, join, range-scan, and concurrent-read metrics use
the prepared *plan* cache only, with no result cache that can skip execution.

The Python harness Aggregate number on this page is a different workload
(workload A groups a time range by status); at the 500-operation sweep point it
reports roughly `102 us/op` for DecentDB. That is not directly comparable to the
native prepared scalar aggregate, and in particular the old `0.0005 ms` native
value must not be read as a like-for-like win. Both numbers are published so the
difference is explicit rather than hidden.

> **Snapshot status:** the native summary, Python comparison assets, and README
> chart are refreshed from the release benchmark lane. The native aggregate p95
> is measured from a cache-audited run (0 hits / 50,005 misses). See
> [Benchmark Methodology](benchmark-methodology.md) for datasets, SQL, profiles,
> and the native-vs-Python reconciliation before comparing the two harnesses.

## Overview

These benchmark results come from the Python embedded comparison harness in `benchmarks/python_embedded_compare/`.
The native release harness is documented separately in [Benchmark Methodology](benchmark-methodology.md).
The goal of that harness is not to produce a single marketing number, but to compare DecentDB against other embedded engines across a small set of repeatable workloads using the same orchestrator, dataset shape, and measurement flow.

What this benchmark is measuring:

- Embedded database behavior under the same Python-driven benchmark runner
- Mean latency across a sweep of operation counts
- Read-heavy and write-heavy query shapes, not just one microbenchmark
- Relative standing of DecentDB versus a mixed pack of native and JVM-backed embedded engines

Database engines included on this page:

- DecentDB
- SQLite (`SQLite_wal_full` configuration)
- DuckDB
- H2 (`JDBC`)
- Apache Derby (`JDBC`)
- HSQLDB (`JDBC`)

Workloads covered here:

- `workload_c`: a flat-table benchmark focused on indexed point lookups and full scans, intended to mirror the simpler Python binding access pattern more closely
- `workload_a`: an OLTP-ish orders-and-customers workload covering point selects, range scans, joins, aggregates, updates, and deletes

How to interpret the results:

- Lower mean latency is better.
- The summary table at the top uses the final sweep point shown in the charts: `500` operations.
- The charts underneath show the full trend across `10`, `50`, `100`, `250`, and `500` operations.
- A strong result on one benchmark does not imply the same result on all benchmarks; this page is meant to show both the strong and weak areas clearly.

The summary table below uses the latest sweep point shown in the charts: `500` operations. Lower mean latency is better.

## At-a-glance summary

<!-- BENCHMARK_AUTOGEN_SUMMARY_START -->
| Workload | Benchmark | Leader at 500 ops | Leader mean latency (us/op) | DecentDB mean latency (us/op) | DecentDB rank | Reading |
| --- | --- | --- | ---: | ---: | --- | --- |
| Workload C | Full scan | SQLite_wal_full | 552.34 | 1486.93 | 3rd of 6 | Trailing |
| Workload C | Point select | SQLite_wal_full | 6.18 | 17.96 | 2nd of 6 | Near the front |
| Workload A | Point select | SQLite_wal_full | 6.13 | 22.04 | 2nd of 6 | Near the front |
| Workload A | Aggregate | SQLite_wal_full | 60.96 | 172.30 | 2nd of 6 | Near the front |
| Workload A | Join | SQLite_wal_full | 29.96 | 273.11 | 2nd of 6 | Near the front |
| Workload A | Range scan | SQLite_wal_full | 6.28 | 34.57 | 2nd of 6 | Near the front |
| Workload A | Delete | H2(JDBC) | 45.02 | 410.92 | 5th of 6 | Trailing |
| Workload A | Update | H2(JDBC) | 58.52 | 459.07 | 5th of 6 | Trailing |
<!-- BENCHMARK_AUTOGEN_SUMMARY_END -->

Notes:

- `0.00 us/op` means the chart data rounded the measured mean latency down to zero at this display precision. It does not mean the operation was literally free.
- `6th of 6` on a chart means DecentDB was slowest for that specific benchmark at that specific operation count. It is not an overall ranking across all benchmarks.
- These charts come from the exported benchmark bundles in `docs/assets/benchmarks/python-embedded-compare/`.

## How to read these charts

Use this page in two passes:

1. Check the summary table first. It tells you where DecentDB ranks at the `500`-operation sweep point for each benchmark.
2. Then look at the matching chart to see the full curve across `10`, `50`, `100`, `250`, and `500` operations.

Reading rules:

- Lower mean latency is better.
- The dark DecentDB series is emphasized so you can find it quickly.
- The badge on each per-benchmark chart reports DecentDB's rank for that benchmark at the final sweep point.
- A rank like `2nd of 6` means only one engine was faster on that metric at `500` ops.
- A rank like `6th of 6` means DecentDB was slowest on that benchmark at `500` ops, not that it was worst overall.

Example:

<!-- BENCHMARK_AUTOGEN_EXAMPLES_START -->
- In `workload_c / full_scan`, DecentDB is `3rd of 6`, so it trails SQLite and DuckDB on that benchmark at `500` ops.
- In `workload_a / update`, DecentDB is `5th of 6`, so it trails the pack on that specific write-path measurement.
- In `workload_a / point_select`, DecentDB is `2nd of 6`, which is a competitive result even though it is not the leader.
<!-- BENCHMARK_AUTOGEN_EXAMPLES_END -->

## Workload C: Flat-table binding parity

This workload mirrors the simpler Python binding access pattern more closely than the OLTP-style canonical suite.

### Overview

![Workload C overview](../assets/benchmarks/python-embedded-compare/workload_c/latency-overview.png)

### Point select

![Workload C point select](../assets/benchmarks/python-embedded-compare/workload_c/point_select-latency.png)

### Full scan

![Workload C full scan](../assets/benchmarks/python-embedded-compare/workload_c/full_scan-latency.png)

## Workload A: OLTP-ish orders

This workload uses the canonical orders-and-customers schema and is more sensitive to write-path and relational execution behavior than workload C.

### Overview

![Workload A overview](../assets/benchmarks/python-embedded-compare/workload_a/latency-overview.png)

### Point select

![Workload A point select](../assets/benchmarks/python-embedded-compare/workload_a/point_select-latency.png)

### Range scan

![Workload A range scan](../assets/benchmarks/python-embedded-compare/workload_a/range_scan-latency.png)

### Join

![Workload A join](../assets/benchmarks/python-embedded-compare/workload_a/join-latency.png)

### Aggregate

![Workload A aggregate](../assets/benchmarks/python-embedded-compare/workload_a/aggregate-latency.png)

### Update

![Workload A update](../assets/benchmarks/python-embedded-compare/workload_a/update-latency.png)

### Delete

![Workload A delete](../assets/benchmarks/python-embedded-compare/workload_a/delete-latency.png)
