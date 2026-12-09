# ADR 0225: Default-Profile Insert, Cold-Open, and Storage Decision

**Date:** 2026-12-08
**Status:** Accepted

## Context

DDB-47 tracked the remaining default-fast measurement gaps: insert throughput,
cold open, and checkpointed storage size. The target was at least 1,779,000
insert rows/sec on the accepted embedded-compare lane, with no durability
weakening (`wal_sync_full`).

## Measurement

Accepted lane: `cargo bench -p decentdb --bench embedded_compare` (single-thread
prepared statement OLTP, 100,000-row transaction, 5 runs, AMD Ryzen 9 3900X,
Linux, warm process, `single_process_unsafe`, `wal_sync_full`). Full data is in
`data/bench_summary.json`.

| Engine/profile | Insert rows/sec | ± stddev | Checkpointed size |
|---|---:|---:|---:|
| DecentDB balanced (default mapping) | 2,553,816 | 75,545 | 4.02 MB |
| DecentDB low_memory | 2,622,933 | 71,033 | 4.02 MB |
| DecentDB tuned_durable | 3,147,021 | 200,966 | 4.45 MB |
| SQLite WAL + synchronous=FULL | 1,993,300 | 102,341 | 2.39 MB |
| DuckDB engine default | 3,619 | 26 | 3.26 MB |

All DecentDB profiles exceed the 1,779,000 rows/sec target. The former insert
gap versus SQLite is closed on this lane; SQLite is about 22% slower for the
balanced profile. Auto-commit commit p95 is reported separately (about 7.5 ms)
and is dominated by durable WAL sync, not the transaction-body insert loop.

Cold-open fixture (`insert_profile_measurements`): 100,000-row checkpointed
database, first `SELECT COUNT(*)`:

| Cache | Insert rows/sec | Cold open |
|---:|---:|---:|
| 4 MiB | 1.43M | 0.09 ms |
| 8 MiB | 1.67M | 0.11 ms |
| 16 MiB | 1.60M | 0.10 ms |
| 64 MiB | 1.68M | 0.09 ms |

Lazy default-open work means the first query does not materialize the table;
cold open is sub-millisecond on this fixture. The tuned durable profile uses
resident (non-paged) row storage, opens that fixture in about 10 ms, and trades
cold-open latency for a much smaller checkpointed file. That tradeoff is
already exposed as an explicit profile choice.

## Root cause

- **Insert throughput:** the remaining transaction-body cost is row encoding
  plus primary-key/index maintenance. It is not WAL fsync (a diagnostic
  `WalSyncMode::Normal` run is not consistently faster) and not statement
  parsing (prepared statement reuse). The delivered profiles are above target.
- **Cold open:** lazy table/index materialization keeps the durable default
  sub-millisecond for the measured fixture. The tuned profile deliberately
  retains resident rows, so its higher cold-open cost is expected.
- **Storage size:** DecentDB's checkpointed file is ~68% larger than SQLite on
  the 100k-row fixture (4.02 MB vs 2.39 MB). Paged row manifests, row-id
  locators, and index payloads account for the difference. The tuned profile
  is slightly larger (4.45 MB) because it retains more resident structure.

## Decision

- Keep the current default/balanced/low_memory/tuned profiles; no durability
  weakening and no benchmark-specific code path.
- Do not implement page/key/layout compression now. The measured storage gap
  does not justify a format/layout change without a dedicated ADR, format
  version bump, ADR 0131 migration parser, and crash/recovery coverage. Revisit
  if a maintained lane shows storage as the dominant deployment constraint.
- Cold-open is not a remaining gap on the durable default fixture; retain the
  tuned profile as the explicit resident-memory/smaller-file tradeoff.
- Keep `insert_profile_measurements` as the reproducible cache-sweep fixture.

## Consequences

- DDB-47 closes with measured evidence rather than a format change.
- `data/bench_summary.json` and the rendered benchmark charts are regenerated
  from the accepted lane.
- Any future compression proposal must carry measured file-size/read/write
  impact, format migration, and crash tests per ADR 0131.
