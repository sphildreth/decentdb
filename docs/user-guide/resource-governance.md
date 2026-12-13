# Resource Governance and Quotas

!!! note "Unreleased"
    This feature is on `main` and is not part of the latest published 3.0.0
    release; it will ship in the next release.

DecentDB supports a logical database byte quota that rejects growth before a
write is committed. The quota covers allocated database pages; WAL bytes are
reported separately in `quota_usage` but do not silently discard committed
data.

## Configure a quota

Rust:

```rust
use decentdb::{Db, DbConfig};

let config = DbConfig {
    max_database_bytes: Some(256 * 1024 * 1024),
    ..DbConfig::default()
};
let db = Db::open_or_create("app.ddb", config)?;
let usage = db.quota_usage()?;
println!("{}% of {:?}", usage.usage_percent, usage.max_database_bytes);
```

CLI diagnostics:

```bash
decentdb quota --db app.ddb --format json
```

When page allocation would exceed the limit, the write fails with a constraint
error containing `database quota exceeded`; the transaction is rolled back and
reopening the database runs normal recovery/integrity checks. Reads and updates
to already-allocated pages remain available.

## Result memory budgets

Rust callers can bound planner input and a single materialized result:

```rust
let config = DbConfig {
    max_query_bytes: Some(256 * 1024),
    max_temp_rows: Some(100_000),
    max_result_rows: Some(100_000),
    max_result_bytes: Some(64 * 1024 * 1024),
    ..DbConfig::default()
};
```

`max_query_bytes` rejects oversized SQL before parsing/planning.
`max_temp_rows` bounds generic executor sort/group working sets before they are
materialized.

Exceeding either budget returns a constraint error containing `row budget
exceeded` or `byte budget exceeded` instead of building an unbounded result.
The byte estimate counts text/blob payloads plus a small per-cell overhead.
Budgets apply to the public `execute`/`execute_with_params` result path; they
do not yet cover planner work, temporary build structures, extension calls, or
binding transport buffers.

## Retention and maintenance

`decentdb backup retention --db app.ddb ...` composes backup, snapshot, branch,
and sync-journal retention while preserving each subsystem's last viable restore
point.

Maintenance is explicit but can be throttled and observed:

```bash
decentdb maintenance run --db app.ddb \
  --steps analyze,integrity,checkpoint,rebuild-indexes \
  --delay-ms 50 --max-duration-ms 60000 --format json
```

Each step reports `ok`, `failed`, or `skipped` with elapsed milliseconds. The
delay is a cooperative pause between steps, and the time budget skips remaining
steps rather than starting work past the deadline. Hosts schedule this command
during safe windows; quota enforcement never starts maintenance silently.

`sys.quota` exposes current/max bytes and percentages, and Doctor reports
`quota.approaching_limit` (warning at ≥80%, error at ≥100%). See ADR 0227 for the
governance boundaries.

## Browser and mobile

OPFS/browser and mobile platforms enforce their own storage quotas. Treat the
DecentDB quota as an application-level guard, not a substitute for platform
quota handling:

- Chromium/Firefox/Safari OPFS: call `navigator.storage.estimate()` before large
  imports, handle `QuotaExceededError` by closing the owner worker and
  checkpointing, and keep backups/retention bounded.
- iOS/Android: use the platform file-system capacity APIs and the app's
  container quota; a DecentDB quota error is recoverable only if the host can
  free space or raise its own container allowance.
- WASM builds expose quota errors through the normal structured error path.
  Browser quota exhaustion cannot be simulated deterministically in the
  unit-test harness; the web smoke suite covers owner/worker lifecycle and the
  docs require hosts to test quota handling on their target browsers.

## Limits

- The quota is logical page allocation only. It does not limit WAL size.
- Result row/byte budgets, `sys.quota`, Doctor quota findings, and the throttled
  `maintenance run` workflow are implemented. Planner/temporary/extension/
  transport budgets, background maintenance scheduling, browser/mobile quota
  tests, and full binding config parity remain tracked in DDB-23.
