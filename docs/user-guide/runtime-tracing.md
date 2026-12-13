# Runtime Tracing and Advisors

Runtime tracing is opt-in, in-memory, bounded, and process-local. It powers
`sys.slow_queries`, `sys.lock_waits`, `sys.sessions`, `sys.index_usage`, and
Doctor/advisor evidence. It is disabled by default.

## Enable

```rust
use decentdb::{Db, DbConfig, tracing::{RuntimeTracingConfig, SqlTextMode}};

let config = DbConfig {
    tracing: RuntimeTracingConfig {
        enabled: true,
        sql_text: SqlTextMode::Template,
        ..RuntimeTracingConfig::default()
    },
    ..DbConfig::default()
};
let db = Db::open_or_create("app.ddb", config)?;
```

`SqlTextMode`: `None` (default; fingerprint only), `Template` (literals
removed), `Redacted`, or `Full` (debug-only explicit opt-in). Parameter values
are not captured by default.

Per-family defaults when enabled: 256 slow queries, 512 lock waits, 1,024 index
usage rows, 256 sessions, 2 MiB total trace budget. Each family has a threshold
and max-events setting; set `enabled = false` or a zero threshold to disable a
family.

## Views

| View | Contents |
|---|---|
| `sys.sessions` | Active/recent logical sessions and handle identity |
| `sys.slow_queries` | Threshold-exceeding statements with timing/outcome/rows |
| `sys.lock_waits` | SQL write-lock and process-coordination waits |
| `sys.index_usage` | Planner/executor index usage and maintenance counters |
| `sys.doctor_findings` | Latest Doctor/advisor findings |
| `sys.fix_plan` / `tracing --view fix-plan` | Safe/manual actions; never applied automatically |

```bash
decentdb tracing --db app.ddb --view slow-queries
decentdb tracing --db app.ddb --view lock-waits --format table
decentdb tracing --db app.ddb --view index-usage --reset
decentdb tracing --db app.ddb --view doctor-findings
decentdb tracing --db app.ddb --view fix-plan
```

`--reset` queries first, then clears the selected trace store. Buffers evict
oldest events when full; `evicted_before_event_id` is exposed per event.

## Advisors and Doctor

Advisors consume trace snapshots and existing `sys.*` facts through Rust APIs,
not recursive SQL under internal locks. Findings carry stable identity,
severity, confidence, evidence, and a recommendation. Advisor families include
plan/query, missing-index, conservative unused/redundant index, schema lint,
contention, WAL/storage, JSON path, and sync/branch/browser/mobile guidance.
No advisor performs automatic schema changes. Inspect suggested safe and manual
actions with `decentdb tracing --view fix-plan` (or apply the separate v1 fix
catalog with `decentdb doctor --fix`).

## Privacy and overhead

Tracing is process-local and in-memory; nothing is durably written or exported
unless your code reads it. SQL text defaults to fingerprint/template mode, and
object names, paths, parameters, and credentials are redacted by default.
Disabled tracing has no event-buffer allocation for the families it disables.
Enabled overhead is bounded by the memory/event budgets; benchmark your workload
if you enable `Full` SQL text.

See ADRs 0186–0189 and the Doctor guide.
