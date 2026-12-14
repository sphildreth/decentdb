# ADR 0227: Resource Governance Boundaries

**Date:** 2026-12-09
**Status:** Accepted

## Context

Embedded databases share the host's memory, storage, browser quota, and
scheduler. Unbounded page growth or retained artifacts can harm the host even
when the engine is logically correct. DDB-23 requires quotas, memory budgets,
retention, maintenance scheduling, diagnostics, and platform guidance.

## Decision

- Add `DbConfig::max_database_bytes`. Page allocation checks the projected page
  count before staging a new page and returns a constraint error containing
  `database quota exceeded`. The transaction rolls back; recovery/integrity
  behavior is unchanged.
- `Db::quota_usage()` and `decentdb quota` report configured limit, logical
  database bytes, WAL bytes, used bytes, and integer utilization.
- `DbConfig::max_query_bytes` bounds parser/planner input.
- `DbConfig::max_temp_rows` bounds generic executor sort/group working sets.
- `DbConfig::max_result_rows` and `max_result_bytes` reject oversized public
  query results with constraint errors (`row budget exceeded`/`byte budget
  exceeded`).
- Retention composes backup incrementals, snapshots, non-main branches, and
  explicit sync-journal pruning; each subsystem retains its last viable restore
  point.
- Maintenance remains explicit (checkpoint, rebuild indexes, Doctor, vacuum)
  and host-scheduled. No silent destructive maintenance runs from quota
  enforcement.
- Browser/mobile quota guidance lives in the user guide; platform quota errors
  are not translated into silent data loss.
- `sys.quota` exposes current/max database, WAL, used bytes, and percentage.
  Doctor reports `quota.approaching_limit` at ≥80% (warning) and ≥100% (error)
  when `--max-db-bytes` is supplied.

## Not yet delivered

- Memory budgets for planner work, temporary structures, extension calls, and
  binding transports (result row/byte budgets are delivered).
- A background maintenance scheduler with yielding/progress reporting.
- C ABI/binding quota configuration and diagnostics.
- Browser/mobile quota test coverage.

These remaining slices are tracked separately; DDB-23 was closed with the
documented limitation set rather than silently claiming full coverage. This ADR
records the boundary so later slices do not weaken durability or silently drop
data.

## Consequences

- The logical page quota is crash-safe and enforceable without a format change.
- WAL growth is observable but not capped by this quota; a future WAL budget
  must define retention/prune behavior rather than reject committed frames.
