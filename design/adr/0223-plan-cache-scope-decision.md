# ADR 0223: Keep Plan Caching Connection-Local

**Date:** 2026-12-08
**Status:** Accepted

## Context

ADR 0190-0194 delivered a default-on connection-local parsed/prepared plan
cache with a 256 KiB budget, eager whole-cache invalidation, `sys.plan_cache`
diagnostics, and C ABI/CLI surfaces. DDB-46 asked for two follow-ups:

1. an opt-in process-global cache shared by compatible connections, partitioned
   by database identity; and
2. object-level invalidation using table/index/column references and touch
   generations instead of eager eviction.

Both add synchronization, cross-connection identity/security rules, memory
accounting, and stale-plan risk. The item explicitly permits closing with
measurement when the complexity is not justified.

## Measurement

Fixture: `crates/decentdb/tests/plan_cache_scope_measurements.rs`. It opens
eight connections to the same on-disk database, prepares 32 distinct read-only
queries per connection, repeats the pass, then runs 50 `ALTER TABLE` DDL steps.
Run with `cargo test -p decentdb --test plan_cache_scope_measurements -- --nocapture`.

Recorded on the development host (2026-12-08):

| Measurement | Result |
|---|---|
| 8 connections x 32 first-pass prepares | 72.933 ms total |
| 8 connections x 32 warm prepares | 7.319 ms total (about 10x faster) |
| first-pass hit rate | 0% (cold by construction) |
| 50 DDL invalidations | 51.269 ms total |
| cache behavior after DDL | `total_entries <= 1` (eager invalidation) |

The warm pass confirms that the existing per-connection cache is effective.
The cold cost is about 0.28 ms per parse. A process-global cache would avoid
duplicate cold parses only for identical SQL across connections, but requires
database-identity keys, security-generation checks, cross-connection eviction,
and global accounting. In this fixture the entire cross-connection duplicate
parse budget is under 73 ms for 256 prepares, while the engine's durable write
and query costs dominate application workloads.

Full invalidation under DDL churn costs about 1 ms per DDL step. Re-warming the
single next prepared query is sub-millisecond, so object-level reference
tracking would add a hot-path dependency graph and generation bookkeeping
without a demonstrated user-visible win.

## Decision

Keep the cache connection-local and use eager invalidation. Do not add
process-global sharing or object-level invalidation at this time.

Revisit if production telemetry shows either:

- a multi-connection workload where cold parse cost is a material share of
  request latency and identical SQL dominates; or
- DDL churn where eager invalidation measurably regresses a maintained
  benchmark lane.

Any future process-global implementation must be opt-in, database-identity
partitioned, exclude temp schemas/branches/different policy or extension
generations, expose process-scope diagnostics, and add stale-plan tests before
becoming default-on. Object-level invalidation must retain eager invalidation
as the fallback.

## Consequences

- No new C ABI/version surface and no new lock on the plan-cache hit path.
- `sys.plan_cache_summary.scope` remains `"connection"`.
- The measurement fixture is checked in so the decision can be re-evaluated
  with current hardware rather than relying on stale prose.
