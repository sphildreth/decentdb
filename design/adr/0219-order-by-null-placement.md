# ADR 0219: ORDER BY NULL Placement and PostgreSQL-Compatible Defaults

**Date:** 2026-12-06
**Status:** Accepted

## Context

`ORDER BY ... NULLS FIRST|LAST` parsed but was silently ignored: the AST carried
only the direction and collation, `normalize_order_by_node` dropped
`sortby_nulls`, and every executor comparator used the raw value ordering
(`NULL` before every non-NULL value). The default placement was therefore
SQLite-like (`ASC` NULLs first, `DESC` NULLs last), while the project advertises
PostgreSQL-like SQL and parses SQL with the PostgreSQL parser. ADR 0106 had
recorded the divergence for window functions without resolving it.

Silent wrong ordering is worse than an unsupported-feature error: it affects
paginated queries, top-N reports, window functions, `DISTINCT ON`, set
operations, and stored view definitions that are dumped and recreated.

## Decision

- DecentDB targets PostgreSQL NULL-ordering semantics for `ORDER BY`.
- Default placement is `ASC` → `NULLS LAST` and `DESC` → `NULLS FIRST`.
- An explicit `NULLS FIRST`/`NULLS LAST` overrides the default and is
  independent of `ASC`/`DESC`.
- The placement is part of the SQL AST (`OrderBy::nulls_first`), is emitted by
  `to_sql`, survives view creation and `dump_sql`, and is honored by the
  generic executor, aggregate `ORDER BY`, window functions, `DISTINCT ON`, set
  operations, joins, and grouped/top-N sorting.
- The three-value representation (`None`, `Some(true)`, `Some(false)`) keeps
  "no explicit clause" distinct from an explicit placement so serialization can
  round-trip the original statement.
- `compare_values` retains its `NULL`-low value ordering for non-`ORDER BY`
  uses. NULL placement is applied by the ORDER BY comparator, not by changing
  the canonical value comparison.
- Index-ordered scans encode NULL keys before non-NULL keys. A fast path that
  streams an index in key order may only be used when the requested placement
  matches the index's natural placement, or when the ordered column is
  `NOT NULL`. Otherwise the executor falls back to the generic path and sorts.
  This preserves correctness without changing the on-disk index encoding or
  requiring an index rebuild.

## Consequences

- Application-visible results change for nullable `ORDER BY` columns. The
  default now matches PostgreSQL; queries that relied on SQLite's opposite
  placement must add an explicit `NULLS FIRST`/`NULLS LAST`.
- Existing SQLite-oriented tests and examples that assumed NULLs first on
  ascending order were updated and now assert exact row order.
- Ordered index fast paths decline for nullable columns unless the requested
  placement matches the index encoding, so some queries may take the generic
  sort path. Correctness takes precedence over the optimization; a later change
  may add a NULL-aware two-range index scan.
- No persistent format, WAL, C ABI, or index-key encoding change is introduced.
- `docs/user-guide/sql-reference.md` and the SQL feature matrix document the
  default and explicit placement, and the changelog records the behavior change.

## Validation

- Exact-order matrix for the default and all explicit combinations on a table
  scan and with a secondary index on a nullable column.
- View creation, `dump_sql`, and query-after-dump round trip.
- Window-function `ROW_NUMBER` ordering and `DISTINCT ON` selection with NULLs.
- Full engine test suite, formatting, and Clippy with denied warnings.
