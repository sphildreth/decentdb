# ADR 0221: Cost-Based Join Reordering

**Date:** 2026-12-08
**Status:** Accepted

## Context

The first cost-based planner slice selected an `IndexedJoin` for a two-table
equality join when a useful B-tree index existed. It did not reorder explicit
`JOIN ... ON` chains, and comma-separated `FROM` items were only ordered when
the optimizer saw equality predicates in the `WHERE` clause. Multi-table plans
therefore fell back to the original textual order and often used nested loops
even when every join had an index.

## Decision

`planner::rewrite_join_order` flattens inner `JOIN ... ON` trees and
comma-separated table lists into a relation set plus equality predicates. Any
non-inner join, non-`ON` constraint, or non-table relation disables reordering
for that query and leaves the original plan intact.

Search space:

- Up to 6 relations: dynamic programming over subsets (`2^n` states, at most
  64 for 6 relations), keeping the cheapest left-deep plan per subset.
- More than 6 relations: deterministic greedy fallback. Relations are sorted by
  estimated rows, then joined in that order while selecting the cheapest
  available algorithm per step.
- Only left-deep trees are enumerated. Bushy trees and cross joins without
  equality predicates are out of scope.

Cost inputs:

- Estimated rows from `ANALYZE` table stats when present; otherwise the
  `PLANNER_TABLE_ROWS_HEURISTIC` (1,000 rows) and range/equality selectivity
  constants.
- For each candidate join, `choose_join_plan` compares `IndexedJoin` probe cost
  against a `HashJoin` (build right + probe left) and `NestedLoopJoin` for
  non-equi predicates. Index probe cost uses `index_stats` (`entry_count /
  distinct_key_count`) when available, so a selective join index beats a hash
  build; without index stats it falls back to a logarithmic lookup estimate.
  The cheapest supported algorithm is retained.

Pruning and guards:

- The subset DP is capped at `2^6 = 64` states; larger joins use the greedy
  fallback so planning time does not explode.
- Statistics staleness is safe: missing/stale stats select the heuristic rows
  estimate, which only affects plan choice, not results.
- Reordering rebuilds only equi-join conditions. Every original `ON` term and
  `WHERE` predicate is re-applied as a residual `Filter` above the new tree, so
  a single-table predicate or non-equi `ON` term can never be dropped.

## Consequences

- Explicit multi-table inner joins now use indexed/hash joins in a cost-driven
  order and `EXPLAIN` shows the chosen tree, algorithm, and index.
- `EXPLAIN` shows a residual `Filter` containing the original join predicates in
  addition to the join tree. Execution continues to use the existing executor
  paths; the planner tree is authoritative for `EXPLAIN` and future execution.
- Outer joins are deliberately not reordered. Changing the order of an outer
  join changes NULL-extension semantics.
- Query rewrites that introduce cross joins without equality predicates keep
  the original order; the planner does not invent a join condition.
