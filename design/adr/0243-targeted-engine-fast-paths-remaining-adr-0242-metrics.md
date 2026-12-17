# ADR 0243: Targeted Engine Fast Paths for the Remaining ADR 0242 Metrics

**Date:** 2026-12-17
**Status:** Accepted (2026-12-17; follow-up scope authorized by the user; implementation complete; validation recorded below)
**Tracking:** DDB-148 (mission); related DDB-137 (point/join/per-statement engine overhead) and DDB-139 (substring/search)

## Context

ADR 0242 established a native C-extension statement/result fast path for the
Python binding. Implementing the binding portions of that ADR showed that three
of the five target metrics are not binding-bound after all; SQL execution or
first-use preparation dominates their remaining gap.

The observations below come from the ADR 0242 profiling pass (engine trace
scopes and in-situ `EXPLAIN ANALYZE`):

| metric | binding result | engine observation |
|---|---:|---|
| movie.movie_tag_search_s | 1.679x loss (3-run median) | `generic_evaluate` alone is about 0.27-0.31 ms; SQLite's total is about 0.24 ms. The three-table indexed-join projection fast path does not run because the driving filter is on the third table, not the root. |
| movie.movie_watchlist_s | 1.830x loss (3-run median) | The generic plan starts with a scan of all `Movies`, probes `Watchlist` per movie, then left-joins `Reviews`; `generic_evaluate` is about 0.10-0.13 ms while SQLite's total is about 0.09 ms. There is no three-table inner-parent plus left-child aggregate fast path. |
| showdown.showdown_upsert_s | 1.504x loss (3-run median) | First execution includes statement preparation. A native combined prepare/execute binding call recovered only about 0.01 ms; a first-use one-shot execute was slower and was reverted. |
| showdown.showdown_keyset_pagination_s | 0.998x median; DDB still slightly slower in absolute time | The engine path is short; the remaining gap is mostly C ABI reset/step/fetch crossings and driver orchestration. |
| showdown.showdown_substring_like_s | 0.978x win (3-run median) | The mandatory flip is achieved, but the margin is thin; a combined zero-parameter fetch call would reduce the remaining ABI crossings. |

All target 3-run blocks maintained `movie=ok` and `showdown=ok` equivalence.
The binding-only result and the contemporaneous controls are in
`.tmp/perf-iterate/post-opt2d-analysis.txt` and related result files.

The remaining fixes touch planner/executor fast paths and first-use engine
preparation. They are outside the binding-only scope of ADR 0242. The user
explicitly authorized a follow-up ADR and continued work on 2026-12-17.

## Decision

Adopt targeted engine fast paths and one additive C ABI family, keeping the
generic executor and existing C ABI as the correctness fallback:

1. **Tag search (three-table inner join root selection).** Extend the existing
   indexed-join limit-projection analyzer to choose the table carrying the
   single-table driving equality as the join root when the join graph is a
   tree of inner joins and the query does not require the original root's
   row-id/natural ordering. Reorder the aligned join constraints accordingly.
   Keep the current analyzer behavior as the fallback for outer joins, views,
   temporary tables, unsupported predicates, or natural-order plans.
   This does not change planner semantics or result order; it only allows an
   existing executor fast path to recognize a reordered inner-join tree.

2. **Watchlist (filtered inner-join parent plus left-join aggregate).** Add a
   fast path for a three-table chain where:
   - a single-table indexed equality filter is on the first table of an inner
     join pair;
   - the second inner table is reached through a primary-key/unique lookup and
     is the grouped parent;
   - an indexed left join feeds the aggregate child; and
   - the selected aggregate and ordering use the existing known aggregate
     kinds and projection order helpers.

   The parent relationship must determine one grouped row. Because the
   benchmark schema has no unique constraint on `(UserHandle, MovieId)`, the
   fast path must verify at execution time that the filtered root rows map to
   distinct grouped parent rows and fall back to the generic executor if they
   do not. This preserves exact grouping semantics when duplicate watchlist
   rows exist.

3. **First-use literal upsert preparation.** Add a prepare-path fast path for
   the simple literal `INSERT ... ON CONFLICT ... DO UPDATE/DO NOTHING` grammar
   already recognized by the simple upsert parser. Reuse the existing prepared
   insert machinery instead of rebuilding the generic statement/plan path. All
   statements outside that grammar and all parameter-bearing forms retain the
   normal prepare path. This changes no transaction, conflict-resolution, or
   durability semantics.

4. **Additive C ABI combined fetch family.** Add zero-parameter and
   parameterized combined fetch functions for both the generic row-view matrix
   and the compact row-view matrix:
   - `ddb_stmt_reset_step_fetch_row_views`
   - `ddb_stmt_rebind_values_fetch_row_views`
   - `ddb_stmt_reset_step_fetch_compact_row_views`
   - `ddb_stmt_rebind_values_fetch_compact_row_views`

   The compact cell is a 24-byte value with the same semantic tags as
   `ddb_value_view_t`, documented in `include/decentdb.h`. Existing C ABI
   functions and signatures remain unchanged. The Python native extension uses
   the compact family for the target result shapes and decodes them directly.
   A breaking ABI change would require a new ADR.

5. **No benchmark-specific shortcuts.** No SQL rewrite, benchmark query API,
   timing/fairness change, cache-default change, or durability relaxation. The
   fast paths must produce the same rows, types, ordering, null placement,
   errors, and grouping as the generic path and must fall back cleanly.

6. **Prepared-statement plan caches.** Cache analyzed plans on
   `PreparedStatement` for the three-table indexed-join projection path and the
   filtered inner-parent left-join aggregate path. The cache owns the analyzed
   plan and the table names, order-by plan, natural-order decision, and root
   index name. Watchlist entries also own the resolved parameter-dependent
   filter/limit/offset and validate the exact driver parameter values. Entries
   are valid only for the prepared query pointer and the runtime index-state
   epoch; any mismatch reanalyzes and replaces the entry. The guard applies
   only to the prepared top-level query, so nested or unrelated queries use the
   normal analyzer. These are plan caches, not result caches: row data is always
   read from the live runtime.

7. **Sorted three-table leaf top-K.** When a three-table inner join has a
   driving filter, all output columns from the leaf table in leaf schema order,
   and a small finite `LIMIT`, collect leaf row ids while decoding only the
   order-key columns, sort candidates with the normal projection-order
   comparator, and fetch full leaf rows only for retained candidates. Ties keep
   the normal stable order. Queries outside the conservative bound use the
   existing full-row path.

8. **Paged row-id range scans and cached LIKE projections.** Implement the
   existing row-id range projection method for paged table sources so bounded
   or lower-bounded row-id queries with finite limits iterate the directory
   instead of probing each row id. Extend the contains-LIKE projection path to
   use the existing decoded text-column cache when the projection only needs the
   row-id alias and the filter column, and add the analogous runtime-trigram
   text-cache projection. Both paths fall back when the cache is unavailable,
   incomplete, or the projection needs other columns.

## Alternatives considered

1. **Broad planner filter-aware join reordering (including outer-join
   subtrees).** Deferred: it could help more queries, but it changes a broad
   planner surface and needs its own cost/regression analysis. The targeted
   analyzer/path changes above keep the risk local.
2. **Only binding-layer changes.** Insufficient: the engine execution or
   preparation alone exceeds SQLite's total for tag, watchlist, and upsert.
3. **Change the benchmark queries or parameters.** Rejected by the mission's
   fairness rules.
4. **Relax durability or cache defaults.** Rejected; the durable-write losses
   belong to DDB-147 and are out of scope for this mission.
5. **Replace the generic executor for these shapes without a fallback.**
   Rejected; every new fast path must retain a generic fallback and tests.

## Consequences

- Tag and watchlist move off the generic evaluator onto projected/indexed join
  and aggregate paths, with analyzed plans reused by prepared statements.
- Upsert first-use latency drops without changing the prepared write path or
  durability semantics.
- Keyset and substring use the additive combined C ABI and compact row views;
  substring also benefits from the decoded text-column cache.
- The analyzer, executor and C ABI surface grow; differential tests, fallback
  tests, C ABI smoke tests and the full pre-commit suite are required.
- Plan caches retain analyzed metadata only. They are validated by the
  prepared query pointer and index-state epoch (and exact parameter values for
  watchlist); row data is read live and is never cached by these plans.
- No WAL, file format, checkpoint, cache or durability default changes.

## Implementation outcome (2026-12-17)

The implementation covers the engine, C ABI, and Python driver surfaces above.
The main code paths are in `crates/decentdb/src/exec/fast_paths.rs`,
`exec/joins.rs`, `exec/mod.rs`, `exec/simple_queries.rs`, `exec/manifest.rs`,
`exec/table_data.rs`, `db.rs`, `db/prepared_fast_paths.rs`, `c_api.rs`,
`include/decentdb.h`, `bindings/python/decentdb/_fastdecode.c`, and
`bindings/python/decentdb/__init__.py`.

Measured with the frozen `bench_complex.py` command, 3 runs per state, medians.
The control baseline was built from the post-merge commit `cd7b73c` via
`git archive` and run from that tree in the same session, with its own native
library and Python extension. The final current state was then run with the
same command and arguments. Every run on both sides reported `movie=ok` and
`showdown=ok` equivalence.

| metric | control DDB | control SQLite | control ratio | final DDB | final SQLite | final ratio |
|---|---:|---:|---:|---:|---:|---:|
| movie.movie_tag_search_s | 436.151 us | 254.780 us | 1.733 | 239.781 us | 243.061 us | 0.980 |
| movie.movie_watchlist_s | 177.231 us | 100.010 us | 1.772 | 81.080 us | 91.330 us | 0.888 |
| showdown.showdown_upsert_s | 219.031 us | 138.520 us | 1.504 | 128.250 us | 136.221 us | 0.911 |
| showdown.showdown_keyset_pagination_s | 67.341 us | 51.411 us | 1.276 | 49.510 us | 57.101 us | 0.955 |
| showdown.showdown_substring_like_s | 3.605021 ms | 3.980073 ms | 0.896 | 1.244913 ms | 3.720842 ms | 0.327 |

- All five target metrics are wins in the final median. The immediately
  preceding final 3-run block (`.tmp/perf-iterate/post-textcache-substring-*`)
  also had all five target wins. The control block had four target losses and
  one win.
- Overall counts: control 46 wins / 19 losses / 40 equality ties; final current
  51 / 14 / 40; preceding final block 52 / 13 / 40.
- The recorded post-merge baseline at `cd7b73c` before implementation had target
  ratios 1.553 / 1.862 / 1.267 / 1.225 / 1.010 and overall counts 44 / 21 / 40;
  the contemporaneous control rerun of the same commit in this session is the
  table above (46 / 19 / 40). Both are pre-change measurements; the final block
  is 51 / 14 / 40.
- DecentDB absolute target-time reductions versus the control: tag 45.0%,
  watchlist 54.3%, upsert 41.4%, keyset 26.5%, substring 65.5%.
- The substring target query in this benchmark has no trigram index (the
  schema creates a fulltext index), so its final speedup comes from the cached
  decoded text-column projection. The runtime trigram text-cache projection is
  implemented for trigram-indexed tables and tested separately.
- The plan-cache implementation is exercised by the repeated benchmark
  executions and the Db-level prepared-statement tests above; the tag cache hit
  was additionally verified with a temporary trace during development. The
  final runs above are the keep evidence, with the pre-change control in the
  same session.

Targeted tests added or exercised:

- Db-level prepared tag and watchlist plan-cache tests with repeated
  executions, changed parameters, and committed row changes;
- paged row-id range-scan and cached contains-LIKE tests, including tombstones
  and cache reuse after insert;
- runtime trigram text-cache projection versus a scan;
- C ABI compact row-view reset and parameterized fetch test;
- Python native fast-repeat cursor metadata tests for parameterized and
  zero-parameter queries;
- existing three-table join and watchlist fast-path tests.

Local validation: `cargo fmt --check` passed; `cargo lint` passed;
`cargo test -p decentdb` passed (1839 passed, 1 ignored, plus all integration
targets and 17 doctests); the Python suite passed (327 tests). Full
`python scripts/do-pre-commit-checks.py --mode paranoid` passed 55/55 checks
with zero skips. The first paranoid run failed only the vendored Go/Dart C ABI
header check; after refreshing those headers the full rerun passed. Vendored Go
and Dart copies of `include/decentdb.h` were refreshed accordingly.

No implementation commit or push was made during this work; the current
implementation remains uncommitted for review. DDB-148 has the final per-metric
completion comment and remains in_progress pending review/commit.

## Validation required for implementation

- 3-run frozen benchmark per iteration with contemporaneous pre-change
  controls and equivalence `ok` on every count.
- Targeted tests for:
  - reordered three-table indexed-join plans and natural-order fallback;
  - watchlist fast path equivalence including duplicate-root fallback;
  - simple upsert prepare equivalence and non-simple/parameter fallback;
  - combined C ABI row-view results matching the existing step/fetch sequence.
- `cargo fmt --check`, `cargo lint`, targeted tests, C ABI smoke tests, binding
  smoke tests, and full `python scripts/do-pre-commit-checks.py --mode paranoid`.
- Update the mission ledger/report with a per-metric table against the
  post-merge baseline and the contemporaneous controls.

## References

- ADR 0242 (native binding statement/result fast path), ADR 0241 (write-path
  scope), ADR 0240 (durability guardrails), ADR 0224 (row-view contract),
  ADR 0221 (cost-based join reordering), ADR 0238 (composite index keys).
- DDB-148, DDB-137, DDB-139.
- `.tmp/perf-iterate/post-opt2d-analysis.txt`,
  `.tmp/perf-iterate/control-baseline-analysis.txt`,
  `.tmp/perf-iterate/final-current-analysis.txt`,
  `.tmp/perf-iterate/opt2-explain-movie/movie_decentdb_moviedb_watchlist_query.json`.
