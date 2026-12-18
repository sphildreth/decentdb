# ADR 0242: Native C-Level Statement and Result Fast Path for Python Bindings

**Date:** 2026-12-17
**Status:** Accepted (2026-12-17; implementation in progress)
**Tracking:** DDB-148 (dedicated work item; related to DDB-137, DDB-140 and DDB-84)

## Context

The final validated Round 5 benchmark (commit `6bbaabd`) has five remaining
metrics whose measured time is dominated by the Python binding rather than the
SQL execution path:

| metric | baseline ratio | final ratio |
|---|---:|---:|
| movie.movie_tag_search_s | 55.485 | 1.745 |
| movie.movie_watchlist_s | 533.496 | 1.709 |
| showdown.showdown_upsert_s | 2.027 | 1.463 |
| showdown.showdown_keyset_pagination_s | 1.548 | 1.205 |
| showdown.showdown_substring_like_s | 0.926 | 1.023 |

The two near-tie metrics (`showdown_recursive_cte_s`, `showdown_index_build_s`)
are treated as ties; the `*_like` metric is a real regression from a baseline
win (0.926 to 1.023). Prior probes showed the engine path can already be faster
than SQLite's total for these queries; for example, the substring engine path
was about 2.3 ms versus SQLite's total of about 3.5 ms, and watchlist engine
time was about 0.064 ms versus SQLite's total of about 0.09 ms. The gap is in
statement preparation, Python/ctypes orchestration, metadata handling and
result decoding, not in the SQL engine.

### Current binding shape

- The Python driver uses `ctypes` for most C ABI calls and keeps the Cursor
  statement cache, fast-repeat codes, transaction state and API semantics in
  Python.
- `bindings/python/decentdb/_fastdecode.c` is an optional native extension that
  includes `decentdb.h` and calls the C ABI directly for selected decode and
  batch paths (for example `execute_fetchall_generic`, fetch-row-views and
  known-shape decoders). It already implements direct C-level decode for row
  shapes used by the benchmark.
- The final commit includes prior driver work (`execute_fetchall_generic` and
  known-shape decode), but the remaining per-query orchestration and first-use
  prepare/metadata path are still distributed across Python and ctypes calls.
- Narrow Python-level experiments (prefetch, direct one-shot UPSERT) were
  implemented and reverted because they did not move the target metrics.

### Related work items and decisions

- DDB-137 requires profiling a point lookup through the Python driver and the
  Rust API separately, and removing per-statement fixed overhead; this ADR
  depends on that phase-level profile.
- DDB-140 covers NumPy/Arrow columnar fetch and ingest. That is a separate
  columnar result path; this ADR targets ordinary row/tuple execution.
- DDB-84 is the engine-level streaming result cursor and bounded fetch
  (currently backlog). Phase 1 of this ADR may use the existing materialized
  results; it must not block on DDB-84, but it should be designed so the native
  cursor can adopt bounded/streaming fetch when DDB-84 lands.
- DDB-142 (Python driver error/transaction ergonomics) must remain compatible;
  no native fast path may change DB-API transaction/error semantics.

## Decision

Adopt a native C-extension fast path for the common Python statement lifecycle,
with the Python implementation retained as a fallback:

1. **Move the common statement lifecycle into the C extension.** For the
   ordinary single-statement SELECT/DML path, the extension prepares a
   statement on first use (with the same cache/invalidations as the driver),
   binds parameters, steps, fetches rows, decodes known shapes and exposes
   `rowcount`/column metadata, using the existing C ABI first. The Python
   Cursor delegates these operations to the native object and falls back to the
   current ctypes/Python path for unsupported types, parameters, features or
   unavailable extensions.

2. **Additive C ABI only if needed.** If the profile shows multiple C ABI
   crossings remain in the first-use or result path, add additive C ABI
   functions for combined prepare/describe/execute/fetch and metadata. Do not
   change existing function signatures or behavior. Any additive symbol must
   follow the C ABI compatibility/versioning rules already used by ADR 0193,
   be documented in `include/decentdb.h`, and keep language-neutral semantics
   (no Python objects in the C ABI). A breaking C ABI change requires a
   separate ADR.

3. **Preserve semantics.** The native path must match the current driver for:
   parameter binding and type conversion, prepared-statement cache scope and
   invalidation, transaction/BEGIN/COMMIT behavior, rowcount, column description,
   error mapping and exception classes, NULL/typed values, UUID/DECIMAL/TIMESTAMP
   handling, fetch-all/fetch-one semantics, and reentrancy/thread rules. No
   benchmark-only query API, timing change, SQL rewrite, cache-setting change or
   durability change is allowed.

4. **Phase toward streaming.** Phase 1 uses the existing materialized result
   path. When DDB-84 provides a bounded result cursor, the native path may adopt
   it without changing the Cursor contract; this ADR does not require DDB-84
   before Phase 1.

5. **Keep DDB-140 separate.** NumPy/Arrow columnar fetch remains its own
   optimization; this ADR does not replace or absorb it. The additive C ABI
   result surfaces should be designed so they do not conflict.

6. **Scope.** Python first; the additive C ABI functions can be reused by other
   bindings later. The native extension remains optional with a working
   pure-Python/ctypes fallback.

## Alternatives considered

1. **Keep adding Python-level fast paths and ctypes helpers.** Rejected as the
   primary direction: prior narrow attempts were reverted and do not remove the
   structural Python/ctypes per-call overhead.
2. **Replace the entire Python driver with a native Cursor object immediately.**
   Larger compatibility and maintenance surface; this ADR phases the native
   path instead, starting with the common statement lifecycle.
3. **Return Python objects from the C ABI.** Rejected: the C ABI must remain
   language-neutral and shared across bindings.
4. **Move the benchmark to Arrow/columnar fetch.** Rejected: not the measured
   code path and not a fair substitute for the benchmark's tuple results.
5. **Add a benchmark-specific query/execute API.** Rejected.

## Consequences

- Potentially large reduction in per-query overhead for the five binding-bound
  metrics and for Python users generally; the actual gain must be proven by the
  DDB-137 profile and the benchmark.
- Increased C-extension surface and platform/wheel maintenance; the Python
  fallback and parity tests are required.
- No file-format, WAL, durability, cache-default or C ABI break is introduced.
- The native path must be reviewed for DDB-84 and DDB-140 compatibility before
  implementation.

## Validation required for implementation

- DDB-137 phase-level profile separating engine and driver/FFI cost for the five
  metrics, before and after the change.
- Python full suite, C ABI smoke tests, all binding smoke tests, and wheel/CI
  builds for the supported Python/platform matrix.
- 3-run frozen benchmark with equivalence `ok`; compare the five binding-bound
  metrics and ensure no regression in engine-bound metrics or the 40
  equality/row-count metrics.
- If additive C ABI functions are added: header/export checks, C smoke tests,
  compatibility tests, and documentation in `include/decentdb.h`.
- Full `python scripts/do-pre-commit-checks.py --mode paranoid` with zero skips.

## Open questions for review

- Should Phase 1 be native methods used by the existing Python Cursor, or a new
  native Cursor object? The former is lower risk; the latter may remove more
  Python overhead.
- Which of the five metrics should be first, and what is the accepted target
  (win all five, or reduce them without regressing other metrics)?
- Should this work be tracked under DDB-137, DDB-84, DDB-140, or a new dedicated
  DDB item? The repository requires a work item before substantial
  implementation.
- How should the native path interact with DDB-142 transaction/error changes?

## References

- DDB-137, DDB-140, DDB-84, DDB-142.
- ADR 0193 (query plan cache C ABI surface), ADR 0224 (row-view/execrow
  abstraction), ADR 0235 (persisted search snapshots), ADR 0239 (page-native
  tables/redo WAL).
- Commit `6bbaabd`; `.tmp/perf-iterate/final-report.md`;
  `.tmp/perf-iterate/ledger.md`.

## Numbering note

This branch's latest committed ADR is 0236. ADRs 0237-0239 are already used by
in-flight/newer work in the repository, so this draft uses 0242 to avoid a
future merge collision.
