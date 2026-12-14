# ADR 0224: Borrowed `RowView` for Scan, Projection, and Simple Joins

**Date:** 2026-12-08
**Status:** Accepted

## Context

`Dataset` owns rows as `Arc<Vec<Vec<Value>>>`. Scan and projection helpers often
borrow a row only long enough to copy selected values, but the projection fast
path cloned every value for identity projections such as `SELECT *`. The
executor had no named abstraction for a borrowed row, which made lifetime
rules implicit and duplicated index/lookup code across projection and join
helpers.

## Decision

Add a crate-private `RowView<'a>` (in `exec/row.rs`) that wraps a borrowed
`&'a [Value]`.

- **Ownership:** the view never owns values. It may only be created from a row
  that outlives the view.
- **Lifetime:** valid until the source `Dataset` is dropped or mutated. It is
  not retained in cached plans, query results, or across executor steps.
- **Projection:** `RowView::project(&[usize])` returns an owned `Vec<Value>` for
  the selected indexes and returns a typed internal error if an index exceeds
  the row width.
- **Error semantics:** invalid indexes are programming errors in the executor,
  not user SQL errors; they surface as `DbError::internal`.
- **NULLs:** values are passed through unchanged, including `Value::Null`;
  there is no implicit coercion.

Adoption:

1. Scan: `Dataset::row_views()` yields borrowed views without cloning.
2. Projection: the simple-select helper projects through `RowView`, and
   identity projections share the existing `Arc` row buffer instead of
   cloning every value.
3. Simple joins: `project_simple_join_row` borrows left/right rows as
   `RowView`s and only clones the selected slots.

Deferred and compressed rows are materialized by their existing readers before
becoming `Dataset` rows; `RowView` preserves those values and NULLs unchanged.
Streaming/cursor paths can use the same abstraction when they operate on a
materialized row buffer, but this ADR does not change result ownership or the
C ABI.

## Measurement

`crates/decentdb-benches/benches/micro_hot_paths.rs::bench_projection_identity` covers
`SELECT *`, an all-column identity projection, and a reordered projection over
10,000 rows. On the development host all land at roughly 2.4-2.5 ms; identity
sharing removes the clone work but scan/expression evaluation dominates. The
benchmark is a regression gate, not a claim of a large speedup.

## Consequences

- No public API or C ABI change.
- Ownership is explicit at call sites; hidden/security filtering still happens
  before or during projection, so sharing never exposes hidden columns.
- Future row-at-a-time operators can reuse `RowView` rather than ad-hoc slices.
