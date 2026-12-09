# ADR 0230: Vector Storage and Hybrid Search

**Date:** 2026-12-09
**Status:** Accepted (flat exact index)

## Context

DecentDB has native FTS/BM25, trigram substring search, expression indexes, and
relational filters, but no typed vector storage or vector index. Users need
local semantic and hybrid search without a network service or external vector
database. This ADR scopes DDB-22.

## Decision

### Vector type

- Add `VECTOR(dim)` with fixed dimension `1..=4096`.
- Store vectors as canonical little-endian `f32` blobs (`dim * 4` bytes) using
  the existing BLOB overflow path. NULL is allowed for nullable columns.
- Validate dimension at insert/cast/update; errors name the expected and actual
  dimensions.
- SQL casts: `CAST(text AS VECTOR(dim))` accepts `[0.1,0.2,...]` and validates
  dimension/finite values. `CAST(vector AS TEXT)` is not implemented; use the
  dump form or a distance function. Dumps render
  `CAST('[...]' AS VECTOR(dim))` and reopen losslessly.
- Distance functions: `vector_l2(a,b)`, `vector_cosine(a,b)`,
  `vector_dot(a,b)`, plus aliases `l2_distance`, `cosine_distance`,
  `dot_product`. Dimension mismatch is an error. `NULL` propagates.

### Index

- `CREATE INDEX ... USING vector (embedding)` creates a durable exact payload
  index. It is Btree-backed and maintained through the existing index build,
  update, dump, and reopen paths. There is no dimension/metric option and no
  ANN segment in this release.
- The flat index returns exact nearest neighbors, so recall against an exact
  scan is 1.0. No approximate recall tolerance is claimed.
- ANN (HNSW/IVF) is a follow-on segment type behind the same catalog/query
  surface; recall/tolerance must be documented per segment type before it is
  enabled.

### Query planning and hybrid ranking

- `ORDER BY vector_l2(embedding, $1) LIMIT k` reports `VectorSearch` in
  `EXPLAIN`; execution remains the exact scan/sort path in this release.
- There is no `vector_search(...)` table/helper function yet. Ineligible
  predicates fall back to an exact scan.
- Hybrid queries combine FTS/trigram/vector/scalar predicates in one statement;
  each candidate set carries a rank, and `rrf(rank1, rank2, ..., k=60)` fuses
  them deterministically (ties broken by row id).
- `hybrid_search(...)` is not implemented; use the explicit CTE form. The
  engine performs no network/model calls.

### Portability and diagnostics

- WASM/mobile use the same flat vector storage; no separate index budget or
  fallback path is implemented or benchmarked.
- `sys.vector_indexes` exposes index/table/column, dimension, and metric
  (`exact`). Segment counts, bytes, build/update time, and recall mode are not
  exposed yet.

## Format and migration

- Bump database format for the VECTOR type tag (15 → 16). Add a read-only
  migration parser for the previous format per ADR 0131.
- `USING vector` reuses the existing Btree index catalog/runtime; no separate
  vector index catalog format is introduced.
- Existing FTS/trigram indexes are unchanged.

## Validation

- Known-neighbor corpus: flat-index recall = 1.0 vs exact scan; ANN later must
  meet its documented recall (target ≥0.95 at k=10).
- Hybrid ranking tests assert deterministic ordering and tie-breaking.
- Benchmarks: FTS-only, vector-only, and hybrid over the same corpus, with
  parameters/dataset published. These comparative benchmarks are not yet
  added; only store/distance correctness and EXPLAIN tests are present.
- Insert/update latency and index bytes are not yet captured.

## Consequences

- New type/index format requires migration and binding/tooling updates.
- Flat index is a correct, portable first release; ANN can be added without
  changing the SQL contract.
