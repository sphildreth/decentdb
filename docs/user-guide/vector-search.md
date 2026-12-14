# Vector and Hybrid Search

`VECTOR(dim)` storage, `CAST(text AS VECTOR(dim))`, canonical dump rendering,
`VECTOR_L2`/`VECTOR_COSINE`/`VECTOR_DOT`, and `RRF`/`reciprocal_rank_fusion`
are implemented. Hybrid FTS + vector + scalar queries work as explicit CTEs:

```sql
WITH fts AS (
  SELECT id, ROW_NUMBER() OVER (ORDER BY id) rank
  FROM docs WHERE fulltext_match('idx_docs_body', 'database')
), vec AS (
  SELECT id, ROW_NUMBER() OVER (ORDER BY vector_l2(embedding, $1), id) rank
  FROM docs
)
SELECT f.id, RRF(f.rank, v.rank, 60) score
FROM fts f JOIN vec v ON v.id = f.id
ORDER BY score DESC, f.id;
```

`CREATE INDEX ... USING vector (embedding)` creates a durable payload index;
`sys.vector_indexes` reports `index_name`, `table_name`, `column_name`,
`dimension`, and `metric` (`exact` for the current payload index).

`ORDER BY vector_l2(...) LIMIT k` plans as `VectorSearch(... metric=l2)` in
`EXPLAIN`.

## Storage and query surface

- `VECTOR(dim)` stores canonical little-endian f32 values, `dim * 4` bytes,
  using the BLOB overflow path. `dim` must be `1..=4096`.
- `CAST('[1,2,3]' AS VECTOR(3))` validates dimension and finite components;
  `CAST(vector AS VECTOR(n))` revalidates. SQL dumps render
  `CAST('[...]' AS VECTOR(n))`.
- `VECTOR_L2` / `VECTOR_COSINE` / `VECTOR_DOT` and aliases
  `l2_distance`, `cosine_distance`, `dot_product`; NULL propagates.
- `RRF` / `reciprocal_rank_fusion(rank1, ..., rankN, k)` returns
  `sum(1/(k+rank))`; negative ranks clamp to 0, negative `k` is an error.
- `CREATE INDEX ... USING vector (embedding)` creates a durable payload index.
  `sys.vector_indexes` reports `index_name`, `table_name`, `column_name`,
  `dimension`, and `metric` (`exact`).
- Hybrid queries combine FTS/trigram/vector/scalar predicates in one statement;
  tie-break with an explicit column such as `id`.

## Exactness and ANN

The current index is a flat exact payload index: it returns exact nearest
neighbors (recall 1.0). ANN (HNSW/IVF) is not enabled, so no approximate recall
tolerance is claimed. ANN segments are expected behind the same catalog/query
surface once a validation corpus proves their bound. WASM/mobile use the flat
path; no separate approximate fallback is required.

See ADR 0230 (`design/adr/0230-vector-hybrid-search.md`).
