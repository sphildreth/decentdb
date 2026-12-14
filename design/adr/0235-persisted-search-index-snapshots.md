# ADR 0235: Persisted Full-Text and Trigram Search Snapshots

**Date:** 2026-12-15
**Status:** Accepted

## Context

ADR 0233 persists immutable snapshots of B-tree secondary indexes in pager
pages, so cold point lookups read the directory and the matching chunk instead
of rebuilding the index in memory. Trigram and full-text indexes were
explicitly left on the in-memory rebuild path. On the 92.25M-row MusicBrainz
database a cold `fulltext_match('idx_rg_name_fts', 'ok computer')` spends about
80 s and 7.7 GiB RSS building the 4.69M-document inverted index, and a cold
trigram `ILIKE '%radiohead%'` spends about 7.4 s and 881 MB RSS building the
3.06M-row trigram map, even though the warm queries take 0.2-1.2 ms.

## Decision

Persist both search index kinds as immutable **search snapshots** in ordinary
pager pages, using the same catalog linkage, WAL, and invalidation rules as
ADR 0233.

### Catalog linkage

Root page ids are published in the existing version-1 `PK_INDEX_ROOTS`
catalog section under the index's own name (the same `CatalogState::index_roots`
map used by B-tree snapshots; an index has exactly one kind and therefore one
root). No database format-version bump and no migration parser are required:
older files simply have no root for the index, and older readers of a newer
file see an optional catalog entry they already ignore today (`ADR 0233`
established that roots are optional rebuildable caches). Root pages are ordinary
WAL-framed pages, so recovery is unchanged: a recovered catalog only references
pages from its own committed snapshot; orphaned pages from an interrupted
rebuild are unreachable and reclaimed by the free-page path.

Root page `0` of each snapshot is a `TableBtree` row holding snapshot metadata
with a kind-specific magic (`DDBFTS01` for full-text, `DDBTRG01` for trigram)
and version byte. Readers validate the magic, version, table name, and table
row count against the current persisted table state; mismatched snapshots are
ignored (the query falls back to the existing in-memory rebuild path) rather
than trusted. The payload checksum is recorded for diagnostics but is not part
of the identity check: the table payload can be re-encoded (legacy payload to
paged manifest) after the snapshot is written, which changes its checksum
without changing a single row. Any DML invalidates the root before a row can
change, so the row count is the authoritative identity.

The trigram dictionary orders keys by the trigram's big-endian byte encoding so
that a byte-wise binary search over dictionary chunks and the numeric trigram
order used at build time are the same total order.

### Full-text snapshot layout

Full-text snapshots persist everything needed to execute postings-resolvable
BM25 queries (positive `Word` terms, AND within a clause, OR between clauses)
without materializing the inverted index:

- **Metadata row** (`TableBtree` row 0): magic, version, table/index names,
  table row count, table checksum, content signature, term count, non-empty
  document count, total document length, and the serialized canonical
  `AnalyzerConfig` (JSON, matching the index's DDL config).
- **Term dictionary**: `TableBtree` rows `1..` are directory descriptors for
  sorted dictionary chunks (`first term`, overflow pointer, entry count).
  Each chunk payload is `DDBFTD01` + version + entries of
  `(term bytes, document frequency u32, postings block overflow pointer,
  byte offset u32, byte length u32)`. Terms are sorted by raw bytes and a
  key's postings are never split across blocks.
- **Postings blocks**: `DDBFTB01` + version + concatenated posting lists.
  Each list is `entry count u32` followed by entries of
  `(row id delta varint, term frequency varint, document length varint)`; row
  ids are strictly increasing inside a list. Embedding the document length in
  each posting lets a cold BM25 query score its candidates from the query
  terms' posting lists alone.
- **Document lengths**: `DDBFTL01` + version + row-id base `i64` + count +
  encoding tag (dense varints or sparse `(row id delta, length)` pairs). It is
  retained for snapshot validation/diagnostics but is not read by the cold
  query path.
- Document/position detail needed for phrase, prefix, or excluded-term queries
  is **not** persisted. Those query shapes keep the existing in-memory rebuild
  path until a later ADR adds positional postings. This keeps the cold fast
  path exact for the postings-resolvable query family and never returns
  incorrect results for the others (they simply do not use the snapshot).

### Trigram snapshot layout

- **Metadata row**: `DDBTRG01` + version + table/index names, table row count,
  table checksum, content signature, trigram count.
- **Trigram dictionary**: `TableBtree` rows `1..` describe sorted dictionary
  chunks; each entry is `(trigram u32, posting count u32, postings block
  overflow pointer, offset u32, byte length u32)`.
- **Postings**: delta-varint encoded strictly increasing row ids. Trigram
  postings are exact candidate sets; the query still verifies the `LIKE`/
  `ILIKE` predicate on each fetched row, exactly like the runtime trigram path.
  Only patterns with at least one required trigram use the snapshot; shorter
  or wildcard-only patterns keep the scan path.

### Build, refresh, and invalidation

- `CREATE INDEX` and `ANALYZE` mark search indexes dirty. The commit path
  builds the runtime index from the committed rows (the existing builder),
  serializes it into a fresh snapshot through `DbTxnPageStore` (therefore WAL),
  publishes the root in the same catalog manifest, and frees the previous
  snapshot pages. When the table will be re-deferred after the commit, the
  runtime index is dropped so a cold query never retains the full structure
  in RAM.
- Any DML that changes the table invalidates the snapshot through
  `invalidate_index_snapshots_for_table` (the root entry is removed;
  correctness never depends on the snapshot). The next `ANALYZE`/`CREATE INDEX`
  refreshes it.
- Snapshot reads validate the recorded table row count and checksum, matching
  ADR 0233, so a stale snapshot is never read.

### Query paths

- Cold full-text `fulltext_match(...)` + `bm25(...)` queries whose parsed query
  is postings-resolvable read the term dictionary and the posting lists for the
  query tokens (which carry term frequencies and document lengths), compute
  BM25 with the same
  `Bm25Context`/`Bm25TermStats`/`bm25_score_iter` code as the runtime index,
  and apply the same score-desc/row-id-asc top-k ordering before fetching
  candidate rows by id. Starting with the pipeline, `bm25(...)` values are
  identical to the warm runtime path.
- Cold trigram `LIKE`/`ILIKE '%pattern%'` queries read the posting lists for
  the pattern's required trigrams, intersect them (rarest first), fetch those
  rows from the persisted table, and verify the pattern. The existing
  guardrails (minimum literal length, posting-count caps, additional-filter
  requirements) are applied unchanged.
- Unsupported shapes fall back to the existing in-memory materialization, so
  no query loses correctness when a snapshot is absent or not applicable.

## Verification

- `Db::verify_index` validates the snapshot magic, version, metadata identity,
  every dictionary chunk descriptor, every postings block, posting row-id
  ordering, and document-length section, in addition to the existing
  runtime-vs-rebuilt entry-count check.
- `doctor --verify-indexes` reports a failed search-snapshot validation through
  the existing `index.verify_failed` finding.
- Crash/recovery tests cover a failed `CREATE INDEX` commit for both kinds.

## Consequences

- Cold search queries become bounded reads of a small dictionary lookup plus
  the query terms' postings and the document-length section, instead of an
  in-memory rebuild; RSS no longer scales with corpus size for supported query
  shapes.
- Snapshots remain rebuildable caches: DML invalidates them, missing/corrupt
  snapshots are ignored, and unsupported query shapes still use the (slow but
  correct) rebuild path.
- Positional postings for phrase/prefix/excluded queries and incremental
  page-level updates remain future work.
