# ADR 0236: Native Page-Level Secondary B+Trees

**Date:** 2026-12-15
**Status:** Accepted

## Context

ADR 0233 phase 1 stores secondary B-tree indexes as immutable snapshots: a
directory `TableBtree` plus overflow chunks of up to 4,096 sorted
`(encoded_key, row_ids)` entries. Snapshots made cold point lookups fast
relative to in-memory rebuilds, but two structural limits remain:

- A cold seek reads and decodes a whole 4,096-entry chunk (roughly 64 KiB)
  instead of walking a few 4 KiB pages. Cold single-key lookups are 2-15 ms,
  versus 0.03-0.10 ms for SQLite's native B+Tree pages.
- Every DML removes the snapshot root, so a write-active database loses its
  persisted secondary indexes and falls back to an in-memory rebuild until the
  next `ANALYZE`/`CREATE INDEX`.

This ADR replaces chunk snapshots for secondary B-tree indexes with native,
incrementally updatable, page-level B+Trees that the pager, WAL, and page cache
manage directly.

## Decision

### Data structure

A new page format (`btree::secondary`) stores one entry per `(index key, row
id)` pair:

- **Entry key** = `encoded_index_key || row_id_be_u64`. Every entry key is
  unique, so one B+Tree serves unique, non-unique, composite, partial, and
  expression indexes. The encoded index key is the existing memcomparable
  `encode_runtime_index_key`/`Row::encode` bytes, so equality/range/prefix
  comparisons are byte comparisons. The trailing big-endian row id preserves
  index-key order and identifies the row; unique indexes reject an insert
  whose prefix already matches a different row id.
- **No separate value**: the row id is the last 8 key bytes. Null keys and
  partial predicates follow the existing runtime rules (the DML paths that
  already decide index membership decide whether an entry exists).
- **Pages**: 4 KiB (configurable page size) slotted pages with a distinct
  magic (`DDBXB001`), version, page type (leaf/interior), level, sibling
  links, and a slot array. Keys use prefix compression relative to the first
  key on the page; interior pages store separator keys (shortened to the
  shortest distinguishing prefix when possible) and child page ids. Leaves are
  linked right for ordered/range cursors.
- **Fill factor**: bulk build packs leaves to ~90% and interior pages to ~85%;
  incremental splits target 50/50, standard B+Tree behavior.
- **No page merges on delete**: deleting an entry may leave an underfull or
  empty leaf. Merges would free pages that a reader at an older snapshot may
  still reference and would add crash-recovery complexity for little benefit;
  a later `ANALYZE`/`CREATE INDEX` compaction rebuilds the tree at bulk fill
  factor. Empty leaves are tolerated by the search/scan code.
- **Page reuse**: a tree never reuses or frees pages during incremental DML.
  Splits allocate new pages and publish a new root when the root splits. The
  old tree's pages are freed only by a full rebuild (which follows the
  existing pager free-page/WAL retention rules used by snapshot replacement).

### Catalog and format

Native roots reuse the existing version-1 `PK_INDEX_ROOTS` catalogue section
under a second reserved name prefix, `__decentdb_native__:<index>` (chunk
snapshots keep `__decentdb_index__:<index>`). Older readers treat an unknown
prefixed name as an unknown table entry and ignore it, exactly as ADR 0233
established for chunk snapshots, so **no database format-version bump and no
migration parser are required**. Native roots are self-describing (`DDBXB001`
page magic), so readers/free paths can also distinguish a native tree from a
chunk snapshot by inspecting the root page. Old files simply have no native
root and keep using chunk snapshots until the index is rebuilt. Chunk and
native roots are mutually exclusive per index: a rebuild publishes the native
root and frees the chunk snapshot.

### Write path and recovery

- Index membership and keys are decided exactly where the runtime index is
  maintained today. The engine queues `(index, entry key, row id, Insert/Delete)`
  deltas for indexes with a native root; `persist_to_db` applies them to the
  on-disk tree inside the same WAL transaction that commits the row change,
  then publishes the (possibly new) root in the catalog manifest. There is no
  snapshot invalidation for native indexes.
- Page writes go through `DbTxnPageStore`, so WAL framing, checksums, and
  crash recovery are the existing pager/WAL mechanisms. A crash before the
  catalog commit leaves the previous root authoritative; pages allocated by
  the interrupted transaction are unreachable and reclaimed by the normal
  free-page/recovery path. A reader at an older snapshot sees the old page
  versions through the pager's WAL snapshot machinery.
- `CREATE INDEX` and `ANALYZE` rebuild the tree bottom-up from the sorted
  external-build stream (DDB-114), publishing the root and freeing the old
  tree/snapshot pages.

### Read path

- Point equality, `IN`, prefix `LIKE`, partial-index equality, and composite
  leading-key lookups descend the native tree (O(log_B N) page reads) and read
  only the matching leaves.
- Range predicates (`>`, `>=`, `<`, `<=`, `BETWEEN`) and `ORDER BY col
  [DESC] LIMIT k` use a leaf cursor over the native tree; ascending scans use
  the right-sibling links, descending scans use the cursor's backward mode.
  When a native root is present, queries never materialize `RuntimeBtreeKeys`;
  absent/unsupported cases keep the existing snapshot/rebuild paths.
- `EXPLAIN ANALYZE` reports the native persisted path, and `verify_index`
  validates the tree structure (page magic/version, key order within and
  across pages, parent separators, leaf linkage) and compares entry counts
  with a rebuilt runtime index. `doctor --verify-indexes` reports failures
  through the existing `index.verify_failed` finding.

## Consequences

- Cold point/range/ordered reads traverse a few B+Tree pages; index size
  approaches SQLite's native footprint instead of the chunk-snapshot overhead.
- Write-active databases keep their secondary indexes durable and current:
  DML no longer invalidates them, and the next committed read can use them
  without a rebuild.
- Deletes leave holes until compaction; this trades space for snapshot-reader
  safety and simpler recovery.
- No format bump is required: native roots ride the existing optional catalogue
  section under a new reserved prefix and are self-describing pages.
