# ADR 0233: Persisted Secondary-Index Snapshots

**Date:** 2026-12-11
**Status:** Accepted

## Context

Secondary B-tree indexes are rebuilt into `RuntimeBtreeKeys` in memory on every
cold open. A 92M-row MusicBrainz database with 37 indexes therefore pays a
multi-second rebuild and grows RSS with the total indexed key count before the
first point lookup can run. The catalog stores only index metadata today; no
index pages are written to the database file.

A native, incrementally updatable on-disk B+Tree for every index kind is the
long-term direction, but the immediate correctness and cold-start problem is
point lookups on large plain-column B-tree indexes. This ADR defines the
phase-1 on-disk representation and the compatibility/recovery rules; a later
ADR can replace the immutable runs with an incremental page-level B+Tree
without changing the catalog contract.

## Decision

### Representation

Each plain-column B-tree index may have an immutable **snapshot** stored in
ordinary pager pages:

- **Directory**: a `TableBtree` (the existing pager-managed B+Tree used by
  persistent primary-key lookups) whose root page id is recorded per index.
  Row `0` is metadata (table name, index name, table row count, table payload
  checksum, content signature, chunk count). Rows `1..` are chunk descriptors:
  first encoded key, overflow pointer, logical length, flags, entry count.
- **Chunks**: overflow payloads containing up to 4,096 sorted
  `(encoded_key, row_ids)` entries. A key's postings are never split across
  chunks. Keys use the existing `record::key::encode_runtime_index_key`
  memcomparable encoding, so equality lookups can compare exact encoded bytes.
- Every B-tree index kind (unique, non-unique, composite, partial, expression)
  is snapshot-capable: the runtime key iterator supplies the encoded keys and
  row ids regardless of how the key was computed. Trigram/full-text/spatial
  indexes keep their existing in-memory rebuild path. The persisted point-
  lookup fast path currently handles single-column equality predicates;
  other index kinds still use the normal runtime-index path until their
  lookup encodings are wired in.

### Catalog compatibility

Index root page ids are encoded as extra entries in the existing
`PK_INDEX_ROOTS` section using the reserved name prefix
`__decentdb_index__:<index>`. Readers that do not understand the prefix treat
the entry as an unknown table and ignore it, and writers that do not emit
snapshots produce a section without them. No database format-version bump or
migration parser is required; the section remains version 1.

### Read path

A cold point lookup first tries the persisted snapshot when the runtime index
is absent. It reads only the directory and the single chunk that can contain
the encoded key, then fetches the matching rows from the paged/deferred table
state. Range, ordered, and non-equality scans continue to use the normal
runtime-index materialization path.

The snapshot metadata records the table payload checksum and row count at
build time. A lookup rejects a mismatch and falls back to rebuilding the
runtime index, so a snapshot can never return rows from a stale table image.

### Write path and recovery

- `CREATE INDEX` and `ANALYZE` mark the index dirty; the next persist rebuilds
  the runtime index from the committed rows, writes chunk overflow pages and a
  fresh directory through the normal `DbTxnPageStore` (and therefore WAL), and
  publishes the root page id in the same catalog manifest checkpoint.
- Any DML that changes a table removes the affected index roots immediately,
  so a stale snapshot is never read. The runtime index is rebuilt lazily on
  demand; snapshots are refreshed by the next `ANALYZE` or `CREATE INDEX`.
  Rewriting every index at every DML commit was rejected because it emits a
  large number of WAL pages and can evict hot table pages on concurrent
  handles. Incremental page-level snapshot maintenance is phase-2 work.
- Old chunk pages are freed when a snapshot is replaced. If a crash happens
  before the catalog checkpoint that publishes a new root, the previous root
  (or no root) is authoritative; orphaned pages are unreachable and are
  reclaimed by the normal free-page/VACUUM path.
- WAL replay is unchanged: catalog and index pages are ordinary WAL-framed
  pages, and a recovered catalog root only references pages from its own
  committed snapshot.

## Verification

`Db::verify_index` decodes every directory row and chunk payload in addition to
the existing runtime-vs-rebuilt entry-count check. `doctor` reports a failed
snapshot validation through the existing `index.verify_failed` finding.
`verify_index`/`doctor` never trust an unreadable or checksum-mismatched
snapshot.

## Consequences

- Cold point lookups no longer materialize the whole secondary index; RSS and
  latency are bounded by the directory and one chunk.
- Index snapshots are rebuildable caches: correctness never depends on them,
  so a corrupt/missing snapshot degrades to the existing rebuild path.
- Incremental page-level updates, and persisted trigram/full-text postings,
  remain future work; until then any DML invalidates the snapshot and the
  next `ANALYZE`/`CREATE INDEX` refreshes it.
