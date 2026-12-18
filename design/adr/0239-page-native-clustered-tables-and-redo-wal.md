# ADR 0239: Page-Native Clustered Tables and Redo WAL

**Date:** 2026-12-15
**Status:** Proposed

## Context

Base tables are currently persisted as a table manifest plus paged row-chunk
payloads. Every write rewrites or appends chunk payloads and the manifest;
point lookups need a row directory, the persistent PK locator, a materialized
row source, or the deferred chunk-bounds path. The 1M reporter fixture exposes
the consequences:

- A point lookup needed a full row source or a larger prepared-read cache to
  stay fast; a write commit drops that source again.
- Single-row commits, update/delete batches, checkpoints and close are all
  proportional to retained row data or chunk payload rewrites, not to the rows
  changed.
- The close path spends about 166 ms at 1M releasing decoded row sources.
- Read-hot retention was measured as a possible mitigation: it improved
  100k single commits (132 ms to 98 ms), updates (9.3 ms to 7.0 ms) and deletes
  (9.9 ms to 7.2 ms), but it violated the documented low-memory default and the
  existing "point miss without materialization" tests, and still did not reach
  the 1.25x target. It was reverted rather than made a benchmark-only setting.

The repository already contains two table-row B+tree primitives:
`btree::table::TableBtree` is a typed bulk builder over `btree::write::Btree`
that rebuilds every page on each mutation and has overflow-backed rows;
`btree::incremental::IncrementalBtree` supports split-on-insert and in-place
replacement with root growth but only inline values and no delete. Neither is
wired into table persistence. This ADR promotes the page format to table
storage and defines the missing incremental row writer, deletion policy,
WAL/redo behavior and migration.

The approved performance plan calls for page-native tables plus a redo WAL.
The native secondary B+trees (ADR 0236) already demonstrate page-level primary
storage for indexes; tables still use the older chunk format.

## Decision

### Clustered table B+tree

Promote the existing table B+tree page format to the primary table store. Its
entry key is the row id and its value is the encoded row payload:

- **Key:** the signed row id encoded in the existing order-preserving form.
  The row id remains the physical identity used by secondary indexes, joins,
  range scans and the SQL row-id alias.
- **Value:** the existing `Row::encode` payload. Small rows stay inline in the
  leaf; values above the inline budget use an overflow chain. The row payload
  format does not change.
- **Pages:** a dedicated magic and version (for example `DDBT0001`), slotted
  leaf and interior pages, right sibling links, prefix-compressed separator
  keys, and page checksums. Page layout is little-endian and checksummed like
  the native secondary B+trees. Bulk load targets a high fill factor; splits
  target 50/50. Deletes write a tombstone value that point lookups and cursors
  skip; physical leaf merges and page reuse are deferred to compaction so
  older snapshots never observe a reused page.
- **Ordering:** the clustered tree is the primary storage. Ordered scans walk
  the leaf chain directly. Point reads seek one tree path and decode one row.
  Range reads stop at the first key above the bound.
- **Catalog:** the table root lives in the persisted table state. The state's
  overflow-pointer flag marks the head page as the clustered table root; the
  row count, checksum and schema cookie stay beside it. The flag is separate
  from the paged-manifest flag, so a v16 reader cannot mistake a page-native
  root for a chunk manifest. Older roots are retained until the checkpoint
  that makes their replacement durable.

### Runtime row source

A new `TableRowSource::Native` variant owns the table tree for v17 tables. It
implements the same row-source API as resident/paged sources: row count,
ordered windows, row-id lookup, projected reads and range cursors. A point or
range query does not load a row directory or a chunk payload. Full scans walk
the tree; if the working set is hot, decoded values can still be cached, but
the cache is optional and can be dropped without making the table unreadable.

The existing resident and paged chunk sources remain for legacy v16 data and
for migration. They are not removed in the first phase.

The first incremental slice has landed in the tree primitives:
`IncrementalBtree::insert` now stores overflow-backed values and frees
replaced chains, and `btree::table::IncrementalTableBtree` provides typed
row insert, point lookup, tombstone deletion and ordered cursors without
rebuilding the tree. The deferred point-lookup path now recognizes the
table-page-btree pointer flag and reads a row through the native table B+tree
view instead of the chunk manifest. There is still no writer, v17 format
bump, migration, runtime `TableRowSource::Native`, or WAL/redo integration;
those remain part of this ADR, not a claim that the table store is complete.

### Redo WAL

Row changes are committed as logical redo records in the existing WAL commit
stream:

- **Insert:** table id, row id, new row bytes.
- **Update:** table id, row id, new row bytes; the prior row stays visible to
  snapshots at older LSNs.
- **Delete:** table id, row id.
- **Index deltas:** the existing native secondary-index deltas travel in the
  same commit.

The commit is durable once the redo records and commit marker are synced. The
table B+tree is a materialized view of the redo stream: the writer applies
records to its working tree and a checkpoint materializes pages. Crash
recovery starts from the last durable checkpoint and replays redo records
after it. Readers at a snapshot see the checkpoint tree plus redo records up
to their LSN; visibility must not depend on the writer having materialized the
tree pages. Replay is idempotent per `(table id, row id, transaction LSN)`.

The existing page-version WAL machinery is reused for the page payloads of the
materialized tree and for reader retention. The new redo layer removes the
current requirement that a commit physically rewrite chunk payloads before it
can be considered durable; it does not relax the sync barrier, the writer
serialization rules or the mandatory cross-process refresh rules (ADR 0237).

This design does not make the whole table a single WAL record. A large
transaction is bounded into redo runs; the existing bounded commit preparation
and checkpoint copyback rules still apply.

### Secondary indexes

Native secondary B+trees continue to store encoded index keys plus row ids.
They remain the authority for index membership. A table lookup by row id now
uses the clustered table tree instead of a locator map or chunk directory. The
existing persistent PK locator map becomes redundant for v17 tables and is
retired after migration; v16 tables keep using it until migrated.

### Format, migration and cross-platform behavior

The database format moves from 16 to 17 so that a reader can never mistake v17
table roots for the v16 chunk manifest. Per ADR 0131, `decentdb-migrate` must
gain a read-only v16-to-v17 parser and the engine must provide an explicit,
resumable backfill:

1. Read the v16 catalog and each table's paged chunks.
2. Build the clustered table tree and verify row count, row ids and payload
   checksums.
3. Publish v17 roots atomically with the schema; keep the v16 chunk roots
   until a verified checkpoint/backup can discard them.
4. Permit the old chunks to be freed only after the new root is durable and
   verified.

A v17 database is not readable by a v16 engine. The migration report states
that a downgrade requires restoring the pre-migration backup. Backups must
carry both the v17 root and enough provenance to identify the converted source.
All page bytes are fixed-width little-endian fields with checksums and no host
pointers. The validation matrix covers Linux, macOS and Windows, including
Windows mandatory range locks and the existing reader-admission sidecar rules.

### Recovery, checkpoint and close

- A commit only needs the redo records, catalog metadata and sync barrier;
  row-chunk payload rewrites disappear from the commit path.
- A checkpoint materializes the table trees, writes their pages, updates the
  catalog, and advances the checkpoint LSN. WAL history is retained according
  to the existing reader rules.
- A reader whose snapshot predates the checkpoint reads from the earlier WAL
  history; a reader at or after it reads the materialized pages plus newer
  redo.
- `close()` releases the page cache and bounded runtime caches rather than a
  decoded 1M-row payload. It performs no commit or checkpoint and does not
  rewrite user data.

## Alternatives considered

- **Keep chunked tables and increase retention.** The read-hot experiment
  improved writes but violated the low-memory contract, made the point path
  depend on resident data and did not reach target. Larger caches or
  benchmark-only profiles are rejected by the plan.
- **Use a row-id -> locator index only.** The incremental locator map and
  persistent PK index were implemented. On 1M rows they did not close point or
  commit, because rows still live in chunk payloads and each append changes
  tail-chunk locators.
- **Columnar tables.** A columnar layout can help aggregate scans but adds
  update complexity and does not directly solve point lookup, single-row
  commit, checkpoint and close. It can be considered later for read-only
  tables.

## Consequences

Positive: point and range reads become page-level seeks; commits are
proportional to changed rows; checkpoints materialize pages rather than
rewriting chunk payloads; close and memory are bounded by page/cache policy
rather than table row count; the persistent locator map and read-hot retention
workarounds can be retired.

Negative: a new page format, a format-version bump, a migration parser and an
online backfill; redo replay and snapshot visibility are new invariants to test
under crash/fault injection; readers and checkpoints must agree on the redo
cutoff. The v16 chunk path remains during migration and the transition period.

## Validation and acceptance

- Differential SQL results against the v16 path before it is removed.
- Point hit/miss, indexed range, window, single commit, update/delete batch,
  checkpoint and close on the 1M reporter fixture, cold and warm, with the
  same Full-sync and required-coordination settings.
- Crash recovery at every redo/checkpoint boundary, torn trailing records,
  duplicate replay, concurrent readers and writer kills (DDB-136).
- v16-to-v17 migration, interrupted migration resume, backup/restore and a
  documented refusal to open v17 with a v16 engine.
- Cross-platform page-layout tests and checksum verification.
- Existing wins must remain >= 1.25x faster: create/configure, bulk insert,
  full aggregate, join/group, search, JSON and NumPy fetch.

Implementation is tracked by DDB-147. This ADR does not authorize snapshot
deletion, page reuse across snapshots, or relaxed durability; those require
their own recovery proof.
