# ADR 0234: Streaming Bulk Ingestion

**Date:** 2026-12-11
**Status:** Accepted

## Context

`Db::bulk_load_rows` materializes the target table and every runtime index in
memory for the duration of the call. The CLI batches rows, but each batch
reloads the whole table, so peak RSS grows with the dataset (measured ~6.7 KB
per input row on wide rows) instead of the batch size. A 15 GB import therefore
needs tens of GB of RAM.

The paged table manifest already stores only chunk **pointers** (checksums,
overflow pointers, row counts and tombstones); chunk payloads live in separate
overflow chains. Appending a chunk does not require reading the previous
chunks. This makes a bounded-memory append protocol possible without changing
the on-disk format or WAL framing.

## Decision

### API

Add an engine-owned streaming loader:

```rust
let mut loader = db.begin_bulk_load("table", &["a", "b"], options)?;
loader.push_row(&[Value::Int64(1), Value::Text("x".into())])?;
let inserted = loader.finish()?;
```

`push_row` buffers at most `batch_size` rows (default 10,000). When the buffer
fills, the loader commits one transaction that encodes the batch into paged
chunks and appends their pointers to the table's persisted manifest. `finish`
flushes the final batch. `BulkLoadOptions` controls the batch size and optional
checkpoint cadence.

### Storage and commit path

- Only paged row storage is supported. The target table must have no secondary
  indexes, foreign keys, CHECK constraints, triggers, or generated columns in
  phase 1; the loader returns a typed error directing callers to the existing
  bulk path (or to drop/defer indexes) otherwise.
- Each batch is validated against the catalog schema (column mapping, NOT
  NULL, INTEGER PRIMARY KEY row ids, defaults), encoded with the existing
  `encode_paged_table_chunks_from_rows`, and staged in the runtime.
- At commit, `persist_to_db` opens one `DbTxnPageStore`, appends the encoded
  chunks to the existing manifest with `append_paged_table_chunks` (reading
  only the small pointer manifest), updates the table state/next row id, and
  publishes the catalog root in the same WAL transaction.
- Because only the pointer manifest and the current batch are resident, peak
  RSS is a function of `batch_size * row_width` plus the catalog, not the
  table size.

### Durability and recovery

- Every batch is an ordinary committed transaction: WAL framing, checkpoint,
  crash recovery, snapshot readers, and `doctor` see a normal paged table.
  SIGKILL between batches keeps all previously committed batches and the
  catalog/manifest pointers consistent; a partially written batch is rolled
  back as usual.
- An optional checkpoint cadence (`checkpoint_every_batches`) bounds WAL
  growth. The default is the engine's normal WAL policy.
- The loader is single-writer, like all writes. Readers keep their snapshot
  isolation.

### Limits / follow-up

- Secondary index maintenance is deliberately out of phase 1: incremental
  index updates would reintroduce table-sized memory. Callers that need
  indexes drop them first (`--defer-indexes`) or load first and create indexes
  afterwards, where the existing index build path applies.
- Reopening support for composite/partial/expression indexes and background
  index builds are follow-up work; they do not affect the on-disk format.

## Consequences

- Large imports become bounded-memory and crash-safe, with throughput limited
  by chunk encoding plus one WAL commit per batch.
- No database format version bump or migration parser is required: the loader
  writes the existing paged manifest and catalog state.
- The API documents its phase-1 schema restrictions explicitly.
