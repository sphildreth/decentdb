# ADR 0237: Cross-Process Writer Serialization and Mandatory WAL Refresh Invariant

**Date:** 2026-12-14
**Status:** Accepted
**Amends:** ADR 0177 (`0177-cross-process-coordination-sidecar-and-locking.md`), ADR 0178 (`0178-cross-process-reader-retention-and-wal-refresh.md`)

## Context

ADR 0177 and ADR 0178 introduced cross-process WAL coordination through a
`<database>.coord` sidecar, OS byte-range locks for writer/checkpoint ownership,
cross-process reader slots, and generation-tracked WAL refresh.

A multi-process stress evaluation on DecentDB 3.1.0 (reproduced on both Windows
11 and Linux at `main` `278f9a8`) revealed a critical durability and correctness
failure when multiple independent processes write to the same database with
`process_coordination="required"`:

1. Both `commit_pages` (`crates/decentdb/src/wal/writer.rs`) and
   `commit_pages_if_latest` acquire the cross-process writer lock
   (`wal.lock_process_writer()`), call `wal.refresh_from_coordination(pager)?`,
   and then read `wal.latest_snapshot()` to choose the WAL append offset (and,
   in `commit_pages_if_latest`, to evaluate the OCC check
   `latest != expected_latest_lsn`).
2. `WalHandle::refresh_from_coordination` (`crates/decentdb/src/wal/mod.rs`)
   returns `Ok(())` without refreshing whenever
   `reader_registry.active_reader_count()? > 0` or
   `retained_snapshot_lsn().is_some()`.
3. During an explicit SQL transaction commit, `commit_transaction`
   (`crates/decentdb/src/db.rs`) moves `state.runtime` into
   `persist_runtime_if_latest` while `state.snapshot_reader` remains live in the
   caller's frame until after `persist_runtime_if_latest` returns. Any other
   concurrent in-process reader or retained snapshot also keeps
   `active_reader_count() > 0`.
4. Autocommit and direct `persist_runtime` write paths do not hold the
   cross-process writer lock across the read-modify-write cycle
   (`engine_snapshot` -> mutate -> `persist_runtime`), and `persist_runtime`
   calls `commit_pages` with `expected_latest = None` (no OCC LSN check).
5. Because `refresh_from_coordination` silently skips when a local reader is
   active, the writer retains its stale `local_end` offset even after another
   process committed and advanced `coord.wal_end_lsn`. The stale OCC check
   passes (`expected == stale local_end`), the writer appends its frames at the
   stale WAL byte offset—overwriting another process's already-acknowledged
   frames—and then publishes its own lower `wal_end_lsn` to the coordination
   header.

Observed consequences:
- **Silent loss of acknowledged commits** (e.g., 3 processes each acknowledge 25
  commits / 50 rows on disjoint primary keys; final read returns only 1 worker's
  50 rows with no error).
- **On-disk WAL/database corruption** (`database corruption: truncated varint`,
  `truncated catalog state`, `INT64 payload has trailing bytes`) when
  overlapping variable-length WAL writes leave torn frames or inconsistent page
  images.

## Decision

### 1. Explicit Refresh Outcome Type

`WalHandle::refresh_from_coordination` must return
`Result<CoordinationRefreshOutcome>` instead of `Result<()>`:

```rust
pub(crate) enum CoordinationRefreshOutcome {
    /// Local WAL and checkpoint generations already matched the sidecar.
    UpToDate,
    /// Local WAL index (and pager header if checkpoint generation changed)
    /// was refreshed to match the sidecar.
    Refreshed,
    /// Sidecar advanced, but full index replacement was deferred because
    /// local readers or retained snapshots are active.
    SkippedActiveReaders,
}
```

Callers must handle `SkippedActiveReaders` explicitly. No write or commit path
may treat a skipped refresh as if local state were current.

### 2. Hard Commit-Time Freshness Invariant (No Stale-Offset Append)

Under the cross-process writer lock and `wal.inner.write_lock`, neither
`commit_pages` nor `commit_pages_if_latest` may ever write WAL frames unless the
local WAL index is synchronized with the coordination sidecar's current
`wal_generation`, `checkpoint_generation`, and `wal_end_lsn`:

- **Before `prepare_and_write_commit`:** re-read the coordination header under
  the process writer lock.
  - If the sidecar matches local state (`UpToDate`), proceed.
  - If the sidecar advanced and refresh succeeded (`Refreshed`), then:
    - In `commit_pages_if_latest`, the refreshed `latest = wal.latest_snapshot()`
      is compared against `expected_latest_lsn` (accounting for benign
      checkpoint-only advancement) and returns a retryable transaction/busy
      conflict error if another writer committed.
    - In `commit_pages`, an unguarded blind append after another process
      committed is forbidden when process coordination is active; `commit_pages`
      must fail with an error if the coordination `wal_generation` advanced
      outside the writer's lock acquisition (callers that need serialization
      must hold the process writer lock from before reading base state, or use
      `commit_pages_if_latest`).
  - If refresh cannot complete because local readers are active
    (`SkippedActiveReaders`), the writer must either perform a reader-safe
    incremental WAL index merge (appending new external versions into the
    existing `WalIndex` while preserving older versions needed by active local
    readers, when `checkpoint_generation` has not changed) or reject the commit
    immediately with a retryable `DbError::transaction` / `DbError::busy` error.
    It must **never** proceed to write at a stale offset.

### 3. Cross-Process Write Serialization and Lifecycle Hygiene

- **Drop transaction reader before commit:** `commit_transaction` must
  explicitly destructure `SqlTxnState` and drop `snapshot_reader` before calling
  `persist_runtime_if_latest`. A transaction's own snapshot reader must never
  block its own WAL refresh or post-commit cleanup.
- **Autocommit and direct SQL/bulk/DDL writes:** When cross-process coordination
  is active, every direct write path (`execute_sql`, `execute_prepared`,
  `bulk_load_rows`, `rebuild_index`, and other `persist_runtime` callers) must
  acquire the cross-process writer lock *before* refreshing storage/engine state
  and building mutated pages, and hold that lock through WAL commit and
  `publish_process_commit` (bounded by `process_coordination_timeout_ms`). This
  matches the existing `begin_process_writer_batch` pattern in `write_queue.rs`
  and eliminates read-modify-write races across processes for autocommit writes.
- **Explicit SQL transactions (`BEGIN` ... `COMMIT`):**
  - A read-only `BEGIN` takes only a snapshot reader and does not acquire the
    cross-process writer lock. Writers in other processes therefore remain
    concurrent with long-running read transactions.
  - On the first persistent write of a transaction, acquire the cross-process
    writer lock, bounded by `process_coordination_timeout_ms`, and hold it
    through `COMMIT`/`ROLLBACK`. A write-first transaction refreshes its
    snapshot to the latest committed state under that lock. A transaction
    that already read its snapshot must fail with a retryable conflict/busy
    error if WAL advanced after that read, rather than overwrite the other
    commit.
  - On `COMMIT` of a persistent-mutating explicit transaction, the engine must
    still verify freshness under the cross-process writer lock via
    `commit_pages_if_latest`.
  - If another process committed after this transaction's `BEGIN` snapshot, the
    engine must **not** overwrite those commits. It must return an explicit,
    retryable conflict/busy error (`DDB_ERR_BUSY` / transaction conflict) before
    acknowledging `COMMIT`, leaving the database intact and all previously
    acknowledged commits durable.
  - Optionally (for write-first or immediate-serialized transactions), acquiring
    the cross-process writer lock on first persistent write (or `BEGIN IMMEDIATE`)
    and refreshing storage if the transaction has not yet read prior state
    allows independent processes using `BEGIN; INSERT ...; COMMIT;` to serialize
    cleanly within `process_coordination_timeout_ms` without spurious conflicts.
    Any transaction that has already read a stale snapshot before upgrading to
    writer must still fail with a retryable conflict error rather than violate
    snapshot isolation.

### 4. Coordination Publication Monotonicity Guard

`ProcessCoordinator::publish_commit(wal_end_lsn)` must reject a
`wal_end_lsn` lower than the current header unconditionally (and reject `0` for
non-empty commits). Only `publish_checkpoint` may reset the header's WAL end;
a commit that regresses it is an engine invariant violation and must return an
internal error instead of corrupting the coordination header.

### 5. Compatibility

- No on-disk database format (`.ddb`), WAL format (`.wal`), or coordination
  sidecar format (`.coord`) version bump is required.
- No C ABI breaking change is required. Contending transactions that cannot
  serialize within the configured timeout or hit an OCC conflict surface through
  existing error codes (`DDB_ERR_BUSY`, `DDB_ERR_TIMEOUT`, or transaction
  conflict error).

## Rationale

DecentDB's Priority #1 is durable ACID writes. Under `process_coordination="required"`,
callers explicitly opt into cross-process safety so that contending writers either
serialize cleanly or fail explicitly before `commit()` returns. Silently skipping
WAL refresh on the write path violates both durability and isolation, turning a
routine cross-process race into silent data loss and WAL corruption.

Making the refresh outcome explicit, enforcing freshness under the process writer
lock before any WAL write, holding the process writer lock across autocommit
read-modify-write cycles, and enforcing monotonicity on `publish_commit` provide
defense in depth: even if a higher layer forgets to drop a reader or omits an
LSN check, the WAL writer layer refuses to corrupt the log.

## Alternatives Considered

1. **Only drop `SqlTxnState.snapshot_reader` in `commit_transaction`.**
   Rejected. Incomplete: autocommit writes (`persist_runtime` -> `commit_pages`)
   still race across processes with no LSN check, and any concurrent in-process
   reader on the same `Db` handle would still cause `refresh_from_coordination`
   to skip and overwrite external WAL frames.
2. **Force all multi-process writers to use an external daemon or disallow
   multi-process writes entirely.**
   Rejected. ADR 0177/0178 and `docs/user-guide/write-concurrency.md` already
   commit to native cross-process writer serialization via `.coord` locks.
   Fixing the refresh and locking invariant honors the documented contract.
3. **Always reject concurrent writers immediately without waiting on the OS lock.**
   Rejected. `process_coordination_timeout_ms` is specifically designed to let
   short contending transactions serialize cleanly before timing out.

## Consequences

- `WalHandle::refresh_from_coordination` changes signature internally to return
  `Result<CoordinationRefreshOutcome>`, requiring updates to all internal call
  sites.
- `commit_pages`, `commit_pages_if_latest`, `commit_transaction`, and
  `persist_runtime` callers gain explicit cross-process serialization and
  freshness checks.
- Multi-process integration tests (spawning real child processes on Linux, macOS,
  and Windows) must be added to verify that concurrent writers on disjoint keys
  never lose acknowledged commits or corrupt the database, both for explicit
  `BEGIN`/`COMMIT` transactions and autocommit writes, and with concurrent
  in-process readers active on the writing handles.
- `docs/user-guide/write-concurrency.md` and `docs/api/python.md` must document
  exact cross-process behavior for both autocommit and explicit `BEGIN`/`COMMIT`
  transactions (serialization vs. retryable conflict/busy errors).

## References

- `design/adr/0177-cross-process-coordination-sidecar-and-locking.md`
- `design/adr/0178-cross-process-reader-retention-and-wal-refresh.md`
- `design/adr/0208-cross-process-reader-admission-checkpoint-gate.md`
- `design/adr/0220-coordination-lock-region-outside-sidecar-data.md`
- `docs/user-guide/write-concurrency.md`
