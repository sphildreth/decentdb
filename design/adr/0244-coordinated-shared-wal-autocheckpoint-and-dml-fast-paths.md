# ADR 0244: Coordinated Shared-WAL Auto-Checkpoint and Targeted DML/Read Fast Paths

- **Status:** Accepted
- **Date:** 2026-12-18
- **Supersedes / Amends:** Amends ADR 0058 / ADR 0137 shared-WAL auto-checkpoint gating and `DbConfig::default().wal_checkpoint_threshold_pages`; extends ADR 0242 / ADR 0243 targeted fast paths.

## Context

Profiling against SQLite on `bindings/python/benchmarks/bench_complex.py --workload all --showdown-scale glm52` identified four distinct bottlenecks behind the remaining benchmark gaps while keeping format v16 and full durability (`WalSyncMode::Full`):

1. **Unbounded WAL growth before explicit checkpoint (`movie_checkpoint_s`, `showdown_checkpoint_s`):**
   Every file-backed `Db` uses a `SharedWalInner` instance, and `wal/writer.rs` / `wal/background.rs` unconditionally skipped auto-checkpointing whenever `wal.is_shared()` was true. Combined with `DbConfig::default().wal_checkpoint_threshold_pages = 4096` (16 MiB), bulk loads left the entire database uncommitted in the WAL until an explicit `checkpoint()` call, whereas SQLite defaults to `PRAGMA wal_autocheckpoint=1000` (4 MiB). Furthermore, `checkpoint()` ran `is_one_contiguous_run` gating on `CheckpointIoWorker`, lacked a clean-WAL no-op fast path, and unconditionally called heap trimming on small checkpoints.
2. **Resident DML and detached SQL transaction allocations (`complex` updates/deletes, `catalog_insert_s`, `orders_insert_rps`):**
   - `EngineRuntime::execute_prepared_simple_delete` held a cloned `Arc<TableData>` across `self.table_data_mut(...)`, causing `Arc::make_mut` to deep-clone the entire `TableData` on every delete.
   - `detach_shared_sql_txn_engine` allocated a fresh `EngineRuntime::from_config(...)` placeholder on every write transaction and dropped it at `COMMIT`.
   - `execute_prepared_simple_update` and `ddb_stmt_rebind_*_execute` allocated temporary vectors/strings unnecessarily, and `Cursor.executemany` / `executemany_generic` in Python allocated ~1 MiB `ddb_value_t` buffers triggering `mmap`/`munmap` minor page faults per batch.
3. **Paged-table rewrite and update amplification (`showdown_update_returning_s`, `showdown_bulk_update_s`):**
   - `rewrite_paged_table_from_manifest` eagerly decompressed all previous chunk payloads whenever any single chunk changed, even if remaining chunk metadata already matched or no remaining chunk shared a checksum with an un-reused previous chunk.
   - `try_execute_paged_int_arithmetic_update` decoded all columns (including strings), cloned row vectors into `paged_mutations.updated_rows`, and re-encoded full rows even for single numeric column updates on tables without `CHECK` constraints, triggers, or FKs.
4. **Sub-millisecond read overhead (`history_p50_ms`, `movie_tag_search_s`, `showdown_keyset_pagination_s`):**
   `touch_read_only_paged_tables` scanned/locked even when total paged tables `<= 4`, `SimpleRowIdRangeProjectionPlan` did not accept literal bounds/`OFFSET`, and `three_table_join_plan_cache` / `filtered_left_join_plan_cache` still paid general prepared-read dispatch overhead.

## Decision

1. **Coordinated Shared-WAL Auto-Checkpoint & Checkpoint Pipeline:**
   - Add a lightweight `WeakPagerHandle` registry (`attached_pagers`) on `SharedWalInner`. Whenever `checkpoint::checkpoint` checkpoints and resets the WAL while holding `checkpoint_pending`, refresh the shared page-zero header (`page1_header`) and invalidate cached pages on live sibling in-process `PagerHandle`s.
   - Remove the `if wal.is_shared() { return Ok(()); }` bypass in `wal::writer::maybe_auto_checkpoint` and `wal::background` (retaining shared-WAL safety checks in `DbInner::drop`).
   - Change `DbConfig::default().wal_checkpoint_threshold_pages` from `4096` to `1000` (4 MiB). When WAL uncheckpointed pages reach the threshold on commit, execute synchronous auto-checkpoint if no readers are active (`active_reader_count() == 0`), or wake `BgCheckpointer` if readers are active.
   - Preserve `WalSyncMode::Full`, one required WAL `sync_data()` per commit, and ADR 0004 / ADR 0240 ordering (main-DB `sync_data()` strictly before WAL truncation/reset sync).
   - Add a clean-WAL no-op fast path (`safe_lsn == 0 && allocated_len <= WAL_HEADER_SIZE`), dispatch multi-run copyback batches to `CheckpointIoWorker` without the `is_one_contiguous_run` limitation, and gate `release_freed_heap` on `total_copyback_bytes >= 4 * 1024 * 1024`.
2. **Zero-COW Resident DML, Recycled Placeholders, and Bounded `executemany` Buffers:**
   - Drop/avoid cloned `TableRowSource` handles before calling `table_data_mut` in `execute_prepared_simple_delete` so `Arc::strong_count == 1`.
   - Recycle a `detached_engine_placeholder` on `DbInner` between `detach_shared_sql_txn_engine` and `persist_runtime_if_latest` / `commit_transaction`, mutate resident single-row updates in place when safe (`SmallVec`, zero unchanged-column clones), and reuse `Value::Text(String)` buffers in `c_api.rs` rebind functions.
   - In Python `Cursor.executemany` / `_fastdecode.c`, index `list`/`tuple` directly, use stack buffers for small parameter arrays, and cap `GENERIC_BATCH_ROWS` at `192` clamped to `seq_len` so batch buffers stay below the glibc `mmap` threshold.
3. **Lazy Chunk Payload Decoding & Raw-Byte Paged Arithmetic Updates:**
   - Pre-mark metadata-reused chunks in `rewrite_paged_table_from_manifest` and decode only previous chunk payloads whose checksum matches an un-reused new chunk.
   - Add raw-byte single-column numeric arithmetic (`+`/`-`) update support on owned `TablePageManifest`s (strictly gated on `table.check_constraints.is_empty()`, no FKs/triggers/generated columns/sync capture, maintaining single-column indexes and `updated_rows` tracking semantics without cloning 17k full row `Vec<Value>`s) plus fast `RETURNING` projection rendering.
4. **Prepared Read Fast-Path Dispatches:**
   - Short-circuit `touch_read_only_paged_tables` when total paged tables `<= 4` (`AUTOCOMMIT_PAGED_ROW_SOURCE_MAX_RESIDENT`) and cache `referenced_base_tables` on `PreparedStatement`.
   - Extend `SimpleRowIdRangeProjectionPlan` to literal bounds/limit/offset and `ORDER BY id LIMIT ... OFFSET ...`, and dispatch cached `three_table_join_plan_cache` and `filtered_left_join_plan_cache` directly in `execute_prepared_read_statement` via `try_resident_read_for_single_process_statement`.

## Consequences

- **Positive:** Shared-WAL file databases automatically keep WAL size bounded (~4 MiB) just like SQLite without sacrificing durability or multi-handle in-process cache coherence; resident OLTP writes, batch inserts, paged bulk/returning updates, checkpoint latency, and sub-millisecond reads improve significantly while preserving format v16 and SQLite equivalence.
- **Compatibility:** File format stays v16 (no migration change required). External configuration defaults change only `wal_checkpoint_threshold_pages` from `4096` to `1000` (documented in `docs/api/configuration.md`).
- **Non-Goals:** No second COW table storage representation (respecting ADR 0241); no relaxation of `WalSyncMode::Full` fsync guarantees.
