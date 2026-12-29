# Changelog

All notable changes to DecentDB will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.3.0] - 2026-12-29

This minor release adds engine `BEGIN IMMEDIATE` and structured retryable
transaction conflict diagnostics, Python retry helpers (`retrying_transaction`,
`immediate_transaction`, `BusyError`, `TransactionConflictError`), an
engine-level streaming `QueryCursor`, major multi-scale query/seeding/RSS
performance improvements, a CI SQLite regression gate, automated Go module
publishing, and multiple cross-process coordination reliability fixes.

**ABI:** C ABI version remains 7; existing C ABI signatures and semantics are
unchanged.

**File format:** database format remains 16; no migration parser is required.
Backup format remains 1.

**Bindings:** Python, .NET, Java/JDBC, DBeaver, Dart/Flutter, Node, Go, web, and
the C ABI are versioned 3.3.0 in lockstep.

### Added

- **Automated Go module publishing (`go-publish.yml`)**: GitHub Releases now
  verify Go Semantic Import Versioning parity, run `go vet` and `go test` on
  `bindings/go/decentdb-go`, push the unified `bindings/go/decentdb-go/vX.Y.Z`
  submodule tag, and warm `proxy.golang.org` for `go get` and `pkg.go.dev`.
- **Linux/macOS C header and `pkg-config` packaging**: Linux and macOS release
  archives now stage `include/decentdb.h` and `lib/pkgconfig/decentdb.pc`
  alongside `libdecentdb.so` / `libdecentdb.dylib`.
- **Engine `BEGIN IMMEDIATE` & structured transaction conflict diagnostics
  (`DDB-136`, `DDB-142`)**: Added `TransactionControl::BeginImmediate`,
  `Db::begin_immediate_transaction`, `SUBCODE_TRANSACTION_CONFLICT`
  (`transaction.conflict`, `retryable: true`, `SQLSTATE 40001`), and
  `DbError::transaction_conflict`. Cross-process coordination now has a
  randomized multi-process stress test, `publish_commit` failpoint coverage,
  and a Linux/macOS/Windows CI matrix.
- **Python retryable errors & transaction helpers (`DDB-142`)**: Added
  `BusyError`, `TransactionConflictError`, `Error.is_retryable`,
  `is_retryable_error`, `Connection.immediate_transaction`,
  `Connection.retrying_transaction`, `run_in_transaction`, and the
  `busy_timeout_ms` alias. `BEGIN IMMEDIATE` / `BEGIN EXCLUSIVE` now route to
  the native engine instead of being downgraded to deferred `BEGIN`, and failed
  `commit()`/`rollback()` calls leave the connection usable.
- **Streaming `QueryCursor` (`DDB-84`)**: Added `QueryCursor`,
  `Db::execute_cursor`, and `PreparedStatement::execute_cursor` with lazy
  chunk-at-a-time streaming for paged and resident single-table scans,
  bounded `fetch_chunk(n)`, snapshot isolation, and immediate reader release on
  early drop.
- **CI SQLite correctness & latency regression gate (`DDB-143`)**: Added
  `scripts/ci_sqlite_regression_gate.py` (wired into `.github/workflows/ci.yml`)
  and `docs/about/sqlite-comparison.md` to guard qualified `GROUP BY`, JOIN,
  window, `DISTINCT`, multi-process ledger conservation, and point-hit /
  point-miss / range / grouped / bulk latency against `sqlite3`.

### Changed

- **Deferred grouped join counts avoid parent-table materialization**: Indexed grouped counts now stream parent rows from persisted paged tables, and bounded top-N grouped counts use the parent key for tie-breaking, delegate display-column decoding to the finalist rows, and reuse cached parent manifests when available. Large join-group queries no longer load the whole parent table before returning the top rows.
- **Deferred view reads no longer materialize base tables**: Three-table view lookups and limits now probe persisted native secondary B-trees and cached paged chunks directly, including an observed-current memory-only path for warm data. Short `SELECT ... FROM <view> LIMIT n` reads use a narrow pre-parsed fast path, and deferred base tables stay deferred after the query.
- **Buffered paged inserts and exact persisted row counts**: Prepared `INSERT` batches now stage validated rows, append page-backed rows in bulk, and update runtime B-tree indexes in batch; non-sequential or duplicate primary-key batches fall back to per-row execution. Seeded paged tables persist exact row counts in the existing optional `table_stats` section, letting `COUNT(*)` and observed-current row-id projections stay O(1) after reopen. Zero-row tables no longer emit empty `table_stats` entries, keeping schema-only commits compact.
- **Fenced observed-current reads and checkpoint-current runtimes**: Deferred row-id/count reads now hold the process reader-admission gate only for the read itself, without publishing a reader slot, and prepared simple row-id point lookups keep large deferred tables on the persisted-index path instead of loading row sources (small tables retain the bounded resident path). Explicit checkpoints mark the runtime current even when a background auto-checkpoint already drained the WAL. Simple count/limit/row-id reads use narrow pre-parsed dispatch, and resident-parent grouped top-N counts use the parent rowid as the tie key when the group starts with the primary key.
- **Adaptive deferred-storage caches and tiny-database heap release**: Small databases release their hot written-manifest cache after large commits and avoid retaining chunk-prefix caches in the steady-state working set; larger databases retain a bounded manifest read cache. Explicit checkpoints warm compact row-locator caches for small dimension tables, and freed heap is released for tiny databases (up to 2 MiB) or checkpoints with at least 4 MiB of copyback, preserving movie/showdown checkpoint latency. Fresh WAL creation skips the redundant on-disk header refresh.
- **Go module path aligned to unified `/v3` versioning**:
  `bindings/go/decentdb-go` (plus its benchmarks, Bun example, and Go API docs)
  now uses `module github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3`
  so Go module tags track DecentDB's unified `v3.x.y` releases.

### Fixed

- Explicit checkpoints that follow an auto-checkpointed/truncated WAL now mark the runtime current, keeping subsequent observed-current `COUNT(*)` and point reads on the fast path while preserving reader-admission safety.
- Grouped `SELECT` queries now apply `ORDER BY` expressions that match
  projection items, including ordinals resolved to aggregate expressions, on
  the generic executor path. Previously `ORDER BY SUM(...)` or `ORDER BY 2`
  could leave group output in insertion order when `DDB_DISABLE_FAST_PATHS=1`
  or security rules forced generic dispatch.
- Hardened the nightly test suites: the browser transport benchmark compares
  post-warm-up sample medians, fast-path-specific generic-executor assertions
  adapt to `DDB_DISABLE_FAST_PATHS=1`, and the streaming bulk-load RSS and
  timing gates are skipped under sanitizer/profiling instrumentation.
- Replaced all 12 silent `compare_values(...).unwrap_or(Ordering::Equal)` calls
  in `exec/expressions.rs` and `exec/runtime_eval.rs` with panic-safe checked
  sort/dedup helpers (`sort_values_checked`, `sort_and_dedup_values_checked`)
  so incomparable types return typed SQL errors instead of silently collapsing
  distinct values (`DDB-17`).
- Removed unused `#[allow(dead_code)]` helpers from `exec/dml.rs` and
  `exec/mod.rs` and removed the stale `#[allow(dead_code)]` attribute on
  `load_deferred_tables_filtered` in `exec/deferred.rs`.
- Defaulted `bench_complex.py --db-prefix` to `.tmp/bench_complex` and removed
  stray `bench_complex_*_decentdb.ddb.coord` sidecar files from the repo root.
- Cross-process checkpoint refresh (`wal::refresh_from_coordination`) now
  increments `checkpoint_epoch` and deferred transaction upgrades check
  `checkpoint_epoch` alongside `base_lsn`, preventing stale runtime snapshots
  and `paged table manifest checksum mismatch` errors across post-checkpoint
  LSN ABA collisions.
- `ProcessCoordinator::initialize_or_rebuild` now validates the coordination
  sidecar header unconditionally under the initialization lock before writing,
  preventing concurrent openers on a brand-new sidecar from overwriting an
  already-initialized header or active reader slots.

## [3.2.0] - 2026-12-18

This minor release adds the compact row-view C ABI and combined fetch helpers,
ships coordinated shared-WAL auto-checkpointing and targeted DML/read fast
paths, and includes native Python statement/result fast paths plus checkpoint
epoch tracking fixes.

**ABI:** C ABI version remains 7; this release adds functions and structs only:
`ddb_compact_value_t` (24 bytes) and the combined
`ddb_stmt_reset_step_fetch_row_views`,
`ddb_stmt_rebind_values_fetch_row_views`,
`ddb_stmt_reset_step_fetch_compact_row_views`, and
`ddb_stmt_rebind_values_fetch_compact_row_views` helpers. Existing C ABI
signatures and semantics are unchanged; minimum binding versions are unchanged.

**File format:** database format remains 16; no migration parser is required.
Backup format remains 1.

**Bindings:** Python, .NET, Java/JDBC, DBeaver, Dart/Flutter, Node, Go, web, and
the C ABI are versioned 3.2.0 in lockstep. The Python driver includes the native
statement/result fast paths and the new C ABI symbols are available to C and
native bindings.

**Platforms:** no target changes. Release artifacts continue to cover Linux
x86_64/aarch64, macOS x86_64/arm64, and Windows x86_64; Python wheels cover
CPython 3.12-3.15.

### Added

- **Compact row-view C ABI and combined fetch helpers**: new 24-byte
  `ddb_compact_value_t` cells reduce per-cell marshalling for high-frequency
  fetch loops, and four additive helpers combine reset/rebind, execution, and
  wide or compact row-view fetch in one call. Existing wide row-view functions
  and their semantics are unchanged.
- **Targeted engine fast paths** (ADR 0243, DDB-148): tag search can select the
  table carrying the single-table equality filter as the inner-join root when
  doing so preserves result order; a filtered inner-join parent plus left-join
  aggregate fast path verifies functional grouping before use; literal
  `INSERT ... ON CONFLICT` statements reuse the prepared-insert path; and cached
  prepared reads dispatch their join plans directly. The generic executor and
  planner remain the fallback for unsupported shapes.
- **Native Python statement/result fast paths** (ADR 0242, DDB-148): repeated
  parameterized SELECTs can use the native `execute_fetchall_generic` path
  instead of per-row Python orchestration, and zero-parameter DML inside explicit
  transactions now takes the fast path.
- **Coordinated shared-WAL auto-checkpoint** (ADR 0244): shared-WAL file
  databases now auto-checkpoint when no readers are active and wake the
  background checkpointer when readers are present. Checkpoint completion
  refreshes the shared page-zero header and invalidates cached pages on live
  sibling in-process handles.

### Changed

- **Default auto-checkpoint threshold** (ADR 0244):
  `DbConfig::default().wal_checkpoint_threshold_pages` changes from `4096` to
  `1000` (approximately 4 MiB at the default 4 KiB page size). The 64 MiB byte
  threshold, `WalSyncMode::Full`, and the one-required-WAL-sync-per-commit
  contract are unchanged.
- **Checkpoint pipeline** (ADR 0244): clean WALs take a no-op path without
  extra fsyncs, multi-run copyback uses the pipelined I/O worker, and freed-heap
  trimming is skipped below 4 MiB of copyback.
- **Resident and paged DML/read efficiency** (ADR 0244): resident deletes no
  longer deep-clone table data, detached transaction placeholders are recycled,
  paged rewrites decode only needed chunk payloads, single-column numeric
  arithmetic updates stay in raw page bytes when constraints permit, and
  prepared reads skip unnecessary paged-table locking and dispatch cached join
  plans directly.
- **Python batching and COUNT(*) reads**: `executemany` uses stack buffers and
  bounded batches below the glibc mmap threshold, and simple unfiltered
  `SELECT COUNT(*)` can answer from current-runtime row-count metadata without
  per-statement reader coordination when safe.
- **WAL async commit flushing**: foreground durability barriers now serialize
  with background flushes and track checkpoint rebase epochs, and shutdown uses
  a dedicated wakeup rather than sharing the barrier notification path.
- **Toolchain and memory-safety CI**: the Go toolchain is refreshed to 1.27.5
  in the release, dependency-platform validation, and memory-safety workflows;
  sanitizer and Miri steps pin `RUSTUP_TOOLCHAIN=nightly`; the Python Memcheck
  probe installs only the `sqlalchemy` extra plus pytest and psutil; and narrow
  Valgrind suppressions were added for glibc loader bookkeeping plus
  process-lifetime Rust manifest and row-count caches.

### Fixed

- **Checkpoint epoch tracking**: pager and runtime checkpoint epochs are now
  tracked separately, concurrent opens refresh pager state after auto-checkpoint,
  and readers reload deferred runtime state when an auto-checkpoint advances the
  snapshot even if the post-checkpoint LSN matches the pre-checkpoint LSN.
- **Async WAL commit barrier races**: a durability barrier that overlaps a
  checkpoint rebase no longer treats the superseded pre-rebase target as
  durable, and shutdown cannot race foreground barrier notification.
- **Coverage profile isolation**: tests that spawn CLI child processes (backup
  kill/resume, `serve`, `sync serve`/`relay serve`, and the streaming bulk-load
  crash child) now give each child its own `LLVM_PROFILE_FILE` target.
- **Fast-path test gating**: engine unit tests that assert fast-path-specific
  execution paths now skip themselves under `DDB_DISABLE_FAST_PATHS=1`, matching
  the documented differential-testing convention.

## [3.1.1] - 2026-12-15

### Added

- **Bounded composite index ranges** (DDB-133): newly created composite B-tree
  indexes use an opt-in order-preserving key encoding carried by an optional
  backward-compatible catalog marker, enabling equality-prefix + trailing-range
  seeks, ordered sort elision, and covering projections on runtime and
  persisted page-level secondary trees. Legacy indexes keep their old key bytes
  and take the fallback path; no database/WAL format bump or migration parser
  is required.

### Fixed

- **Single-row DML on large indexed tables** (DDB-134): paged table manifests
  preserve dense directory capacity across commits, only changed tail chunks
  are checksummed/applied during append-only persistence, reader metadata is
  not rebuilt for large tables on every write, and write transactions detach
  copy-on-write runtime state before mutating. A write-hot decoded manifest
  cache avoids repeating table reloads at the low-memory default setting.
- **Grouped join aggregates** (DDB-132): qualified or ordinal `GROUP BY`
  queries on indexed joins now fall back to generic grouping unless the group
  key functionally determines the parent row. Integer `SUM` values retain
  exact `INT64` type and precision on the remaining unique-key fast path.
- **Cross-process WAL writers** (DDB-131): commits now refresh to the
  coordination WAL position before appending, merging new page versions while
  preserving versions needed by active readers; direct writers serialize their
  read-modify-write cycle, explicit write transactions serialize through commit
  and release their reader before commit, and committed WAL positions must
  advance monotonically. Publication rejects any WAL-end regression
  unconditionally, reader-safe refreshes leave spilled WAL-index versions
  untouched, and read-only explicit transactions no longer hold the
  cross-process writer lock.

### Changed

- **Read-path fast paths** (DDB-137, DDB-139): warm 1M-row point hit/miss
  now pass the 1.25x comparison target, grouped-join aggregates use a
  hash-group path, JSON root keys and LIKE/trigram substring filters reuse
  projected caches, and fulltext/trigram id projections avoid unnecessary
  row materialization. The indexed range, window, build B-tree and build
  fulltext cases remain slower than SQLite and are tracked in the performance
  plan.
- **Prepared-read row-source cap** (DDB-137): prepared simple point reads may
  retain a row source up to 1,048,576 rows within the existing cache-derived
  budget and four-table residency bound. This trades memory for hot-read
  latency; the first read after reopen still pays the load.
- **Page-native table primitives** (DDB-147): incremental B+tree insert,
  overflow-backed row values, and a typed incremental table-row tree with
  tombstone deletion were added as the foundation for the table/WAL rewrite.
  They are not yet wired into table persistence.

## [3.1.0] - 2026-12-13

This minor release publishes the Python driver to PyPI, promotes the
native-indexed search and format-16 capabilities accumulated on `main`, and
ships the Python columnar/Arrow and bulk-load performance work.

**ABI:** C ABI version remains 7; this release adds functions only
(`ddb_stmt_rebind_values_execute`, `ddb_stmt_execute_batch_values`,
`ddb_stmt_rebind_values_step_row_view`, and backup/quota JSON accessors).

**File format:** database format is 16 (up from 14). `decentdb-migrate`
upgrades format 3 and formats 8–15, including 14→15 (JSONB) and 15→16
(VECTOR). Backups remain format 1.

**Bindings:** Python 3.1.0 is the first real PyPI release (wheels + sdist,
optional extras); .NET, Java/JDBC, Dart/Flutter, Node, Go, web, and the C ABI
are released at 3.1.0 in lockstep.

**Platforms:** Python wheels target Linux x86_64/aarch64 (`manylinux_2_28`),
macOS x86_64/arm64, and Windows x86_64 for CPython 3.12–3.15; the sdist keeps
the pure-ctypes fallback.

### Added

- **Python driver published to PyPI** (DDB-122): `pip install decentdb`
  installs a self-contained wheel that bundles the platform native engine in
  `decentdb/_native/` and the compiled `_fastdecode` accelerator. Wheels cover
  Linux x86_64/aarch64 (`manylinux_2_28`), macOS x86_64/arm64, and Windows
  x86_64 for CPython 3.12–3.15; the sdist keeps the pure-ctypes fallback. Core
  installs have zero mandatory third-party dependencies — `SQLAlchemy`, `rich`,
  and `numpy` moved to `decentdb[sqlalchemy]`, `decentdb[tools]`,
  `decentdb[numpy]`, and `decentdb[all]`. The package resolves the bundled
  library, validates `ddb_abi_version()` at load time with an actionable error,
  and publishes through PyPI Trusted Publishing (GitHub OIDC, PEP 740
  attestations) with no stored API token.
- **Python columnar fetch and Arrow interoperability** (DDB-126):
  `Cursor.fetch_columns()` returns contiguous PEP 3118 buffers with optional
  null masks, `Cursor.fetchnumpy()` returns NumPy masked arrays, and
  `__arrow_c_schema__` / `__arrow_c_stream__` expose Arrow C stream capsules
  for zero-copy consumers. No NumPy or PyArrow dependency is required for the
  base fetch path.
- **Python columnar ingestion and statistics** (DDB-127): `Cursor.insert_columns()`
  accepts NumPy arrays and masked arrays, memoryviews, `array.array`, and
  `(values, null_mask)` pairs, and the SQL surface adds `CORR`, `COVAR_POP`,
  `COVAR_SAMP`, `REGR_*`, and `MODE` aggregates.
- **Batch and step-row C ABI** (`ddb_stmt_rebind_values_execute`,
  `ddb_stmt_execute_batch_values`, `ddb_stmt_rebind_values_step_row_view`):
  combined bind/execute/step-entry FFI calls reduce crossings for language
  drivers; Python `executemany`, typed batches, and fused step paths use them.
- **Native page-level secondary B+Trees** (ADR 0236, DDB-116): secondary
  indexes can now be stored as incrementally updatable on-disk B+Trees instead
  of immutable 4,096-entry chunks. Pages are 4 KiB slotted nodes with key
  prefix compression, 16-bit slot offsets, right/left sibling links, and a
  compact 40-bit row-id suffix; bulk build packs leaves to ~95% and interior
  pages bottom-up, while incremental inserts split only the descent path.
  Deletes remove one cell and leave holes until a rebuild compacts the tree, so
  readers at older snapshots never lose pages they can still reference. Roots
  ride the existing `PK_INDEX_ROOTS` catalog section under a reserved
  `__decentdb_native__:` prefix, so no database format bump or migration parser
  is required.
  `CREATE INDEX` bulk-loads the tree from the bounded external-sort stream, and
  `INSERT`/`UPDATE`/`DELETE` queue index-key deltas that `persist_to_db` applies
  to the native tree inside the same WAL transaction, publishing the new root
  with the catalog manifest. Unique indexes reject duplicate keys at commit;
  paths that cannot be maintained incrementally invalidate the native root and
  fall back to the rebuildable snapshot/runtime path. Point equality, `IN`,
  prefix `LIKE`, range scans, and `ORDER BY <indexed column> [DESC] LIMIT n`
  read the native tree through forward/backward leaf cursors instead of
  materializing `RuntimeBtreeKeys`, and index selection prefers an index that
  has a persisted root. `verify-index` walks the tree (page magic, key order,
  sibling links, parent separators, level consistency, entry count) and
  `doctor --verify-indexes` reports failures. On the 92.25M-row MusicBrainz
  database, building 35 native B-tree indexes (unique, composite, partial, and
  expression) with a checkpoint after each index takes **196 s with a 424 MB
  peak build RSS** and grows the database by **1.94 GB** (down from the 3.62 GB
  chunk-snapshot footprint, below the 2.9 GB target). After an `UPDATE` on
  `artist`, `release`, and `release_meta`, a checkpoint, and a cold reopen, the
  native indexes stay published and point lookups complete in 0.20-1.43 ms for
  the first query (engine warm execution 0.020-0.032 ms); range and `ORDER BY
  ... LIMIT` scans complete in 2.6-2.9 ms cold and 0.06-0.13 ms warm.
  `verify-index` reports matching entry counts for the native trees and
  `doctor` exits clean. Crash/recovery failpoint tests cover a failed
  `CREATE INDEX` and a failed DML commit. Note that native trees are only
  produced by rebuilds (`CREATE INDEX`/`ANALYZE`) on deferred paged tables;
  resident-table rebuilds keep the existing chunk snapshot.
- **Persisted secondary-index snapshots phase 2** (ADR 0233, DDB-106):
  cold-opened databases now serve expression B-tree equality, `IN (...)`, and
  prefix `LIKE` lookups (`WHERE lower(name) = $1`), partial-index equality
  implied by the filter (`WHERE barcode = $1` matching
  `WHERE barcode IS NOT NULL AND barcode <> ''`), and composite full-key /
  leading-key equality directly from the persisted index snapshot without
  rebuilding the runtime index in RAM. Plain-column range lookups use the same
  snapshot range scan.
- **Authenticated TDE v2** (ADR 0228): XChaCha20-Poly1305 per 4 KiB block,
  file-bound AAD, authenticated prefix, random file nonces, HKDF for raw keys,
  and Argon2id passphrases. TDE v1 files remain readable; `save-as --key-hex`
  and `decentdb-migrate --tde-key-hex` migrate to v2.
- **Backup and point-in-time restore** (ADR 0226): base/incremental WAL
  snapshots, SHA-256 manifests, marker/LSN/timestamp restore targets,
  verification, retention composition, and encrypted-backup metadata.
- **Resource governance** (ADR 0227): logical database byte quotas, query/
  result/temp budgets, `sys.quota`, `quota` CLI, and Doctor quota findings.
- **JSONB binary storage** (ADR 0229): canonical binary encoding, JSONB
  columns/casts/functions, expression path indexes, dump/reopen, and
  `jsonb_*` aliases.
- **TDE key management** (ADR 0232): staged/resumable `decentdb rekey` for
  plaintext↔encrypted migration and key rotation, key-file inputs, platform
  key-store recipes, crash recovery, and redaction guidance.
- **Vector and hybrid search** (ADR 0230): `VECTOR(dim)`, L2/cosine/dot,
  `RRF`, hybrid FTS/vector/scalar CTE queries, `VectorSearch` planning,
  `USING vector` payload indexes, and `sys.vector_indexes`. ANN remains future
  work; the current index is exact.
- **Online-safe schema tiers** (ADR 0231): `schema classify`,
  `migrate apply --online`, and resumable staged drop-column rewrites with
  `sys.staged_rewrites` progress.
- Application migration workflow (ADR 0222) with `sys.migrations`, planning,
  branch rehearsal/promotion, checksums, and rollback.
- **PostgreSQL COPY and headerless streaming imports**: `decentdb import` and
  `decentdb bulk-load` accept `--format csv|tsv|pg-copy`, `--no-header`,
  `--columns`, `--input -` (stdin), `--cacheMb`, and `--batch-size`;
  `bulk-load` also accepts `--defer-indexes` to drop and recreate supported
  secondary indexes around the load. PostgreSQL `COPY` text input decodes `\N`
  NULLs, backslash escapes, and `t`/`f` booleans. The CSV parser now scans
  buffered slices, and `--progress-every` reports exact milestones with elapsed
  time and rows/sec.

### Changed

- Refreshed the PyPI package summary, keyword set, and long description so the
  Python project page describes the Rust-native engine, NumPy columnar I/O,
  SQLAlchemy 2.x support, reactive subscriptions, and migration tools.
- **Engine and Python hot-path performance** (DDB-128–DDB-130): optimized
  `INSERT`/`UPDATE ... RETURNING`, `UPSERT`/`ON CONFLICT`, trigram substring
  `LIKE`, recursive and multi-CTE queries, user-history joins, selective
  aggregates, multi-table bulk load, and WAL checkpoint latency. The Python
  driver uses explicit transactions and typed batches for bounded bulk inserts
  instead of per-row implicit commits.
- Documentation audit: Rust install guidance now centers on the published
  `decentdb` 3.0.0 crate and docs.rs, including the native toolchain needed to
  build the crate. Release docs record the published artifact and package
  registry status, historical design documents are labeled as historical, and
  stale version examples, host-specific paths, duplicate navigation entries, and
  package-install claims were corrected.
- Corrected user-guide and API-reference drift against current behavior:
  window frame/function support, multi-statement `exec`, migration command
  syntax, tracing view names, database file permissions, SQL examples, binding
  capability matrices, and benchmark figures.
- Database format is now **16**. `decentdb-migrate` supports format 3 and
  formats 8–15, including 14→15 (JSONB) and 15→16 (VECTOR) header migrations.
- Benchmark-only crates and the SQLite differential harness moved out of
  `decentdb`; deterministic test helpers and the benchmark schema moved into
  testing support.
- Go/Bun JSONB payloads decode to canonical JSON text so ORM JSON fields keep
  round-tripping.
- Documentation now covers JSONB, vectors/hybrid search, online schema tiers,
  backup/restore, security/TDE v2, resource governance, and the CLI additions.

### Security

- TDE v2 replaces the unauthenticated v1 block format with authenticated
  encryption and adds tamper tests for bit flips, truncation, block swaps, and
  cross-file splicing.

### Fixed

- Fixed the Arrow C stream exporter writing a third buffer pointer into a
  two-slot allocation for non-null UTF-8/BINARY columns, which corrupted the
  heap and could crash columnar ingestion on arm64 builds.
- Fixed cold-start Full-Text (BM25) and Trigram search. `CREATE INDEX ... USING
  fulltext` and `... USING trigram` now persist their postings in pager pages as
  immutable search snapshots (ADR 0235) linked from the catalog like the
  secondary B-tree snapshots. Cold `fulltext_match(...)` + `bm25(...)` queries
  whose parsed query is a Boolean of positive word terms read the term
  dictionary and only the query terms' posting lists (each posting carries the
  term frequency and document length), score BM25 with the same ranking code as
  the runtime index, and fetch just the top-k rows; cold `LIKE`/`ILIKE`
  patterns read the required trigrams' posting lists, intersect them, and verify
  the pattern against the projected rows. Unsupported query shapes (phrases,
  prefixes, excluded terms) keep the existing in-memory path, so correctness
  never depends on a snapshot. On the 92.25M-row MusicBrainz database a cold CLI
  `fulltext_match('idx_rg_name_fts', 'ok computer')` dropped from
  **80.3 s / 7.7 GiB RSS** to **10 ms / 17.5 MB RSS** (warm 0.077 ms), and a cold
  `artist WHERE name ILIKE '%radiohead%'` dropped from **7.36 s / 881 MB RSS** to
  **10 ms / 17.3 MB RSS** (warm 0.943 ms); `verify-index` and `doctor` pass.
  Snapshot invalidation was also hardened: fast catalog paged appends now
  invalidate published snapshots, removing a snapshot rewrites the cached
  manifest template, and `ANALYZE` loads the named table, sees its real row
  count, commits its dirty indexes, and refreshes both B-tree and search
  snapshots.
- Fixed RAM-bound and slow secondary-index builds. `CREATE INDEX` on a deferred
  paged table now streams persisted rows instead of materializing the table,
  evaluates index expressions and partial predicates through a pre-parsed
  key/predicate evaluator (no per-row SQL parsing or one-row dataset
  construction), accumulates a bounded sorted run buffer, spills sorted runs to
  temporary files when the budget fills, and k-way merges the runs directly
  into the persisted snapshot with `UNIQUE` duplicate detection. Runtime key
  containers are no longer built or retained for the deferred path. On the
  92.25M-row MusicBrainz database, rebuilding all 35 B-tree indexes (unique,
  composite, partial, and `LOWER(...)` expression) with a checkpoint after
  each index completes in **178 s with a 423 MB peak RSS**, down from
  **1,104 s and 21.6 GiB**; the expression/partial evaluator also speeds up
  in-memory rebuilds such as `verify-index` (an expression-index verification
  dropped from 135 s to 37 s). `decentdb verify-index` and `decentdb doctor`
  pass. Spill files live in the configured temp directory and are removed on
  completion. Tests cover multi-run spills, `UNIQUE` duplicate rejection during
  merge, partial/expression snapshots, and recovery from a failed
  `CREATE INDEX` commit.
- Fixed full-table grouped analytical scans on paged tables. Paged-table
  scans now push a column projection into chunk row decoding: only the columns
  referenced by `WHERE`, `GROUP BY`, and the aggregate inputs are decoded
  (unreferenced columns are skipped without allocating their `Value`s), and one
  reused row buffer serves the whole scan. Streaming group aggregation builds
  the group key directly from the stored row bytes for plain-column `GROUP BY`
  keys and probes a hash map with that borrowed key, allocating an owned key
  and group values only when a new group appears; grouped numeric aggregates
  reuse the same projected scan. Row-field encoding was factored into a shared
  per-value encoder so transient equality keys stay byte-identical to full row
  identity. On the 92.25M-row MusicBrainz `release_meta` table,
  `SELECT cover_art_presence, COUNT(*) FROM release_meta GROUP BY
  cover_art_presence ORDER BY release_count DESC` dropped from **3,809 ms to
  ~1,440 ms warm** (SQLite 3.54.1: 1,714 ms) and from 7,657 ms to ~2,800 ms
  cold, with bounded RSS; grouped `SUM`/`AVG`/`MIN`/`MAX` scans and narrow
  1M-row readiness-audit `query_group`/`query_group_high` workloads improved as
  well.
- Fixed warm point-lookup, join, and prepared-statement latency on large
  persisted-index databases. Paged-table manifests, decoded secondary-index
  chunks, persisted row counts, decoded table rows, and index point-lookup
  results are now served from bounded process-wide caches keyed by immutable
  snapshot identity (overflow pointer plus CRC32C checksum, or index root plus
  content signature), so writes, index rebuilds, and checkpoint rewrites
  invalidate them instead of returning stale data. Cached index chunks keep the
  verified payload plus a compact entry-offset table and are admitted only on
  their second probe, which keeps one-shot cold scans from retaining every
  chunk they touch. Prepared simple literal
  `SELECT ... WHERE col = <literal>` statements are recognized by a fast
  scanner that produces the same AST as the general parser, and prepared
  single-column equality projections execute directly against persisted index
  snapshots instead of re-analyzing the query and re-walking the generic
  deferred dispatch; persisted multi-hop joins reuse validated snapshot
  metadata across every probe. On the 92.25M-row MusicBrainz database, warm
  medians dropped from 0.52-1.75 ms to 0.03-0.07 ms for single-row lookups
  (`artist WHERE gid`, `release WHERE gid`, `release_meta WHERE id`, ...), the
  5-table Artist Discography `LIMIT 25` join from 3.60 ms to 0.23 ms, the
  9-table `v_release_overview` view from 3.15 ms to 0.27 ms, and the
  ~690-query Radiohead missing-cover-art workflow from 373.5 ms to about
  36 ms, while cold CLI RSS held at 14-24 MB and narrow 1M-row readiness-audit
  point/keyset p50 stayed at ~0.07 ms / ~0.59 ms.
- Fixed streaming bulk-load storage and checkpoint behaviour. `begin_bulk_load`
  with `checkpoint_every_batches = 0` no longer defers every checkpoint until
  `finish`: it now checkpoints whenever the WAL reaches
  `wal_checkpoint_threshold_bytes`, so superseded page-manifest rewrites are
  recycled instead of being copied back in one large post-load checkpoint.
  Checkpoint compaction now re-encodes merged paged chunks with the paged-chunk
  encoder rather than the legacy whole-table payload encoder, avoiding the
  per-row locator overhead that inflated merged tables. Streaming bulk loading
  and prepared batches produce the same storage size (verified byte-for-byte
  at 8M rows).
- Fixed multi-table join planning and execution on large persisted databases.
  A `FROM` tree that mixes `INNER` and `LEFT` joins no longer forces every hop
  above the first onto `NestedLoopJoin`: `IndexedJoin` is now planned for
  left-deep levels whose probe table has a matching B-tree index, regardless of
  `ON` operand order or join kind. Outer `WHERE` predicates on a view's
  aliased output are rewritten through the view projection and pushed into the
  expanded join tree (`ExpandedView` `pushedFilter=true`). `EXPLAIN` table and
  join estimates use exact row counts from persisted table manifests without a
  separate `ANALYZE`. A new persisted streaming indexed-join executor probes
  index snapshots and reads rows by id instead of loading every joined table
  (5-table MusicBrainz-style query on a 200k-row-per-table database: ~2 ms and
  bounded memory instead of exhausting RAM).
- Fixed cold keyset paging (`WHERE id > $last [ORDER BY id] LIMIT k`) and
  prepared point lookups on large paged tables. A first keyset page used to
  hydrate the whole runtime primary-key index (about 280 ms / 95 MB RSS for
  1M rows); keyset ranges are now served directly from the paged chunk
  manifest by jumping to the chunk that contains the lower bound and verifying
  dense ascending row ids, while prepared `SELECT * WHERE id = $1` lookups no
  longer fall through to the generic dispatcher. Measured on the readiness
  audit narrow 1M-row table: implicit and explicit keyset pages ~0.7 ms
  p50 / ~12 MB RSS (was ~280 ms / ~95 MB), 100k prepared point p50 0.052 ms
  and 1M p50 0.112 ms.
- `EXPLAIN ANALYZE` now executes the inner `SELECT` through the same read
  dispatcher as a normal query instead of the engine-only runtime path that
  materialized every deferred table and rebuilt every runtime index (a cold
  point lookup on a 92M-row persisted-index database could consume 14 GiB of
  RSS). Snapshot-served lookups report
  `fast-path persisted_secondary_index_snapshot`; lazy runtime-index
  materialization is limited to the referenced tables, and single-index
  hydration (`hydrate_deferred_runtime_index_at_snapshot`) builds only the
  index the query needs. `EXPLAIN ANALYZE` of a cold `WHERE gid = $1` lookup now
  reports the snapshot path with actual timing instead of rebuilding indexes.
  Persisted-index point lookups also stop after `LIMIT` rows are projected when
  there is no `ORDER BY`.
- Fixed the cold-open trigram `LIKE`/`ILIKE` regression where `TrigramSearch`
  fell back to a full table scan on every execution because the requested
  runtime trigram index was never cached. The read dispatcher now detects a
  simple single-table trigram filter, hydrates only that index
  (`hydrate_deferred_runtime_index_at_snapshot`), and reuses it for subsequent
  queries while the table stays deferred and unrelated B-tree, expression, and
  full-text indexes remain unmaterialized. On the 3.06M-row MusicBrainz
  `artist` table, `SELECT id, gid, name, comment FROM artist WHERE name ILIKE
  '%radiohead%' LIMIT 20` went from a 5.14 s warm median back to a 1.1 ms warm
  median (7.1 s first call for the one-time index build; ~861 MB RSS with a
  1 GiB page cache and a single cached trigram index). Trigram index reads are
  now reported by `sys.index_usage`.
- Fixed silent empty results for secondary-index equality lookups
  (`SELECT ... WHERE col = $1`, including `ORDER BY ... LIMIT`) on cold-opened
  databases with persisted index snapshots. Sparse non-unique and unique
  `INT64` runtime indexes iterated in hash-map order, so snapshot chunks were
  not globally sorted and the directory binary search skipped whole key ranges
  (for example `artist_tag WHERE artist = 66` returned 0 of 42 rows on the
  MusicBrainz import). Snapshot writes now emit ascending encoded keys and
  reject non-monotonic streams (ADR 0233 snapshot version 2); legacy version-1
  snapshots remain readable through a correct linear chunk scan and are
  rewritten in sorted form by the next `ANALYZE` or `CREATE INDEX`.
- Fixed `DELETE FROM <table>` leaving a truncated persisted table state for
  tables that became empty (for example after deleting every row from a paged
  table and running `checkpoint`). Checkpoint compaction no longer persists
  zero-row paged chunks, empty chunk payloads are treated as zero rows, and
  legacy manifests containing empty chunk placeholders are healed on the next
  write. `decentdb doctor` now validates every catalog table's persisted row
  state and reports `storage.table_state_corrupt` as an error instead of
  `Overall status: OK`. Regression coverage exercises both single-row SQL and
  `ddb_stmt_execute_batch_typed` across checkpoint and reopen.
- Stopped `CREATE VIEW`, `CREATE TRIGGER`, `DROP VIEW`, `DROP TRIGGER`,
  `ALTER VIEW ... RENAME`, `DROP INDEX`, and `DROP TABLE` from rebuilding every
  runtime index in the database. Drop DDL now removes only the dropped object's
  runtime indexes, and catalog-only DDL no longer materializes every deferred
  table before running. This turns minutes-long DDL on large indexed databases
  into sub-millisecond catalog updates.
- Fixed Python `Cursor.executemany` typed-batch inference: integer-only rows are
  never matched to a `FLOAT64` signature (preventing silent int-to-float
  coercion), and mixed-`NULL` batches fall back to generic bound execution
  instead of raising `TypeError` and aborting the batch. The bindings README and
  API docs now document autocommit behavior and the explicit-transaction pattern
  for bulk inserts.
- Fixed `decentdb import` and `decentdb bulk-load` CSV loading to parse values
  from the target table's schema instead of blind inference. TEXT values are
  preserved verbatim (no trimming or numeric/boolean coercion), empty strings
  work in `NOT NULL` text columns, and INT64/BOOLEAN/FLOAT64/DECIMAL parsing is
  strict with row/column errors. Added `--null-string` for explicit NULL markers.
- Fixed O(N^2) paged-table inserts for out-of-order `INTEGER PRIMARY KEY`
  values. The sparse row directory now buffers out-of-order append entries and
  merges them into sorted order in batches (and at persist/commit) instead of
  shifting the sorted row vector on every insert, so descending-key bulk loads
  keep flat per-chunk throughput.
- Fixed `ORDER BY ... LIMIT` execution complexity: bounded ordered queries now
  keep a max-heap of the top-K rows (O(n log k)) instead of rescanning all K
  buffered rows for every input row, and the generic projection/source-sort
  paths bound their heap before the final K-row sort. Order comparisons borrow
  their values instead of cloning both sides per comparison, and expression
  projections read plain-column ORDER BY keys directly from the source row.
  `ORDER BY <primary key> LIMIT 100` on a 1M-row table is ~40 µs; unindexed
  ordered pages stay near full-scan cost instead of several times slower.
- Added bounded-memory streaming bulk ingestion (`Db::begin_bulk_load` and
  `BulkLoadSession`). Batches are validated and appended as paged table chunks
  without materializing the table, so peak RSS follows `batch_size` rather than
  dataset size. Each batch is a normal WAL transaction; the API documents its
  phase-1 schema restrictions (empty table, no secondary indexes/FKs/checks/
  triggers/generated columns). ADR 0234 covers the design.
- Secondary plain-column B-tree indexes now persist immutable sorted-index
  snapshots (pager-backed directory plus overflow chunks) so a cold point
  lookup reads only the matching chunk instead of rebuilding the whole index
  in memory. Snapshots are validated against the table payload checksum and
  invalidated by DML; `verify-index`/`doctor` validate the stored pages.
  See ADR 0233.
- Query planning now pushes single-table `WHERE` predicates below inner and
  outer joins so selective filters execute as leaf `IndexSeek`s before the
  join, uses indexed nested-loop probes at every hop of multi-table join
  chains (including `INTEGER PRIMARY KEY` row-id probes), and clamps
  multiplicative cardinality estimates to a finite bound instead of
  saturating at `u64::MAX`. `EXPLAIN` also uses live per-table row counts
  instead of the fixed 1,000-row heuristic, and `ANALYZE` continues to
  populate distinct-key index statistics.
- Fixed missing B-tree index usage for expression predicates, partial indexes,
  and compound residual filters. `LOWER(col)` equality/`IN`/prefix `LIKE`
  predicates match expression indexes, basic predicate implication enables
  partial indexes (`col = <non-null>` implies `IS NOT NULL`, equality implies
  `<>`/range predicates), and single-index equality/range predicates keep the
  remaining AND conjuncts as a residual `Filter`. Deferred paged tables read
  only the index's candidate rows from persisted state, so point lookups no
  longer scan the full table.
- Fixed cold persisted-snapshot lookup latency for expression and partial
  B-tree indexes. Legacy version-1 snapshots written from sorted runtime
  containers carry a non-decreasing chunk-directory despite not advertising
  sorted keys; readers now detect that layout, binary-search it in O(log
  chunks), and fall back to the exhaustive scan only when a key is absent. On
  the 92.25M-row MusicBrainz database, first-query `artist WHERE
  LOWER(name) = 'radiohead'` dropped from **1,725 ms to ~4 ms** (warm ~0.6 ms)
  and `release WHERE barcode = '724385522925'` from **215 ms to ~18 ms**
  (warm ~1.9 ms), both under ~32 MB RSS. Multi-chunk directory tests cover the
  sorted heuristic and the unordered fallback.
- Fixed multi-hop `IndexedJoin` latency on large persisted databases.
  The persisted join chain now streams probe candidates directly into the next
  hop instead of materialising every candidate first, so `LIMIT`/`OFFSET`
  short-circuit as soon as enough rows are produced (no blocking operator is
  present). It also reuses bounded per-process caches for decompressed
  paged-table chunk payloads, decoded rows, index point-lookup results, chunk
  directories, and legacy version-1 non-unique key maps. On the 92.25M-row
  MusicBrainz database the 5-table Artist Discography `LIMIT 25` join dropped
  from **86.90 s** to **~0.27 s cold / ~3.7 ms warm at ~36 MB RSS**
  (100-row fan-out: ~0.66 s cold / ~4.7 ms warm).
- Fixed `.ddb` size inflation and quadratic batch cost in CLI `bulk-load`.
  Headerless `--no-header` imports now use the bounded-memory streaming
  `BulkLoadSession` instead of reloading and rewriting the whole table on every
  batch; paged-table chunks are compressed at write time in every append and
  rewrite path; checkpoint compaction reuses the original chunk pointer; and
  the append-only path no longer re-hashes every row of an unchanged table per
  batch. On the MusicBrainz tables, `artist` + `release` + `caa_cover_art`
  loaded with `--batch-size 50000` now occupy **1,096 MB** (down from 2,208 MB
  and below Run 1's 1,660 MB / the 1,825 MB budget) at **~590k / ~329k /
  ~383k rows/s** and bounded RSS. Narrow `release_country` and
  `artist_credit_name` tables are within 8% of `executemany` storage. The first
  post-load `CREATE UNIQUE INDEX` on `artist` completes in ~10.8 s warm
  (~13.2 s cold) with no 240 s checkpoint stall. `sql_bulk_load_storage_tests`
  now also covers tables without `INTEGER PRIMARY KEY` and wide multi-column
  nullable text/int rows.
- Fixed unique-index equality estimates and selective-indexed-join ordering.
  A full-key equality on a `UNIQUE` index now estimates exactly one row
  instead of the generic 10% heuristic, and an `IndexedJoin` swaps sides after
  predicate pushdown when the selective point `IndexSeek` ended up on the inner
  side, so the multi-hop 9-table `v_release_overview` lookup on the 92.25M-row
  MusicBrainz database drives from `IndexSeek(release, idx_release_gid,
  estRows=1)` and probes `idx_release_group_id` instead of scanning all 4.69M
  `release_group` rows. Persisted index point lookups now binary-search the
  chunk directory in O(log chunks), scan tiny unindexed lookup tables in
  memory instead of abandoning the persisted join fast path, and reuse
  verified index-lookup results and decompressed paged-table chunk payloads
  within a bounded per-process cache. The cold 9-table view lookup returns
  `'A Sorta Fairytale'` in ~27 ms first-query and ~7.5 ms warm at ~33 MB RSS.

## [3.0.0] - 2026-12-08

This major release raises supported runtime and package minimums, refreshes
the dependency and validation toolchains, and restores benchmark integrity.
Existing database and WAL formats and the C ABI remain compatible; the major
bump reflects the binding and toolchain requirements.

### Added

- Released the dependency and toolchain modernization waves. Toolchains now
  target Rust 1.100.1 (2024 edition), Node 24.23.0 with npm 12.2.3, .NET SDK
  10.0.404, Java 25 with Gradle 9.9.3, Go 1.27.4, Python 3.15, and Flutter
  3.50.2 / Dart 3.14.2. The web build uses wasm-bindgen CLI 0.2.130.
- Updated Rust dependencies to the latest compatible releases, including
  `pg_query` 18.1.0 (PostgreSQL 18 parser), `rusqlite` 0.43.0,
  `windows-sys` 0.101.0, DuckDB 1.20001.0, `serde_json` 1.0.157, and the
  current patch releases of the remaining workspace crates.
- Updated binding dependencies: Playwright 1.65.2, .NET patch releases
  (Dapper 2.1.100, NodaTime 3.3.7, Microsoft.NET.Test.Sdk 18.12.0, xunit
  4.0.4), current Go modules, refreshed Dart/Flutter lockfiles, and Python
  minimums (SQLAlchemy 2.1.10, pytest 9.2.0, pandas 3.1.2, DuckDB 2.0.1).
- Migrated the Flutter example from `flutter/material.dart` to `material_ui`
  for Flutter 3.50 compatibility while retaining the Flutter 3.47 package
  minimum.
- Added `DbConfig::disable_fast_paths` (and `DDB_DISABLE_FAST_PATHS=1`) to
  force read/query execution through the generic evaluator for differential
  testing, plus a fast-path differential test corpus and public prepared
  aggregate cache counters.
- Published the `decentdb` crate to crates.io with a
  `cargo add decentdb` install path. The unpublished `libpg_query_sys` path
  wrapper was removed in favor of the registry `pg_query` dependency, and the
  CLI, migration, and benchmark crates remain unpublished internals.
- Documented the published Rust crate across the README, installation guide,
  quick start, docs home, and Rust API reference, including pinned
  `cargo add decentdb@3.0.0`, docs.rs links, MSRV, and feature guidance.

### Changed

- Published `docs/user-guide/benchmark-methodology.md` with per-metric SQL,
  dataset sizes, operation counts, cache state, profiles, durability,
  coordination mode, and native-vs-Python reconciliation. Refreshed the README
  chart assets and captions from the post-DDB-4 summary, and added chart
  metadata validation to CI and pre-commit.
- Removed the benchmark-schema-specific executor paths (CRM revenue, MovieDB
  tag/watchlist/top-rated/busiest-people, Showdown window/director queries,
  genre popularity, and the CRM revenue summary insert). Fast paths now
  dispatch only on query shape; a CI guard rejects dataset table/column names
  in production executor sources. Benchmark summaries and charts are
  regenerated from the post-change engine.

- `ORDER BY` now uses PostgreSQL-compatible NULL placement by default:
  ascending order places NULLs last and descending order places them first.
  Add `NULLS FIRST`/`NULLS LAST` to override. This is a query-visible behavior
  change for nullable sort keys; the decision is recorded in ADR 0219.
- Retired the legacy roadmap and WIN design documents. Remaining goals, design
  detail, and acceptance criteria now live on the Hamstik DDB work items; the
  full retired text is attached to those items and indexed in
  `design/HISTORY.md`.
- Documented Hamstik (DDB) as the project ALM, roadmap, and backlog source, with
  links from the README, contributor guide, docs index, and design history.

- Raised minimum versions to Rust 1.99.1, Python 3.12, Node 24.22.0,
  Go 1.27.2, Dart 3.13.5, and Flutter 3.47.7. The Knex integration now requires
  Knex 3.3.0 or newer. Upgrade these runtimes and dependencies before moving
  from DecentDB 2.x to 3.0.
- Refreshed dependencies across Rust, .NET, Python, Go, Node/web, Dart/Flutter,
  Java, benchmarks, documentation, and GitHub Actions to stable releases, using
  LTS Node/.NET/Java toolchains. Migrated HTTP and test APIs and refreshed all
  tracked lockfiles without changing database/WAL formats or the C ABI.
- Added desktop binding validation on Linux x64/arm64, Windows x64, and macOS
  x64/arm64, plus Android/iOS Flutter example builds for pull requests.
- Migrated .NET tests to xUnit v3 and Microsoft.Testing.Platform, and updated
  build, test, benchmark, and documentation commands for the refreshed toolchains.
- Expanded pre-commit validation to independent Rust workspaces, Python automation
  and benchmark tests, standalone .NET projects, JDBC/DBeaver packaging, Java FFM,
  Dart examples, and Flutter. Required checks now fail on missing toolchains;
  explicit exclusions are reported as incomplete validation.

### Fixed

- Moved coordination-sidecar lock bytes outside the header and reader-slot
  payloads. Windows enforces byte-range locks against writes, so the old
  layout could fail shared-WAL coordination writes under concurrent readers.
  The sidecar format version is bumped to 2 and old sidecars are rebuilt.
- `ORDER BY ... NULLS FIRST|LAST` is now honored instead of being silently
  ignored. NULL placement is preserved in view definitions, SQL dumps, window
  functions, aggregate `ORDER BY`, `DISTINCT ON`, and set operations.
- The native aggregate benchmark now uses 10,000 distinct parameter values and
  records prepared-cache hits, misses, and hit rate. The previous published
  aggregate p95 was dominated by prepared scalar aggregate cache hits; runs now
  assert a hit rate at or below 1%.

- Added pre-commit timeouts and child-process cancellation, enforced warning
  failures and locked dependency restores, and rejected dependency files changed
  during validation. Benchmark comparisons are explicitly informational and
  preserve saved baselines unless an update is requested.
- Corrected release version propagation for the migration crate's engine
  dependency, independent fuzz lockfile, and JDBC numeric version metadata.
- Made JDBC structured diagnostics serializable with their SQL exceptions.
- Corrected .NET package dependency metadata while preserving bundled managed
  assemblies, removed obsolete warning suppressions, and resolved compiler,
  analyzer, packaging, and deprecation warnings exposed by the updated tools.
- Built the optional Python native decoder with the active interpreter before
  smoke tests and verified downloaded wasm-bindgen tools against their published
  checksums.
- Initialized the C smoke test's copied numeric value before use and synchronized
  the bootstrap WAL race test on completed injection, fixing memory-safety
  nightly failures. C and Python Valgrind probes now share narrow exceptions for
  known Rust process-lifetime thread and coordination registry allocations while
  continuing to fail on other definite and possible leaks.

> **Compatibility holds:** Entity Framework Core 11 and
> `Microsoft.Data.Sqlite` 11 target `net11.0`, so the bindings remain on the
> latest 10.x releases while the packages target `net10.0`. JDBC/DBeaver
> bytecode remains on Java 17/21 for host compatibility, and the documented
> Python minimum remains 3.12. Go test-only transitive modules pinned by
> upstream remain at their upstream-selected versions. No database/WAL format,
> C ABI, or Java/C# consumer ABI was changed by this refresh.

## [2.18.0] - [2026-10-15]

This minor release adds native Bun ORM support and PostgreSQL-compatible SQL
capabilities.

### Added

- Added a full Go Bun ORM example using the standard PostgreSQL dialect,
  model-generated schema/CRUD, relations, migrations, soft deletes, exact
  decimal reports, and persistence checks.
- Added native DML target aliases, column-context `DEFAULT`, single-integer-PK
  SERIAL/BIGSERIAL declarations, validated JSON/JSONB declarations and casts,
  PostgreSQL hex BYTEA input, and Go Decimal Scanner/Valuer support.
- Added checked DECIMAL/NUMERIC arithmetic and unary negation, including mixed
  integer operands, scale alignment, and rounded division (#67).
- Added `PG_TYPEOF` SQL type-name inspection, including typed NULL casts and
  nullable catalog columns (#65).

### Fixed

- Updated `rustls` to 0.23.46 in the workspace and benchmark lockfiles to
  address RUSTSEC-2026-0346 through RUSTSEC-2026-0349, and updated the benchmark's
  `anyhow` to address RUSTSEC-2026-0190.
- Added workspace and standalone benchmark supply-chain checks to CI and to
  fast and paranoid pre-commit validation. Declared the benchmark's existing
  Apache-2.0 license in its package metadata; install `cargo-deny` to run the
  checks locally.
- Updated .NET benchmark SQLite dependencies to Microsoft.Data.Sqlite 10.0.13,
  removing the vulnerable native SQLite package reported during restore/build.
- Cache-boundedness tests explicitly verify their expected performance warnings
  and close Python connections deterministically.
- Removed native-only bootstrap/coordination code from WASM builds, eliminating
  platform warnings. Replaced the old Callgrind dev dependency with Gungraun
  0.20.0 to remove the future compiler warning and obsolete advisory exceptions.
- Pre-commit checks use the configured environment without login-shell prompt
  initialization and discover installed JDKs with JNI headers.
- Rustdoc builds preserve the engine's API documentation by excluding the CLI
  binary's duplicate documentation target and fixing a malformed benchmark
  path in rustdoc.
- Decimal comparisons distinguish fractional leading zeros, quoted ORM numeric
  literals use exact column context in arithmetic and indexed/prepared filters,
  and decimal SUM/AVG retain exact numeric results. Transient equality keys
  normalize decimal scales for DISTINCT, grouping, and joins.
- Invalid omitted column defaults now propagate errors rather than silently
  becoming NULL.
- `TO_TIMESTAMP` now returns TIMESTAMPTZ, preserves epoch microseconds, and
  rejects non-finite/out-of-range input. CLI and REPL timestamps render readable
  dates rather than raw microseconds.
- Indexed-seek performance tests retain correctness and plan validation under
  coverage/sanitizers while enforcing timing budgets on uninstrumented runs,
  fixing Coverage Nightly run 38355054274.

## [2.17.2] - [2026-09-07]

### Fixed

- Fixed `CAST(... AS TEXT)` conversion for `DECIMAL`, `UUID`, and `TIMESTAMP`
  values. Timestamp text conversion now preserves nonzero fractional seconds
  through microsecond precision across casts, `CONCAT`, `CONCAT_WS`,
  `STRING_AGG`, and `GROUP_CONCAT`, while retaining the ownership-preserving
  path for values that are already text (#62).

## [2.17.1] - [2026-08-06]

### Added

- Added a `fuzz/` cargo-fuzz crate with coverage-guided libFuzzer targets
  (`wal_recovery`, `record_decode`) that assert WAL recovery and record
  decoding never panic on malformed input, plus a `fuzz-internals` engine
  feature exposing doc-hidden decode shims, and a `coverage-guided-fuzz`
  matrix job in the memory-safety nightly workflow running each target for
  ten minutes with crash-artifact upload.
- Added the four grouped-commit fault-injection harness scenarios from
  `tests/harness/grouped_commit_fault_injection_plan.md`
  (`grouped_commit_all_commit`, `grouped_commit_fail_during_second_commit`,
  `grouped_commit_fail_sync_before_flush`, `grouped_commit_crash_after_sync`)
  to the pre-commit suite (stage 5) and the release validation workflow.
- Added a `coverage-nightly` workflow that runs `cargo llvm-cov nextest` and
  uploads `lcov.info`, an `msrv` CI job that checks the workspace on the newly
  pinned Rust 1.88 MSRV (`rust-version` in the workspace manifest), and a
  `supply-chain` CI job running `cargo deny check` with a new `deny.toml`
  (advisories, licenses, bans, sources).
- Added a Web binding browser smoke (WASM build + Playwright OPFS suite) to
  the release validation workflow so browser regressions block releases.
- Added a verified cross-binding feature coverage matrix to
  `bindings/README.md` documenting which bindings expose the write queue,
  watch/change streams, branch/snapshot workflows, and extension lifecycle
  APIs.

### Changed

- Split the two largest engine files into thematic submodules with no
  behavior change: `exec/mod.rs` (49,649 -> 14,036 lines) into
  `bench_queries`, `codec`, `deferred`, `evaluate`, `grouped`, `indexes`,
  `joins`, `manifest`, `paged_tables`, `runtime_eval`, `runtime_keys`,
  `simple_queries`, and `table_data`; and `db.rs` (17,181 -> 10,483 lines)
  into `db/sync_ops`, `db/prepared_fast_paths`, `db/pragmas`, `db/branch_ops`,
  and `db/reactive_ops`. rust-baseline medium-scale timings before/after the
  split are within noise.
- Aligned `@decentdb/web` (`bindings/web`) to the workspace release version
  and taught `scripts/bump_version.sh` to keep the web package and lockfile
  versions in sync on future bumps.
- Updated `Cargo.lock` to clear RUSTSEC advisories flagged by the new
  supply-chain job: `rustls-webpki` 0.103.10 -> 0.103.13 (RUSTSEC-2026-0104),
  `anyhow` 1.0.102 -> 1.0.104 (RUSTSEC-2026-0190), `crossbeam-epoch`
  0.9.18 -> 0.9.20 (RUSTSEC-2026-0204), and `rand` 0.8.5 -> 0.8.7 /
  0.9.2 -> 0.9.5 (RUSTSEC-2026-0097). Two dev-only `iai-callgrind`
  transitive advisories (unmaintained `bincode`, `proc-macro-error2`) are
  documented exceptions in `deny.toml`.
- Renumbered the duplicate ADRs `0027-bulk-load-api-specification`,
  `0035-sql-parser-libpg-query`, and `0036-integer-primary-key` to 0212,
  0213, and 0214, updated all inbound references (including two pre-existing
  broken link variants), and added `bindings/web`, `tests/bindings/c`, and
  `tests/bindings/web` to the `AGENTS.md` and `bindings/README.md` inventory
  docs.

### Fixed

- Fixed a memory-exhaustion vulnerability in row decoding found by the new
  `record_decode` fuzz target: `Row::decode` sized its values vector from an
  untrusted varint field count, so a 4-byte malformed input could force a
  multi-gigabyte allocation (OOM). The decoder now rejects field counts that
  exceed what the remaining input bytes can physically contain, and a
  regression test covers the crafted input.

### Removed

- Stopped tracking the generated `bindings/python/decentdb.egg-info/`
  packaging artifacts in git and added `*.egg-info/` to `.gitignore`.

## [2.17.0] - [2026-08-02]

### Added

- Added ADRs 0202 through 0211 covering the current WAL integrity contract,
  dense runtime integer indexes, bounded WAL commit preparation, compact paged
  row directories, on-disk full-page WAL publication, inline runtime encoded
  keys, cross-process reader admission gating, and checkpoint-tail async
  durability barriers, bounded pipelined checkpoint copyback, and the
  capability-gated fresh-create bootstrap sync overlap with atomic fresh-WAL
  acquisition and post-barrier orphan-WAL recovery.
- Added a `wal-fuzz` job to the memory-safety nightly workflow so the 90-case
  WAL corruption matrix (6 corruption strategies x 5 row counts x 3 variants)
  runs in CI instead of only manually; a local release run completes in ~2
  seconds.
- Added `scripts/check_vendored_headers.py` and a `Vendored Header Drift Check`
  step in the CI lint job that fail when the Go/Dart vendored `decentdb.h`
  copies drift from the canonical `include/decentdb.h`.
- Added a frozen rust-baseline history manifest, strict aggregation gate, and
  provenance-capture helper for repeatable default-profile DecentDB record
  evaluation. The gate validates the canonical 13-step workload, empty optional
  benchmark features, checkpoint durability marker, fixed seed/query counts,
  storage-size equality, trial layout, binary/source/platform evidence, and
  candidate/history disjointness.

### Changed

- Converted 39 poisoned-lock `.expect(...)` panics across the WAL writer,
  checkpoint, async-commit, background-checkpoint, shared-registry, and
  snapshot-reader paths into typed `DbError::internal` propagation, and mapped
  WAL flusher / checkpoint worker thread-spawn failures to `DbError::io`, so
  lock poisoning or thread-spawn failure surfaces as a typed error instead of
  panicking the host process (including across the C FFI). Success-path
  behavior, lock ordering, and public signatures are unchanged; Drop impls and
  other non-`Result` contexts intentionally keep their documented invariant
  panics.
- Refreshed the stale vendored C ABI headers in `bindings/go` and
  `bindings/dart` so they match `include/decentdb.h` again, restoring
  declarations for the plan-cache, runtime-tracing, and Lua extension JSON
  entry points added after ABI 7.
- Reworked the rust-baseline runner so the default build is DecentDB-only.
  SQLite, DuckDB, report generation, plan-cache, latency, concurrency, write,
  and cold/recovery suites are now opt-in Cargo features and are reported in
  `compiled_optional_features` instead of being linked into canonical
  DecentDB RSS evidence.
- Made historical rust-baseline HTML reports manifest-driven when a frozen
  `history-manifest.json` is present. Report generation now verifies every
  manifested SHA-256 and ignores adjacent provisional JSON files; ad-hoc
  directories without a manifest retain ambient result discovery.
- Reduced large durable seed memory and CPU costs by compacting sequential
  `INTEGER PRIMARY KEY` runtime indexes into dense identity ranges, storing
  contiguous paged-row directories as compact locator vectors, reusing prepared
  insert candidate and row-encoding scratch buffers, and reusing aggregate
  overflow scratch.
- Bounded WAL commit preparation by streaming page frames through 4 MiB groups,
  using transaction-wide duplicate-page tracking, folding the Commit marker
  into the final publication batch, and publishing reader-free self-contained
  full Page frames as on-disk WAL versions when snapshot history does not need
  resident payloads. Encoded-frame scratch now retains at most 256 KiB while
  idle, releasing larger bulk-commit allocations after their bytes are written
  or preparation fails without changing durability or publication ordering.
- Reduced runtime encoded-index allocation by storing short sortable encoded
  keys inline, borrowing single-column source/probe values during encoding, and
  using singleton-aware non-unique encoded postings plus conservative
  compaction-skip tracking.
- Reduced checkpoint and cold-read overhead by sorting copyback pages,
  coalescing contiguous positional writes into 8 MiB batches, skipping
  immediately-discarded page-cache refresh work, caching the pager's on-disk
  page count, decoding known-length on-disk WAL frames with one positional
  read, and retaining post-checkpoint heap release for small as well as large
  copybacks so later queries do not inherit allocator RSS. WAL commit,
  async-flush, external-tail, and checkpoint-truncate barriers now use the VFS
  `sync_data` contract, which durably covers WAL bytes and file-length changes
  without forcing recovery-irrelevant inode metadata.
- Made `release_freed_memory_after_checkpoint = false` the global opt-out for
  proactive heap release; configured checkpoints remain eligible, while
  row-source, runtime-compaction, and WAL-demotion releases are thresholded.
- Overlapped WAL page materialization with the preceding 8 MiB database
  copyback write for large contiguous checkpoints using one per-call worker and
  two reusable bounded buffers, then reused that worker for the final WAL sync
  while local index cleanup and allocator trimming proceed. Small or sparse
  checkpoints remain sequential, worker-spawn failure falls back before
  copyback, and every worker error or panic is joined and reconciled before
  publication or return.
- Improved query and startup hot paths used by the rust-baseline workload,
  including readerless observed-current count and by-id reads, grouped Top-N
  aggregate handling, schema-batch splitting reuse, transaction classification
  shortcuts, fresh-create runtime initialization, stale-WAL schema-cookie
  recovery, and disabled runtime-tracing buffers that avoid unnecessary map and
  ring-buffer allocation.
- Overlapped the native fresh-database `sync_data` barrier with construction of
  the known-empty pager, coordination/WAL state, runtime, and `Db`. The private
  VFS capability is opt-in and reservation-based; create still joins and
  requires durability before returning, uses exact inline fallback for custom,
  memory, browser, orphan-WAL, active-failpoint, and worker-spawn-failure paths,
  and avoids all other main-file access during the overlap.

### Fixed

- Closed a checkpoint durability gap: `wal::checkpoint()` copied committed
  pages into the main database file and then truncated the WAL without ever
  syncing the main file, so a power loss or kernel panic after the
  post-truncation WAL fsync could lose acknowledged commits (PRD pillar #1).
  Checkpoint now syncs the database file (data + size, via
  `PagerHandle::sync_data`) after copyback and before WAL truncation, per the
  ADR 0004 durability invariant. The built-in VFS implementations guarantee
  that this barrier persists both contents and file length: Linux uses
  `fdatasync`, macOS uses `F_FULLFSYNC`, Windows uses `FlushFileBuffers`, and
  OPFS uses its synchronous access-handle flush. See the implementation notes
  added to ADR 0004.
- Made reader-free destructive checkpoints safe under `WalSyncMode::AsyncCommit`
  by forcing any dirty stable WAL tail durable before main-database copyback,
  synchronizing foreground and background WAL flushers, rebasing async
  dirty/durable watermarks after logical WAL reset, and conservatively syncing
  externally recovered coordinated WAL tails whose publishing process
  durability mode is unknown.
- Closed the cross-process reader-registration/checkpoint race by adding a
  shared-reader/exclusive-checkpoint admission gate on coordination sidecar
  byte 3, sharing same-process coordination file descriptors and local arbiters
  by canonical database path, preserving independent busy-timeout budgets for
  local lock waiters, and making stale-slot probes reserve same-process slots
  before lock probing and clearing.
- Preserved local WAL state after late checkpoint cleanup failures by clearing
  the in-memory WAL index after logical reset even when sidecar cleanup reports
  an error, while still returning the late error to the caller.
- Fixed WAL delta-base lookup with a bounded hot set so a latest version
  spilled into the sidecar is promoted before main-database fallback. Rewrites
  of spilled pages now retain on-disk-WAL provenance and emit self-contained
  frames, preventing recovery from applying a stale-main delta to a newer WAL
  image.
- Made WAL-index sidecar cleanup generation-safe across checkpoint reset.
  Sidecar records become unreadable before any fallible physical clear, the
  first post-failure spill must establish a fresh empty generation, and reopen
  clears before recovery. Partial clear failures can no longer leave stale WAL
  offsets available after the low-offset WAL tail is reused.
- Made WAL-index sidecar record updates failure-atomic by publishing `EMPTY`,
  replacing metadata, then publishing `PRESENT`; promotion/spill failures keep
  or restore the authoritative in-memory version. Sidecar work needed by a
  commit now precedes logical WAL-header publication, while post-publication
  spill and auto-checkpoint failures remain retryable maintenance instead of
  reporting an already-committed transaction as failed. Process-coordinated
  databases conservatively use the in-memory WAL index until the sidecar has a
  shared generation and locking protocol.
- Fixed stale-WAL recovery after a fresh main-database recreation so the runtime
  schema cookie is derived from the recovered storage snapshot rather than from
  the fresh header's zero cookie before later DML or DDL.
- Fixed two clippy errors on stable rustc 1.97 (`question_mark` in
  `db/query_api.rs`, `for_kv_map` in `exec/mod.rs`) so
  `cargo clippy --all-targets --all-features -- -D warnings` is green again.

### Validation

- Added targeted tests for dense and sparse runtime index behavior, compact
  paged-row directories, deferred locator caches, runtime encoded-key and
  posting transitions, bounded WAL preparation, on-disk WAL page publication,
  checkpoint copyback and failure ordering, async checkpoint-tail barriers,
  cross-process admission and stale-slot races, startup schema-cookie recovery,
  benchmark report provenance fields, canonical runner feature gates, history
  manifest validation, checksum-verified HTML report selection, and final-gate
  provenance validation.
- Added deterministic checkpoint-pipeline overlap, database-write failure,
  outstanding-materialization failure, spawn fallback, encrypted copyback,
  final-sync error/panic reconciliation, same-handle retry, and WAL-reopen
  recovery tests.
- Final rust-baseline record status and full repository quality-check results
  are intentionally not claimed here until the final 9x4 record gate and full
  validation suite have completed.

## [2.16.1] - [2026-07-01]

### Changed

- Accelerated CRM benchmark revenue aggregation by adding strict engine fast
  paths for the raw joined revenue aggregate and revenue-summary
  `INSERT ... SELECT` workload shapes, using covering invoice revenue payloads
  and dense company-id accumulation to avoid generic join/group execution.
- Updated the .NET CRM comparison benchmark to use a DecentDB covering
  `invoices(company_id) INCLUDE (total)` index for revenue aggregation and to
  measure summary-build work separately from explicit WAL checkpoint
  maintenance.

### Fixed

- Fixed benchmark-shaped invoice update planning so the DecentDB CRM workload
  no longer pays for an unnecessary `(paid, total)` index during the paid
  invoice update scenario.
- Improved DML range matching with bounded compound B-tree scans and
  single-column range index support for predicate-driven updates.

## [2.16.0] - [2026-07-01]

### Added

- Added BOOLEAN support to the C ABI typed batch signature, including the
  documented ADR 0201 compatibility decision and refreshed public C headers for
  downstream bindings.
- Added .NET ADO.NET batch/prepared-statement performance coverage, including
  typed batch tests, ADO.NET microbenchmarks, CRM comparison benchmarks,
  benchmark matrix scripts, and a GitHub workflow for CRM benchmark runs.
- Added the `design/2026-06-30_PERF_PLAN.md` implementation plan covering the
  completed binding and DML performance work.

### Changed

- Improved .NET ADO.NET command, connection, and data-reader hot paths with
  prepared-statement reuse, typed batch execution, cached result metadata, and
  expanded API documentation.
- Optimized DML execution for boolean updates and benchmark-shaped prepared
  write paths while preserving index maintenance and transaction semantics.
- Expanded CRM and benchmark documentation with allocation telemetry, matrix
  comparison output, and updated benchmark result artifacts.

### Fixed

- Fixed prepared B-tree index handling to resolve index column names with normal
  SQL identifier case-insensitivity, matching SQLite-compatible quoted-column
  behavior in .NET tests.
- Fixed paged-row append persistence so modified chunk payloads invalidate stale
  persisted chunk metadata before locator caches and persistent primary-key
  locators are rebuilt.
- Fixed deferred filtered `COUNT(*)` execution so filtered counts fall back to
  predicate-aware evaluation instead of returning total persisted row counts.

## [2.15.0] - [2026-06-29]

### Added

- Added named database profile configuration across the C ABI and .NET
  connection-string surfaces, including profile documentation for C/C++,
  .NET, and general configuration users.
- Added UUID handling for prepared statements, runtime indexes, and Python
  result decoding paths, with API coverage and SQL regression tests.
- Added `scripts/benchmark_runner.py`, expanded complex/movie workload
  benchmark coverage, and checked in the latest rust-baseline benchmark
  result artifacts.
- Added ADR 0200 and format-14 resident table delete tombstones, including the
  v13-to-v14 migration parser path and DELETE_BATCH design documentation.
- Added a `DecentDB vs Turso Database` user-guide comparison that distinguishes
  Turso Database, libSQL, and Turso Cloud while positioning DecentDB's local
  durability, branch, sync, policy, and SQL tradeoffs.
- Added detailed `DecentDB vs libSQL`, `DecentDB vs PGlite`,
  `DecentDB vs H2`, `DecentDB vs LiteDB`, and `DecentDB vs Firebird Embedded`
  comparison guides, and expanded the comparison overview/navigation so users
  can evaluate DecentDB against more embedded database alternatives.

### Changed

- Improved SQL execution fast paths for residual predicates, filtered
  projections, indexed range/order queries, grouped and distinct aggregates,
  left-join aggregate lookups, and set-operation workloads.
- Enhanced full-text search scoring, ranking, document deletion handling, and
  movie-query coverage.
- Aligned WAL sync benchmarking behavior with SQLite semantics and documented
  the benchmark-driven performance work in the design notes.
- Accelerated resident-storage cascade deletes with logical `TableData`
  tombstones, tombstone-aware runtime index overlays, sparse resident overflow
  patching, and CRC32C byte-patch updates. The MovieDB scratch cascade-delete
  metric now beats SQLite in the benchmark runner.
- Accelerated Showdown bulk deletes on resident tables by avoiding redundant
  SQL parser work, deleting runtime index entries by row id, applying logical
  full-text/trigram delete overlays, and patching resident overflow payloads
  in place.
- Removed the DecentDB native-defaults Showdown run from
  `scripts/benchmark_runner.py` comparison profiles so SQLite gap rankings
  compare like-for-like benchmark configurations.
- Made the Showdown search-index benchmark compare full-text index setup
  against SQLite FTS5 setup by removing the DecentDB-only trigram build from
  that timed step and enabling matching SQLite FTS prefix indexes.
- Accelerated runtime full-text/trigram search index builds with bulk full-text
  construction, lower-allocation ASCII token handling, vector-backed full-text
  postings, and flatter trigram postings.
- Accelerated Showdown read-query metrics by routing top-level BM25 full-text
  `ORDER BY ... LIMIT` queries through the existing top-k full-text fast path
  and adding strict fast paths for simple `RANK`/`DENSE_RANK`, `ROW_NUMBER`/
  `LAG`, and rolling `AVG` window query shapes.
- Improved Showdown DML/query hot paths with arithmetic `UPDATE ... RETURNING`
  fast paths, cheaper row-id range matching, incremental runtime B-tree row-id
  moves, resident in-transaction update/revert dirty-state cleanup, no-op
  row-id UPSERT checks, paged-manifest chunk metadata reuse, a strict
  integer-series recursive CTE fast path, and a direct literal substring
  `LIKE` projection path.
- Archived the completed metric-improvement tracker and folded the remaining
  diagnostic rust-baseline view/fixed-overhead gaps into
  `design/HISTORY.md`.
- Reprioritized `design/HISTORY.md` around the next adoption-critical
  backlog: core read/query performance, cross-binding cursor parity,
  Postgres-backed local-first sync, migration workflow, Doctor/advisors, JSONB,
  hybrid search, and packaging/ORM adoption work.
- Improved deferred SQL view execution for paged row storage by caching parsed
  view queries, pruning decoded base-table columns for view filter/LIMIT paths,
  streaming indexed view joins without materializing intermediate row vectors,
  trimming proven join columns from projected deferred rows, lowering the
  small-scale deferred-view LIMIT fast-path threshold, bounding grouped Top-N
  postprocessing, exposing expanded-view pushdown metadata in `EXPLAIN`, and
  reducing inactive faulty-VFS wrapper overhead.
- Trimmed row-id alias join keys from deferred SQL view projected reads so a
  three-table inner-join view chain no longer decodes the join key column when
  it equals the previous row's stored row id. The linear and generic deferred
  view walkers now synthesize the join key from the row id directly, shrinking
  per-table projections for `v_artist_songs`-style view shapes. This is a
  general optimization, not a schema or view-name specific shortcut.
- Fixed a planner index-detection gap where explicit `JOIN ... ON` syntax never
  recognized usable join indexes, so cost-based `IndexedJoin` is now selected
  for explicit inner equi-joins when a useful B-tree index exists (previously
  such joins always fell back to `HashJoin`). `EXPLAIN` now surfaces the chosen
  `IndexedJoin` operator with estimates for these shapes.
- Added planner `EXPLAIN` regression tests for indexed-join selection,
  hash-join selection without a useful index, and estimated rows/cost surfacing.
- Completed the WIN01 read/query performance closeout: public
  `embedded_compare` guardrails now pass for balanced, low-memory, and tuned
  durable DecentDB profiles; rust-baseline full/huge peak RSS drops by more
  than 25%; and the full/huge view-query gates exceed 2x improvement without
  weakening WAL sync or durability semantics.
- Accelerated the public prepared-insert and read hot paths with
  transaction-local next-row-id caching, fewer redundant catalog writes,
  append-only unique-index tombstone-cleanup avoidance, resident prepared
  point/range reads, direct projected row-id/range result construction, and
  narrow `SmallVec` query rows.
- Updated the Future Wins roadmap so WIN01 is recorded as delivered context
  instead of active backlog, leaving cross-binding cursor/row-view parity as
  the next top-priority performance-adjacent roadmap item.


### Fixed

- Prevented paged-row snapshot reads from mixing cached main-db pages with
  WAL-pinned snapshots under rapid same-process open/close churn, and made
  open-time paged-storage backfill abandon stale writes when another writer
  advances the WAL first.
- Preserved non-updated wide-row columns during arithmetic updates.
- Improved checkpoint and runtime-index refresh behavior used by prepared
  statements and benchmark-heavy read paths.
- Simplified resident read checks by removing stale `SingleProcessUnsafe`
  gating from the relevant read-path logic.
- Kept tombstone-aware runtime indexes from returning stale rows after
  delete/update/reinsert sequences while preserving resident checkpoint and
  compaction fallbacks.

## [2.14.0] - [2026-06-19]

### Added

- Added Go direct binding branch helpers backed by existing C ABI functions:
  `CreateBranch`, `ListBranches`, `DeleteBranch`, `ExecuteOnBranch`, and
  `QueryOnBranchInt64`, with package tests and README examples.
- Added a binding compatibility matrix covering Rust, C ABI, Python, Go, Java,
  Node.js, Dart, .NET, and Web/WASM support status across core embedding
  capabilities.
- Added targeted WAL/VFS, extension trust, local security, TDE, error taxonomy,
  record/value, B+Tree, SQL robustness, and spatial/EWKB tests from the
  implementation review.
- Documented browser/WASM row ownership and added browser smoke coverage proving
  prepared-statement rows remain usable after advancing and closing the
  statement.

### Changed

- Split large executor and database helper code into smaller internal Rust
  modules without changing public API, SQL behavior, C ABI behavior, or on-disk
  formats.
- Moved large `db.rs` and `exec/mod.rs` in-file test modules into sibling test
  modules for easier navigation.
- Optimized aggregate read paths used by issue-tracker style reporting
  workloads. Simple `GROUP BY <column>, COUNT(*)` queries can now answer from
  fresh single-column B-tree index cardinalities, including deferred paged-table
  snapshots without a resident row source, and status-report `LEFT JOIN`
  aggregates can use the child join index instead of scanning the full child
  table.

### Fixed

- Kept deferred read execution paths pinned to one WAL snapshot through final
  statement execution. This prevents concurrent writer/checkpoint activity from
  mixing runtime metadata with pages from a different snapshot, which could
  surface as intermittent overflow payload length mismatch errors under
  writer/reader stress.
- Preserved hot same-handle paged-table runtime metadata across explicit WAL
  checkpoint folds while still reloading after background or cross-connection
  post-checkpoint WAL commits. Bulk-load-then-read workloads now keep deferred
  row-count metadata and locator/index caches available after
  `checkpoint_wal()`, restoring rust-baseline count, grouped-join, and
  view-query performance.
- Replaced selected production panic-like executor paths with typed SQL/internal
  errors or explicit invariants, with regression tests for those error paths.

## [2.13.1] - [2026-06-15]

### Fixed

- Prevented an overflow payload length mismatch during concurrent connection
  churn. `runtime_table_row_count` previously created a new snapshot reader via
  `PagerReadStore::new`, which could observe a different WAL snapshot than the
  outer `SELECT COUNT(*)` operation. When the writer committed new overflow
  pages between the two snapshot acquisitions, the overflow chain walk decoded a
  payload length that diverged from the `OverflowPointer.logical_len` stored in
  the catalog snapshot. `PagerReadStore` now accepts an explicit snapshot LSN
  so that the overflow chain, catalog pointer, and external reader guard all
  observe the same consistent snapshot.
- Kept deferred-table database open lazy while avoiding repeated secondary
  index rebuilds across short-lived connections in the same process. The first
  query for a specific deferred B-tree index may hydrate that one runtime
  index, then a bounded process cache reuses the runtime index and paged row
  locator cache for subsequent handles with the same persisted table snapshot.
  This fixes Melodee's checkpointed MusicBrainz DDB-002/DDB-003 timeout
  pattern without moving all multi-million-row index rebuild work into every
  `Db::open`.

## [2.13.0] - [2026-06-15]

### Added

- Added the default-on connection-local plan cache (ADR 0190-0194). It reuses
  parsed parameterized statements and prepared-plan bundles across calls within
  a `Db` handle, keyed by `(sql_text, parameter_shape,
  persistent_schema_cookie, temp_schema_cookie, policy_mask_generation)`.
  Diagnostics are exposed through `sys.plan_cache`,
  `sys.plan_cache_summary`, `sys.doctor_findings`, `PRAGMA flush_plan_cache`,
  C ABI `ddb_plan_cache_summary` / `ddb_plan_cache_flush`, and
  `decentdb plan-cache stats|list|reset`. C ABI open options
  `plan_cache_enabled` and `plan_cache_max_bytes` are additive and do not bump
  the C ABI version.
- Added `cargo bench -p decentdb --bench plan_cache` and
  `benchmarks/rust-baseline --plan-cache-benchmark` guardrail benchmarks.
  Local validation showed repeated point-lookup preparation at 643K ops/s with
  the cache enabled vs 188K ops/s disabled, one-shot query throughput within
  the guardrail at 435 ops/s enabled vs 442 ops/s disabled, and warm churn
  preparation at 100K ops/s enabled vs 43K ops/s disabled.
- Added cost and cardinality estimates to rendered physical plans, including
  explicit `HashJoin`, `IndexedJoin`, `StreamingAggregate`, `ViewScan`, and
  `ExpandedView` plan nodes for planner diagnostics. `EXPLAIN` now surfaces
  estimated rows and relative cost for planned read operators, and the EXPLAIN
  planner can use persisted `ANALYZE` statistics to compare table scans, row-id
  lookups, index seeks, and simple inner-join alternatives.

### Changed

- Improved prepared read hot paths for row-id, row-id range, and simple row-id
  join projections by reusing bounded resident paged row sources when the
  runtime snapshot is current. This avoids repeated deferred-table row-source
  reloads for medium-sized prepared lookup workloads while preserving the
  existing deferred-table memory cap and re-defer behavior.
- Reduced unnecessary row materialization in simple projection paths by reading
  projected values directly for row-id lookups and by applying unordered
  `LIMIT/OFFSET` while scanning simple table and filtered projection fast paths.
- Switched the in-process reader registry from a hash map to reusable reader
  slots so repeated reader registration avoids avoidable hot-path overhead.
- Regenerated the native benchmark summary and README benchmark chart assets
  from the latest `embedded_compare` run.

### Fixed

- Protected one-shot literal SQL from plan-cache churn by bypassing the
  generalized parsed cache for zero-parameter execution and using second-use
  admission for parameterized parsed statements.
- Eagerly hydrate all B-tree indexes for deferred tables
  on database open when `defer_table_materialization` is enabled. Previously,
  each secondary index was lazily hydrated on first query, causing multi-second
  delays (12+ seconds for 1M row tables) on the first query for each index.
  Now all indexes are loaded during open, ensuring sub-millisecond query
  performance from the first execution. This trades slightly slower database
  open time for consistently fast query performance, which is critical for
  request-path workloads like Melodee's MusicBrainz lookups.

## [2.12.0] - [2026-06-13]

### Added

- Added a deferred-table fast path for simple `ORDER BY <INT64 primary key>
  LIMIT/OFFSET` projections. DecentDB now plans these as ordered row-id scans,
  lazily backfills only the target table's persistent primary-key locator when
  needed, refreshes the read snapshot after that metadata backfill, and uses the
  persisted locator instead of falling through to full paged-table scans.

### Changed

- Kept persistent primary-key locator indexes opt-in behind
  `DbConfig::persistent_pk_index` so the default rust-baseline write path
  preserves its low-write-amplification profile while large deferred lookup
  workloads can still enable durable locators explicitly.

### Fixed

- Corrected deferred paged-table projections that order by an `INT64` primary
  key column that is not part of the projection, including mixed update-and-append
  transactions where the updated row is stored in an overlay chunk.
- Kept cold secondary btree equality lookups on deferred paged tables from
  materializing the table by lazily hydrating only the required runtime index
  and then preserving deferred row storage.
- Improved B+Tree corruption diagnostics by including the page id when page
  decoding fails during read traversal.
- Hardened the sync relay websocket checkpoint test with socket timeouts so
  failed handshakes cannot hang the test process, and preserved frame bytes
  already buffered while reading the HTTP upgrade headers.
- Kept memory-safety nightly useful under AddressSanitizer by preserving the
  indexed checkpointed-table correctness and plan-shape checks while reserving
  strict wall-clock performance assertions for non-sanitized runs.
- Bounded the release workflow validation job and workspace-check step so a
  hung test reports a targeted timeout instead of consuming the full six-hour
  GitHub Actions job window.

## [2.11.0] - [2026-06-12]

### Fixed

- Removed the 250,000-row limit on the paged row locator cache that caused
  indexed equality lookups on large checkpointed tables to degrade to
  O(manifest_size) per-row linear scans. The cache is now built for all
  tables with btree indexes or row_id alias columns, regardless of row count.
  This fixes multi-second indexed lookups observed on tables with millions of
  rows (Melodee DDB-002/DDB-003).
- Refreshed reader and prepared-statement checkpoint handling so same-handle
  and FFI callers continue to read and commit correctly after WAL checkpoint
  truncation.
- Hardened faulty-VFS write handling used by WAL recovery tests so injected
  partial-write failures preserve the expected file state.
- Kept the Miri smoke binary compatible with default Miri isolation by using a
  deterministic runtime-tracing timestamp under `cfg(miri)`.

### Added

- Added executor support for bounded indexed range seeks with optional limits,
  expanding the fast path beyond exact equality probes.
- Added regression tests for indexed seek performance on checkpointed/paged
  tables with 300K+ rows, verifying bounded lookup time after checkpoint and
  reopen.
- Added the now-archived `design/_archive/METRIC_IMPROVEMENTS_PLAN.md` to track
  DecentDB's benchmark standing against SQLite and the priority order for
  closing or exceeding each public-facing metric.
- Added `benchmarks/rust-baseline --benchmark`, which runs `smoke`, `medium`,
  `full`, and `huge` scales in order for the selected engine/profile and then
  generates the HTML report.

### Changed

- Optimized Rust query result and row projection paths by sharing column
  metadata with `Arc` and improving fast projection decoding for point-lookups.
- Updated the rust-baseline benchmark to measure reads from a checkpointed
  post-seed state for both engines: DecentDB uses `Db::checkpoint_wal()` and
  SQLite uses `PRAGMA wal_checkpoint(TRUNCATE)`. The new
  `checkpoint_after_seed` step records duration plus WAL/database bytes before
  and after checkpointing.

## [2.10.0] - [2026-06-10]

### Fixed

- Kept simple indexed equality projections on the native fast path when they
  include provider-generated `ORDER BY`, `LIMIT`, or `OFFSET` clauses. This
  covers EF Core shapes such as `Where(...).OrderBy(...).Take(...)` for
  indexed string lookups.

### Added

- Added .NET ADO.NET `DecentDBMaintenance.RebuildIndexAsync(...)` and
  `RebuildIndexesAsync(...)` helpers so applications can rebuild runtime index
  structures through the binding without invoking the CLI.
- Added native and .NET regression coverage for Melodee-style ordered indexed
  string equality lookups.
- Runtime tracing subsystem (`RuntimeTraceState`, `RuntimeTracingConfig`) with
  open-time configuration via `DbConfig::tracing`. Disabled by default; the
  disabled path adds no allocation, no SQL normalization, and no extra locks.
- Slow query tracing: per-statement fingerprinting, redaction, bounded ring
  buffer (`sys.slow_queries`), and `SqlTextMode::None` (default) vs `Full`.
- Lock-wait tracing: records `sql_write_lock` waits and process-coordination
  lock waits (`sys.lock_waits`).
- Index-usage aggregates: read/write counters per index (`sys.index_usage`).
- Advisor engine (`AdvisorEngine`) with four advisor categories:
  `Query`, `Index`, `Contention`, `Storage`. Produces findings with severity,
  confidence, evidence, and optional safe fix plans.
- Doctor integration: `sys.doctor_findings` merges static `sync_operational_doctor_report`
  findings with runtime advisor findings; `sys.fix_plan` exposes safe-to-apply plans.
- C ABI: `ddb_runtime_tracing_snapshot` and `ddb_runtime_tracing_reset` for all
  trace views.
- CLI: new `decentdb tracing --view <view>` command supporting JSON/Table/Markdown
  output and `--reset` option.
- Integration tests covering disabled-by-default, slow query capture, redaction,
  full-mode SQL text, sessions view, lock-wait capture, and empty-buffer reset.


## [2.9.0] - [2026-06-09]

### Fixed

- Fixed Memory Safety Nightly Valgrind failures by releasing retained capacity
  from the process-local WAL reader-slot registry after the final local reader
  slot is removed.

### Added

- Added .NET ADO.NET maintenance helpers for WAL status snapshots,
  binding-native checkpoints, compact save-as copies, and in-process vacuum without
  requiring an external executable.
- Added a .NET ADO.NET `ExplainQuery` helper for `EXPLAIN` and
  `EXPLAIN ANALYZE` diagnostics.
- Added .NET EF Core regression coverage for exact equality on large indexed
  string columns modeled after Melodee's MusicBrainz lookup workload.

### Changed

- Improved .NET ADO.NET open failures for unsupported database format versions
  with guidance to use a compatible engine, run `decentdb-migrate` when
  available, or rebuild/export with the current engine.

## [2.8.0] - [2026-05-28]

### Added

- Added local data security v1: transparent data encryption for database, WAL,
  and sync-journal files via `DbConfig::encryption` and C ABI open options;
  durable `CREATE/ALTER/DROP POLICY`; durable `CREATE/ALTER/DROP MASK`;
  connection-local audit context through Rust, SQL, and C ABI APIs; audit
  context SQL functions; `sys_audit_context`; and security DDL audit events.
- Added ADR 0174 documenting the TDE, policy, masking, audit-context, C ABI, and
  follow-up security boundaries.
- Added native full-text search with `USING fulltext` indexes, persisted
  analyzer options, `fulltext_match`, `bm25` ranking, phrase and prefix queries,
  write-path maintenance, `ALTER INDEX ... VERIFY`, `ALTER INDEX ... REBUILD`,
  tooling metadata, and SQL/user documentation.
- Added Python, Dart, and .NET binding showcase tests for native full-text
  search, parameterized `fulltext_match` queries, prefix search, and `bm25`
  ranking through each binding's public API.
- Added cross-process WAL coordination for local on-disk databases: VFS
  byte-range locks on native platforms, a rebuildable `.coord` sidecar with
  database identity checks, cross-process writer/checkpoint serialization,
  reader-slot WAL retention, external WAL refresh, stale-slot cleanup, and
  `sys.process_coordination`, `sys.process_readers`, and
  `sys.process_lock_metrics` diagnostics.
- Added Rust, C ABI open-option, Python, Dart, and .NET surfaces for
  `process_coordination=auto|required|single_process_unsafe` and
  `process_coordination_timeout_ms`, plus binding smoke coverage for the new
  diagnostics.
- Added `@decentdb/web` browser parity hardening: `browser-app-v2` SQL profile
  metadata, stable browser SQL error codes, protocol/capability metadata,
  transaction/savepoint helpers, prepared statement reset/clear/page/async
  iteration, explicit closed-handle/import lifecycle errors, OPFS checkpoint/
  export/import diagnostics, browser sync apply-before-ack helpers, framework
  recipes, a checked-in SQL parity corpus, and expanded browser benchmark
  guardrails.
- Added Flutter mobile production-runtime hardening with a new
  `decentdb_flutter` package shell, Android/iOS native artifact build scripts,
  unsigned mobile GitHub Actions artifact workflow, app-private path and
  database-set helpers, mobile key-provider wiring, redacted open-option
  diagnostics, a reference Flutter app, and mobile package tests.
- Added Dart sync JSON/public changeset wrappers, including status/init,
  changeset create/inspect/apply/invert, and `applyBeforeAck` ordering for
  relay clients.
- Added default-fast benchmark/profile assets: canonical
  `decentdb_balanced_durable`, `decentdb_low_memory_durable`,
  `decentdb_tuned_durable`, and `duckdb_engine_default` labels; storage split
  fields; cold-state metadata; H2/HSQLDB partial labeling; and Python binding
  prepared-statement/result-materialization benchmark slices.
- Added prepared INSERT fast-path coverage for supported direct/default write
  shapes, including routing that avoids unnecessary covering-index payload work,
  deferred table materialization that preserves valid index state, and scalar
  integer aggregate support that scans persisted payload columns without forcing
  full row materialization.
- Added parser-bypass fast paths for plain persistent-table `COUNT(*)` reads and
  integer primary-key projection reads so default rust-baseline count and
  single-row lookup slices stay on metadata/row-id lookup paths.
- Added runtime-only covering-index execution for safe B+Tree `INCLUDE (...)`
  projections, including `EXPLAIN` reporting and conservative fallback when
  projections are not covered or security rules are active.
- Added `SqlTransaction::prepared_batch` and `PreparedStatementBatch` for Rust
  callers that repeatedly execute one prepared statement inside an exclusive
  transaction; simple positional INSERT batches validate and resolve the fast
  path once, then refill a mutable parameter buffer per row.
- Added rich structured error diagnostics across Rust, the C ABI, CLI/HTTP JSON,
  WASM/browser errors, and maintained bindings, including `ddb_last_error_json`,
  stable `subcode`/`retryable`/`permanent` fields, SQLSTATE/doc anchors where
  applicable, redacted context, binding smoke coverage, compatibility guidance,
  and a dedicated
  [`error-diagnostics`](../user-guide/error-diagnostics.md) troubleshooting page.

### Changed

- Kept release-facing benchmark charts on the controlled 2026-05-22 snapshot
  while the new profile-aware benchmark harness is staged; local diagnostic runs
  no longer replace the checked-in comparison asset, and H2/HSQLDB read-only
  partial comparison rows remain visible in the chart.
- Bumped the C ABI version to 6 for the new audit-context entry points and TDE
  open options, and updated the Dart ABI expectation/header copies.
- Extended the Rust library crate outputs with `staticlib` for iOS XCFramework
  packaging and added Dart default native loading for Android and iOS package
  layouts.
- Bumped the database format version to 12 for full-text index metadata and
  added `decentdb-migrate` support for format-11 databases.
- Bumped the database format version to 13 to add a non-secret database identity
  used by coordination sidecars, and added `decentdb-migrate` support for
  format-12 databases.
- Tightened checkpoint safety so explicit checkpoints skip main-file copyback
  while local snapshots, named snapshot retention, unreadable reader slots, or
  cross-process reader slots are active; reader-free checkpoints still copy back
  and truncate normally.
- Improved large-table read performance for common `LIKE` predicates and
  deferred paged row-id point lookups, including allocation-light `LIKE`
  matching, trigram candidate pushdown for safe substring searches, bulk
  trigram index construction, and chunk-targeted `INTEGER PRIMARY KEY` lookups
  that avoid reconstructing a full paged table manifest.
- Kept the default durable cache at the historical 4 MiB after executor
  fast-path fixes recovered read headroom without raising the default cache,
  added explicit
  `DbConfig::balanced()` (16 MiB),
  `DbConfig::low_memory()` (4 MiB), and `DbConfig::tuned_durable()` helpers, and
  stopped the CLI `exec` command from overriding caller-selected cache options.
- Reduced default open and commit overhead by lazily starting the background
  checkpoint worker, lazily creating reactive subscription hubs, treating the
  coordination sidecar as rebuildable metadata during create/open, keeping
  writer-owner diagnostics in memory for default `auto` coordination, and
  avoiding redundant coordination-header reads/locks after publish operations,
  plus skipping no-op backfill/snapshot-retention maintenance when a newly
  created database still has schema cookie `0`, while preserving the byte-range
  process lock.
- Tightened the Rust rust-baseline benchmark runner so schema setup uses one
  explicit durable transaction for the same DDL, seed slices use mutable
  prepared insert buffers through transaction-scoped prepared batches without
  prepare time in the measured section, unused seed-walk payloads are not
  constructed, and release builds use full LTO, stripped symbols, and
  abort-on-panic. The final smoke/medium/full/huge
  comparison against `benchmarks/rust-baseline/results` is green across every
  recorded step, total runtime, peak RSS, database size, and WAL size metric.
- Promoted the default-fast performance/storage-efficiency Future Win from the
  roadmap to delivered context; follow-on performance work is now scoped to
  measured evidence outside this completed baseline.
- Promoted the browser Future Win from roadmap item to delivered context in
  `design/HISTORY.md`; follow-on browser work is now scoped to measured
  parser breadth, security key handling, branch workflows, or performance.
- Promoted the mobile Future Win from roadmap item to delivered context in
  `design/HISTORY.md`; follow-on mobile work is now scoped to measured
  device matrices, direct native SDKs, watch lifecycle guarantees, and key
  rotation rather than first-class Flutter package hardening.
- Bumped the C ABI version to 7 for structured diagnostic JSON and added release
  guardrail documentation for first-slice subcode projection across bindings.

### Fixed

- Fixed Windows native release builds by making the process-coordination
  byte-range lock guard explicitly `Send`/`Sync` under the documented Windows
  handle lifetime invariant.
- Fixed Windows GitHub release artifact builds by linking the Java JNI bridge
  against the DecentDB cdylib/import library before falling back to the Rust
  static library, avoiding MinGW/MSVC runtime symbol mismatches.
- Fixed mobile native artifact release builds by passing Android NDK compiler,
  archiver, C flag, and bindgen sysroot settings through to C build scripts,
  using shell-safe multi-line workflow commands, and avoiding Bash associative
  arrays in the iOS artifact script on macOS runners.
- Fixed mobile native artifact uploads so workflow-dispatch packaging writes
  zip files to explicit runner-temp paths accepted by `actions/upload-artifact`
  instead of parent-relative paths.
- Fixed the native release benchmark lane so DecentDB README chart profiles
  explicitly run as single-process embedded comparisons with
  `process_coordination=single_process_unsafe`, while keeping durable
  `WalSyncMode::Full` and documenting that cross-process coordination is
  validated separately.
- Added a release benchmark narrative guard to the benchmark-assets workflow:
  it now runs the raw rust-baseline full-scale cross-check, uploads the compare
  report, and fails before publishing README chart assets if the tuned durable
  chart row and raw-engine baseline tell conflicting performance stories.
- Fixed legacy database migrations to seed the v13 coordination identity for
  all upgraded source formats and to keep copied WAL header-page frames aligned
  with the migrated main header identity.
- Fixed opening current-format databases produced by earlier v13 migration
  builds by repairing an empty coordination identity before initializing the
  coordination sidecar.
- Fixed non-ANALYZE `EXPLAIN` so it renders from catalog metadata without
  materializing deferred paged row sources, reports `RowIdLookup` for row-id
  primary-key predicates, and matches index columns with normal SQL identifier
  equality instead of case-sensitive string equality.
- Fixed trigram `LIKE` planning to avoid unsafe index use for `NOT LIKE` and
  escaped patterns while ignoring wildcard characters when deriving required
  trigram tokens.
- Fixed same-handle reader snapshots so refreshing to an older retained WAL LSN
  reloads the runtime catalog/table metadata instead of reusing newer deferred
  paged-table overflow pointers.

## [2.7.0] - [2026-05-22]

### Added

- Added ABI v5 with the stable C ABI `ddb_db_execute_on_branch` entry point plus
  Dart `Database.branchWorkflow` APIs for named snapshots, branch create/list/
  delete/rename/commit/log/diff/restore/merge, and branch-local SQL execution
  with typed positional parameters.

## Fixed

- Fixed canonical `sys.*` inspection query execution through prepared statements,
  including `sys.wal_metrics`, `sys.storage_metrics`, `sys.write_queue_metrics`,
  `sys.sync_status`, `sys.sync_retention`, `sys.sync_peer_lag`,
  `sys.sync_relay_status`, `sys.reactive_metrics`, `sys.reactive_subscriptions`,
  `sys.extensions`, `sys.extension_functions`, `sys.extension_collations`,
  `sys.extension_dependencies`, and `sys.extension_validation`.

## [2.6.0] - 2026-05-21

### Added

- Added `decentdb serve`, a CLI-hosted local HTTP API and lightweight Web
  Console with embedded offline assets, transparent localhost auth,
  read-only mode, schema/table/index/view/trigger inspection, SQL and EXPLAIN
  execution, result limits, request limits, query history, CSV export, optional
  CORS, JSON request logging, and remote-bind safety checks.
- Enhanced `decentdb describe` and the REPL `.d <table>` command to show
  foreign key references, including table-level foreign key constraints.
- Completed the interactive SQL shell ergonomics roadmap slice with a version
  banner, `help`/quit aliases, topic-specific help, schema inspection commands
  (`.tables`, `.dt`, `.d <table>`, `.schema`, `.indexes`, `.views`), function
  listing (`.df`), output controls (`.mode`, `.headers`, `.nullvalue`,
  `.width`, `.timer`), file workflows (`.read`, `.output`, `.once`, `.import`,
  `.export`), explain helpers (`.explain`, `.plan`, `.explain-analyze`),
  positional parameter helpers (`.param`), repeat-last-SQL (`.g`), session
  history (`.s`), and branch creation/checkout helpers.
- Added WASM/browser support: the `decentdb` crate now checks for
  `wasm32-unknown-unknown`, exposes wasm-bindgen browser exports, and includes
  an OPFS-backed VFS intended for Dedicated Worker use.
- Added the `@decentdb/web` TypeScript binding with an async worker-owned API,
  OPFS host bridge, explicit `wasmUrl` loading, `exec`/`query`/`prepare`,
  binary result transport, checkpoint, import/export, persistence helper,
  worker metrics, automated Chromium OPFS browser smoke coverage, and scheduled
  browser transport benchmark coverage.
- Added ADR 0161 documenting the browser WASM/OPFS runtime and its one-worker
  ownership model.
- Added the WASM / Browser API documentation page.
- Completed the production browser runtime phase with ADR 0165, `probeRuntime()`,
  stable browser error codes, Dedicated Worker owner coordination through Web
  Locks and BroadcastChannel, multi-tab owner routing and recovery coverage,
  explicit service-worker exclusion, owner/quota/persistence diagnostics through
  `metrics()` and `sys.browser_*` views, tagged browser parameters, an expanded
  `browser-app-v1` SQL profile, and tier/candidate Playwright browser matrix
  scripts.
- Added concurrent-write benchmark coverage: native benchmark hooks for direct
  single-writer and read-under-write regression slices, executable queued-write
  single-writer and reader-under-writer scenarios, a shared cross-binding
  concurrent-write scenario definition, a grouped-commit fault-injection test
  plan, and pre-commit check keys for the new slices.
- Added the engine-owned queued write path with strict durable group commit,
  bounded admission, timeout and cancellation-before-run errors, Rust and C ABI
  queue metrics, C ABI status codes and execution entry points, and ADR 0162.
- Added the Write Concurrency user guide and C ABI documentation for queued
  writes, queue configuration, queue metrics, and the distinction between
  strict group commit and async commit.
- Added queued-write binding coverage across Python, Go, Dart, Node, .NET
  native, Java/JDBC status/config mapping, Knex unbound writes, and C ABI smoke
  tests for maintained binding surfaces.
- Added built-in operational metrics `sys.*` inspection views:
  `sys.wal_metrics`, `sys.write_queue_metrics`, `sys.storage_metrics`, and
  canonical `sys.sync_status` while preserving `sys_sync_*` compatibility
  inspection names. Added deterministic Rust regression tests and SQL API
  documentation plus ADR 0163 covering column contracts, metric snapshots, and
  lifecycle semantics.
- Added in-process reactive subscriptions and change streams with Rust watch
  handles, table/range/query/change-stream watch kinds, bounded lag reporting,
  post-commit LSN events, queued/sync/branch source tagging, C ABI JSON watch
  handles, Python and Go direct watch helpers, `sys.reactive_metrics`,
  `sys.reactive_subscriptions`, ADR 0164, and a full implementation spec for
  the reactive contract.
- Added the production sync relay and public changeset surface: Rust
  changeset create/inspect/apply/invert APIs, C ABI JSON entry points,
  `decentdb sync changeset`, authenticated `decentdb relay serve` v2 HTTP and
  WebSocket routes, sync shapes backed by scopes, durable shape acks and
  retention blockers, relay/shape/changeset `sys.*` diagnostics, browser relay
  helpers, .NET JSON helpers, user docs, and ADR 0166-0168 delivery context.
- Completed the SQL and PRAGMA compatibility quick-wins roadmap item with safe
  SQLite-style PRAGMA probes and assignments, durable transactional
  `user_version`/`application_id` metadata, extended schema-introspection
  PRAGMAs, PRAGMA table functions, read-only `sqlite_schema` and minimal
  `information_schema` views, `generate_series`, narrow `main.`/`temp.`
  qualifiers, query-time `BINARY`/`NOCASE`/`RTRIM` collations, scalar
  compatibility helpers, docs, and CLI smoke coverage.
- Added the sandboxed Lua extension runtime and package model: manifest
  validation, stable package hashing, Ed25519 signature verification,
  database-owned package catalogs, explicit install/enable/disable/purge
  lifecycle, connection-level content-hash trust, development-only unsigned
  overrides, scalar functions, table-valued functions, aggregate functions,
  query-time Lua collations, runtime resource limits, `sys.extension_*`
  inspection views, Rust APIs, `decentdb extension` CLI commands, C ABI JSON
  lifecycle bridges, docs, and a full example extension package.

### Changed

- Gated the native C-backed `pg_query` parser out of `wasm32-unknown-unknown`
  builds and added a documented wasm parser for the browser v1 SQL subset.

### Fixed

- Fixed `decentdb-migrate` v10 → v11 upgrades for databases with an existing
  `<db>.wal` sidecar by standardizing migration tooling on the engine's
  append-`.wal` sidecar convention, copying the v10 WAL forward, and upgrading
  any page-1 database-header frames inside the copied WAL so a later checkpoint
  cannot restore a legacy v10 header.
- Fixed production relay shape HTTP endpoints to authorize by shape ACL/allowlist for
  shape-based streams and snapshots, avoiding a false `SCOPE_UNAUTHORIZED` rejection
  when callers present valid shape permissions but no explicit scope list.

## [2.5.1] - 2026-05-19

### Changed

- Updated the .NET benchmark harness to use the same tuned durable read profile as the native benchmark (`64MB` cache, resident row sources after commit, paged row storage disabled, and WAL auto-checkpoint disabled), primary-key point-read schema parity for SQLite and DecentDB, parameterized batched Dapper inserts, larger EF Core `SaveChanges` batches, and only like-for-like paired provider comparisons.

### Fixed

- Fixed .NET `Cache Size` and related native connection options so they are passed through the C ABI at open time instead of being parsed and ignored by the managed binding.
- Fixed C ABI owned-value disposal for native `GEOMETRY` and `GEOGRAPHY` result values so sanitizer runs no longer report leaked copied spatial cells.
- Fixed the Node Knex lifecycle tests to always close pools after success or failure and clean up DecentDB WAL sidecar files between tests, avoiding hung nightly binding lifecycle runs after transaction failures.


## [2.5.0] - 2026-05-18

### Changed

- Extracted CTE and query-scope utility functions from `exec/mod.rs` into `exec/cte.rs` (~470 lines), improving module cohesion.

### Fixed

- Fixed single-row `ENUM` inserts and updates after reopen so column label
  metadata is used during write coercion instead of falling through to the
  metadata-free generic cast path.
- Removed three stale `#[ignore]` test annotations: the zero-byte WAL design-choice test, the `INSERT DEFAULT VALUES` missing-feature test, and the decimal negative-precision ordering test (the underlying sortable encoding was already correct, validated by the now-active test).

### Added

- **Stable schema and query-contract metadata for tooling:** added
  `Db::get_tooling_metadata()`, `Db::describe_query_contract(sql)`, C ABI JSON
  helpers, deterministic schema fingerprints, native type metadata, query
  parameter/result-column contracts, and binding exposure across Python, Go,
  .NET, Node.js, Java/JDBC, and Dart.
- C ABI open-with-options entry points (`ddb_db_create_with_options`,
  `ddb_db_open_with_options`, and `ddb_db_open_or_create_with_options`) for
  open-time tuning from bindings, including cache size, paged row-source
  residency, paged row storage, persistent primary-key index, and WAL
  auto-checkpoint thresholds.
- **Binding-native semantic data types:** added compact native storage and C ABI
  value tags for `ENUM`, `IPADDR`/`INET`, `CIDR`, `DATE`, `TIME`,
  `TIMESTAMPTZ`, `INTERVAL`, and `MACADDR`/`MACADDR8`, including SQL casts,
  format-version migration support, dump/sync/tooling metadata coverage, and
  typed result decoding across Python, Go, .NET, Node.js, Java/JDBC, and Dart.
  `ENUM` stores stable label ids plus persisted catalog label metadata so row
  values are not tied to mutable label strings.
- **Native geospatial types and spatial indexes:** added `GEOMETRY` and
  `GEOGRAPHY` column types with EWKB-backed storage, WKB/WKT/GeoJSON
  conversion functions, core `ST_*` accessors/predicates/measurements,
  indexed spatial filters, distance ordering via `<->`, point-in-polygon
  spatial joins, C ABI bind/read support, and binding updates across Python,
  Go, .NET, Node.js, Java JNI, and Dart.
- **Branch, diff, restore, and time-travel workflows:** added named snapshots,
  read-only historical execution, branch metadata, branch-local writes,
  branch commit/log markers, primary-key row diffs, guarded restore,
  constrained merge, CLI and REPL support, Rust APIs, and a C ABI JSON bridge.
- 12 proptest-based property tests for WAL delta encoding (roundtrip, no-op, size bounds, determinism, corruption rejection) and WAL frame format (page/commit/checkpoint roundtrips, header identity, invalid frame types, encoded-len consistency).
- 4 crash-recovery edge-case tests: checkpoint survival, uncommitted transaction discard, WAL growth-and-truncation cycle, and SQL-level transaction isolation.
- `wal_fuzz` standalone binary exercising 6 WAL-corruption strategies across 75+ DB states to verify recovery never panics.

## [2.4.2] - 2026-05-04

### Fixed

- Fixed shutdown-time ownership that caused the nightly memory-safety Valgrind workflow to report possible leaks after C ABI and Python open/query/close probes. In-memory database drop now runs its final checkpoint synchronously so `ddb_db_free` does not return while a drop checkpoint thread still owns WAL and pager state.
- Pruned stale weak entries from the database open-lock and OS VFS path-lock registries as handles close, avoiding process-lifetime registry allocations being reported as possible leaks by Memcheck.
- Hardened background checkpoint worker shutdown so worker-context teardown cannot attempt to join its own thread.

## [2.4.1] - 2026-04-30

### Fixed

- Fixed deferred paged-row UPDATE validation so all foreign-key parent tables needed by row validation are materialized, including unchanged FK columns. This resolves the DecentDB.EntityFrameworkCore regression seen by downstream apps merge workflows after upgrading to 2.4.0.
- Improved .NET EF Core modification-batch diagnostics by surfacing the native DecentDB statement error instead of replacing it with a generic `Step failed` message.
- Fixed aggregate SELECTs over joins, including Entity Framework Core `COUNT(*)` join queries, so aggregate projections fall through to grouped evaluation instead of the non-aggregate join fast paths.
- Fixed base-table join filtering so `WHERE` predicates are evaluated against the full join scope before projection. This resolves filtered joins whose predicate references columns not present in the final projection.
- Fixed deferred DELETE dependency analysis for transitive self-referential `ON DELETE CASCADE` relationships so dependency traversal terminates and loads each affected table once.
- Fixed shared file-backed WAL checkpoint races that could corrupt paged table manifests or overflow payload reads during concurrent writer plus rapid open/close reader workloads. Implicit automatic, on-open, and drop-time checkpoints are now skipped for shared WAL handles until cross-handle pager-cache invalidation is coordinated; explicit checkpoints remain available.
- Fixed large WAL checkpointing so exact VFS reads and writes retry legal partial I/O results instead of treating them as fatal short reads/writes. CLI maintenance paths (`checkpoint`, `exec --checkpoint`, `import`, `bulk-load`, `save-as`, `vacuum`, and `doctor --fix`) now perform pure WAL flushes without running the optional pre-checkpoint payload compaction pass, avoiding multi-GB compaction appends during maintenance flushes.
- Fixed deferred-table index freshness reporting so `rebuild-indexes` persists fresh catalog metadata and subsequent `list-indexes` / `doctor` runs do not report rebuilt indexes as stale simply because table row payloads are still lazily materialized.
- Fixed PostgreSQL dump overwrite imports in the Python tools by evicting any shared WAL registry entry and removing the `.wal` sidecar before recreating the destination database.

## [2.4.0] - 2026-04-30

### Added

- Expanded .NET regression coverage with new ADO.NET and EF Core suites targeting common provider failure modes: parameter-collection shape/errors, maintenance path resolution and cleanup behavior, design-time model-factory metadata extraction, window/sql-expression translator contracts, modification-batch bind/execute fallback paths, and broad SaveChanges type-matrix binding coverage.
- **Background incremental checkpoint worker (ADR 0058):** auto-checkpoint work moved off the writer commit hot path onto a dedicated `decentdb-checkpoint` thread. Writers signal the worker via a `Condvar`; the worker also wakes on a periodic timeout to drain WAL even for workloads that just barely cross a threshold and then go idle. Opt-in via `DbConfig::background_checkpoint_worker` (default `true` when any auto-checkpoint threshold is configured).
- **Per-engine allocator scaffold (ADR 0142):** new `crates/decentdb/src/alloc.rs` introduces a per-engine allocator forwarder defaulting to the global allocator. Provides the abstraction needed for future per-database arena/jemalloc integration without changing call sites.
- **Paged on-disk WAL index sidecar scaffold (ADR 0141):** new `wal/index_sidecar.rs` and supporting `WalVersionPayload` enum (`Resident`/`OnDisk`) introduce the type machinery required to spill WAL-resident page versions to a sidecar file. Currently always-resident; spill path will be wired in a follow-up.
- **Storage-state memory instrumentation (ADR 0143 Phase A):** `Db::inspect_storage_state_json` now reports four new fields — `tables_in_memory_bytes`, `rows_in_memory_count`, `loaded_table_count`, and `deferred_table_count` — sourced from new helpers `EngineRuntime::table_memory_totals`, `TableData::approximate_heap_bytes`, and `Value::approximate_heap_bytes`. Enables external memory probes without parsing platform-specific RSS.
- **Per-commit delta payload recycler (M6) and `SmallVec` WAL index (M7):** writer-side commit path reuses encoded-delta scratch buffers across commits, and `WalIndex` now stores per-page version chains in a `SmallVec` to avoid heap allocations for the common single-version case.
- **Linux heap-release hook (ADR 0138):** opt-in `DbConfig::release_freed_after_checkpoint` calls `malloc_trim` on glibc Linux after a successful checkpoint to return freed arena pages to the OS. No-op on non-glibc/non-Linux targets.
- New helper `Value::approximate_heap_bytes()` returns a best-effort byte estimate of heap-allocated payload (`Text`, `Blob`, `Json`, etc.) for memory-accounting callers.
- **Per-table on-demand loading scaffold (ADR 0143 Phase B):** New `materialize_deferred_tables_with_store` now accepts an optional `filter: Option<&BTreeSet<String>>` parameter to materialize only specified tables instead of all deferred tables. Added `load_deferred_tables_filtered` for targeted loading. Statement-target analysis via `statement_referenced_tables()` extracts table names from `SELECT`/`INSERT`/`UPDATE`/`DELETE` statements. Targeted index rebuild via `mark_indexes_stale_for_table` + `rebuild_stale_indexes` after per-table load.
- **Deferred table materialization is now the default (ADR 0143 Phase B follow-up):** the per-table loader remains wired through the strict whitelist analyzer `safe_referenced_tables` (`crates/decentdb/src/sql/ast.rs`), but the old concurrent-checkpoint race is now closed by pinning one WAL snapshot across the runtime refresh and first-use overflow payload reads. Plain `SELECT`/`UPDATE`/`DELETE`/`INSERT … VALUES` statements whose table set is provably exhaustive load only the referenced tables; CTEs, set operations, `INSERT … SELECT`, FROM-subqueries/functions, view/CTE references, and any expression-level subquery (`InSubquery`/`CompareSubquery`/`ScalarSubquery`/`Exists`) still conservatively fall back to `ensure_all_tables_loaded`. Set `DbConfig::defer_table_materialization = false` to restore eager-at-open loading.
- **Persistent primary-key locator index (ADR 0144, soak-flagged):** new `DbConfig::persistent_pk_index` persists a row-id locator B+Tree (`pk_index_root`) per table so deferred `WHERE id = ?` reads can decode one row directly from the overflow payload instead of materializing `Vec<StoredRow>` for the whole table. The format version is now 9, checkpoint compaction skips payloads with live locator roots, and `decentdb-migrate` backfills missing roots during format-8 → format-9 upgrades.
- **Phase D row-source seam + streamed paged deferred scan slice (ADR 0145):** `EngineRuntime.tables` now stores a `TableRowSource` abstraction instead of exposing `Arc<TableData>` directly, the executor has a `TableRowIter` / visible-row-source layer for several simple scan, join, and runtime-index read paths, and non-transaction deferred reads can now answer plain `COUNT(*)`, grouped `COUNT(*)`, paged deferred `MIN`/`MAX`, plain `SELECT *` / `alias.*` sequential scans, the simplest filtered-projection queries, single-table expression projections with `ORDER BY` / `LIMIT`, and the narrow grouped numeric aggregate fast path from persisted table bytes without promoting the table to resident `Vec<StoredRow>`. The latest follow-up streams grouped-count / grouped-sum / projection fast paths chunk-by-chunk from persisted state instead of hydrating all paged chunk payloads up front; legacy deferred `MIN`/`MAX` now deliberately falls back to the safer snapshot-pinned load path until the broader iterator path is hardened. Broader scan/aggregate migration is still follow-up work.
- **Phase D paged-persistence follow-up (ADR 0145):** format 10 now introduces a table-level paged manifest behind `DbConfig::paged_row_storage` (default `true`). Existing legacy tables can be backfilled into that manifest on open, dirty tables written under the flag now persist behind bounded **multi-chunk** paged manifests, paged tables retain deferred primary-key point lookups through chunk-aware locator roots, pure insert growth on already-paged tables appends new chunks without rewriting existing chunk payloads, update/delete persistence now rewrites only changed chunks while preserving untouched chunk pointers, checkpoint compaction now rewrites large paged chunk payloads without breaking chunk-aware locator roots, and `decentdb-migrate` can copy v9 databases forward to the new format. True tombstones and fully streaming paged mutation semantics are still follow-up work.
- **Auto-checkpoint on open (ADR 0143):** new `DbConfig::auto_checkpoint_on_open_mb` (default `16` MB). When the on-disk WAL exceeds the threshold at `Db::open`, the engine performs a synchronous checkpoint immediately after `WalHandle::acquire` and before `EngineRuntime::load_from_storage`. This drops the resident WAL page-version index — which can be hundreds of MB on a large uncheckpointed WAL — before the runtime is loaded, dramatically reducing post-open RSS. Validated via `.tmp/decentdb_memory_reopen_probe.py`: at scale 5 (~321 MB DB + ~384 MB WAL), open Δ dropped from ~775 MB to ~6 MB and peak RSS from ~1089 MB to ~662 MB.
- **Doctor / Advisor / Introspection v1:** new `decentdb doctor` command and Rust report model produce deterministic Markdown or JSON health reports covering header/open compatibility, storage/WAL state, fragmentation, schema/index metadata, optional logical index verification, CI-friendly `--fail-on` thresholds, path redaction modes, recommendation suppression, and constrained `--fix` actions for safe checkpoint and index-rebuild maintenance.

### Fixed

- .NET SQL parameter rewriting for EF-style multi-row parameter names (for example `@p0_0`, `@p1_1`, `@p10_11`) so provider-generated names bind correctly without false positional rewrites.
- .NET prepared-command reuse now consistently resets and clears bindings after successful non-query execution, reducing native statement-retention pressure in repeated prepared insert/update workloads.
- .NET native text binding path now uses pooled/stack-based UTF-8 encoding buffers instead of per-call byte-array allocations, reducing allocation churn on high-frequency bind paths.
- **WAL writer / background-checkpoint race (regression introduced by ADR 0058):** `commit_pages_if_latest` now distinguishes a benign WAL-end-LSN advance caused by the background checkpoint worker (which bumps `WalShared::checkpoint_epoch` and may truncate `wal_end_lsn` to `0`) from a real concurrent writer commit. Previously, a long-running write transaction whose commit happened to land just after a background checkpoint truncated the WAL would spuriously fail with `transaction conflict: WAL advanced from N to 0`. The OCC guard for true multi-connection writer conflicts (ADR 0023) is preserved by checking the checkpoint epoch alongside the WAL end LSN.
- **Active-reader checkpoint safety for deferred scans:** checkpoint now retains snapshot-visible WAL versions while readers are active instead of pruning them mid-flight, and legacy deferred `SELECT MIN/MAX(...)` falls back to the safer snapshot-pinned load path. This removes the remaining parallel pre-commit `overflow payload length mismatch` failure seen in the Python writer/reader interleave stress test.

### Documentation

- New ADRs: 0058 (background incremental checkpoint worker), 0138 (Linux heap-release on checkpoint), 0141 (paged on-disk WAL index), 0142 (per-engine allocator), 0143 (on-disk row-scan executor, phased plan).

## [2.3.0] - 2026-04-20

### Added

- WAL group-commit mode (`WalSyncMode::AsyncCommit { interval_ms }`): commits return as soon as the WAL frame is written, while a per-WAL background thread fsyncs on the configured interval. Default `WalSyncMode::Full` is unchanged. New `Db::sync()` provides an explicit durability barrier (no-op for non-AsyncCommit modes). Trades a bounded recovery window (last `interval_ms` of acked commits may be lost on crash) for higher write throughput. See ADR 0135.

### Added (Dart/Flutter binding)

- **UUID bind** (`UuidValue`): `Statement.bindAll` and `Statement.bindUuid` accept `UuidValue` and bind it via the native UUID path instead of a generic BLOB.
- **`inspectStorageState`**: `Database.inspectStorageState()` exposes WAL and cache metrics without requiring a snapshot handle.
- **Savepoint helpers**: `Database.savepoint()`, `Database.releaseSavepoint()`, and `Database.rollbackToSavepoint()` with a `transaction()` overload that wraps work in a named savepoint instead of a bare BEGIN/COMMIT.
- **LRU prepared-statement cache**: `Database.prepare()` now returns a cached `Statement` keyed by SQL (capacity configurable via `stmtCacheCapacity` on all factory methods, default 128). `stmtCacheStats`, `clearStmtCache()`, and `onPerformanceWarning` allow observability and tuning.
- **`PerformanceWarning`** exception class fires (at most once per database) when the statement-cache hit rate falls below 50 % after 100 prepares.
- **Zero-copy batch binding**: `executeBatchTyped`, `executeBatchInt64`, and `executeBatchI64TextF64` use `malloc` for write-only bulk arrays instead of zero-filling with `calloc`.
- **Single-pass `executeBatchTyped`**: rewrote from multi-pass type-probe to single-pass dispatch, reducing FFI call count for mixed-type bulk inserts.
- **Column-metadata caching**: `Statement._loadColumnMetadata` is called at most once per prepared statement; the result is reused across resets and rebinds (eliminates ~30k redundant FFI calls in point-read workloads).
- **Unmodifiable result views**: `columnNames` and `query()` return `UnmodifiableListView` to prevent accidental mutation.
- **`Statement` finalizer**: a `dart:core` `Finalizer<_StmtToken>` calls `stmtFree` on GC'd statements; `dispose()` detaches it to prevent double-free.
- **`isDisposed` getter** on `Statement` for safe cache-lookup checks.
- **`rows()` streaming**: `Statement.rows({int pageSize = 100})` returns a lazy `Stream<Row>` backed by `nextPage`, suitable for large result sets.
- **`AsyncDatabase` and `AsyncStatement`**: an isolate-backed wrapper that moves all FFI calls to a dedicated worker isolate, keeping the caller's event loop unblocked.

### Fixed

- Made WAL page versions cheaply shareable with `Arc<[u8]>` so snapshot reads stop cloning full WAL-resident page buffers on every access.
- Eliminated repeated base-page materialization during WAL recovery by reusing per-page pending reconstruction state across long delta chains.
- Stopped deep-cloning read-mostly execution runtime state by Arc-sharing catalog, table, temp-table, and runtime-index maps with copy-on-write mutation.
- Eliminated cross-table COW contamination on UPDATE/DELETE/INSERT by wrapping each table's `TableData` in its own `Arc`, so the first write in a transaction now clones only the targeted table's row vector instead of every table's rows. Yields ~3× faster DELETE p50 (132 µs → 42 µs) and ~1.3× faster UPDATE p50 (116 µs → 87 µs) on the Python `bench_complex` workload, with a 44× speedup on a worst-case micro-probe (mutating a small table while a large unrelated table sits in the catalog).
- Extended the per-entry `Arc` copy-on-write pattern to the runtime index map so the first write to an indexed column in a transaction clones only the targeted index instead of every `RuntimeIndex` (BTREE keys + trigram postings) in the database. Closes a latent regression that would have appeared on workloads updating indexed columns on databases with many or large secondary indexes.
- ADR 0136 (proposed): chunked row storage for finer-grained copy-on-write, targeting the remaining UPDATE-latency gap to SQLite by reducing per-transaction first-write cloning from O(rows in mutated table) to O(rows in mutated chunk).
- Avoided full dataset clones on CTE alias resolution by sharing dataset row storage and rewriting only column-binding metadata.
- Bounded the per-session cached payload map with an LRU cap from `DbConfig` and Arc-shared temp schema state to avoid repeated deep clones across statements.
- Documented C ABI ownership and free responsibilities for database, statement, and result handles in both the public header and Rust rustdoc.
- Fixed the Go binding BLOB bind path to satisfy cgo pointer rules by pinning Go byte slices during the native call, with a large-blob regression test and strict cgo validation guidance.
- Made Go `DB.Close()` idempotent and detached finalizers on explicit close to prevent double-free races, with direct regression coverage.
- Added Python statement-cache hit/miss stats, a close-time `PerformanceWarning` for low cache hit rates, and documented the new observability surface.
- `CREATE VIEW` no longer executes the SELECT body to derive output column names. A syntactic resolver walks the projection AST instead, falling back to execution only for `*`/`tbl.*` wildcards. Eliminates the cost of running large JOIN/aggregate view bodies during DDL (~94 % faster for the Dart `console_complex` view-creation step) and avoids unintended side effects of the SELECT during view definition.

## [2.2.1] - 2026-04-19

### Fixed

- .NET GUID/UUID parameter binding so native prepared statements, ADO.NET commands, and EF Core modification batches preserve UUID semantics instead of binding GUID values as raw blobs.
- Mixed-case identifier handling across Rust execution/runtime paths used by EF-created schemas, including raw SQL DML resolution and dirty-table persistence tracking after append-only and row-update writes.
- Planner/executor now uses the indexed equi-join fast path for `LEFT JOIN` on an indexed (or rowid-alias) right-side column, not only `INNER JOIN`. Previously LEFT JOINs with a valid B-tree or rowid probe fell back to an O(n·m) nested loop, causing multi-second regressions on mid-sized joined workloads. NULL-extended row semantics are preserved for non-matching left rows and for left rows whose join key is NULL.

### Added

- Regression coverage for typed UUID binding through the C ABI plus ADO.NET and EF Core indexed GUID equality queries.
- Regression coverage for mixed-case EF-created tables remaining reachable from unquoted raw SQL after `EnsureCreated()`.
- Regression coverage for the indexed `LEFT JOIN` fast path: a scaling/perf guard (`indexed_left_join_scales_linearly_not_quadratically`) plus correctness tests covering NULL-extended non-matches (`indexed_left_join_preserves_null_extended_rows`) and multi-row right-side matches (`indexed_left_join_handles_multi_match_right_side`).

## [2.2.0] - 2026-04-18

### Fixed

- EF Core literal generation and `HasData` coverage for provider-converted types, including `DateTime`, `DateTimeOffset`, `DateOnly`, `TimeOnly`, `TimeSpan`, `decimal` scale normalization, and NodaTime literal mappings.
- ADO.NET parameter and reader behavior for additional scalar types (`sbyte`, `char`, unsigned integer overflow guards), with explicit fail-fast behavior where DecentDB SQL literal syntax is not yet available (BLOB `HasData` literals).

### Added

- Expanded .NET regression coverage for literal executability contracts, comprehensive `HasData` matrix scenarios (including nullable cases), and 4 MB BLOB round-trip verification.
- ADR 0134 documenting the engine-level BLOB literal parsing gap and a proposed parser function path.

## [2.1.0] - 2026-04-01

### Fixed

- Decimal `MIN`/`MAX` aggregate ordering in the Rust engine now compares `DECIMAL` values natively during aggregate-extreme evaluation, including mixed decimal scales.
- EF Core decimal aggregate regression for grouped `Max(decimal)` projection shapes by aligning provider behavior with native engine decimal comparison support.
- .NET decimal parameter scale handling during command binding and EF modification batching so configured scale metadata is applied consistently before native decimal binding.
- Foreign key DDL validation for self-referencing and composite-key EF Core schemas so `CREATE TABLE` and migration-generated constraints now validate correctly.
- EF Core migration SQL generation for rename-table, rename-column, alter-column-type, and drop-index operations, plus explicit `NotSupportedException` savepoint behavior instead of leaking later SQL execution errors.
- Rust engine decimal comparison and `SUM`/`AVG` aggregate paths so mixed numeric comparisons and decimal aggregates execute without the earlier EF Core showcase workarounds.
- EF Core translation for `DateTime`, `DateOnly`, and `TimeOnly` member access in predicates, including nullable member-access shapes used by the showcase.
- Fault-injection WAL write classification for compound page-frame plus commit-frame appends so `wal.write_commit` failpoints and crash/reopen coverage continue to target the durable publish boundary after the write-path batching optimization.
- Rust table-payload append-only overflow persistence after checkpoint compaction now patches the on-disk row-count header before appending, preventing duplicate primary-key rows and the overnight memory-safety corruption failure on reopen.

### Added

- Dedicated standalone `decentdb-migrate` CLI tool to seamlessly upgrade databases from unsupported legacy format versions (e.g., Nim-era v3) to the current format.
- `decentdb-cli` now detects legacy format versions and provides a helpful message directing the user to the `decentdb-migrate` tool.
- Exported `DB_FORMAT_VERSION` from the core engine to identify the target database version.
- Added structured error code `DDB_ERR_UNSUPPORTED_FORMAT_VERSION` (8) to the C ABI and mapped it across all language bindings (Dart, Java, Python, Go, Node.js, .NET).
- Provider-specific EF Core window-function LINQ support via `EF.Functions`, covering ranking functions and value window functions rendered as `OVER (...)` SQL.
- Expanded .NET showcase coverage for temporal member predicates, composite foreign keys, and window functions so the sample now exercises the newly supported EF Core surface directly.
- Expanded .NET EF Core validation and docs for server-side set operations, `ExecuteUpdateAsync`, `ExecuteDeleteAsync`, `AsAsyncEnumerable()`, and explicit constraint/savepoint failure contracts.
- EF Core `UseDecentDB(DecentDBConnectionStringBuilder)` overloads so typed connection-string setup can be shared directly between ADO.NET and EF Core configuration.
- Lightweight .NET performance-sanity coverage and showcase guidance for projection-vs-tracked reads, `AsNoTracking`, split-query includes, keyset pagination, async streaming, and bulk mutation rowcount checks.
- Fast Rust regression coverage for the checkpointed append-only overflow primary-key corruption path, wired into `scripts/do-pre-commit-checks.py`.
- Dart binding rich schema snapshot: `Schema.getSchemaSnapshot()` returns a typed model layer covering tables, views, indexes, triggers, check constraints, foreign keys, generated columns, temp-object metadata, and canonical DDL in one call.
- Rust engine rich schema snapshot model (`SchemaSnapshot` and related structs in `metadata.rs`) with a single authoritative builder path in `db.rs` and deterministic name-ordered collections.
- C ABI function `ddb_db_get_schema_snapshot_json` for one-shot schema snapshot JSON retrieval over the stable ABI.
- Dart binding streaming statement refactor: `step()` and `nextPage()` now stream from native row-view buffers without materializing the full result set in Dart. `query()` internally chunks at 256 rows via the streaming path.
- Dart binding fast-path wrappers: `executeBatchInt64`, `executeBatchI64TextF64`, `executeBatchTyped`, `rebindInt64Execute`, `rebindTextInt64Execute`, `rebindInt64TextExecute`, `Database.evictSharedWal`, and fused bind+step helpers `bindInt64Step` and `bindInt64StepI64TextF64`.
- Dart binding test suite expanded with `schema_snapshot_test.dart`, `statement_streaming_test.dart`, and `fast_paths_test.dart` covering rich schema, streaming semantics, and batch/re-execute fast paths.
- Dart benchmark (`bench_fetch.dart`) updated to measure streaming `step()` and `nextPage()` paths instead of the old hidden full-fetch implementation.
- Regression coverage for decimal aggregate correctness:
  - Rust SQL test coverage for `MIN`/`MAX` over `DECIMAL`.
  - EF Core query-shape coverage for grouped decimal aggregate projections.
  - EF Core aggregate-shape coverage across grouped and ungrouped projections for core scalar types.
  - EF Core nullable aggregate-shape coverage, including mixed-null and all-null aggregate inputs.

### Changed

- Decent Bench (`decent-bench`) now uses the rich upstream schema snapshot API instead of narrow v2 types, resolving the metadata regression from the v1-to-v2 migration.
- Decent Bench native library resolver now looks for Rust v2 library names (`libdecentdb.so`, `libdecentdb.dylib`, `decentdb.dll`).
- Dart binding examples updated to demonstrate `executeBatchTyped` for bulk inserts instead of manual per-row bind/execute loops.
- Design and binding review documentation updated to reflect the completed Dart binding v2 surface.
- Rust durable-write hot paths now avoid eager post-commit transaction-state cloning, skip redundant explicit-transaction stale-index rebuilds on prepared fast-path writes, batch WAL page frames with the commit control frame, and move owned page buffers into write-transaction staging to reduce extra copy overhead during overflow and root persistence.

## [2.0.1] - 2026-03-28

### Fixed

- Python binding cursor semantics: `Connection.execute(...)` once again returns a fresh cursor per call instead of mutating a single shared cursor object across successive executions on the same connection.
- Release automation validation for the Python binding suite and Java FFM smoke path so the GitHub release workflow matches the supported dependency/toolchain setup.
- Memory-safety nightly stress coverage to use valid SQL, fail fast on unexpected database errors, and keep the working set bounded with periodic checkpoints instead of drifting into self-inflicted I/O failures.
- Benchmark asset refresh automation on protected `main` branches by pushing the generated asset commit to `automation/benchmark-assets` and opening/updating a PR (or surfacing a manual PR URL) instead of attempting a direct protected-branch push.

### Changed

- Docs deployment now publishes from docs changes merged to `main`, which keeps benchmark-asset refreshes compatible with pull-request-only repository rules without reintroducing the earlier double-publish path.

## [2.0.0] - 2026-03-28

> **v2.0.0 marks the first release of the Rust-native DecentDB engine.**
> The original DecentDB engine was written in [Nim](https://nim-lang.org/).
> For v2.0.0 the engine core was rewritten from scratch in Rust, delivering
> substantially improved memory safety, ACID durability guarantees, a stable
> C ABI (`include/decentdb.h`), and a fully updated binding ecosystem
> (.NET, Python, Go, Java/JDBC/DBeaver, Node.js, Dart). The v1.x Nim-era
> releases are preserved in repository history but are no longer maintained.

### Added

- SQL window enhancements: `NTILE`, `PERCENT_RANK`, `CUME_DIST`, aggregate window functions, and frame-aware execution for `ROWS` and supported `RANGE` bounds.
- Statistical and ordered-set aggregates: `ARRAY_AGG`, `MEDIAN`, `PERCENTILE_CONT ... WITHIN GROUP`, and `PERCENTILE_DISC ... WITHIN GROUP`.
- Trigonometric math functions: `SIN`, `COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`, `PI`, `DEGREES`, `RADIANS`, and `COT`.
- Conditional scalar functions: `GREATEST`, `LEAST`, and `IIF`.
- DML enhancements: `UPDATE ... RETURNING`, `DELETE ... RETURNING`, and `TRUNCATE TABLE` with `RESTART IDENTITY`, `CONTINUE IDENTITY`, and `CASCADE`.
- Subquery comparison operators: `expr op ANY/SOME (subquery)` and `expr op ALL (subquery)`.
- Regex comparison operators: `~`, `~*`, `!~`, `!~*`.
- Extended date/time functions: `DATE_TRUNC`, `DATE_PART`, `DATE_DIFF`, `LAST_DAY`, `NEXT_DAY`, `MAKE_DATE`, `MAKE_TIMESTAMP`, `TO_TIMESTAMP`, `AGE`, and timestamp `INTERVAL` arithmetic.
- Extended string functions: `CONCAT`, `CONCAT_WS`, `POSITION`, `INITCAP`, `ASCII`, `REGEXP_REPLACE`, `SPLIT_PART`, `STRING_TO_ARRAY`, `QUOTE_IDENT`, `QUOTE_LITERAL`, `MD5`, and `SHA256`.
- Query features slice (S9): standalone `VALUES` query bodies, `VALUES` table sources with alias column naming, `CREATE TABLE ... AS SELECT` (including `WITH NO DATA` and `IF NOT EXISTS`), row-value `IN (VALUES ...)`, and `LATERAL` subqueries/table-function joins.
- DDL enhancements slice (S11): `ALTER TABLE ... RENAME TO ...` and `ALTER TABLE ADD/DROP CONSTRAINT` for named `CHECK`, named `FOREIGN KEY`, and named `UNIQUE` constraints with existing-row validation.
- Utility commands slice (S12): SQL-level `PRAGMA` support for `page_size`, `cache_size`, `integrity_check`, `database_list`, and `table_info(table)` with read/query behavior and constrained assignment semantics.
- DDL enhancements slice (S11) completion: `GENERATED ALWAYS AS (...) VIRTUAL` columns with parser support, read-time computation semantics, persistence metadata support, and `table_ddl` rendering of `VIRTUAL` vs `STORED`.
- S13 increment: covering index syntax `CREATE INDEX ... INCLUDE (...)` for BTREE key-column indexes, including parser normalization, catalog persistence, metadata APIs, and SQL dump rendering.
- S13 increment: `CREATE SCHEMA` with catalog namespace registration, `IF NOT EXISTS` semantics, and persistence across restart/checkpoint.

### Changed

- Refreshed repository documentation to present DecentDB as the current Rust engine and binding ecosystem.
- Clarified release/versioning docs around the current public `v2.x` release line.
