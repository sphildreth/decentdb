# Architecture Overview

DecentDB is designed with a modular architecture emphasizing correctness, performance, and simplicity.

## Design Principles

1. **Correctness First**: ACID guarantees are non-negotiable
2. **Fast Reads**: Optimized for read-heavy workloads
3. **Simple Model**: Single writer, many readers
4. **Testability**: Comprehensive testing at all layers
5. **Portability**: Single file database, cross-platform

## High-Level Architecture

```
┌─────────────────────────────────────────┐
│              SQL Interface              │
│           (Parser, Binder)              │
├─────────────────────────────────────────┤
│           Query Planner                 │
│      (Index selection, Joins)           │
├─────────────────────────────────────────┤
│           Execution Engine              │
│    (Scan, Filter, Join, Sort)          │
├─────────────────────────────────────────┤
│          Storage Manager                │
│   (Tables, Indexes, Constraints)        │
├─────────────────────────────────────────┤
│            B+Tree Layer                 │
│   (Tables, Indexes ordered storage)     │
├─────────────────────────────────────────┤
│             Pager Layer                 │
│   (Page cache, Free space)              │
├─────────────────────────────────────────┤
│               WAL Layer                 │
│   (Write-ahead log, Recovery)           │
├─────────────────────────────────────────┤
│                VFS                      │
│   (File I/O abstraction)                │
└─────────────────────────────────────────┘
```

## Module Responsibilities

### SQL Module (`sql/`)

- **Parser**: Converts SQL text to AST using the `pg_query` crate (bundled libpg_query)
- **Binder**: Resolves table/column names, validates types
- **SQL Types**: Expression trees, statement representations

### Planner (`planner/`)

- Query optimization
- Index selection
- Join ordering
- Access path selection

### Execution Engine (`exec/`)

- Iterator-based (Volcano) model
- Operators: Scan, Filter, Project, Join, Sort, Limit, Aggregate, Window, TvfScan (table-valued functions)
- Expression evaluation
- Row materialization

### Storage (`storage/`)

- Table operations (scan, insert, update, delete)
- Index operations (seek, range scan)
- Constraint enforcement (PK, FK, UNIQUE, NOT NULL, CHECK)
- Auto-assigned IDs for a single INT64 PRIMARY KEY when omitted
- Trigram index management
- Bulk load operations

### B+Tree (`btree/`)

- Ordered key-value storage
- Page-based tree structure
- Cursor iteration
- Node split/merge
- Overflow handling

### Pager (`pager/`)

- Page cache management
- Page allocation/deallocation
- Free list management
- Database header

### WAL (`wal/`)

- Write-ahead logging
- Transaction commit markers
- Crash recovery
- Checkpointing
- Snapshot isolation for readers

### VFS (`vfs/`)

- OS file abstraction
- Error injection for testing
- Platform independence

### Ecosystem modules

- `sync.rs` and `db/sync_*.rs`: durable change journal, changesets, scopes,
  peers, shapes, relay sessions, and conflict workflows
- `backup.rs`: base/incremental backups, manifests, verification, and
  point-in-time restore
- `quota.rs` and resource-governance checks: logical database/query/result
  budgets and `sys.quota`
- `extensions.rs`: manifest validation, content hashes, signatures, and the Lua
  extension runtime
- `reactive.rs` and `db/reactive_ops.rs`: table, range, query, and change-stream
  watches
- `metadata.rs` and `doctor.rs`: schema/tooling metadata, diagnostics, and
  operational doctor reports
- `c_api.rs`: the stable C ABI implemented with `include/decentdb.h`

## Data Flow

### Query Execution Flow

1. **Parse**: SQL text → AST
2. **Bind**: Resolve names, validate
3. **Plan**: Choose access paths
4. **Execute**: Run operators
5. **Return**: Results to client

Example:
```sql
SELECT * FROM users WHERE id = 1
```

1. Parser creates SELECT statement with WHERE clause
2. Binder resolves "users" table and "id" column
3. Planner sees PK lookup, chooses IndexSeek
4. Executor runs IndexSeek on users PK index
5. Returns row to client

### Write Flow

1. **Begin Transaction**: Acquire write lock
2. **Modify State**: Update page cache or the relational runtime working copy
3. **Log Changes**: Append page/full-state frames to WAL
4. **Commit**: Write commit marker, then sync according to `WalSyncMode`
5. **Optional Checkpoint**: Copy pages to main file

### Read Flow

1. **Begin Read**: Capture snapshot LSN
2. **Query**: Read pages from cache or disk
3. **Check WAL**: Overlay WAL frames if newer than snapshot
4. **Return**: Consistent snapshot view

## Concurrency Model

### Single Writer

- Only one write transaction at a time
- Implemented via WAL write mutex
- Simple, no deadlocks
- Writers don't block readers

### Multiple Readers

- Many concurrent read transactions
- Each sees snapshot from transaction start
- Readers use snapshot LSN for consistency
- Readers don't block each other

### Snapshot Isolation

Readers capture `snapshot_lsn` at start:
- See all changes committed before snapshot_lsn
- Don't see changes committed after
- Uncommitted changes never visible

## Storage Format

### Database File Structure

```
Page 1: Header (128 bytes) + Page 1 data
Page 2-N: B+Tree pages, overflow pages, etc.
```

### Header Contents

- Magic bytes: "DECENTDB"
- Format version
- Page size
- Schema cookie
- Root page IDs
- Freelist head
- Last checkpoint LSN
- Checksum

### WAL File Structure

```
Frame 1: [header][payload][8-byte trailer]
Frame 2: [header][payload][8-byte trailer]
...
Frame N: [commit marker]
```

Frame types:
- **PAGE**: Modified page data
- **COMMIT**: Transaction commit
- **CHECKPOINT**: Checkpoint completed
- **PAGE_DELTA**: Delta-encoded page update

## Memory Management

### Page Cache

- Fixed-size pool of page buffers
- Clean, unpinned pages can be evicted when the cache needs room
- Pin/unpin for active pages
- Dirty pages are persisted through WAL commits and checkpointed later

### Sort Buffers

- `ORDER BY` sorts are in-memory and bounded by `max_temp_rows`; exceeding the
  budget returns a `temporary row budget exceeded` error instead of spilling
- Index builds use bounded external-sort runs (`INDEX_BUILD_RUN_BUDGET_BYTES`,
  64 MiB) and spill to temporary files

### Row Buffers

- Reusable per-operator buffers
- Avoids per-row heap allocation
- Bounded memory usage

## Testing Strategy

Each layer has comprehensive tests:

- **Unit Tests**: Individual module correctness
- **Property Tests**: Invariants hold under random operations
- **Crash Tests**: WAL recovery verified
- **Differential Tests**: Match PostgreSQL behavior
- **Benchmarks**: Performance regression detection

See [Testing Guide](../development/testing.md) for details.

## Performance Characteristics

### Read Performance

- Point lookup: O(log n) via B+Tree
- Range scan: O(log n + m) where m = results
- Index seek: Direct page access
- Table scan: Sequential page reads

### Write Performance

- Insert: O(log n) for index + O(1) for append
- Update: O(log n) for lookup + O(log n) for re-index
- Delete: O(log n) for lookup + O(log n) for index update
- WAL append: O(1) amortized

### Space Overhead

- B+Tree internal fragmentation: ~20-30%
- WAL: 0-2x database size (depending on checkpoint frequency)
- Indexes: ~20-100% overhead depending on key size

## Extension Points

### Custom VFS

Implement `Vfs` interface for:
- Custom storage backends
- Encryption
- Compression
- Network storage

### Custom Operators

Add to execution engine:
- New join algorithms
- Custom aggregations
- Domain-specific operations

## Further Reading

- [Storage Engine](storage.md) - Page format, B+Trees
- [WAL & Recovery](wal.md) - Durability, checkpoints
- [B+Tree Details](btree.md) - Node structure, splits
- [Query Execution](query-execution.md) - Operators, planning

## C API and Language Bindings

DecentDB exposes a stable C API declared in `include/decentdb.h` and
implemented in `crates/decentdb/src/c_api.rs`.

| Binding | Interface | Notes |
|---------|-----------|-------|
| [.NET](../api/dotnet.md) | ADO.NET + MicroOrm + EF Core | P/Invoke via `DecentDB.Native` |
| [Go](../api/go.md) | `database/sql` driver + Direct API | CGO linking |
| [Python](../api/python.md) | DB-API 2.0 + SQLAlchemy | ctypes loading |
| [Node.js](../api/node.md) | N-API addon + Knex | Dynamic loading |
| [Dart](../api/dart.md) | Dart FFI wrapper | `Database` / `Statement` / `Schema` package |
| [JDBC](../api/jdbc.md) | JDBC driver + DBeaver extension | JNI bridge + packaged driver jar |

Bindings build on the same native surface and expose overlapping core features
such as schema introspection, checkpointing, rich value types, and auto-assigned
IDs for a single INT64 primary key when omitted from `INSERT`. The exact
high-level API shape varies by language.
