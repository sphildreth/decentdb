# DecentDB for .NET

This directory contains the official .NET bindings for DecentDB:

| Package | Description |
|---------|-------------|
| `DecentDB.AdoNet` | ADO.NET provider (`DbConnection`, `DbCommand`, `DbDataReader`). Use for direct SQL execution. |
| `DecentDB.MicroOrm` | Lightweight micro-ORM with LINQ-style queries and `DbSet<T>`. Use for simple CRUD without EF Core overhead. |
| `DecentDB.EntityFrameworkCore` | Full EF Core provider. Use when you need change tracking, migrations, and the full EF Core ecosystem. |

## Install

The packages are published on NuGet:

```bash
dotnet add package DecentDB.AdoNet
dotnet add package DecentDB.MicroOrm
dotnet add package DecentDB.EntityFrameworkCore
dotnet add package DecentDB.EntityFrameworkCore.Design
```

## Choosing a binding

- **AdoNet** — Best for maximum performance and full SQL control. Ideal for migration scripts, bulk operations, and scenarios where you write SQL directly.
- **MicroOrm** — Best for simple CRUD with minimal overhead. Ideal for embedded apps that want type-safe queries without the complexity of EF Core.
- **EF Core** — Best for complex domain models, change tracking, and migrations. Ideal for applications already invested in the EF Core ecosystem.

## Feature parity matrix

| Feature | AdoNet | MicroOrm | EF Core |
|---------|--------|----------|---------|
| Single-row INSERT | ✅ | ✅ | ✅ |
| Bulk INSERT (multi-row VALUES) | ✅ (multi-statement) | ✅ (256-row chunks) | ✅ (256-row coalescing) |
| RETURNING (single row) | ✅ | ✅ | ✅ |
| RETURNING (bulk) | ✅ | ✅ (`InsertManyReturningAsync`) | ❌ |
| Async transactions | ✅ | ✅ | ✅ |
| IDbBatch | ✅ | ❌ | ✅ |
| LINQ where/order/skip/take | ❌ | ✅ | ✅ |
| LINQ aggregates | ❌ | ✅ (basic) | ✅ |
| Streaming reads | ✅ (`DbDataReader`) | ❌ | ✅ |
| Connection pooling | ❌ (MicroOrm interprets `Pooling`) | ✅ | ❌ |
| View querying (keyless DTO) | ✅ | ✅ (`QueryRawAsync<T>`) | ✅ (`DbQuery` / keyless entity) |
| Diagnostic events (`SqlExecuting`/`SqlExecuted`) | ✅ | ❌ | ✅ (EF Core logging) |
| Query plan helper (`ExplainQuery`) | ✅ | ❌ | ✅ (`ToQueryString` + ADO.NET helper) |
| `GetSchema("Indexes")` with `IS_PRIMARY_KEY` | ✅ | N/A | N/A |
| `DeleteDatabaseFiles` helper | ✅ | N/A | N/A |
| File maintenance (`GetWalStatus`, `CheckpointAsync`, `CompactAsync`, `VacuumAsync`) | ✅ | N/A | N/A |
| Model pre-building cache | N/A | N/A | ✅ (`DecentDBModelBuilder`) |
| Compiled query support | N/A | N/A | ✅ (`EF.CompileQuery`) |
| Correlated aggregate rewrite | N/A | N/A | ✅ (infrastructure; rewrite deferred) |

## Connection strings

All three bindings accept bare paths (e.g., `"/tmp/mydb.ddb"`) and full connection strings. The canonical form is:

```
Data Source=/path/to/db.ddb;Performance Profile=embedded_fast;Pooling=true;Cache Size=64MB;Logging=false;Command Timeout=30
```

Supported keys:

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Data Source` | string | *required* | Path to the database file. |
| `Performance Profile` | string | engine default | Named native profile: `default`, `low_memory`, `balanced`, `embedded_fast`, or `tuned_durable`. Explicit low-level options override profile values. |
| `Cache Size` | string | engine default | Cache size: integer (pages) or with unit (`64MB`). |
| `Retain Paged Row Sources After Commit` | bool | engine default | Keep paged row sources resident after commits on this handle for hot read workloads. |
| `Paged Row Storage` | bool | engine default | Enable the paged row storage format; set `False` for the tuned resident-read profile used by benchmarks. |
| `Persistent PK Index` | bool | engine default | Enable the persistent primary-key locator index. |
| `WAL Auto Checkpoint` | int | engine default | WAL auto-checkpoint page threshold; use `0` to disable for controlled benchmark runs. |
| `Process Coordination` | string | `auto` | Cross-process WAL coordination mode: `auto`, `required`, or `single_process_unsafe`. |
| `Process Coordination Timeout Ms` | int | `30000` | Bounded wait for cross-process coordination locks. |
| `Write Queue Enabled` | bool | engine default | Enable engine-owned queued writes for connection-level write execution. |
| `Write Queue Capacity` | int | engine default | Maximum admitted queued writes waiting for execution. |
| `Write Queue Default Timeout Ms` | int | engine default | Default queued-write timeout in milliseconds; `0` means no default timeout. |
| `Write Queue Strict Group Commit` | bool | engine default | Enable strict durable group commit for queued writes. |
| `Write Queue Max Batch` | int | engine default | Maximum ready queued requests drained in one executor pass. |
| `Write Queue Max Group Delay Us` | int | engine default | Optional group-commit collection delay in microseconds. |
| `Logging` | bool | `false` | Fire `SqlExecuting`/`SqlExecuted` events. |
| `LogLevel` | enum | `Debug` | Minimum log severity. |
| `Command Timeout` | int | `30` | Command timeout in seconds. |
| `Pooling` | bool | `true` | Consumed by MicroOrm only; ADO.NET ignores this key. |

For single-process embedded apps with a hot working set, use
`Performance Profile=embedded_fast` as the starting point. It keeps durable WAL
sync enabled while raising the cache, retaining hot row sources after commits,
using the cheaper repeated-write row-source layout, and disabling size-triggered
auto-checkpoints. Add `Process Coordination=single_process_unsafe` only when one
OS process will open the database file. `Persistent PK Index=True` has workload
specific write-time and file-size costs, so benchmark it before enabling it
globally.

The `DecentDBConnection.DeleteDatabaseFiles(path)` helper deletes the database file and all sidecar files (`.wal`, `-wal`, `-shm`, `.coord`) safely.

The `DecentDBMaintenance` helper exposes binding-native maintenance operations:
`GetWalStatus(path)`, `CheckpointAsync(path)`, `CompactAsync(source, target)`,
`RebuildIndexAsync(path, indexName)`, `RebuildIndexesAsync(path)`, and
`VacuumAsync(path, createBackup: true)`. These helpers use the .NET binding
directly. The older `VacuumAtomicAsync(path, cliPath, ...)` remains available
for legacy executable-backed vacuum workflows.

For query-plan diagnostics, call `connection.ExplainQuery(sql)` or
`connection.ExplainQuery(sql, analyze: true)` on an open ADO.NET connection.
The returned plan includes the generated `EXPLAIN` SQL, plan lines, joined text,
and elapsed diagnostic duration.

`DecentDB.Native.DecentDB.ExecuteQueued(sql)` exposes the native queued path for
self-contained SQL, and `WriteQueueMetrics()` returns queue counters. ADO.NET
commands keep prepared-statement execution on the direct path until the C ABI
adds queued prepared-statement support.

## POCO portability with EF Core

When sharing POCOs between EF Core and MicroOrm, note that MicroOrm auto-skips properties that are not natively bindable (reference types, collections, complex types). To include such a property in MicroOrm, use `[Column]`:

```csharp
public class Album
{
    public int Id { get; set; }
    public string Title { get; set; } = "";
    public int ArtistId { get; set; }

    // EF Core treats this as a navigation; MicroOrm ignores it by default.
    public Artist? Artist { get; set; }

    // Opt in for MicroOrm if needed:
    // [Column("artist_blob")] public Artist? ArtistBlob { get; set; }
}
```

Bindable types (auto-included by MicroOrm): all primitives, `string`, `Guid`, `DateTime`, `DateTimeOffset`, `DateOnly`, `TimeOnly`, `TimeSpan`, `byte[]`, `enum`, and `Nullable<T>` of any of these.

Native semantic reads are exposed through the low-level value-object path:
`ENUM` returns `DecentDBEnumValue`, `INTERVAL` returns `DecentDBIntervalValue`
or `TimeSpan` when representable, `DATE` returns `DateOnly`, `TIME` returns
`TimeOnly`, `TIMESTAMPTZ` returns `DateTimeOffset`, and `IPADDR`, `CIDR`, and
`MACADDR` return canonical strings.

## Sync SDK quickstart

The .NET binding exposes an engine-local sync surface through
`DecentDB.Native` and `DecentDB.AdoNet`. Use it to initialize replicas, manage
peers and scopes, inspect doctor output, and exchange batches without shelling
out to the CLI.

- [Sync quickstart sample](examples/sync-quickstart.md)

Example calls:

```csharp
using System.Collections.Generic;
using System.Threading.Tasks;

await connection.Sync.InitializeReplicaAsync("node-a");
await connection.Sync.AddPeerAsync(new DecentDB.Native.SyncPeer { Name = "central", Endpoint = "https://sync.example" });
await connection.Sync.CreateScopeAsync(new DecentDB.Native.SyncScope { Name = "tenant_42", IncludeTables = new List<string> { "items" } });
await connection.Sync.BindPeerScopeAsync("central", "tenant_42");
var doctor = await connection.Sync.GetDoctorReportAsync();
var batch = await connection.Sync.ExportBatchAsync();
var summary = await connection.Sync.ImportBatchAsync(batch);
```

HTTP `sync run` transport parity remains future adapter work; the current SDK
surface is engine-local.

## Per-database vs per-binding views

Views are per-database (`CREATE VIEW` persists in the file). Apps that share a file across bindings only need to issue the DDL once. Apps that use separate files per binding must re-create each view per file.

## Performance characteristics

Measured on engine 2.3.1, scale full (50K artists, 500K albums, ~2.75M songs):

| binding | total | seed_artists r/s | seed_albums r/s | seed_songs r/s | peak heap |
|---------|------:|-----------------:|----------------:|---------------:|----------:|
| AdoNet | 20s | 381 896 | 501 652 | 528 336 | 324 MB |
| MicroOrm | 130s | 119 051 | 72 551 | 25 026 | 327 MB |
| EF Core (refactored) | 27s | 353 499 | 334 420 | 250 474 | 324 MB |

Numbers as of 2026-04-26, engine 2.3.1. Post-N1/N2 improvements.

## Package READMEs

- [AdoNet](src/DecentDB.AdoNet/README.md)
- [MicroOrm](src/DecentDB.MicroOrm/README.md)
- [EF Core](src/DecentDB.EntityFrameworkCore/README.md)
