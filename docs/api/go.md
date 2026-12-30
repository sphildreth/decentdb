# Go driver

DecentDB ships an in-tree Go package under `bindings/go/decentdb-go/`.

## C ABI coverage

The Go binding exposes the `database/sql` driver plus DecentDB-specific direct
helpers through cgo. Performance-critical fused `step_row_view` is implemented
(reduces cgo crossings per row from 2 to 1). Batch, re-execute, and fused
bind+step operations remain as future optimizations.

The Go binding also maps the C ABI write-queue status codes to sentinel errors
(`ErrBusy`, `ErrTimeout`, `ErrCanceled`, `ErrQueueFull`, and
`ErrQueueClosed`), supports write-queue DSN options, and exposes direct queued
execution and queue metrics through `OpenDirect`.

## Package surface

The Go package:

- registers the `decentdb` driver with Go's `database/sql`
- accepts plain file paths, `file:/...` DSNs, and `:memory:`
- supports DSN mode parameter: `?mode=create|open|open_or_create`
- supports raw native open options with `?options=<url-encoded key=value list>`
- exposes a direct `OpenDirect()` path for DecentDB-specific helpers

### Type support

| Go Type | DecentDB Type | Notes |
|---------|--------------|-------|
| `int64` | INT64 | Also accepts `int` |
| `float64` | FLOAT64 | |
| `bool` | BOOL | |
| `string` | TEXT | |
| `[]byte` | BLOB | Also reads UUID |
| `time.Time` | TIMESTAMP | Microsecond precision |
| `Decimal{Unscaled, Scale}` | DECIMAL | Exact `String`, `sql.Scanner`, and `driver.Valuer` support |
| `EnumValue{TypeID, LabelID}` | ENUM | Read result value |
| `string` | IPADDR / CIDR / MACADDR | Read as canonical text |
| `time.Time` | DATE / TIMESTAMPTZ | DATE uses UTC midnight; TIMESTAMPTZ uses UTC instant |
| `time.Duration` | TIME | Microseconds since midnight |
| `IntervalValue{Months, Days, Micros}` | INTERVAL | Read result value |

Parameters for semantic columns can be bound as text when the SQL statement has
column context, for example inserting `'192.168.0.0/24'` into a `CIDR` column or
`'paid'` into an `ENUM('new', 'paid')` column. Result scans expose enum and
interval values as explicit helper structs so callers do not have to parse a
display string.

## Use the Go driver from an application

```bash
go get github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3
```

## Minimal `database/sql` usage

```go
import (
    "database/sql"
    _ "github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3"
)

db, err := sql.Open("decentdb", "file:/tmp/app.ddb")
```

## Bun ORM

Use the native driver with Bun's standard PostgreSQL dialect:

```go
sqldb, err := sql.Open("decentdb", "file:/tmp/app.ddb")
// Handle err and configure the pool before use.
db := bun.NewDB(sqldb, pgdialect.New())
```

The [complete Bun example](https://github.com/sphildreth/decentdb/tree/main/bindings/go/examples/bun) includes
model-generated schema, generated IDs, CRUD/RETURNING, bulk inserts and upserts,
relations, migrations, soft deletes, transactions, JSON/blobs/timestamps,
pagination, and exact decimal reports. Its integration tests run against the
native engine. PostgreSQL dialect selection follows DecentDB's supported SQL
surface; PostgreSQL server catalogs and sequence objects are separate APIs.

Use `decentdb.Decimal` with `bun:",type:NUMERIC"` for exact decimals. It scans
native decimals and exact decimal strings; scanning FLOAT64 into Decimal returns
an error because the original decimal precision cannot be recovered. Use a
nullable `*decentdb.Decimal` field for SQL NULL.

### Write Queue

Enable queue-backed write execution for connection-level writes with DSN
options:

```go
db, err := sql.Open(
    "decentdb",
    "file:/tmp/app.ddb?write_queue_enabled=true&write_queue_capacity=128&write_queue_default_timeout_ms=1000",
)
```

For other native open options, pass an encoded `options` value:

```go
db, err := sql.Open(
    "decentdb",
    "file:/tmp/app.ddb?options=profile%3Dembedded_fast%3Bcache_size%3D64MB",
)
```

The DSN also accepts `write_queue_group_commit` as the native compatibility
alias for strict group commit.

For direct use:

```go
direct, _ := decentdb.OpenDirect("/tmp/app.ddb")
affected, err := direct.ExecQueued(ctx, "INSERT INTO events (id, name) VALUES ($1, $2)", int64(1), "queued")
metrics, err := direct.WriteQueueMetrics()
```

### Reactive Subscriptions

`OpenDirect` exposes reactive watch handles backed by the C ABI JSON event
stream:

```go
direct, _ := decentdb.OpenDirect("/tmp/app.ddb")
defer direct.Close()

watch, err := direct.WatchQueryJson(
    "SELECT id, name FROM items ORDER BY id",
    nil,
)
if err != nil { log.Fatal(err) }
defer watch.Close()

event, ok, err := watch.Next(time.Second)
if err != nil { log.Fatal(err) }
if ok && event["type"] == "initial" {
    // use initial snapshot
}
```

The direct API includes `WatchTableJson`, `WatchRangeJson`, `WatchQueryJson`,
and `ChangeStreamJson`. `Watch.Next(...)` returns `ok=false` on timeout;
`Watch.NextJson(...)` returns the raw JSON payload.

### DSN modes

```go
// Open or create (default)
db, err := sql.Open("decentdb", "file:/tmp/app.ddb")

// Create only — fails if file exists
db, err := sql.Open("decentdb", "file:/tmp/app.ddb?mode=create")

// Open only — fails if file doesn't exist
db, err := sql.Open("decentdb", "file:/tmp/app.ddb?mode=open")
```

## Version introspection

```go
abi := decentdb.AbiVersion()       // e.g. 7
ver := decentdb.EngineVersion()    // e.g. "3.1.0"
```

## Direct API access

The `DB` type provides DecentDB-specific operations beyond `database/sql`:

```go
import "github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3"

db, err := decentdb.OpenDirect("/tmp/app.ddb")
if err != nil { log.Fatal(err) }
defer db.Close()

// Schema introspection
tables, _ := db.ListTables()
columns, _ := db.GetTableColumns("users")
indexes, _ := db.ListIndexes()
ddl, _ := db.GetTableDdl("users")
views, _ := db.ListViews()
viewDdl, _ := db.GetViewDdl("v_active_users")
triggers, _ := db.ListTriggers()
toolingMetadata, _ := db.GetToolingMetadataJson()
queryContract, _ := db.DescribeQueryJson("SELECT id FROM users WHERE id = $1")

// Transaction state
if db.InTransaction() {
    // engine has an active transaction
}

// Maintenance
db.Checkpoint()
db.SaveAs("/tmp/backup.ddb")
```

## Full example

```go
package main

import (
    "database/sql"
    "fmt"
    "log"

    _ "github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3"
    decentdb "github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3"
)

func main() {
    // Open database
    db, err := sql.Open("decentdb", "file:example.ddb")
    if err != nil { log.Fatal(err) }
    defer db.Close()

    // Create table
    _, err = db.Exec(`CREATE TABLE users (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        email TEXT
    )`)
    if err != nil { log.Fatal(err) }

    // Insert with transaction
    tx, _ := db.Begin()
    _, err = tx.Exec("INSERT INTO users (name, email) VALUES ($1, $2)", "Alice", "alice@example.com")
    if err != nil { tx.Rollback(); log.Fatal(err) }
    tx.Commit()

    // Query
    rows, _ := db.Query("SELECT id, name FROM users WHERE id = $1", 1)
    defer rows.Close()
    for rows.Next() {
        var id int64
        var name string
        rows.Scan(&id, &name)
        fmt.Printf("id=%d name=%s\n", id, name)
    }

    // Direct API
    direct, _ := decentdb.OpenDirect("example.ddb")
    defer direct.Close()
    tables, _ := direct.ListTables()
    fmt.Println("Tables:", tables)
    ddl, _ := direct.GetTableDdl("users")
    fmt.Println("DDL:", ddl)
    fmt.Println("InTransaction:", direct.InTransaction())
}
```

## Build the native library

From the repository root:

```bash
cargo build -p decentdb --release
```

## Run tests

```bash
cargo build -p decentdb --release
cd bindings/go/decentdb-go
go test -v ./...
```

The cgo linker prefers the release shared library when it exists. Rebuild it
before the full suite so the Go driver is tested against the current C ABI.

## Run benchmarks

```bash
cd bindings/go/decentdb-go
go run ./benchmarks/bench_fetch/main.go --count 100000 --point-reads 5000 --engine=all
```

Benchmark results with 10K rows (DecentDB vs SQLite):

| Metric | DecentDB | SQLite | Ratio |
|--------|----------|--------|-------|
| Insert throughput | 398K rows/s | 177K rows/s | 2.2x |
| Fetchall | 8.4ms | 9.5ms | 1.1x |
| Fetchmany | 7.9ms | 9.7ms | 1.2x |
| Point read p50 | 0.004ms | 0.014ms | 3.2x |
| Point read p95 | 0.006ms | 0.018ms | 2.8x |

## Thread safety

The DecentDB engine supports one writer and multiple concurrent readers per process.
Go's `database/sql` manages its own connection pool, and each `*sql.DB` is safe for
concurrent use. The `OpenDirect()` `*DB` type is **not** safe for concurrent use —
create one per goroutine if needed.

## Windows cgo

Windows Go cgo uses MinGW-w64, so build the GNU-target native DLL rather than
the MSVC artifact:

```powershell
rustup target add x86_64-pc-windows-gnu
cargo build --release -p decentdb --target x86_64-pc-windows-gnu
$env:CGO_ENABLED="1"
$env:CC="gcc"
$env:CGO_LDFLAGS="-LC:/path/to/target/x86_64-pc-windows-gnu/release"
```

Requires MinGW-w64 `gcc` and `libclang` (MSYS2 UCRT64 is sufficient). The
dependency-platform Windows lane builds and tests both Go modules with this
toolchain.
