# decentdb-go

[![Go Reference](https://pkg.go.dev/badge/github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3.svg)](https://pkg.go.dev/github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3)

Go `database/sql` driver for DecentDB.

## Install

```bash
go get github.com/sphildreth/decentdb/bindings/go/decentdb-go/v3
```

The driver links the DecentDB shared library via cgo. Install the native
library from a [GitHub Release](https://github.com/sphildreth/decentdb/releases)
archive (Linux/macOS archives include `include/decentdb.h` and
`lib/pkgconfig/decentdb.pc`):

```bash
# Linux example (adjust filename for your release/arch)
sudo install -m 0755 libdecentdb.so /usr/local/lib/
sudo install -m 0644 include/decentdb.h /usr/local/include/
sudo install -m 0644 lib/pkgconfig/decentdb.pc /usr/local/lib/pkgconfig/
sudo ldconfig
```

With the library installed in `/usr/local/lib`, `go build` works with no extra
environment variables. For macOS, copy `libdecentdb.dylib` to `/usr/local/lib/`
(or `/opt/homebrew/lib/`).

If you prefer a non-system directory (for example a local
`cargo build -p decentdb --release` checkout), point cgo and the dynamic loader
at it:

```bash
export CGO_LDFLAGS="-L/path/to/lib -Wl,-rpath,/path/to/lib"
export LD_LIBRARY_PATH="/path/to/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

## Type notes

Semantic result values decode as Go-native shapes:

- `ENUM` -> `EnumValue{TypeID, LabelID}`
- `IPADDR`, `CIDR`, `MACADDR` -> canonical `string`
- `DATE`, `TIMESTAMPTZ` -> UTC `time.Time`
- `TIME` -> `time.Duration`
- `INTERVAL` -> `IntervalValue{Months, Days, Micros}`

## Branch API (C ABI backed)

The direct Go API exposes branch lifecycle and branch-scoped execution helpers:

- `CreateBranch(name, from ...string)`
- `ListBranches()`
- `DeleteBranch(name)`
- `ExecuteOnBranch(branch, sql, args...)`
- `QueryOnBranchInt64(branch, sql, args...)`

```go
db, err := OpenDirect("demo.ddb")
if err != nil { /* ... */ }
defer db.Close()

_, err = db.CreateBranch("feature")
if err != nil { /* ... */ }

count, err := db.QueryOnBranchInt64("feature", "SELECT COUNT(*) FROM items")
if err != nil { /* ... */ }
_ = count

if _, err := db.ExecuteOnBranch("feature", "INSERT INTO items(id, value) VALUES ($1, $2)", 1, "branch-row"); err != nil {
    // ...
}
```

Branch-scoped execution is explicit; the package does not expose a persistent
current-branch session state.

## Write queue support

The driver supports the bounded write queue via DSN options:

- `write_queue_enabled`
- `write_queue_capacity`
- `write_queue_default_timeout_ms`
- `write_queue_group_commit`
- `write_queue_max_batch`
- `write_queue_max_group_delay_us`

Queue options are passed as query parameters in the driver DSN:

```go
db, err := sql.Open("decentdb", "file:demo.ddb?write_queue_enabled=true&write_queue_capacity=128&write_queue_default_timeout_ms=1000")
if err != nil {
    log.Fatal(err)
}
```

With a queue-enabled connection, write SQL (for example `INSERT`, `UPDATE`, `CREATE`) is routed through
`ddb_db_execute_queued` automatically via `ExecContext`/`Exec`.

For explicit queued execution, the direct helper is available on the custom binding type:

```go
dbDirect, err := decentdb.OpenDirect("demo.ddb")
if err != nil { ... }
rows, err := dbDirect.ExecQueued(context.Background(), "INSERT INTO users(name) VALUES ($1)", "Alice")
if err != nil { ... }
_ = rows
```

Queue counters can be read through:

```go
metrics, err := dbDirect.WriteQueueMetrics()
```

If write queue mode is not configured, these helpers return `ErrQueueClosed`.

where `dbDirect` is the custom binding type returned by `OpenDirect(...)` or a direct queue-enabled handle.

## Reactive subscriptions

Direct handles expose reactive watches:

```go
watch, err := dbDirect.WatchQueryJson("SELECT id, name FROM users ORDER BY id", nil)
if err != nil { ... }
defer watch.Close()

event, ok, err := watch.Next(time.Second)
if err != nil { ... }
if ok && event["type"] == "initial" {
    // initial rows are in the JSON event payload
}
```

Use `WatchTableJson`, `WatchRangeJson`, `WatchQueryJson`, or
`ChangeStreamJson`. `Watch.NextJson` returns the raw event JSON when callers
prefer to decode into their own structs.

## Validation

Run the Go binding test suite, including the strict cgo pointer checker:

```bash
cargo build -p decentdb --release
go test ./...
GOEXPERIMENT=cgocheck2 go test ./...
```

The cgo linker searches the release target first when it exists, so rebuild the
release native library before running the full suite after C ABI changes.

## Benchmark

Run the fair DecentDB vs SQLite benchmark:

```bash
cargo build -p decentdb --release
go run ./benchmarks/bench_fetch/main.go --count 100000 --point-reads 5000 --fetchmany-batch 1024 --db-prefix go_bench_fetch
```

Supported options:

- `--engine=all|decentdb|sqlite`
- `--count`
- `--point-reads`
- `--fetchmany-batch`
- `--point-seed`
- `--db-prefix` (DecentDB writes `.ddb`, SQLite writes `.db`)
- `--keep-db`

## Windows

Go's cgo toolchain on Windows uses MinGW-w64, while the release native library
is MSVC-built. Build the GNU-target DLL and link Go against it:

```powershell
rustup target add x86_64-pc-windows-gnu
# Requires MinGW-w64 gcc/clang on PATH (for example MSYS2 UCRT64).
$env:LIBCLANG_PATH = "C:\msys64\ucrt64\bin"
cargo build --release -p decentdb --target x86_64-pc-windows-gnu
$env:CGO_ENABLED = "1"
$env:CC = "gcc"
$env:CGO_LDFLAGS = "-LC:/path/to/decentdb/target/x86_64-pc-windows-gnu/release"
$env:PATH = "C:\msys64\ucrt64\bin;C:\path\to\target\x86_64-pc-windows-gnu\release;$env:PATH"
go test ./...
```

`file:C:\path\to\db.ddb` DSNs are supported directly; the driver does not
treat the drive letter as a URL scheme.
