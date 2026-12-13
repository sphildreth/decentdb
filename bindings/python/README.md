# DecentDB Python Bindings

## Install

```bash
python3 -m pip install decentdb
# optional integrations
python3 -m pip install 'decentdb[sqlalchemy]'
python3 -m pip install 'decentdb[tools]'
python3 -m pip install 'decentdb[numpy]'
python3 -m pip install 'decentdb[all]'
```

The published wheels bundle the platform native library in
`decentdb/_native/` and the compiled `_fastdecode` accelerator, so `pip install
decentdb` needs no Rust toolchain and no manual native-library download. Core
installs have zero mandatory third-party dependencies.

Supported wheel targets are Linux x86_64/aarch64 (`manylinux_2_28`), macOS
x86_64/arm64, and Windows x86_64 for CPython 3.12–3.15. Source distributions
keep the pure `ctypes` driver and need `DECENTDB_NATIVE_LIB` or a release bundle
that includes the native library.

To override the bundled library:

```bash
DECENTDB_NATIVE_LIB=/path/to/libdecentdb.so python3 app.py
```

For development from a checkout:

```bash
python3 -m pip install -e 'bindings/python[test]'
```

The driver validates the native C ABI when it loads and reports a clear error
when the Python package and native library versions do not match.

## What is included

This package provides:
1. `decentdb`: A DB-API 2.0 compliant driver for DecentDB. Like `sqlite3`,
   `Connection.execute(...)` returns a new cursor for each call.
2. `decentdb_sqlalchemy`: A SQLAlchemy 2.x dialect.

## Usage

```python
import sqlalchemy
from sqlalchemy import create_engine

# Use the decentdb dialect
engine = create_engine("decentdb+pysql:////path/to/database.ddb")

with engine.connect() as conn:
    conn.execute(sqlalchemy.text("CREATE TABLE IF NOT EXISTS users (id INT, name TEXT)"))
    conn.execute(sqlalchemy.text("INSERT INTO users VALUES (1, 'Alice')"))
    conn.commit()

    result = conn.execute(sqlalchemy.text("SELECT * FROM users"))
    for row in result:
        print(row)
```

## Transactions and bulk inserts

The Python driver is in autocommit mode by default, so every statement (and
every row executed by `Cursor.executemany`) is committed by its own implicit
transaction. For bulk inserts, wrap the batch in an explicit transaction so the
commit/WAL sync cost is amortized:

```python
conn = decentdb.connect("data.ddb")
cur = conn.cursor()
cur.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER, val TEXT)")
cur.execute("BEGIN")
cur.executemany("INSERT INTO t VALUES (?, ?)", [(i, f"v{i}") for i in range(100_000)])
conn.commit()
```

`executemany` chooses native typed batches only after validating every row
against the batch signature. Rows with `None` or mixed types fall back to
generic bound execution rather than raising `TypeError`, and integer-only rows
are never coerced to `FLOAT64`.

## Semantic result values

The DB-API driver decodes semantic native types directly:

- `ENUM` -> `decentdb.EnumValue(type_id, label_id)`
- `IPADDR` / `INET` -> `ipaddress` address objects
- `CIDR` -> `ipaddress` network objects
- `DATE`, `TIME`, `TIMESTAMPTZ` -> `datetime.date`, `datetime.time`, and
  timezone-aware UTC `datetime.datetime`
- `INTERVAL` -> `decentdb.IntervalValue(months, days, micros)`
- `MACADDR` / `MACADDR8` -> canonical lowercase `str`

SQLAlchemy `Date`, `Time`, and `DateTime(timezone=True)` now compile to the
native `DATE`, `TIME`, and `TIMESTAMPTZ` column types.

## Concurrency Model

DecentDB operates as an embedded database with the following concurrency model:
- **Single Writer**: Only one connection can write to the database at a time.
- **Multiple Readers**: Multiple connections can read simultaneously (Snapshot Isolation).
- **Process Model**: Local on-disk databases coordinate native OS processes through the WAL coordination sidecar when the VFS supports file locks.

Use `process_coordination="required"` when multi-process safety is required:

```python
with connect(
    "app.ddb",
    process_coordination="required",
    process_coordination_timeout_ms=30_000,
) as con:
    print(con.execute("SELECT * FROM sys.process_coordination").fetchone())
```

## Bounded Write Queue (DDB v3)

Python now exposes write-queue execution through both low-level C bindings and the DB-API path.

```python
from decentdb import connect

with connect(
    "queue_demo.ddb",
    write_queue_enabled=True,
    write_queue_capacity=128,
    write_queue_default_timeout_ms=500,
    write_queue_group_commit=True,
) as con:
    con.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, payload TEXT)")
    con.execute_queued(
        "INSERT INTO events(id, payload) VALUES (?, ?)",
        (1, "queued"),
        timeout_ms=250,
    )
    metrics = con.write_queue_metrics()
    print(metrics["admitted"], metrics["committed"])
```

`write_queue_default_timeout_ms` can be omitted to use the engine default; pass
`DDB_WRITE_QUEUE_TIMEOUT_DEFAULT` to leave a single `execute_queued` call at the native
default.

- `write_queue_enabled`
  Enables queued writer mode for the connection.
- `write_queue_capacity`
  Maximum in-flight queued write entries.
- `write_queue_group_commit`
  Enables queue grouping for durable batching behavior.
- `write_queue_max_batch`
  Maximum statements per commit group.
- `write_queue_max_group_delay_us`
  Maximum delay before a partial batch is forced to commit.
- `write_queue_default_timeout_ms`
  Default timeout applied by direct queued API calls when no explicit timeout is passed.

## Reactive Subscriptions

Python exposes watch handles for committed-state reactive updates:

```python
with connect("reactive_demo.ddb") as con:
    con.execute("CREATE TABLE IF NOT EXISTS events(id INT64 PRIMARY KEY, payload TEXT)")
    watch = con.watch_query("SELECT id, payload FROM events ORDER BY id")
    print(watch.next(timeout_ms=1000))  # initial event

    con.execute("INSERT INTO events VALUES (?, ?)", (1, "created"))
    print(watch.next(timeout_ms=1000))  # invalidation event
    watch.close()
```

Use `watch_table`, `watch_range`, `watch_query`, and `change_stream` for table,
range, query, and ordered change-stream events. `Watch.next` returns `None` on
timeout.

## Benchmarks

To run the fetch benchmark:
```bash
python benchmarks/bench_fetch.py
```

## SQLite Import

Convert an existing SQLite database file into a DecentDB database file:

```bash
decentdb-sqlite-import /path/to/input.sqlite /path/to/output.decentdb
```

By default, identifiers are normalized to lowercase so you can query without quoting (Postgres-style).

To preserve original SQLite casing (requires quoting identifiers in SQL):

```bash
decentdb-sqlite-import --preserve-case /path/to/input.sqlite /path/to/output.decentdb
```

To overwrite an existing destination:

```bash
decentdb-sqlite-import --overwrite /path/to/input.sqlite /path/to/output.decentdb
```

Write a machine-readable conversion report:

```bash
decentdb-sqlite-import /path/to/input.sqlite /path/to/output.decentdb --report-json report.json
```

Or to stdout:

```bash
decentdb-sqlite-import /path/to/input.sqlite /path/to/output.decentdb --report-json -
```

## Statement Cache Statistics

Connections expose `stmt_cache_stats` as a read-only dictionary with:

- `hits`
- `misses`
- `size`
- `capacity`

Low hit rates usually mean SQL strings are being built with embedded literals
instead of parameters. Prefer parameterized queries so prepared statements can
be reused.

On `Connection.close()`, DecentDB emits `decentdb.PerformanceWarning` when the
statement cache sees at least 100 lookups and the hit rate stays below 50%.
