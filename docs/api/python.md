# Python bindings

DecentDB ships in-tree Python bindings under `bindings/python/`.

## Package surfaces

The Python tree currently includes:

- `decentdb` — a DB-API 2.0 driver
- `decentdb_sqlalchemy` — a SQLAlchemy 2.x dialect
- import tools exposed as `decentdb-sqlite-import` and
  `decentdb-pgbak-import`

The source of truth for the packaged Python surface lives in:

```text
bindings/python/decentdb/
bindings/python/decentdb_sqlalchemy/
bindings/python/tests/
```

## C ABI coverage

The Python binding declares the C ABI functions used by the packaged DB-API,
metadata, maintenance, and fast-path surfaces. Performance-critical paths
(batch execution, fused bind+step, re-execute, zero-copy row views) are
accelerated by the `_fastdecode.c` C extension when available, falling back to
ctypes otherwise.

The DB-API layer also declares the C ABI write-queue entry points. Queue
configuration can be passed through `connect(...)`, and queued execution is
available as `Connection.execute_queued(...)` or `Cursor.execute_queued(...)`.

## Install the packaged Python binding

For application development, prefer the packaged `decentdb` Python binding
instead of calling the raw FFI validation script directly.

```bash
python3 -m pip install decentdb
# or with one of the optional integrations
python3 -m pip install 'decentdb[sqlalchemy]'
python3 -m pip install 'decentdb[tools]'
python3 -m pip install 'decentdb[numpy]'
python3 -m pip install 'decentdb[all]'
```

The PyPI wheels are self-contained: they bundle the platform native library in
`decentdb/_native/` and the compiled `_fastdecode` accelerator. Supported wheel
targets are Linux x86_64/aarch64 (`manylinux_2_28`), macOS x86_64/arm64, and
Windows x86_64 for CPython 3.12–3.15. The core package has no mandatory
third-party dependencies; `SQLAlchemy`, `rich`, and `numpy` live behind the
extras above.

To override the bundled library, point `DECENTDB_NATIVE_LIB` at a specific
shared library:

```bash
DECENTDB_NATIVE_LIB=/path/to/libdecentdb.so python3 app.py
```

The Python package checks the native C ABI at load time. A mismatched native
library raises a clear error naming the package version, the library path, and
both ABI versions instead of failing later with an `AttributeError`.

Source installs (the sdist) do not bundle a native library. They keep the pure
`ctypes` driver and therefore need `DECENTDB_NATIVE_LIB` or a DecentDB release
bundle that includes the shared library:

```bash
python3 -m pip install --no-binary decentdb decentdb
```

For development from a checkout use an editable install instead:

```bash
python3 -m pip install -e 'bindings/python[test]'
```

## Connecting to a database

```python
import decentdb

# Open or create (default)
conn = decentdb.connect("/path/to/data.ddb")

# Create only — raises DatabaseError if file exists
conn = decentdb.connect("/path/to/data.ddb", mode="create")

# Open only — raises DatabaseError if file doesn't exist
conn = decentdb.connect("/path/to/data.ddb", mode="open")

# Or use Connection directly
conn = decentdb.Connection("/path/to/data.ddb", mode="open_or_create", stmt_cache_size=256)

# Pass native open options when you need profiles or low-level knobs
conn = decentdb.connect(
    "/path/to/data.ddb",
    options="profile=embedded_fast;cache_size=64MB",
)
```

### Cross-Process WAL Coordination

Local on-disk databases use cross-process WAL coordination by default when the
native VFS supports file locks. Pass explicit options when a Python application,
CLI helper, or background worker must fail instead of running without the
coordination sidecar:

```python
conn = decentdb.connect(
    "/path/to/data.ddb",
    process_coordination="required",
    process_coordination_timeout_ms=30_000,
)

coordination = conn.execute("SELECT * FROM sys.process_coordination").fetchone()
```

Supported modes are `"auto"`, `"required"`, and `"single_process_unsafe"`.

Under coordination, autocommit calls serialize with other processes, bounded
by the configured timeout. A read-only `BEGIN; SELECT ...; COMMIT;` transaction
does not take the writer lock. A write-first transaction takes it on its first
write, refreshing its snapshot so concurrent `BEGIN; INSERT; COMMIT;` workers
serialize cleanly. If a transaction has already read before another process
commits, the first write raises a retryable transaction-conflict error instead
of overwriting that commit. Waiting past the timeout raises a retryable busy
error. If WAL refresh cannot safely proceed while local readers are active, the
write merges new versions or raises a retryable busy error before writing WAL.
In these failure cases the transaction is not acknowledged as committed; roll
it back and retry.

### Write Queue

```python
conn = decentdb.connect(
    "/path/to/data.ddb",
    write_queue_enabled=True,
    write_queue_capacity=128,
    write_queue_default_timeout_ms=1000,
    write_queue_group_commit=True,
)

conn.execute_queued(
    "INSERT INTO events (id, name) VALUES (?, ?)",
    (1, "queued"),
)

metrics = conn.write_queue_metrics()
```

Queued writes preserve DecentDB's one-writer model and use strict group commit
without weakening default durable acknowledgement semantics.
The Python keyword `write_queue_group_commit` maps to the native
`write_queue_strict_group_commit` option.

### Reactive Subscriptions

Python exposes reactive watch handles over the C ABI JSON event stream:

```python
conn = decentdb.connect("/tmp/app.ddb")
conn.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")

watch = conn.watch_query("SELECT id, name FROM items ORDER BY id")
initial = watch.next(timeout_ms=1000)      # {"type": "initial", ...}

conn.execute("INSERT INTO items VALUES (?, ?)", (1, "Ada"))
event = watch.next(timeout_ms=1000)        # {"type": "invalidate", ...}

watch.close()
```

Available helpers are `watch_table(...)`, `watch_range(...)`,
`watch_query(...)`, and `change_stream(...)`. `Watch.next(...)` returns `None`
on timeout; `Watch.next_json(...)` returns the raw event JSON.

## Executing queries

```python
cur = conn.cursor()

# DDL
cur.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
conn.commit()

# Insert with parameters
cur.execute("INSERT INTO users (name) VALUES (?)", ["Alice"])

# Select
cur.execute("SELECT id, name FROM users WHERE id = ?", [1])
row = cur.fetchone()  # (1, "Alice")
rows = cur.fetchall() # [(1, "Alice"), ...]

# Many inserts (autocommit by default: wrap in a transaction for bulk loads)
cur.executemany(
    "INSERT INTO users (name) VALUES (?)",
    [["Bob"], ["Carol"], ["Dave"]]
)
conn.commit()
```

`executemany` runs in the driver's default autocommit mode, so each row is its
own implicit transaction. For large batches start an explicit transaction
(`conn.begin_transaction()` / `BEGIN`) and commit once at the end. Typed fast
paths validate each row first: rows with `None` or mixed types fall back to
generic bound execution instead of raising `TypeError`, and integer-only rows
are never bound as `FLOAT64`.

For sqlite3-style convenience, `Connection.execute(...)` creates and returns a
fresh cursor on each call. Keeping multiple returned cursors alive at once is
supported; later `Connection.execute(...)` calls do not invalidate earlier
result objects.

## Transactions

```python
# Using methods
conn.begin_transaction()
cur.execute("UPDATE users SET name = ? WHERE id = ?", ["Bob", 1])
conn.commit()

# Using context manager
with conn:
    cur.execute("UPDATE users SET name = ? WHERE id = ?", ["Carol", 2])

# Check transaction state (queries the engine)
if conn.in_transaction:
    conn.rollback()
```

## Schema introspection

```python
# Tables
tables = conn.list_tables()               # ["users", "orders"]
cols = conn.get_table_columns("users")    # [{"name": "id", "type": "INT64", ...}, ...]
ddl = conn.get_table_ddl("users")         # "CREATE TABLE users (id INTEGER PRIMARY KEY, ...)"

# Indexes
indexes = conn.list_indexes()             # [{"name": "idx_users_name", ...}, ...]

# Views
views = conn.list_views()                 # ["v_active_users", ...]
view_ddl = conn.get_view_ddl("v_active_users")

# Triggers
triggers = conn.list_triggers()           # [...]

# Stable tooling metadata
metadata = conn.get_tooling_metadata()
contract = conn.describe_query_contract(
    "SELECT id, name FROM users WHERE id = $1"
)
```

## Version introspection

```python
abi = decentdb.abi_version()        # e.g. 7
ver = decentdb.engine_version()     # e.g. "3.1.0"
```

## Native Result Types

The DB-API layer decodes semantic column values from the C ABI into Python
domain objects:

| DecentDB type | Python result value |
|---------------|---------------------|
| `ENUM` | `decentdb.EnumValue(type_id, label_id)` |
| `IPADDR` / `INET` | `ipaddress.IPv4Address` or `ipaddress.IPv6Address` |
| `CIDR` | `ipaddress.IPv4Network` or `ipaddress.IPv6Network` |
| `DATE` | `datetime.date` |
| `TIME` | `datetime.time` |
| `TIMESTAMPTZ` | timezone-aware `datetime.datetime` in UTC |
| `INTERVAL` | `decentdb.IntervalValue(months, days, micros)` |
| `MACADDR` / `MACADDR8` | canonical lowercase `str` |

String parameters can be used for semantic columns when the target column type
is known from SQL, such as inserting `'2001:db8::/32'` into `CIDR` or `'paid'`
into an inline enum column.

## Maintenance

```python
conn.checkpoint()                      # Fold committed WAL frames into the database file
conn.save_as("/path/to/backup.ddb")   # Online backup
decentdb.evict_shared_wal("/path/to/data.ddb")  # Evict shared WAL
```

## SQLAlchemy

Register the dialect and use standard SQLAlchemy 2.x:

```python
from sqlalchemy import create_engine, Column, Integer, String, Numeric, Uuid, DateTime
from sqlalchemy.orm import Session, declarative_base, select

engine = create_engine("decentdb:///path/to/data.ddb")
Base = declarative_base()

class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    name = Column(String)
    balance = Column(Numeric(10, 2))  # Maps to DECIMAL
    created = Column(DateTime)         # Maps to TIMESTAMP (microsecond precision)
    token = Column(Uuid)               # Maps to UUID

Base.metadata.create_all(engine)

with Session(engine) as session:
    session.add(User(id=1, name="Alice"))
    session.commit()

with Session(engine) as session:
    user = session.execute(select(User)).scalar_one()
```

### Type mappings

| SQLAlchemy type | DecentDB type | Notes |
|----------------|---------------|-------|
| `Integer`/`BigInteger` | `INT64` | |
| `Float` | `FLOAT64` | |
| `Boolean` | `BOOL` | |
| `String`/`Text` | `TEXT` | |
| `Numeric` | `DECIMAL` | Preserves precision/scale |
| `LargeBinary` | `BLOB` | |
| `Date` | `DATE` | Stored as day count |
| `DateTime` | `TIMESTAMP` | Microsecond precision |
| `DateTime(timezone=True)` | `TIMESTAMPTZ` | Normalized to UTC |
| `Time` | `TIME` | Stored as microsecond-of-day |
| `Uuid` | `UUID` | Native 128-bit UUID |

## Work on the package locally

```bash
python3 -m pip install -e bindings/python
pytest -q bindings/python/tests
```

## Run the C ABI validation suite

The repository also keeps a direct native validation path under
`tests/bindings/python/test_ffi.py`.

```bash
cargo build -p decentdb
python3 tests/bindings/python/test_ffi.py
```

Override the native library path if needed:

```bash
DECENTDB_NATIVE_LIB=/path/to/libdecentdb.so python3 tests/bindings/python/test_ffi.py
```

See `bindings/python/README.md` for higher-level usage examples with DB-API and
SQLAlchemy.

### Read-only connections

`decentdb.connect(path, read_only=True)` opens a read-only handle. Queries and
metadata reads work; write SQL fails with a `ProgrammingError` containing
`database is read-only`.

## Multi-process writers and retryable errors

When multiple OS processes open the same database with
`process_coordination="required"`, DecentDB serializes writers via the `.coord`
sidecar file and raises structured, retryable errors on contention or snapshot
conflicts:

- `decentdb.BusyError` (subclass of `OperationalError`): writer lock wait timed
  out (`busy_timeout_ms` / `process_coordination_timeout_ms`), or a WAL refresh
  was deferred by active local readers.
- `decentdb.TransactionConflictError` (subclass of `OperationalError`): a
  deferred read-then-write transaction observed that another process committed
  after its snapshot was read (`subcode="transaction.conflict"`,
  `sqlstate="40001"`).
- `err.is_retryable` property and `decentdb.is_retryable_error(exc)` helper
  reliably distinguish transient contention errors from permanent failures such
  as `IntegrityError` or `ProgrammingError`.

`busy_timeout_ms` is accepted on `decentdb.connect(...)` as an alias for
`process_coordination_timeout_ms`.

### `BEGIN IMMEDIATE` and retry helpers

`BEGIN IMMEDIATE` (and `BEGIN EXCLUSIVE`) acquires the cross-process writer
lock at `BEGIN` before taking the snapshot, eliminating read-then-write
snapshot conflicts:

```python
import decentdb

conn = decentdb.connect(
    "app.ddb",
    process_coordination="required",
    busy_timeout_ms=5_000,
)

# Single-shot immediate transaction context manager
with conn.immediate_transaction():
    balance = conn.execute("SELECT cents FROM ledger WHERE id = 1").fetchone()[0]
    conn.execute("UPDATE ledger SET cents = ? WHERE id = 1", (balance + 10,))

# Automatic rollback + jittered exponential backoff on retryable errors
def transfer(c):
    c.execute("INSERT INTO ledger(id, cents) VALUES (?, ?)", (100, 25))

conn.retrying_transaction(transfer, max_attempts=20, timeout=30.0)
# Module-level equivalent:
decentdb.run_in_transaction(conn, transfer, max_attempts=20, timeout=30.0)
```

Failed `commit()` and `rollback()` calls leave the connection usable without
closing or reopening. Non-retryable errors (`IntegrityError`, SQL errors,
corruption) are rolled back and re-raised immediately by `retrying_transaction`.
