# DecentDB for Python

**DecentDB** is a fast, durable, Rust-native embedded relational SQL database—built for Python applications that want single-file simplicity with strict Postgres-inspired SQL, high-throughput NumPy columnar I/O, built-in full-text search, and zero server administration.

- **Zero mandatory dependencies**: `pip install decentdb` ships self-contained wheels bundling the compiled Rust engine and the C `_fastdecode` row accelerator. No Rust toolchain required.
- **Familiar Python APIs**: Full **DB-API 2.0** driver (`decentdb`) plus an optional **SQLAlchemy 2.x** dialect (`decentdb[sqlalchemy]`).
- **Built for Python data & analytics**: Native columnar APIs (`Cursor.fetchnumpy()`, `Cursor.fetch_columns()`, `Cursor.insert_columns()`) bypass per-row Python tuple allocation—delivering **~8x faster** NumPy reads and **~3.4x faster** columnar bulk ingest compared to `sqlite3` under matched durable WAL settings.
- **Durable ACID storage**: Write-Ahead Logging (WAL) with strict fsync durability, snapshot isolation for concurrent readers, optional OS multi-process coordination, and compact on-disk files (typically 20–30% smaller than SQLite).
- **Rich SQL & native types**: Postgres-style SQL with window functions, recursive CTEs, `RETURNING`, `UPSERT`, statistical aggregates, BM25 full-text search, and trigram substring indexes—plus native `DATE`, `TIME`, `TIMESTAMPTZ`, `INTERVAL`, `ENUM`, `INET`/`CIDR`, and `MACADDR` decoded directly into Python objects (`datetime`, `ipaddress`, etc.).
- **Modern embedded ergonomics**: Bounded write queue with group commit, committed-state reactive subscriptions (`watch_query`, `watch_table`, `change_stream`), and built-in CLI importers from SQLite and PostgreSQL dumps.

---

## Install

```bash
pip install decentdb

# Optional extras
pip install "decentdb[numpy]"       # NumPy columnar fetch/ingest helpers
pip install "decentdb[sqlalchemy]"  # SQLAlchemy 2.x dialect
pip install "decentdb[tools]"       # Rich CLI import tooling
pip install "decentdb[all]"         # Everything
```

Prebuilt wheels are published for Linux (x86_64, aarch64 / manylinux_2_28), macOS (x86_64, arm64), and Windows (x86_64) on CPython 3.12–3.15. Source installs keep the pure-`ctypes` driver and require `DECENTDB_NATIVE_LIB` or a release bundle that includes the native library.

---

## Quick Start

### DB-API 2.0

```python
import decentdb

with decentdb.connect("app.ddb") as conn:
    conn.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
    conn.execute("BEGIN")
    conn.cursor().executemany(
        "INSERT INTO users (id, name) VALUES (?, ?)",
        [(1, "Alice"), (2, "Bob"), (3, "Charlie")],
    )
    conn.commit()

    rows = conn.execute("SELECT id, name FROM users ORDER BY id").fetchall()
    print(rows)  # [(1, 'Alice'), (2, 'Bob'), (3, 'Charlie')]
```

### Fast NumPy Columnar I/O

Move 100k+ numeric rows directly between DecentDB and NumPy arrays without constructing Python row tuples (columns with NULLs are returned as `numpy.ma.MaskedArray`):

```python
import numpy as np
import decentdb

with decentdb.connect("metrics.ddb") as conn:
    conn.execute("CREATE TABLE readings (ts INTEGER, sensor_id INTEGER, value REAL)")
    cur = conn.cursor()

    conn.execute("BEGIN")
    cur.insert_columns(
        "readings",
        {
            "ts": np.arange(100_000, dtype=np.int64),
            "sensor_id": np.arange(100_000, dtype=np.int64) % 64,
            "value": np.linspace(0.0, 100.0, 100_000, dtype=np.float64),
        },
    )
    conn.commit()

    cur.execute("SELECT ts, sensor_id, value FROM readings WHERE sensor_id = ?", (7,))
    cols = cur.fetchnumpy()  # dict[str, np.ndarray | np.ma.MaskedArray]
    print(cols["value"].mean())
```

### SQLAlchemy 2.x

```python
from sqlalchemy import create_engine, text

engine = create_engine("decentdb+pysql:////path/to/app.ddb")

with engine.begin() as conn:
    conn.execute(text("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, label TEXT)"))
    conn.execute(text("INSERT INTO items VALUES (:id, :label)"), {"id": 1, "label": "widget"})

with engine.connect() as conn:
    print(conn.execute(text("SELECT id, label FROM items")).all())
```

### Reactive Subscriptions

Subscribe to committed changes on a table, key range, query, or ordered change stream:

```python
with decentdb.connect("events.ddb") as conn:
    conn.execute("CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, payload TEXT)")
    watch = conn.watch_query("SELECT id, payload FROM events ORDER BY id")
    print(watch.next(timeout_ms=1000))  # initial snapshot event

    conn.execute("INSERT INTO events VALUES (?, ?)", (1, "created"))
    print(watch.next(timeout_ms=1000))  # committed invalidation event
    watch.close()
```

### Migrate Existing Databases

Convert an existing SQLite database or PostgreSQL backup into a DecentDB file in one command:

```bash
decentdb-sqlite-import input.sqlite output.ddb
decentdb-pgbak-import dump.sql output.ddb
```

---

## Key Capabilities

| Area | Details |
| --- | --- |
| Concurrency | Single writer + multiple concurrent snapshot-isolated readers; optional multi-process WAL coordination (`process_coordination="required"`, `busy_timeout_ms`), `BEGIN IMMEDIATE`, `BusyError`/`TransactionConflictError` with `is_retryable`, `conn.immediate_transaction()`, `conn.retrying_transaction()`, and bounded write queue with group commit (`write_queue_enabled=True`) |
| Native Types | `INTEGER`, `REAL`, `TEXT`, `BLOB`, `BOOLEAN`, `DECIMAL`, `UUID`, `DATE`, `TIME`, `TIMESTAMPTZ`, `INTERVAL`, `ENUM`, `INET`/`CIDR`, `MACADDR` |
| Indexing & Search | B+Tree indexes, composite & partial indexes, built-in BM25 full-text search, trigram indexes for fast `LIKE '%substr%'` queries |
| SQL Features | Joins, CTEs & recursive CTEs, window functions (`ROW_NUMBER`, `RANK`, `LAG`, moving frames), `RETURNING`, `ON CONFLICT` upsert, views, triggers, statistical aggregates |
| License | Apache-2.0 |

---

## Documentation & Links

- **Documentation**: <https://decentdb.org>
- **Source Code**: <https://github.com/sphildreth/decentdb>
- **Changelog**: <https://github.com/sphildreth/decentdb/blob/main/docs/about/changelog.md>
- **Issue Tracker**: <https://hamstik.com/t/sph/projects/DDB>
