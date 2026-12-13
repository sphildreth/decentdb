# Quick Start

This guide will get you up and running with DecentDB in 5 minutes.

## Use from Rust

Add the published crate:

```bash
cargo add decentdb
# or pin the current release
cargo add decentdb@3.1.0
```

Building the crate compiles the bundled PostgreSQL parser and, with default
features, vendored Lua 5.4, so install a C/C++ toolchain and libclang first; see
[Installation](installation.md#rust-crate) for platform commands.

```rust
use decentdb::{Db, DbConfig};

fn main() -> decentdb::Result<()> {
    let db = Db::open(":memory:", DbConfig::default())?;
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")?;
    db.execute("INSERT INTO users (id, name) VALUES (1, 'Alice')")?;

    let rows = db.execute("SELECT id, name FROM users")?;
    assert_eq!(rows.rows().len(), 1);
    Ok(())
}
```

See the [Rust API reference](../api/rust-api.md) for transactions, branching,
security, and reactive subscriptions.

## Use from Python

Install the published driver:

```bash
python3 -m pip install decentdb
```

The wheel bundles the native engine and the `_fastdecode` accelerator; no Rust
toolchain or repository checkout is needed. Optional integrations are extras
such as `decentdb[sqlalchemy]`, `decentdb[tools]`, and `decentdb[numpy]`.

```python
import decentdb

with decentdb.connect("quickstart.ddb") as conn:
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute("INSERT INTO users (name) VALUES ('Alice')")
    row = conn.execute("SELECT id, name FROM users").fetchone()
    print(row)
```

See the [Python API reference](../api/python.md) for DB-API 2.0, SQLAlchemy,
columnar/NumPy fetch, and native library resolution.

## Use the CLI

Install the CLI from a release archive or, from a checkout, with
`cargo install --path crates/decentdb-cli`; see [Installation](installation.md).
Then create your first database:

## Create Your First Database

```bash
# Create a database file (automatically created on first access)
# Note: auto-increment works for a single INT64 PRIMARY KEY column (spelling INT/INTEGER/INT64 doesn’t matter).
decentdb exec --db=myapp.ddb --sql="CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT)"
```

## Insert Data

```bash
# Insert a single row (id is auto-assigned)
decentdb exec --db=myapp.ddb --sql="INSERT INTO users (name, email) VALUES ('Alice', 'alice@example.com')"

# Insert with explicit id
decentdb exec --db=myapp.ddb --sql="INSERT INTO users VALUES (10, 'Bob', 'bob@example.com')"

# Insert with parameters (id auto-assigned)
decentdb exec --db=myapp.ddb --sql="INSERT INTO users (name, email) VALUES (\$1, \$2)" \
  --params=text:Carol --params=text:carol@example.com
```

## Query Data

```bash
# Select all users
decentdb exec --db=myapp.ddb --sql="SELECT * FROM users"

# Select with WHERE clause
decentdb exec --db=myapp.ddb --sql="SELECT * FROM users WHERE id = 1"

# Update a user
decentdb exec --db=myapp.ddb --sql="UPDATE users SET name = 'Alice Smith' WHERE id = 1"

# Delete a user
decentdb exec --db=myapp.ddb --sql="DELETE FROM users WHERE id = 2"
```

## Create Indexes

```bash
# Create a regular index
decentdb exec --db=myapp.ddb --sql="CREATE INDEX idx_users_email ON users(email)"

# Create a trigram index for text search
decentdb exec --db=myapp.ddb --sql="CREATE INDEX idx_users_name_trgm ON users USING trigram(name)"

# Search with trigram index
decentdb exec --db=myapp.ddb --sql="SELECT * FROM users WHERE name LIKE '%ali%'"
```

## Schema Management

```bash
# List all tables
decentdb list-tables --db=myapp.ddb

# Describe a table
decentdb describe --db=myapp.ddb --table=users

# List indexes
decentdb list-indexes --db=myapp.ddb

# Drop a table
decentdb exec --db=myapp.ddb --sql="DROP TABLE users"
```

## Transactions

```bash
# Execute multiple statements atomically
decentdb exec --db=myapp.ddb --sql="BEGIN; INSERT INTO users VALUES (3, 'Carol', 'carol@example.com'); INSERT INTO users VALUES (4, 'Dave', 'dave@example.com'); COMMIT"
```

## Advanced Queries

```bash
# Aggregates and GROUP BY
decentdb exec --db=myapp.ddb --sql="SELECT COUNT(*) FROM users"

# DISTINCT values
decentdb exec --db=myapp.ddb --sql="SELECT DISTINCT name FROM users"

# JOINs
decentdb exec --db=myapp.ddb --sql="SELECT u.name, o.total FROM users u JOIN orders o ON u.id = o.user_id"

# Upsert (insert or update on conflict)
decentdb exec --db=myapp.ddb --sql="INSERT INTO users (id, name) VALUES (1, 'Alice Updated') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"

# INSERT RETURNING (get auto-assigned id)
decentdb exec --db=myapp.ddb --sql="INSERT INTO users (name, email) VALUES ('Eve', 'eve@example.com') RETURNING id"
```

## Bulk Loading

For large datasets, use the bulk load API:

```bash
# Create a CSV file
cat > users.csv << EOF
id,name,email
1,Alice,alice@example.com
2,Bob,bob@example.com
3,Carol,carol@example.com
EOF

# Import the CSV
decentdb import --db=myapp.ddb --table=users --input=users.csv
```

## Checkpoint and Maintenance

```bash
# Force a WAL checkpoint
decentdb checkpoint --db=myapp.ddb

# Get database statistics
decentdb stats --db=myapp.ddb
```

## Next Steps

- Learn about [SQL features](../user-guide/sql-reference.md)
- Understand [data types](../user-guide/data-types.md)
- Optimize performance with [indexes](../user-guide/indexes.md)
- Read the full [API reference](../api/cli-reference.md)

## In-Memory Database

DecentDB supports purely in-memory databases using the `:memory:` connection string:

```rust
use decentdb::{Db, DbConfig};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE cache (key TEXT PRIMARY KEY, value TEXT)")?;
db.execute("INSERT INTO cache VALUES ('answer', '42')")?;
# Ok::<(), decentdb::DbError>(())
```

Each call to `Db::open(":memory:", ...)` creates a **new, isolated** in-memory
database instance. They do not share data, even within the same process.
Detection is case-insensitive (`:memory:`, `:MEMORY:`, `:Memory:` all work).

Note: `mmap` is not supported for in-memory databases, but due to being backed by memory, read and write speeds are virtually instantaneous. In-memory databases do not persist across restarts and are primarily intended for caching or fast unit testing.

### Exporting to Disk (SaveAs)

Use `save_as` to persist an in-memory database to a durable on-disk file:

```rust
use decentdb::{Db, DbConfig};

let db = Db::open(":memory:", DbConfig::default())?;
db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")?;
db.execute("INSERT INTO items (id, name) VALUES (1, 'widget')")?;
db.save_as("/tmp/snapshot.ddb")?;
# Ok::<(), decentdb::DbError>(())
```

The same maintenance operation is exposed by each binding:

| Binding | Method |
|---------|--------|
| Rust | `db.save_as(dest_path)` |
| .NET | `connection.SaveAs(destPath)` |
| Go | `db.SaveAs(destPath)` |
| Node | `db.saveAs(destPath)` |
| Python | `conn.save_as(dest_path)` |
| Dart | `db.saveAs(destPath)` |
