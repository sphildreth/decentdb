# decentdb

`decentdb` is the Rust-native embedded relational database engine behind
[DecentDB](https://github.com/sphildreth/decentdb). It provides durable ACID
writes, snapshot-isolation reads, a stable C ABI, and optional Lua extensions.

## Install

```bash
cargo add decentdb
```

Rust 1.100.1 or newer is required.

## Quick start

```rust
use decentdb::{Db, DbConfig};

fn main() -> decentdb::Result<()> {
    let db = Db::create("example.ddb", DbConfig::default())?;
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")?;
    db.execute("INSERT INTO items (id, name) VALUES (1, 'first')")?;

    let result = db.execute("SELECT id, name FROM items ORDER BY id")?;
    for row in result.rows() {
        println!("{:?}", row.values());
    }
    Ok(())
}
```

Use `Db::open` for an existing database and `Db::open_or_create` when the
application should create the file on first use.

## Features

- **Default:** `lua-extensions` (vendored Lua 5.4)
- `bench-internals` and `fuzz-internals` are test-only surfaces.

Disable default features with `cargo add decentdb --no-default-features` when
Lua extensions are not needed.

## Documentation

- [API documentation](https://docs.rs/decentdb)
- [Project README](https://github.com/sphildreth/decentdb)
- [SQL reference](https://decentdb.org/user-guide/sql-reference/)
- [Benchmark methodology](https://decentdb.org/user-guide/benchmark-methodology/)

## License

Apache-2.0. See [LICENSE](LICENSE).
