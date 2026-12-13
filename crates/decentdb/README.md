# decentdb

`decentdb` is the Rust-native embedded relational database engine behind
[DecentDB](https://github.com/sphildreth/decentdb). It provides durable ACID
writes, snapshot-isolation reads, a stable C ABI, and optional Lua extensions.

## Install

```bash
cargo add decentdb
# or pin the current release
cargo add decentdb@3.0.0
```

Rust 1.100.1 or newer is required. The crate is published on
[crates.io](https://crates.io/crates/decentdb) and documented on
[docs.rs](https://docs.rs/decentdb). Depend on the published crate rather than a
Git or path dependency in applications.

Building the crate compiles the bundled PostgreSQL parser and, with default
features, vendored Lua 5.4. Install a C/C++ toolchain and libclang before
building: on Debian/Ubuntu `build-essential clang libclang-dev`, on macOS the
Xcode Command Line Tools, and on Windows Visual Studio Build Tools plus LLVM.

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

| Feature | Default | Purpose |
|---|---|---|
| `lua-extensions` | yes | Vendored Lua 5.4 extension runtime |
| `bench-internals` | no | Benchmark-only internals |
| `fuzz-internals` | no | Fuzz-target internals |
| `test-internals` | no | In-tree testing internals |

Disable default features with `cargo add decentdb --no-default-features` when
Lua extensions are not needed.

## Documentation

- [API documentation](https://docs.rs/decentdb)
- [Project README](https://github.com/sphildreth/decentdb)
- [SQL reference](https://decentdb.org/user-guide/sql-reference/)
- [Rust API reference](https://decentdb.org/api/rust-api/)
- [Benchmark methodology](https://decentdb.org/user-guide/benchmark-methodology/)

## License

Apache-2.0. See [LICENSE](LICENSE).
