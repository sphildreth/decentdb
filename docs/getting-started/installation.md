# Installation

## Rust crate

The engine is published as the [`decentdb`](https://crates.io/crates/decentdb)
crate. API documentation is available on
[docs.rs](https://docs.rs/decentdb).

!!! note "Version scope"
    This documentation site tracks the `main` branch. The latest published
    crate is **3.1.0**; APIs, CLI commands, and on-disk format changes added
    after that tag are documented here but require the next published release.
    The published surface is on
    [docs.rs](https://docs.rs/decentdb/3.1.0/decentdb/).

```bash
cargo add decentdb
# or pin the current release
cargo add decentdb@3.1.0
```

Rust 1.100.1 or newer is required. Rust applications should depend on the
published crate rather than a Git or path dependency.

Building the crate compiles the bundled PostgreSQL parser and, with default
features, vendored Lua 5.4, so a C/C++ toolchain and libclang are required:

- Debian/Ubuntu: `sudo apt install build-essential clang libclang-dev`
- macOS: install the Xcode Command Line Tools
- Windows: install Visual Studio Build Tools plus LLVM

The default `lua-extensions` feature builds vendored Lua 5.4; use
`--no-default-features` when extensions are not needed (the parser still
requires a native toolchain). The [Rust API reference](../api/rust-api.md) and
[crate README](https://github.com/sphildreth/decentdb/blob/main/crates/decentdb/README.md)
cover opening a database and executing SQL.

## Python package

The Python driver is published to PyPI as `decentdb`:

```bash
python3 -m pip install decentdb
```

Wheels bundle the native engine and the `_fastdecode` accelerator for Linux
x86_64/aarch64, macOS x86_64/arm64, and Windows x86_64 on CPython 3.12+; no
Rust toolchain is required. Optional integrations are extras:

```bash
python3 -m pip install 'decentdb[sqlalchemy]'  # SQLAlchemy 2.x dialect
python3 -m pip install 'decentdb[tools]'       # Rich progress for import tools
python3 -m pip install 'decentdb[numpy]'       # NumPy columnar interop
```

Source distributions keep the pure `ctypes` driver and need
`DECENTDB_NATIVE_LIB` or a release bundle that includes the native library. See
the [Python API reference](../api/python.md) for details.

## Prefer prebuilt releases

GitHub Releases publish native archives for:

- `decentdb-<tag>-Linux-x64.tar.gz`
- `decentdb-<tag>-Linux-arm64.tar.gz`
- `decentdb-<tag>-macOS-x64.tar.gz`
- `decentdb-<tag>-macOS-arm64.tar.gz`
- `decentdb-<tag>-Windows-x64.zip`

For Dart/Flutter desktop consumers, Releases also publish native-library-only
archives:

- `decentdb-dart-native-<tag>-Linux-x64.tar.gz`
- `decentdb-dart-native-<tag>-Linux-arm64.tar.gz`
- `decentdb-dart-native-<tag>-macOS-x64.tar.gz`
- `decentdb-dart-native-<tag>-macOS-arm64.tar.gz`
- `decentdb-dart-native-<tag>-Windows-x64.zip`

The main `decentdb-<tag>-...` archives contain the CLI plus the native shared
library used by bindings. The `decentdb-dart-native-<tag>-...` archives contain
only the shared library for Flutter/Dart desktop packaging. Extract the archive
that matches your use case and place `decentdb` (or `decentdb.exe`) on your
`PATH` when you install the full CLI archive.

Check the [release page](https://github.com/sphildreth/decentdb/releases) for
the assets attached to a specific tag. If an archive is unavailable for a
release, build from source below or consume the published Rust crate.

## Build from source

### 1. Install Rust

Follow the official Rust installation guide at [rustup.rs](https://rustup.rs).

### 2. Clone the repository

```bash
git clone https://github.com/sphildreth/decentdb.git
cd decentdb
```

### 3. Build the workspace

```bash
cargo build --workspace
```

### 4. Install the CLI (optional)

```bash
cargo install --path crates/decentdb-cli
```

### 5. Verify the CLI

```bash
decentdb --help
```

If you did not install the CLI, you can also run the debug binary directly:

```bash
./target/debug/decentdb --help
```

## Native library for bindings

Build the core crate to produce the shared library used by bindings:

```bash
cargo build -p decentdb
```

That produces:

- Linux: `target/debug/libdecentdb.so`
- macOS: `target/debug/libdecentdb.dylib`
- Windows: `target/debug/decentdb.dll`

See the binding-specific docs for higher-level usage:

- [.NET](../api/dotnet.md)
- [Go](../api/go.md)
- [Python](../api/python.md)
- [Node](../api/node.md)
- [Dart](../api/dart.md)
- [JDBC](../api/jdbc.md)
