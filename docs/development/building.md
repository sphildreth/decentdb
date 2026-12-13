# Building from Source

This repository contains the DecentDB Rust engine. Application developers
should normally consume the published [`decentdb`](https://crates.io/crates/decentdb)
crate with `cargo add decentdb`; the source-build workflow below is for engine
contributors and native artifacts.

## Prerequisites

- [Rust via rustup](https://rustup.rs)
- A normal platform toolchain capable of building Rust crates with native code
  dependencies (for example `build-essential` on Debian/Ubuntu or Xcode command
  line tools on macOS)

## Repository hygiene

Generated benchmark runs, test coverage, and agent-tool scratch files belong in
ignored local directories, not in git. The repository ignores nested
`TestResults/`, `*.coverage`, `build/bench/**`, `benchmarks/rust-baseline/results/**`,
`.kilo/`, `.kilocode/`, `kilo.jsonc`, and `memories/`.

`scripts/check_tracked_artifacts.py` fails when a generated-artifact glob or a
tracked file above 5 MiB (outside the intentional image/asset allowlist) is
committed. It runs in the pre-commit runner. Keep benchmark outputs under
`.tmp/` or upload them as CI artifacts instead of committing dated reports.
The cleanup removed 112 generated files and reduced tracked content from
24.93 MiB to 22.89 MiB.

## Current dependency matrix

| Area | Toolchain / package line | Notes |
| --- | --- | --- |
| Rust engine | Rust 1.100.1, edition 2024, `pg_query` 18.1.0, `windows-sys` 0.101 | Parser now follows PostgreSQL 18; database/WAL formats unchanged |
| Native benchmarks | DuckDB 1.20001.0, `rusqlite` 0.43, criterion 0.8, gungraun 0.20.1 | Benchmark and SQLite-differential dependencies only |
| Node/web | Node 24.23.0, npm 12.2.3, TypeScript 7.0.2, Playwright 1.65.2 | `packageManager` pins npm 12.2.3 |
| .NET | .NET SDK 10.0.404, EF Core 10.0.13, Dapper 2.1.100, xUnit v3 4.0.4 | EF Core 11 requires `net11.0`; intentionally held |
| Java | Java 25, Gradle 9.9.3, JUnit 6.1.3 | JDBC/DBeaver bytecode remains Java 17/21 |
| Go | Go 1.27.4, `modernc.org/sqlite` 1.64.0 | Modules are tidy |
| Dart/Flutter | Flutter 3.50.2, Dart 3.14.2, `sqlite3` 3.9.3, `material_ui` 1.12.0 | Package minimum remains Flutter 3.47.7/Dart 3.13.5 |
| Python | Python 3.15, SQLAlchemy 2.1.10, rich 15.0.0, pytest 9.2.0 | Consumer minimum remains Python 3.12 |
| WebAssembly | wasm-bindgen 0.2.130 | CLI and crate must stay exactly aligned |

## Dependency toolchains

The stable dependency refresh uses Rust 1.100.1+, Node 24.23.0 LTS with npm
12.2.3, .NET 10 LTS (SDK selected by `global.json`), Java 25 LTS with Gradle
9.9.3, Go 1.27.4, Python 3.15, and Flutter 3.50.2 / Dart 3.14.2. Android
builds use API 36 and NDK r30 LTS (30.0.16248370). Python
consumers require 3.12+; JDBC and DBeaver bytecode still target Java 17 and 21.
The web build requires wasm-bindgen CLI 0.2.130, matching the Rust crate exactly.
Browser CI installs the official prebuilt CLI and verifies its published SHA256.

Install the binding's test extras with `python -m pip install -e
'bindings/python[test]'`. Benchmark tooling additionally uses
`benchmarks/python_embedded_compare/requirements.txt`; building JPype on Python
3.15 requires a full JDK, Ant, CMake, and a C++ compiler. Use
`docs/requirements.txt` for the documentation toolchain.

## Toolchain contract and native prerequisites

`rust-toolchain.toml` pins channel `1.100.1` with `clippy` and `rustfmt`.
That is both the current stable release and the workspace `rust-version`, so
the `msrv` job's **Toolchain Contract Check** step verifies the declared
compiler rather than claiming an older MSRV. A future MSRV reduction requires a release
decision and a genuinely older compiler in that job.

The vendored `pg_query` build uses bindgen, so a C/C++ toolchain and libclang
are required. There is no hardcoded clang include path in
`.cargo/config.toml`. If your system installs libclang somewhere unusual,
point `LIBCLANG_PATH` at its library directory instead of patching repository
configuration:

```bash
# Linux/macOS example
export LIBCLANG_PATH="$(llvm-config --libdir)"
# Windows (PowerShell) example
$env:LIBCLANG_PATH = "C:\Program Files\LLVM\bin"
```

Workflow YAML is checked with `actionlint` in CI; run `actionlint` locally
after editing `.github/workflows/*.yml`.

Build the optional Python decoder for the active interpreter with
`python scripts/build_python_fastdecode.py`; this uses the host C compiler and
the setuptools version in the test extras. .NET tests use xUnit v3 and the
Microsoft.Testing.Platform runner selected by `global.json`; invoke them with
`dotnet test --solution bindings/dotnet/DecentDB.NET.sln`. The pre-commit smoke check builds
it automatically before importing it.

CI cargo invocations use `--locked`, and the lint/test jobs enable all
features. Run `python scripts/do-pre-commit-checks.py --mode paranoid` for the full local
suite. `python scripts/validate_dependency_platform.py` additionally builds and
checks every desktop binding, standalone .NET helper, and the DBeaver extension;
it requires all listed desktop toolchains and downloads the DBeaver 26.2.2 SDK
under `.tmp/`. GitHub's **Dependency Platform Validation** workflow runs it on
Linux x64/arm64, Windows x64, and macOS x64/arm64. **Mobile Native Artifacts** builds
Android/iOS native artifacts and the unsigned Flutter example applications.
Neither pull-request workflow publishes a release or package.

Dependencies constrained by upstream packages remain visible in the lockfiles:
DuckDB's build dependency currently requires the already-locked `zip` 6.0.0
(which upstream has yanked), while stable Flutter pins `material_color_utilities`
and `test_api`. Do not delete the lockfile or force incompatible overrides.
The Rust advisory checks remain enabled without ignored advisories. NuGet
transitive packages follow the supported EF Core and BenchmarkDotNet dependency
graphs; their lower version requirements are not forced across major versions.
The fuzz audit explicitly allows the NCSA license used by LLVM libFuzzer.

## Build the workspace

From the repository root:

```bash
cargo build --workspace
```

That builds:

- `crates/decentdb` — the core engine crate plus the shared library artifact
- `crates/decentdb-cli` — the `decentdb` command-line tool

## Useful build targets

Build just the native library crate:

```bash
cargo build -p decentdb
```

Build just the CLI binary:

```bash
cargo build -p decentdb-cli
```

Optimized release build:

```bash
cargo build --workspace --release
```

## Shared library outputs

`cargo build -p decentdb` produces the Rust `cdylib` used by the binding smoke
programs and the in-tree Dart package:

- Linux: `target/debug/libdecentdb.so`
- macOS: `target/debug/libdecentdb.dylib`
- Windows: `target/debug/decentdb.dll`

Release builds use the same names under `target/release/`.

## Install the CLI locally

```bash
cargo install --path crates/decentdb-cli
```

That places `decentdb` in Cargo's bin directory (typically `~/.cargo/bin`).

## Helpful Cargo aliases

The repository ships a few convenience aliases in `.cargo/config.toml`:

```bash
cargo t         # nextest run
cargo test-all  # nextest run --all-features
cargo lint      # clippy --all-targets --all-features -- -D warnings
```

Use plain `cargo build`, `cargo test`, and `cargo clippy` if you prefer not to
rely on aliases.
