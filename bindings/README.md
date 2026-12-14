# DecentDB Bindings

This directory contains DecentDB's in-tree language integration packages,
examples, and ecosystem-specific support code.

## Naming

`bindings/` is the umbrella term for the repo-level directory.

Use the more specific industry term for each package where it applies:

- `binding`: thin language wrapper over the stable C ABI
- `driver`: JDBC, Python DB-API, Go `database/sql`, or similar database client surface
- `provider`: .NET ADO.NET or EF Core provider
- `dialect` or `adapter`: SQLAlchemy, Knex, Dapper-style integration layers
- `plugin` or `extension`: tool integrations such as DBeaver

## Repository split

- `bindings/`: packaged language source trees, package metadata, and examples
- `tests/bindings/`: release-blocking ABI validation and smoke coverage
- `design/bindings/`: design documents, packaging strategy, and ABI notes

## Current validation

The following integration surfaces are validated against the current Rust
engine:

- `tests/bindings/python/`
- `tests/bindings/dotnet/`
- `tests/bindings/c/`
- `tests/bindings/go/`
- `tests/bindings/java/`
- `tests/bindings/node/`
- `tests/bindings/dart/`
- `tests/bindings/web/` (Playwright browser suites; WASM/OPFS, not the C ABI)

The following package trees live under `bindings/`:

- `bindings/python/`: Python DB-API package, SQLAlchemy dialect, import tools,
  tests, and benchmarks
- `bindings/dotnet/`: `DecentDB.Native`, `DecentDB.AdoNet`,
  `DecentDB.MicroOrm`, `DecentDB.EntityFrameworkCore`,
  `DecentDB.EntityFrameworkCore.Design`, `DecentDB.EntityFrameworkCore.NodaTime`,
  tests, and benchmarks
- `bindings/go/`: Go `database/sql` driver source in `decentdb-go/`
- `bindings/java/`: JDBC driver, JNI/native shim, Gradle build, and DBeaver
  extension
- `bindings/node/`: low-level `decentdb/` package and `knex-decentdb/`
- `bindings/dart/`: Dart package, native glue, scripts, and examples
- `bindings/web/`: TypeScript + WASM/OPFS browser binding (`@decentdb/web`); a
  separate wasm protocol stack rather than a C ABI wrapper

All C ABI-based bindings consume the C ABI's semantic value tags for `ENUM`,
`IPADDR`, `CIDR`, `DATE`, `TIME`, `TIMESTAMPTZ`, `INTERVAL`, and `MACADDR`;
language-specific result shapes are documented in `docs/api/bindings-matrix.md`.

## Feature coverage matrix

Higher-level engine capabilities are not yet uniform across bindings. This
matrix is the authoritative inventory (verified against the binding sources,
not just package docs); keep it updated when a binding gains a surface.

| Capability | Python | .NET | Go | Java | Node | Dart | Web (wasm) |
|---|---|---|---|---|---|---|---|
| Core C ABI: exec/query, prepared statements, transactions | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — (separate wasm protocol, not the C ABI) |
| Write queue (queued writes, metrics) | ✓ | ✓ | ✓ | — (open options accepted; no queued execution/metrics) | ✓ | ✓ | — |
| Watch / change streams | ✓ | — | ✓ | — | — | — | — |
| Branch, named snapshots, diff/restore | — | — | ✓ | — | — | ✓ | — (disabled by design; capability metadata reports `branchSnapshots=false`) |
| Extension lifecycle JSON APIs | — | — | — | — | — | — | — |

Notes:

- Java's JNI shim maps all C ABI value tags (including `UUID`, `GEOMETRY`,
  `GEOGRAPHY`, `ENUM`, `IPADDR`, `CIDR`, `DATE`, `TIME`, `TIMESTAMPTZ`,
  `INTERVAL`, `MACADDR`) to JDBC type codes; its gaps are the higher-level
  feature surfaces above, not value decoding.
- The web binding is a separate TypeScript + WASM/OPFS protocol stack; C ABI
  feature rows do not apply to it directly.
- Extension lifecycle APIs (`ddb_extension_*_json`) are currently only
  declared in the C ABI header and exercised from Rust/CLI; no binding wraps
  them yet.

Benchmark entry points:

- Go: `go run ./benchmarks/bench_fetch/main.go` (from `bindings/go/decentdb-go`)
- Java: `./gradlew :driver:benchmarkFetch -PbenchmarkArgs="--count 100000"` (from `bindings/java`)
- Node native: `npm run benchmark:fetch` (from `bindings/node/decentdb`)
- Node Knex: `npm run benchmark:fetch` (from `bindings/node/knex-decentdb`)
- Dart: `dart run benchmarks/bench_fetch.dart` (from `bindings/dart/dart`)

## Repository policy

- Keep bindings aligned with the stable `ddb_*` C ABI in `include/decentdb.h`.
- Pair package-local tests with release-blocking smoke or validation coverage in
  `tests/bindings/` where applicable.
- Do not commit generated artifacts from any language toolchain into this tree.

## Layout

The following language integration trees now live in-repo under `bindings/`:

- `bindings/python/`
- `bindings/dotnet/`
- `bindings/go/`
- `bindings/java/`
- `bindings/node/`
- `bindings/dart/`
- `bindings/web/`
