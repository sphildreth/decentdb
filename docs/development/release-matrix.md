# Release Artifact and Support Matrix

This matrix is the release contract for the maintained package families. A
target is **tested** only when a maintained CI lane or release check exercises
it. “Built” means the release workflow produces the artifact but install/run
coverage is manual or inherited from a parent package.

## Targets

| Target | Native CLI/lib | Python | Node | Go | .NET | Java/JDBC | Dart | C ABI | Web/WASM |
|---|---|---|---|---|---|---|---|---|---|
| Linux x86_64 | Built + tested | Tested | Tested | Tested | Tested | Tested | Tested | Tested | Tested (Node) |
| Linux aarch64 | Built | Not separately tested | Not separately tested | Not separately tested | Not separately tested | Built | Built | Built | N/A |
| macOS x86_64 | Built | Tested | Tested | Tested | Tested | Built | Tested | Tested | Tested (Node) |
| macOS arm64 | Built | Tested | Tested | Tested | Tested | Built | Tested | Tested | Tested (Node) |
| Windows x86_64 | Built | Not separately tested | Not separately tested | **Untested** (DDB-57) | Tested | Built | **Untested** (DDB-58) | Built | Tested (Node) |
| Android | Mobile artifacts | N/A | N/A | N/A | N/A | N/A | Native assets | N/A | N/A |
| iOS | Mobile artifacts | N/A | N/A | N/A | N/A | N/A | Native assets | N/A | N/A |

“Not separately tested” rows are not certification claims; the platform may
work, but the release does not certify a package-specific install/run path for
it. Track new lanes before promoting a row.

## Package families

| Family | Artifact | Install/verification | Notes |
|---|---|---|---|
| Rust engine | `decentdb` crate | `crates-smoke.yml`, `cargo add decentdb@<version>` | Published crate |
| CLI/native | `decentdb-<tag>-<os>-<arch>.tar.gz/.zip` | Release workflow + checksums | Contains CLI and native library |
| Python | Source package + native library | Python binding suite, FFI smoke | SQLAlchemy dialect certification is DDB-29 |
| Node | `decentdb` npm package | Node tests, Knex tests | |
| Go | `bindings/go/decentdb-go` | Go driver tests, Linux/macOS smoke | Windows cgo is DDB-57 |
| .NET | NuGet `DecentDB.*` | .NET tests, NuGet package-content checks | |
| Java/JDBC | `decentdb-jdbc-*.jar` + DBeaver plugin | Java/JDBC/DBeaver tests | |
| Dart/Flutter | Native-assets package/artifacts | Dart/Flutter tests | Windows tests are DDB-58 |
| C | `decentdb.h` + native library | C smoke/FFI tests | Stable C ABI |
| Web | `@decentdb/web` WASM/OPFS | Web typecheck/build, browser smoke | |

## Budgets

`scripts/release_artifacts.py` enforces these release guardrails:

| Category | Budget |
|---|---|
| Native archives | 96 MiB |
| Dart native archives | 96 MiB |
| JDBC jars | 32 MiB |
| DBeaver plugins | 40 MiB |

Budgets are intentionally generous guardrails against accidental payload
growth. Lower them only with a measured package-size review.

## Checksums and provenance

The release job runs:

```bash
python3 scripts/release_artifacts.py generate --dir artifacts --version <tag>
python3 scripts/release_artifacts.py verify --dir artifacts
```

It publishes `SHA256SUMS` and `release-manifest.json` (schema 1: version,
category, bytes, SHA-256) and attaches GitHub build provenance via
`actions/attest-build-provenance`. The release owner is responsible for
reviewing the attestation and checksum assets before announcing the release.

## Install smoke checklist

Before announcing a release, verify at minimum:

```bash
# Rust
cargo add decentdb@<version> && cargo run --example ...   # crates-smoke workflow

# .NET
dotnet add package DecentDB --version <version>

# Node
npm install decentdb@<version>

# Java
java -cp decentdb-jdbc-<version>-<os>.jar <smoke-main>
```

Native archive install can be checked with:

```bash
scripts/release_native_smoke.sh decentdb-<tag>-<os>-<arch>.tar.gz
```

It extracts into a temporary directory, runs `decentdb version`, creates a
database, inserts/selects a row, and runs Doctor. Report the result in the
release checklist; a clean CI lane for published native archives is not yet
configured.

## Required release-note sections

Every release note must include:

- **ABI:** C ABI additions/removals and minimum binding versions.
- **File format:** database/TDE/backup format changes and required migration.
- **Bindings:** package versions and newly certified/decertified frameworks.
- **Platforms:** new, changed, or untested targets.
