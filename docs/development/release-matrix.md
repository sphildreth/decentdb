# Release Artifact and Support Matrix

This matrix is the release contract for the maintained package families. A
target is **tested** only when a maintained CI lane or release check exercises
it. “Built” means the release workflow produces the artifact but install/run
coverage is manual or inherited from a parent package.

## Targets

| Target | Native CLI/lib | Python | Node | Go | .NET | Java/JDBC | Dart | C ABI | Web/WASM |
|---|---|---|---|---|---|---|---|---|---|
| Linux x86_64 | Built + tested | Tested (PyPI wheel) | Tested | Tested | Tested | Tested | Tested | Tested | Tested (Node) |
| Linux aarch64 | Built | Tested (PyPI wheel) | Not separately tested | Not separately tested | Not separately tested | Built | Built | Built | N/A |
| macOS x86_64 | Built | Tested (PyPI wheel) | Tested | Tested | Tested | Built | Tested | Tested | Tested (Node) |
| macOS arm64 | Built | Tested (PyPI wheel) | Tested | Tested | Tested | Built | Tested | Tested | Tested (Node) |
| Windows x86_64 | Built | Tested (PyPI wheel) | Not separately tested | Tested (GNU cgo) | Tested | Built | Tested (Dart 3.14.2) | Built | Tested (Node) |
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
| Python | PyPI `decentdb` wheels + sdist | `pypi-publish.yml`, clean-venv install smoke | Published to PyPI (DDB-122); SQLAlchemy dialect certification is DDB-29 |
| Node | In-tree `decentdb-native` package | Node tests, Knex tests | Not published to npm |
| Go | `bindings/go/decentdb-go` | Go driver tests, Linux/macOS smoke | Windows cgo is DDB-57 |
| .NET | NuGet `DecentDB.*` | .NET tests, NuGet package-content checks | Published registry packages |
| Java/JDBC | `decentdb-jdbc-*.jar` + DBeaver plugin | Java/JDBC/DBeaver tests | Published as GitHub release assets |
| Dart/Flutter | Native-assets package/artifacts | Dart/Flutter tests | Not published to pub.dev; Windows tests are DDB-58 |
| C | `decentdb.h` + native library | C smoke/FFI tests | Stable C ABI |
| Web | `@decentdb/web` WASM/OPFS | Web typecheck/build, browser smoke | Built from the repository; not published to npm |

The Rust `decentdb` crate (crates.io), the `DecentDB.*` .NET packages (NuGet),
and the Python `decentdb` package (PyPI) are published to package registries. Go
is consumed as a Go module from this repository; the other binding packages are
consumed from this repository or from GitHub release assets.

## Budgets

`scripts/release_artifacts.py` enforces these release guardrails:

| Category | Budget |
|---|---|
| Native archives | 96 MiB |
| Dart native archives | 96 MiB |
| JDBC jars | 32 MiB |
| DBeaver plugins | 40 MiB |
| PyPI wheel (per file) | 100 MB (PyPI limit; enforced by `pypi-publish.yml`) |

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
# Rust: fresh crate, then build/run the smoke program
cargo new --bin decentdb-smoke && cd decentdb-smoke
cargo add decentdb@<version>
# replace src/main.rs with the create/insert/select smoke, then:
cargo run --release

# .NET
dotnet add package DecentDB.AdoNet --version <version>

# Java
java -cp decentdb-jdbc-<version>-<os>.jar <smoke-main>
```

The `Fresh crates.io install smoke` workflow performs the Rust steps on Linux,
macOS, and Windows; use it for the release gate rather than relying on a local
`cargo add` alone.

The PyPI publication workflow installs `decentdb==<version>` from the index in
clean environments on the same five platforms and runs
`scripts/verify_python_wheel.py`, which asserts the compiled `_fastdecode`
accelerator is active, the C ABI matches, and query/columnar-fetch smoke passes.
A local check is:

```bash
python3 -m venv .tmp/pypi-smoke
.tmp/pypi-smoke/bin/python -m pip install "decentdb==<version>"
.tmp/pypi-smoke/bin/python scripts/verify_python_wheel.py \
  --version <version> --require-fastdecode --expect-bundled
```

Native archive install can be checked with:

```bash
# Linux/macOS
scripts/release_native_smoke.sh decentdb-<tag>-Linux-x64.tar.gz
# Windows
scripts/release_native_smoke.sh decentdb-<tag>-Windows-x64.zip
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
