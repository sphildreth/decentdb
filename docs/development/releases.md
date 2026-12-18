# Releases

Release readiness is gated through the release workflows, benchmark binary, and
binding matrix.

## Artifact matrix, budgets, and provenance

The supported package/platform matrix, package-size budgets, checksum manifest,
and required release-note sections live in
[Release Artifact and Support Matrix](release-matrix.md). Release artifacts are
published with `SHA256SUMS`, `release-manifest.json`, and GitHub build
provenance.

## Capability validation

Before tagging a release, run the executable SQL capability gate:

```bash
python3 scripts/generate_sql_capabilities.py --check
cargo test -p decentdb --test sql_capability_matrix_tests
```

`crates/decentdb/tests/fixtures/sql_capabilities.json` is the single
machine-readable source for advertised functions, statements, index types,
window/CTE/set-operation support, and known unsupported features. The test
executes every `supported` example and requires every `unsupported` entry to
fail with the documented error. `docs/user-guide/sql-capability-matrix.md` is
generated from the same manifest and the pre-commit runner fails when it drifts.
Both checks also run in `python scripts/do-pre-commit-checks.py`.

## Triggering the GitHub release workflow

The GitHub release workflow in `.github/workflows/release.yml` auto-starts when
a GitHub Release is **published** (`release: types: [published]`). Creating or
pushing a version tag alone does not start the release workflows.

For a normal release:

1. Update the version and changelog following
   [`design/VERSIONING_GUIDE.md`](https://github.com/sphildreth/decentdb/blob/main/design/VERSIONING_GUIDE.md),
   complete validation, and merge the release changes into `main`.
2. Create a GitHub Release with a `vX.Y.Z` tag targeting the intended merged
   commit. GitHub can create the tag when the release is published, or the tag
   can already exist. Add the release notes from `docs/about/changelog.md`.
3. Publish the release. Saving a draft does not trigger the builds.
4. Monitor the release workflows. `Release (GitHub)` runs full validation,
   builds the native/CLI, Dart native, JDBC, and DBeaver packages, and attaches
   the completed packages to the published release. Assets arrive after the
   workflow succeeds.
5. Confirm `Publish to crates.io` and `Publish to PyPI` both succeed, then wait
   for their install-smoke workflows/checks to pass for the published version.

Publishing also starts the crates.io, PyPI, NuGet, and Mobile Native Artifacts
workflows.
NuGet builds and publishes the .NET packages using NuGet Trusted Publishing
(short-lived GitHub OIDC credentials); mobile builds are uploaded as workflow
artifacts. These workflows run independently of the GitHub release workflow's
validation and artifact builds.

For manual recovery, `release.yml` supports `workflow_dispatch`. To build all
assets and create/update a release, run it against the existing version tag
with `build_platform=all`, `run_validation=true`, and `create_release=true`.
The default `create_release=false` leaves the builds as workflow artifacts.

The primary NuGet workflow in `.github/workflows/nuget.yml` supports the
published-release trigger and a manual `workflow_dispatch` path.

For manual recovery or validation of an existing tag, start `nuget.yml` from
`main`, with:

- `release_tag` set to the existing release tag, such as `<tag>`
- `publish_to_nuget` left at `false` for a safe dry run that builds, packs, and
  verifies package contents without publishing

Manual runs use the selected `release_tag` in the workflow run title.

Set `publish_to_nuget` to `true` only when you intentionally want that manual
run to push packages to NuGet.org.

If you want manual recovery runs kept in a separate workflow list, the optional
`.github/workflows/nuget-manual.yml` workflow provides the same manual path in a
dedicated workflow entry.

### NuGet Trusted Publishing setup

The NuGet workflows use GitHub OIDC instead of a long-lived `NUGET_API_KEY`:

- `pack-and-push` requests `id-token: write`.
- `NuGet/login@v1` exchanges the GitHub token for a one-hour NuGet API key.
- `dotnet nuget push` uses that temporary key.

On nuget.org, create a **Trusted Publishing** policy under the account that
owns the packages:

| Field | Value |
| --- | --- |
| Repository Owner | `sphildreth` |
| Repository | `decentdb` |
| Workflow File | `nuget.yml` |
| Environment | leave empty (the workflow does not use an environment) |
| Policy owner | your nuget.org account or organization |
| Scopes | push new packages and package versions |
| Package glob | `DecentDB.*` |

Add a repository secret named `NUGET_USER` containing the nuget.org **profile
name** (not an email address). The old `NUGET_API_KEY` secret is no longer used
and can be removed after the first successful Trusted Publishing run.

The optional `nuget-manual.yml` workflow needs its own policy with Workflow
File `nuget-manual.yml` if you use it.

## crates.io publication

The `decentdb` engine crate is published to crates.io (currently 3.2.0, first
published 2026-12-08). The CLI, migration, benchmark, and former parser wrapper
crates are unpublished internals. Check the live version with:

```bash
cargo search decentdb --limit 1
```

Publishing is automated by `.github/workflows/crates-publish.yml`:

- Publishing a GitHub Release runs the package/dry-run checks and then
  `cargo publish -p decentdb --locked`.
- `workflow_dispatch` defaults to a dry run; set `dry_run` to `false` to publish.
- The workflow skips the upload when the crate version already exists.
- `CARGO_REGISTRY_TOKEN` must be a repository secret with `publish-new` and
  `publish-update` scopes; the publish job does not declare an environment.

After publishing, run the `Fresh crates.io install smoke` workflow with the
published version. It executes `cargo add decentdb@<version>` and a
create/insert/select smoke test on Linux, macOS, and Windows. Confirm the
docs.rs build and installed API metadata at:

```bash
curl -sS -A 'decentdb-release-check' \
  https://crates.io/api/v1/crates/decentdb | \
  python3 -c 'import json,sys; c=json.load(sys.stdin)["crate"]; print(c["max_version"], c["documentation"])'
curl -sSI https://docs.rs/decentdb | head -n 1
```

## PyPI publication

The Python driver is published to PyPI as the `decentdb` package (currently
3.2.0, first real release 2026-12-13). It is a required release destination
alongside crates.io and NuGet, not an optional follow-up. Check the live
version with:

```bash
curl -sS https://pypi.org/pypi/decentdb/json | \
  python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["version"])'
```

Publishing is automated by `.github/workflows/pypi-publish.yml`:

- Publishing a GitHub Release builds and publishes the platform wheels and
  sdist, then verifies `pip install decentdb==<version>` on the five supported
  platforms.
- `workflow_dispatch` accepts `target=none|testpypi|pypi` and builds/validates
  without publishing when `build_only` is true or `target` is `none`.
- Pull requests touching `bindings/python/**` build a single-CPython wheel on
  each platform without publishing.
- Publishing uses PyPI Trusted Publishing (GitHub OIDC) and PEP 740
  attestations. No PyPI API token or repository secret is stored.
- `skip-existing` is enabled so a partial upload can be resumed without
  replacing immutable files. A published version is never overwritten.

### Trusted Publishing setup

Create the GitHub environments `pypi` and `testpypi` (no secrets needed), then
bind Trusted Publishers on both indexes:

| Field | Value |
| --- | --- |
| PyPI project | `decentdb` |
| Owner | `sphildreth` |
| Repository | `decentdb` |
| Workflow File | `pypi-publish.yml` |
| Environment (PyPI) | `pypi` |
| Environment (TestPyPI) | `testpypi` |

The workflow file must be on `main` before a `workflow_dispatch` run can be
started. To validate the OIDC path before creating the GitHub Release, run:

```bash
gh workflow run pypi-publish.yml -f target=testpypi
```

TestPyPI is a validation gate only: its artifacts are not a deliverable and
`skip-existing` may leave an earlier TestPyPI build in place. The real PyPI
publication happens when the GitHub Release is published.

### PyPI release checks

The workflow builds CPython 3.12–3.15 wheels for:

- Linux x86_64 and aarch64 (`manylinux_2_28`)
- macOS x86_64 and arm64
- Windows x86_64

Each wheel bundles the platform native engine under `decentdb/_native/` plus
the compiled `_fastdecode` accelerator; the sdist keeps the pure-ctypes
fallback and requires `DECENTDB_NATIVE_LIB` or a release bundle that includes
the shared library. Every wheel must stay under PyPI's 100 MB per-file limit
(the engine is roughly 20 MB).

The publication workflow verifies, from the index rather than the checkout:

```bash
python -m pip install --only-binary=decentdb "decentdb==<version>"
python scripts/verify_python_wheel.py \
  --version <version> --require-fastdecode --expect-bundled
python -m pip install "decentdb[sqlalchemy]==<version>"
python scripts/verify_python_wheel.py \
  --version <version> --require-sqlalchemy --skip-numpy
```

It also installs the sdist, checks the ctypes fallback error, and then verifies
the driver with an explicit `DECENTDB_NATIVE_LIB`. Record the PyPI URL and the
workflow run in the release checklist.

If a published wheel is wrong, do not delete or replace the immutably published
files: yank `3.1.0` on PyPI and fix forward in the next patch release. The
`0.0.0.dev0` / `0.0.0.dev1` placeholder releases can be deleted from the PyPI
UI once the real release is live.

## CI lanes

- `CI`: `.github/workflows/ci.yml`
  - format, clippy, MSRV/toolchain contract, and supply-chain checks
  - engine and CLI tests
  - web WASM browser smoke
- `Release (GitHub)`: `.github/workflows/release.yml`
  - full validation and docs build
  - C ABI and binding smoke matrix
  - storage soak harness
  - release benchmarks
  - native/CLI, Dart native, JDBC, and DBeaver artifacts
- Nightly: `.github/workflows/coverage-nightly.yml`,
  `.github/workflows/differential-crash-nightly.yml`,
  `.github/workflows/memory-safety-nightly.yml`, and
  `.github/workflows/web-wasm-nightly.yml`

## Release benchmark workloads

The benchmark binary lives at:

```text
crates/decentdb-benches/benches/release_metrics.rs
```

It produces named metrics for:
- point lookup
- FK join expansion
- trigram-backed substring search
- bulk load
- crash recovery / reopen

Run locally with:

```bash
cargo bench -p decentdb-benches --bench release_metrics
```

## Binding verification

The binding compatibility matrix is documented in:

```text
docs/api/bindings-matrix.md
```

Each listed binding is validated or smoke-tested directly against the stable C ABI before release.

## Release checklist

1. `CI` is green on `main`.
2. The release validation soak and benchmark jobs are green.
3. The benchmark output is captured for the named workloads.
4. The binding matrix remains green.
5. The docs build cleanly.
6. `Publish to crates.io` succeeded and `Fresh crates.io install smoke` passed
   for the published version.
7. `Publish to PyPI` succeeded; `Verify PyPI install` passed on Linux
   x86_64/aarch64, macOS x86_64/arm64, and Windows x86_64; and the sdist
   ctypes-fallback check passed.
8. The release assets (CLI/native archives, JDBC, DBeaver, Dart native) are
   attached to the GitHub release, or the release notes explain any missing
   assets.
