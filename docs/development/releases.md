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

Publishing also starts the NuGet and Mobile Native Artifacts workflows.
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

The `decentdb` engine crate is published to crates.io (currently 3.0.0, first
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
7. The release assets (CLI/native archives, JDBC, DBeaver, Dart native) are
   attached to the GitHub release, or the release notes explain any missing
   assets.
