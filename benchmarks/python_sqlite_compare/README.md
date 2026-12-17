# Python / SQLite comparison harness

This directory owns the Python evaluation that originally produced
`DECENTDB_BUG_REPORT.md`. It is the correctness and performance gate for
[DDB-143](https://hamstik.com/t/sph/projects/DDB/work-items/DDB-143).

The workloads, generated data, durability settings and required correctness
checks are preserved. The harness deliberately uses each engine's own SQL
where the dialects differ. SQLite-only SQL is not a DecentDB feature request:
DecentDB's SQL dialect is PostgreSQL-based by design, so the feature matrix is
informational and is not part of the performance gate.

## Requirements

- Python 3.12-3.15.
- `numpy >= 2.0`.
- A DecentDB build from this checkout or a wheel built from it. Compare the
  installed engine version reported at the top of each report before trusting
  a result.

The script can also be run through `uv` with its embedded dependency block.
That path installs the released `decentdb` package, so use it only for a release
comparison, not for a checkout under development:

```bash
uv run compare_databases.py --profile smoke
```

## Run against a checkout

Build the engine and point the Python package at that native library:

```bash
cargo build --release -p decentdb

export PYTHONPATH="$PWD/bindings/python"
export DECENTDB_NATIVE_LIB="$PWD/target/release/libdecentdb.so"
python benchmarks/python_sqlite_compare/compare_databases.py --profile smoke
```

Use the platform's shared-library name for `DECENTDB_NATIVE_LIB`. A wheel
installed from the same commit is the more faithful comparison because it
exercises the packaged driver. The `_fastdecode` extension is used when a
matching build is present and the Python fallback is used otherwise.

A correctness run:

```bash
python benchmarks/python_sqlite_compare/compare_databases.py \
  --profile standard --repeats 9 --output benchmarks/python_sqlite_compare/results
```

`standard` uses 1,000,000 orders. `large` uses 10,000,000. Read the generated
`report.md` and `results.json`; do not run on a network filesystem.

## Gate a result

```bash
python benchmarks/python_sqlite_compare/gate.py \
  benchmarks/python_sqlite_compare/results/standard-*/results.json
```

The gate requires:

- a `standard` or `large` profile on at least 1,000,000 rows;
- at least 9 paired trials and no harness errors;
- every scorecard case to have a complete pair;
- DecentDB's median ratio to be at least 1.25x faster than SQLite; and
- the 95% bootstrap interval for the matched-pair ratio to exclude 1.0.

It fails, by design, while a case is still slower than SQLite. Use
`--allow-any-profile` only for triage, never for a release claim.

The current harness emits warmed timings. Un-warmed measurements are still a
tracked gap in the gate and must be added before the scorecard can be called
complete; the gate must not be described as the final cold/warm gate until
then.

## Provenance

The harness was supplied by the reporter with `DECENTDB_BUG_REPORT.md` and is
vendored here so the repository owns its workloads, checks and baselines. Keep
the original scenarios and both engines' settings stable. A benchmark change
must be reviewed and applied to both sides; it is not a way to remove a slow
case.

The feature-matrix probes remain in the report for context. They do not make a
missing SQLite feature a DecentDB defect.
