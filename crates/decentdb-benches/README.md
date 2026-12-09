# DecentDB comparison and micro benchmarks

This crate keeps heavy benchmark-only dependencies (DuckDB bundled, rusqlite,
criterion, gungraun) out of the `decentdb` engine's dev-dependency graph. A cold
`cargo test -p decentdb --lib --no-run` no longer builds DuckDB or a comparison
engine.

```bash
# Accepted embedded comparison lane
cargo bench -p decentdb-benches --bench embedded_compare

# Native release metrics
cargo bench -p decentdb-benches --bench release_metrics

# Criterion hot-path microbenchmarks
cargo bench -p decentdb-benches --features bench-internals --bench micro_hot_paths

# Valgrind/Callgrind microbenchmarks (requires the gungraun runner)
cargo bench -p decentdb-benches --features bench-internals --bench micro_hot_paths_callgrind

# Plan-cache benchmark
cargo bench -p decentdb-benches --bench plan_cache
```

The comparison harness writes `data/bench_summary.json` from the workspace root
and is consumed by `scripts/make_readme_chart.py` and
`docs/user-guide/benchmark-methodology.md`. The SQLite differential corpus lives
in `crates/decentdb-sqlite-differential` so `rusqlite` stays out of the engine
crate as well.
