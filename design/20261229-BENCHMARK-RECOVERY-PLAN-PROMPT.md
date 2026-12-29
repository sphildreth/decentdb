# Coding Agent Prompt: Execute `rust-baseline` Benchmark Recovery Plan

Copy and paste the prompt below to a coding agent to execute all phases of
[20261229-BENCHMARK-RECOVERY-PLAN.md](20261229-BENCHMARK-RECOVERY-PLAN.md)
iteratively until every regression across all 4 scales (`smoke`, `medium`,
`full`, `huge`) is eliminated and turned into a win over `v2.16.1`
(`2026-08-02-1412`).

---

```markdown
You are tasked with executing **every phase (Phases 1–5)** of
`design/20261229-BENCHMARK-RECOVERY-PLAN.md` iteratively until **every loss
(`#1–#12`)** across all four `rust-baseline` scales (`smoke`, `medium`, `full`,
`huge`) is eliminated and turned into a win over the `v2.16.1` baseline
(`benchmarks/rust-baseline/results/2026-08-02-1412-rust-baseline-default-{smoke,medium,full,huge}.json`).

## 1. Required First Steps

1. Read `AGENTS.md` and `design/20261229-BENCHMARK-RECOVERY-PLAN.md` completely.
2. Inspect the current Status Map at the top of
   `design/20261229-BENCHMARK-RECOVERY-PLAN.md`.
3. Update the Status Map in `design/20261229-BENCHMARK-RECOVERY-PLAN.md` as you
   work: set the active phase to `in process` before starting it, and set it to
   `done` (with a concise note of the measured before/after numbers) only after
   all exit criteria for that phase pass across all 4 scales.
4. Capture a fresh baseline check if the working tree has changed since the
   recorded `2026-12-29-1400` run.

## 2. Non-Negotiable Ground Rules & Guardrails

- **No benchmark-specific shortcuts or schema/table-name branches.** Every
  optimization must be a general-purpose SQL, planner, executor, storage, or
  WAL improvement. `scripts/check_no_benchmark_schema_paths.py` enforces this
  and must stay green.
- **Preserve durability and file format:**
  - Keep `WalSyncMode::Full` and the ADR 0004 / ADR 0240 checkpoint ordering
    (main-DB `sync_data()` strictly before WAL truncation/reset sync).
  - Keep database file format **v16**. Do not bump the format version without
    stopping to ask for an ADR and a `decentdb-migrate` read-only parser (ADR 0131).
- **Preserve correctness:**
  - Every fast-path change must produce identical results to the generic
    executor (`DDB_DISABLE_FAST_PATHS=1`), including NULL handling, tie-breaking,
    and post-checkpoint/refresh snapshots.
  - Pair every fix with focused, general-purpose regression tests (no benchmark
    table names in test assertions).
- **Preserve existing wins (do NOT regress):**
  - `checkpoint_after_seed`: `<= 8.70 ms` (`smoke`), `<= 0.04 ms` (`medium`/`full`/`huge`).
  - `query_aggregate_durations`: `<= 0.91 ms` (`smoke`), `<= 6.40 ms` (`medium`),
    `<= 58.79 ms` (`full`), `<= 320.00 ms` (`huge`).
  - `peak_rss_bytes` on `medium` (`<= 37.05 MB`), `full` (`<= 109.90 MB`), and
    `huge` (`<= 497.95 MB`).
  - `bindings/python/benchmarks/bench_complex.py --workload all` and
    `scripts/ci_sqlite_regression_gate.py --rows 20000` must remain regression-free.
- **Scratch & repo hygiene:**
  - Put all temporary DBs, JSON outputs, profiles, flamegraphs, and scripts
    under `.tmp/`. Never leave stray `.ddb`, `.wal`, `.coord`, or `perf.data`
    files in the repo root.
  - **Never** edit `CHANGELOG.md`; put changelog entries in
    `docs/about/changelog.md`.
  - **Never** run `git commit`, `git push`, or any destructive git command
    without explicit user approval.

## 3. Standard Benchmark & Comparison Loop

Run this exact loop after every phase (and whenever verifying a candidate fix):

```bash
# 1. Build release benchmark binary
cargo build --locked --manifest-path benchmarks/rust-baseline/Cargo.toml --release

# 2. Run all 4 scales into .tmp/rust-baseline-compare
mkdir -p .tmp/rust-baseline-compare
for scale in smoke medium full huge; do
  rm -f ".tmp/rust-baseline-compare/run-rust-${scale}.ddb"* \
        ".tmp/rust-baseline-compare/"*"-rust-baseline-default-${scale}.json"
  ./benchmarks/rust-baseline/target/release/rust-baseline \
    --scale "$scale" \
    --profile default \
    --out-dir .tmp/rust-baseline-compare \
    --db-path ".tmp/rust-baseline-compare/run-rust-${scale}.ddb" || exit 1
done

# 3. Compare every scale against the 2026-08-02-1412 (v2.16.1) baseline
python3 - <<'PY'
import glob, json

remaining_losses = []
for scale in ["smoke", "medium", "full", "huge"]:
    old_path = f"benchmarks/rust-baseline/results/2026-08-02-1412-rust-baseline-default-{scale}.json"
    new_path = sorted(glob.glob(f".tmp/rust-baseline-compare/*-rust-baseline-default-{scale}.json"))[-1]
    old = json.load(open(old_path))
    new = json.load(open(new_path))
    os_map = {s["name"]: s["duration_seconds"] for s in old["steps"]}
    ns_map = {s["name"]: s["duration_seconds"] for s in new["steps"]}

    print(f"\n=== {scale.upper()} ===")
    for label, ov, nv in [
        ("peak_rss_bytes", old["peak_rss_bytes"], new["peak_rss_bytes"]),
        ("database_size_bytes", old["database_size_bytes"], new["database_size_bytes"]),
        ("total_wall_s", sum(os_map.values()), sum(ns_map.values())),
    ]:
        pct = (nv - ov) / ov * 100.0
        tag = "WIN" if nv < ov else ("TIE" if abs(pct) < 0.5 else "LOSS")
        if tag == "LOSS":
            remaining_losses.append((scale, label, ov, nv, pct))
        print(f"  {label:34s}: {ov:>12.4f} -> {nv:>12.4f} ({pct:+7.1f}%) [{tag}]")

    for name in [s["name"] for s in new["steps"]]:
        ov, nv = os_map[name], ns_map[name]
        pct = (nv - ov) / ov * 100.0
        tag = "WIN" if nv < ov else "LOSS"
        if tag == "LOSS":
            remaining_losses.append((scale, name, ov * 1000, nv * 1000, pct))
        print(f"  {name:34s}: {ov*1000:>9.3f}ms -> {nv*1000:>9.3f}ms ({pct:+7.1f}%) [{tag}]")

print(f"\nTotal remaining [LOSS] entries across all 4 scales: {len(remaining_losses)}")
PY
```

For quick iteration inside a single phase, you may test `smoke` + `medium` +
`full` first, but **always verify all 4 scales (including `huge`)** before
marking a phase `done`.

## 4. Phase-by-Phase Execution Plan

Work sequentially from Phase 1 to Phase 5. Do not skip a phase unless it is
already passing every exit criterion across all 4 scales. Keep iterating on a
phase (profile → hypothesize → minimal general-purpose fix → test → measure)
until every metric assigned to that phase is a **WIN** over `v2.16.1`.

### Phase 1 — Eliminate O(N) View Regressions (`#1`, `#2`)
- **Update Status Map:** set Phase 1 to `in process`.
- **Target metrics (must beat v2.16.1 on ALL 4 scales):**
  - `query_songs_for_artist_via_view`: `< 0.036 ms` (`smoke`), `< 0.036 ms` (`medium`), `< 0.037 ms` (`full`), `< 0.043 ms` (`huge`).
  - `query_view_first_1000`: `< 0.485 ms` (`smoke`), `< 0.476 ms` (`medium`), `< 0.612 ms` (`full`), `< 0.569 ms` (`huge`).
- **Start here:**
  - `crates/decentdb/src/exec/deferred.rs` (`try_execute_observed_current_linear_three_table_view`, `push_deferred_view_limit_rows_from_root`).
  - `crates/decentdb/src/exec/simple_queries.rs` (`try_execute_simple_view_projection_limit_query`).
  - `crates/decentdb/src/exec/fast_paths.rs` (3-table join view dispatch).
  - `crates/decentdb/src/btree/secondary.rs` (page-native secondary B+Tree lookups).
  - `crates/decentdb/src/exec/tests/part05.rs` (existing deferred view limit tests).
- **Diagnose first:** Run `EXPLAIN ANALYZE` on both queries at `medium` vs `full`
  to see why they jump from `< 1 ms` at `medium` to `~130 ms` at `full` and
  `~800 ms` at `huge`. Check what happens to the observed-cache / deferred index
  state after auto-checkpointing fires between `medium` and `full`.
- **Fix & test:** Restore O(output rows) execution using direct index/page-native
  probing without materializing full child tables or secondary indexes. Add
  general-purpose regression tests covering a 3-table view `LIMIT` and
  `WHERE root_pk = $1` query *after* auto-checkpoint / handle refresh, plus
  `DDB_DISABLE_FAST_PATHS=1` equivalence.
- **Gate:** Rebuild, run all 4 scales, verify both metrics beat `v2.16.1` across
  all 4 scales, update Status Map to `done` with measured numbers.

### Phase 2 — Fix Grouped Top-10 Join-Aggregate Regressions (`#3`, `#4`)
- **Update Status Map:** set Phase 2 to `in process`.
- **Target metrics (must beat v2.16.1 on ALL 4 scales):**
  - `query_top10_albums_by_songs`: `< 1.022 ms` (`smoke`), `< 8.836 ms` (`medium`), `< 93.823 ms` (`full`), `< 468.774 ms` (`huge`).
  - `query_top10_artists_by_songs`: `< 0.277 ms` (`smoke`), `< 1.173 ms` (`medium`), `< 11.416 ms` (`full`), `< 51.588 ms` (`huge`).
- **Start here:**
  - `crates/decentdb/src/exec/joins.rs`
  - `crates/decentdb/src/exec/grouped.rs`
  - `crates/decentdb/src/exec/fast_paths.rs`
  - `crates/decentdb/src/exec/simple_queries.rs`
- **Diagnose first:** Run `EXPLAIN ANALYZE` and profile (`perf` / flamegraph
  saved to `.tmp/`) for both `SELECT parent.id, parent.<text>, COUNT(child.id) ... GROUP BY parent.id, parent.<text> ORDER BY song_count DESC LIMIT 10` queries.
  Check whether:
  1. Child rows are fully decoded instead of extracting raw FK bytes.
  2. Parent strings are materialized/hashed for all groups instead of late-fetching only the top-10 winners.
  3. All groups are fully sorted instead of using a bounded top-K heap.
  4. `medium`/`full`/`huge` are falling off a fast path due to auto-checkpointing or deferred table state.
- **Fix & test:** Implement general-purpose FK-only counting + bounded top-K heap +
  late parent projection, preserving NULL/tie-breaking semantics and verifying
  `DDB_DISABLE_FAST_PATHS=1` equivalence.
- **Gate:** Rebuild, run all 4 scales, verify both metrics beat `v2.16.1` across
  all 4 scales, update Status Map to `done` with measured numbers.

### Phase 3 — Optimize Bulk Seeding & Auto-Checkpoint Overhead (`#5`, `#6`, `#7`, `#10`)
- **Update Status Map:** set Phase 3 to `in process`.
- **Target metrics (must beat v2.16.1 on ALL 4 scales):**
  - `seed_artists`: `< 3.830 ms` (`smoke`), `< 7.771 ms` (`medium`), `< 53.151 ms` (`full`), `< 230.301 ms` (`huge`).
  - `seed_albums`: `< 7.931 ms` (`smoke`), `< 45.321 ms` (`medium`), `< 418.312 ms` (`full`), `< 2,024.233 ms` (`huge`).
  - `seed_songs`: `< 24.194 ms` (`smoke`), `< 180.398 ms` (`medium`), `< 1,738.715 ms` (`full`), `< 8,471.547 ms` (`huge`).
  - Combined `seed + checkpoint`: `< 47.40 ms` (`smoke`), `< 274.33 ms` (`medium`), `< 2,500.50 ms` (`full`), `< 12,137.59 ms` (`huge`).
  - `connect_open`: `<= 6.34 ms` (`smoke`), `<= 2.48 ms` (`medium`), `<= 3.32 ms` (`full`), `<= 5.46 ms` (`huge`).
- **Start here:**
  - `crates/decentdb/src/wal/writer.rs` & `crates/decentdb/src/wal/checkpoint.rs`
  - `crates/decentdb/src/db.rs` (`PreparedStatementBatch::execute`, commit path)
  - `crates/decentdb/src/exec/paged_tables.rs` (chunk encoding, manifest updates, index updates)
  - `crates/decentdb/src/wal/coordination.rs` (lazy sidecar init on `Db::create`)
- **Diagnose first:** Compare `wal_checkpoint_threshold_pages = 1000` vs `4096`
  in a temporary `.tmp/` experiment to isolate **auto-checkpoint copyback cost**
  from **pure insert/index/encoding cost**, and investigate the `medium`
  `seed_artists` spike (`7.77 → 34.37 ms`).
- **Important constraint:** Do **not** weaken `WalSyncMode::Full` or undo ADR 0244
  in a way that regresses `bench_complex.py`'s `movie_checkpoint_s` or
  `showdown_checkpoint_s`.
- **Gate:** Rebuild, run all 4 scales AND `bench_complex.py --workload all`,
  verify all seed metrics, combined `seed+checkpoint`, and `connect_open` beat
  `v2.16.1` (while `checkpoint_after_seed` and `bench_complex.py` stay ahead),
  and update Status Map to `done` with measured numbers.

### Phase 4 — Trim Sub-Millisecond Query Dispatch Overhead (`#8`, `#9`)
- **Update Status Map:** set Phase 4 to `in process`.
- **Target metrics (must beat v2.16.1 on ALL 4 scales):**
  - `query_artist_by_id`: `< 0.018 ms` (`smoke`), `< 0.016 ms` (`medium`), `< 0.026 ms` (`full`), `< 0.029 ms` (`huge`).
  - `query_count_songs`: `< 0.034 ms` (`smoke`), `< 0.017 ms` (`medium`), `< 0.018 ms` (`full`), `< 0.018 ms` (`huge`).
- **Start here:**
  - `crates/decentdb/src/db.rs` (`execute`, `execute_with_params`, `begin_sql_snapshot`, `refresh_engine_from_snapshot`, `try_execute_simple_count_sql_fast_path`).
- **Diagnose first:** Trace the ~6–28 µs per-query overhead and check why
  `query_count_songs` scales from `23 µs` (`medium`) to `46 µs` (`huge`) instead
  of staying flat at O(1) (`18 µs`). Remove redundant locks, atomic checks,
  allocations, or manifest scans on unchanged snapshots.
- **Gate:** Rebuild, run all 4 scales (average/best of 3 runs if single-shot µs
  jitter occurs, and report raw values honestly), verify both metrics beat
  `v2.16.1`, and update Status Map to `done`.

### Phase 5 — Smoke Fixed Overhead (`#11`, `#12`) & Final Verification Gate
- **Update Status Map:** set Phase 5 to `in process`.
- **Target metrics:**
  - `smoke` `peak_rss_bytes`: `< 15.04 MB` (without regressing `medium`/`full`/`huge` RSS wins).
  - `smoke` `database_size_bytes`: `<= 1.48 MB` (if any fixed page overhead is
    irreducible under format v16, prove it page-by-page and document the exact
    reason in `design/20261229-BENCHMARK-RECOVERY-PLAN.md`).
  - Confirm `schema_create` is `<= 3.93 ms` across all 4 scales.
- **Final Verification Gate (all required before finishing):**
  1. Re-run the full 4-scale `rust-baseline` comparison loop from Section 3 and
     confirm **zero remaining `[LOSS]` entries** (or explicitly documented
     irreducible format-v16 constant overhead on `smoke` DB size).
  2. Rebuild the Python release native library and run Python parity checks:
     ```bash
     cargo build --locked --release -p decentdb
     cp target/release/libdecentdb.so bindings/python/decentdb/_native/libdecentdb.so
     bindings/python/.venv/bin/python bindings/python/benchmarks/bench_complex.py \
       --workload all --db-prefix .tmp/bench_recovery_final \
       --json-output .tmp/bench_recovery_final.json
     bindings/python/.venv/bin/python scripts/ci_sqlite_regression_gate.py --rows 20000
     ```
  3. Update `design/20261229-BENCHMARK-RECOVERY-PLAN.md` (all 5 phases marked
     `done` with final measured tables) and `docs/about/changelog.md` (never
     `CHANGELOG.md`). Update any affected user/API docs.
  4. Run the **full paranoid pre-commit suite** with **zero `--skip` flags**:
     ```bash
     python scripts/do-pre-commit-checks.py
     ```
     Fix any failure and re-run until it exits 0 with **all checks PASSED**.
  5. Do **not** run `git commit` or `git push`.

## 5. Final Output Format

When complete, report:
1. A concise before/after table for **all 4 scales (`smoke`, `medium`, `full`, `huge`)** showing `v2.16.1` (`2026-08-02-1412`), `pre-recovery` (`2026-12-29-1400`), and `final`, with delta percentages and `WIN` verdicts.
2. Root cause and exact files changed for each phase (`Phases 1–5`).
3. Regression tests added and `DDB_DISABLE_FAST_PATHS=1` equivalence confirmation.
4. `bench_complex.py` and `scripts/ci_sqlite_regression_gate.py` results confirming zero regressions.
5. Full `python scripts/do-pre-commit-checks.py` summary (passed count, zero skips, log path).
```
