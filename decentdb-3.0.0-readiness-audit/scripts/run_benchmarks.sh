#!/usr/bin/env bash
# Reproduce the DecentDB 3.0.0 readiness-audit measurements.
#
# Requirements: Linux x86_64, Rust 1.100.1, ~80 GB free disk for the 15 GB run,
# and enough RAM for the measured working set (the 15 GB dataset peaked at
# ~31 GB RSS on the audit host).
#
# Usage:
#   ./scripts/run_benchmarks.sh            # full matrix (long)
#   QUICK=1 ./scripts/run_benchmarks.sh    # skip 15 GB / 5M-row CLI / perf
#
# Everything is written under <repo>/.tmp/audit by default. No production file
# is modified.

set -euo pipefail

AUDIT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "$AUDIT_DIR/../.." && pwd)"
HARNESS_DIR="$AUDIT_DIR/scripts/harness"
BIN="${HARNESS_BIN:-$REPO_ROOT/target/release/audit-harness}"
WORK="${AUDIT_WORK:-$REPO_ROOT/.tmp/audit}"
RESULTS="$AUDIT_DIR/results"
DB="$WORK/bench"
CLI="$REPO_ROOT/target/release/decentdb"

QUICK="${QUICK:-0}"
mkdir -p "$DB" "$RESULTS"

echo "== building audit harness (release) =="
(
  cd "$HARNESS_DIR"
  CCACHE_DISABLE=1 CARGO_TARGET_DIR="$REPO_ROOT/target" cargo build --release --offline
)
test -x "$BIN"

echo "== building official CLI (release) =="
cd "$REPO_ROOT"
CCACHE_DISABLE=1 cargo build --release -p decentdb-cli --offline
cd "$AUDIT_DIR"

# Fresh result files for this run.
: > "$RESULTS/benchmarks.jsonl"
: > "$RESULTS/queries.jsonl"
: > "$RESULTS/indexes.jsonl"
: > "$RESULTS/lifecycle.jsonl"
: > "$RESULTS/concurrency.jsonl"
: > "$RESULTS/crash.jsonl"

ingest() {
  local name="$1" rows="$2" schema="$3" indexes="$4" strategy="$5" batch="${6:-10000}"
  if [ "$#" -ge 6 ]; then shift 6; else shift "$#"; fi
  "$BIN" ingest --db "$DB/$name.ddb" --rows "$rows" --schema "$schema" --indexes "$indexes" \
    --strategy "$strategy" --batch "$batch" "$@" --out "$RESULTS/benchmarks.jsonl"
}

echo "== ingest strategy matrix (narrow, 3 reps where noted) =="
for rep in 1 2 3; do
  for n in 10000 100000 1000000; do
    ingest "pb_${n}_${rep}" "$n" narrow none prepared_batch 10000
  done
done
for rep in 1 2 3; do
  for n in 10000 100000; do
    ingest "pb_pre_${n}_${rep}" "$n" narrow pre prepared_batch 10000
  done
done
for strat in bulk_load txn_batches; do
  for b in 256 1000 10000 50000 100000; do
    ingest "b_${strat}_${b}" 100000 narrow none "$strat" "$b"
    ingest "bp_${strat}_${b}" 100000 narrow pre "$strat" "$b"
  done
done
ingest "bl_single_1m_none" 1000000 narrow none bulk_load_single 100000
ingest "bl_single_1m_pre" 1000000 narrow pre bulk_load_single 100000
ingest "bl_1m_pre_10k" 1000000 narrow pre bulk_load 10000
ingest "bl_1m_pre_100k" 1000000 narrow pre bulk_load 100000
ingest "txn_batches_1m_10k" 1000000 narrow none txn_batches 10000
ingest "txn_batches_1m_100k" 1000000 narrow none txn_batches 100000
ingest "txn_handle_1m" 1000000 narrow none txn_handle 10000
ingest "disable_on" 100000 narrow pre bulk_load 10000
ingest "disable_off" 100000 narrow pre bulk_load 10000 "--disable_indexes"

echo "== wide-row scaling (memory is the headline metric) =="
ingest "wide_100k" 100000 wide none prepared_batch 100000 --payload 700 --blob_len 64
ingest "wide_1m" 1000000 wide none prepared_batch 100000 --payload 700 --blob_len 64
ingest "wide_3_5m" 3500000 wide none prepared_batch 100000 --payload 700 --blob_len 64
if [ "$QUICK" != "1" ]; then
  ingest "wide_15g" 17800000 wide none prepared_batch 100000 --payload 700 --blob_len 64
fi

echo "== query matrix =="
# Datasets used by the query matrix (checkpointed so the main DB file holds all rows).
ingest "q100k" 100000 narrow none prepared_batch 10000 --checkpoint end
ingest "q1m" 1000000 narrow none prepared_batch 10000 --checkpoint end
for mode in scan page_offset page_keyset_implicit page_keyset sort sort_full group group_high distinct; do
  "$BIN" query --db "$DB/q100k.ddb" --mode "$mode" --repeat 3 --pages 5 --page 100 --out "$RESULTS/queries.jsonl"
done
"$BIN" query --db "$DB/q100k.ddb" --mode point --repeat 1000 --out "$RESULTS/queries.jsonl"
for mode in scan page_keyset_implicit sort group group_high distinct; do
  "$BIN" query --db "$DB/q1m.ddb" --mode "$mode" --repeat 2 --pages 5 --page 100 --out "$RESULTS/queries.jsonl"
done
"$BIN" query --db "$DB/q1m.ddb" --mode point --repeat 1000 --out "$RESULTS/queries.jsonl"
"$BIN" query --db "$DB/q1m.ddb" --mode page_offset --repeat 1 --page 100 --out "$RESULTS/queries.jsonl"
"$BIN" query --db "$DB/q1m.ddb" --mode page_keyset --repeat 1 --pages 2 --page 100 --out "$RESULTS/queries.jsonl"

echo "== index and constraint matrix =="
for rep in 1 2 3; do
  for kind in unique nonunique composite trigram stats level; do
    cp "$DB/q100k.ddb" "$DB/ib_${kind}.ddb"
    "$BIN" index --db "$DB/ib_${kind}.ddb" --use-existing --rows 100000 --schema narrow \
      --kind "$kind" --out "$RESULTS/indexes.jsonl"
  done
done
for kind in unique nonunique composite trigram stats; do
  cp "$DB/q1m.ddb" "$DB/i1m_${kind}.ddb"
  "$BIN" index --db "$DB/i1m_${kind}.ddb" --use-existing --rows 1000000 --schema narrow \
    --kind "$kind" --out "$RESULTS/indexes.jsonl"
done
for rep in 1 2 3; do
  for n in 2000 5000 10000; do
    "$BIN" index --db "$DB/uv_${n}_${rep}.ddb" --rows "$n" --schema fk \
      --kind unique_constraint --out "$RESULTS/indexes.jsonl"
  done
done
"$BIN" index --db "$DB/fk1m.ddb" --rows 1000000 --schema fk --kind fk --out "$RESULTS/indexes.jsonl"
"$BIN" index --db "$DB/fkneg.ddb" --rows 300000 --schema fk --kind fk --negative \
  --out "$RESULTS/indexes.jsonl"

echo "== memory lifecycle =="
for spec in "narrow 100000 0" "narrow 1000000 0" "wide 100000 700" "wide 1000000 700"; do
  set -- $spec
  "$BIN" lifecycle --db "$DB/life_$1_$2.ddb" --rows "$2" --schema "$1" --payload "$3" \
    --blob_len 64 --sample_every 100000 --out "$RESULTS/lifecycle.jsonl"
done

echo "== concurrency =="
for sc in read_under_write writer_only two_writers ddl_under_read index_under_read writer_crash; do
  "$BIN" concurrency --db "$DB/c_$sc.ddb" --scenario "$sc" --rows 100000 \
    --writer_rows 50000 --readers 2 --batch 1000 --out "$RESULTS/concurrency.jsonl"
done
"$BIN" concurrency --db "$DB/c_wal.ddb" --scenario long_reader_wal --rows 100000 \
  --writer_rows 1000000 --readers 1 --batch 10000 --reader_hold_ms 15000 \
  --out "$RESULTS/concurrency.jsonl"

echo "== crash recovery =="
for spec in "tx_commit 100000 0" "tx_abort 100000 0" "batch_commit 500000 5" \
            "checkpoint 1000000 10" "index 1000000 50" "validate 1000000 100"; do
  set -- $spec
  extra=""
  [ "$1" = "tx_commit" ] && extra="--journal"
  # shellcheck disable=SC2086
  "$BIN" crash --db "$DB/crash_$1.ddb" --mode "$1" --rows "$2" --delay_ms "$3" \
    --batch 10000 $extra --out "$RESULTS/crash.jsonl"
done

echo "== CLI ingestion comparison =="
CLI_OUT="$WORK/cli"
mkdir -p "$CLI_OUT"
python3 - "$CLI_OUT" <<'PY'
import sys
out = sys.argv[1]
for n, name in [(100_000, "rows100k.csv"), (1_000_000, "rows1m.csv"), (5_000_000, "rows5m.csv")]:
    with open(f"{out}/{name}", "w") as f:
        f.write("id,name,flag,score,note\n")
        for i in range(1, n + 1):
            f.write(f"{i},user-{i:012},{'true' if i % 2 == 0 else 'false'},{(i % 10000) / 100:.2f},{'' if i % 5 == 0 else f'note-{i}'}\n")
PY
for n in 100000 1000000; do
  csv="$CLI_OUT/rows$([ "$n" = 100000 ] && echo 100k || echo 1m).csv"
  rm -f "$DB/cli_$n.ddb"*
  "$CLI" exec --db "$DB/cli_$n.ddb" --sql "CREATE TABLE events (id INT64 PRIMARY KEY, name TEXT NOT NULL, flag BOOL NOT NULL, score FLOAT64 NOT NULL, note TEXT)" >/dev/null
  /usr/bin/time -f "cli_bulk_load rows=$n wall=%es maxrss_kb=%M" \
    "$CLI" bulk-load --db "$DB/cli_$n.ddb" --table events --input "$csv" --batchSize 10000
done
if [ "$QUICK" != "1" ]; then
  csv="$CLI_OUT/rows5m.csv"
  rm -f "$DB/cli_5m.ddb"*
  "$CLI" exec --db "$DB/cli_5m.ddb" --sql "CREATE TABLE events (id INT64 PRIMARY KEY, name TEXT NOT NULL, flag BOOL NOT NULL, score FLOAT64 NOT NULL, note TEXT)" >/dev/null
  /usr/bin/time -f "cli_bulk_load rows=5000000 wall=%es maxrss_kb=%M" \
    "$CLI" bulk-load --db "$DB/cli_5m.ddb" --table events --input "$csv" --batchSize 10000
fi

echo "== profiling (optional) =="
if [ "$QUICK" != "1" ] && command -v perf >/dev/null; then
  perf record -q -e cycles:u -F 499 -o "$WORK/perf_sort.data" -- \
    "$BIN" query --db "$DB/q1m.ddb" --mode sort --repeat 1 >/dev/null 2>&1 || true
  perf report -i "$WORK/perf_sort.data" --stdio --sort symbol --percent-limit 2 \
    > "$RESULTS/perf_sort.txt" 2>/dev/null || true
  perf record -q -e cycles:u -F 499 -o "$WORK/perf_bulk_load.data" -- \
    "$BIN" ingest --db "$DB/perf_bl.ddb" --rows 1000000 --schema narrow --indexes none \
      --strategy bulk_load --batch 10000 >/dev/null 2>&1 || true
  perf report -i "$WORK/perf_bulk_load.data" --stdio --sort symbol --percent-limit 2 \
    >> "$RESULTS/perf_bulk_load.txt" 2>/dev/null || true
fi

echo "== constrained-memory probes =="
(
  ulimit -v 1048576
  exec "$BIN" ingest --db "$DB/limit_1m.ddb" --rows 1000000 --schema wide --payload 700 \
    --blob_len 64 --strategy prepared_batch --checkpoint end
) > "$RESULTS/limit_1m_1gb.out" 2> "$RESULTS/limit_1m_1gb.err" || true
(
  ulimit -v 3145728
  exec "$BIN" ingest --db "$DB/limit_3_5m.ddb" --rows 3500000 --schema wide --payload 700 \
    --blob_len 64 --strategy prepared_batch --checkpoint end
) > "$RESULTS/limit_3_5m_3gb.out" 2> "$RESULTS/limit_3_5m_3gb.err" || true

echo "== aggregating results =="
python3 "$AUDIT_DIR/scripts/analyze_results.py"
echo "done; see $RESULTS/benchmarks.json and $RESULTS/benchmarks.csv"
