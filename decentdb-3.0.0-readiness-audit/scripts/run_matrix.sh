#!/usr/bin/env bash
# Reproduce the DecentDB readiness-audit matrix for one engine revision.
#
# Usage:
#   ENGINE=head     ./scripts/run_matrix.sh   # checked-out branch (post-3.0.0)
#   ENGINE=v3.0.0   ./scripts/run_matrix.sh   # released 3.0.0 tag
#   FULL=0          ./scripts/run_matrix.sh   # skip 3.5M / 5M-row CLI runs
#
# The released engine is archived from the tag into .tmp/audit/engine-v3.0.0
# and built separately; no production file is modified.
set -euo pipefail

AUDIT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "$AUDIT_DIR/.." && pwd)"
ENGINE="${ENGINE:-head}"
FULL="${FULL:-1}"
WORK="${AUDIT_WORK:-$REPO_ROOT/.tmp/audit}"

if [ "$ENGINE" = "v3.0.0" ]; then
  TAG_SRC="$WORK/engine-v3.0.0"
  if [ ! -d "$TAG_SRC/crates/decentdb" ]; then
    mkdir -p "$TAG_SRC"
    git -C "$REPO_ROOT" archive 'v3.0.0^{tree}' | tar -x -C "$TAG_SRC"
  fi
  BIN="$REPO_ROOT/.tmp/target-v3.0.0/release/audit-harness"
  CLI="$REPO_ROOT/.tmp/target-v3.0.0/release/decentdb"
  OUT="$AUDIT_DIR/results/v3.0.0"
  DB="$WORK/db-v3.0.0"
  TMP="$WORK/tmp-v3.0.0"
  LABEL="v3.0.0"
else
  BIN="$REPO_ROOT/target/release/audit-harness"
  CLI="$REPO_ROOT/target/release/decentdb"
  OUT="$AUDIT_DIR/results/head"
  DB="$WORK/db-head"
  TMP="$WORK/tmp-head"
  LABEL="head"
fi

mkdir -p "$OUT" "$DB" "$TMP"
rm -rf "$DB" "$TMP"
mkdir -p "$DB" "$TMP"

for f in benchmarks queries indexes lifecycle concurrency crash; do
  : > "$OUT/$f.jsonl"
done
: > "$OUT/cli.jsonl"

INGEST_LOG="$OUT/benchmarks.jsonl"
QUERY_LOG="$OUT/queries.jsonl"
INDEX_LOG="$OUT/indexes.jsonl"
LIFE_LOG="$OUT/lifecycle.jsonl"
CONC_LOG="$OUT/concurrency.jsonl"
CRASH_LOG="$OUT/crash.jsonl"

ingest() {
  local name="$1" rows="$2" schema="$3" indexes="$4" strategy="$5" batch="$6"
  shift 6
  mkdir -p "$TMP/$name"
  "$BIN" ingest \
    --db "$DB/$name.ddb" --rows "$rows" --schema "$schema" --indexes "$indexes" \
    --strategy "$strategy" --batch "$batch" --checkpoint end --temp_dir "$TMP/$name" \
    "$@" --out "$INGEST_LOG" >/dev/null
}

echo "== $LABEL: ingest matrix =="
for rep in 1 2 3; do
  for n in 10000 100000 1000000; do
    ingest "pb_${n}_${rep}" "$n" narrow none prepared_batch 10000
  done
done
for rep in 1 2 3; do
  ingest "pb_pre_100k_${rep}" 100000 narrow pre prepared_batch 10000
  ingest "pb_pre_1m_${rep}" 1000000 narrow pre prepared_batch 10000
done
for b in 256 1000 10000 50000 100000; do
  ingest "bl_none_100k_${b}" 100000 narrow none bulk_load "$b"
  ingest "bl_pre_100k_${b}" 100000 narrow pre bulk_load "$b"
done
for b in 10000 100000; do
  ingest "bl_none_1m_${b}" 1000000 narrow none bulk_load "$b"
  ingest "bl_pre_1m_${b}" 1000000 narrow pre bulk_load "$b"
done
ingest "bl_single_1m_none" 1000000 narrow none bulk_load_single 100000
ingest "bl_single_1m_pre" 1000000 narrow pre bulk_load_single 100000
ingest "txn_batches_100k_10k" 100000 narrow none txn_batches 10000
ingest "txn_batches_1m_100k" 1000000 narrow none txn_batches 100000
ingest "txn_handle_1m" 1000000 narrow none txn_handle 10000
ingest "txn_sql_100k" 100000 narrow none txn_sql 10000
ingest "autocommit_10k" 10000 narrow none autocommit 10000
ingest "deferred_idx_1m" 1000000 narrow deferred bulk_load 100000
ingest "fk_pb_1m" 1000000 fk none prepared_batch 10000
ingest "fk_bl_1m" 1000000 fk none bulk_load 10000
# Per-call checkpoint comparison (explicit `bulk_load_rows` checkpoint flag).
ingest "bl_none_100k_10k_ckpt_each" 100000 narrow none bulk_load 10000 --checkpoint_each
ingest "bl_pre_100k_10k_ckpt_each" 100000 narrow pre bulk_load 10000 --checkpoint_each
if [ "$ENGINE" = "v3.0.0" ]; then
  # The released API accepts these flags; the post-tag branch removed them.
  ingest "tag_disable_on_100k" 100000 narrow pre bulk_load 10000
  ingest "tag_disable_off_100k" 100000 narrow pre bulk_load 10000 --disable_indexes
fi
if [ "$FULL" = "1" ]; then
  ingest "wide_3_5m" 3500000 wide none prepared_batch 100000 --payload 700 --blob_len 64
fi
ingest "wide_100k" 100000 wide none prepared_batch 100000 --payload 700 --blob_len 64
ingest "wide_1m" 1000000 wide none prepared_batch 100000 --payload 700 --blob_len 64
# Query datasets (checkpointed, no secondary indexes).
ingest "q100k" 100000 narrow none prepared_batch 10000
ingest "q1m" 1000000 narrow none prepared_batch 10000

echo "== $LABEL: query matrix =="
for mode in scan scan_limit100 sort sort_full group group_high distinct page_offset page_keyset page_keyset_implicit explain; do
  if [ "$mode" = "scan_limit100" ]; then
    "$BIN" query --db "$DB/q100k.ddb" --mode scan --limit 100 --repeat 3 --out "$QUERY_LOG" >/dev/null
    "$BIN" query --db "$DB/q1m.ddb" --mode scan --limit 100 --repeat 2 --out "$QUERY_LOG" >/dev/null
  else
    "$BIN" query --db "$DB/q100k.ddb" --mode "$mode" --repeat 3 --pages 5 --page 100 --out "$QUERY_LOG" >/dev/null
    "$BIN" query --db "$DB/q1m.ddb" --mode "$mode" --repeat 2 --pages 2 --page 100 --out "$QUERY_LOG" >/dev/null
  fi
done
"$BIN" query --db "$DB/q100k.ddb" --mode point --repeat 1000 --out "$QUERY_LOG" >/dev/null
"$BIN" query --db "$DB/q1m.ddb" --mode point --repeat 1000 --out "$QUERY_LOG" >/dev/null
"$BIN" query --db "$DB/fk_pb_1m.ddb" --schema fk --mode join --repeat 2 --out "$QUERY_LOG" >/dev/null
"$BIN" query --db "$DB/wide_1m.ddb" --schema wide --mode wide_scan --repeat 2 --out "$QUERY_LOG" >/dev/null

echo "== $LABEL: index / constraint matrix =="
for rep in 1 2 3; do
  for kind in unique nonunique composite trigram stats; do
    cp "$DB/q100k.ddb" "$DB/ib_${kind}_${rep}.ddb"
    "$BIN" index --db "$DB/ib_${kind}_${rep}.ddb" --use-existing --rows 100000 --schema narrow \
      --kind "$kind" --out "$INDEX_LOG" >/dev/null
  done
done
for kind in unique nonunique composite trigram stats; do
  cp "$DB/q1m.ddb" "$DB/i1m_${kind}.ddb"
  "$BIN" index --db "$DB/i1m_${kind}.ddb" --use-existing --rows 1000000 --schema narrow \
    --kind "$kind" --out "$INDEX_LOG" >/dev/null
done
for rep in 1 2 3; do
  for n in 2000 5000 10000; do
    "$BIN" index --db "$DB/uv_${n}_${rep}.ddb" --rows "$n" --schema fk \
      --kind unique_constraint --out "$INDEX_LOG" >/dev/null
  done
done
"$BIN" index --db "$DB/fk_idx_1m.ddb" --rows 1000000 --schema fk --kind fk --out "$INDEX_LOG" >/dev/null
"$BIN" index --db "$DB/fk_neg.ddb" --rows 300000 --schema fk --kind fk --negative --out "$INDEX_LOG" >/dev/null
"$BIN" index --db "$DB/check_neg.ddb" --rows 300000 --schema fk --kind check --negative --out "$INDEX_LOG" >/dev/null

echo "== $LABEL: memory lifecycle =="
for spec in "narrow 100000 0" "narrow 1000000 0" "wide 100000 700" "wide 1000000 700"; do
  set -- $spec
  mkdir -p "$TMP/life_$1_$2"
  "$BIN" lifecycle --db "$DB/life_$1_$2.ddb" --rows "$2" --schema "$1" --payload "$3" \
    --blob_len 64 --sample_every 100000 --temp_dir "$TMP/life_$1_$2" --out "$LIFE_LOG" >/dev/null
done

echo "== $LABEL: concurrency =="
for readers in 1 2 4; do
  "$BIN" concurrency --db "$DB/c_read_${readers}.ddb" --scenario read_under_write --rows 100000 \
    --writer_rows 50000 --readers "$readers" --batch 1000 --fresh --out "$CONC_LOG" >/dev/null
done
"$BIN" concurrency --db "$DB/c_writer_only.ddb" --scenario writer_only --rows 100000 \
  --writer_rows 50000 --readers 0 --batch 1000 --fresh --out "$CONC_LOG" >/dev/null
for sc in ddl_under_read index_under_read two_writers writer_crash; do
  "$BIN" concurrency --db "$DB/c_${sc}.ddb" --scenario "$sc" --rows 100000 \
    --writer_rows 50000 --readers 2 --batch 1000 --fresh --out "$CONC_LOG" >/dev/null || true
done
"$BIN" concurrency --db "$DB/c_wal.ddb" --scenario long_reader_wal --rows 100000 \
  --writer_rows 1000000 --readers 1 --batch 10000 --reader_hold_ms 15000 --fresh \
  --out "$CONC_LOG" >/dev/null

echo "== $LABEL: crash recovery =="
for spec in "tx_commit 100000 0 journal" "tx_abort 100000 0" "batch_commit 500000 5" \
            "checkpoint 1000000 10" "index 1000000 50" "validate 1000000 100"; do
  set -- $spec
  mode="$1" rows="$2" delay="$3"; extra="${4:-}"
  args=(crash --db "$DB/crash_$mode.ddb" --mode "$mode" --rows "$rows" --delay_ms "$delay" --batch 10000 --out "$CRASH_LOG")
  if [ "$extra" = "journal" ]; then args+=(--journal); fi
  "$BIN" "${args[@]}" >/dev/null || true
done

echo "== $LABEL: CLI CSV ingestion =="
CLI_DIR="$WORK/cli-$LABEL"
mkdir -p "$CLI_DIR"
python3 - "$CLI_DIR" <<'PY'
import sys
out = sys.argv[1]
for n, name in [(100_000, "rows100k.csv"), (1_000_000, "rows1m.csv"), (5_000_000, "rows5m.csv")]:
    with open(f"{out}/{name}", "w") as f:
        f.write("id,name,flag,score,note\n")
        for i in range(1, n + 1):
            f.write(f"{i},user-{i:012},{'true' if i % 2 == 0 else 'false'},{(i % 10000) / 100:.2f},{'' if i % 5 == 0 else f'note-{i}'}\n")
PY
cli_run() {
  local label="$1" n="$2" csv="$3"
  shift 3
  local db="$DB/cli_${label}.ddb"
  rm -f "$db" "$db.wal" "$db.wal-idx"
  "$CLI" exec --db "$db" --sql "CREATE TABLE events (id INT64 PRIMARY KEY, name TEXT NOT NULL, flag BOOL NOT NULL, score FLOAT64 NOT NULL, note TEXT)" >/dev/null
  /usr/bin/time -f "{\"engine\":\"$LABEL\",\"rows\":$n,\"label\":\"$label\",\"wall_s\":%e,\"maxrss_kb\":%M}" \
    -o "$OUT/cli.jsonl" -a "$CLI" bulk-load --db "$db" --table events --input "$csv" "$@" >/dev/null
  printf '{"engine":"%s","rows":%s,"label":"%s","db_bytes":%s,"wal_bytes":%s}\n' \
    "$LABEL" "$n" "$label" "$(stat -c %s "$db" 2>/dev/null || echo 0)" "$(stat -c %s "$db.wal" 2>/dev/null || echo 0)" \
    >> "$OUT/cli.jsonl"
}
if [ "$ENGINE" = "v3.0.0" ]; then
  cli_run rows100k 100000 "$CLI_DIR/rows100k.csv" --batchSize 10000
  cli_run rows1m 1000000 "$CLI_DIR/rows1m.csv" --batchSize 10000
  if [ "$FULL" = "1" ]; then
    cli_run rows5m 5000000 "$CLI_DIR/rows5m.csv" --batchSize 10000
  fi
else
  cli_run rows100k 100000 "$CLI_DIR/rows100k.csv" --progress-every 50000
  cli_run rows1m 1000000 "$CLI_DIR/rows1m.csv" --progress-every 500000
  if [ "$FULL" = "1" ]; then
    cli_run rows5m 5000000 "$CLI_DIR/rows5m.csv" --progress-every 1000000
  fi
fi

echo "== $LABEL: done; raw results in $OUT =="
