#!/usr/bin/env bash
# Scale and constraint-path measurements for one engine revision.
#
# These runs answer the questions the main matrix does not:
#   * Does batched `prepared_batch` (txn_batches) stay fast and bounded at 10M rows?
#   * Does it stay bounded for 3.5M wide rows (~3 GB source)?
#   * What do FK/CHECK-enforced loads cost?
#   * Does a constrained address space survive the 3 GB dataset?
#
# Usage: ENGINE=head|v3.0.0 ./scripts/run_scale.sh
set -euo pipefail

AUDIT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "$AUDIT_DIR/.." && pwd)"
ENGINE="${ENGINE:-head}"
WORK="${AUDIT_WORK:-$REPO_ROOT/.tmp/audit}"

if [ "$ENGINE" = "v3.0.0" ]; then
  BIN="$REPO_ROOT/.tmp/target-v3.0.0/release/audit-harness"
  OUT="$AUDIT_DIR/results/v3.0.0"
  DB="$WORK/db-scale-v3.0.0"
  TMP="$WORK/tmp-scale-v3.0.0"
else
  BIN="$REPO_ROOT/target/release/audit-harness"
  OUT="$AUDIT_DIR/results/head"
  DB="$WORK/db-scale-head"
  TMP="$WORK/tmp-scale-head"
fi

mkdir -p "$OUT" "$DB" "$TMP"
: > "$OUT/scale.jsonl"

run() {
  local name="$1" rows="$2" schema="$3" indexes="$4" batch="$5"
  shift 5
  mkdir -p "$TMP/$name"
  "$BIN" ingest --db "$DB/$name.ddb" --rows "$rows" --schema "$schema" \
    --indexes "$indexes" --strategy txn_batches --batch "$batch" \
    --checkpoint end --temp_dir "$TMP/$name" "$@" --out "$OUT/scale.jsonl" >/dev/null
}

echo "== $ENGINE: txn_batches scale =="
run txb_1m_pre_100k 1000000 narrow pre 100000
run txb_1m_fk_100k 1000000 fk none 100000 --enforce_fk
run txb_1m_check_100k 1000000 narrow none 100000 --enforce_check
run txb_10m_none_100k 10000000 narrow none 100000
run txb_10m_pre_100k 10000000 narrow pre 100000
run txb_3_5m_wide_none_100k 3500000 wide none 100000 --payload 700 --blob_len 64
run txb_3_5m_wide_none_10k 3500000 wide none 10000 --payload 700 --blob_len 64
if [ "${FULL:-0}" = "1" ]; then
  run txb_3_5m_wide_pre_100k 3500000 wide pre 100000 --payload 700 --blob_len 64
  run txb_17_8m_wide_none_100k 17800000 wide none 100000 --payload 700 --blob_len 64
fi

echo "== $ENGINE: constrained address space =="
mkdir -p "$TMP/limit"
(
  ulimit -v 2097152
  exec "$BIN" ingest --db "$DB/limit_3_5m_wide.ddb" --rows 3500000 --schema wide \
    --indexes none --strategy txn_batches --batch 100000 --payload 700 --blob_len 64 \
    --checkpoint end --temp_dir "$TMP/limit" --out "$OUT/scale.jsonl"
) > "$OUT/limit_3_5m_wide.out" 2> "$OUT/limit_3_5m_wide.err" || true

echo "done; see $OUT/scale.jsonl"
