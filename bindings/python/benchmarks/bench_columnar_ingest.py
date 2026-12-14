#!/usr/bin/env python3
"""Numerical columnar-ingest benchmark: DecentDB insert_columns vs sqlite3.

Compares an apples-to-apples 100k-row numeric bulk load:

* DecentDB: ``Cursor.insert_columns()`` feeding contiguous PEP 3118 buffers to
  the native 2048-row batch executor.
* sqlite3: ``executemany()`` with Python tuples, the idiomatic bulk-load path.

Both engines run in memory inside one explicit transaction. The benchmark
prints a JSON report and exits non-zero when the requested speedup is missed.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "bindings" / "python"))

import decentdb  # noqa: E402
import sqlite3  # noqa: E402


def _measure(callable_, repeats: int) -> list[float]:
    samples = []
    for _ in range(repeats):
        samples.append(callable_())
    return samples


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--target-speedup", type=float, default=3.0)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")
    if args.repeats < 1:
        parser.error("--repeats must be positive")

    try:
        import numpy as np
    except ImportError:
        print("bench_columnar_ingest requires NumPy (pip install numpy)", file=sys.stderr)
        return 2

    ids = np.arange(args.rows, dtype=np.int64)
    values = ids.astype(np.float64) * 0.5 + 0.25
    flags = (ids % 2 == 0)

    decent = decentdb.connect(
        ":memory:", options="cache_size=64MB;paged_row_storage=true;wal_sync_mode=full"
    )
    sqlite = sqlite3.connect(":memory:")
    sqlite.isolation_level = None
    decent.execute("CREATE TABLE nums (id INTEGER, value REAL, flag BOOLEAN)")
    sqlite.execute("CREATE TABLE nums (id INTEGER, value REAL, flag BOOLEAN)")

    def decent_ingest() -> float:
        decent.execute("DELETE FROM nums")
        decent.checkpoint()
        start = time.perf_counter()
        cute = decent.cursor()
        cute.insert_columns(
            "nums", {"id": ids, "value": values, "flag": flags}
        )
        return time.perf_counter() - start

    def sqlite_rows():
        # sqlite3.executemany only accepts Python scalars, so a NumPy user must
        # materialize the arrays first. This conversion is part of the measured
        # sqlite3 path; DecentDB consumes the same arrays directly.
        return zip(ids.tolist(), values.tolist(), flags.tolist())

    def sqlite_ingest() -> float:
        sqlite.execute("DELETE FROM nums")
        sqlite.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        start = time.perf_counter()
        sqlite.execute("BEGIN")
        sqlite.executemany(
            "INSERT INTO nums (id, value, flag) VALUES (?, ?, ?)", sqlite_rows()
        )
        sqlite.execute("COMMIT")
        return time.perf_counter() - start

    # Warm both paths once.
    decent_ingest()
    sqlite_ingest()
    assert decent.execute("SELECT COUNT(*) FROM nums").fetchone()[0] == args.rows
    assert sqlite.execute("SELECT COUNT(*) FROM nums").fetchone()[0] == args.rows

    decent_samples = _measure(decent_ingest, args.repeats)
    sqlite_samples = _measure(sqlite_ingest, args.repeats)
    decent_best = min(decent_samples)
    sqlite_best = min(sqlite_samples)
    decent_median = statistics.median(decent_samples)
    sqlite_median = statistics.median(sqlite_samples)
    speedup = sqlite_best / decent_best if decent_best else float("inf")
    payload = {
        "rows": args.rows,
        "repeats": args.repeats,
        "decentdb_insert_columns": {
            "best_seconds": decent_best,
            "median_seconds": decent_median,
            "samples": decent_samples,
        },
        "sqlite3_executemany": {
            "best_seconds": sqlite_best,
            "median_seconds": sqlite_median,
            "samples": sqlite_samples,
        },
        "best_speedup": speedup,
        "median_speedup": sqlite_median / decent_median if decent_median else None,
        "target_speedup": args.target_speedup,
        "passed": speedup >= args.target_speedup,
    }
    print(json.dumps(payload, indent=2))
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0 if payload["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
