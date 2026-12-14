#!/usr/bin/env python3
"""Numerical columnar-fetch benchmark: DecentDB fetchnumpy() vs sqlite3.

Compares an apples-to-apples 100k-row numeric read:

* DecentDB: ``Cursor.fetchnumpy()`` / ``Cursor.fetch_columns()``, which step the
  native C ABI directly into contiguous per-column buffers.
* sqlite3: ``Cursor.fetchall()`` followed by NumPy array/column construction,
  the idiomatic conversion path used by numerical Python code today.

Both engines run in memory with matched statement caching. The benchmark prints
a JSON report and exits non-zero when the requested speedup target is missed.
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


def _build_rows(row_count: int):
    return [
        (index, index * 0.5 + 0.25, index % 2 == 0)
        for index in range(row_count)
    ]


def _measure(callable_, repeats: int, prepare=None) -> list[float]:
    """Collect elapsed seconds reported by ``callable_``.

    ``prepare`` runs before each sample outside the measured region so result
    deallocation never contaminates the conversion throughput measurement.
    """
    samples = []
    for _ in range(repeats):
        if prepare is not None:
            prepare()
        samples.append(callable_())
    return samples


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--target-speedup", type=float, default=5.0)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")
    if args.repeats < 1:
        parser.error("--repeats must be positive")

    try:
        import numpy as np
    except ImportError:
        print("bench_columnar_fetch requires NumPy (pip install numpy)", file=sys.stderr)
        return 2

    rows = _build_rows(args.rows)

    decent = decentdb.connect(":memory:")
    decent.execute("CREATE TABLE nums (id INTEGER, value REAL, flag BOOLEAN)")
    decent.execute("BEGIN")
    decent.cursor().executemany(
        "INSERT INTO nums (id, value, flag) VALUES (?, ?, ?)", rows
    )
    decent.execute("COMMIT")

    sqlite = sqlite3.connect(":memory:")
    sqlite.execute("CREATE TABLE nums (id INTEGER, value REAL, flag BOOLEAN)")
    sqlite.execute("BEGIN")
    sqlite.executemany("INSERT INTO nums (id, value, flag) VALUES (?, ?, ?)", rows)
    sqlite.execute("COMMIT")

    decent_cursor = decent.cursor()
    sqlite_cursor = sqlite.cursor()

    # Keep the most recent result alive until the next prepare() call so array
    # deallocation stays outside the measured conversion region.
    keep = {"decent": None, "sqlite": None}

    def free_previous():
        keep["decent"] = None
        keep["sqlite"] = None

    def decent_timed():
        decent_cursor.execute("SELECT id, value, flag FROM nums")
        start = time.perf_counter()
        keep["decent"] = decent_cursor.fetchnumpy()
        return time.perf_counter() - start

    def sqlite_timed():
        sqlite_cursor.execute("SELECT id, value, flag FROM nums")
        start = time.perf_counter()
        keep["sqlite"] = np.array(sqlite_cursor.fetchall())
        return time.perf_counter() - start

    # Warm both paths once.
    warm_decent = decent_timed()
    warm_sqlite = sqlite_timed()
    assert keep["decent"]["id"].tolist() == list(range(args.rows))
    assert keep["sqlite"][:, 0].tolist() == list(range(args.rows))
    free_previous()

    decent_samples = _measure(decent_timed, args.repeats, free_previous)
    sqlite_samples = _measure(sqlite_timed, args.repeats, free_previous)
    free_previous()
    decent_best = min(decent_samples)
    sqlite_best = min(sqlite_samples)
    decent_median = statistics.median(decent_samples)
    sqlite_median = statistics.median(sqlite_samples)
    speedup = sqlite_best / decent_best if decent_best else float("inf")

    payload = {
        "rows": args.rows,
        "repeats": args.repeats,
        "decentdb_fetchnumpy": {
            "best_seconds": decent_best,
            "median_seconds": decent_median,
            "samples": decent_samples,
        },
        "sqlite3_fetchall_numpy": {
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
