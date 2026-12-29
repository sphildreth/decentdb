#!/usr/bin/env python3
"""CI correctness and performance regression gate comparing DecentDB vs sqlite3.

Guards against regressions identified in DDB-131, DDB-132, DDB-136, DDB-142, and DDB-143:
- Qualified GROUP BY over indexed foreign keys vs sqlite3 reference
- Multi-table JOINs, window functions, and DISTINCT equivalence vs sqlite3
- 3-process competing writers using BEGIN IMMEDIATE / retrying_transaction
- Latency guardrails for point lookup, point-miss lookup (guards against the 2,000x
  regression), indexed range scan, grouped SELECT, and bulk insert/delete

Exit code 0 when all correctness checks and latency guardrails pass; non-zero otherwise.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

import decentdb


def _ledger_worker(db_path: str, worker_id: int, txns_per_worker: int) -> None:
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=10_000,
    )
    try:
        for i in range(txns_per_worker):
            first = worker_id * 10_000 + i * 2 + 1

            def _write(c):
                c.execute(
                    "INSERT INTO ledger(id, cents) VALUES (?, 1), (?, 2)",
                    (first, first + 1),
                )

            conn.retrying_transaction(_write, max_attempts=50, timeout=60.0)
    finally:
        conn.close()


def check_qualified_group_by_and_sql_equivalence(tmp_dir: Path) -> None:
    """Verify qualified GROUP BY (DDB-132), JOINs, windows, and DISTINCT against sqlite3."""
    ddb_path = str(tmp_dir / "equiv.ddb")
    sq_path = str(tmp_dir / "equiv.sqlite")

    schema = [
        "CREATE TABLE parents (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL)",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL, amount INTEGER NOT NULL, FOREIGN KEY(parent_id) REFERENCES parents(id))",
        "CREATE INDEX idx_children_parent ON children(parent_id)",
    ]
    parents = [(1, 10), (2, 10), (3, 20), (4, 20), (5, 30)]
    children = [
        (1, 1, 10),
        (2, 2, 10),
        (3, 3, 15),
        (4, 4, 25),
        (5, 5, 5),
        (6, 1, 7),
    ]

    queries = [
        (
            "qualified_group_by_indexed_fk",
            "SELECT p.bucket, COUNT(c.id), SUM(c.amount) "
            "FROM parents p JOIN children c ON c.parent_id = p.id "
            "GROUP BY p.bucket ORDER BY p.bucket",
        ),
        (
            "distinct_buckets",
            "SELECT DISTINCT p.bucket FROM parents p ORDER BY p.bucket",
        ),
        (
            "window_rank",
            "SELECT c.id, c.parent_id, c.amount, "
            "RANK() OVER (PARTITION BY c.parent_id ORDER BY c.amount DESC, c.id ASC) "
            "FROM children c ORDER BY c.id",
        ),
        (
            "left_join_aggregate",
            "SELECT p.id, COUNT(c.id), COALESCE(SUM(c.amount), 0) "
            "FROM parents p LEFT JOIN children c ON c.parent_id = p.id "
            "GROUP BY p.id ORDER BY p.id",
        ),
    ]

    sq = sqlite3.connect(sq_path)
    ddb = decentdb.connect(ddb_path, options="paged_row_storage=true;wal_sync_mode=full")
    try:
        for ddl in schema:
            sq.execute(ddl)
            ddb.execute(ddl)
        sq.executemany("INSERT INTO parents VALUES (?, ?)", parents)
        sq.executemany("INSERT INTO children VALUES (?, ?, ?)", children)
        sq.commit()

        ddb.execute("BEGIN")
        cur = ddb.cursor()
        cur.executemany("INSERT INTO parents VALUES (?, ?)", parents)
        cur.executemany("INSERT INTO children VALUES (?, ?, ?)", children)
        cur.close()
        ddb.commit()

        for name, sql in queries:
            sq_rows = [tuple(r) for r in sq.execute(sql).fetchall()]
            ddb_rows = [tuple(r) for r in ddb.execute(sql).fetchall()]
            if ddb_rows != sq_rows:
                raise AssertionError(
                    f"Correctness mismatch in {name}:\n"
                    f"  sqlite3 : {sq_rows}\n"
                    f"  decentdb: {ddb_rows}"
                )
    finally:
        sq.close()
        ddb.close()


def check_multiprocess_ledger(tmp_dir: Path, workers: int = 3, txns: int = 25) -> None:
    """Verify 3-process competing writers lose zero acknowledged commits (DDB-131/136/142)."""
    db_path = str(tmp_dir / "ledger.ddb")
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=10_000,
    )
    try:
        conn.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        conn.commit()
    finally:
        conn.close()

    ctx = multiprocessing.get_context("spawn")
    procs = [ctx.Process(target=_ledger_worker, args=(db_path, w, txns)) for w in range(workers)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=60)
        if p.exitcode != 0:
            raise AssertionError(f"Ledger worker exited with code {p.exitcode}")

    conn = decentdb.connect(db_path, process_coordination="required")
    try:
        got = tuple(conn.execute("SELECT COUNT(*), SUM(cents) FROM ledger").fetchone())
        expected = (workers * txns * 2, workers * txns * 3)
        if got != expected:
            raise AssertionError(f"Ledger conservation failed: got {got}, expected {expected}")
    finally:
        conn.close()


def benchmark_guardrails(
    tmp_dir: Path,
    rows: int,
    max_ratio: float,
    miss_max_ratio: float,
) -> dict:
    """Run core latency guardrails against sqlite3 and fail on severe regressions."""
    ddb_path = str(tmp_dir / "perf.ddb")
    sq_path = str(tmp_dir / "perf.sqlite")
    data = [(i, i % 100, f"name-{i}", float(i) * 1.25) for i in range(1, rows + 1)]

    def _run_engine(kind: str) -> dict[str, float]:
        if kind == "sqlite":
            conn = sqlite3.connect(sq_path)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA cache_size=-65536")
            conn.execute(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, name TEXT NOT NULL, price REAL NOT NULL)"
            )
            conn.execute("CREATE INDEX idx_items_bucket ON items(bucket)")
            conn.commit()
            t0 = time.perf_counter()
            conn.execute("BEGIN")
            cur_ins = conn.cursor()
            cur_ins.executemany("INSERT INTO items VALUES (?, ?, ?, ?)", data)
            cur_ins.close()
            conn.commit()
            bulk_insert_s = time.perf_counter() - t0

            lookup_sql = "SELECT id, name, price FROM items WHERE id = ?"
            range_sql = "SELECT id, name FROM items WHERE id >= ? ORDER BY id LIMIT 25"
            group_sql = "SELECT bucket, COUNT(*), SUM(price) FROM items GROUP BY bucket"
        else:
            conn = decentdb.connect(
                ddb_path,
                options="cache_size=64MB;paged_row_storage=true;wal_sync_mode=full",
            )
            conn.execute(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, name TEXT NOT NULL, price REAL NOT NULL)"
            )
            conn.execute("CREATE INDEX idx_items_bucket ON items(bucket)")
            conn.commit()
            t0 = time.perf_counter()
            conn.execute("BEGIN")
            cur_ins = conn.cursor()
            cur_ins.executemany("INSERT INTO items VALUES (?, ?, ?, ?)", data)
            cur_ins.close()
            conn.commit()
            bulk_insert_s = time.perf_counter() - t0

            lookup_sql = "SELECT id, name, price FROM items WHERE id = ?"
            range_sql = "SELECT id, name FROM items WHERE id >= ? ORDER BY id LIMIT 25"
            group_sql = "SELECT bucket, COUNT(*), SUM(price) FROM items GROUP BY bucket"

        cur = conn.cursor()
        # Point lookups (hits)
        hits = 500
        t0 = time.perf_counter()
        for i in range(hits):
            key = (i * 37) % rows + 1
            cur.execute(lookup_sql, (key,))
            assert cur.fetchone() is not None
        point_hit_s = time.perf_counter() - t0

        # Point lookups (misses — specifically guards against the 2,000x regression in DDB-143)
        misses = 500
        t0 = time.perf_counter()
        for i in range(misses):
            key = rows + 1_000_000 + i
            cur.execute(lookup_sql, (key,))
            assert cur.fetchone() is None
        point_miss_s = time.perf_counter() - t0

        # Indexed range scans
        t0 = time.perf_counter()
        for b in range(50):
            cur.execute(range_sql, (b * 100 + 1,))
            cur.fetchall()
        range_scan_s = time.perf_counter() - t0

        # Grouped SELECT
        t0 = time.perf_counter()
        for _ in range(5):
            cur.execute(group_sql)
            assert len(cur.fetchall()) == 100
        grouped_s = time.perf_counter() - t0

        # Bulk DELETE
        del_start = rows - min(500, rows // 4)
        t0 = time.perf_counter()
        conn.execute("BEGIN")
        conn.execute("DELETE FROM items WHERE id > ?", (del_start,))
        conn.commit()
        bulk_delete_s = time.perf_counter() - t0

        cur.close()
        conn.close()
        return {
            "bulk_insert_s": bulk_insert_s,
            "point_hit_s": point_hit_s,
            "point_miss_s": point_miss_s,
            "range_scan_s": range_scan_s,
            "grouped_s": grouped_s,
            "bulk_delete_s": bulk_delete_s,
        }

    ddb_metrics = _run_engine("decentdb")
    sq_metrics = _run_engine("sqlite")

    failures = []
    ratios = {}
    for metric, ddb_val in ddb_metrics.items():
        sq_val = max(sq_metrics[metric], 1e-6)
        ratio = ddb_val / sq_val
        ratios[metric] = round(ratio, 3)
        cap = miss_max_ratio if metric == "point_miss_s" else max_ratio
        if ratio > cap:
            failures.append(
                f"{metric}: decentdb={ddb_val*1000:.2f}ms vs sqlite={sq_val*1000:.2f}ms "
                f"(ratio {ratio:.2f}x > cap {cap:.2f}x)"
            )

    report = {
        "rows": rows,
        "decentdb": ddb_metrics,
        "sqlite": sq_metrics,
        "ratio_ddb_over_sqlite": ratios,
        "failures": failures,
    }
    if failures:
        raise AssertionError("Performance regression gate failed:\n  - " + "\n  - ".join(failures))
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=20_000, help="Dataset rows (default: 20000)")
    parser.add_argument(
        "--max-ratio",
        type=float,
        default=5.0,
        help="Max allowed DecentDB/SQLite ratio on general CI guardrail metrics (default: 5.0)",
    )
    parser.add_argument(
        "--miss-max-ratio",
        type=float,
        default=4.0,
        help="Max allowed DecentDB/SQLite ratio on point-miss lookups (default: 4.0)",
    )
    parser.add_argument("--json-output", default="", help="Optional JSON report path")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="decentdb-ci-gate-") as tmp:
        tmp_dir = Path(tmp)
        print("[1/3] Checking qualified GROUP BY, JOIN, window, and DISTINCT equivalence vs sqlite3...")
        check_qualified_group_by_and_sql_equivalence(tmp_dir)
        print("      OK")

        print("[2/3] Checking 3-process competing writers with retrying_transaction + BEGIN IMMEDIATE...")
        check_multiprocess_ledger(tmp_dir)
        print("      OK")

        print(f"[3/3] Running latency guardrails (rows={args.rows})...")
        report = benchmark_guardrails(tmp_dir, args.rows, args.max_ratio, args.miss_max_ratio)
        for metric, ratio in report["ratio_ddb_over_sqlite"].items():
            ddb_ms = report["decentdb"][metric] * 1000.0
            sq_ms = report["sqlite"][metric] * 1000.0
            print(f"      {metric:15s}: decentdb={ddb_ms:8.2f}ms  sqlite={sq_ms:8.2f}ms  ratio={ratio:.3f}x")
        print("      OK")

        if args.json_output:
            out_path = Path(args.json_output)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    return 0


if __name__ == "__main__":
    sys.exit(main())
