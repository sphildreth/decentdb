#!/usr/bin/env python3
"""
Fair apples-to-apples Python driver parity benchmark: DecentDB vs sqlite3.

Designed specifically to exercise real-world Python driver hot paths that are
NOT hardcoded into _fastdecode.c:
1. 10-column nullable wide table executemany() (bulk insert in one txn)
2. 10-column nullable wide table fetchall() and fetchmany(1000)
3. 10-column nullable wide table random point lookups (p50 / p95)
4. Parameterized single-row execute() insert loop (10k rows in one txn)
5. 4-thread concurrent point reads (tests GIL release / Py_BEGIN_ALLOW_THREADS)

Both engines use matched durability (WAL + synchronous=FULL by default, or
reduced-sync WAL when --sqlite-profile wal_normal is selected), matched 64 MiB
page cache, matched 128-entry statement cache, and standard multi-process
coordination.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import os
import random
import sqlite3
import sys
import time
from pathlib import Path

import decentdb


SCHEMA = """
CREATE TABLE wide_items (
    id INTEGER PRIMARY KEY,
    code TEXT NOT NULL,
    title TEXT NOT NULL,
    category TEXT,
    qty INTEGER NOT NULL,
    price REAL NOT NULL,
    discount REAL,
    active INTEGER NOT NULL,
    note TEXT,
    parent_id INTEGER
)
"""


def _cleanup(base: Path) -> None:
    for ext in ("", ".wal", "-wal", "-shm", ".coord", ".wal-idx"):
        p = Path(str(base) + ext)
        if p.exists():
            p.unlink()


def _make_rows(n: int) -> list[tuple]:
    return [
        (
            i,
            f"CODE-{i:07d}",
            f"Item Title Number {i}",
            None if i % 7 == 0 else f"cat-{i % 20}",
            (i * 3) % 500,
            round((i % 1000) * 0.37, 2),
            None if i % 5 == 0 else 0.15,
            1 if i % 2 == 0 else 0,
            None if i % 3 == 0 else f"optional note for item {i}",
            None if i % 11 == 0 else (i % 1000),
        )
        for i in range(1, n + 1)
    ]


def _configure_sqlite(conn: sqlite3.Connection, profile: str, cache_mb: int) -> None:
    cur = conn.cursor()
    if profile in ("wal_full", "wal_normal"):
        cur.execute("PRAGMA journal_mode=WAL")
        cur.execute("PRAGMA synchronous=FULL" if profile == "wal_full" else "PRAGMA synchronous=NORMAL")
    else:
        cur.execute("PRAGMA journal_mode=DELETE")
        cur.execute("PRAGMA synchronous=FULL")
    cur.execute("PRAGMA temp_store=MEMORY")
    cur.execute(f"PRAGMA cache_size=-{cache_mb * 1024}")
    cur.execute("PRAGMA foreign_keys=ON")


def _run_sqlite(
    db_path: Path,
    rows: list[tuple],
    single_rows: list[tuple],
    lookup_ids: list[int],
    thread_ids: list[list[int]],
    profile: str,
    cache_mb: int,
    stmt_cache: int,
) -> dict[str, float]:
    _cleanup(db_path)
    conn = sqlite3.connect(str(db_path), isolation_level=None, cached_statements=stmt_cache)
    _configure_sqlite(conn, profile, cache_mb)
    cur = conn.cursor()
    cur.execute(SCHEMA)
    cur.execute("CREATE INDEX idx_wide_code ON wide_items(code)")

    t0 = time.perf_counter()
    cur.execute("BEGIN")
    cur.executemany("INSERT INTO wide_items VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
    cur.execute("COMMIT")
    ins_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    cur.execute("BEGIN")
    for r in single_rows:
        cur.execute("INSERT INTO wide_items VALUES (?,?,?,?,?,?,?,?,?,?)", r)
    cur.execute("COMMIT")
    single_ins_s = time.perf_counter() - t0

    total_rows = len(rows) + len(single_rows)
    t0 = time.perf_counter()
    fetched = cur.execute("SELECT * FROM wide_items").fetchall()
    fetchall_s = time.perf_counter() - t0
    assert len(fetched) == total_rows

    t0 = time.perf_counter()
    cur.execute("SELECT * FROM wide_items")
    count = 0
    while True:
        chunk = cur.fetchmany(1000)
        if not chunk:
            break
        count += len(chunk)
    fetchmany_s = time.perf_counter() - t0
    assert count == total_rows

    lats: list[float] = []
    for k in lookup_ids:
        t0 = time.perf_counter()
        r = cur.execute("SELECT * FROM wide_items WHERE id = ?", (k,)).fetchone()
        lats.append((time.perf_counter() - t0) * 1000.0)
        assert r is not None
    lats.sort()
    p50_ms = lats[len(lats) // 2]
    p95_ms = lats[int(len(lats) * 0.95)]
    conn.close()

    def worker(ids: list[int]) -> None:
        c = sqlite3.connect(str(db_path), cached_statements=stmt_cache)
        _configure_sqlite(c, profile, cache_mb)
        cr = c.cursor()
        for k in ids:
            row = cr.execute("SELECT id, code, title, price FROM wide_items WHERE id = ?", (k,)).fetchone()
            assert row is not None
        c.close()

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(thread_ids)) as ex:
        list(ex.map(worker, thread_ids))
    conc_s = time.perf_counter() - t0
    total_q = sum(len(x) for x in thread_ids)

    return {
        "Wide 10-col executemany throughput": (len(rows) / ins_s, "rows/s", "higher"),
        "Wide 10-col single-row execute throughput": (len(single_rows) / single_ins_s, "rows/s", "higher"),
        "Wide 10-col fetchall": (fetchall_s, "s", "lower"),
        "Wide 10-col fetchmany(1000)": (fetchmany_s, "s", "lower"),
        "Wide 10-col point lookup p50": (p50_ms / 1000.0, "s", "lower"),
        "Wide 10-col point lookup p95": (p95_ms / 1000.0, "s", "lower"),
        "Concurrent 4-thread point reads": (total_q / conc_s, "qps", "higher"),
    }


def _run_decentdb(
    db_path: Path,
    rows: list[tuple],
    single_rows: list[tuple],
    lookup_ids: list[int],
    thread_ids: list[list[int]],
    options: str,
    stmt_cache: int,
) -> dict[str, float]:
    _cleanup(db_path)
    conn = decentdb.connect(str(db_path), options=options, stmt_cache_size=stmt_cache)
    cur = conn.cursor()
    cur.execute(SCHEMA)
    cur.execute("CREATE INDEX idx_wide_code ON wide_items(code)")

    t0 = time.perf_counter()
    cur.execute("BEGIN")
    cur.executemany("INSERT INTO wide_items VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", rows)
    cur.execute("COMMIT")
    ins_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    cur.execute("BEGIN")
    for r in single_rows:
        cur.execute("INSERT INTO wide_items VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", r)
    cur.execute("COMMIT")
    single_ins_s = time.perf_counter() - t0
    conn.checkpoint()

    total_rows = len(rows) + len(single_rows)
    t0 = time.perf_counter()
    cur.execute("SELECT * FROM wide_items")
    fetched = cur.fetchall()
    fetchall_s = time.perf_counter() - t0
    assert len(fetched) == total_rows

    t0 = time.perf_counter()
    cur.execute("SELECT * FROM wide_items")
    count = 0
    while True:
        chunk = cur.fetchmany(1000)
        if not chunk:
            break
        count += len(chunk)
    fetchmany_s = time.perf_counter() - t0
    assert count == total_rows

    lats: list[float] = []
    for k in lookup_ids:
        t0 = time.perf_counter()
        cur.execute("SELECT * FROM wide_items WHERE id = $1", (k,))
        r = cur.fetchone()
        lats.append((time.perf_counter() - t0) * 1000.0)
        assert r is not None
    lats.sort()
    p50_ms = lats[len(lats) // 2]
    p95_ms = lats[int(len(lats) * 0.95)]
    conn.close()

    def worker(ids: list[int]) -> None:
        c = decentdb.connect(str(db_path), options=options, stmt_cache_size=stmt_cache)
        cr = c.cursor()
        for k in ids:
            cr.execute("SELECT id, code, title, price FROM wide_items WHERE id = $1", (k,))
            row = cr.fetchone()
            assert row is not None
        c.close()

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(thread_ids)) as ex:
        list(ex.map(worker, thread_ids))
    conc_s = time.perf_counter() - t0
    total_q = sum(len(x) for x in thread_ids)

    return {
        "Wide 10-col executemany throughput": (len(rows) / ins_s, "rows/s", "higher"),
        "Wide 10-col single-row execute throughput": (len(single_rows) / single_ins_s, "rows/s", "higher"),
        "Wide 10-col fetchall": (fetchall_s, "s", "lower"),
        "Wide 10-col fetchmany(1000)": (fetchmany_s, "s", "lower"),
        "Wide 10-col point lookup p50": (p50_ms / 1000.0, "s", "lower"),
        "Wide 10-col point lookup p95": (p95_ms / 1000.0, "s", "lower"),
        "Concurrent 4-thread point reads": (total_q / conc_s, "qps", "higher"),
    }


def _fmt(val: float, unit: str) -> str:
    if unit == "s":
        return f"{val:.6f}s"
    return f"{val:.1f} {unit}"


def main() -> int:
    parser = argparse.ArgumentParser(description="Fair Python driver parity benchmark (DecentDB vs sqlite3)")
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--single-rows", type=int, default=10_000)
    parser.add_argument("--point-reads", type=int, default=10_000)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--per-thread", type=int, default=5_000)
    parser.add_argument("--db-prefix", type=Path, required=True)
    parser.add_argument("--keep-db", action="store_true")
    parser.add_argument("--sqlite-profile", choices=["wal_full", "wal_normal", "delete_full"], default="wal_full")
    parser.add_argument("--sqlite-cache-mb", type=int, default=64)
    parser.add_argument("--decentdb-options", default="cache_size=64MB;paged_row_storage=true;wal_sync_mode=full")
    parser.add_argument("--stmt-cache-size", type=int, default=128)
    args = parser.parse_args()

    rows = _make_rows(args.rows)
    single_rows = _make_rows(args.rows + args.single_rows)[args.rows:]
    rng = random.Random(42)
    total = args.rows + args.single_rows
    lookup_ids = [rng.randint(1, total) for _ in range(args.point_reads)]
    thread_ids = [[rng.randint(1, total) for _ in range(args.per_thread)] for _ in range(args.threads)]

    sq_path = Path(f"{args.db_prefix}_sqlite.db")
    ddb_path = Path(f"{args.db_prefix}_decentdb.ddb")

    sq = _run_sqlite(sq_path, rows, single_rows, lookup_ids, thread_ids, args.sqlite_profile, args.sqlite_cache_mb, args.stmt_cache_size)
    ddb = _run_decentdb(ddb_path, rows, single_rows, lookup_ids, thread_ids, args.decentdb_options, args.stmt_cache_size)

    if not args.keep_db:
        _cleanup(sq_path)
        _cleanup(ddb_path)

    ddb_better: list[str] = []
    sq_better: list[str] = []
    ties: list[str] = []

    for name, (sv, unit, direction) in sq.items():
        dv = ddb[name][0]
        if direction == "higher":
            if dv > sv * 1.01:
                ddb_better.append(f"{name}: {_fmt(dv, unit)} vs {_fmt(sv, unit)} ({dv / sv:.2f}x higher)")
            elif sv > dv * 1.01:
                sq_better.append(f"{name}: {_fmt(sv, unit)} vs {_fmt(dv, unit)} ({sv / dv:.2f}x higher)")
            else:
                ties.append(f"{name}: {_fmt(dv, unit)} vs {_fmt(sv, unit)}")
        else:
            if dv < sv * 0.99:
                ddb_better.append(f"{name}: {_fmt(dv, unit)} vs {_fmt(sv, unit)} ({sv / dv:.2f}x faster/lower)")
            elif sv < dv * 0.99:
                sq_better.append(f"{name}: {_fmt(sv, unit)} vs {_fmt(dv, unit)} ({dv / sv:.2f}x faster/lower)")
            else:
                ties.append(f"{name}: {_fmt(dv, unit)} vs {_fmt(sv, unit)}")

    print("=== Driver Parity Comparison (DecentDB vs SQLite) ===")
    print("DecentDB better at:")
    for item in (ddb_better or ["none"]):
        print(f"- {item}")
    print("SQLite better at:")
    for item in (sq_better or ["none"]):
        print(f"- {item}")
    print("Ties:")
    for item in (ties or ["none"]):
        print(f"- {item}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
