import multiprocessing
import os
import time

import decentdb


def _ledger_worker(db_path, worker):
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        process_coordination_timeout_ms=10_000,
    )
    try:
        for i in range(25):
            first = worker * 100 + i * 2 + 1
            deadline = time.monotonic() + 60
            while True:
                try:
                    conn.execute("BEGIN")
                    conn.execute(
                        "INSERT INTO ledger(id, cents) VALUES (?, 1), (?, 2)",
                        (first, first + 1),
                    )
                    conn.commit()
                    break
                except Exception:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("worker could not commit after retries")
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = decentdb.connect(
                        db_path,
                        process_coordination="required",
                        process_coordination_timeout_ms=10_000,
                    )
                    time.sleep(0.01)
    finally:
        conn.close()


def test_process_coordination_options_and_sys_views(db_path):
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        process_coordination_timeout_ms=250,
    )
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (id INT64 PRIMARY KEY, value TEXT)")
        cur.execute("INSERT INTO t VALUES (?, ?)", (1, "one"))
        conn.commit()

        cur.execute("SELECT * FROM sys.process_coordination")
        row = cur.fetchone()
        assert row[0] == "required"
        assert row[1] is True
        assert row[2] is True
        assert row[3].endswith(".coord")

        cur.execute("SELECT * FROM sys.process_lock_metrics")
        metrics = cur.fetchone()
        assert metrics[0] >= 0
        assert metrics[8] >= 0
    finally:
        conn.close()

    assert os.path.exists(db_path + ".coord")


def test_multiprocess_explicit_ledger_transactions(db_path):
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        process_coordination_timeout_ms=10_000,
    )
    try:
        conn.execute(
            "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)"
        )
        conn.commit()
    finally:
        conn.close()

    context = multiprocessing.get_context("spawn")
    workers = [
        context.Process(target=_ledger_worker, args=(db_path, worker))
        for worker in range(3)
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=60)
        assert worker.exitcode == 0

    conn = decentdb.connect(db_path, process_coordination="required")
    try:
        assert conn.execute("SELECT COUNT(*), SUM(cents) FROM ledger").fetchone() == (
            150,
            225,
        )
    finally:
        conn.close()
