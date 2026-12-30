import multiprocessing
import os

import pytest

import decentdb


def _ledger_worker(db_path, worker):
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=10_000,
    )
    try:
        for i in range(25):
            first = worker * 100 + i * 2 + 1

            def _write(c):
                c.execute(
                    "INSERT INTO ledger(id, cents) VALUES (?, 1), (?, 2)",
                    (first, first + 1),
                )

            conn.retrying_transaction(_write, max_attempts=50, timeout=60.0)
    finally:
        conn.close()


def _immediate_holder(db_path, ready, go):
    conn = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=10_000,
    )
    try:
        with conn.immediate_transaction():
            cents = conn.execute("SELECT cents FROM ledger WHERE id = 1").fetchone()[0]
            ready.set()
            assert go.wait(timeout=15.0)
            conn.execute("UPDATE ledger SET cents = ? WHERE id = 1", (cents + 10,))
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


def test_begin_immediate_acquires_writer_lock_and_prevents_conflict(db_path):
    setup = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=10_000,
    )
    try:
        setup.execute(
            "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)"
        )
        setup.execute("INSERT INTO ledger(id, cents) VALUES (1, 100)")
        setup.commit()
    finally:
        setup.close()

    contender = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=150,
    )
    try:
        context = multiprocessing.get_context("spawn")
        ready = context.Event()
        go = context.Event()
        holder = context.Process(target=_immediate_holder, args=(db_path, ready, go))
        holder.start()
        try:
            assert ready.wait(timeout=15.0)
            with pytest.raises(decentdb.BusyError) as exc_info:
                contender.execute("UPDATE ledger SET cents = 999 WHERE id = 1")
            assert exc_info.value.is_retryable is True
            assert decentdb.is_retryable_error(exc_info.value) is True
            # Connection remains usable after timeout.
            assert contender.execute("SELECT cents FROM ledger WHERE id = 1").fetchone() == (100,)
        finally:
            go.set()
            holder.join(timeout=15.0)
        assert holder.exitcode == 0
    finally:
        contender.close()

    verify = decentdb.connect(db_path, process_coordination="required")
    try:
        assert verify.execute("SELECT cents FROM ledger WHERE id = 1").fetchone() == (110,)
    finally:
        verify.close()


def test_transaction_conflict_is_retryable_and_connection_remains_usable(db_path):
    conn_a = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=2_000,
    )
    conn_b = decentdb.connect(
        db_path,
        process_coordination="required",
        busy_timeout_ms=2_000,
    )
    try:
        conn_a.execute(
            "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)"
        )
        conn_a.execute("INSERT INTO ledger(id, cents) VALUES (1, 1)")
        conn_a.commit()

        conn_a.execute("BEGIN")
        assert conn_a.execute("SELECT cents FROM ledger WHERE id = 1").fetchone() == (1,)

        conn_b.execute("INSERT INTO ledger(id, cents) VALUES (2, 2)")
        conn_b.commit()

        with pytest.raises(decentdb.TransactionConflictError) as exc_info:
            conn_a.execute("INSERT INTO ledger(id, cents) VALUES (3, 3)")
        assert exc_info.value.is_retryable is True
        assert exc_info.value.subcode == "transaction.conflict"
        assert exc_info.value.sqlstate == "40001"
        assert decentdb.is_retryable_error(exc_info.value) is True

        # Safe rollback leaves the connection usable without reopen.
        conn_a.rollback()
        conn_a.retrying_transaction(
            lambda c: c.execute("INSERT INTO ledger(id, cents) VALUES (3, 3)")
        )
        assert conn_a.execute("SELECT COUNT(*), SUM(cents) FROM ledger").fetchone() == (3, 6)
    finally:
        conn_a.close()
        conn_b.close()


def test_retrying_transaction_does_not_retry_integrity_error(db_path):
    conn = decentdb.connect(db_path, process_coordination="required")
    try:
        conn.execute("CREATE TABLE uniq(id INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO uniq(id) VALUES (1)")
        conn.commit()

        attempts = 0

        def _dup(c):
            nonlocal attempts
            attempts += 1
            c.execute("INSERT INTO uniq(id) VALUES (1)")

        with pytest.raises(decentdb.IntegrityError) as exc_info:
            decentdb.run_in_transaction(conn, _dup, max_attempts=5)
        assert attempts == 1
        assert decentdb.is_retryable_error(exc_info.value) is False
        # Connection remains usable after failed transaction.
        assert conn.execute("SELECT COUNT(*) FROM uniq").fetchone() == (1,)
    finally:
        conn.close()
