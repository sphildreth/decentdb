"""Multi-threaded stress coverage for GIL-released native driver paths.

The native ``_fastdecode`` helpers release the GIL around blocking engine
calls (statement step, batch execution, and row-view fetches). These tests
exercise that release with several reader connections and one writer while
mixing ``fetchone``, ``fetchmany``, ``fetchall``, ``execute`` and
``executemany`` on a wide, nullable, schema-agnostic table.
"""
import gc
import threading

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


def _connect(path):
    return decentdb.connect(
        path,
        options="cache_size=64MB;paged_row_storage=true;wal_sync_mode=full",
        stmt_cache_size=128,
    )


def _make_rows(start, count):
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
        for i in range(start, start + count)
    ]


def test_concurrent_writer_and_readers_mix_all_fetch_modes(tmp_path):
    db_path = str(tmp_path / "concurrent_generic.ddb")
    conn = _connect(db_path)
    cur = conn.cursor()
    cur.execute(SCHEMA)
    cur.execute("BEGIN")
    cur.executemany(
        "INSERT INTO wide_items VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        _make_rows(1, 2_000),
    )
    cur.execute("COMMIT")
    conn.close()

    reader_count = 6
    writer_batches = 24
    rows_per_batch = 100
    barrier = threading.Barrier(reader_count + 1)
    errors = []
    reader_observations = []
    stop = threading.Event()

    def reader(reader_id):
        local = {"point": 0, "many": 0, "all": 0}
        try:
            conn = _connect(db_path)
            cur = conn.cursor()
            barrier.wait()
            for step in range(120):
                if stop.is_set():
                    break
                lookup = (step * 37 + reader_id) % 2_000 + 1
                cur.execute(
                    "SELECT * FROM wide_items WHERE id = $1", (lookup,)
                )
                row = cur.fetchone()
                assert row is not None
                assert row[0] == lookup
                assert row[2] == f"Item Title Number {lookup}"
                local["point"] += 1

                cur.execute(
                    "SELECT id, code, qty, price, note FROM wide_items "
                    "WHERE id >= $1 ORDER BY id LIMIT 50",
                    (1,),
                )
                chunk = cur.fetchmany(20)
                assert len(chunk) == 20
                assert [r[0] for r in chunk] == list(range(1, 21))
                local["many"] += len(chunk)

                cur.execute(
                    "SELECT * FROM wide_items WHERE id >= 1 AND id <= 500"
                )
                rows = cur.fetchall()
                assert len(rows) == 500
                assert rows[0][0] == 1 and rows[-1][0] == 500
                local["all"] += len(rows)

                # Re-read the first row so the GIL-released point path and
                # the generic decoder are exercised against writer churn.
                cur.execute(
                    "SELECT id, code, qty, price FROM wide_items WHERE id = $1",
                    (1,),
                )
                assert cur.fetchone() == (
                    1,
                    "CODE-0000001",
                    3,
                    0.37,
                )
            reader_observations.append(local)
            conn.close()
        except Exception as exc:  # pragma: no cover - failure path
            errors.append((reader_id, repr(exc)))
            stop.set()

    def writer():
        try:
            conn = _connect(db_path)
            cur = conn.cursor()
            barrier.wait()
            for batch in range(writer_batches):
                if stop.is_set():
                    break
                cur.execute("BEGIN")
                cur.executemany(
                    "INSERT INTO wide_items VALUES "
                    "($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
                    _make_rows(100_000 + batch * rows_per_batch, rows_per_batch),
                )
                cur.execute("COMMIT")
            conn.close()
        except Exception as exc:  # pragma: no cover - failure path
            errors.append(("writer", repr(exc)))
            stop.set()

    threads = [threading.Thread(target=reader, args=(i,)) for i in range(reader_count)]
    threads.append(threading.Thread(target=writer))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=120)
        assert not thread.is_alive(), "concurrency stress thread did not finish"

    assert not errors, f"concurrent worker errors: {errors}"
    assert len(reader_observations) == reader_count

    conn = _connect(db_path)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM wide_items")
    total = cur.fetchone()[0]
    expected = 2_000 + writer_batches * rows_per_batch
    assert total == expected, (total, expected)

    # No corruption: every point-reader row still round-trips exactly.
    for reader_id in range(reader_count):
        lookup = reader_id + 101
        cur.execute("SELECT * FROM wide_items WHERE id = $1", (lookup,))
        assert cur.fetchone() == _make_rows(lookup, 1)[0]

    cur.execute("SELECT id, code FROM wide_items ORDER BY id")
    fetched = cur.fetchall()
    assert len(fetched) == total
    assert fetched[0][0] == 1
    conn.close()


def test_repeated_point_reads_do_not_leak_python_objects(tmp_path):
    """Loop the GIL-released fetchone path and confirm object counts settle."""
    db_path = str(tmp_path / "generic_refcount.ddb")
    conn = _connect(db_path)
    cur = conn.cursor()
    cur.execute(SCHEMA)
    cur.execute("BEGIN")
    cur.executemany(
        "INSERT INTO wide_items VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        _make_rows(1, 500),
    )
    cur.execute("COMMIT")

    def hammer():
        for _ in range(2_000):
            cur.execute("SELECT * FROM wide_items WHERE id = $1", (321,))
            assert cur.fetchone() is not None

    hammer()
    gc.collect()
    baseline = len(gc.get_objects())
    for _ in range(3):
        hammer()
        gc.collect()
        current = len(gc.get_objects())
        assert current - baseline < 2_000, (
            f"object count grew from {baseline} to {current}"
        )
        baseline = current
    conn.close()
