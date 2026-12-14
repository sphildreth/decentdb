"""Regression tests for executemany typed-batch type inference (DDB-94).

Mixed-NULL batches must fall back to generic bound execution instead of raising
``TypeError`` from the native typed-batch extractor, and integer-only rows must
never be matched to a FLOAT64 fast-path signature (which silently coerced an
INTEGER column).
"""

import pytest
import decentdb


def connect(tmp_path, name):
    return decentdb.connect(str(tmp_path / name))


def test_integer_only_rows_use_integer_signature(tmp_path):
    conn = connect(tmp_path, "int_signature.ddb")
    cur = conn.cursor()
    native_batch = cur._native_execute_batch_typed_collected
    if native_batch is None:
        conn.close()
        pytest.skip("fastdecode typed batch extension is not built")

    seen_signatures = []

    def wrapped_native_batch(stmt_addr, first_row, rows_iterable, signature):
        seen_signatures.append(signature)
        return native_batch(stmt_addr, first_row, rows_iterable, signature)

    cur._native_execute_batch_typed_collected = wrapped_native_batch
    cur.execute("CREATE TABLE t (a INTEGER, b INTEGER, c INTEGER, d INTEGER)")
    cur.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?)",
        [(1, 2, 3, 4), (5, 6, 7, 8)],
    )
    conn.commit()

    assert "f" not in "".join(seen_signatures), seen_signatures
    cur.execute("SELECT a, b, c, d FROM t ORDER BY a")
    rows = cur.fetchall()
    assert rows == [(1, 2, 3, 4), (5, 6, 7, 8)]
    for row in rows:
        assert all(type(value) is int for value in row), row
    conn.close()


def test_mixed_null_integer_batch_does_not_raise(tmp_path):
    conn = connect(tmp_path, "mixed_null_int.ddb")
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (a INTEGER, b INTEGER, c INTEGER, d INTEGER)")
    cur.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?)",
        [(1, 2, 3, 4), (5, 6, None, None), (7, 8, 9, 10)],
    )
    conn.commit()

    cur.execute("SELECT a, b, c, d FROM t ORDER BY a")
    rows = cur.fetchall()
    assert rows == [(1, 2, 3, 4), (5, 6, None, None), (7, 8, 9, 10)]
    for row in rows:
        for value in row:
            if value is not None:
                assert type(value) is int, row
    conn.close()


def test_nullable_iiitt_batch_does_not_raise(tmp_path):
    conn = connect(tmp_path, "mixed_null_iiitt.ddb")
    cur = conn.cursor()
    cur.execute(
        "CREATE TABLE t (id INTEGER, a INTEGER, b INTEGER, label TEXT, catalog TEXT)"
    )
    cur.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?)",
        [
            (1, 2, 3, "label-a", "catalog-a"),
            (4, 5, 6, None, None),
            (7, 8, 9, "label-c", None),
        ],
    )
    conn.commit()

    cur.execute("SELECT id, a, b, label, catalog FROM t ORDER BY id")
    rows = cur.fetchall()
    assert rows == [
        (1, 2, 3, "label-a", "catalog-a"),
        (4, 5, 6, None, None),
        (7, 8, 9, "label-c", None),
    ]
    conn.close()


def test_nullable_float_batch_does_not_raise(tmp_path):
    conn = connect(tmp_path, "mixed_null_float.ddb")
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (id INTEGER, name TEXT, score FLOAT64)")
    cur.executemany(
        "INSERT INTO t VALUES (?, ?, ?)",
        [(1, "a", 1.5), (2, "b", None), (3, "c", 3.5)],
    )
    conn.commit()

    cur.execute("SELECT id, name, score FROM t ORDER BY id")
    rows = cur.fetchall()
    assert rows == [(1, "a", 1.5), (2, "b", None), (3, "c", 3.5)]
    assert type(rows[0][2]) is float
    conn.close()


def test_mixed_null_generator_input_keeps_all_rows(tmp_path):
    conn = connect(tmp_path, "mixed_null_generator.ddb")
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (a INTEGER, b INTEGER, c INTEGER, d INTEGER)")
    source = ((value, value + 1, None if value % 2 else value, value) for value in range(20))
    cur.executemany("INSERT INTO t VALUES (?, ?, ?, ?)", source)
    conn.commit()

    cur.execute("SELECT COUNT(*) FROM t")
    assert cur.fetchone()[0] == 20
    conn.close()
