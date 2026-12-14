"""Columnar ingest and Arrow import tests for the Python driver."""

from __future__ import annotations

import array
import gc

import pytest

import decentdb


@pytest.fixture()
def connection():
    conn = decentdb.connect(":memory:")
    yield conn
    conn.close()


def test_insert_columns_stdlib_arrays_and_null_masks(connection):
    connection.execute(
        "CREATE TABLE ingest (a INTEGER, b REAL, c BOOLEAN, d TEXT, e BLOB)"
    )
    inserted = connection.cursor().insert_columns(
        "ingest",
        [
            array.array("q", [1, 2, 3]),
            array.array("d", [1.5, 2.5, 3.5]),
            array.array("b", [1, 0, 1]),
            ["x", None, "z"],
            [b"\x01", None, b"\x03"],
        ],
    )
    assert inserted == 3
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM ingest")
    assert cursor.fetchall() == [
        (1, 1.5, True, "x", b"\x01"),
        (2, 2.5, False, None, None),
        (3, 3.5, True, "z", b"\x03"),
    ]


def test_insert_columns_with_explicit_null_mask(connection):
    connection.execute("CREATE TABLE ingest (a INTEGER, b REAL)")
    inserted = connection.cursor().insert_columns(
        "ingest",
        {
            "a": (array.array("q", [1, 2, 3]), [False, True, False]),
            "b": (array.array("d", [1.0, 2.0, 3.0]), [False, False, True]),
        },
    )
    assert inserted == 3
    cursor = connection.cursor()
    cursor.execute("SELECT a, b FROM ingest")
    assert cursor.fetchall() == [(1, 1.0), (None, 2.0), (3, None)]


def test_insert_columns_explicit_insert_sql(connection):
    connection.execute("CREATE TABLE ingest (a INTEGER, b TEXT)")
    inserted = connection.cursor().insert_columns(
        "INSERT INTO ingest (a, b) VALUES (?, ?)",
        [array.array("q", [7, 8]), ["seven", "eight"]],
    )
    assert inserted == 2
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM ingest")
    assert cursor.fetchall() == [(7, "seven"), (8, "eight")]


def test_insert_columns_requires_matching_lengths(connection):
    connection.execute("CREATE TABLE ingest (a INTEGER, b INTEGER)")
    with pytest.raises(decentdb.ProgrammingError):
        connection.cursor().insert_columns(
            "ingest",
            [array.array("q", [1, 2]), array.array("q", [1])],
        )


def test_insert_columns_constraint_error_rolls_back_atomically(connection):
    connection.execute("CREATE TABLE ingest (id INTEGER PRIMARY KEY, value INTEGER)")
    with pytest.raises(decentdb.Error):
        connection.cursor().insert_columns(
            "ingest",
            {
                "id": array.array("q", [1, 2, 2, 3]),
                "value": array.array("q", [10, 20, 21, 30]),
            },
        )
    cursor = connection.cursor()
    cursor.execute("SELECT COUNT(*) FROM ingest")
    assert cursor.fetchone()[0] == 0
    # The connection stays usable after the rollback.
    cursor.insert_columns(
        "ingest",
        {"id": array.array("q", [1, 2]), "value": array.array("q", [10, 20])},
    )
    cursor.execute("SELECT COUNT(*) FROM ingest")
    assert cursor.fetchone()[0] == 2


def test_insert_columns_not_null_error_is_atomic(connection):
    connection.execute("CREATE TABLE ingest (id INTEGER NOT NULL)")
    with pytest.raises(decentdb.Error):
        connection.cursor().insert_columns(
            "ingest",
            {"id": (array.array("q", [1, 2, 3]), [False, False, True])},
        )
    cursor = connection.cursor()
    cursor.execute("SELECT COUNT(*) FROM ingest")
    assert cursor.fetchone()[0] == 0


def test_insert_columns_numpy_arrays_and_masked(connection):
    numpy = pytest.importorskip("numpy")
    connection.execute(
        "CREATE TABLE ingest (a INTEGER, b REAL, c BOOLEAN, d TEXT)"
    )
    inserted = connection.cursor().insert_columns(
        "ingest",
        {
            "a": numpy.array([1, 2, 3], dtype=numpy.int64),
            "b": numpy.array([1.5, 2.5, 3.5], dtype=numpy.float64),
            "c": numpy.array([True, False, True]),
            "d": numpy.array(["x", "y", "z"]),
        },
    )
    assert inserted == 3
    inserted = connection.cursor().insert_columns(
        "ingest",
        {
            "a": numpy.ma.MaskedArray([4, 5], mask=[False, True]),
            "b": numpy.array([4.5, 5.5]),
            "c": numpy.array([True, False]),
            "d": numpy.array(["p", "q"]),
        },
    )
    assert inserted == 2
    cursor = connection.cursor()
    cursor.execute("SELECT COUNT(*) FROM ingest")
    assert cursor.fetchone()[0] == 5
    cursor.execute("SELECT a FROM ingest ORDER BY b")
    assert cursor.fetchall() == [(1,), (2,), (3,), (4,), (None,)]


def test_insert_columns_rejects_two_dimensional_arrays(connection):
    numpy = pytest.importorskip("numpy")
    connection.execute("CREATE TABLE ingest (a INTEGER)")
    with pytest.raises(ValueError):
        connection.cursor().insert_columns(
            "ingest", {"a": numpy.zeros((2, 2), dtype=numpy.int64)}
        )


def test_insert_arrow_consumes_c_stream(connection):
    connection.execute("CREATE TABLE source (a INTEGER, b REAL, c BOOLEAN, d TEXT)")
    connection.execute(
        "INSERT INTO source VALUES (1, 1.5, true, 'x'), (2, 2.5, false, 'y')"
    )
    connection.execute("CREATE TABLE target (a INTEGER, b REAL, c BOOLEAN, d TEXT)")
    source_cursor = connection.cursor()
    source_cursor.execute("SELECT * FROM source")
    inserted = connection.insert_arrow("target", source_cursor)
    assert inserted == 2
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM target")
    assert cursor.fetchall() == [
        (1, 1.5, True, "x"),
        (2, 2.5, False, "y"),
    ]


def test_insert_arrow_rejects_non_arrow_sources(connection):
    connection.execute("CREATE TABLE target (a INTEGER)")
    with pytest.raises(decentdb.NotSupportedError):
        connection.insert_arrow("target", object())


def test_insert_columns_repeated_use_is_leak_free(connection):
    connection.execute("CREATE TABLE ingest (a INTEGER, b REAL)")
    cursor = connection.cursor()
    for _ in range(100):
        cursor.insert_columns(
            "ingest",
            {
                "a": array.array("q", [1, 2, 3]),
                "b": array.array("d", [1.0, 2.0, 3.0]),
            },
        )
    gc.collect()
    cursor.execute("SELECT COUNT(*) FROM ingest")
    assert cursor.fetchone()[0] == 300
