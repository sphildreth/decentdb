"""Columnar fetch, NumPy, and Arrow C stream tests for the Python driver."""

from __future__ import annotations

import ctypes
import gc
import sys

import pytest

import decentdb
from decentdb import _fastdecode


class _ArrowSchema(ctypes.Structure):
    pass


_ArrowSchemaPtr = ctypes.POINTER(_ArrowSchema)
_ArrowSchema._fields_ = [
    ("format", ctypes.c_char_p),
    ("name", ctypes.c_char_p),
    ("metadata", ctypes.c_char_p),
    ("flags", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("children", ctypes.POINTER(_ArrowSchemaPtr)),
    ("dictionary", _ArrowSchemaPtr),
    ("release", ctypes.c_void_p),
    ("private_data", ctypes.c_void_p),
]


class _ArrowArray(ctypes.Structure):
    pass


_ArrowArrayPtr = ctypes.POINTER(_ArrowArray)
_ArrowArray._fields_ = [
    ("length", ctypes.c_int64),
    ("null_count", ctypes.c_int64),
    ("offset", ctypes.c_int64),
    ("n_buffers", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("buffers", ctypes.POINTER(ctypes.c_void_p)),
    ("children", ctypes.POINTER(_ArrowArrayPtr)),
    ("dictionary", _ArrowArrayPtr),
    ("release", ctypes.c_void_p),
    ("private_data", ctypes.c_void_p),
]


_GetSchema = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, _ArrowSchemaPtr)
_GetNext = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, _ArrowArrayPtr)
_GetLastError = ctypes.CFUNCTYPE(ctypes.c_char_p, ctypes.c_void_p)
_ReleaseStream = ctypes.CFUNCTYPE(None, ctypes.c_void_p)
_ReleaseArray = ctypes.CFUNCTYPE(None, _ArrowArrayPtr)


class _ArrowArrayStream(ctypes.Structure):
    pass


_ArrowArrayStream._fields_ = [
    ("get_schema", _GetSchema),
    ("get_next", _GetNext),
    ("get_last_error", _GetLastError),
    ("release", _ReleaseStream),
    ("private_data", ctypes.c_void_p),
]


_get_capsule_pointer = ctypes.pythonapi.PyCapsule_GetPointer
_get_capsule_pointer.restype = ctypes.c_void_p
_get_capsule_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]


@pytest.fixture()
def cursor():
    connection = decentdb.connect(":memory:")
    cur = connection.cursor()
    cur.execute(
        "CREATE TABLE sample ("
        "id INTEGER, score REAL, active BOOLEAN, label TEXT, payload BLOB)"
    )
    cur.executemany(
        "INSERT INTO sample (id, score, active, label, payload) VALUES (?, ?, ?, ?, ?)",
        [
            (1, 1.5, True, "alpha", b"\x00\x01"),
            (None, 2.5, False, None, None),
            (3, None, None, "gamma", b"\xff"),
        ],
    )
    yield cur
    connection.close()


def test_fetch_columns_preserves_types_nulls_and_buffers(cursor):
    cursor.execute("SELECT * FROM sample")
    columns = cursor.fetch_columns()
    assert list(columns) == ["id", "score", "active", "label", "payload"]

    ids = columns["id"]
    assert ids.dtype == "int64"
    assert ids.length == 3
    assert ids.has_nulls
    assert list(memoryview(ids)) == [1, 0, 3]
    assert list(bytes(ids.null_mask)) == [1, 0, 1]

    scores = columns["score"]
    assert scores.dtype == "float64"
    assert list(memoryview(scores)) == [1.5, 2.5, 0.0]

    active = columns["active"]
    assert active.dtype == "bool"
    assert list(memoryview(active)) == [True, False, False]

    labels = columns["label"]
    assert labels.dtype == "utf8"
    offsets = list(memoryview(labels.offsets).cast("q"))
    data = bytes(memoryview(labels))
    assert data == b"alphagamma"
    assert [data[offsets[i] : offsets[i + 1]] for i in range(3)] == [
        b"alpha",
        b"",
        b"gamma",
    ]
    assert list(bytes(labels.null_mask)) == [1, 0, 1]

    payloads = columns["payload"]
    assert payloads.dtype == "binary"
    payload_offsets = list(memoryview(payloads.offsets).cast("q"))
    payload_data = bytes(memoryview(payloads))
    assert [
        payload_data[payload_offsets[i] : payload_offsets[i + 1]] for i in range(3)
    ] == [b"\x00\x01", b"", b"\xff"]


def test_fetch_columns_empty_result_keeps_schema(cursor):
    cursor.execute("SELECT * FROM sample WHERE 1 = 0")
    columns = cursor.fetch_columns()
    assert list(columns) == ["id", "score", "active", "label", "payload"]
    for column in columns.values():
        assert column.length == 0
        assert column.dtype == "null"


def test_fetch_columns_consumes_buffered_first_row(cursor):
    cursor.execute("SELECT * FROM sample")
    columns = cursor.fetch_columns()
    assert list(memoryview(columns["id"])) == [1, 0, 3]


def test_fetch_columns_remaining_rows_after_fetchone(cursor):
    cursor.execute("SELECT * FROM sample")
    assert cursor.fetchone()[0] == 1
    columns = cursor.fetch_columns()
    assert list(memoryview(columns["id"])) == [0, 3]


def test_fetch_columns_after_exhaustion_returns_empty_columns(cursor):
    cursor.execute("SELECT * FROM sample")
    cursor.fetchall()
    columns = cursor.fetch_columns()
    assert list(columns) == ["id", "score", "active", "label", "payload"]
    assert all(column.length == 0 for column in columns.values())


def test_python_fallback_matches_native(cursor, monkeypatch):
    cursor.execute("SELECT * FROM sample")
    native = cursor.fetch_columns()

    cursor.execute("SELECT * FROM sample")
    monkeypatch.setattr(cursor, "_native_fetch_columns", None)
    monkeypatch.setattr(cursor, "_native_batch_from_rows", None)
    fallback = cursor.fetch_columns()

    for name in native:
        assert native[name].dtype == fallback[name].dtype
        assert list(memoryview(native[name])) == list(memoryview(fallback[name]))


def test_column_buffer_refcount_tracks_batch(cursor):
    cursor.execute("SELECT * FROM sample")
    batch = cursor._fetch_column_batch(["id", "score", "active", "label", "payload"])
    baseline = sys.getrefcount(batch)
    column = batch.column(0)
    assert sys.getrefcount(batch) == baseline + 1
    del column
    gc.collect()
    assert sys.getrefcount(batch) == baseline


def test_fetchnumpy_values_and_masks(cursor):
    numpy = pytest.importorskip("numpy")
    cursor.execute("SELECT * FROM sample")
    arrays = cursor.fetchnumpy()
    assert isinstance(arrays["id"], numpy.ma.MaskedArray)
    assert arrays["id"].tolist() == [1, None, 3]
    assert isinstance(arrays["score"], numpy.ma.MaskedArray)
    assert arrays["score"].tolist() == [1.5, 2.5, None]
    assert isinstance(arrays["active"], numpy.ma.MaskedArray)
    assert arrays["active"].tolist() == [True, False, None]
    assert arrays["label"].tolist() == ["alpha", None, "gamma"]
    assert arrays["payload"].tolist() == [b"\x00\x01", None, b"\xff"]


def test_fetchnumpy_requires_numpy(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def _blocked_import(name, *args, **kwargs):
        if name == "numpy":
            raise ImportError("blocked for test")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _blocked_import)
    connection = decentdb.connect(":memory:")
    cur = connection.cursor()
    cur.execute("CREATE TABLE t (value INTEGER)")
    cur.execute("INSERT INTO t VALUES (1)")
    cur.execute("SELECT value FROM t")
    with pytest.raises(ImportError, match="pip install numpy"):
        cur.fetchnumpy()
    connection.close()


def test_arrow_schema_capsule_exports_formats(cursor):
    cursor.execute("SELECT * FROM sample")
    capsule = cursor.__arrow_c_schema__()
    schema = ctypes.cast(
        _get_capsule_pointer(capsule, b"arrow_schema"), _ArrowSchemaPtr
    )
    assert schema.contents.format == b"+s"
    assert schema.contents.n_children == 5
    formats = [
        schema.contents.children[index].contents.format for index in range(5)
    ]
    names = [schema.contents.children[index].contents.name for index in range(5)]
    assert formats == [b"l", b"g", b"b", b"u", b"z"]
    assert names == [b"id", b"score", b"active", b"label", b"payload"]
    release = ctypes.CFUNCTYPE(None, _ArrowSchemaPtr)(schema.contents.release)
    release(schema)


def test_arrow_stream_multibatch_and_release(cursor):
    cursor.execute("SELECT * FROM sample")
    cursor._arrow_batch_rows = 2
    capsule = cursor.__arrow_c_stream__()
    stream = ctypes.cast(
        _get_capsule_pointer(capsule, b"arrow_array_stream"),
        ctypes.POINTER(_ArrowArrayStream),
    )
    out_schema = _ArrowSchema()
    assert stream.contents.get_schema(
        ctypes.cast(stream, ctypes.c_void_p), ctypes.byref(out_schema)
    ) == 0
    assert out_schema.n_children == 5
    schema_release = ctypes.CFUNCTYPE(None, _ArrowSchemaPtr)(out_schema.release)
    schema_release(ctypes.byref(out_schema))

    lengths = []
    null_counts = []
    while True:
        batch = _ArrowArray()
        code = stream.contents.get_next(
            ctypes.cast(stream, ctypes.c_void_p), ctypes.byref(batch)
        )
        assert code == 0
        if not batch.release:
            break
        lengths.append(batch.length)
        assert batch.n_children == 5
        id_child = batch.children[0].contents
        assert id_child.length == batch.length
        null_counts.append(id_child.null_count)
        release = _ReleaseArray(batch.release)
        release(ctypes.byref(batch))
    assert lengths == [2, 1]
    assert sum(null_counts) == 1
    stream.contents.release(ctypes.cast(stream, ctypes.c_void_p))


def test_arrow_stream_empty_result(cursor):
    cursor.execute("SELECT * FROM sample WHERE 1 = 0")
    capsule = cursor.__arrow_c_stream__()
    stream = ctypes.cast(
        _get_capsule_pointer(capsule, b"arrow_array_stream"),
        ctypes.POINTER(_ArrowArrayStream),
    )
    batch = _ArrowArray()
    assert stream.contents.get_next(
        ctypes.cast(stream, ctypes.c_void_p), ctypes.byref(batch)
    ) == 0
    assert not batch.release
    stream.contents.release(ctypes.cast(stream, ctypes.c_void_p))


def test_arrow_export_does_not_break_gc(cursor):
    for _ in range(50):
        cursor.execute("SELECT * FROM sample")
        capsule = cursor.__arrow_c_stream__()
        del capsule
        cursor.execute("SELECT * FROM sample")
        cursor.fetch_columns()
    gc.collect()


def test_fastdecode_module_exposes_columnar_entry_points():
    if _fastdecode is None:
        pytest.skip("native _fastdecode extension is not built")
    assert hasattr(_fastdecode, "fetch_columns_native")
    assert hasattr(_fastdecode, "batch_from_python_rows")
    assert hasattr(_fastdecode, "arrow_schema_capsule")
    assert hasattr(_fastdecode, "arrow_stream_capsule")
