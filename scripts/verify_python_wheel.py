#!/usr/bin/env python3
"""Verify a pip-installed DecentDB Python package.

Used by the PyPI publication workflow after installing from the index, and
locally against a wheel/sdist. It deliberately imports only the installed
package so it mirrors what a real user gets.
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

EXPECTED_ABI_VERSION = 7


def _fail(message: str) -> int:
    print(f"FAIL: {message}", file=sys.stderr)
    return 1


def _smoke_sql(db_path: Path) -> None:
    import decentdb

    with decentdb.connect(str(db_path)) as conn:
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score FLOAT64)"
        )
        conn.execute("INSERT INTO t (id, name, score) VALUES (1, 'alpha', 1.5)")
        conn.execute("INSERT INTO t (id, name, score) VALUES (2, 'beta', 2.5)")

        row = conn.execute("SELECT id, name, score FROM t WHERE id = 1").fetchone()
        assert row is not None, "expected a row"
        assert row[0] == 1 and row[1] == "alpha" and row[2] == 1.5

        cursor = conn.execute("SELECT id, name, score FROM t ORDER BY id")
        columns = cursor.fetch_columns()
        assert set(columns) == {"id", "name", "score"}, columns.keys()
        assert len(memoryview(columns["id"])) == 2
        assert len(memoryview(columns["score"])) == 2

        if decentdb._fastdecode_native is not None:
            conn.execute(
                "CREATE TABLE arrow_copy (id INTEGER, name TEXT, score FLOAT64)"
            )
            source = conn.cursor()
            source.execute("SELECT id, name, score FROM t ORDER BY id")
            copied = conn.insert_arrow("arrow_copy", source)
            assert copied == 2, copied


def _smoke_sqlalchemy(db_path: Path) -> None:
    from sqlalchemy import create_engine, text

    engine = create_engine(f"decentdb+pysql:///{db_path}")
    try:
        with engine.connect() as conn:
            conn.execute(text("CREATE TABLE sa_t (id INTEGER PRIMARY KEY, v TEXT)"))
            conn.execute(text("INSERT INTO sa_t (id, v) VALUES (1, 'ok')"))
            conn.commit()
            result = conn.execute(text("SELECT v FROM sa_t WHERE id = 1"))
            assert result.fetchone()[0] == "ok"
    finally:
        engine.dispose()


def _smoke_numpy() -> None:
    import decentdb

    try:
        import numpy
    except ImportError:
        print("numpy is not installed; skipping NumPy smoke")
        return

    with decentdb.connect(":memory:") as conn:
        conn.execute("CREATE TABLE n (id INTEGER, score FLOAT64)")
        conn.execute("INSERT INTO n (id, score) VALUES (1, 1.5)")
        conn.execute("INSERT INTO n (id, score) VALUES (2, 2.5)")
        arrays = conn.execute("SELECT id, score FROM n").fetchnumpy()
        assert arrays["id"].tolist() == [1, 2]
        assert arrays["score"].tolist() == [1.5, 2.5]
        assert isinstance(arrays["id"], numpy.ndarray)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", help="Expected package version")
    parser.add_argument(
        "--require-fastdecode",
        action="store_true",
        help="Fail when the compiled _fastdecode accelerator did not load",
    )
    parser.add_argument(
        "--expect-bundled",
        action="store_true",
        help="Require the native library to come from decentdb/_native/",
    )
    parser.add_argument(
        "--require-sqlalchemy",
        action="store_true",
        help="Require SQLAlchemy and exercise the decentdb dialect",
    )
    parser.add_argument(
        "--skip-numpy",
        action="store_true",
        help="Skip the optional NumPy columnar smoke",
    )
    args = parser.parse_args(argv)

    import decentdb
    from decentdb import native as ddb_native

    print(f"decentdb package: {decentdb.__version__}")
    print(f"native engine:    {decentdb.engine_version()}")
    print(f"C ABI:            {decentdb.abi_version()}")
    print(f"native library:   {ddb_native.resolve_library_path()}")

    if args.version and decentdb.__version__ != args.version:
        return _fail(
            f"package version is {decentdb.__version__!r}, expected {args.version!r}"
        )

    abi = decentdb.abi_version()
    if abi != EXPECTED_ABI_VERSION:
        return _fail(f"native ABI is {abi}, expected {EXPECTED_ABI_VERSION}")

    library_path = Path(ddb_native.resolve_library_path())
    if args.expect_bundled and "_native" not in library_path.parts:
        return _fail(f"native library is not bundled in the wheel: {library_path}")

    fastdecode = getattr(decentdb, "_fastdecode_native", None)
    if args.require_fastdecode:
        if fastdecode is None:
            return _fail("the compiled _fastdecode accelerator is not available")
        for symbol in (
            "fetch_columns_native",
            "batch_from_python_rows",
            "arrow_schema_capsule",
            "arrow_stream_capsule",
        ):
            if not hasattr(fastdecode, symbol):
                return _fail(f"_fastdecode is missing {symbol}")
        print("fastdecode:       loaded")

    with tempfile.TemporaryDirectory(prefix="decentdb-wheel-smoke-") as tmp:
        _smoke_sql(Path(tmp) / "smoke.ddb")
        print("SQL smoke:        ok")
        if args.require_sqlalchemy:
            _smoke_sqlalchemy(Path(tmp) / "sqlalchemy.ddb")
            print("SQLAlchemy:       ok")

    if not args.skip_numpy:
        _smoke_numpy()
        print("NumPy:            ok")

    print("verify_python_wheel: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
