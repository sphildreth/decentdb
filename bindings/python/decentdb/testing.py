"""Stable snapshot helpers for DecentDB binding tests."""

from __future__ import annotations

import datetime as _datetime
import decimal as _decimal
import json
from typing import Any, Iterable, Sequence


def format_value(value: Any) -> str:
    """Formats a value using the cross-binding snapshot convention."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return f"B:{str(value).lower()}"
    if isinstance(value, int):
        return f"I:{value}"
    if isinstance(value, float):
        return f"F:{value:.6f}"
    if isinstance(value, str):
        return f"T:{value}"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "X:" + bytes(value).hex()
    if isinstance(value, _decimal.Decimal):
        return f"F:{float(value):.6f}"
    if isinstance(value, (_datetime.datetime, _datetime.date, _datetime.time)):
        return f"T:{value.isoformat()}"
    return f"OTHER:{value!r}"


def rows_snapshot(rows: Iterable[Sequence[Any]]) -> list[list[str]]:
    """Returns typed text cells for rows, preserving order."""
    return [[format_value(cell) for cell in row] for row in rows]


def assert_rows_snapshot(rows: Iterable[Sequence[Any]], expected: Sequence[Sequence[str]]) -> None:
    """Asserts a stable row snapshot."""
    actual = rows_snapshot(rows)
    expected_rows = [list(row) for row in expected]
    if actual != expected_rows:
        raise AssertionError(f"row snapshot mismatch:\nactual={actual!r}\nexpected={expected_rows!r}")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=format_value)


def assert_schema_snapshot(actual: Any, expected: Any) -> None:
    """Compares schema snapshots/objects as canonical JSON."""
    left = _canonical_json(actual)
    right = _canonical_json(expected)
    if left != right:
        raise AssertionError(f"schema snapshot mismatch:\nactual={left}\nexpected={right}")
