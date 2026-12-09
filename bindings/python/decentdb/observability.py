"""W3C trace-context helpers for DecentDB applications."""

from __future__ import annotations

import re
import secrets
from typing import Optional

_TRACEPARENT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def create_traceparent(*, trace_id: Optional[str] = None, span_id: Optional[str] = None, sampled: bool = True) -> str:
    """Create a version-00 traceparent, generating IDs when omitted."""
    trace = trace_id or secrets.token_hex(16)
    span = span_id or secrets.token_hex(8)
    _validate_id(trace, 32, "trace_id")
    _validate_id(span, 16, "span_id")
    return f"00-{trace}-{span}-{'01' if sampled else '00'}"


def parse_traceparent(value: str) -> Optional[dict]:
    """Parse a version-00 traceparent, returning None when invalid."""
    match = _TRACEPARENT.match(value or "")
    if not match:
        return None
    trace, span, flags = match.groups()
    if int(trace, 16) == 0 or int(span, 16) == 0:
        return None
    return {
        "trace_id": trace,
        "span_id": span,
        "sampled": bool(int(flags, 16) & 0x01),
        "traceparent": value,
    }


def child_traceparent(parent: str, *, span_id: Optional[str] = None, sampled: Optional[bool] = None) -> Optional[str]:
    """Create a child span ID while preserving the parent trace ID."""
    parsed = parse_traceparent(parent)
    if parsed is None:
        return None
    return create_traceparent(
        trace_id=parsed["trace_id"],
        span_id=span_id,
        sampled=parsed["sampled"] if sampled is None else sampled,
    )


def _validate_id(value: str, length: int, name: str) -> None:
    if len(value) != length or any(character not in "0123456789abcdef" for character in value):
        raise ValueError(f"{name} must be {length} lowercase hex characters")
    if int(value, 16) == 0:
        raise ValueError(f"{name} must be non-zero")
