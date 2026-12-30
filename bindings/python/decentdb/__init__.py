import collections
import contextlib
import ctypes
import datetime
import decimal
import itertools
from dataclasses import dataclass
import ipaddress
import json
import os
import random
import re
import time
import uuid
import warnings
import weakref
from collections.abc import Mapping

from ._version import __version__
from . import native as _native

_native.preload_library_for_extensions()

try:
    from . import _fastdecode as _fastdecode_native
except Exception:
    _fastdecode_native = None

from .native import (
    DDB_VALUE_BLOB,
    DDB_VALUE_BOOL,
    DDB_VALUE_DECIMAL,
    DDB_VALUE_CIDR,
    DDB_VALUE_DATE,
    DDB_VALUE_ENUM,
    DDB_VALUE_FLOAT64,
    DDB_VALUE_GEOGRAPHY,
    DDB_VALUE_GEOMETRY,
    DDB_VALUE_INTERVAL,
    DDB_VALUE_INT64,
    DDB_VALUE_NULL,
    DDB_VALUE_IPADDR,
    DDB_VALUE_MACADDR,
    DDB_VALUE_TIME,
    DDB_VALUE_TIMESTAMPTZ_MICROS,
    DDB_VALUE_TEXT,
    DDB_VALUE_TIMESTAMP_MICROS,
    DDB_VALUE_UUID,
    DdbValue,
    DdbValueView,
    ERR_CONSTRAINT,
    ERR_CORRUPTION,
    ERR_ERROR,
    ERR_FULL,
    ERR_INTERNAL,
    ERR_BUSY,
    ERR_TIMEOUT,
    ERR_CANCELED,
    ERR_QUEUE_FULL,
    ERR_QUEUE_CLOSED,
    DDB_WRITE_QUEUE_TIMEOUT_DEFAULT,
    ERR_INVALID,
    ERR_IO,
    ERR_LOCKED,
    ERR_NOMEM,
    ERR_NOT_FOUND,
    ERR_OK,
    ERR_PERMISSION,
    DdbWriteQueueMetrics,
    ERR_SQL,
    ERR_TRANSACTION,
    load_library,
)

# DB-API 2.0 globals
apilevel = "2.0"
threadsafety = 1
paramstyle = "qmark"

_BINARY_BYTES_TAGS = (DDB_VALUE_BLOB, DDB_VALUE_GEOMETRY, DDB_VALUE_GEOGRAPHY)


class Error(Exception):
    def __init__(self, message="", *, diagnostic=None, native_code=None):
        super().__init__(message)
        self.diagnostic = diagnostic
        self.native_code = native_code if native_code is not None else (
            diagnostic.get("code") if isinstance(diagnostic, Mapping) else None
        )
        self.code = self.native_code
        self.code_name = diagnostic.get("code_name") if isinstance(diagnostic, Mapping) else None
        self.subcode = diagnostic.get("subcode") if isinstance(diagnostic, Mapping) else None
        self.sqlstate = diagnostic.get("sqlstate") if isinstance(diagnostic, Mapping) else None
        self.retryable = diagnostic.get("retryable") if isinstance(diagnostic, Mapping) else None
        self.permanent = diagnostic.get("permanent") if isinstance(diagnostic, Mapping) else None

    @property
    def is_retryable(self):
        if self.retryable is not None:
            return bool(self.retryable)
        if self.subcode in (
            "transaction.conflict",
            "busy.writer_lock",
            "busy.reader_conflict",
            "coordination.lock_timeout",
        ):
            return True
        return self.native_code in (ERR_BUSY, ERR_LOCKED, ERR_TIMEOUT, ERR_QUEUE_FULL)


def is_retryable_error(exc):
    """Return True if ``exc`` is a retryable DecentDB contention or conflict error."""
    return isinstance(exc, Error) and bool(exc.is_retryable)


class Warning(Exception):
    pass


class InterfaceError(Error):
    pass


class DatabaseError(Error):
    pass


class InternalError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class BusyError(OperationalError):
    """Raised when a writer lock, coordination lock, or WAL refresh is temporarily busy."""


class TransactionConflictError(OperationalError):
    """Raised when a read-then-write transaction conflicts with a concurrent commit."""


class ProgrammingError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class DataError(DatabaseError):
    pass


class GeometryWKB:
    def __init__(self, data):
        self.data = bytes(data)


class GeographyWKB:
    def __init__(self, data):
        self.data = bytes(data)


@dataclass(frozen=True, slots=True)
class EnumValue:
    type_id: int
    label_id: int


@dataclass(frozen=True, slots=True)
class IntervalValue:
    months: int
    days: int
    micros: int


class NotSupportedError(DatabaseError):
    pass


class PerformanceWarning(UserWarning):
    pass


class Watch:
    def __init__(self, lib, watch):
        self._lib = lib
        self._watch = ctypes.c_void_p(watch.value if hasattr(watch, "value") else watch)
        self._closed = False

    def _ensure_open(self):
        if self._closed or not self._watch:
            raise ProgrammingError("Watch closed")

    def next_json(self, timeout_ms=0):
        self._ensure_open()
        if not hasattr(self._lib, "ddb_watch_next_json"):
            raise NotSupportedError("ddb_watch_next_json is not available in this native library")
        out = ctypes.c_char_p()
        code = self._lib.ddb_watch_next_json(
            self._watch,
            ctypes.c_uint32(int(timeout_ms)),
            ctypes.byref(out),
        )
        if code == ERR_TIMEOUT:
            return None
        if code != ERR_OK:
            _raise_error(code)
        try:
            return out.value.decode("utf-8") if out.value else ""
        finally:
            self._lib.ddb_string_free(ctypes.byref(out))

    def next(self, timeout_ms=0):
        raw = self.next_json(timeout_ms=timeout_ms)
        return None if raw is None else json.loads(raw)

    def close(self):
        if self._closed:
            return
        if self._watch and hasattr(self._lib, "ddb_watch_close"):
            ptr = ctypes.c_void_p(self._watch.value)
            code = self._lib.ddb_watch_close(ctypes.byref(ptr))
            if code != ERR_OK:
                _raise_error(code)
            self._watch = ptr
        self._closed = True

    def __enter__(self):
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


Date = datetime.date
Time = datetime.time
Timestamp = datetime.datetime
STRING = str
BINARY = bytes
NUMBER = float
DATETIME = datetime.datetime
ROWID = int
_UNIX_EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
_UNIX_EPOCH_DATE = datetime.date(1970, 1, 1)


def DateFromTicks(ticks):
    return datetime.datetime.fromtimestamp(ticks, datetime.timezone.utc).date()


def TimeFromTicks(ticks):
    return datetime.datetime.fromtimestamp(ticks, datetime.timezone.utc).time()


def TimestampFromTicks(ticks):
    return datetime.datetime.fromtimestamp(ticks, datetime.timezone.utc).replace(
        tzinfo=None
    )


def Binary(value):
    return bytes(value)


def _format_value_for_error(value, *, max_str=200, max_bytes=64):
    if value is None:
        return None
    if isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) <= max_bytes:
            return {"_type": "bytes", "hex": raw.hex(), "len": len(raw)}
        return {
            "_type": "bytes",
            "hex_prefix": raw[:max_bytes].hex(),
            "len": len(raw),
        }
    if isinstance(value, str):
        return value if len(value) <= max_str else value[:max_str] + "…"
    text = repr(value)
    return text if len(text) <= max_str else text[:max_str] + "…"


def _format_params_for_error(params, *, max_items=50):
    if params is None:
        return None
    if isinstance(params, Mapping):
        out = {}
        for i, (key, value) in enumerate(params.items()):
            if i >= max_items:
                out["_truncated"] = True
                break
            out[str(key)] = _format_value_for_error(value)
        return out
    try:
        seq = list(params)
    except TypeError:
        return _format_value_for_error(params)
    if len(seq) > max_items:
        seq = seq[:max_items] + ["<truncated>"]
    return [_format_value_for_error(value) for value in seq]


def _last_error_message():
    lib = load_library()
    message = getattr(lib, "decentdb_last_error_message", lib.ddb_last_error_message)()
    return message.decode("utf-8", errors="replace") if message else None


def _last_error_diagnostic():
    lib = load_library()
    last_error_json = getattr(lib, "decentdb_last_error_json", None)
    if last_error_json is None:
        return None
    out = ctypes.c_char_p()
    status = last_error_json(ctypes.byref(out))
    if status != ERR_OK or not out.value:
        return None
    try:
        raw = ctypes.string_at(out).decode("utf-8", errors="replace")
        return json.loads(raw)
    finally:
        lib.ddb_string_free(ctypes.byref(out))


def _raise_error(code, *, sql=None, params=None):
    lib = load_library()
    if isinstance(code, int):
        native_code = int(code)
        lib._last_error_code = native_code
    else:
        native_code = int(
            getattr(lib, "decentdb_last_error_code", lambda *_args: ERR_INTERNAL)(code)
        )
    message = _last_error_message() or f"Unknown error {native_code}"
    diagnostic = _last_error_diagnostic()
    if native_code == ERR_TRANSACTION and "no active SQL transaction" in message:
        message = "No active transaction: " + message
    _ = (sql, params)

    subcode = diagnostic.get("subcode") if isinstance(diagnostic, Mapping) else None
    if native_code == ERR_CONSTRAINT:
        raise IntegrityError(message, diagnostic=diagnostic, native_code=native_code)
    if subcode == "transaction.conflict" or (
        native_code == ERR_TRANSACTION
        and "transaction conflict" in message.lower()
    ):
        raise TransactionConflictError(
            message, diagnostic=diagnostic, native_code=native_code
        )
    if native_code in (ERR_BUSY, ERR_LOCKED, ERR_QUEUE_FULL) or (
        native_code == ERR_TIMEOUT and subcode == "coordination.lock_timeout"
    ) or (
        isinstance(subcode, str) and subcode.startswith("busy.")
    ):
        raise BusyError(message, diagnostic=diagnostic, native_code=native_code)
    if native_code in (
        ERR_TRANSACTION,
        ERR_IO,
        ERR_LOCKED,
        ERR_NOT_FOUND,
        ERR_BUSY,
        ERR_TIMEOUT,
        ERR_CANCELED,
        ERR_QUEUE_FULL,
        ERR_QUEUE_CLOSED,
    ):
        raise OperationalError(message, diagnostic=diagnostic, native_code=native_code)
    if native_code == ERR_SQL:
        raise ProgrammingError(message, diagnostic=diagnostic, native_code=native_code)
    if native_code == ERR_CORRUPTION:
        raise DatabaseError(message, diagnostic=diagnostic, native_code=native_code)
    if native_code == ERR_INTERNAL:
        raise InternalError(message, diagnostic=diagnostic, native_code=native_code)
    if native_code in (ERR_INVALID, ERR_PERMISSION, ERR_FULL, ERR_NOMEM, ERR_ERROR):
        raise DatabaseError(message, diagnostic=diagnostic, native_code=native_code)
    raise DatabaseError(message, diagnostic=diagnostic, native_code=native_code)


def _encode_queued_param(value):
    native = DdbValue()
    native.tag = DDB_VALUE_NULL
    keep_alive = []

    if value is None:
        return native, keep_alive
    if isinstance(value, bool):
        native.tag = DDB_VALUE_BOOL
        native.bool_value = 1 if value else 0
        return native, keep_alive
    if isinstance(value, int):
        native.tag = DDB_VALUE_INT64
        native.int64_value = value
        return native, keep_alive
    if isinstance(value, float):
        native.tag = DDB_VALUE_FLOAT64
        native.float64_value = value
        return native, keep_alive
    if isinstance(value, str):
        raw = value.encode("utf-8")
        native.tag = DDB_VALUE_TEXT
        native.data = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
        keep_alive.append(native.data)
        native.len = len(raw)
        return native, keep_alive
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        native.tag = DDB_VALUE_BLOB
        native.data = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
        keep_alive.append(native.data)
        native.len = len(raw)
        return native, keep_alive
    if isinstance(value, decimal.Decimal):
        t = value.as_tuple()
        exponent = t.exponent
        if not isinstance(exponent, int):
            raise DataError("Decimal NaN/Inf not supported")
        scale = -exponent
        if scale < 0:
            int_val = int(value)
            scale = 0
        elif scale > 18:
            quantized = value.quantize(decimal.Decimal(10) ** -18)
            scale = 18
            int_val = int(quantized * (decimal.Decimal(10) ** 18))
        else:
            int_val = int(value * (decimal.Decimal(10) ** scale))
        if int_val < -(2 ** 63) or int_val > (2 ** 63 - 1):
            raise DataError("Decimal value too large for DecentDB")
        native.tag = DDB_VALUE_DECIMAL
        native.decimal_scaled = int_val
        native.decimal_scale = int(scale)
        return native, keep_alive
    if isinstance(value, uuid.UUID):
        native.tag = DDB_VALUE_BLOB
        raw = value.bytes
        native.data = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
        keep_alive.append(native.data)
        native.len = len(raw)
        return native, keep_alive
    if isinstance(value, datetime.datetime):
        epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        aware = value.astimezone(datetime.timezone.utc) if value.tzinfo else value.replace(
            tzinfo=datetime.timezone.utc
        )
        native.tag = DDB_VALUE_TIMESTAMP_MICROS
        native.timestamp_micros = int((aware - epoch).total_seconds() * 1_000_000)
        return native, keep_alive
    if isinstance(value, datetime.time):
        raw = value.isoformat().encode("utf-8")
        native.tag = DDB_VALUE_TIME
        native.data = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
        keep_alive.append(native.data)
        native.len = len(raw)
        return native, keep_alive
    if isinstance(value, datetime.date):
        raw = value.isoformat().encode("utf-8")
        native.tag = DDB_VALUE_DATE
        native.data = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
        keep_alive.append(native.data)
        native.len = len(raw)
        return native, keep_alive

    raw = str(value).encode("utf-8")
    native.tag = DDB_VALUE_TEXT
    native.data = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
    keep_alive.append(native.data)
    native.len = len(raw)
    return native, keep_alive


def _prepare_queued_params(params):
    if not params:
        return [], []
    values = [DdbValue() for _ in params]
    keep_alive = []
    for index, value in enumerate(params):
        native, kept = _encode_queued_param(value)
        values[index] = native
        keep_alive.extend(kept)
    return values, keep_alive


def _build_open_options(
    options="",
    *,
    process_coordination=None,
    process_coordination_timeout_ms=None,
    write_queue_enabled=None,
    write_queue_capacity=None,
    write_queue_default_timeout_ms=None,
    write_queue_group_commit=None,
    write_queue_max_batch=None,
    write_queue_max_group_delay_us=None,
):
    option_items = []
    if options:
        if isinstance(options, str):
            stripped = options.strip()
            if stripped:
                option_items.append(stripped)
        else:
            option_items.append(str(options))
    if process_coordination is not None:
        option_items.append(f"process_coordination={str(process_coordination)}")
    if process_coordination_timeout_ms is not None:
        option_items.append(
            f"process_coordination_timeout_ms={int(process_coordination_timeout_ms)}"
        )
    if write_queue_enabled is not None:
        option_items.append(f"write_queue_enabled={str(bool(write_queue_enabled)).lower()}")
    if write_queue_capacity is not None:
        option_items.append(f"write_queue_capacity={int(write_queue_capacity)}")
    if write_queue_default_timeout_ms is not None:
        option_items.append(
            f"write_queue_default_timeout_ms={int(write_queue_default_timeout_ms)}"
        )
    if write_queue_group_commit is not None:
        option_items.append(f"write_queue_group_commit={str(write_queue_group_commit).lower()}")
    if write_queue_max_batch is not None:
        option_items.append(f"write_queue_max_batch={int(write_queue_max_batch)}")
    if write_queue_max_group_delay_us is not None:
        option_items.append(
            f"write_queue_max_group_delay_us={int(write_queue_max_group_delay_us)}"
        )
    return " ".join(option_items)


def _convert_params(sql, params):
    if params is None:
        return sql, []

    if isinstance(params, Mapping):
        if "?" in sql:
            raise ProgrammingError(
                "Mixed parameter styles are not supported: got named parameters with qmark placeholders"
            )

        param_map = {}
        new_params = []

        def replace(match):
            name = match.group(1)
            if name not in param_map:
                if name not in params:
                    raise ProgrammingError(f"Missing parameter '{name}'")
                param_map[name] = len(new_params) + 1
                new_params.append(params[name])
            return f"${param_map[name]}"

        new_sql = re.sub(r":([a-zA-Z_][a-zA-Z0-9_]*)", replace, sql)
        return new_sql, new_params

    if re.search(r":([a-zA-Z_][a-zA-Z0-9_]*)", sql) is not None:
        raise ProgrammingError(
            "Mixed parameter styles are not supported: got positional parameters with named placeholders"
        )

    if "?" in sql:
        parts = sql.split("?")
        if len(parts) - 1 != len(params):
            raise ProgrammingError(
                f"Incorrect number of parameters: expected {len(parts) - 1}, got {len(params)}"
            )
        new_sql = ""
        for i in range(len(parts) - 1):
            new_sql += parts[i] + f"${i + 1}"
        new_sql += parts[-1]
        return new_sql, params

    return sql, params


_TXN_CONTROL_RE = re.compile(
    r"^\s*(BEGIN|COMMIT|END|ROLLBACK|SAVEPOINT|RELEASE)\b",
    re.IGNORECASE,
)

_BEGIN_CONTROL_SQL = frozenset(
    {
        "BEGIN",
        "BEGIN TRANSACTION",
        "BEGIN DEFERRED",
        "BEGIN DEFERRED TRANSACTION",
    }
)
_BEGIN_IMMEDIATE_CONTROL_SQL = frozenset(
    {
        "BEGIN IMMEDIATE",
        "BEGIN IMMEDIATE TRANSACTION",
        "BEGIN EXCLUSIVE",
        "BEGIN EXCLUSIVE TRANSACTION",
    }
)
_COMMIT_CONTROL_SQL = frozenset({"COMMIT", "END", "END TRANSACTION"})
_ROLLBACK_CONTROL_SQL = frozenset({"ROLLBACK", "ROLLBACK TRANSACTION"})


def _normalize_control_sql(sql):
    return " ".join(sql.strip().rstrip(";").split()).upper()


def _transaction_control_kind(sql):
    normalized = _normalize_control_sql(sql)
    if normalized in _BEGIN_CONTROL_SQL:
        return "begin"
    if normalized in _BEGIN_IMMEDIATE_CONTROL_SQL:
        return "begin_immediate"
    if normalized in _COMMIT_CONTROL_SQL:
        return "commit"
    if normalized in _ROLLBACK_CONTROL_SQL:
        return "rollback"
    return None


def _is_direct_execute_sql(sql):
    return _TXN_CONTROL_RE.match(sql) is not None


def _is_dml_returning_sql(normalized_sql):
    return normalized_sql.startswith(("insert ", "update ", "delete ")) and (
        " returning " in f" {normalized_sql} "
    )


def _decode_ip_address_value(value):
    family = int(value.ip_family)
    if family == 4:
        return ipaddress.ip_address(ipaddress.IPv4Address(bytes(value.ip_cidr_addr_bytes[:4])))
    if family == 6:
        return ipaddress.ip_address(ipaddress.IPv6Address(bytes(value.ip_cidr_addr_bytes)))
    return None


def _decode_cidr_value(value):
    family = int(value.ip_family)
    prefix_len = int(value.cidr_prefix_len)
    if family == 4:
        addr = ipaddress.IPv4Address(bytes(value.ip_cidr_addr_bytes[:4]))
        return ipaddress.ip_network(f"{addr}/{prefix_len}", strict=True)
    if family == 6:
        addr = ipaddress.IPv6Address(bytes(value.ip_cidr_addr_bytes))
        return ipaddress.ip_network(f"{addr}/{prefix_len}", strict=True)
    return None


def _decode_date_value(value):
    return _UNIX_EPOCH_DATE + datetime.timedelta(days=int(value.date_days))


def _decode_time_value(value):
    micros = int(value.time_micros)
    seconds, microseconds = divmod(micros, 1_000_000)
    minutes, second = divmod(seconds, 60)
    hour, minute = divmod(minutes, 60)
    return datetime.time(hour, minute, second, microseconds)


def _decode_timestamptz_value(value):
    return _UNIX_EPOCH_UTC + datetime.timedelta(
        microseconds=int(value.timestamptz_micros)
    )


def _decode_interval_value(value):
    return IntervalValue(
        months=int(value.interval_months),
        days=int(value.interval_days),
        micros=int(value.interval_micros),
    )


def _decode_macaddr_value(value):
    length = int(value.ip_family)
    if length not in (6, 8):
        return None
    return ":".join(f"{int(value.ip_cidr_addr_bytes[i]):02x}" for i in range(length))


def _decode_semantic_value(value):
    tag = int(value.tag)
    if tag == DDB_VALUE_ENUM:
        return EnumValue(
            type_id=int(value.enum_type_id),
            label_id=int(value.enum_label_id),
        )
    if tag == DDB_VALUE_IPADDR:
        return _decode_ip_address_value(value)
    if tag == DDB_VALUE_CIDR:
        return _decode_cidr_value(value)
    if tag == DDB_VALUE_DATE:
        return _decode_date_value(value)
    if tag == DDB_VALUE_TIME:
        return _decode_time_value(value)
    if tag == DDB_VALUE_TIMESTAMPTZ_MICROS:
        return _decode_timestamptz_value(value)
    if tag == DDB_VALUE_INTERVAL:
        return _decode_interval_value(value)
    if tag == DDB_VALUE_MACADDR:
        return _decode_macaddr_value(value)
    return None


def _decode_ffi_value(lib, value):
    tag = int(value.tag)
    if tag == DDB_VALUE_NULL:
        return None
    if tag == DDB_VALUE_INT64:
        return int(value.int64_value)
    if tag == DDB_VALUE_FLOAT64:
        return float(value.float64_value)
    if tag == DDB_VALUE_BOOL:
        return bool(value.bool_value)
    if tag == DDB_VALUE_TEXT:
        if not value.data or value.len == 0:
            return ""
        return ctypes.string_at(value.data, value.len).decode("utf-8")
    if tag in _BINARY_BYTES_TAGS:
        if not value.data or value.len == 0:
            return b""
        return bytes(ctypes.string_at(value.data, value.len))
    if tag == DDB_VALUE_DECIMAL:
        return decimal.Decimal(int(value.decimal_scaled)) / (
            decimal.Decimal(10) ** int(value.decimal_scale)
        )
    if tag == DDB_VALUE_UUID:
        return bytes(bytearray(value.uuid_bytes))
    if tag == DDB_VALUE_TIMESTAMP_MICROS:
        return _UNIX_EPOCH_UTC + datetime.timedelta(
            microseconds=int(value.timestamp_micros)
        )
    return _decode_semantic_value(value)


def _string_out(lib, func, *args):
    out = ctypes.c_char_p()
    code = func(*args, ctypes.byref(out))
    if code != ERR_OK:
        _raise_error(code)
    try:
        return out.value.decode("utf-8") if out.value else ""
    finally:
        lib.ddb_string_free(ctypes.byref(out))


try:
    import array as _array_module
except ImportError:  # pragma: no cover - stdlib always provides array
    _array_module = None

try:
    import numpy as _numpy_module
except ImportError:  # pragma: no cover - NumPy stays optional
    _numpy_module = None


class _PythonColumnBuffer:
    """Pure-stdlib columnar buffer used when the native accelerator is absent."""

    __slots__ = (
        "_view",
        "dtype",
        "length",
        "has_nulls",
        "null_mask",
        "offsets",
        "data",
        "objects",
    )

    def __init__(
        self,
        *,
        view,
        dtype,
        length,
        has_nulls,
        null_mask=None,
        offsets=None,
        data=None,
        objects=None,
    ):
        self._view = view
        self.dtype = dtype
        self.length = length
        self.has_nulls = has_nulls
        self.null_mask = null_mask
        self.offsets = offsets
        self.data = data
        self.objects = objects

    def __buffer__(self, flags):
        return self._view

    def __release_buffer__(self, view):
        return None

    def __repr__(self):
        return f"<_PythonColumnBuffer dtype={self.dtype!r} length={self.length}>"


def _python_column_buffer(values):
    length = len(values)
    non_null = [value for value in values if value is not None]
    has_nulls = len(non_null) != length

    def _validity():
        if not has_nulls:
            return None
        mask = bytearray(length)
        for index, value in enumerate(values):
            if value is not None:
                mask[index] = 1
        return memoryview(bytes(mask))

    if not non_null:
        return _PythonColumnBuffer(
            view=memoryview(b""),
            dtype="null",
            length=length,
            has_nulls=True,
            objects=list(values),
        )
    if all(type(value) is bool for value in non_null):
        packed = _array_module.array(
            "b", (1 if value else 0 for value in values)
        )
        return _PythonColumnBuffer(
            view=memoryview(packed),
            dtype="bool",
            length=length,
            has_nulls=has_nulls,
            null_mask=_validity(),
        )
    if all(type(value) is int for value in non_null):
        packed = _array_module.array(
            "q", (0 if value is None else int(value) for value in values)
        )
        return _PythonColumnBuffer(
            view=memoryview(packed),
            dtype="int64",
            length=length,
            has_nulls=has_nulls,
            null_mask=_validity(),
        )
    if all(type(value) in (int, float) for value in non_null):
        packed = _array_module.array(
            "d", (0.0 if value is None else float(value) for value in values)
        )
        return _PythonColumnBuffer(
            view=memoryview(packed),
            dtype="float64",
            length=length,
            has_nulls=has_nulls,
            null_mask=_validity(),
        )
    if all(isinstance(value, str) for value in non_null):
        offsets = _array_module.array("q", bytes(8 * (length + 1)))
        data = bytearray()
        for value in values:
            if value is not None:
                data.extend(value.encode("utf-8"))
            offsets[len(offsets) - 1] = len(data)
        return _PythonColumnBuffer(
            view=memoryview(bytes(data)),
            dtype="utf8",
            length=length,
            has_nulls=has_nulls,
            null_mask=_validity(),
            offsets=memoryview(offsets),
            data=memoryview(bytes(data)),
        )
    if all(isinstance(value, (bytes, bytearray, memoryview)) for value in non_null):
        offsets = _array_module.array("q", bytes(8 * (length + 1)))
        data = bytearray()
        for value in values:
            if value is not None:
                data.extend(bytes(value))
            offsets[len(offsets) - 1] = len(data)
        return _PythonColumnBuffer(
            view=memoryview(bytes(data)),
            dtype="binary",
            length=length,
            has_nulls=has_nulls,
            null_mask=_validity(),
            offsets=memoryview(offsets),
            data=memoryview(bytes(data)),
        )
    return _PythonColumnBuffer(
        view=memoryview(b""),
        dtype="object",
        length=length,
        has_nulls=has_nulls,
        objects=list(values),
    )


_INGEST_KIND_INT64 = 1
_INGEST_KIND_FLOAT64 = 2
_INGEST_KIND_BOOL = 3
_INGEST_KIND_TEXT = 4
_INGEST_KIND_BINARY = 5


def _ingest_mask_view(mask):
    if mask is None:
        return None
    if _numpy_module is not None and isinstance(mask, _numpy_module.ndarray):
        valid = _numpy_module.where(_numpy_module.asarray(mask), 0, 1).astype(
            _numpy_module.uint8, copy=False
        )
        return memoryview(_numpy_module.ascontiguousarray(valid))
    packed = _array_module.array(
        "B", (0 if value else 1 for value in mask)
    )
    return memoryview(packed)


def _ingest_column_length(spec):
    kind, buffer, values, mask = spec
    if buffer is not None:
        if kind in (_INGEST_KIND_INT64, _INGEST_KIND_FLOAT64):
            return buffer.nbytes // 8
        return buffer.nbytes
    return len(values)


def _ingest_numeric_from_list(values, kind):
    if kind == _INGEST_KIND_FLOAT64:
        numbers = _array_module.array(
            "d", (0.0 if value is None else float(value) for value in values)
        )
    elif kind == _INGEST_KIND_BOOL:
        numbers = _array_module.array(
            "b", (0 if value is None else (1 if value else 0) for value in values)
        )
    else:
        numbers = _array_module.array(
            "q", (0 if value is None else int(value) for value in values)
        )
    mask = None
    if any(value is None for value in values):
        mask = _array_module.array(
            "B", (0 if value is None else 1 for value in values)
        )
    return numbers, mask


def _normalize_ingest_column(column):
    """Normalize one insert column to ``(kind, buffer, values, null_mask)``."""
    mask = None
    values = column
    if (
        isinstance(column, tuple)
        and len(column) == 2
        and not isinstance(column[0], (str, bytes, bytearray))
    ):
        values, mask = column

    numpy = _numpy_module
    if numpy is not None and isinstance(values, numpy.ma.MaskedArray):
        if mask is None:
            mask = numpy.ma.getmaskarray(values)
        values = values.data

    if numpy is not None and isinstance(values, numpy.ndarray):
        if values.ndim != 1:
            raise ValueError("insert_columns accepts only one-dimensional arrays")
        values = numpy.ascontiguousarray(values)
        kind = values.dtype.kind
        if kind in ("i", "u"):
            return (
                _INGEST_KIND_INT64,
                memoryview(values.astype(numpy.int64, copy=False)),
                None,
                _ingest_mask_view(mask),
            )
        if kind == "f":
            return (
                _INGEST_KIND_FLOAT64,
                memoryview(values.astype(numpy.float64, copy=False)),
                None,
                _ingest_mask_view(mask),
            )
        if kind == "b":
            return (
                _INGEST_KIND_BOOL,
                memoryview(values.astype(numpy.uint8, copy=False)),
                None,
                _ingest_mask_view(mask),
            )
        if kind in ("U",):
            return (
                _INGEST_KIND_TEXT,
                None,
                [None if value is None else str(value) for value in values.tolist()],
                _ingest_mask_view(mask),
            )
        if kind in ("S", "V"):
            return (
                _INGEST_KIND_BINARY,
                None,
                [None if value is None else bytes(value) for value in values.tolist()],
                _ingest_mask_view(mask),
            )
        if kind == "O":
            materialized = values.tolist()
            return _normalize_ingest_sequence(materialized, mask)
        raise TypeError(f"unsupported NumPy dtype {values.dtype!r} for insert_columns")

    if isinstance(values, memoryview):
        fmt = values.format
        itemsize = values.itemsize
        if fmt in ("q", "l") and itemsize == 8:
            return (_INGEST_KIND_INT64, values, None, _ingest_mask_view(mask))
        if fmt == "d" and itemsize == 8:
            return (_INGEST_KIND_FLOAT64, values, None, _ingest_mask_view(mask))
        if fmt in ("?",):
            return (_INGEST_KIND_BOOL, values, None, _ingest_mask_view(mask))
        if fmt in ("b", "B") and itemsize == 1:
            return (_INGEST_KIND_BOOL, values, None, _ingest_mask_view(mask))
        if fmt in ("q", "l", "i", "h", "d", "f"):
            return _normalize_ingest_sequence(values.tolist(), mask)
        raise TypeError(f"unsupported memoryview format {fmt!r} for insert_columns")

    if _array_module is not None and isinstance(values, _array_module.array):
        typecode = values.typecode
        if typecode in ("q", "l", "i", "h"):
            packed = _array_module.array("q", values)
            return (_INGEST_KIND_INT64, memoryview(packed), None, _ingest_mask_view(mask))
        if typecode in ("d", "f"):
            packed = _array_module.array("d", values)
            return (_INGEST_KIND_FLOAT64, memoryview(packed), None, _ingest_mask_view(mask))
        if typecode == "b":
            return (_INGEST_KIND_BOOL, memoryview(values), None, _ingest_mask_view(mask))
        return _normalize_ingest_sequence(values.tolist(), mask)

    return _normalize_ingest_sequence(list(values), mask)


def _normalize_ingest_sequence(values, mask=None):
    if not values:
        return (_INGEST_KIND_INT64, memoryview(_array_module.array("q")), None, None)
    present = [value for value in values if value is not None]
    if not present:
        packed = _array_module.array("q", [0] * len(values))
        valid = _array_module.array("B", [0] * len(values))
        return (_INGEST_KIND_INT64, memoryview(packed), None, memoryview(valid))
    if all(type(value) is bool for value in present):
        packed, generated = _ingest_numeric_from_list(values, _INGEST_KIND_BOOL)
        return (
            _INGEST_KIND_BOOL,
            memoryview(packed),
            None,
            _ingest_mask_view(mask) if mask is not None else (
                memoryview(generated) if generated is not None else None
            ),
        )
    if all(type(value) is int for value in present):
        packed, generated = _ingest_numeric_from_list(values, _INGEST_KIND_INT64)
        return (
            _INGEST_KIND_INT64,
            memoryview(packed),
            None,
            _ingest_mask_view(mask) if mask is not None else (
                memoryview(generated) if generated is not None else None
            ),
        )
    if all(type(value) in (int, float) for value in present):
        packed, generated = _ingest_numeric_from_list(values, _INGEST_KIND_FLOAT64)
        return (
            _INGEST_KIND_FLOAT64,
            memoryview(packed),
            None,
            _ingest_mask_view(mask) if mask is not None else (
                memoryview(generated) if generated is not None else None
            ),
        )
    if all(isinstance(value, str) for value in present):
        return (_INGEST_KIND_TEXT, None, list(values), _ingest_mask_view(mask))
    if all(isinstance(value, (bytes, bytearray, memoryview)) for value in present):
        return (
            _INGEST_KIND_BINARY,
            None,
            [None if value is None else bytes(value) for value in values],
            _ingest_mask_view(mask),
        )
    raise TypeError("insert_columns supports numeric, bool, str, and bytes columns")


class _ArrowSchemaStruct(ctypes.Structure):
    pass


_ArrowSchemaStructPtr = ctypes.POINTER(_ArrowSchemaStruct)
_ArrowSchemaStruct._fields_ = [
    ("format", ctypes.c_char_p),
    ("name", ctypes.c_char_p),
    ("metadata", ctypes.c_char_p),
    ("flags", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("children", ctypes.POINTER(_ArrowSchemaStructPtr)),
    ("dictionary", _ArrowSchemaStructPtr),
    ("release", ctypes.c_void_p),
    ("private_data", ctypes.c_void_p),
]


class _ArrowArrayStruct(ctypes.Structure):
    pass


_ArrowArrayStructPtr = ctypes.POINTER(_ArrowArrayStruct)
_ArrowArrayStruct._fields_ = [
    ("length", ctypes.c_int64),
    ("null_count", ctypes.c_int64),
    ("offset", ctypes.c_int64),
    ("n_buffers", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("buffers", ctypes.POINTER(ctypes.c_void_p)),
    ("children", ctypes.POINTER(_ArrowArrayStructPtr)),
    ("dictionary", _ArrowArrayStructPtr),
    ("release", ctypes.c_void_p),
    ("private_data", ctypes.c_void_p),
]


_GetArrowSchema = ctypes.CFUNCTYPE(
    ctypes.c_int, ctypes.c_void_p, _ArrowSchemaStructPtr
)
_GetArrowArray = ctypes.CFUNCTYPE(
    ctypes.c_int, ctypes.c_void_p, _ArrowArrayStructPtr
)
_GetArrowLastError = ctypes.CFUNCTYPE(ctypes.c_char_p, ctypes.c_void_p)
_ReleaseArrowStream = ctypes.CFUNCTYPE(None, ctypes.c_void_p)
_ReleaseArrowArray = ctypes.CFUNCTYPE(None, _ArrowArrayStructPtr)
_ReleaseArrowSchema = ctypes.CFUNCTYPE(None, _ArrowSchemaStructPtr)


class _ArrowArrayStreamStruct(ctypes.Structure):
    pass


_ArrowArrayStreamStruct._fields_ = [
    ("get_schema", _GetArrowSchema),
    ("get_next", _GetArrowArray),
    ("get_last_error", _GetArrowLastError),
    ("release", _ReleaseArrowStream),
    ("private_data", ctypes.c_void_p),
]


_arrow_capsule_get_pointer = ctypes.pythonapi.PyCapsule_GetPointer
_arrow_capsule_get_pointer.restype = ctypes.c_void_p
_arrow_capsule_get_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]


def _arrow_pointer(capsule, name):
    pointer = _arrow_capsule_get_pointer(capsule, name.encode("ascii"))
    if not pointer:
        raise NotSupportedError(f"invalid {name} PyCapsule")
    return pointer


def _arrow_release_schema(schema):
    if schema.contents.release:
        _ReleaseArrowSchema(schema.contents.release)(schema)


def _arrow_schema_columns(schema):
    if schema.contents.format != b"+s":
        raise NotSupportedError("insert_arrow expects an Arrow struct stream")
    columns = []
    for index in range(schema.contents.n_children):
        child = schema.contents.children[index]
        name = child.contents.name.decode("utf-8") if child.contents.name else f"col{index}"
        columns.append((name, child.contents.format.decode("ascii")))
    return columns


def _arrow_validity(child, length):
    if not child.null_count or not child.buffers[0]:
        return None
    bitmap = ctypes.cast(child.buffers[0], ctypes.POINTER(ctypes.c_uint8))
    return [
        bool(
            bitmap[(child.offset + index) >> 3]
            & (1 << ((child.offset + index) & 7))
        )
        for index in range(length)
    ]


def _arrow_read_batch(array, info):
    result = {}
    child_count = min(int(array.contents.n_children), len(info))
    for index in range(child_count):
        name, fmt = info[index]
        child = array.contents.children[index].contents
        length = int(child.length)
        valid = _arrow_validity(child, length)
        if fmt == "n":
            values = [None] * length
        elif fmt == "l":
            data = ctypes.cast(child.buffers[1], ctypes.POINTER(ctypes.c_int64))
            values = [int(data[child.offset + i]) for i in range(length)]
        elif fmt == "g":
            data = ctypes.cast(child.buffers[1], ctypes.POINTER(ctypes.c_double))
            values = [float(data[child.offset + i]) for i in range(length)]
        elif fmt == "b":
            data = ctypes.cast(child.buffers[1], ctypes.POINTER(ctypes.c_uint8))
            values = [
                bool(
                    data[(child.offset + i) >> 3]
                    & (1 << ((child.offset + i) & 7))
                )
                for i in range(length)
            ]
        elif fmt in ("u", "U", "z", "Z"):
            large = fmt in ("U", "Z")
            offset_type = ctypes.c_int64 if large else ctypes.c_int32
            offsets = ctypes.cast(child.buffers[1], ctypes.POINTER(offset_type))
            data_pointer = child.buffers[2]
            data_length = int(
                offsets[child.offset + length] - offsets[child.offset]
            )
            payload = (
                ctypes.string_at(data_pointer, data_length) if data_pointer else b""
            )
            values = []
            for i in range(length):
                start = int(offsets[child.offset + i] - offsets[child.offset])
                end = int(offsets[child.offset + i + 1] - offsets[child.offset])
                raw = payload[start:end]
                if fmt in ("u", "U"):
                    values.append(raw.decode("utf-8"))
                else:
                    values.append(raw)
        else:
            raise NotSupportedError(
                f"insert_arrow does not support Arrow format {fmt!r} for column {name!r}"
            )
        if valid is not None:
            values = [
                value if is_valid else None
                for value, is_valid in zip(values, valid)
            ]
        result[name] = values
    return result


def _ArrowArrayStructRelease(array):
    if array.contents.release:
        _ReleaseArrowArray(array.contents.release)(array)


def _arrow_columns_from_object(source):
    """Read an Arrow C stream/array object into column lists without pyarrow."""
    if hasattr(source, "__arrow_c_stream__"):
        capsule = source.__arrow_c_stream__()
        stream_pointer = _arrow_pointer(capsule, "arrow_array_stream")
        stream = ctypes.cast(
            stream_pointer, ctypes.POINTER(_ArrowArrayStreamStruct)
        )
        schema = _ArrowSchemaStruct()
        if stream.contents.get_schema(stream_pointer, ctypes.byref(schema)) != 0:
            raise NotSupportedError("Arrow stream failed to export its schema")
        try:
            info = _arrow_schema_columns(ctypes.pointer(schema))
        finally:
            _arrow_release_schema(ctypes.pointer(schema))
        columns = {name: [] for name, _ in info}
        while True:
            array = _ArrowArrayStruct()
            if stream.contents.get_next(stream_pointer, ctypes.byref(array)) != 0:
                error = stream.contents.get_last_error(stream_pointer)
                message = error.decode("utf-8") if error else "unknown Arrow error"
                raise NotSupportedError(message)
            if not array.release:
                break
            try:
                batch = _arrow_read_batch(ctypes.pointer(array), info)
            finally:
                _ArrowArrayStructRelease(ctypes.pointer(array))
            for name, _ in info:
                columns[name].extend(batch[name])
        stream.contents.release(stream_pointer)
        return columns

    if hasattr(source, "__arrow_c_array__"):
        schema_capsule, array_capsule = source.__arrow_c_array__()
        schema_pointer = _arrow_pointer(schema_capsule, "arrow_schema")
        schema = ctypes.cast(schema_pointer, _ArrowSchemaStructPtr)
        info = _arrow_schema_columns(schema)
        _arrow_release_schema(schema)
        array_pointer = _arrow_pointer(array_capsule, "arrow_array")
        array = ctypes.cast(array_pointer, _ArrowArrayStructPtr)
        try:
            batch = _arrow_read_batch(array, info)
        finally:
            _ArrowArrayStructRelease(array)
        return {name: batch[name] for name, _ in info}

    raise NotSupportedError(
        "insert_arrow requires an object implementing __arrow_c_stream__ or __arrow_c_array__"
    )


def _quote_identifier(name):
    return '"' + str(name).replace('"', '""') + '"'


def _quote_qualified_identifier(name):
    return ".".join(_quote_identifier(part) for part in str(name).split("."))


def _looks_like_insert(sql):
    return sql.lstrip().lower().startswith(("insert", "replace"))


def _build_insert_sql(table_name, names):
    columns = ", ".join(_quote_identifier(name) for name in names)
    placeholders = ", ".join("?" for _ in names)
    return (
        f"INSERT INTO {_quote_qualified_identifier(table_name)} ({columns}) "
        f"VALUES ({placeholders})"
    )


def _materialize_ingest_column(spec):
    kind, buffer, values, mask = spec
    if values is not None:
        return list(values)
    if kind in (_INGEST_KIND_INT64, _INGEST_KIND_FLOAT64):
        decoded = list(memoryview(buffer).cast("q" if kind == _INGEST_KIND_INT64 else "d"))
    elif kind == _INGEST_KIND_BOOL:
        decoded = [bool(value) for value in bytes(buffer)]
    else:
        raise TypeError("unsupported insert column for the pure-Python fallback")
    if mask is None:
        return decoded
    valid = memoryview(mask)
    return [None if not valid[index] else value for index, value in enumerate(decoded)]



def _python_columns_from_rows(names, rows):
    rows = list(rows)
    columns = {}
    for index, name in enumerate(names):
        columns[name] = _python_column_buffer([row[index] for row in rows])
    return columns


def _column_to_numpy(numpy, column):
    dtype = column.dtype
    length = int(column.length)
    if dtype == "null":
        result = numpy.empty(length, dtype=object)
        result[:] = None
        return result
    if dtype == "object":
        objects = column.objects
        if objects is None:
            objects = [None] * length
        return numpy.array(list(objects), dtype=object)
    if dtype in ("utf8", "binary"):
        result = numpy.empty(length, dtype=object)
        offsets = (
            numpy.frombuffer(memoryview(column.offsets), dtype=numpy.int64)
            if column.offsets is not None
            else None
        )
        data = bytes(memoryview(column))
        valid = (
            memoryview(column.null_mask) if column.null_mask is not None else None
        )
        for index in range(length):
            if valid is not None and not valid[index]:
                result[index] = None
                continue
            start = int(offsets[index])
            end = int(offsets[index + 1])
            if dtype == "utf8":
                result[index] = data[start:end].decode("utf-8")
            else:
                result[index] = data[start:end]
        return result
    numpy_dtype = {
        "int64": numpy.int64,
        "float64": numpy.float64,
        "bool": numpy.bool_,
    }.get(dtype)
    if numpy_dtype is None:
        raise NotSupportedError(f"unsupported columnar dtype {dtype!r}")
    result = numpy.frombuffer(memoryview(column), dtype=numpy_dtype)
    if column.null_mask is not None:
        valid = numpy.frombuffer(
            memoryview(column.null_mask), dtype=numpy.uint8
        ).astype(bool)
        return numpy.ma.MaskedArray(result.copy(), mask=~valid)
    return result.copy()



class Cursor:
    def __init__(self, connection):
        self._connection = connection
        self._lib = load_library()
        self._stmt = None
        self._last_sql = None
        self._last_operation = None
        self._last_fast_zero_params = False
        self._col_count = 0
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._query_active = False
        self.description = None
        self.rowcount = -1
        self.arraysize = 1
        self._closed = False
        self._rewrite_sql_cache = {}
        self._metadata_cache = {}
        self._bound_param_count = None
        self._is_direct_execute_sql_cache = {}
        self._should_buffer_first_row_sql_cache = {}
        self._should_prefetch_small_result_sql_cache = {}
        self._should_prefetch_zero_param_result_sql_cache = {}
        self._batch_rows = int(
            os.environ.get("DECENTDB_PY_BATCH_ROWS", "32768") or "32768"
        )
        if self._batch_rows <= 0:
            self._batch_rows = 32768
        self._fetchall_chunk_rows = int(
            os.environ.get("DECENTDB_PY_FETCHALL_CHUNK_ROWS", "1000") or "0"
        )
        if self._fetchall_chunk_rows < 0:
            self._fetchall_chunk_rows = 0
        self._use_row_view = os.environ.get(
            "DECENTDB_PY_USE_ROW_VIEW", "1"
        ) != "0" and hasattr(self._lib, "ddb_stmt_row_view")
        self._use_step_row_view = self._use_row_view and hasattr(
            self._lib, "ddb_stmt_step_row_view"
        )
        self._use_bind_int64_step_row_view = self._use_step_row_view and hasattr(
            self._lib, "ddb_stmt_bind_int64_step_row_view"
        )
        self._use_fetch_row_views = self._use_row_view and hasattr(
            self._lib, "ddb_stmt_fetch_row_views"
        )
        self._use_batch_i64 = hasattr(self._lib, "ddb_stmt_execute_batch_i64")
        self._use_batch_i64_text_f64 = hasattr(
            self._lib, "ddb_stmt_execute_batch_i64_text_f64"
        )
        self._decode_row_i64_text_f64_native = (
            getattr(_fastdecode_native, "decode_row_i64_text_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_f64_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_text_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_f64_date_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_text_f64_date", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_f64_i64_i64_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_text_f64_i64_i64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_f64_i64_i64_sql_support = {}
        self._decode_row_i64_text_native = (
            getattr(_fastdecode_native, "decode_row_i64_text", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_text", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_i64_text_text_native = (
            getattr(_fastdecode_native, "decode_row_i64_text_text", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_text_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_text_text", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_i64_f64_text_native = (
            getattr(_fastdecode_native, "decode_row_i64_f64_text", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_f64_text_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_f64_text", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_i64_f64_native = (
            getattr(_fastdecode_native, "decode_row_i64_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_f64_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_text_i64_f64_native = (
            getattr(_fastdecode_native, "decode_row_text_i64_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_text_i64_f64_native = (
            getattr(_fastdecode_native, "decode_matrix_text_i64_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_i64_native = (
            getattr(_fastdecode_native, "decode_row_i64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_i64_f64_text_text_i64_f64_native = (
            getattr(_fastdecode_native, "decode_row_i64_f64_text_text_i64_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_row_i64_text_text_text_text_i64_native = (
            getattr(_fastdecode_native, "decode_row_i64_text_text_text_text_i64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_native = (
            getattr(_fastdecode_native, "decode_matrix_i64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_f64_text_text_i64_f64_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_f64_text_text_i64_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._decode_matrix_i64_text_text_text_text_i64_native = (
            getattr(_fastdecode_native, "decode_matrix_i64_text_text_text_text_i64", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_batch_i64_text_f64 = (
            getattr(_fastdecode_native, "execute_batch_i64_text_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_batch_i64_text_f64_iter = (
            getattr(_fastdecode_native, "execute_batch_i64_text_f64_iter", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_batch_i64 = (
            getattr(_fastdecode_native, "execute_batch_i64", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_batch_i64_iter = (
            getattr(_fastdecode_native, "execute_batch_i64_iter", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_batch_typed_iter = (
            getattr(_fastdecode_native, "execute_batch_typed_iter", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_batch_typed_collected = (
            getattr(_fastdecode_native, "execute_batch_typed_collected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_int64_step_row_view = (
            getattr(_fastdecode_native, "bind_int64_step_row_view", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_text_step_row_view = (
            getattr(_fastdecode_native, "bind_text_step_row_view", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_int64_fetch_all_row_views = (
            getattr(_fastdecode_native, "bind_int64_fetch_all_row_views", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_reset_bind_int64_fetch_all_row_views = (
            getattr(_fastdecode_native, "reset_bind_int64_fetch_all_row_views", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_step_fetch_all_row_views = (
            getattr(_fastdecode_native, "step_fetch_all_row_views", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_decode_row_generic = (
            getattr(_fastdecode_native, "decode_row_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_decode_matrix_generic = (
            getattr(_fastdecode_native, "decode_matrix_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_generic = (
            getattr(_fastdecode_native, "execute_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_generic_fast = (
            getattr(_fastdecode_native, "execute_generic_fast", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_fetchone_generic = (
            getattr(_fastdecode_native, "execute_fetchone_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_fetchall_generic = (
            getattr(_fastdecode_native, "execute_fetchall_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_prepare_execute_simple_dml = (
            getattr(_fastdecode_native, "prepare_execute_simple_dml", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_fast_repeat = (
            getattr(_fastdecode_native, "execute_fast_repeat", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_fast_repeat_entry = (
            getattr(_fastdecode_native, "execute_fast_repeat_entry", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_execute_first_simple_dml = (
            getattr(_fastdecode_native, "execute_first_simple_dml", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_fetch_one_generic = (
            getattr(_fastdecode_native, "fetch_one_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_fetch_rows_generic = (
            getattr(_fastdecode_native, "fetch_rows_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_executemany_generic = (
            getattr(_fastdecode_native, "executemany_generic", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_decode_generic_unsupported_sql = set()
        self._native_reset_step_fetch_all_row_views = (
            getattr(_fastdecode_native, "reset_step_fetch_all_row_views", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_fetch_columns = (
            getattr(_fastdecode_native, "fetch_columns_native", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_batch_from_rows = (
            getattr(_fastdecode_native, "batch_from_python_rows", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_insert_columns = (
            getattr(_fastdecode_native, "insert_columns_native", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_arrow_schema = (
            getattr(_fastdecode_native, "arrow_schema_capsule", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_arrow_stream = (
            getattr(_fastdecode_native, "arrow_stream_capsule", None)
            if _fastdecode_native is not None
            else None
        )
        self._last_column_batch = None
        self._arrow_batch_rows = int(
            os.environ.get("DECENTDB_PY_ARROW_BATCH_ROWS", "65536") or "65536"
        )
        if self._arrow_batch_rows <= 0:
            self._arrow_batch_rows = 65536
        self._native_bind_text_fetch_all_row_views = (
            getattr(_fastdecode_native, "bind_text_fetch_all_row_views", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_f64_f64_fetch_all_row_views = (
            getattr(
                _fastdecode_native, "bind_float64_float64_fetch_all_row_views", None
            )
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_int64_step_i64_text_f64 = (
            getattr(_fastdecode_native, "bind_int64_step_i64_text_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_i64_text_step = (
            getattr(_fastdecode_native, "bind_i64_text_step", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_i64_text_step_affected = (
            getattr(_fastdecode_native, "bind_i64_text_step_affected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_reset_bind_i64_text_step_affected = (
            getattr(_fastdecode_native, "reset_bind_i64_text_step_affected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_text_i64_step = (
            getattr(_fastdecode_native, "bind_text_i64_step", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_text_i64_step_affected = (
            getattr(_fastdecode_native, "bind_text_i64_step_affected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_reset_bind_text_i64_step_affected = (
            getattr(_fastdecode_native, "reset_bind_text_i64_step_affected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_int64_step_affected = (
            getattr(_fastdecode_native, "bind_int64_step_affected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_reset_bind_int64_step_affected = (
            getattr(_fastdecode_native, "reset_bind_int64_step_affected", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_fetch_rows_i64_text_f64 = (
            getattr(_fastdecode_native, "fetch_rows_i64_text_f64", None)
            if _fastdecode_native is not None
            else None
        )
        self._native_bind_int64_step_i64_text_f64_enabled = (
            self._native_bind_int64_step_i64_text_f64 is not None
        )
        self._native_bind_int64_step_row_view_enabled = (
            self._native_bind_int64_step_row_view is not None
        )
        self._native_bind_text_step_row_view_enabled = (
            self._native_bind_text_step_row_view is not None
        )
        self._native_bind_int64_fetch_all_row_views_enabled = (
            self._native_bind_int64_fetch_all_row_views is not None
        )
        self._native_step_fetch_all_row_views_enabled = (
            self._native_step_fetch_all_row_views is not None
        )
        self._native_bind_text_fetch_all_row_views_enabled = (
            self._native_bind_text_fetch_all_row_views is not None
        )
        self._native_bind_f64_f64_fetch_all_row_views_enabled = (
            self._native_bind_f64_f64_fetch_all_row_views is not None
        )
        self._native_bind_i64_text_step_enabled = (
            self._native_bind_i64_text_step is not None
        )
        self._native_bind_text_i64_step_enabled = (
            self._native_bind_text_i64_step is not None
        )
        self._native_bind_i64_text_step_affected_enabled = (
            self._native_bind_i64_text_step_affected is not None
        )
        self._native_reset_bind_i64_text_step_affected_enabled = (
            self._native_reset_bind_i64_text_step_affected is not None
        )
        self._native_bind_text_i64_step_affected_enabled = (
            self._native_bind_text_i64_step_affected is not None
        )
        self._native_reset_bind_text_i64_step_affected_enabled = (
            self._native_reset_bind_text_i64_step_affected is not None
        )
        self._native_bind_int64_step_affected_enabled = (
            self._native_bind_int64_step_affected is not None
        )
        self._native_reset_bind_int64_step_affected_enabled = (
            self._native_reset_bind_int64_step_affected is not None
        )
        self._native_fetch_rows_i64_text_f64_sql_support = {}
        self._decode_matrix_i64_text_sql_support = {}
        self._decode_matrix_i64_f64_sql_support = {}
        self._decode_matrix_i64_text_f64_sql_support = {}
        self._decode_matrix_i64_text_f64_date_sql_support = {}
        self._decode_matrix_i64_text_text_sql_support = {}
        self._decode_matrix_i64_f64_text_sql_support = {}
        self._decode_matrix_text_i64_f64_sql_support = {}
        self._decode_matrix_i64_sql_support = {}
        self._decode_matrix_i64_f64_text_text_i64_f64_sql_support = {}
        self._decode_matrix_i64_text_text_text_text_i64_sql_support = {}
        self._native_bind_int64_step_row_view_sql_support = {}
        self._native_bind_text_step_row_view_sql_support = {}
        self._native_bind_int64_fetch_all_row_views_sql_support = {}
        self._native_step_fetch_all_row_views_sql_support = {}
        self._native_bind_text_fetch_all_row_views_sql_support = {}
        self._native_bind_f64_f64_fetch_all_row_views_sql_support = {}
        self._fast_repeat_cache = {}
        self._select_fast_info = {}
        self._cursor_stmt_slots = []

    def close(self):
        if self._closed:
            return
        recycled_stmts = set()
        if self._stmt:
            self._connection._recycle_statement(self._last_sql, self._stmt)
            recycled_stmts.add(id(self._stmt))
            self._stmt = None
        for slot_sql, slot_stmt in self._cursor_stmt_slots:
            recycled_stmts.add(id(slot_stmt))
            self._connection._recycle_statement(slot_sql, slot_stmt)
        self._cursor_stmt_slots.clear()
        self._fast_repeat_cache.clear()
        self._rewrite_sql_cache.clear()
        self._metadata_cache.clear()
        self._is_direct_execute_sql_cache.clear()
        self._should_buffer_first_row_sql_cache.clear()
        self._should_prefetch_small_result_sql_cache.clear()
        self._should_prefetch_zero_param_result_sql_cache.clear()
        self._native_fetch_rows_i64_text_f64_sql_support.clear()
        self._decode_matrix_i64_text_sql_support.clear()
        self._decode_matrix_i64_f64_sql_support.clear()
        self._decode_matrix_i64_text_f64_sql_support.clear()
        self._decode_matrix_i64_text_f64_date_sql_support.clear()
        self._decode_matrix_i64_text_text_sql_support.clear()
        self._decode_matrix_i64_f64_text_sql_support.clear()
        self._decode_matrix_text_i64_f64_sql_support.clear()
        self._decode_matrix_i64_sql_support.clear()
        self._decode_matrix_i64_f64_text_text_i64_f64_sql_support.clear()
        self._decode_matrix_i64_text_text_text_text_i64_sql_support.clear()
        self._native_bind_int64_step_row_view_sql_support.clear()
        self._native_bind_text_step_row_view_sql_support.clear()
        self._native_bind_int64_fetch_all_row_views_sql_support.clear()
        self._native_step_fetch_all_row_views_sql_support.clear()
        self._native_bind_text_fetch_all_row_views_sql_support.clear()
        self._native_bind_f64_f64_fetch_all_row_views_sql_support.clear()
        self._fast_repeat_cache.clear()
        self._select_fast_info.clear()
        self._last_sql = None
        self._last_operation = None
        self._last_fast_zero_params = False
        self._col_count = 0
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._query_active = False
        self.description = None
        self._bound_param_count = None
        self._closed = True

    def __del__(self):
        if getattr(self, "_closed", True):
            return
        try:
            self.close()
        except Exception:
            pass

    def _ensure_open(self):
        if self._closed:
            raise ProgrammingError("Cursor is closed")

    def _get_cached_metadata(self, sql):
        return self._metadata_cache.get(sql)

    def _store_cached_metadata(self, sql, col_count, description):
        self._metadata_cache[sql] = (col_count, description)

    def _store_cached_non_query_metadata(self, sql):
        self._metadata_cache[sql] = (0, None)

    def _load_description(self):
        count = ctypes.c_size_t()
        code = self._lib.ddb_stmt_column_count(self._stmt, ctypes.byref(count))
        if code != ERR_OK:
            _raise_error(code, sql=self._last_sql, params=None)
        self._col_count = int(count.value)
        if self._col_count == 0:
            self.description = None
            return
        desc = []
        for i in range(self._col_count):
            name = ctypes.c_char_p()
            code = self._lib.ddb_stmt_column_name_copy(
                self._stmt, i, ctypes.byref(name)
            )
            if code != ERR_OK:
                _raise_error(code, sql=self._last_sql, params=None)
            try:
                column_name = name.value.decode("utf-8") if name.value else ""
            finally:
                self._lib.ddb_string_free(ctypes.byref(name))
            desc.append((column_name, None, None, None, None, None, None))
        self.description = desc

    def _native_bind_param(self, index_1_based, param):
        """Bind one parameter for the C generic binder (exotic Python types)."""
        self._bind_param(int(index_1_based), param, self._last_sql, None)

    def _native_raise_error(self, code, context):
        """Raise the DB-API exception for a native status code from C."""
        _raise_error(int(code), sql=self._last_sql, params=None)

    def _bind_param(self, index_1_based, param, sql, params):
        if param is None:
            code = self._lib.ddb_stmt_bind_null(self._stmt, index_1_based)
        elif isinstance(param, bool):
            code = self._lib.ddb_stmt_bind_bool(
                self._stmt, index_1_based, 1 if param else 0
            )
        elif isinstance(param, int):
            code = self._lib.ddb_stmt_bind_int64(self._stmt, index_1_based, param)
        elif isinstance(param, float):
            code = self._lib.ddb_stmt_bind_float64(self._stmt, index_1_based, param)
        elif isinstance(param, str):
            raw = param.encode("utf-8")
            code = self._lib.ddb_stmt_bind_text(
                self._stmt, index_1_based, raw, len(raw)
            )
        elif isinstance(param, GeometryWKB):
            raw = param.data
            if raw:
                array_type = ctypes.c_uint8 * len(raw)
                payload = array_type.from_buffer_copy(raw)
                code = self._lib.ddb_stmt_bind_geometry_wkb(
                    self._stmt, index_1_based, payload, len(raw)
                )
            else:
                code = self._lib.ddb_stmt_bind_geometry_wkb(
                    self._stmt, index_1_based, None, 0
                )
        elif isinstance(param, GeographyWKB):
            raw = param.data
            if raw:
                array_type = ctypes.c_uint8 * len(raw)
                payload = array_type.from_buffer_copy(raw)
                code = self._lib.ddb_stmt_bind_geography_wkb(
                    self._stmt, index_1_based, payload, len(raw)
                )
            else:
                code = self._lib.ddb_stmt_bind_geography_wkb(
                    self._stmt, index_1_based, None, 0
                )
        elif isinstance(param, (bytes, bytearray, memoryview)):
            raw = bytes(param)
            if raw:
                array_type = ctypes.c_uint8 * len(raw)
                payload = array_type.from_buffer_copy(raw)
                code = self._lib.ddb_stmt_bind_blob(
                    self._stmt, index_1_based, payload, len(raw)
                )
            else:
                code = self._lib.ddb_stmt_bind_blob(self._stmt, index_1_based, None, 0)
        elif isinstance(param, decimal.Decimal):
            t = param.as_tuple()
            exponent = t.exponent
            if not isinstance(exponent, int):
                raise DataError("Decimal NaN/Inf not supported")
            scale = -exponent
            if scale < 0:
                int_val = int(param)
                scale = 0
            elif scale > 18:
                quantized = param.quantize(decimal.Decimal(10) ** -18)
                scale = 18
                int_val = int(quantized * (decimal.Decimal(10) ** 18))
            else:
                int_val = int(param * (decimal.Decimal(10) ** scale))
            if int_val < -9223372036854775808 or int_val > 9223372036854775807:
                raise DataError("Decimal value too large for DecentDB")
            code = self._lib.ddb_stmt_bind_decimal(
                self._stmt, index_1_based, int_val, scale
            )
        elif isinstance(param, uuid.UUID):
            raw = param.bytes
            array_type = ctypes.c_uint8 * len(raw)
            payload = array_type.from_buffer_copy(raw)
            code = self._lib.ddb_stmt_bind_blob(
                self._stmt, index_1_based, payload, len(raw)
            )
        elif isinstance(param, datetime.datetime):
            epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
            aware = (
                param.astimezone(datetime.timezone.utc)
                if param.tzinfo is not None
                else param.replace(tzinfo=datetime.timezone.utc)
            )
            micros = int((aware - epoch).total_seconds() * 1_000_000)
            code = self._lib.ddb_stmt_bind_timestamp_micros(
                self._stmt, index_1_based, micros
            )
        elif isinstance(param, datetime.time):
            encoded = param.isoformat().encode("utf-8")
            code = self._lib.ddb_stmt_bind_text(
                self._stmt, index_1_based, encoded, len(encoded)
            )
        elif isinstance(param, datetime.date):
            encoded = param.isoformat().encode("utf-8")
            code = self._lib.ddb_stmt_bind_text(
                self._stmt, index_1_based, encoded, len(encoded)
            )
        else:
            raw = str(param).encode("utf-8")
            code = self._lib.ddb_stmt_bind_text(
                self._stmt, index_1_based, raw, len(raw)
            )

        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)

    def _execute_direct(self, sql, params):
        control_kind = _transaction_control_kind(sql)
        if control_kind == "begin":
            code = self._lib.ddb_db_begin_transaction(self._connection._db)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            self._connection._in_explicit_txn = True
        elif control_kind == "begin_immediate":
            result = ctypes.c_void_p()
            code = self._lib.ddb_db_execute(
                self._connection._db, sql.encode("utf-8"), None, 0, ctypes.byref(result)
            )
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            self._lib.ddb_result_free(ctypes.byref(result))
            self._connection._in_explicit_txn = True
        elif control_kind == "commit":
            lsn = ctypes.c_uint64()
            code = self._lib.ddb_db_commit_transaction(
                self._connection._db, ctypes.byref(lsn)
            )
            self._connection._in_explicit_txn = False
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
        elif control_kind == "rollback":
            code = self._lib.ddb_db_rollback_transaction(self._connection._db)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            self._connection._in_explicit_txn = False
        else:
            result = ctypes.c_void_p()
            code = self._lib.ddb_db_execute(
                self._connection._db, sql.encode("utf-8"), None, 0, ctypes.byref(result)
            )
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            try:
                self.description = None
                self._col_count = 0
                self._query_active = False
                self._has_buffered_row = False
                self._buffered_row = None
                self._prefetched_rows = None
                self.rowcount = 0
            finally:
                self._lib.ddb_result_free(ctypes.byref(result))
            return

        self.description = None
        self._col_count = 0
        self._query_active = False
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self.rowcount = 0

    def _activate_statement(self, sql, params, param_count):
        self._prefetched_rows = None
        if self._stmt and self._last_sql != sql:
            for i, (slot_sql, slot_stmt) in enumerate(self._cursor_stmt_slots):
                if slot_sql == sql:
                    old_sql, old_stmt = self._last_sql, self._stmt
                    self._stmt = slot_stmt
                    self._last_sql = sql
                    self._cursor_stmt_slots[i] = (old_sql, old_stmt)
                    code = self._lib.ddb_stmt_reset(self._stmt)
                    if code != ERR_OK:
                        _raise_error(code, sql=sql, params=params)
                    self._bound_param_count = None
                    return
            if len(self._cursor_stmt_slots) < 4:
                self._cursor_stmt_slots.append((self._last_sql, self._stmt))
            else:
                evict_sql, evict_stmt = self._cursor_stmt_slots.pop(0)
                self._connection._recycle_statement(evict_sql, evict_stmt)
                if self._fast_repeat_cache:
                    stale_keys = [
                        k
                        for k, v in self._fast_repeat_cache.items()
                        if v[2] == evict_sql
                    ]
                    for k in stale_keys:
                        del self._fast_repeat_cache[k]
                self._cursor_stmt_slots.append((self._last_sql, self._stmt))
            self._stmt = None
            self._last_sql = None
            self._bound_param_count = None

        if self._stmt and self._last_sql == sql:
            code = self._lib.ddb_stmt_reset(self._stmt)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            if self._bound_param_count is None or param_count is None:
                code = self._lib.ddb_stmt_clear_bindings(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
            elif self._bound_param_count != param_count:
                code = self._lib.ddb_stmt_clear_bindings(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
            return

        cached_stmt, hit = self._connection._get_cached_statement(sql)
        if hit:
            self._stmt = cached_stmt
            self._last_sql = sql
            code = self._lib.ddb_stmt_reset(self._stmt)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            self._bound_param_count = None
            return

        stmt_ptr = ctypes.c_void_p()
        self._connection._stats["prepare_count"] += 1
        code = self._lib.ddb_db_prepare(
            self._connection._db, sql.encode("utf-8"), ctypes.byref(stmt_ptr)
        )
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)
        self._stmt = stmt_ptr
        self._last_sql = sql
        self._bound_param_count = None

    def _resolve_sql_and_params(self, operation, parameters):
        if parameters is None:
            cache_key = (operation, "none", 0)
        else:
            params_type = type(parameters)
            if params_type is tuple or params_type is list:
                cache_key = (operation, "seq", len(parameters))
            elif isinstance(parameters, Mapping):
                cache_key = None
            else:
                try:
                    param_count = len(parameters)
                except TypeError:
                    param_count = None
                cache_key = (operation, "seq", param_count)

        if cache_key is not None:
            cached_sql = self._rewrite_sql_cache.get(cache_key)
            if cached_sql is not None:
                params = [] if parameters is None else parameters
                return cached_sql, params

        sql, params = _convert_params(operation, parameters)
        if cache_key is not None:
            self._rewrite_sql_cache[cache_key] = sql
        return sql, params

    def _is_direct_execute_sql_cached(self, sql):
        cached = self._is_direct_execute_sql_cache.get(sql)
        if cached is not None:
            return cached
        cached = _is_direct_execute_sql(sql)
        self._is_direct_execute_sql_cache[sql] = cached
        return cached

    def _execute_current_statement(self, sql, params):
        bound_count = 0
        for i, param in enumerate(params, start=1):
            self._bind_param(i, param, sql, params)
            bound_count = i

        has_row = ctypes.c_uint8()
        code = self._lib.ddb_stmt_step(self._stmt, ctypes.byref(has_row))
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)
        return bool(has_row.value), bound_count

    def _execute_current_statement_bind_i64_step_row_view(self, sql, param, params):
        if self._native_bind_int64_step_i64_text_f64_enabled and self._stmt is not None:
            try:
                row = self._native_bind_int64_step_i64_text_f64(self._stmt.value, param)
                if row is None:
                    return False, 1, None
                return True, 1, row
            except Exception:
                self._native_bind_int64_step_i64_text_f64_enabled = False

        if self._native_bind_int64_step_row_view_enabled and self._stmt is not None:
            native_supported = self._native_bind_int64_step_row_view_sql_support.get(
                sql, True
            )
            if native_supported:
                try:
                    row = self._native_bind_int64_step_row_view(self._stmt.value, param)
                    self._native_bind_int64_step_row_view_sql_support[sql] = True
                    if row is None:
                        return False, 1, None
                    return True, 1, row
                except Exception:
                    self._native_bind_int64_step_row_view_sql_support[sql] = False

        values_ptr = ctypes.POINTER(DdbValueView)()
        out_count = ctypes.c_size_t()
        has_row = ctypes.c_uint8()
        code = self._lib.ddb_stmt_bind_int64_step_row_view(
            self._stmt,
            1,
            param,
            ctypes.byref(values_ptr),
            ctypes.byref(out_count),
            ctypes.byref(has_row),
        )
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)
        if not has_row.value:
            return False, 1, None
        row = self._decode_row_view_values(values_ptr, int(out_count.value))
        return True, 1, row

    def _execute_current_statement_bind_text_step_row_view(self, sql, param, params):
        if self._native_bind_text_step_row_view_enabled and self._stmt is not None:
            native_supported = self._native_bind_text_step_row_view_sql_support.get(
                sql, True
            )
            if native_supported:
                try:
                    row = self._native_bind_text_step_row_view(self._stmt.value, param)
                    self._native_bind_text_step_row_view_sql_support[sql] = True
                    if row is None:
                        return False, 1, None
                    return True, 1, row
                except Exception:
                    self._native_bind_text_step_row_view_sql_support[sql] = False

        has_row, bound_count = self._execute_current_statement(sql, params)
        return has_row, bound_count, None

    def _execute_current_statement_bind_i64_text_step(self, sql, params):
        if self._native_bind_i64_text_step_affected_enabled and self._stmt is not None:
            try:
                affected_rows, has_row = self._native_bind_i64_text_step_affected(
                    self._stmt.value, params[0], params[1]
                )
                return bool(has_row), 2, int(affected_rows)
            except Exception:
                self._native_bind_i64_text_step_affected_enabled = False

        if self._native_bind_i64_text_step_enabled and self._stmt is not None:
            try:
                has_row = self._native_bind_i64_text_step(
                    self._stmt.value, params[0], params[1]
                )
                return bool(has_row), 2, None
            except Exception:
                self._native_bind_i64_text_step_enabled = False

        self._bind_param(1, params[0], sql, params)
        self._bind_param(2, params[1], sql, params)
        has_row = ctypes.c_uint8()
        code = self._lib.ddb_stmt_step(self._stmt, ctypes.byref(has_row))
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)
        return bool(has_row.value), 2, None

    def _execute_current_statement_bind_text_i64_step(self, sql, params):
        if self._native_bind_text_i64_step_affected_enabled and self._stmt is not None:
            try:
                affected_rows, has_row = self._native_bind_text_i64_step_affected(
                    self._stmt.value, params[0], params[1]
                )
                return bool(has_row), 2, int(affected_rows)
            except Exception:
                self._native_bind_text_i64_step_affected_enabled = False

        if self._native_bind_text_i64_step_enabled and self._stmt is not None:
            try:
                has_row = self._native_bind_text_i64_step(
                    self._stmt.value, params[0], params[1]
                )
                return bool(has_row), 2, None
            except Exception:
                self._native_bind_text_i64_step_enabled = False

        self._bind_param(1, params[0], sql, params)
        self._bind_param(2, params[1], sql, params)
        has_row = ctypes.c_uint8()
        code = self._lib.ddb_stmt_step(self._stmt, ctypes.byref(has_row))
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)
        return bool(has_row.value), 2, None

    def _execute_current_statement_bind_int64_step_affected(self, sql, param, params):
        if self._native_bind_int64_step_affected_enabled and self._stmt is not None:
            try:
                affected_rows, has_row = self._native_bind_int64_step_affected(
                    self._stmt.value, param
                )
                return bool(has_row), 1, int(affected_rows)
            except Exception:
                self._native_bind_int64_step_affected_enabled = False

        has_row, bound_count = self._execute_current_statement(sql, params)
        return has_row, bound_count, None

    def _execute_cached_non_query_current_statement(self, sql, params):
        metadata = self._get_cached_metadata(sql)
        if (
            self._stmt is None
            or self._last_sql != sql
            or metadata is None
            or metadata[0] != 0
        ):
            return None

        try:
            param_count = len(params)
        except TypeError:
            return None

        if param_count == 1 and type(params[0]) is int:
            if self._native_reset_bind_int64_step_affected_enabled:
                try:
                    affected_rowcount, has_row = (
                        self._native_reset_bind_int64_step_affected(
                            self._stmt.value, params[0]
                        )
                    )
                    bound_count = 1
                    affected_rowcount = int(affected_rowcount)
                except Exception:
                    self._native_reset_bind_int64_step_affected_enabled = False
                    code = self._lib.ddb_stmt_reset(self._stmt)
                    if code != ERR_OK:
                        _raise_error(code, sql=sql, params=params)
                    has_row, bound_count, affected_rowcount = (
                        self._execute_current_statement_bind_int64_step_affected(
                            sql, params[0], params
                        )
                    )
            else:
                code = self._lib.ddb_stmt_reset(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                has_row, bound_count, affected_rowcount = (
                    self._execute_current_statement_bind_int64_step_affected(
                        sql, params[0], params
                    )
                )
        elif param_count == 2 and type(params[0]) is int and type(params[1]) is str:
            if self._native_reset_bind_i64_text_step_affected_enabled:
                try:
                    affected_rowcount, has_row = (
                        self._native_reset_bind_i64_text_step_affected(
                            self._stmt.value, params[0], params[1]
                        )
                    )
                    bound_count = 2
                    affected_rowcount = int(affected_rowcount)
                except Exception:
                    self._native_reset_bind_i64_text_step_affected_enabled = False
                    code = self._lib.ddb_stmt_reset(self._stmt)
                    if code != ERR_OK:
                        _raise_error(code, sql=sql, params=params)
                    has_row, bound_count, affected_rowcount = (
                        self._execute_current_statement_bind_i64_text_step(sql, params)
                    )
            else:
                code = self._lib.ddb_stmt_reset(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                has_row, bound_count, affected_rowcount = (
                    self._execute_current_statement_bind_i64_text_step(sql, params)
                )
        elif param_count == 2 and type(params[0]) is str and type(params[1]) is int:
            if self._native_reset_bind_text_i64_step_affected_enabled:
                try:
                    affected_rowcount, has_row = (
                        self._native_reset_bind_text_i64_step_affected(
                            self._stmt.value, params[0], params[1]
                        )
                    )
                    bound_count = 2
                    affected_rowcount = int(affected_rowcount)
                except Exception:
                    self._native_reset_bind_text_i64_step_affected_enabled = False
                    code = self._lib.ddb_stmt_reset(self._stmt)
                    if code != ERR_OK:
                        _raise_error(code, sql=sql, params=params)
                    has_row, bound_count, affected_rowcount = (
                        self._execute_current_statement_bind_text_i64_step(sql, params)
                    )
            else:
                code = self._lib.ddb_stmt_reset(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                has_row, bound_count, affected_rowcount = (
                    self._execute_current_statement_bind_text_i64_step(sql, params)
                )
        elif (
            self._native_execute_generic is not None
            and (type(params) is tuple or type(params) is list)
        ):
            clear_bindings = 0 if self._bound_param_count == param_count else 1
            affected_rowcount = int(
                self._native_execute_generic(
                    self._stmt.value,
                    params,
                    self,
                    clear_bindings,
                    0 if self._connection._in_explicit_txn else 1,
                )
            )
            has_row = 0
            bound_count = param_count
        else:
            return None

        self._bound_param_count = bound_count
        self._col_count = 0
        self.description = None
        self._query_active = False
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._last_column_batch = None
        if affected_rowcount is None:
            affected = ctypes.c_uint64()
            code = self._lib.ddb_stmt_affected_rows(self._stmt, ctypes.byref(affected))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            affected_rowcount = int(affected.value)
        self.rowcount = affected_rowcount
        return self

    def _execute_last_statement_fast(self, operation, parameters):
        params_type = type(parameters)
        if params_type is tuple or params_type is list:
            params = parameters
            sql = self._rewrite_sql_cache.get((operation, "seq", len(parameters)))
        else:
            return None
        if sql is None or self._stmt is None:
            return None
        if self._last_sql != sql:
            found = False
            for i, (slot_sql, slot_stmt) in enumerate(self._cursor_stmt_slots):
                if slot_sql == sql:
                    self._cursor_stmt_slots[i] = (self._last_sql, self._stmt)
                    self._stmt = slot_stmt
                    self._last_sql = sql
                    found = True
                    break
            if not found:
                return None
        metadata = self._get_cached_metadata(sql)
        if metadata != (0, None):
            return None
        return self._execute_cached_non_query_current_statement(sql, params)

    def _should_prefetch_small_result(self, sql):
        cached = self._should_prefetch_small_result_sql_cache.get(sql)
        if cached is not None:
            return cached
        normalized = " ".join(sql.lower().split())
        cached = (
            self._should_buffer_first_row(sql)
            or "count(" in normalized
            or " limit " in f" {normalized} "
            or "order by o.id desc" in normalized
            or _is_dml_returning_sql(normalized)
        )
        self._should_prefetch_small_result_sql_cache[sql] = cached
        return cached

    def _should_prefetch_zero_param_result(self, sql):
        cached = self._should_prefetch_zero_param_result_sql_cache.get(sql)
        if cached is not None:
            return cached
        normalized = " ".join(sql.lower().split())
        cached = (
            "count(" in normalized
            or " limit " in f" {normalized} "
            or _is_dml_returning_sql(normalized)
        )
        self._should_prefetch_zero_param_result_sql_cache[sql] = cached
        return cached

    def _setup_fast_repeat(self, operation, parameters):
        if parameters is None or self._stmt is None:
            return
        if not isinstance(parameters, (tuple, list)):
            return
        try:
            param_count = len(parameters)
        except TypeError:
            return
        code = 0
        if param_count == 1 and type(parameters[0]) is int:
            if self._native_reset_bind_int64_step_affected_enabled:
                code = 1
        elif param_count == 2:
            t0 = type(parameters[0])
            t1 = type(parameters[1])
            if t0 is str and t1 is int:
                if self._native_reset_bind_text_i64_step_affected_enabled:
                    code = 2
            elif t0 is int and t1 is str:
                if self._native_reset_bind_i64_text_step_affected_enabled:
                    code = 3
        if (
            not code
            and self._native_execute_generic is not None
            and self._last_sql is not None
            and self._get_cached_metadata(self._last_sql) == (0, None)
        ):
            code = 8
        if code:
            stmt_val = self._stmt.value if self._stmt is not None else 0
            if stmt_val:
                self._fast_repeat_cache[id(operation)] = (
                    code,
                    operation,
                    self._last_sql,
                    int(stmt_val),
                )
            else:
                self._fast_repeat_cache[id(operation)] = (
                    code,
                    operation,
                    self._last_sql,
                )

    def _maybe_install_zero_param_fast_repeat(self, row_count):
        if (
            self._native_reset_step_fetch_all_row_views is None
            or not self._last_fast_zero_params
            or self._last_sql is None
            or self._last_operation is None
            or self._col_count <= 0
            or self.description is None
            or row_count > 4096
            or self._last_sql in self._native_decode_generic_unsupported_sql
        ):
            return
        operation = self._last_operation
        if id(operation) in self._fast_repeat_cache:
            return
        sql = self._last_sql
        self._select_fast_info[sql] = (self.description, self._col_count)
        stmt_val = self._stmt.value if self._stmt is not None else 0
        if stmt_val:
            self._fast_repeat_cache[id(operation)] = (5, operation, sql, int(stmt_val))
        else:
            self._fast_repeat_cache[id(operation)] = (5, operation, sql)

    def _try_native_simple_dml(self, operation, sql, params, param_count):
        native = self._native_prepare_execute_simple_dml
        if native is None or param_count != 0:
            return False
        if not isinstance(operation, str) or not isinstance(params, (tuple, list)):
            return False
        if len(params) != 0:
            return False
        normalized = " ".join(sql.lower().split())
        if not normalized.startswith(("insert ", "update ", "delete ")):
            return False
        if ";" in normalized:
            return False
        if _is_dml_returning_sql(normalized):
            return False
        if self._stmt is not None and self._last_sql == sql:
            return False
        if any(slot_sql == sql for slot_sql, _ in self._cursor_stmt_slots):
            return False
        if sql in self._connection._stmt_cache:
            return False
        if not self._connection._db:
            return False

        if self._stmt is not None:
            if len(self._cursor_stmt_slots) < 4:
                self._cursor_stmt_slots.append((self._last_sql, self._stmt))
            else:
                evict_sql, evict_stmt = self._cursor_stmt_slots.pop(0)
                self._connection._recycle_statement(evict_sql, evict_stmt)
                if self._fast_repeat_cache:
                    stale_keys = [
                        k
                        for k, v in self._fast_repeat_cache.items()
                        if v[2] == evict_sql
                    ]
                    for k in stale_keys:
                        del self._fast_repeat_cache[k]
                self._cursor_stmt_slots.append((self._last_sql, self._stmt))
            self._stmt = None
            self._last_sql = None
            self._bound_param_count = None

        stmt_addr, affected = native(self._connection._db.value, sql, params, self)
        self._stmt = ctypes.c_void_p(stmt_addr)
        self._last_sql = sql
        self._bound_param_count = 0
        self._last_operation = None
        self._last_fast_zero_params = False
        self._store_cached_non_query_metadata(sql)
        self._col_count = 0
        self.description = None
        self._query_active = False
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._last_column_batch = None
        self.rowcount = int(affected)
        self._connection._stats["prepare_count"] += 1
        self._setup_fast_repeat(operation, params)
        return True

    def _fast_repeat_find_stmt(self, cached_sql):
        """Find a stmt by SQL, checking active stmt then LRU slots."""
        if self._last_sql == cached_sql:
            return self._stmt
        for i, (slot_sql, slot_stmt) in enumerate(self._cursor_stmt_slots):
            if slot_sql == cached_sql:
                old_sql, old_stmt = self._last_sql, self._stmt
                self._stmt = slot_stmt
                self._last_sql = cached_sql
                self._cursor_stmt_slots[i] = (old_sql, old_stmt)
                return slot_stmt
        return None

    def _reset_statement_after_native_prefetch_failure(self):
        if self._stmt is None:
            return
        try:
            self._lib.ddb_stmt_reset(self._stmt)
            self._lib.ddb_stmt_clear_bindings(self._stmt)
        except Exception:
            pass

    def _execute_current_statement_bind_int64_fetch_all_row_views(self, sql, param):
        native_supported = self._native_bind_int64_fetch_all_row_views_sql_support.get(
            sql, True
        )
        if (
            self._native_bind_int64_fetch_all_row_views_enabled
            and self._stmt is not None
            and native_supported
        ):
            try:
                rows = self._native_bind_int64_fetch_all_row_views(
                    self._stmt.value, param
                )
                self._native_bind_int64_fetch_all_row_views_sql_support[sql] = True
                return rows
            except Exception:
                self._reset_statement_after_native_prefetch_failure()
                self._native_bind_int64_fetch_all_row_views_sql_support[sql] = False
        return None

    def _execute_current_statement_step_fetch_all_row_views(self, sql):
        native_supported = self._native_step_fetch_all_row_views_sql_support.get(
            sql, True
        )
        if (
            self._native_step_fetch_all_row_views_enabled
            and self._stmt is not None
            and native_supported
        ):
            try:
                rows = self._native_step_fetch_all_row_views(self._stmt.value)
                self._native_step_fetch_all_row_views_sql_support[sql] = True
                return rows
            except Exception:
                self._reset_statement_after_native_prefetch_failure()
                self._native_step_fetch_all_row_views_sql_support[sql] = False
        return None

    def _execute_current_statement_bind_text_fetch_all_row_views(self, sql, param):
        native_supported = self._native_bind_text_fetch_all_row_views_sql_support.get(
            sql, True
        )
        if (
            self._native_bind_text_fetch_all_row_views_enabled
            and self._stmt is not None
            and native_supported
        ):
            try:
                rows = self._native_bind_text_fetch_all_row_views(
                    self._stmt.value, param
                )
                self._native_bind_text_fetch_all_row_views_sql_support[sql] = True
                return rows
            except Exception:
                self._reset_statement_after_native_prefetch_failure()
                self._native_bind_text_fetch_all_row_views_sql_support[sql] = False
        return None

    def _execute_current_statement_bind_f64_f64_fetch_all_row_views(self, sql, params):
        native_supported = (
            self._native_bind_f64_f64_fetch_all_row_views_sql_support.get(sql, True)
        )
        if (
            self._native_bind_f64_f64_fetch_all_row_views_enabled
            and self._stmt is not None
            and native_supported
        ):
            try:
                rows = self._native_bind_f64_f64_fetch_all_row_views(
                    self._stmt.value, params[0], params[1]
                )
                self._native_bind_f64_f64_fetch_all_row_views_sql_support[sql] = True
                return rows
            except Exception:
                self._reset_statement_after_native_prefetch_failure()
                self._native_bind_f64_f64_fetch_all_row_views_sql_support[sql] = False
        return None

    @staticmethod
    def _row_is_single_i64(params):
        if len(params) != 1:
            return False
        return type(params[0]) is int

    @staticmethod
    def _row_matches_signature(params, signature):
        if len(params) != len(signature):
            return False
        for value, code in zip(params, signature):
            if code == "i":
                if type(value) is not int:
                    return False
            elif code == "t":
                if type(value) is not str:
                    return False
            elif code == "f":
                # Only real floats take the FLOAT64 fast path. Accepting ints
                # here silently bound an INTEGER column as FLOAT64 (DDB-94).
                if type(value) is not float:
                    return False
            else:
                return False
        return True

    @staticmethod
    def _infer_typed_signature(params):
        signature = []
        for value in params:
            value_type = type(value)
            if value_type is int:
                signature.append("i")
            elif value_type is str:
                signature.append("t")
            elif value_type is float:
                signature.append("f")
            else:
                return None
        return "".join(signature)

    @staticmethod
    def _row_is_i64_text_f64(params):
        return Cursor._row_matches_signature(params, "itf")

    @staticmethod
    def _row_is_i64_text_text(params):
        return Cursor._row_matches_signature(params, "itt")

    @staticmethod
    def _row_is_i64_i64_text_f64(params):
        return Cursor._row_matches_signature(params, "iitf")

    def _should_buffer_first_row(self, sql):
        cached = self._should_buffer_first_row_sql_cache.get(sql)
        if cached is not None:
            return cached
        normalized = sql.lstrip().upper()
        if not normalized.startswith(("SELECT", "WITH", "EXPLAIN", "VALUES")):
            self._should_buffer_first_row_sql_cache[sql] = False
            return False
        cached = not any(
            token in normalized
            for token in (" JOIN ", " ORDER BY ", " GROUP BY ", " LIMIT ", " OFFSET ")
        )
        self._should_buffer_first_row_sql_cache[sql] = cached
        return cached

    def _execute_batch_i64_text_f64_chunk(self, sql, rows):
        row_count = len(rows)
        if row_count == 0:
            return 0
        if (
            self._native_execute_batch_i64_text_f64 is not None
            and self._stmt is not None
        ):
            try:
                return int(
                    self._native_execute_batch_i64_text_f64(self._stmt.value, rows)
                )
            except Exception:
                pass

        ids = (ctypes.c_int64 * row_count)()
        text_ptrs = (ctypes.c_char_p * row_count)()
        text_lens = (ctypes.c_size_t * row_count)()
        floats = (ctypes.c_double * row_count)()
        text_payloads = []

        for idx, params in enumerate(rows):
            id_value, text_value, float_value = params
            ids[idx] = id_value
            raw = text_value.encode("utf-8")
            text_payloads.append(raw)
            text_ptrs[idx] = raw
            text_lens[idx] = len(raw)
            floats[idx] = float(float_value)

        out_affected = ctypes.c_uint64()
        code = self._lib.ddb_stmt_execute_batch_i64_text_f64(
            self._stmt,
            row_count,
            ids,
            text_ptrs,
            text_lens,
            floats,
            ctypes.byref(out_affected),
        )
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=rows[0])
        return int(out_affected.value)

    def _execute_batch_i64_chunk(self, sql, rows):
        row_count = len(rows)
        if row_count == 0:
            return 0
        if self._native_execute_batch_i64 is not None and self._stmt is not None:
            try:
                return int(self._native_execute_batch_i64(self._stmt.value, rows))
            except Exception:
                pass

        ids = (ctypes.c_int64 * row_count)()
        for idx, params in enumerate(rows):
            ids[idx] = params[0]

        out_affected = ctypes.c_uint64()
        code = self._lib.ddb_stmt_execute_batch_i64(
            self._stmt,
            row_count,
            ids,
            ctypes.byref(out_affected),
        )
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=rows[0])
        return int(out_affected.value)

    def _executemany_i64(self, sql, expected_count, first_params, iterator):
        if not self._use_batch_i64:
            return None
        if expected_count != 1 or not self._row_is_single_i64(first_params):
            return None

        step_out = ctypes.c_uint8()
        step_stmt = self._lib.ddb_stmt_step
        bind_param = self._bind_param
        reset_stmt = self._lib.ddb_stmt_reset

        batch_size = self._batch_rows

        if self._native_execute_batch_i64_iter is not None and self._stmt is not None:
            total_affected = int(
                self._native_execute_batch_i64_iter(
                    self._stmt.value,
                    first_params,
                    iterator,
                    batch_size,
                )
            )
            self._bound_param_count = expected_count
            return total_affected

        total_affected = 0
        fast_batch = [first_params]

        def flush_fast_batch():
            nonlocal total_affected
            if not fast_batch:
                return
            total_affected += self._execute_batch_i64_chunk(sql, fast_batch)
            fast_batch.clear()

        def execute_row_generic(params):
            code = reset_stmt(self._stmt)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            bind_param(1, params[0], sql, params)
            code = step_stmt(self._stmt, ctypes.byref(step_out))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)

        for params in iterator:
            params_type = type(params)
            if params_type is tuple or params_type is list:
                param_len = len(params)
            else:
                if isinstance(params, Mapping):
                    raise ProgrammingError(
                        "Mixed parameter styles are not supported in executemany"
                    )
                try:
                    param_len = len(params)
                except TypeError:
                    raise ProgrammingError(
                        "Incorrect number of parameters: "
                        f"expected {expected_count}, got unknown"
                    )
            if param_len != expected_count:
                raise ProgrammingError(
                    f"Incorrect number of parameters: expected {expected_count}, got {param_len}"
                )

            if self._row_is_single_i64(params):
                fast_batch.append(params)
                if len(fast_batch) >= batch_size:
                    flush_fast_batch()
                continue

            flush_fast_batch()
            execute_row_generic(params)

        flush_fast_batch()
        self._bound_param_count = expected_count
        return total_affected

    def _executemany_i64_text_f64(self, sql, expected_count, first_params, iterator):
        if not self._use_batch_i64_text_f64:
            return None
        if expected_count != 3 or not self._row_is_i64_text_f64(first_params):
            return None

        step_out = ctypes.c_uint8()
        step_stmt = self._lib.ddb_stmt_step
        bind_param = self._bind_param
        reset_stmt = self._lib.ddb_stmt_reset

        batch_size = self._batch_rows

        total_affected = 0
        fast_batch = [first_params]

        def flush_fast_batch():
            nonlocal total_affected
            if not fast_batch:
                return
            total_affected += self._execute_batch_i64_text_f64_chunk(sql, fast_batch)
            fast_batch.clear()

        def execute_row_generic(params):
            code = reset_stmt(self._stmt)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            for i, param in enumerate(params, start=1):
                bind_param(i, param, sql, params)
            code = step_stmt(self._stmt, ctypes.byref(step_out))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)

        for params in iterator:
            params_type = type(params)
            if params_type is tuple or params_type is list:
                param_len = len(params)
            else:
                if isinstance(params, Mapping):
                    raise ProgrammingError(
                        "Mixed parameter styles are not supported in executemany"
                    )
                try:
                    param_len = len(params)
                except TypeError:
                    raise ProgrammingError(
                        "Incorrect number of parameters: "
                        f"expected {expected_count}, got unknown"
                    )
            if param_len != expected_count:
                raise ProgrammingError(
                    f"Incorrect number of parameters: expected {expected_count}, got {param_len}"
                )

            if self._row_is_i64_text_f64(params):
                fast_batch.append(params)
                if len(fast_batch) >= batch_size:
                    flush_fast_batch()
                continue

            flush_fast_batch()
            execute_row_generic(params)

        flush_fast_batch()
        self._bound_param_count = expected_count
        return total_affected

    def _executemany_native_generic(
        self, sql, expected_count, first_params, iterator
    ):
        """Run executemany() entirely in C for arbitrary schemas and types."""
        native = self._native_executemany_generic
        if native is None or self._stmt is None:
            return None
        first_type = type(first_params)
        if first_type is not tuple and first_type is not list:
            return None
        try:
            return int(
                native(
                    self._stmt.value,
                    first_params,
                    iterator,
                    expected_count,
                    self,
                )
            )
        except ValueError as exc:
            raise ProgrammingError(str(exc)) from None

    def _executemany_typed_iter(
        self, sql, expected_count, first_params, iterator, signature, row_predicate
    ):
        if self._stmt is None or len(signature) != expected_count:
            return None
        if not row_predicate(first_params):
            return None
        native_batch = self._native_execute_batch_typed_collected
        if native_batch is None:
            return None

        step_out = ctypes.c_uint8()
        step_stmt = self._lib.ddb_stmt_step
        reset_stmt = self._lib.ddb_stmt_reset
        bind_param = self._bind_param
        fetch_affected = self._lib.ddb_stmt_affected_rows
        affected = ctypes.c_uint64()
        affected_byref = ctypes.byref(affected)
        batch_size = self._batch_rows

        def checked_len(params):
            params_type = type(params)
            if params_type is tuple or params_type is list:
                param_len = len(params)
            else:
                if isinstance(params, Mapping):
                    raise ProgrammingError(
                        "Mixed parameter styles are not supported in executemany"
                    )
                try:
                    param_len = len(params)
                except TypeError:
                    raise ProgrammingError(
                        "Incorrect number of parameters: "
                        f"expected {expected_count}, got unknown"
                    )
            if param_len != expected_count:
                raise ProgrammingError(
                    f"Incorrect number of parameters: expected {expected_count}, got {param_len}"
                )

        total_affected = 0
        fast_batch = [first_params]

        def flush_fast_batch():
            nonlocal total_affected
            if not fast_batch:
                return
            total_affected += int(
                native_batch(
                    self._stmt.value,
                    fast_batch[0],
                    iter(fast_batch[1:]),
                    signature,
                )
            )
            fast_batch.clear()

        def execute_row_generic(params):
            nonlocal total_affected
            code = reset_stmt(self._stmt)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            for i, param in enumerate(params, start=1):
                bind_param(i, param, sql, params)
            code = step_stmt(self._stmt, ctypes.byref(step_out))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            code = fetch_affected(self._stmt, affected_byref)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            total_affected += int(affected.value)

        # Validate each row against the chosen fast-path signature before it
        # reaches the native batch. Rows with NULLs or mismatched types fall
        # back to generic bound execution instead of raising TypeError from
        # inside the native typed-batch extractor (DDB-94).
        for params in iterator:
            checked_len(params)
            if row_predicate(params):
                fast_batch.append(params)
                if len(fast_batch) >= batch_size:
                    flush_fast_batch()
            else:
                flush_fast_batch()
                execute_row_generic(params)

        flush_fast_batch()
        self._bound_param_count = expected_count
        return total_affected

    @staticmethod
    def _merge_typed_signature_code(existing, next_code):
        if existing is None:
            return next_code
        if existing == next_code:
            return existing
        if {existing, next_code} == {"i", "f"}:
            return "f"
        return None

    @staticmethod
    def _typed_signature_code_for_value(value):
        value_type = type(value)
        if value is None:
            return None
        if value_type is int:
            return "i"
        if value_type is str:
            return "t"
        if value_type is float:
            return "f"
        return False

    def _executemany_mixed_typed_iter(self, sql, expected_count, first_params, iterator):
        if self._stmt is None or self._native_execute_batch_typed_collected is None:
            return None

        step_out = ctypes.c_uint8()
        step_stmt = self._lib.ddb_stmt_step
        bind_param = self._bind_param
        reset_stmt = self._lib.ddb_stmt_reset
        native_batch = self._native_execute_batch_typed_collected

        total_affected = 0
        signature_codes = [None] * expected_count
        pending_rows = []
        fast_batch = []
        signature = None

        def checked_len(params):
            params_type = type(params)
            if params_type is tuple or params_type is list:
                param_len = len(params)
            else:
                if isinstance(params, Mapping):
                    raise ProgrammingError(
                        "Mixed parameter styles are not supported in executemany"
                    )
                try:
                    param_len = len(params)
                except TypeError:
                    raise ProgrammingError(
                        "Incorrect number of parameters: "
                        f"expected {expected_count}, got unknown"
                    )
            if param_len != expected_count:
                raise ProgrammingError(
                    f"Incorrect number of parameters: expected {expected_count}, got {param_len}"
                )

        def execute_row_generic(params):
            nonlocal total_affected
            code = reset_stmt(self._stmt)
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            for i, param in enumerate(params, start=1):
                bind_param(i, param, sql, params)
            code = step_stmt(self._stmt, ctypes.byref(step_out))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            affected = ctypes.c_uint64()
            code = self._lib.ddb_stmt_affected_rows(self._stmt, ctypes.byref(affected))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            total_affected += int(affected.value)

        def flush_fast_batch():
            nonlocal total_affected
            if not fast_batch:
                return
            total_affected += int(
                native_batch(
                    self._stmt.value,
                    fast_batch[0],
                    iter(fast_batch[1:]),
                    signature,
                )
            )
            fast_batch.clear()

        def row_matches(params):
            return self._row_matches_signature(params, signature)

        def process_with_signature(params):
            if row_matches(params):
                fast_batch.append(params)
            else:
                flush_fast_batch()
                execute_row_generic(params)

        def update_signature(params):
            nonlocal signature
            unsupported = False
            for index, value in enumerate(params):
                next_code = self._typed_signature_code_for_value(value)
                if next_code is False:
                    unsupported = True
                    continue
                if next_code is None:
                    continue
                merged = self._merge_typed_signature_code(
                    signature_codes[index], next_code
                )
                if merged is None:
                    unsupported = True
                    continue
                signature_codes[index] = merged
            if not unsupported and all(code is not None for code in signature_codes):
                signature = "".join(signature_codes)
                return True
            return False

        for params in itertools.chain((first_params,), iterator):
            checked_len(params)
            if signature is None:
                pending_rows.append(params)
                if update_signature(params):
                    for pending in pending_rows:
                        process_with_signature(pending)
                    pending_rows.clear()
                continue
            process_with_signature(params)

        if signature is None:
            for pending in pending_rows:
                execute_row_generic(pending)
        else:
            flush_fast_batch()

        self._bound_param_count = expected_count
        return total_affected

    def execute(self, operation, parameters=None):
        cache = self._fast_repeat_cache
        try_early_dml = not cache
        parameters_is_sequence = (
            type(parameters) is tuple or type(parameters) is list
        )
        if cache:
            fast_repeat = self._native_execute_fast_repeat
            if parameters_is_sequence and parameters:
                if fast_repeat is not None and fast_repeat(
                    self, operation, parameters, cache
                ):
                    return self
            elif parameters is None or (
                parameters_is_sequence and len(parameters) == 0
            ):
                cached = cache.get(id(operation))
                if cached is not None:
                    fast_repeat_entry = self._native_execute_fast_repeat_entry
                    if fast_repeat_entry is not None:
                        if fast_repeat_entry(
                            self, operation, parameters, cache, cached
                        ):
                            return self
                    elif fast_repeat is not None and fast_repeat(
                        self, operation, parameters, cache
                    ):
                        return self
                else:
                    try_early_dml = True
        if (
            try_early_dml
            and (
                parameters is None
                or (parameters_is_sequence and len(parameters) == 0)
            )
            and isinstance(operation, str)
            and self._native_execute_first_simple_dml is not None
        ):
            head = operation.lstrip()[:7].lower()
            if head in ("insert ", "update ", "delete "):
                if self._native_execute_first_simple_dml(
                    self,
                    operation,
                    parameters if parameters is not None else (),
                    cache,
                ):
                    return self
        if parameters is not None and self._fast_repeat_cache:
            cached = self._fast_repeat_cache.get(id(operation))
            if cached is not None:
                frc, op_ref, cached_sql = cached[0], cached[1], cached[2]
                if (
                    op_ref is operation
                    and self._last_sql == cached_sql
                    and self._stmt is not None
                    and not self._connection._closed
                ):
                    if frc == 5 and (
                        type(parameters) is tuple or type(parameters) is list
                    ) and len(parameters) == 0:
                        # Zero-parameter repeated SELECT: one native call resets,
                        # steps, fetches every row, and decodes. Handle it in the
                        # first cache branch so hot no-argument queries skip the
                        # slower second dispatch pass.
                        sel_info = self._select_fast_info.get(cached_sql)
                        if sel_info is not None:
                            try:
                                rows = self._native_reset_step_fetch_all_row_views(
                                    self._stmt.value
                                )
                            except Exception as exc:
                                self._fast_repeat_cache.clear()
                                if isinstance(exc, Error):
                                    raise
                            else:
                                self._has_buffered_row = False
                                self._buffered_row = None
                                self._prefetched_rows = rows
                                self._query_active = True
                                self.description = sel_info[0]
                                self._col_count = sel_info[1]
                                self.rowcount = -1
                                return self
                    elif frc == 8:
                        # Minimal repeated-DML fast path: one native call covers
                        # reset, generic binding, execution, and affected rows.
                        try:
                            fast_execute = self._native_execute_generic_fast
                            if fast_execute is not None:
                                affected = fast_execute(
                                    self._stmt.value, parameters, self
                                )
                                if affected is not None:
                                    self.rowcount = affected
                                    self._has_buffered_row = False
                                    self._query_active = False
                                    return self
                            self.rowcount = self._native_execute_generic(
                                self._stmt.value, parameters, self, 0, 0
                            )
                            self._has_buffered_row = False
                            self._query_active = False
                            return self
                        except Exception as exc:
                            self._fast_repeat_cache.clear()
                            if isinstance(exc, Error):
                                raise
                    elif frc == 9 and (
                        type(parameters) is tuple or type(parameters) is list
                    ):
                        # Minimal repeated point-lookup fast path: one native call
                        # resets, binds, steps with GIL released, and decodes.
                        sel_info = self._select_fast_info.get(cached_sql)
                        if sel_info is not None:
                            try:
                                buffered_row = self._native_execute_fetchone_generic(
                                    self._stmt.value, parameters, self
                                )
                                self._buffered_row = buffered_row
                                self._has_buffered_row = buffered_row is not None
                                self._prefetched_rows = None
                                self._query_active = True
                                self.description = sel_info[0]
                                self._col_count = sel_info[1]
                                self.rowcount = -1
                                return self
                            except Exception as exc:
                                self._fast_repeat_cache.clear()
                                if isinstance(exc, Error):
                                    raise
                    elif frc == 10 and (
                        type(parameters) is tuple or type(parameters) is list
                    ):
                        # Repeated parameterized SELECT: one native call resets,
                        # binds, steps, fetches every row, and decodes.
                        sel_info = self._select_fast_info.get(cached_sql)
                        if sel_info is not None:
                            try:
                                rows = self._native_execute_fetchall_generic(
                                    self._stmt.value, parameters, self
                                )
                            except Exception as exc:
                                self._fast_repeat_cache.clear()
                                if isinstance(exc, Error):
                                    raise
                            else:
                                if rows is not None:
                                    self._has_buffered_row = False
                                    self._buffered_row = None
                                    self._prefetched_rows = rows
                                    self._query_active = True
                                    self.description = sel_info[0]
                                    self._col_count = sel_info[1]
                                    self.rowcount = -1
                                    return self
                                self._fast_repeat_cache.pop(id(operation), None)
        if parameters is None and self._fast_repeat_cache:
            cached = self._fast_repeat_cache.get(id(operation))
            if cached is not None:
                frc, op_ref, cached_sql = cached[0], cached[1], cached[2]
                if frc == 5 and op_ref is operation:
                    stmt = self._fast_repeat_find_stmt(cached_sql)
                    if stmt is not None:
                        try:
                            rows = self._native_reset_step_fetch_all_row_views(
                                stmt.value
                            )
                            sel_info = self._select_fast_info.get(cached_sql)
                            if sel_info is not None:
                                self._has_buffered_row = False
                                self._buffered_row = None
                                self._prefetched_rows = rows
                                self._query_active = True
                                self.description = sel_info[0]
                                self._col_count = sel_info[1]
                                self.rowcount = -1
                                return self
                        except Exception as exc:
                            self._fast_repeat_cache.clear()
                            if isinstance(exc, Error):
                                raise
        if parameters is not None and self._fast_repeat_cache:
            cached = self._fast_repeat_cache.get(id(operation))
            if cached is not None:
                frc, op_ref, cached_sql = cached[0], cached[1], cached[2]
                if op_ref is operation:
                    stmt = self._fast_repeat_find_stmt(cached_sql)
                    if stmt is not None:
                        try:
                            sv = stmt.value
                            if frc == 5:
                                try:
                                    parameter_count = len(parameters)
                                except TypeError:
                                    parameter_count = None
                                if parameter_count != 0:
                                    raise ValueError("zero-parameter repeat received parameters")
                                rows = self._native_reset_step_fetch_all_row_views(sv)
                                sel_info = self._select_fast_info.get(cached_sql)
                                if sel_info is not None:
                                    self._has_buffered_row = False
                                    self._buffered_row = None
                                    self._prefetched_rows = rows
                                    self._query_active = True
                                    self.description = sel_info[0]
                                    self._col_count = sel_info[1]
                                    self.rowcount = -1
                                    return self
                                affected = None
                            elif frc == 1:
                                affected, _ = (
                                    self._native_reset_bind_int64_step_affected(
                                        sv, parameters[0]
                                    )
                                )
                            elif frc == 2:
                                affected, _ = (
                                    self._native_reset_bind_text_i64_step_affected(
                                        sv, parameters[0], parameters[1]
                                    )
                                )
                            elif frc == 3:
                                affected, _ = (
                                    self._native_reset_bind_i64_text_step_affected(
                                        sv, parameters[0], parameters[1]
                                    )
                                )
                            elif frc == 8:
                                param_count = len(parameters)
                                clear_bindings = (
                                    0
                                    if self._bound_param_count == param_count
                                    else 1
                                )
                                affected = int(
                                    self._native_execute_generic(
                                        sv,
                                        parameters,
                                        self,
                                        clear_bindings,
                                        0
                                        if self._connection._in_explicit_txn
                                        else 1,
                                    )
                                )
                                self._bound_param_count = param_count
                            elif frc == 9 and (
                                type(parameters) is tuple or type(parameters) is list
                            ):
                                sel_info = self._select_fast_info.get(cached_sql)
                                if sel_info is not None:
                                    buffered_row = (
                                        self._native_execute_fetchone_generic(
                                            sv, parameters, self
                                        )
                                    )
                                    self._buffered_row = buffered_row
                                    self._has_buffered_row = buffered_row is not None
                                    self._prefetched_rows = None
                                    self._query_active = True
                                    self.description = sel_info[0]
                                    self._col_count = sel_info[1]
                                    self.rowcount = -1
                                    return self
                                affected = None
                            elif frc == 4:
                                rows = (
                                    self._native_reset_bind_int64_fetch_all_row_views(
                                        sv, parameters[0]
                                    )
                                )
                                sel_info = self._select_fast_info.get(cached_sql)
                                if sel_info is not None:
                                    self._has_buffered_row = False
                                    self._buffered_row = None
                                    self._prefetched_rows = rows
                                    self._query_active = True
                                    self.description = sel_info[0]
                                    self._col_count = sel_info[1]
                                    self.rowcount = -1
                                    return self
                                affected = None
                            elif frc == 10 and (
                                type(parameters) is tuple or type(parameters) is list
                            ):
                                sel_info = self._select_fast_info.get(cached_sql)
                                affected = None
                                if sel_info is not None:
                                    try:
                                        rows = self._native_execute_fetchall_generic(
                                            sv, parameters, self
                                        )
                                    except Exception as exc:
                                        self._fast_repeat_cache.clear()
                                        if isinstance(exc, Error):
                                            raise
                                    else:
                                        if rows is not None:
                                            self._has_buffered_row = False
                                            self._buffered_row = None
                                            self._prefetched_rows = rows
                                            self._query_active = True
                                            self.description = sel_info[0]
                                            self._col_count = sel_info[1]
                                            self.rowcount = -1
                                            return self
                                        self._fast_repeat_cache.pop(id(operation), None)
                            if affected is not None:
                                self.rowcount = int(affected)
                                self._has_buffered_row = False
                                self._query_active = False
                                return self
                        except Exception as exc:
                            self._fast_repeat_cache.clear()
                            if isinstance(exc, Error):
                                raise

        self._ensure_open()
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._last_column_batch = None
        self._query_active = False
        self.description = None
        self.rowcount = -1

        fast_current = self._execute_last_statement_fast(operation, parameters)
        if fast_current is not None:
            self._setup_fast_repeat(operation, parameters)
            return fast_current

        sql, params = self._resolve_sql_and_params(operation, parameters)
        try:
            param_count = len(params)
        except TypeError:
            param_count = None

        if self._is_direct_execute_sql_cached(sql):
            if self._stmt and _transaction_control_kind(sql) is None:
                self._connection._recycle_statement(self._last_sql, self._stmt)
                self._fast_repeat_cache.clear()
                self._stmt = None
                self._last_sql = None
                self._bound_param_count = None
            self._execute_direct(sql, params)
        else:
            cached_non_query = self._execute_cached_non_query_current_statement(
                sql, params
            )
            if cached_non_query is not None:
                self._setup_fast_repeat(operation, parameters)
                return cached_non_query
            if self._try_native_simple_dml(operation, sql, params, param_count):
                return self
            if isinstance(operation, str):
                self._last_operation = operation
                self._last_fast_zero_params = (
                    param_count == 0
                    and isinstance(parameters, (tuple, list))
                )
            self._activate_statement(sql, params, param_count)
            affected_rowcount = None
            prefetched_rows = None
            prefetched_bound_count = None
            if (
                self._use_fetch_row_views
                and param_count == 0
                and self._should_prefetch_zero_param_result(sql)
            ):
                prefetched_rows = (
                    self._execute_current_statement_step_fetch_all_row_views(sql)
                )
                if prefetched_rows is not None:
                    prefetched_bound_count = 0
            elif (
                self._use_fetch_row_views
                and param_count == 1
                and type(params[0]) is int
                and self._should_prefetch_small_result(sql)
            ):
                prefetched_rows = (
                    self._execute_current_statement_bind_int64_fetch_all_row_views(
                        sql, params[0]
                    )
                )
                if prefetched_rows is not None:
                    prefetched_bound_count = 1
            elif (
                self._use_fetch_row_views
                and param_count == 1
                and type(params[0]) is str
                and self._should_prefetch_small_result(sql)
            ):
                prefetched_rows = (
                    self._execute_current_statement_bind_text_fetch_all_row_views(
                        sql, params[0]
                    )
                )
                if prefetched_rows is not None:
                    prefetched_bound_count = 1
            elif (
                self._use_fetch_row_views
                and param_count == 2
                and type(params[0]) is float
                and type(params[1]) is float
                and self._should_prefetch_small_result(sql)
            ):
                prefetched_rows = (
                    self._execute_current_statement_bind_f64_f64_fetch_all_row_views(
                        sql, params
                    )
                )
                if prefetched_rows is not None:
                    prefetched_bound_count = 2
            if prefetched_rows is not None:
                has_row = bool(prefetched_rows)
                bound_count = (
                    0 if prefetched_bound_count is None else prefetched_bound_count
                )
                buffered_row = None
            elif (
                self._use_bind_int64_step_row_view
                and self._should_buffer_first_row(sql)
                and param_count == 1
                and type(params[0]) is int
            ):
                has_row, bound_count, buffered_row = (
                    self._execute_current_statement_bind_i64_step_row_view(
                        sql, params[0], params
                    )
                )
            elif (
                self._native_bind_text_step_row_view_enabled
                and self._use_fetch_row_views
                and param_count == 1
                and type(params[0]) is str
            ):
                has_row, bound_count, buffered_row = (
                    self._execute_current_statement_bind_text_step_row_view(
                        sql, params[0], params
                    )
                )
            elif (
                self._get_cached_metadata(sql) == (0, None)
                and param_count == 1
                and type(params[0]) is int
            ):
                has_row, bound_count, affected_rowcount = (
                    self._execute_current_statement_bind_int64_step_affected(
                        sql, params[0], params
                    )
                )
                buffered_row = None
            elif param_count == 2 and type(params[0]) is int and type(params[1]) is str:
                has_row, bound_count, affected_rowcount = (
                    self._execute_current_statement_bind_i64_text_step(sql, params)
                )
                buffered_row = None
            elif param_count == 2 and type(params[0]) is str and type(params[1]) is int:
                has_row, bound_count, affected_rowcount = (
                    self._execute_current_statement_bind_text_i64_step(sql, params)
                )
                buffered_row = None
            elif (
                self._native_execute_fetchone_generic is not None
                and (type(params) is tuple or type(params) is list)
                and self._should_buffer_first_row(sql)
            ):
                # Combined reset + generic bind + step + decode in one native
                # call: the point-lookup fast path for arbitrary schemas.
                try:
                    buffered_row = self._native_execute_fetchone_generic(
                        self._stmt.value, params, self
                    )
                    has_row = buffered_row is not None
                except ValueError:
                    self._native_decode_generic_unsupported_sql.add(sql)
                    buffered_row = self._decode_current_row()
                    has_row = True
                bound_count = param_count
            else:
                has_row, bound_count = self._execute_current_statement(sql, params)
                buffered_row = None
            self._bound_param_count = bound_count

            metadata = self._get_cached_metadata(sql)
            if metadata is not None:
                self._col_count, self.description = metadata
            else:
                self._load_description()
                self._store_cached_metadata(sql, self._col_count, self.description)
            self._query_active = self._col_count > 0
            self._has_buffered_row = has_row and self._query_active
            self._buffered_row = buffered_row if self._has_buffered_row else None
            self._prefetched_rows = (
                prefetched_rows
                if self._query_active and prefetched_rows is not None
                else None
            )
            if self._prefetched_rows is not None:
                self._has_buffered_row = False
                self._buffered_row = None

            if self._query_active:
                self.rowcount = -1
                stmt_val = self._stmt.value if self._stmt is not None else 0
                if (
                    self._prefetched_rows is not None
                    and self._native_reset_bind_int64_fetch_all_row_views is not None
                    and param_count == 1
                    and type(params[0]) is int
                ):
                    self._select_fast_info[sql] = (
                        self.description,
                        self._col_count,
                    )
                    self._fast_repeat_cache[id(operation)] = (
                        (4, operation, sql, int(stmt_val))
                        if stmt_val
                        else (4, operation, sql)
                    )
                elif (
                    self._prefetched_rows is not None
                    and self._native_reset_step_fetch_all_row_views is not None
                    and param_count == 0
                ):
                    self._select_fast_info[sql] = (
                        self.description,
                        self._col_count,
                    )
                    self._fast_repeat_cache[id(operation)] = (
                        (5, operation, sql, int(stmt_val))
                        if stmt_val
                        else (5, operation, sql)
                    )
                elif (
                    self._prefetched_rows is None
                    and self._native_execute_fetchone_generic is not None
                    and self._should_buffer_first_row(sql)
                    and sql not in self._native_decode_generic_unsupported_sql
                    and (type(params) is tuple or type(params) is list)
                    and param_count is not None
                    and param_count > 0
                ):
                    self._select_fast_info[sql] = (
                        self.description,
                        self._col_count,
                    )
                    self._fast_repeat_cache[id(operation)] = (
                        (9, operation, sql, int(stmt_val))
                        if stmt_val
                        else (9, operation, sql)
                    )
                elif (
                    self._native_execute_fetchall_generic is not None
                    and (type(params) is tuple or type(params) is list)
                    and param_count is not None
                    and param_count > 0
                    and sql not in self._native_decode_generic_unsupported_sql
                    and all(
                        type(param)
                        in (int, str, float, bool, bytes, type(None))
                        for param in params
                    )
                ):
                    self._select_fast_info[sql] = (
                        self.description,
                        self._col_count,
                    )
                    self._fast_repeat_cache[id(operation)] = (
                        (10, operation, sql, int(stmt_val))
                        if stmt_val
                        else (10, operation, sql)
                    )
            else:
                self._buffered_row = None
                self._prefetched_rows = None
                if affected_rowcount is None:
                    affected = ctypes.c_uint64()
                    code = self._lib.ddb_stmt_affected_rows(
                        self._stmt, ctypes.byref(affected)
                    )
                    if code != ERR_OK:
                        _raise_error(code, sql=sql, params=params)
                    affected_rowcount = int(affected.value)
                self.rowcount = affected_rowcount
                self._setup_fast_repeat(operation, parameters)
        return self

    def execute_queued(
        self, operation, parameters=None, *, timeout_ms=DDB_WRITE_QUEUE_TIMEOUT_DEFAULT
    ):
        self._ensure_open()
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._query_active = False
        self.description = None
        self._col_count = 0

        sql, params = self._resolve_sql_and_params(operation, parameters)
        if _transaction_control_kind(sql) is not None:
            raise ProgrammingError("cannot use execute_queued for transaction control SQL")

        self.rowcount = self._connection._execute_queued(
            sql, params, timeout_ms=timeout_ms
        )
        return self

    def executemany(self, operation, seq_of_parameters):
        """Execute ``operation`` once for every parameter row.

        DecentDB's Python driver runs in autocommit mode: each row is committed
        by its own implicit transaction, including the WAL sync. For bulk
        inserts, wrap the call in an explicit transaction so commit cost is
        amortized across the whole batch (per-row autocommit is typically
        hundreds of rows/second, while a wrapped batch runs at native ingest
        speed)::

            cur.execute("BEGIN")
            cur.executemany("INSERT INTO t VALUES (?, ?)", rows)
            conn.commit()

        Typed fast paths validate every row before using the native batch
        helpers; rows containing ``None`` or mixed types fall back to generic
        bound execution without aborting the batch.
        """
        self._ensure_open()
        seq_type = type(seq_of_parameters)
        is_exact_seq = seq_type is list or seq_type is tuple
        if is_exact_seq:
            if not seq_of_parameters:
                return self
            first_params = seq_of_parameters[0]
            iterator = None
        else:
            iterator = iter(seq_of_parameters)
            try:
                first_params = next(iterator)
            except StopIteration:
                return self

        def ensure_iterator():
            nonlocal iterator
            if iterator is None:
                iterator = iter(seq_of_parameters)
                next(iterator, None)
            return iterator

        # Fast path for repeated positional DML binds.
        if isinstance(first_params, Mapping):
            self.execute(operation, first_params)
            for params in ensure_iterator():
                self.execute(operation, params)
            return self

        try:
            expected_count = len(first_params)
        except TypeError:
            self.execute(operation, first_params)
            for params in ensure_iterator():
                self.execute(operation, params)
            return self

        sql, normalized_first = self._resolve_sql_and_params(operation, first_params)
        if self._is_direct_execute_sql_cached(sql):
            self.execute(operation, first_params)
            for params in ensure_iterator():
                self.execute(operation, params)
            return self

        self._has_buffered_row = False
        self._query_active = False
        self.description = None
        self.rowcount = -1

        self._activate_statement(sql, normalized_first, expected_count)

        seq_or_iter = seq_of_parameters if is_exact_seq else iterator
        fast_rowcount = self._executemany_native_generic(
            sql, expected_count, normalized_first, seq_or_iter
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        iterator = ensure_iterator()
        fast_rowcount = self._executemany_i64(
            sql, expected_count, normalized_first, iterator
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_typed_iter(
            sql,
            expected_count,
            normalized_first,
            iterator,
            "itt",
            self._row_is_i64_text_text,
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_typed_iter(
            sql,
            expected_count,
            normalized_first,
            iterator,
            "itfi",
            lambda params: self._row_matches_signature(params, "itfi"),
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_typed_iter(
            sql,
            expected_count,
            normalized_first,
            iterator,
            "iitf",
            self._row_is_i64_i64_text_f64,
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_typed_iter(
            sql,
            expected_count,
            normalized_first,
            iterator,
            "iiif",
            lambda params: self._row_matches_signature(params, "iiif"),
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_typed_iter(
            sql,
            expected_count,
            normalized_first,
            iterator,
            "iiftt",
            lambda params: self._row_matches_signature(params, "iiftt"),
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_i64_text_f64(
            sql, expected_count, normalized_first, iterator
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        fast_rowcount = self._executemany_mixed_typed_iter(
            sql, expected_count, normalized_first, iterator
        )
        if fast_rowcount is not None:
            self._col_count = 0
            self.description = None
            self._store_cached_non_query_metadata(sql)
            self._query_active = False
            self._has_buffered_row = False
            self.rowcount = fast_rowcount
            return self

        step_out = ctypes.c_uint8()
        step_stmt = self._lib.ddb_stmt_step
        byref = ctypes.byref
        bind_param = self._bind_param
        bind_null = self._lib.ddb_stmt_bind_null
        bind_bool = self._lib.ddb_stmt_bind_bool
        bind_int64 = self._lib.ddb_stmt_bind_int64
        bind_float64 = self._lib.ddb_stmt_bind_float64
        bind_text = self._lib.ddb_stmt_bind_text
        fetch_stmt_affected_rows = self._lib.ddb_stmt_affected_rows
        err_ok = ERR_OK
        affected = ctypes.c_uint64()
        affected_byref = byref(affected)

        def bind_row_fast(params):
            for i, param in enumerate(params, start=1):
                ptype = type(param)
                if param is None:
                    code = bind_null(self._stmt, i)
                elif ptype is bool:
                    code = bind_bool(self._stmt, i, 1 if param else 0)
                elif ptype is int:
                    code = bind_int64(self._stmt, i, param)
                elif ptype is float:
                    code = bind_float64(self._stmt, i, param)
                elif ptype is str:
                    raw = param.encode("utf-8")
                    code = bind_text(self._stmt, i, raw, len(raw))
                else:
                    bind_param(i, param, sql, params)
                    continue

                if code != err_ok:
                    _raise_error(code, sql=sql, params=params)

        def fetch_affected_rows(params):
            code = fetch_stmt_affected_rows(self._stmt, affected_byref)
            if code != err_ok:
                _raise_error(code, sql=sql, params=params)
            return int(affected.value)

        total_affected = 0
        bind_row_fast(normalized_first)
        code = step_stmt(self._stmt, byref(step_out))
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=normalized_first)
        total_affected += fetch_affected_rows(normalized_first)
        self._bound_param_count = expected_count

        if "?" in operation:
            for params in iterator:
                try:
                    param_len = len(params)
                except TypeError:
                    raise ProgrammingError(
                        "Incorrect number of parameters: "
                        f"expected {expected_count}, got unknown"
                    )
                if param_len != expected_count:
                    raise ProgrammingError(
                        f"Incorrect number of parameters: expected {expected_count}, got {param_len}"
                    )
                code = self._lib.ddb_stmt_reset(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                bind_row_fast(params)
                code = step_stmt(self._stmt, byref(step_out))
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                total_affected += fetch_affected_rows(params)
        else:
            for params in iterator:
                if isinstance(params, Mapping):
                    raise ProgrammingError(
                        "Mixed parameter styles are not supported in executemany"
                    )
                try:
                    param_len = len(params)
                except TypeError:
                    raise ProgrammingError(
                        "Incorrect number of parameters: "
                        f"expected {expected_count}, got unknown"
                    )
                if param_len != expected_count:
                    raise ProgrammingError(
                        f"Incorrect number of parameters: expected {expected_count}, got {param_len}"
                    )
                code = self._lib.ddb_stmt_reset(self._stmt)
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                bind_row_fast(params)
                code = step_stmt(self._stmt, byref(step_out))
                if code != ERR_OK:
                    _raise_error(code, sql=sql, params=params)
                total_affected += fetch_affected_rows(params)

        count = ctypes.c_size_t()
        code = self._lib.ddb_stmt_column_count(self._stmt, ctypes.byref(count))
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=None)
        self._col_count = int(count.value)

        if self._col_count > 0:
            self._load_description()
            self._store_cached_metadata(sql, self._col_count, self.description)
            self._query_active = True
            self._has_buffered_row = True
            self.rowcount = -1
            return self

        self.description = None
        self._store_cached_non_query_metadata(sql)
        self._query_active = False
        self._has_buffered_row = False
        self.rowcount = total_affected
        return self

    def _decode_current_row(self):
        if self._use_row_view:
            return self._decode_current_row_view()

        row = []
        value = DdbValue()
        code = self._lib.ddb_value_init(ctypes.byref(value))
        if code != ERR_OK:
            _raise_error(code, sql=self._last_sql, params=None)
        needs_dispose = False
        string_at = ctypes.string_at
        append_row = row.append
        ddb_stmt_value_copy = self._lib.ddb_stmt_value_copy
        ddb_value_dispose = self._lib.ddb_value_dispose
        byref = ctypes.byref
        text_tag = DDB_VALUE_TEXT
        binary_tags = _BINARY_BYTES_TAGS
        try:
            for column_index in range(self._col_count):
                if needs_dispose:
                    dispose = ddb_value_dispose(byref(value))
                    if dispose != ERR_OK:
                        _raise_error(dispose, sql=self._last_sql, params=None)
                    needs_dispose = False

                code = ddb_stmt_value_copy(self._stmt, column_index, byref(value))
                if code != ERR_OK:
                    _raise_error(code, sql=self._last_sql, params=None)

                tag = int(value.tag)
                if tag == DDB_VALUE_NULL:
                    append_row(None)
                elif tag == DDB_VALUE_INT64:
                    append_row(int(value.int64_value))
                elif tag == DDB_VALUE_FLOAT64:
                    append_row(float(value.float64_value))
                elif tag == DDB_VALUE_BOOL:
                    append_row(bool(value.bool_value))
                elif tag == text_tag:
                    if not value.data or value.len == 0:
                        append_row("")
                    else:
                        append_row(string_at(value.data, value.len).decode("utf-8"))
                    needs_dispose = True
                elif tag in binary_tags:
                    if not value.data or value.len == 0:
                        append_row(b"")
                    else:
                        append_row(bytes(string_at(value.data, value.len)))
                    needs_dispose = True
                else:
                    append_row(_decode_ffi_value(self._lib, value))
                    needs_dispose = False
        finally:
            if needs_dispose:
                dispose = ddb_value_dispose(byref(value))
                if dispose != ERR_OK:
                    _raise_error(dispose, sql=self._last_sql, params=None)
        return tuple(row)

    def _decode_current_row_view(self):
        values_ptr = ctypes.POINTER(DdbValueView)()
        out_count = ctypes.c_size_t()
        code = self._lib.ddb_stmt_row_view(
            self._stmt, ctypes.byref(values_ptr), ctypes.byref(out_count)
        )
        if code != ERR_OK:
            _raise_error(code, sql=self._last_sql, params=None)

        count = int(out_count.value)
        return self._decode_row_view_values(values_ptr, count)

    def _decode_row_view_values(self, values_ptr, count):
        if count == 0:
            return ()

        generic = self._native_decode_row_generic
        if (
            generic is not None
            and self._last_sql not in self._native_decode_generic_unsupported_sql
        ):
            try:
                return generic(ctypes.addressof(values_ptr.contents), count)
            except ValueError:
                self._native_decode_generic_unsupported_sql.add(self._last_sql)

        string_at = ctypes.string_at

        if count == 3:
            v0 = values_ptr[0]
            v1 = values_ptr[1]
            v2 = values_ptr[2]
            t0 = int(v0.tag)
            t1 = int(v1.tag)
            t2 = int(v2.tag)
            if (
                t0 == DDB_VALUE_INT64
                and t1 == DDB_VALUE_TEXT
                and t2 == DDB_VALUE_FLOAT64
            ):
                if self._decode_row_i64_text_f64_native is not None:
                    try:
                        return self._decode_row_i64_text_f64_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                if not v1.data or v1.len == 0:
                    text_value = ""
                else:
                    text_value = string_at(v1.data, v1.len).decode("utf-8")
                return (v0.int64_value, text_value, v2.float64_value)
            if t0 == DDB_VALUE_INT64 and t1 == DDB_VALUE_TEXT and t2 == DDB_VALUE_TEXT:
                if self._decode_row_i64_text_text_native is not None:
                    try:
                        return self._decode_row_i64_text_text_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                if not v1.data or v1.len == 0:
                    text1 = ""
                else:
                    text1 = string_at(v1.data, v1.len).decode("utf-8")
                if not v2.data or v2.len == 0:
                    text2 = ""
                else:
                    text2 = string_at(v2.data, v2.len).decode("utf-8")
                return (v0.int64_value, text1, text2)
            if (
                t0 == DDB_VALUE_INT64
                and t1 == DDB_VALUE_FLOAT64
                and t2 == DDB_VALUE_TEXT
            ):
                if self._decode_row_i64_f64_text_native is not None:
                    try:
                        return self._decode_row_i64_f64_text_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                if not v2.data or v2.len == 0:
                    text2 = ""
                else:
                    text2 = string_at(v2.data, v2.len).decode("utf-8")
                return (v0.int64_value, v1.float64_value, text2)
            if (
                t0 == DDB_VALUE_TEXT
                and t1 == DDB_VALUE_INT64
                and t2 == DDB_VALUE_FLOAT64
            ):
                if self._decode_row_text_i64_f64_native is not None:
                    try:
                        return self._decode_row_text_i64_f64_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                if not v0.data or v0.len == 0:
                    text0 = ""
                else:
                    text0 = string_at(v0.data, v0.len).decode("utf-8")
                return (text0, v1.int64_value, v2.float64_value)
        if count == 2:
            v0 = values_ptr[0]
            v1 = values_ptr[1]
            t0 = int(v0.tag)
            t1 = int(v1.tag)
            if t0 == DDB_VALUE_INT64 and t1 == DDB_VALUE_TEXT:
                if self._decode_row_i64_text_native is not None:
                    try:
                        return self._decode_row_i64_text_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                if not v1.data or v1.len == 0:
                    text_value = ""
                else:
                    text_value = string_at(v1.data, v1.len).decode("utf-8")
                return (v0.int64_value, text_value)
            if t0 == DDB_VALUE_INT64 and t1 == DDB_VALUE_FLOAT64:
                if self._decode_row_i64_f64_native is not None:
                    try:
                        return self._decode_row_i64_f64_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                return (v0.int64_value, v1.float64_value)

        if count == 1:
            v0 = values_ptr[0]
            tag = int(v0.tag)
            if tag == DDB_VALUE_INT64:
                if self._decode_row_i64_native is not None:
                    try:
                        return self._decode_row_i64_native(
                            ctypes.addressof(values_ptr.contents)
                        )
                    except Exception:
                        pass
                return (v0.int64_value,)
            if tag == DDB_VALUE_FLOAT64:
                return (v0.float64_value,)
            if tag == DDB_VALUE_NULL:
                return (None,)

        if count == 6:
            v0 = values_ptr[0]
            v1 = values_ptr[1]
            v2 = values_ptr[2]
            v3 = values_ptr[3]
            v4 = values_ptr[4]
            v5 = values_ptr[5]
            if (
                int(v0.tag) == DDB_VALUE_INT64
                and int(v1.tag) == DDB_VALUE_TEXT
                and int(v2.tag) == DDB_VALUE_TEXT
                and int(v3.tag) == DDB_VALUE_TEXT
                and int(v4.tag) == DDB_VALUE_TEXT
                and int(v5.tag) == DDB_VALUE_INT64
                and self._decode_row_i64_text_text_text_text_i64_native is not None
            ):
                try:
                    return self._decode_row_i64_text_text_text_text_i64_native(
                        ctypes.addressof(values_ptr.contents)
                    )
                except Exception:
                    pass

        row = []
        append_row = row.append

        for index in range(count):
            value = values_ptr[index]
            tag = int(value.tag)
            if tag == DDB_VALUE_NULL:
                append_row(None)
            elif tag == DDB_VALUE_INT64:
                append_row(value.int64_value)
            elif tag == DDB_VALUE_FLOAT64:
                append_row(value.float64_value)
            elif tag == DDB_VALUE_BOOL:
                append_row(value.bool_value != 0)
            elif tag == DDB_VALUE_TEXT:
                if not value.data or value.len == 0:
                    append_row("")
                else:
                    append_row(string_at(value.data, value.len).decode("utf-8"))
            elif tag in _BINARY_BYTES_TAGS:
                if not value.data or value.len == 0:
                    append_row(b"")
                else:
                    append_row(bytes(string_at(value.data, value.len)))
            elif tag == DDB_VALUE_DECIMAL:
                append_row(
                    decimal.Decimal(int(value.decimal_scaled))
                    / (decimal.Decimal(10) ** int(value.decimal_scale))
                )
            elif tag == DDB_VALUE_UUID:
                append_row(bytes(value.uuid_bytes))
            elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                append_row(
                    _UNIX_EPOCH_UTC
                    + datetime.timedelta(microseconds=int(value.timestamp_micros))
                )
            else:
                append_row(_decode_ffi_value(self._lib, value))
        return tuple(row)

    def _decode_row_view_matrix(self, values_ptr, row_count, col_count):
        if row_count == 0:
            return []
        if col_count == 0:
            return [()] * row_count

        generic = self._native_decode_matrix_generic
        if (
            generic is not None
            and self._last_sql not in self._native_decode_generic_unsupported_sql
        ):
            try:
                return generic(
                    ctypes.addressof(values_ptr.contents), row_count, col_count
                )
            except ValueError:
                self._native_decode_generic_unsupported_sql.add(self._last_sql)

        rows = []
        append_rows = rows.append
        string_at = ctypes.string_at

        if col_count == 2:
            sql = self._last_sql
            first_t0 = int(values_ptr[0].tag)
            first_t1 = int(values_ptr[1].tag)
            if first_t0 == DDB_VALUE_INT64 and first_t1 == DDB_VALUE_TEXT:
                native_supported = self._decode_matrix_i64_text_sql_support.get(sql, True)
                if self._decode_matrix_i64_text_native is not None and native_supported:
                    try:
                        return self._decode_matrix_i64_text_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_i64_text_sql_support[sql] = False
            if first_t0 == DDB_VALUE_INT64 and first_t1 == DDB_VALUE_FLOAT64:
                native_supported = self._decode_matrix_i64_f64_sql_support.get(sql, True)
                if self._decode_matrix_i64_f64_native is not None and native_supported:
                    try:
                        return self._decode_matrix_i64_f64_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_i64_f64_sql_support[sql] = False
            for row_index in range(row_count):
                base = row_index * 2
                v0 = values_ptr[base]
                v1 = values_ptr[base + 1]
                if int(v0.tag) == DDB_VALUE_INT64 and int(v1.tag) == DDB_VALUE_TEXT:
                    if not v1.data or v1.len == 0:
                        text_value = ""
                    else:
                        text_value = string_at(v1.data, v1.len).decode("utf-8")
                    append_rows((v0.int64_value, text_value))
                    continue
                if int(v0.tag) == DDB_VALUE_INT64 and int(v1.tag) == DDB_VALUE_FLOAT64:
                    append_rows((v0.int64_value, v1.float64_value))
                    continue

                row = []
                append_row = row.append
                for col_index in range(2):
                    value = values_ptr[base + col_index]
                    tag = int(value.tag)
                    if tag == DDB_VALUE_NULL:
                        append_row(None)
                    elif tag == DDB_VALUE_INT64:
                        append_row(value.int64_value)
                    elif tag == DDB_VALUE_FLOAT64:
                        append_row(value.float64_value)
                    elif tag == DDB_VALUE_BOOL:
                        append_row(value.bool_value != 0)
                    elif tag == DDB_VALUE_TEXT:
                        if not value.data or value.len == 0:
                            append_row("")
                        else:
                            append_row(string_at(value.data, value.len).decode("utf-8"))
                    elif tag in _BINARY_BYTES_TAGS:
                        if not value.data or value.len == 0:
                            append_row(b"")
                        else:
                            append_row(bytes(string_at(value.data, value.len)))
                    elif tag == DDB_VALUE_DECIMAL:
                        append_row(
                            decimal.Decimal(int(value.decimal_scaled))
                            / (decimal.Decimal(10) ** int(value.decimal_scale))
                        )
                    elif tag == DDB_VALUE_UUID:
                        append_row(bytes(value.uuid_bytes))
                    elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                        append_row(
                            _UNIX_EPOCH_UTC
                            + datetime.timedelta(
                                microseconds=int(value.timestamp_micros)
                            )
                        )
                    else:
                        append_row(_decode_ffi_value(self._lib, value))
                append_rows(tuple(row))
            return rows

        if col_count == 3:
            sql = self._last_sql
            first_t0 = int(values_ptr[0].tag)
            first_t1 = int(values_ptr[1].tag)
            first_t2 = int(values_ptr[2].tag)
            if (
                first_t0 == DDB_VALUE_INT64
                and first_t1 == DDB_VALUE_TEXT
                and first_t2 == DDB_VALUE_FLOAT64
            ):
                native_supported = self._decode_matrix_i64_text_f64_sql_support.get(
                    sql, True
                )
                if (
                    self._decode_matrix_i64_text_f64_native is not None
                    and native_supported
                ):
                    try:
                        return self._decode_matrix_i64_text_f64_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_i64_text_f64_sql_support[sql] = False
            if (
                first_t0 == DDB_VALUE_INT64
                and first_t1 == DDB_VALUE_TEXT
                and first_t2 == DDB_VALUE_TEXT
            ):
                native_supported = self._decode_matrix_i64_text_text_sql_support.get(
                    sql, True
                )
                if (
                    self._decode_matrix_i64_text_text_native is not None
                    and native_supported
                ):
                    try:
                        return self._decode_matrix_i64_text_text_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_i64_text_text_sql_support[sql] = False
                for row_index in range(row_count):
                    base = row_index * 3
                    v0 = values_ptr[base]
                    v1 = values_ptr[base + 1]
                    v2 = values_ptr[base + 2]
                    if (
                        int(v0.tag) == DDB_VALUE_INT64
                        and int(v1.tag) == DDB_VALUE_TEXT
                        and int(v2.tag) == DDB_VALUE_TEXT
                    ):
                        if not v1.data or v1.len == 0:
                            text1 = ""
                        else:
                            text1 = string_at(v1.data, v1.len).decode("utf-8")
                        if not v2.data or v2.len == 0:
                            text2 = ""
                        else:
                            text2 = string_at(v2.data, v2.len).decode("utf-8")
                        append_rows((v0.int64_value, text1, text2))
                        continue
                    row = []
                    append_row = row.append
                    for col_index in range(3):
                        value = values_ptr[base + col_index]
                        tag = int(value.tag)
                        if tag == DDB_VALUE_NULL:
                            append_row(None)
                        elif tag == DDB_VALUE_INT64:
                            append_row(value.int64_value)
                        elif tag == DDB_VALUE_FLOAT64:
                            append_row(value.float64_value)
                        elif tag == DDB_VALUE_BOOL:
                            append_row(value.bool_value != 0)
                        elif tag == DDB_VALUE_TEXT:
                            if not value.data or value.len == 0:
                                append_row("")
                            else:
                                append_row(
                                    string_at(value.data, value.len).decode("utf-8")
                                )
                        elif tag in _BINARY_BYTES_TAGS:
                            if not value.data or value.len == 0:
                                append_row(b"")
                            else:
                                append_row(bytes(string_at(value.data, value.len)))
                        elif tag == DDB_VALUE_DECIMAL:
                            append_row(
                                decimal.Decimal(int(value.decimal_scaled))
                                / (decimal.Decimal(10) ** int(value.decimal_scale))
                            )
                        elif tag == DDB_VALUE_UUID:
                            append_row(bytes(value.uuid_bytes))
                        elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                            append_row(
                                _UNIX_EPOCH_UTC
                                + datetime.timedelta(
                                    microseconds=int(value.timestamp_micros)
                                )
                            )
                        else:
                            append_row(_decode_ffi_value(self._lib, value))
                    append_rows(tuple(row))
                return rows
            if (
                first_t0 == DDB_VALUE_INT64
                and first_t1 == DDB_VALUE_FLOAT64
                and first_t2 == DDB_VALUE_TEXT
            ):
                native_supported = self._decode_matrix_i64_f64_text_sql_support.get(
                    sql, True
                )
                if (
                    self._decode_matrix_i64_f64_text_native is not None
                    and native_supported
                ):
                    try:
                        return self._decode_matrix_i64_f64_text_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_i64_f64_text_sql_support[sql] = False
                for row_index in range(row_count):
                    base = row_index * 3
                    v0 = values_ptr[base]
                    v1 = values_ptr[base + 1]
                    v2 = values_ptr[base + 2]
                    if (
                        int(v0.tag) == DDB_VALUE_INT64
                        and int(v1.tag) == DDB_VALUE_FLOAT64
                        and int(v2.tag) == DDB_VALUE_TEXT
                    ):
                        if not v2.data or v2.len == 0:
                            text2 = ""
                        else:
                            text2 = string_at(v2.data, v2.len).decode("utf-8")
                        append_rows((v0.int64_value, v1.float64_value, text2))
                        continue
                    row = []
                    append_row = row.append
                    for col_index in range(3):
                        value = values_ptr[base + col_index]
                        tag = int(value.tag)
                        if tag == DDB_VALUE_NULL:
                            append_row(None)
                        elif tag == DDB_VALUE_INT64:
                            append_row(value.int64_value)
                        elif tag == DDB_VALUE_FLOAT64:
                            append_row(value.float64_value)
                        elif tag == DDB_VALUE_BOOL:
                            append_row(value.bool_value != 0)
                        elif tag == DDB_VALUE_TEXT:
                            if not value.data or value.len == 0:
                                append_row("")
                            else:
                                append_row(
                                    string_at(value.data, value.len).decode("utf-8")
                                )
                        elif tag in _BINARY_BYTES_TAGS:
                            if not value.data or value.len == 0:
                                append_row(b"")
                            else:
                                append_row(bytes(string_at(value.data, value.len)))
                        elif tag == DDB_VALUE_DECIMAL:
                            append_row(
                                decimal.Decimal(int(value.decimal_scaled))
                                / (decimal.Decimal(10) ** int(value.decimal_scale))
                            )
                        elif tag == DDB_VALUE_UUID:
                            append_row(bytes(value.uuid_bytes))
                        elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                            append_row(
                                _UNIX_EPOCH_UTC
                                + datetime.timedelta(
                                    microseconds=int(value.timestamp_micros)
                                )
                            )
                        else:
                            append_row(_decode_ffi_value(self._lib, value))
                    append_rows(tuple(row))
                return rows
            if (
                first_t0 == DDB_VALUE_TEXT
                and first_t1 == DDB_VALUE_INT64
                and first_t2 == DDB_VALUE_FLOAT64
            ):
                native_supported = self._decode_matrix_text_i64_f64_sql_support.get(
                    sql, True
                )
                if (
                    self._decode_matrix_text_i64_f64_native is not None
                    and native_supported
                ):
                    try:
                        return self._decode_matrix_text_i64_f64_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_text_i64_f64_sql_support[sql] = False
                for row_index in range(row_count):
                    base = row_index * 3
                    v0 = values_ptr[base]
                    v1 = values_ptr[base + 1]
                    v2 = values_ptr[base + 2]
                    if (
                        int(v0.tag) == DDB_VALUE_TEXT
                        and int(v1.tag) == DDB_VALUE_INT64
                        and int(v2.tag) == DDB_VALUE_FLOAT64
                    ):
                        if not v0.data or v0.len == 0:
                            text0 = ""
                        else:
                            text0 = string_at(v0.data, v0.len).decode("utf-8")
                        append_rows((text0, v1.int64_value, v2.float64_value))
                        continue
                    row = []
                    append_row = row.append
                    for col_index in range(3):
                        value = values_ptr[base + col_index]
                        tag = int(value.tag)
                        if tag == DDB_VALUE_NULL:
                            append_row(None)
                        elif tag == DDB_VALUE_INT64:
                            append_row(value.int64_value)
                        elif tag == DDB_VALUE_FLOAT64:
                            append_row(value.float64_value)
                        elif tag == DDB_VALUE_BOOL:
                            append_row(value.bool_value != 0)
                        elif tag == DDB_VALUE_TEXT:
                            if not value.data or value.len == 0:
                                append_row("")
                            else:
                                append_row(
                                    string_at(value.data, value.len).decode("utf-8")
                                )
                        elif tag in _BINARY_BYTES_TAGS:
                            if not value.data or value.len == 0:
                                append_row(b"")
                            else:
                                append_row(bytes(string_at(value.data, value.len)))
                        elif tag == DDB_VALUE_DECIMAL:
                            append_row(
                                decimal.Decimal(int(value.decimal_scaled))
                                / (decimal.Decimal(10) ** int(value.decimal_scale))
                            )
                        elif tag == DDB_VALUE_UUID:
                            append_row(bytes(value.uuid_bytes))
                        elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                            append_row(
                                _UNIX_EPOCH_UTC
                                + datetime.timedelta(
                                    microseconds=int(value.timestamp_micros)
                                )
                            )
                        else:
                            append_row(_decode_ffi_value(self._lib, value))
                    append_rows(tuple(row))
                return rows
            for row_index in range(row_count):
                base = row_index * 3
                v0 = values_ptr[base]
                v1 = values_ptr[base + 1]
                v2 = values_ptr[base + 2]
                if (
                    int(v0.tag) == DDB_VALUE_INT64
                    and int(v1.tag) == DDB_VALUE_TEXT
                    and int(v2.tag) == DDB_VALUE_FLOAT64
                ):
                    if not v1.data or v1.len == 0:
                        text_value = ""
                    else:
                        text_value = string_at(v1.data, v1.len).decode("utf-8")
                    append_rows((v0.int64_value, text_value, v2.float64_value))
                    continue

                row = []
                append_row = row.append
                for col_index in range(3):
                    value = values_ptr[base + col_index]
                    tag = int(value.tag)
                    if tag == DDB_VALUE_NULL:
                        append_row(None)
                    elif tag == DDB_VALUE_INT64:
                        append_row(value.int64_value)
                    elif tag == DDB_VALUE_FLOAT64:
                        append_row(value.float64_value)
                    elif tag == DDB_VALUE_BOOL:
                        append_row(value.bool_value != 0)
                    elif tag == DDB_VALUE_TEXT:
                        if not value.data or value.len == 0:
                            append_row("")
                        else:
                            append_row(string_at(value.data, value.len).decode("utf-8"))
                    elif tag in _BINARY_BYTES_TAGS:
                        if not value.data or value.len == 0:
                            append_row(b"")
                        else:
                            append_row(bytes(string_at(value.data, value.len)))
                    elif tag == DDB_VALUE_DECIMAL:
                        append_row(
                            decimal.Decimal(int(value.decimal_scaled))
                            / (decimal.Decimal(10) ** int(value.decimal_scale))
                        )
                    elif tag == DDB_VALUE_UUID:
                        append_row(bytes(value.uuid_bytes))
                    elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                        append_row(
                            _UNIX_EPOCH_UTC
                            + datetime.timedelta(
                                microseconds=int(value.timestamp_micros)
                            )
                        )
                    else:
                        append_row(_decode_ffi_value(self._lib, value))
                append_rows(tuple(row))
            return rows

        if col_count == 4:
            sql = self._last_sql
            if (
                int(values_ptr[0].tag) == DDB_VALUE_INT64
                and int(values_ptr[1].tag) == DDB_VALUE_TEXT
                and int(values_ptr[2].tag) == DDB_VALUE_FLOAT64
                and int(values_ptr[3].tag) == DDB_VALUE_DATE
            ):
                native_supported = (
                    self._decode_matrix_i64_text_f64_date_sql_support.get(sql, True)
                )
                if (
                    self._decode_matrix_i64_text_f64_date_native is not None
                    and native_supported
                ):
                    try:
                        return self._decode_matrix_i64_text_f64_date_native(
                            ctypes.addressof(values_ptr.contents), row_count
                        )
                    except Exception:
                        self._decode_matrix_i64_text_f64_date_sql_support[sql] = False

        if col_count == 1:
            sql = self._last_sql
            native_supported = self._decode_matrix_i64_sql_support.get(sql, True)
            if (
                self._decode_matrix_i64_native is not None
                and native_supported
                and int(values_ptr[0].tag) == DDB_VALUE_INT64
            ):
                try:
                    return self._decode_matrix_i64_native(
                        ctypes.addressof(values_ptr.contents), row_count
                    )
                except Exception:
                    self._decode_matrix_i64_sql_support[sql] = False
            for row_index in range(row_count):
                value = values_ptr[row_index]
                tag = int(value.tag)
                if tag == DDB_VALUE_INT64:
                    append_rows((value.int64_value,))
                elif tag == DDB_VALUE_FLOAT64:
                    append_rows((value.float64_value,))
                elif tag == DDB_VALUE_NULL:
                    append_rows((None,))
                elif tag == DDB_VALUE_TEXT:
                    if not value.data or value.len == 0:
                        append_rows(("",))
                    else:
                        append_rows((string_at(value.data, value.len).decode("utf-8"),))
                elif tag in _BINARY_BYTES_TAGS:
                    if not value.data or value.len == 0:
                        append_rows((b"",))
                    else:
                        append_rows((bytes(string_at(value.data, value.len)),))
                elif tag == DDB_VALUE_BOOL:
                    append_rows((value.bool_value != 0,))
                elif tag == DDB_VALUE_DECIMAL:
                    append_rows(
                        (
                            decimal.Decimal(int(value.decimal_scaled))
                            / (decimal.Decimal(10) ** int(value.decimal_scale)),
                        )
                    )
                elif tag == DDB_VALUE_UUID:
                    append_rows((bytes(value.uuid_bytes),))
                elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                    append_rows(
                        (
                            _UNIX_EPOCH_UTC
                            + datetime.timedelta(
                                microseconds=int(value.timestamp_micros)
                            ),
                        )
                    )
                else:
                    append_rows((_decode_ffi_value(self._lib, value),))
            return rows

        if col_count == 6:
            sql = self._last_sql
            native_supported = (
                self._decode_matrix_i64_text_text_text_text_i64_sql_support.get(
                    sql, True
                )
            )
            if (
                self._decode_matrix_i64_text_text_text_text_i64_native is not None
                and native_supported
                and int(values_ptr[0].tag) == DDB_VALUE_INT64
                and int(values_ptr[1].tag) == DDB_VALUE_TEXT
                and int(values_ptr[2].tag) == DDB_VALUE_TEXT
                and int(values_ptr[3].tag) == DDB_VALUE_TEXT
                and int(values_ptr[4].tag) == DDB_VALUE_TEXT
                and int(values_ptr[5].tag) == DDB_VALUE_INT64
            ):
                try:
                    return self._decode_matrix_i64_text_text_text_text_i64_native(
                        ctypes.addressof(values_ptr.contents), row_count
                    )
                except Exception:
                    self._decode_matrix_i64_text_text_text_text_i64_sql_support[sql] = (
                        False
                    )

            native_supported = (
                self._decode_matrix_i64_f64_text_text_i64_f64_sql_support.get(sql, True)
            )
            if (
                self._decode_matrix_i64_f64_text_text_i64_f64_native is not None
                and native_supported
                and int(values_ptr[0].tag) == DDB_VALUE_INT64
                and int(values_ptr[1].tag) == DDB_VALUE_FLOAT64
                and int(values_ptr[2].tag) == DDB_VALUE_TEXT
                and int(values_ptr[3].tag) == DDB_VALUE_TEXT
                and int(values_ptr[4].tag) == DDB_VALUE_INT64
                and int(values_ptr[5].tag) == DDB_VALUE_FLOAT64
            ):
                try:
                    return self._decode_matrix_i64_f64_text_text_i64_f64_native(
                        ctypes.addressof(values_ptr.contents), row_count
                    )
                except Exception:
                    self._decode_matrix_i64_f64_text_text_i64_f64_sql_support[sql] = (
                        False
                    )

        if col_count == 5:
            sql = self._last_sql
            native_supported = self._decode_matrix_i64_text_f64_i64_i64_sql_support.get(
                sql, True
            )
            if (
                self._decode_matrix_i64_text_f64_i64_i64_native is not None
                and native_supported
                and int(values_ptr[0].tag) == DDB_VALUE_INT64
                and int(values_ptr[1].tag) == DDB_VALUE_TEXT
                and int(values_ptr[2].tag) == DDB_VALUE_FLOAT64
                and int(values_ptr[3].tag) == DDB_VALUE_INT64
                and int(values_ptr[4].tag) == DDB_VALUE_INT64
            ):
                try:
                    return self._decode_matrix_i64_text_f64_i64_i64_native(
                        ctypes.addressof(values_ptr.contents), row_count
                    )
                except Exception:
                    self._decode_matrix_i64_text_f64_i64_i64_sql_support[sql] = False

        for row_index in range(row_count):
            base = row_index * col_count
            row = []
            append_row = row.append
            for col_index in range(col_count):
                value = values_ptr[base + col_index]
                tag = int(value.tag)
                if tag == DDB_VALUE_NULL:
                    append_row(None)
                elif tag == DDB_VALUE_INT64:
                    append_row(value.int64_value)
                elif tag == DDB_VALUE_FLOAT64:
                    append_row(value.float64_value)
                elif tag == DDB_VALUE_BOOL:
                    append_row(value.bool_value != 0)
                elif tag == DDB_VALUE_TEXT:
                    if not value.data or value.len == 0:
                        append_row("")
                    else:
                        append_row(string_at(value.data, value.len).decode("utf-8"))
                elif tag in _BINARY_BYTES_TAGS:
                    if not value.data or value.len == 0:
                        append_row(b"")
                    else:
                        append_row(bytes(string_at(value.data, value.len)))
                elif tag == DDB_VALUE_DECIMAL:
                    append_row(
                        decimal.Decimal(int(value.decimal_scaled))
                        / (decimal.Decimal(10) ** int(value.decimal_scale))
                    )
                elif tag == DDB_VALUE_UUID:
                    append_row(bytes(value.uuid_bytes))
                elif tag == DDB_VALUE_TIMESTAMP_MICROS:
                    append_row(
                        _UNIX_EPOCH_UTC
                        + datetime.timedelta(microseconds=int(value.timestamp_micros))
                    )
                else:
                    append_row(_decode_ffi_value(self._lib, value))
            append_rows(tuple(row))
        return rows

    def fetchone(self):
        self._ensure_open()
        if not self._stmt:
            raise ProgrammingError("No statement")
        if not self._query_active:
            return None

        if self._prefetched_rows is not None:
            if not self._prefetched_rows:
                self._prefetched_rows = None
                return None
            row = self._prefetched_rows.pop(0)
            if not self._prefetched_rows:
                self._prefetched_rows = None
            return row

        if self._has_buffered_row:
            self._has_buffered_row = False
            if self._buffered_row is not None:
                row = self._buffered_row
                self._buffered_row = None
                return row
            return self._decode_current_row()

        if (
            self._native_fetch_one_generic is not None
            and self._stmt is not None
            and self._last_sql not in self._native_decode_generic_unsupported_sql
        ):
            try:
                return self._native_fetch_one_generic(self._stmt.value, self)
            except ValueError:
                self._native_decode_generic_unsupported_sql.add(self._last_sql)
                return self._decode_current_row()

        if self._use_step_row_view:
            values_ptr = ctypes.POINTER(DdbValueView)()
            out_count = ctypes.c_size_t()
            has_row = ctypes.c_uint8()
            code = self._lib.ddb_stmt_step_row_view(
                self._stmt,
                ctypes.byref(values_ptr),
                ctypes.byref(out_count),
                ctypes.byref(has_row),
            )
            if code != ERR_OK:
                _raise_error(code, sql=self._last_sql, params=None)
            if not has_row.value:
                return None
            return self._decode_row_view_values(values_ptr, int(out_count.value))

        has_row = ctypes.c_uint8()
        code = self._lib.ddb_stmt_step(self._stmt, ctypes.byref(has_row))
        if code != ERR_OK:
            _raise_error(code, sql=self._last_sql, params=None)
        if not has_row.value:
            return None
        return self._decode_current_row()

    def fetchmany(self, size=None):
        if size is None:
            size = self.arraysize
        if size <= 0:
            return []
        return self._fetch_rows(limit=size)

    def fetchall(self):
        if self._query_active:
            rows = self._prefetched_rows
            if rows is not None:
                self._prefetched_rows = None
                return rows
        chunk_size = self._fetchall_chunk_rows
        if chunk_size <= 0:
            rows = self._fetch_rows(limit=None)
            self._maybe_install_zero_param_fast_repeat(len(rows))
            return rows

        rows = []
        while True:
            batch = self._fetch_rows(limit=chunk_size)
            if not batch:
                break
            rows.extend(batch)
            if len(batch) < chunk_size:
                break
        self._maybe_install_zero_param_fast_repeat(len(rows))
        return rows

    def _fetch_rows(self, limit):
        self._ensure_open()
        if not self._stmt:
            raise ProgrammingError("No statement")
        if not self._query_active:
            return []

        if self._prefetched_rows is not None:
            if limit is None:
                rows = self._prefetched_rows
                self._prefetched_rows = None
                return rows
            rows = self._prefetched_rows[:limit]
            self._prefetched_rows = self._prefetched_rows[limit:]
            if not self._prefetched_rows:
                self._prefetched_rows = None
            return rows

        if self._use_fetch_row_views:
            rows = []
            include_current_row = 0
            if self._has_buffered_row:
                if self._buffered_row is not None:
                    rows.append(self._buffered_row)
                    self._buffered_row = None
                    self._has_buffered_row = False
                    if limit is not None and len(rows) >= limit:
                        return rows
                else:
                    include_current_row = 1

            remaining_limit = None if limit is None else limit - len(rows)
            if remaining_limit == 0:
                return rows

            sql = self._last_sql
            native_supported = self._native_fetch_rows_i64_text_f64_sql_support.get(
                sql, True
            )
            if (
                self._native_fetch_rows_i64_text_f64 is not None
                and self._stmt is not None
                and self._col_count == 3
                and native_supported
            ):
                try:
                    batch_rows = self._native_fetch_rows_i64_text_f64(
                        self._stmt.value,
                        include_current_row,
                        0 if remaining_limit is None else int(remaining_limit),
                    )
                    self._has_buffered_row = False
                    self._buffered_row = None
                    self._native_fetch_rows_i64_text_f64_sql_support[sql] = True
                    if rows:
                        rows.extend(batch_rows)
                        return rows
                    return batch_rows
                except Exception:
                    self._native_fetch_rows_i64_text_f64_sql_support[sql] = False

            values_ptr = ctypes.POINTER(DdbValueView)()
            out_rows = ctypes.c_size_t()
            out_columns = ctypes.c_size_t()
            code = self._lib.ddb_stmt_fetch_row_views(
                self._stmt,
                include_current_row,
                0 if remaining_limit is None else int(remaining_limit),
                ctypes.byref(values_ptr),
                ctypes.byref(out_rows),
                ctypes.byref(out_columns),
            )
            if code != ERR_OK:
                _raise_error(code, sql=self._last_sql, params=None)
            self._has_buffered_row = False
            self._buffered_row = None
            batch_rows = self._decode_row_view_matrix(
                values_ptr, int(out_rows.value), int(out_columns.value)
            )
            if rows:
                rows.extend(batch_rows)
                return rows
            return batch_rows

        rows = []
        append_row = rows.append
        decode_row = self._decode_current_row

        if self._has_buffered_row:
            self._has_buffered_row = False
            if self._buffered_row is not None:
                append_row(self._buffered_row)
                self._buffered_row = None
            else:
                append_row(decode_row())
            if limit is not None and len(rows) >= limit:
                return rows

        if self._use_step_row_view:
            values_ptr = ctypes.POINTER(DdbValueView)()
            out_count = ctypes.c_size_t()
            has_row = ctypes.c_uint8()
            step_row_view = self._lib.ddb_stmt_step_row_view
            byref = ctypes.byref
            decode_values = self._decode_row_view_values
            while limit is None or len(rows) < limit:
                code = step_row_view(
                    self._stmt,
                    byref(values_ptr),
                    byref(out_count),
                    byref(has_row),
                )
                if code != ERR_OK:
                    _raise_error(code, sql=self._last_sql, params=None)
                if not has_row.value:
                    break
                append_row(decode_values(values_ptr, int(out_count.value)))
            return rows

        step_stmt = self._lib.ddb_stmt_step
        byref = ctypes.byref
        has_row = ctypes.c_uint8()
        while limit is None or len(rows) < limit:
            code = step_stmt(self._stmt, byref(has_row))
            if code != ERR_OK:
                _raise_error(code, sql=self._last_sql, params=None)
            if not has_row.value:
                break
            append_row(decode_row())

        return rows

    # ------------------------------------------------------------------
    # Zero-copy columnar fetch and Arrow C stream export (DDB-126)
    # ------------------------------------------------------------------

    def _fetch_column_batch(self, names):
        if self._prefetched_rows is not None:
            rows = self._prefetched_rows
            self._prefetched_rows = None
            self._has_buffered_row = False
            self._buffered_row = None
            self._query_active = False
            if self._native_batch_from_rows is not None:
                return self._native_batch_from_rows(rows, names)
            return _python_columns_from_rows(names, rows)
        if self._native_fetch_columns is None or not self._col_count:
            rows = self.fetchall()
            if self._native_batch_from_rows is not None:
                return self._native_batch_from_rows(rows, names)
            return _python_columns_from_rows(names, rows)
        include_current_row = 1 if self._has_buffered_row else 0
        batch = self._native_fetch_columns(
            self._stmt.value,
            include_current_row,
            0,
            self._col_count,
            names,
            self,
        )
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._query_active = False
        return batch

    def fetch_columns(self):
        """Fetch all remaining rows into contiguous per-column buffers.

        Returns a mapping of column name to a PEP 3118 buffer object. Numeric,
        boolean, UTF-8, and binary columns expose raw contiguous memory with an
        optional ``null_mask`` (1 = valid). Columns whose values cannot be
        represented by a single physical type fall back to a Python ``object``
        column. No NumPy or pyarrow dependency is required.
        """
        self._ensure_open()
        if not self._stmt:
            raise ProgrammingError("No statement")
        if not self._query_active:
            return {}
        names = [entry[0] for entry in (self.description or ())]
        batch = self._fetch_column_batch(names)
        if isinstance(batch, dict):
            return batch
        self._last_column_batch = batch
        return {
            batch.names[index]: batch.column(index)
            for index in range(batch.column_count)
        }

    def fetchnumpy(self):
        """Fetch all remaining rows as a mapping of ``numpy.ndarray`` values.

        Columns containing NULLs are returned as ``numpy.ma.MaskedArray`` so
        nullness is preserved. NumPy is an optional runtime dependency; a clear
        ``ImportError`` is raised when it is not installed.
        """
        try:
            import numpy as _numpy
        except ImportError as exc:
            raise ImportError(
                "Cursor.fetchnumpy() requires NumPy; install it with `pip install numpy`."
            ) from exc
        return {
            name: _column_to_numpy(_numpy, column)
            for name, column in self.fetch_columns().items()
        }

    def insert_columns(self, table_or_sql, columns):
        """Insert contiguous column arrays without per-row Python tuples.

        ``table_or_sql`` is either a table name (the statement is derived) or a
        full ``INSERT`` statement using positional placeholders. ``columns`` is
        an ordered mapping or sequence of one-dimensional arrays. Supported
        column values are NumPy arrays, PEP 3118 ``memoryview`` objects,
        ``array.array`` values, ``(values, null_mask)`` pairs, and Python
        sequences. A null mask marks truthy entries as NULL, matching NumPy's
        masked-array convention.
        """
        self._ensure_open()
        if isinstance(columns, dict):
            names = list(columns.keys())
            column_values = list(columns.values())
        else:
            names = None
            column_values = list(columns)
        if not column_values:
            raise ProgrammingError("insert_columns requires at least one column")
        if names is None and not _looks_like_insert(table_or_sql):
            probe = self._connection.cursor()
            try:
                probe.execute(f"SELECT * FROM {_quote_qualified_identifier(table_or_sql)} LIMIT 0")
                names = [entry[0] for entry in (probe.description or ())]
            finally:
                probe.close()
        if names is not None and not _looks_like_insert(table_or_sql):
            sql = _build_insert_sql(table_or_sql, names)
        else:
            sql = table_or_sql
        specs = [_normalize_ingest_column(column) for column in column_values]
        row_count = _ingest_column_length(specs[0])
        if any(_ingest_column_length(spec) != row_count for spec in specs):
            raise ProgrammingError("all insert_columns columns must have the same length")

        sql, _ = _convert_params(sql, (None,) * len(specs))
        self._activate_statement(sql, None, len(specs))
        self.description = None
        self._col_count = 0
        self._has_buffered_row = False
        self._buffered_row = None
        self._prefetched_rows = None
        self._last_column_batch = None
        self._query_active = False

        connection = self._connection
        started_transaction = False
        if not connection.in_transaction:
            connection.begin_transaction()
            started_transaction = True
        try:
            if self._native_insert_columns is not None:
                total = int(
                    self._native_insert_columns(
                        self._stmt.value, specs, self
                    )
                )
            else:
                materialized = [
                    _materialize_ingest_column(spec) for spec in specs
                ]
                total = int(self.executemany(sql, zip(*materialized)))
            if started_transaction:
                connection.commit()
        except Exception:
            if started_transaction:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise
        self.rowcount = total
        return total

    def _arrow_column_batch(self):
        if self._last_column_batch is not None:
            return self._last_column_batch
        self._ensure_open()
        if self._native_arrow_stream is None or self._native_fetch_columns is None:
            raise NotSupportedError(
                "Arrow C stream export requires the optional decentdb._fastdecode "
                "extension; rebuild it with scripts/build_python_fastdecode.py."
            )
        names = [entry[0] for entry in (self.description or ())]
        if not self._query_active:
            if self._native_batch_from_rows is None:
                raise NotSupportedError(
                    "Arrow C stream export requires a native column batch."
                )
            batch = self._native_batch_from_rows((), names)
            self._last_column_batch = batch
            return batch
        batch = self._fetch_column_batch(names)
        if isinstance(batch, dict):
            raise NotSupportedError(
                "Arrow C stream export requires the optional decentdb._fastdecode "
                "extension; rebuild it with scripts/build_python_fastdecode.py."
            )
        self._last_column_batch = batch
        return batch

    def __arrow_c_schema__(self):
        batch = self._arrow_column_batch()
        return self._native_arrow_schema(batch)

    def __arrow_c_stream__(self, requested_schema=None):
        batch = self._arrow_column_batch()
        return self._native_arrow_stream(batch, self._arrow_batch_rows)

    def __iter__(self):
        return self

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row


def abi_version():
    lib = load_library()
    return int(lib.ddb_abi_version())


def engine_version():
    lib = load_library()
    raw = lib.ddb_version()
    return raw.decode("utf-8") if raw else ""


class Connection:
    def __init__(
        self,
        path,
        *,
        stmt_cache_size=128,
        mode="open_or_create",
        options="",
        process_coordination=None,
        process_coordination_timeout_ms=None,
        write_queue_enabled=None,
        write_queue_capacity=None,
        write_queue_default_timeout_ms=None,
        write_queue_group_commit=None,
        write_queue_max_batch=None,
        write_queue_max_group_delay_us=None,
    ):
        self._lib = load_library()
        self._db = ctypes.c_void_p()
        self._closed = False
        self._in_explicit_txn = False
        self.cursors = weakref.WeakSet()
        self._watches = weakref.WeakSet()
        self._stmt_cache = collections.OrderedDict()
        self._stmt_cache_size = stmt_cache_size
        self._stats = collections.Counter()

        fs_path = os.fspath(path)
        raw_path = fs_path.encode("utf-8") if isinstance(fs_path, str) else fs_path
        db_options = _build_open_options(
            options,
            process_coordination=process_coordination,
            process_coordination_timeout_ms=process_coordination_timeout_ms,
            write_queue_enabled=write_queue_enabled,
            write_queue_capacity=write_queue_capacity,
            write_queue_default_timeout_ms=write_queue_default_timeout_ms,
            write_queue_group_commit=write_queue_group_commit,
            write_queue_max_batch=write_queue_max_batch,
            write_queue_max_group_delay_us=write_queue_max_group_delay_us,
        )
        using_options = bool(db_options)
        option_bytes = (
            ctypes.c_char_p(db_options.encode("utf-8")) if using_options else None
        )
        if mode == "create":
            if using_options:
                if hasattr(self._lib, "ddb_db_create_with_options"):
                    code = self._lib.ddb_db_create_with_options(
                        raw_path, option_bytes, ctypes.byref(self._db)
                    )
                else:
                    code = self._lib.ddb_db_create(raw_path, ctypes.byref(self._db))
            else:
                code = self._lib.ddb_db_create(raw_path, ctypes.byref(self._db))
        elif mode == "open":
            if using_options:
                if hasattr(self._lib, "ddb_db_open_with_options"):
                    code = self._lib.ddb_db_open_with_options(
                        raw_path, option_bytes, ctypes.byref(self._db)
                    )
                else:
                    code = self._lib.ddb_db_open(raw_path, ctypes.byref(self._db))
            else:
                code = self._lib.ddb_db_open(raw_path, ctypes.byref(self._db))
        else:
            if using_options:
                if hasattr(self._lib, "ddb_db_open_or_create_with_options"):
                    code = self._lib.ddb_db_open_or_create_with_options(
                        raw_path, option_bytes, ctypes.byref(self._db)
                    )
                else:
                    code = self._lib.ddb_db_open_or_create(
                        raw_path, ctypes.byref(self._db)
                    )
            else:
                code = self._lib.ddb_db_open_or_create(raw_path, ctypes.byref(self._db))
        if code != ERR_OK:
            _raise_error(code)

    def _execute_queued(self, sql, params, timeout_ms=DDB_WRITE_QUEUE_TIMEOUT_DEFAULT):
        if not hasattr(self._lib, "ddb_db_execute_queued"):
            raise NotSupportedError(
                "ddb_db_execute_queued is not available in this native library"
            )
        values, keep_alive = _prepare_queued_params(params)
        c_params = None
        if values:
            c_params = (DdbValue * len(values))(*values)
        result = ctypes.c_void_p()
        code = self._lib.ddb_db_execute_queued(
            self._db,
            sql.encode("utf-8"),
            c_params,
            len(values),
            ctypes.c_uint64(timeout_ms),
            ctypes.byref(result),
        )
        if code != ERR_OK:
            _raise_error(code, sql=sql, params=params)
        try:
            affected = ctypes.c_uint64()
            code = self._lib.ddb_result_affected_rows(result, ctypes.byref(affected))
            if code != ERR_OK:
                _raise_error(code, sql=sql, params=params)
            return int(affected.value)
        finally:
            self._lib.ddb_result_free(ctypes.byref(result))

    def _ensure_open(self):
        if self._closed:
            raise ProgrammingError("Connection closed")

    def _get_cached_statement(self, sql):
        if sql in self._stmt_cache:
            stmt = self._stmt_cache.pop(sql)
            self._stats["cache_hit"] += 1
            return stmt, True
        self._stats["cache_miss"] += 1
        return None, False

    def _recycle_statement(self, sql, stmt_ptr):
        if self._closed or not stmt_ptr:
            return
        code = self._lib.ddb_stmt_reset(stmt_ptr)
        if code != ERR_OK:
            self._lib.ddb_stmt_free(ctypes.byref(ctypes.c_void_p(stmt_ptr.value)))
            return
        code = self._lib.ddb_stmt_clear_bindings(stmt_ptr)
        if code != ERR_OK:
            self._lib.ddb_stmt_free(ctypes.byref(ctypes.c_void_p(stmt_ptr.value)))
            return

        if self._stmt_cache_size <= 0:
            ptr = ctypes.c_void_p(stmt_ptr.value)
            self._lib.ddb_stmt_free(ctypes.byref(ptr))
            return

        if sql in self._stmt_cache:
            old = self._stmt_cache.pop(sql)
            ptr = ctypes.c_void_p(old.value)
            self._lib.ddb_stmt_free(ctypes.byref(ptr))

        self._stmt_cache[sql] = stmt_ptr
        while len(self._stmt_cache) > self._stmt_cache_size:
            _, old_stmt = self._stmt_cache.popitem(last=False)
            ptr = ctypes.c_void_p(old_stmt.value)
            self._lib.ddb_stmt_free(ctypes.byref(ptr))

    def close(self):
        if self._closed:
            return
        for watch in list(self._watches):
            watch.close()
        for cursor in list(self.cursors):
            cursor.close()
        for stmt in list(self._stmt_cache.values()):
            ptr = ctypes.c_void_p(stmt.value)
            self._lib.ddb_stmt_free(ctypes.byref(ptr))
        self._stmt_cache.clear()
        hits = self._stats["cache_hit"]
        misses = self._stats["cache_miss"]
        total = hits + misses
        if misses > 0 and total >= 100 and (hits / total) < 0.5:
            warnings.warn(
                "Statement cache hit rate stayed below 50%; prefer parameterized queries to improve statement reuse.",
                PerformanceWarning,
                stacklevel=2,
            )
        self._lib.ddb_db_free(ctypes.byref(self._db))
        self._db = None
        self._closed = True

    def __del__(self):
        if getattr(self, "_closed", True):
            return
        try:
            self.close()
        except Exception:
            pass

    def begin_transaction(self):
        self._ensure_open()
        code = self._lib.ddb_db_begin_transaction(self._db)
        if code != ERR_OK:
            _raise_error(code, sql="BEGIN", params=None)
        self._in_explicit_txn = True

    @property
    def in_transaction(self):
        self._ensure_open()
        flag = ctypes.c_uint8()
        code = self._lib.ddb_db_in_transaction(self._db, ctypes.byref(flag))
        if code != ERR_OK:
            return self._in_explicit_txn
        return bool(flag.value)

    @property
    def stmt_cache_stats(self):
        """Return statement cache statistics with hits, misses, size, and capacity."""
        return {
            "hits": self._stats["cache_hit"],
            "misses": self._stats["cache_miss"],
            "size": len(self._stmt_cache),
            "capacity": self._stmt_cache_size,
        }

    def commit(self):
        self._ensure_open()
        if not self._in_explicit_txn:
            return
        lsn = ctypes.c_uint64()
        code = self._lib.ddb_db_commit_transaction(self._db, ctypes.byref(lsn))
        self._in_explicit_txn = False
        if code != ERR_OK:
            _raise_error(code, sql="COMMIT", params=None)

    def rollback(self):
        self._ensure_open()
        if not self._in_explicit_txn:
            return
        code = self._lib.ddb_db_rollback_transaction(self._db)
        self._in_explicit_txn = False
        if code != ERR_OK:
            _raise_error(code, sql="ROLLBACK", params=None)

    @contextlib.contextmanager
    def immediate_transaction(self):
        """Context manager executing ``BEGIN IMMEDIATE`` with commit/rollback."""
        self.execute("BEGIN IMMEDIATE")
        try:
            yield self
        except BaseException:
            try:
                self.rollback()
            except Exception:
                pass
            raise
        self.commit()

    def retrying_transaction(
        self,
        fn,
        *,
        max_attempts=20,
        timeout=30.0,
        initial_backoff=0.005,
        max_backoff=0.2,
        immediate=True,
    ):
        """Run ``fn(conn)`` inside a transaction, retrying on retryable errors.

        Rolls back and retries with jittered exponential backoff on
        :class:`BusyError`, :class:`TransactionConflictError`, and any
        :class:`Error` with ``is_retryable == True``. Non-retryable errors
        (constraint violations, SQL errors, corruption) are rolled back and
        re-raised immediately.
        """
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        deadline = None if timeout is None else time.monotonic() + float(timeout)
        begin_sql = "BEGIN IMMEDIATE" if immediate else "BEGIN"
        backoff = max(0.0, float(initial_backoff))
        cap = max(backoff, float(max_backoff))
        attempt = 0
        while True:
            attempt += 1
            try:
                self.execute(begin_sql)
                result = fn(self)
                self.commit()
                return result
            except Exception as exc:
                try:
                    self.rollback()
                except Exception:
                    pass
                if not is_retryable_error(exc):
                    raise
                if attempt >= max_attempts or (
                    deadline is not None and time.monotonic() >= deadline
                ):
                    raise
                sleep_s = random.uniform(0.0, backoff) if backoff > 0.0 else 0.0
                if deadline is not None:
                    sleep_s = min(sleep_s, max(0.0, deadline - time.monotonic()))
                if sleep_s > 0.0:
                    time.sleep(sleep_s)
                backoff = min(cap, max(backoff * 2.0, 0.001))

    def cursor(self):
        self._ensure_open()
        cursor = Cursor(self)
        self.cursors.add(cursor)
        return cursor

    def execute(self, operation, parameters=None):
        cur = self.cursor()
        cur.execute(operation, parameters)
        return cur

    def execute_queued(
        self, operation, parameters=None, *, timeout_ms=DDB_WRITE_QUEUE_TIMEOUT_DEFAULT
    ):
        cur = self.cursor()
        cur.execute_queued(operation, parameters, timeout_ms=timeout_ms)
        return cur

    def insert_arrow(self, table_name, source):
        """Bulk-insert an Arrow C stream or array into ``table_name``.

        ``source`` may be any object exposing ``__arrow_c_stream__`` (for
        example a pyarrow Table or a Polars DataFrame) or ``__arrow_c_array__``.
        The data is decoded through the standard Arrow C data interface with
        stdlib ``ctypes``; pyarrow is never required to build or install the
        DecentDB driver.
        """
        self._ensure_open()
        columns = _arrow_columns_from_object(source)
        if not columns:
            return 0
        cursor = self.cursor()
        try:
            return cursor.insert_columns(table_name, columns)
        finally:
            cursor.close()

    def write_queue_metrics(self):
        self._ensure_open()
        if not hasattr(self._lib, "ddb_db_write_queue_metrics"):
            raise NotSupportedError(
                "ddb_db_write_queue_metrics is not available in this native library"
            )
        metrics = DdbWriteQueueMetrics()
        code = self._lib.ddb_db_write_queue_metrics(self._db, ctypes.byref(metrics))
        if code != ERR_OK:
            _raise_error(code, sql="write_queue_metrics", params=None)
        return {
            "capacity": int(metrics.capacity),
            "current_depth": int(metrics.current_depth),
            "admitted": int(metrics.admitted),
            "rejected": int(metrics.rejected),
            "timed_out": int(metrics.timed_out),
            "canceled": int(metrics.canceled),
            "executed": int(metrics.executed),
            "committed": int(metrics.committed),
            "failed": int(metrics.failed),
            "group_commit_batches": int(metrics.group_commit_batches),
            "group_commit_syncs": int(metrics.group_commit_syncs),
            "group_commit_max_batch": int(metrics.group_commit_max_batch),
            "group_commit_commits_covered": int(metrics.group_commit_commits_covered),
            "physical_syncs_saved": int(metrics.physical_syncs_saved),
            "total_queue_wait_ns": int(metrics.total_queue_wait_ns),
        }

    def _create_watch(self, function_name, request):
        self._ensure_open()
        if not hasattr(self._lib, function_name):
            raise NotSupportedError(f"{function_name} is not available in this native library")
        out = ctypes.c_void_p()
        payload = json.dumps(request, separators=(",", ":")).encode("utf-8")
        code = getattr(self._lib, function_name)(self._db, payload, ctypes.byref(out))
        if code != ERR_OK:
            _raise_error(code)
        watch = Watch(self._lib, out)
        self._watches.add(watch)
        return watch

    def watch_table(self, tables, *, queue_capacity=None):
        if isinstance(tables, str):
            tables = [tables]
        request = {"tables": list(tables)}
        if queue_capacity is not None:
            request["queue_capacity"] = int(queue_capacity)
        return self._create_watch("ddb_db_watch_table_json", request)

    def watch_range(
        self,
        table,
        *,
        lower=None,
        upper=None,
        lower_inclusive=True,
        upper_inclusive=True,
        queue_capacity=None,
    ):
        request = {
            "table": table,
            "lower_inclusive": bool(lower_inclusive),
            "upper_inclusive": bool(upper_inclusive),
        }
        if lower is not None:
            request["lower"] = lower
        if upper is not None:
            request["upper"] = upper
        if queue_capacity is not None:
            request["queue_capacity"] = int(queue_capacity)
        return self._create_watch("ddb_db_watch_range_json", request)

    def watch_query(self, sql, params=None, *, queue_capacity=None):
        request = {"sql": sql}
        if params is not None:
            request["params"] = list(params)
        if queue_capacity is not None:
            request["queue_capacity"] = int(queue_capacity)
        return self._create_watch("ddb_db_watch_query_json", request)

    def change_stream(self, tables=None, *, queue_capacity=None):
        request = {}
        if tables is not None:
            if isinstance(tables, str):
                tables = [tables]
            request["tables"] = list(tables)
        if queue_capacity is not None:
            request["queue_capacity"] = int(queue_capacity)
        return self._create_watch("ddb_db_change_stream_json", request)

    def _call_json_api(self, func, *args):
        self._ensure_open()
        out = ctypes.c_char_p()
        code = func(self._db, *args, ctypes.byref(out))
        if code != ERR_OK:
            _raise_error(code)
        try:
            raw = out.value.decode("utf-8") if out.value else ""
            return json.loads(raw)
        finally:
            self._lib.ddb_string_free(ctypes.byref(out))

    def list_tables(self):
        payload = self._call_json_api(
            getattr(
                self._lib,
                "decentdb_list_tables_json",
                self._lib.ddb_db_list_tables_json,
            )
        )
        if isinstance(payload, list) and payload and isinstance(payload[0], dict):
            return [entry["name"] for entry in payload]
        return payload

    def get_table_columns(self, table_name):
        name = table_name.encode("utf-8")
        payload = self._call_json_api(self._lib.ddb_db_describe_table_json, name)
        columns = payload.get("columns", [])
        for column in columns:
            if "not_null" not in column:
                column["not_null"] = not column.get("nullable", True)
        return columns

    def list_indexes(self):
        return self._call_json_api(self._lib.ddb_db_list_indexes_json)

    def get_table_ddl(self, table_name):
        self._ensure_open()
        name = table_name.encode("utf-8")
        out = ctypes.c_char_p()
        code = self._lib.ddb_db_get_table_ddl(self._db, name, ctypes.byref(out))
        if code != ERR_OK:
            _raise_error(code)
        try:
            return out.value.decode("utf-8") if out.value else ""
        finally:
            self._lib.ddb_string_free(ctypes.byref(out))

    def list_views(self):
        payload = self._call_json_api(self._lib.ddb_db_list_views_json)
        if isinstance(payload, list) and payload and isinstance(payload[0], dict):
            return [entry["name"] for entry in payload]
        return payload

    def get_view_ddl(self, view_name):
        self._ensure_open()
        name = view_name.encode("utf-8")
        out = ctypes.c_char_p()
        code = self._lib.ddb_db_get_view_ddl(self._db, name, ctypes.byref(out))
        if code != ERR_OK:
            _raise_error(code)
        try:
            return out.value.decode("utf-8") if out.value else ""
        finally:
            self._lib.ddb_string_free(ctypes.byref(out))

    def list_triggers(self):
        return self._call_json_api(self._lib.ddb_db_list_triggers_json)

    def get_tooling_metadata(self):
        func = getattr(self._lib, "ddb_db_get_tooling_metadata_json", None)
        if func is None:
            raise NotSupportedError(
                "This DecentDB native library does not expose tooling metadata"
            )
        return self._call_json_api(func)

    def describe_query_contract(self, sql):
        if not isinstance(sql, str):
            raise TypeError("sql must be a string")
        func = getattr(self._lib, "ddb_db_describe_query_json", None)
        if func is None:
            raise NotSupportedError(
                "This DecentDB native library does not expose query-contract metadata"
            )
        return self._call_json_api(func, sql.encode("utf-8"))

    def describe_query(self, sql):
        return self.describe_query_contract(sql)

    def inspect_storage_state(self):
        func = getattr(self._lib, "ddb_db_inspect_storage_state_json", None)
        if func is None:
            raise NotSupportedError(
                "This DecentDB native library does not expose storage-state inspection"
            )
        return self._call_json_api(func)

    def checkpoint(self):
        self._ensure_open()
        code = self._lib.ddb_db_checkpoint(self._db)
        if code != ERR_OK:
            _raise_error(code, sql="checkpoint", params=None)

    def save_as(self, dest_path):
        self._ensure_open()
        fs_path = os.fspath(dest_path)
        raw = fs_path.encode("utf-8") if isinstance(fs_path, str) else fs_path
        code = self._lib.ddb_db_save_as(self._db, raw)
        if code != ERR_OK:
            _raise_error(code, sql="save_as", params=None)

    def quota_usage(self):
        self._ensure_open()
        return self._call_json_api(self._lib.ddb_db_quota_json)

    def backup_create(self, dir_path, replace=False):
        self._ensure_open()
        return self._call_json_api(
            self._lib.ddb_db_backup_create_json,
            os.fspath(dir_path).encode("utf-8"),
            1 if replace else 0,
        )

    def backup_incremental(self, dir_path, marker=None):
        self._ensure_open()
        marker_bytes = marker.encode("utf-8") if marker is not None else None
        return self._call_json_api(
            self._lib.ddb_db_backup_incremental_json,
            os.fspath(dir_path).encode("utf-8"),
            marker_bytes,
        )

    def backup_verify(self, dir_path):
        self._ensure_open()
        return self._call_json_api(
            self._lib.ddb_db_backup_verify_json,
            os.fspath(dir_path).encode("utf-8"),
        )

    def backup_list(self, dir_path):
        self._ensure_open()
        return self._call_json_api(
            self._lib.ddb_db_backup_list_json,
            os.fspath(dir_path).encode("utf-8"),
        )

    @staticmethod
    def backup_restore(dir_path, dest_path, target="latest", key_hex=None):
        lib = load_library()
        out = ctypes.c_char_p()
        key_bytes = key_hex.encode("utf-8") if key_hex is not None else None
        code = lib.ddb_backup_restore_json(
            os.fspath(dir_path).encode("utf-8"),
            os.fspath(dest_path).encode("utf-8"),
            target.encode("utf-8"),
            key_bytes,
            ctypes.byref(out),
        )
        if code != ERR_OK:
            _raise_error(code)
        try:
            raw = out.value.decode("utf-8") if out.value else ""
            return json.loads(raw)
        finally:
            lib.ddb_string_free(ctypes.byref(out))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            self.rollback()
        else:
            self.commit()
        self.close()


def run_in_transaction(
    conn,
    fn,
    *,
    max_attempts=20,
    timeout=30.0,
    initial_backoff=0.005,
    max_backoff=0.2,
    immediate=True,
):
    """Convenience wrapper around :meth:`Connection.retrying_transaction`."""
    return conn.retrying_transaction(
        fn,
        max_attempts=max_attempts,
        timeout=timeout,
        initial_backoff=initial_backoff,
        max_backoff=max_backoff,
        immediate=immediate,
    )


def connect(dsn, **kwargs):
    stmt_cache_size = kwargs.pop("stmt_cache_size", 128)
    mode = kwargs.pop("mode", "open_or_create")
    options = kwargs.pop("options", "")
    for budget in ("max_database_bytes", "max_result_rows", "max_result_bytes", "max_query_bytes", "max_temp_rows"):
        value = kwargs.pop(budget, None)
        if value is not None:
            options = f"{options};{budget}={int(value)}" if options else f"{budget}={int(value)}"
    read_only = kwargs.pop("read_only", None)
    if read_only is not None:
        flag = "true" if read_only else "false"
        options = f"{options};read_only={flag}" if options else f"read_only={flag}"
    process_coordination = kwargs.pop("process_coordination", None)
    process_coordination_timeout_ms = kwargs.pop("process_coordination_timeout_ms", None)
    busy_timeout_ms = kwargs.pop("busy_timeout_ms", None)
    if busy_timeout_ms is not None and process_coordination_timeout_ms is None:
        process_coordination_timeout_ms = busy_timeout_ms
    write_queue_enabled = kwargs.pop("write_queue_enabled", None)
    write_queue_capacity = kwargs.pop("write_queue_capacity", None)
    write_queue_default_timeout_ms = kwargs.pop("write_queue_default_timeout_ms", None)
    write_queue_group_commit = kwargs.pop("write_queue_group_commit", None)
    write_queue_max_batch = kwargs.pop("write_queue_max_batch", None)
    write_queue_max_group_delay_us = kwargs.pop("write_queue_max_group_delay_us", None)
    return Connection(
        dsn,
        stmt_cache_size=stmt_cache_size,
        mode=mode,
        options=options,
        process_coordination=process_coordination,
        process_coordination_timeout_ms=process_coordination_timeout_ms,
        write_queue_enabled=write_queue_enabled,
        write_queue_capacity=write_queue_capacity,
        write_queue_default_timeout_ms=write_queue_default_timeout_ms,
        write_queue_group_commit=write_queue_group_commit,
        write_queue_max_batch=write_queue_max_batch,
        write_queue_max_group_delay_us=write_queue_max_group_delay_us,
    )


def evict_shared_wal(path):
    lib = load_library()
    fs_path = os.fspath(path)
    raw = fs_path.encode("utf-8") if isinstance(fs_path, str) else fs_path
    code = lib.ddb_evict_shared_wal(raw)
    if code != ERR_OK:
        _raise_error(code)

from .observability import child_traceparent, create_traceparent, parse_traceparent
