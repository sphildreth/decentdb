import ctypes
import os
from ctypes import (
    POINTER,
    Structure,
    c_char_p,
    c_double,
    c_int32,
    c_int64,
    c_size_t,
    c_uint8,
    c_uint32,
    c_uint64,
    c_void_p,
)

from ._version import __version__ as _package_version

# Stable C ABI revision from include/decentdb.h. Keep this in sync with the
# header; the Python package refuses to load a library built for another ABI.
EXPECTED_ABI_VERSION = 7

# Stable engine status codes from include/decentdb.h.
ERR_OK = 0
ERR_IO = 1
ERR_CORRUPTION = 2
ERR_CONSTRAINT = 3
ERR_TRANSACTION = 4
ERR_SQL = 5
ERR_INTERNAL = 6
ERR_PANIC = 7
ERR_UNSUPPORTED_FORMAT_VERSION = 8
ERR_BUSY = 9
ERR_TIMEOUT = 10
ERR_CANCELED = 11
ERR_QUEUE_FULL = 12
ERR_QUEUE_CLOSED = 13

# Queue timeout sentinel from include/decentdb.h.
DDB_WRITE_QUEUE_TIMEOUT_DEFAULT = (2**64 - 1)

# Legacy compatibility aliases kept for higher-level Python imports/tests.
ERR_ERROR = 100
ERR_LOCKED = 101
ERR_NOT_FOUND = 102
ERR_FULL = 103
ERR_PERMISSION = 104
ERR_INVALID = 105
ERR_NOMEM = 106

# Stable value tags from include/decentdb.h.
DDB_VALUE_NULL = 0
DDB_VALUE_INT64 = 1
DDB_VALUE_FLOAT64 = 2
DDB_VALUE_BOOL = 3
DDB_VALUE_TEXT = 4
DDB_VALUE_BLOB = 5
DDB_VALUE_DECIMAL = 6
DDB_VALUE_UUID = 7
DDB_VALUE_TIMESTAMP_MICROS = 8
DDB_VALUE_GEOMETRY = 9
DDB_VALUE_GEOGRAPHY = 10
DDB_VALUE_ENUM = 11
DDB_VALUE_IPADDR = 12
DDB_VALUE_CIDR = 13
DDB_VALUE_DATE = 14
DDB_VALUE_TIME = 15
DDB_VALUE_TIMESTAMPTZ_MICROS = 16
DDB_VALUE_INTERVAL = 17
DDB_VALUE_MACADDR = 18


class DdbValue(Structure):
    _fields_ = [
        ("tag", c_uint32),
        ("bool_value", c_uint8),
        ("reserved0", c_uint8 * 7),
        ("int64_value", c_int64),
        ("float64_value", c_double),
        ("decimal_scaled", c_int64),
        ("decimal_scale", c_uint8),
        ("reserved1", c_uint8 * 7),
        ("data", POINTER(c_uint8)),
        ("len", c_size_t),
        ("uuid_bytes", c_uint8 * 16),
        ("timestamp_micros", c_int64),
        ("enum_type_id", c_uint64),
        ("enum_label_id", c_uint64),
        ("ip_family", c_uint8),
        ("cidr_prefix_len", c_uint8),
        ("reserved2", c_uint8 * 6),
        ("ip_cidr_addr_bytes", c_uint8 * 16),
        ("date_days", c_int32),
        ("time_micros", c_int64),
        ("timestamptz_micros", c_int64),
        ("interval_months", c_int32),
        ("interval_days", c_int32),
        ("interval_micros", c_int64),
    ]


class DdbValueView(Structure):
    _fields_ = [
        ("tag", c_uint32),
        ("bool_value", c_uint8),
        ("reserved0", c_uint8 * 7),
        ("int64_value", c_int64),
        ("float64_value", c_double),
        ("decimal_scaled", c_int64),
        ("decimal_scale", c_uint8),
        ("reserved1", c_uint8 * 7),
        ("data", POINTER(c_uint8)),
        ("len", c_size_t),
        ("uuid_bytes", c_uint8 * 16),
        ("timestamp_micros", c_int64),
        ("enum_type_id", c_uint64),
        ("enum_label_id", c_uint64),
        ("ip_family", c_uint8),
        ("cidr_prefix_len", c_uint8),
        ("reserved2", c_uint8 * 6),
        ("ip_cidr_addr_bytes", c_uint8 * 16),
        ("date_days", c_int32),
        ("time_micros", c_int64),
        ("timestamptz_micros", c_int64),
        ("interval_months", c_int32),
        ("interval_days", c_int32),
        ("interval_micros", c_int64),
    ]


class DdbWriteQueueMetrics(Structure):
    _fields_ = [
        ("capacity", c_size_t),
        ("current_depth", c_size_t),
        ("admitted", c_uint64),
        ("rejected", c_uint64),
        ("timed_out", c_uint64),
        ("canceled", c_uint64),
        ("executed", c_uint64),
        ("committed", c_uint64),
        ("failed", c_uint64),
        ("group_commit_batches", c_uint64),
        ("group_commit_syncs", c_uint64),
        ("group_commit_max_batch", c_uint64),
        ("group_commit_commits_covered", c_uint64),
        ("physical_syncs_saved", c_uint64),
        ("total_queue_wait_ns", c_uint64),
    ]


_lib = None
_preloaded_lib = None
_dll_directory = None

_NATIVE_LIBRARY_NAMES = (
    "libdecentdb.so",
    "libdecentdb.dylib",
    "decentdb.dll",
    "libc_api.so",
    "libc_api.dylib",
    "c_api.dll",
)
_NATIVE_SUBDIR = "_native"


def _candidate_library_paths(package_dir=None, cwd=None):
    lib_path = os.environ.get("DECENTDB_NATIVE_LIB")
    if lib_path:
        return [lib_path]

    if package_dir is None:
        package_dir = os.path.dirname(os.path.abspath(__file__))
    if cwd is None:
        cwd = os.getcwd()

    candidates = []
    # PyPI wheels bundle the engine next to the package.
    for name in _NATIVE_LIBRARY_NAMES:
        candidates.append(os.path.join(package_dir, _NATIVE_SUBDIR, name))

    # Source checkouts and editable installs keep the usual Cargo output dirs.
    for name in _NATIVE_LIBRARY_NAMES:
        candidates.append(os.path.join(cwd, "build", name))
        candidates.append(os.path.join(cwd, "target", "release", name))
        candidates.append(os.path.join(cwd, "target", "debug", name))

    cur_dir = os.path.dirname(package_dir)
    for _ in range(0, 8):
        for name in _NATIVE_LIBRARY_NAMES:
            candidates.append(os.path.join(cur_dir, "build", name))
            candidates.append(os.path.join(cur_dir, "target", "release", name))
            candidates.append(os.path.join(cur_dir, "target", "debug", name))
        parent = os.path.dirname(cur_dir)
        if parent == cur_dir:
            break
        cur_dir = parent

    return candidates


def resolve_library_path():
    for candidate in _candidate_library_paths():
        if os.path.exists(candidate):
            return candidate
    raise RuntimeError(
        "Could not find the decentdb native library. Install a matching "
        "`decentdb` wheel (which bundles it), set DECENTDB_NATIVE_LIB to the "
        "shared library path, or build it with `cargo build -p decentdb`."
    )


def _configure_version_api(lib):
    lib.ddb_abi_version.argtypes = []
    lib.ddb_abi_version.restype = c_uint32
    lib.ddb_version.argtypes = []
    lib.ddb_version.restype = c_char_p


def _check_native_compatibility(lib, lib_path):
    try:
        abi_version = int(lib.ddb_abi_version())
        raw_version = lib.ddb_version()
    except AttributeError as exc:
        raise RuntimeError(
            f"decentdb Python package {_package_version} could not read the ABI "
            f"version from the native library at {lib_path}. The library is too "
            "old for this package; install a matching decentdb wheel or point "
            "DECENTDB_NATIVE_LIB at a matching library."
        ) from exc

    if abi_version != EXPECTED_ABI_VERSION:
        native_version = (
            raw_version.decode("utf-8", "replace") if raw_version else "unknown"
        )
        raise RuntimeError(
            f"decentdb Python package {_package_version} requires C ABI "
            f"{EXPECTED_ABI_VERSION}, but the native library at {lib_path} "
            f"reports ABI {abi_version} (decentdb {native_version}). Install the "
            "matching decentdb wheel/version, or point DECENTDB_NATIVE_LIB at a "
            "matching library."
        )


def preload_library_for_extensions():
    global _dll_directory, _preloaded_lib
    if _preloaded_lib is not None:
        return _preloaded_lib

    try:
        lib_path = resolve_library_path()
    except RuntimeError:
        return None

    # Windows resolves the _fastdecode import table by DLL name. Keep the
    # bundled _native directory on the DLL search path for the process.
    if os.name == "nt" and hasattr(os, "add_dll_directory") and _dll_directory is None:
        _dll_directory = os.add_dll_directory(
            os.path.dirname(os.path.abspath(lib_path))
        )

    try:
        if hasattr(ctypes, "RTLD_GLOBAL"):
            _preloaded_lib = ctypes.CDLL(lib_path, mode=ctypes.RTLD_GLOBAL)
        else:
            _preloaded_lib = ctypes.CDLL(lib_path)
    except OSError:
        return None

    _configure_version_api(_preloaded_lib)
    _check_native_compatibility(_preloaded_lib, lib_path)
    return _preloaded_lib


def load_library():
    global _lib
    if _lib is not None:
        return _lib

    lib_path = resolve_library_path()

    try:
        if (
            _preloaded_lib is not None
            and getattr(_preloaded_lib, "_name", None) == lib_path
        ):
            _lib = _preloaded_lib
        else:
            _lib = ctypes.CDLL(lib_path)
    except OSError as exc:
        raise RuntimeError(
            f"Failed to load decentdb native library at {lib_path}: {exc}"
        )

    _configure_version_api(_lib)
    _check_native_compatibility(_lib, lib_path)

    _lib.ddb_last_error_message.argtypes = []
    _lib.ddb_last_error_message.restype = c_char_p
    _lib.ddb_last_error_json.argtypes = [POINTER(c_char_p)]
    _lib.ddb_last_error_json.restype = c_uint32

    _lib.ddb_value_init.argtypes = [POINTER(DdbValue)]
    _lib.ddb_value_init.restype = c_uint32
    _lib.ddb_value_dispose.argtypes = [POINTER(DdbValue)]
    _lib.ddb_value_dispose.restype = c_uint32
    _lib.ddb_string_free.argtypes = [POINTER(c_char_p)]
    _lib.ddb_string_free.restype = c_uint32

    _lib.ddb_db_open_or_create.argtypes = [c_char_p, POINTER(c_void_p)]
    _lib.ddb_db_open_or_create.restype = c_uint32
    _lib.ddb_db_free.argtypes = [POINTER(c_void_p)]
    _lib.ddb_db_free.restype = c_uint32
    _lib.ddb_db_prepare.argtypes = [c_void_p, c_char_p, POINTER(c_void_p)]
    _lib.ddb_db_prepare.restype = c_uint32
    _lib.ddb_db_execute.argtypes = [
        c_void_p,
        c_char_p,
        ctypes.c_void_p,
        c_size_t,
        POINTER(c_void_p),
    ]
    _lib.ddb_db_execute.restype = c_uint32
    if hasattr(_lib, "ddb_db_execute_queued"):
        _lib.ddb_db_execute_queued.argtypes = [
            c_void_p,
            c_char_p,
            POINTER(DdbValue),
            c_size_t,
            c_uint64,
            POINTER(c_void_p),
        ]
        _lib.ddb_db_execute_queued.restype = c_uint32
    _lib.ddb_result_free.argtypes = [POINTER(c_void_p)]
    _lib.ddb_result_free.restype = c_uint32
    _lib.ddb_db_begin_transaction.argtypes = [c_void_p]
    _lib.ddb_db_begin_transaction.restype = c_uint32
    _lib.ddb_db_in_transaction.argtypes = [c_void_p, POINTER(c_uint8)]
    _lib.ddb_db_in_transaction.restype = c_uint32
    _lib.ddb_db_commit_transaction.argtypes = [c_void_p, POINTER(c_uint64)]
    _lib.ddb_db_commit_transaction.restype = c_uint32
    _lib.ddb_db_rollback_transaction.argtypes = [c_void_p]
    _lib.ddb_db_rollback_transaction.restype = c_uint32
    _lib.ddb_db_checkpoint.argtypes = [c_void_p]
    _lib.ddb_db_checkpoint.restype = c_uint32
    _lib.ddb_db_save_as.argtypes = [c_void_p, c_char_p]
    _lib.ddb_db_save_as.restype = c_uint32
    if hasattr(_lib, "ddb_db_quota_json"):
        _lib.ddb_db_quota_json.argtypes = [c_void_p, POINTER(c_char_p)]
        _lib.ddb_db_quota_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_backup_create_json"):
        _lib.ddb_db_backup_create_json.argtypes = [
            c_void_p,
            c_char_p,
            c_uint8,
            POINTER(c_char_p),
        ]
        _lib.ddb_db_backup_create_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_backup_incremental_json"):
        _lib.ddb_db_backup_incremental_json.argtypes = [
            c_void_p,
            c_char_p,
            c_char_p,
            POINTER(c_char_p),
        ]
        _lib.ddb_db_backup_incremental_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_backup_verify_json"):
        _lib.ddb_db_backup_verify_json.argtypes = [c_void_p, c_char_p, POINTER(c_char_p)]
        _lib.ddb_db_backup_verify_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_backup_list_json"):
        _lib.ddb_db_backup_list_json.argtypes = [c_void_p, c_char_p, POINTER(c_char_p)]
        _lib.ddb_db_backup_list_json.restype = c_uint32
    if hasattr(_lib, "ddb_backup_restore_json"):
        _lib.ddb_backup_restore_json.argtypes = [
            c_char_p,
            c_char_p,
            c_char_p,
            c_char_p,
            POINTER(c_char_p),
        ]
        _lib.ddb_backup_restore_json.restype = c_uint32
    _lib.ddb_db_list_tables_json.argtypes = [c_void_p, POINTER(c_char_p)]
    _lib.ddb_db_list_tables_json.restype = c_uint32
    _lib.ddb_db_describe_table_json.argtypes = [c_void_p, c_char_p, POINTER(c_char_p)]
    _lib.ddb_db_describe_table_json.restype = c_uint32
    _lib.ddb_db_list_indexes_json.argtypes = [c_void_p, POINTER(c_char_p)]
    _lib.ddb_db_list_indexes_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_get_tooling_metadata_json"):
        _lib.ddb_db_get_tooling_metadata_json.argtypes = [c_void_p, POINTER(c_char_p)]
        _lib.ddb_db_get_tooling_metadata_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_describe_query_json"):
        _lib.ddb_db_describe_query_json.argtypes = [
            c_void_p,
            c_char_p,
            POINTER(c_char_p),
        ]
        _lib.ddb_db_describe_query_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_inspect_storage_state_json"):
        _lib.ddb_db_inspect_storage_state_json.argtypes = [c_void_p, POINTER(c_char_p)]
        _lib.ddb_db_inspect_storage_state_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_write_queue_metrics"):
        _lib.ddb_db_write_queue_metrics.argtypes = [c_void_p, POINTER(DdbWriteQueueMetrics)]
        _lib.ddb_db_write_queue_metrics.restype = c_uint32
    if hasattr(_lib, "ddb_db_watch_table_json"):
        _lib.ddb_db_watch_table_json.argtypes = [
            c_void_p,
            c_char_p,
            POINTER(c_void_p),
        ]
        _lib.ddb_db_watch_table_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_watch_range_json"):
        _lib.ddb_db_watch_range_json.argtypes = [
            c_void_p,
            c_char_p,
            POINTER(c_void_p),
        ]
        _lib.ddb_db_watch_range_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_watch_query_json"):
        _lib.ddb_db_watch_query_json.argtypes = [
            c_void_p,
            c_char_p,
            POINTER(c_void_p),
        ]
        _lib.ddb_db_watch_query_json.restype = c_uint32
    if hasattr(_lib, "ddb_db_change_stream_json"):
        _lib.ddb_db_change_stream_json.argtypes = [
            c_void_p,
            c_char_p,
            POINTER(c_void_p),
        ]
        _lib.ddb_db_change_stream_json.restype = c_uint32
    if hasattr(_lib, "ddb_watch_next_json"):
        _lib.ddb_watch_next_json.argtypes = [
            c_void_p,
            c_uint32,
            POINTER(c_char_p),
        ]
        _lib.ddb_watch_next_json.restype = c_uint32
    if hasattr(_lib, "ddb_watch_close"):
        _lib.ddb_watch_close.argtypes = [POINTER(c_void_p)]
        _lib.ddb_watch_close.restype = c_uint32
    _lib.ddb_evict_shared_wal.argtypes = [c_char_p]
    _lib.ddb_evict_shared_wal.restype = c_uint32

    _lib.ddb_stmt_free.argtypes = [POINTER(c_void_p)]
    _lib.ddb_stmt_free.restype = c_uint32
    _lib.ddb_stmt_reset.argtypes = [c_void_p]
    _lib.ddb_stmt_reset.restype = c_uint32
    _lib.ddb_stmt_clear_bindings.argtypes = [c_void_p]
    _lib.ddb_stmt_clear_bindings.restype = c_uint32
    _lib.ddb_stmt_bind_null.argtypes = [c_void_p, c_size_t]
    _lib.ddb_stmt_bind_null.restype = c_uint32
    _lib.ddb_stmt_bind_int64.argtypes = [c_void_p, c_size_t, c_int64]
    _lib.ddb_stmt_bind_int64.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_bind_int64_step_row_view"):
        _lib.ddb_stmt_bind_int64_step_row_view.argtypes = [
            c_void_p,
            c_size_t,
            c_int64,
            POINTER(POINTER(DdbValueView)),
            POINTER(c_size_t),
            POINTER(c_uint8),
        ]
        _lib.ddb_stmt_bind_int64_step_row_view.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_bind_int64_step_i64_text_f64"):
        _lib.ddb_stmt_bind_int64_step_i64_text_f64.argtypes = [
            c_void_p,
            c_size_t,
            c_int64,
            POINTER(c_int64),
            POINTER(c_char_p),
            POINTER(c_size_t),
            POINTER(c_double),
            POINTER(c_size_t),
            POINTER(c_uint8),
        ]
        _lib.ddb_stmt_bind_int64_step_i64_text_f64.restype = c_uint32
    _lib.ddb_stmt_bind_float64.argtypes = [c_void_p, c_size_t, c_double]
    _lib.ddb_stmt_bind_float64.restype = c_uint32
    _lib.ddb_stmt_bind_bool.argtypes = [c_void_p, c_size_t, c_uint8]
    _lib.ddb_stmt_bind_bool.restype = c_uint32
    _lib.ddb_stmt_bind_text.argtypes = [c_void_p, c_size_t, c_char_p, c_size_t]
    _lib.ddb_stmt_bind_text.restype = c_uint32
    _lib.ddb_stmt_bind_blob.argtypes = [c_void_p, c_size_t, POINTER(c_uint8), c_size_t]
    _lib.ddb_stmt_bind_blob.restype = c_uint32
    _lib.ddb_stmt_bind_geometry_wkb.argtypes = [
        c_void_p,
        c_size_t,
        POINTER(c_uint8),
        c_size_t,
    ]
    _lib.ddb_stmt_bind_geometry_wkb.restype = c_uint32
    _lib.ddb_stmt_bind_geography_wkb.argtypes = [
        c_void_p,
        c_size_t,
        POINTER(c_uint8),
        c_size_t,
    ]
    _lib.ddb_stmt_bind_geography_wkb.restype = c_uint32
    _lib.ddb_stmt_bind_decimal.argtypes = [c_void_p, c_size_t, c_int64, c_uint8]
    _lib.ddb_stmt_bind_decimal.restype = c_uint32
    _lib.ddb_stmt_bind_timestamp_micros.argtypes = [c_void_p, c_size_t, c_int64]
    _lib.ddb_stmt_bind_timestamp_micros.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_execute_batch_i64"):
        _lib.ddb_stmt_execute_batch_i64.argtypes = [
            c_void_p,
            c_size_t,
            POINTER(c_int64),
            POINTER(c_uint64),
        ]
        _lib.ddb_stmt_execute_batch_i64.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_execute_batch_i64_text_f64"):
        _lib.ddb_stmt_execute_batch_i64_text_f64.argtypes = [
            c_void_p,
            c_size_t,
            POINTER(c_int64),
            POINTER(c_char_p),
            POINTER(c_size_t),
            POINTER(c_double),
            POINTER(c_uint64),
        ]
        _lib.ddb_stmt_execute_batch_i64_text_f64.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_execute_batch_typed"):
        _lib.ddb_stmt_execute_batch_typed.argtypes = [
            c_void_p,
            c_size_t,
            c_char_p,
            POINTER(c_int64),
            POINTER(c_double),
            POINTER(c_char_p),
            POINTER(c_size_t),
            POINTER(c_uint64),
        ]
        _lib.ddb_stmt_execute_batch_typed.restype = c_uint32
    _lib.ddb_stmt_step.argtypes = [c_void_p, POINTER(c_uint8)]
    _lib.ddb_stmt_step.restype = c_uint32
    _lib.ddb_stmt_column_count.argtypes = [c_void_p, POINTER(c_size_t)]
    _lib.ddb_stmt_column_count.restype = c_uint32
    _lib.ddb_stmt_column_name_copy.argtypes = [c_void_p, c_size_t, POINTER(c_char_p)]
    _lib.ddb_stmt_column_name_copy.restype = c_uint32
    _lib.ddb_stmt_affected_rows.argtypes = [c_void_p, POINTER(c_uint64)]
    _lib.ddb_stmt_affected_rows.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_rebind_int64_execute"):
        _lib.ddb_stmt_rebind_int64_execute.argtypes = [
            c_void_p,
            c_size_t,
            c_int64,
            POINTER(c_uint64),
        ]
        _lib.ddb_stmt_rebind_int64_execute.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_rebind_text_int64_execute"):
        _lib.ddb_stmt_rebind_text_int64_execute.argtypes = [
            c_void_p,
            c_char_p,
            c_size_t,
            c_size_t,
            c_int64,
            POINTER(c_uint64),
        ]
        _lib.ddb_stmt_rebind_text_int64_execute.restype = c_uint32
    if hasattr(_lib, "ddb_stmt_rebind_int64_text_execute"):
        _lib.ddb_stmt_rebind_int64_text_execute.argtypes = [
            c_void_p,
            c_size_t,
            c_int64,
            c_char_p,
            c_size_t,
            POINTER(c_uint64),
        ]
        _lib.ddb_stmt_rebind_int64_text_execute.restype = c_uint32
    _lib.ddb_stmt_value_copy.argtypes = [c_void_p, c_size_t, POINTER(DdbValue)]
    _lib.ddb_stmt_value_copy.restype = c_uint32
    _lib.ddb_stmt_row_view.argtypes = [
        c_void_p,
        POINTER(POINTER(DdbValueView)),
        POINTER(c_size_t),
    ]
    _lib.ddb_stmt_row_view.restype = c_uint32
    _lib.ddb_stmt_step_row_view.argtypes = [
        c_void_p,
        POINTER(POINTER(DdbValueView)),
        POINTER(c_size_t),
        POINTER(c_uint8),
    ]
    _lib.ddb_stmt_step_row_view.restype = c_uint32
    _lib.ddb_stmt_fetch_row_views.argtypes = [
        c_void_p,
        c_uint8,
        c_size_t,
        POINTER(POINTER(DdbValueView)),
        POINTER(c_size_t),
        POINTER(c_size_t),
    ]
    _lib.ddb_stmt_fetch_row_views.restype = c_uint32

    _lib.ddb_db_create.argtypes = [c_char_p, POINTER(c_void_p)]
    _lib.ddb_db_create.restype = c_uint32

    _lib.ddb_db_open.argtypes = [c_char_p, POINTER(c_void_p)]
    _lib.ddb_db_open.restype = c_uint32

    _lib.ddb_db_get_table_ddl.argtypes = [c_void_p, c_char_p, POINTER(c_char_p)]
    _lib.ddb_db_get_table_ddl.restype = c_uint32

    _lib.ddb_db_list_views_json.argtypes = [c_void_p, POINTER(c_char_p)]
    _lib.ddb_db_list_views_json.restype = c_uint32

    _lib.ddb_db_get_view_ddl.argtypes = [c_void_p, c_char_p, POINTER(c_char_p)]
    _lib.ddb_db_get_view_ddl.restype = c_uint32

    _lib.ddb_db_list_triggers_json.argtypes = [c_void_p, POINTER(c_char_p)]
    _lib.ddb_db_list_triggers_json.restype = c_uint32

    _lib.ddb_result_row_count.argtypes = [c_void_p, POINTER(c_size_t)]
    _lib.ddb_result_row_count.restype = c_uint32

    _lib.ddb_result_column_count.argtypes = [c_void_p, POINTER(c_size_t)]
    _lib.ddb_result_column_count.restype = c_uint32

    _lib.ddb_result_affected_rows.argtypes = [c_void_p, POINTER(c_uint64)]
    _lib.ddb_result_affected_rows.restype = c_uint32

    _lib.ddb_result_column_name_copy.argtypes = [c_void_p, c_size_t, POINTER(c_char_p)]
    _lib.ddb_result_column_name_copy.restype = c_uint32

    _lib.ddb_result_value_copy.argtypes = [
        c_void_p,
        c_size_t,
        c_size_t,
        POINTER(DdbValue),
    ]
    _lib.ddb_result_value_copy.restype = c_uint32

    _lib.decentdb_last_error_message = _lib.ddb_last_error_message
    _lib.decentdb_last_error_json = _lib.ddb_last_error_json
    _lib.decentdb_last_error_code = lambda *_args: getattr(
        _lib, "_last_error_code", ERR_INTERNAL
    )
    _lib.decentdb_list_tables_json = _lib.ddb_db_list_tables_json

    return _lib
