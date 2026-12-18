//! Stable C ABI for DecentDB.

use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char};
use std::panic::{self, AssertUnwindSafe};
use std::ptr;
use std::str::FromStr;
use std::time::Duration;

use crate::db::PreparedStatement;
use crate::error::{DbDiagnostic, DbError, DbErrorCode, Result};
use crate::{
    ChangeStreamOptions, Db, DbConfig, DbEncryptionConfig, ProcessCoordinationMode, QueryResult,
    QueryWatchOptions, QueuedWriteOptions, RangeWatchOptions, TableWatchOptions, Value,
    WalSyncMode, evict_shared_wal,
};

const DDB_OK: u32 = 0;
const DDB_ABI_VERSION: u32 = 7;
#[cfg(test)]
const DDB_ERR_SQL: u32 = 5;
#[cfg(test)]
const DDB_ERR_CONSTRAINT: u32 = 3;
const DDB_WRITE_QUEUE_TIMEOUT_DEFAULT: u64 = u64::MAX;

#[repr(u32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DdbValueTag {
    Null = 0,
    Int64 = 1,
    Float64 = 2,
    Bool = 3,
    Text = 4,
    Blob = 5,
    Decimal = 6,
    Uuid = 7,
    TimestampMicros = 8,
    Geometry = 9,
    Geography = 10,
    Enum = 11,
    IpAddr = 12,
    Cidr = 13,
    Date = 14,
    Time = 15,
    TimestamptzMicros = 16,
    Interval = 17,
    MacAddr = 18,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct DdbValue {
    pub tag: u32,
    pub bool_value: u8,
    pub reserved0: [u8; 7],
    pub int64_value: i64,
    pub float64_value: f64,
    pub decimal_scaled: i64,
    pub decimal_scale: u8,
    pub reserved1: [u8; 7],
    pub data: *mut u8,
    pub len: usize,
    pub uuid_bytes: [u8; 16],
    pub timestamp_micros: i64,
    pub enum_type_id: u64,
    pub enum_label_id: u64,
    pub ip_family: u8,
    pub cidr_prefix_len: u8,
    pub reserved2: [u8; 6],
    pub ip_cidr_addr_bytes: [u8; 16],
    pub date_days: i32,
    pub time_micros: i64,
    pub timestamptz_micros: i64,
    pub interval_months: i32,
    pub interval_days: i32,
    pub interval_micros: i64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct DdbWriteQueueMetrics {
    pub capacity: usize,
    pub current_depth: usize,
    pub admitted: u64,
    pub rejected: u64,
    pub timed_out: u64,
    pub canceled: u64,
    pub executed: u64,
    pub committed: u64,
    pub failed: u64,
    pub group_commit_batches: u64,
    pub group_commit_syncs: u64,
    pub group_commit_max_batch: u64,
    pub group_commit_commits_covered: u64,
    pub physical_syncs_saved: u64,
    pub total_queue_wait_ns: u64,
}

impl Default for DdbValue {
    fn default() -> Self {
        Self {
            tag: DdbValueTag::Null as u32,
            bool_value: 0,
            reserved0: [0; 7],
            int64_value: 0,
            float64_value: 0.0,
            decimal_scaled: 0,
            decimal_scale: 0,
            reserved1: [0; 7],
            data: ptr::null_mut(),
            len: 0,
            uuid_bytes: [0; 16],
            timestamp_micros: 0,
            enum_type_id: 0,
            enum_label_id: 0,
            ip_family: 0,
            cidr_prefix_len: 0,
            reserved2: [0; 6],
            ip_cidr_addr_bytes: [0; 16],
            date_days: 0,
            time_micros: 0,
            timestamptz_micros: 0,
            interval_months: 0,
            interval_days: 0,
            interval_micros: 0,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct DdbValueView {
    pub tag: u32,
    pub bool_value: u8,
    pub reserved0: [u8; 7],
    pub int64_value: i64,
    pub float64_value: f64,
    pub decimal_scaled: i64,
    pub decimal_scale: u8,
    pub reserved1: [u8; 7],
    pub data: *const u8,
    pub len: usize,
    pub uuid_bytes: [u8; 16],
    pub timestamp_micros: i64,
    pub enum_type_id: u64,
    pub enum_label_id: u64,
    pub ip_family: u8,
    pub cidr_prefix_len: u8,
    pub reserved2: [u8; 6],
    pub ip_cidr_addr_bytes: [u8; 16],
    pub date_days: i32,
    pub time_micros: i64,
    pub timestamptz_micros: i64,
    pub interval_months: i32,
    pub interval_days: i32,
    pub interval_micros: i64,
}

impl Default for DdbValueView {
    fn default() -> Self {
        Self {
            tag: DdbValueTag::Null as u32,
            bool_value: 0,
            reserved0: [0; 7],
            int64_value: 0,
            float64_value: 0.0,
            decimal_scaled: 0,
            decimal_scale: 0,
            reserved1: [0; 7],
            data: ptr::null(),
            len: 0,
            uuid_bytes: [0; 16],
            timestamp_micros: 0,
            enum_type_id: 0,
            enum_label_id: 0,
            ip_family: 0,
            cidr_prefix_len: 0,
            reserved2: [0; 6],
            ip_cidr_addr_bytes: [0; 16],
            date_days: 0,
            time_micros: 0,
            timestamptz_micros: 0,
            interval_months: 0,
            interval_days: 0,
            interval_micros: 0,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct DdbCompactBytes {
    pub data: *const u8,
    pub len: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct DdbCompactPair {
    pub first: u64,
    pub second: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct DdbCompactInterval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub union DdbCompactValueData {
    pub int64_value: i64,
    pub float64_value: f64,
    pub bytes: DdbCompactBytes,
    pub uuid_bytes: [u8; 16],
    pub pair: DdbCompactPair,
    pub interval: DdbCompactInterval,
    pub network: [u8; 16],
}

impl Default for DdbCompactValueData {
    fn default() -> Self {
        Self { int64_value: 0 }
    }
}

impl std::fmt::Debug for DdbCompactValueData {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("DdbCompactValueData(..)")
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct DdbCompactValue {
    pub tag: u32,
    pub bool_value: u8,
    pub decimal_scale: u8,
    pub ip_family_or_mac_len: u8,
    pub cidr_prefix_len: u8,
    pub value: DdbCompactValueData,
}

impl Default for DdbCompactValue {
    fn default() -> Self {
        Self {
            tag: DdbValueTag::Null as u32,
            bool_value: 0,
            decimal_scale: 0,
            ip_family_or_mac_len: 0,
            cidr_prefix_len: 0,
            value: DdbCompactValueData::default(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct DdbRowI64TextF64View {
    pub int64_value: i64,
    pub text_data: *const u8,
    pub text_len: usize,
    pub float64_value: f64,
}

impl Default for DdbRowI64TextF64View {
    fn default() -> Self {
        Self {
            int64_value: 0,
            text_data: ptr::null(),
            text_len: 0,
            float64_value: 0.0,
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct DbHandle {
    db: Db,
}

#[repr(C)]
#[derive(Debug)]
pub struct ResultHandle {
    result: QueryResult,
}

#[repr(C)]
#[derive(Debug)]
pub struct WatchHandle {
    watch: crate::WatchHandle,
}

#[repr(C)]
#[derive(Debug)]
pub struct StmtHandle {
    db: Db,
    sql: String,
    prepared: PreparedStatement,
    bindings: Vec<Value>,
    result: Option<QueryResult>,
    current_row: Option<usize>,
    next_row_index: usize,
    row_views: Vec<DdbValueView>,
    compact_row_views: Vec<DdbCompactValue>,
    row_i64_text_f64_views: Vec<DdbRowI64TextF64View>,
}

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
    static LAST_DIAGNOSTIC: RefCell<Option<DbDiagnostic>> = const { RefCell::new(None) };
}

fn ffi_boundary<F>(op: F) -> u32
where
    F: FnOnce() -> Result<()>,
{
    clear_last_error();
    match panic::catch_unwind(AssertUnwindSafe(op)) {
        Ok(Ok(())) => DDB_OK,
        Ok(Err(error)) => {
            set_last_error(error.to_string(), error.diagnostic());
            error.numeric_code()
        }
        Err(payload) => {
            let error = DbError::panic(panic_payload_message(payload));
            set_last_error(error.to_string(), error.diagnostic());
            DbErrorCode::Panic.as_u32()
        }
    }
}

fn ffi_cstr_boundary<F>(op: F) -> *const c_char
where
    F: FnOnce() -> *const c_char,
{
    match panic::catch_unwind(AssertUnwindSafe(op)) {
        Ok(value) => value,
        Err(payload) => {
            let error = DbError::panic(panic_payload_message(payload));
            set_last_error(error.to_string(), error.diagnostic());
            ptr::null()
        }
    }
}

fn clear_last_error() {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = None;
    });
    LAST_DIAGNOSTIC.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

fn set_last_error(message: String, mut diagnostic: DbDiagnostic) {
    let sanitized = message.replace('\0', " ");
    diagnostic.message = diagnostic.message.replace('\0', " ");
    let cstring =
        CString::new(sanitized).unwrap_or_else(|_| CString::new("invalid error").expect("literal"));
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = Some(cstring);
    });
    LAST_DIAGNOSTIC.with(|slot| {
        *slot.borrow_mut() = Some(diagnostic);
    });
}

fn set_internal_last_error(message: impl Into<String>) -> u32 {
    let error = DbError::internal_invariant(message.into());
    set_last_error(error.to_string(), error.diagnostic());
    DbErrorCode::Internal.as_u32()
}

fn panic_payload_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        format!("panic: {message}")
    } else if let Some(message) = payload.downcast_ref::<String>() {
        format!("panic: {message}")
    } else {
        "panic: non-string payload".to_string()
    }
}

fn cstring_from_string(value: String) -> Result<*mut c_char> {
    CString::new(value)
        .map(CString::into_raw)
        .map_err(|_| DbError::internal("string contains an interior NUL"))
}

fn out_ptr<'a, T>(ptr: *mut T, name: &str) -> Result<&'a mut T> {
    if ptr.is_null() {
        return Err(DbError::internal(format!("{name} must not be null")));
    }
    // SAFETY: null was checked above and the caller owns the out-parameter storage.
    Ok(unsafe { &mut *ptr })
}

fn ref_ptr<'a, T>(ptr: *const T, name: &str) -> Result<&'a T> {
    if ptr.is_null() {
        return Err(DbError::internal(format!("{name} must not be null")));
    }
    // SAFETY: null was checked above and the caller promises the pointer is valid for reads.
    Ok(unsafe { &*ptr })
}

fn handle_ref<'a, T>(ptr: *const T, name: &str) -> Result<&'a T> {
    ref_ptr(ptr, name)
}

fn handle_mut<'a, T>(ptr: *mut T, name: &str) -> Result<&'a mut T> {
    out_ptr(ptr, name)
}

fn c_string_arg<'a>(ptr: *const c_char, name: &str) -> Result<&'a CStr> {
    if ptr.is_null() {
        return Err(DbError::internal(format!("{name} must not be null")));
    }
    // SAFETY: null was checked above and the caller must pass a valid NUL-terminated string.
    Ok(unsafe { CStr::from_ptr(ptr) })
}

fn utf8_arg(ptr: *const c_char, name: &str) -> Result<String> {
    c_string_arg(ptr, name)?
        .to_str()
        .map(|value| value.to_string())
        .map_err(|error| DbError::sql(format!("{name} is not valid UTF-8: {error}")))
}

fn params_slice<'a>(params: *const DdbValue, params_len: usize) -> Result<&'a [DdbValue]> {
    if params.is_null() {
        if params_len == 0 {
            return Ok(&[]);
        }
        return Err(DbError::internal(
            "params pointer must not be null when params_len > 0",
        ));
    }
    // SAFETY: the caller provides a contiguous array of `params_len` values.
    Ok(unsafe { std::slice::from_raw_parts(params, params_len) })
}

fn ptr_slice<'a, T>(ptr: *const T, len: usize, name: &str) -> Result<&'a [T]> {
    if len == 0 {
        return Ok(&[]);
    }
    if ptr.is_null() {
        return Err(DbError::internal(format!(
            "{name} pointer must not be null when len > 0"
        )));
    }
    // SAFETY: the caller provides a contiguous buffer of `len` entries.
    Ok(unsafe { std::slice::from_raw_parts(ptr, len) })
}

fn value_from_ffi(value: &DdbValue) -> Result<Value> {
    match value.tag {
        x if x == DdbValueTag::Null as u32 => Ok(Value::Null),
        x if x == DdbValueTag::Int64 as u32 => Ok(Value::Int64(value.int64_value)),
        x if x == DdbValueTag::Float64 as u32 => Ok(Value::Float64(value.float64_value)),
        x if x == DdbValueTag::Bool as u32 => Ok(Value::Bool(value.bool_value != 0)),
        x if x == DdbValueTag::Text as u32 => {
            let bytes = borrowed_bytes(value.data.cast_const(), value.len)?;
            let text = std::str::from_utf8(bytes).map_err(|error| {
                DbError::sql(format!("TEXT parameter is not valid UTF-8: {error}"))
            })?;
            Ok(Value::Text(text.to_string()))
        }
        x if x == DdbValueTag::Blob as u32 => {
            let bytes = borrowed_bytes(value.data.cast_const(), value.len)?;
            Ok(Value::Blob(bytes.to_vec()))
        }
        x if x == DdbValueTag::Geometry as u32 => {
            let bytes = borrowed_bytes(value.data.cast_const(), value.len)?;
            Ok(Value::Geometry(bytes.to_vec()))
        }
        x if x == DdbValueTag::Geography as u32 => {
            let bytes = borrowed_bytes(value.data.cast_const(), value.len)?;
            Ok(Value::Geography(bytes.to_vec()))
        }
        x if x == DdbValueTag::Decimal as u32 => Ok(Value::Decimal {
            scaled: value.decimal_scaled,
            scale: value.decimal_scale,
        }),
        x if x == DdbValueTag::Uuid as u32 => Ok(Value::Uuid(value.uuid_bytes)),
        x if x == DdbValueTag::TimestampMicros as u32 => {
            Ok(Value::TimestampMicros(value.timestamp_micros))
        }
        x if x == DdbValueTag::Enum as u32 => Ok(Value::Enum {
            enum_type_id: value.enum_type_id,
            label_id: value.enum_label_id,
        }),
        x if x == DdbValueTag::IpAddr as u32 => Ok(Value::IpAddr {
            family: value.ip_family,
            addr: value.ip_cidr_addr_bytes,
        }),
        x if x == DdbValueTag::Cidr as u32 => Ok(Value::Cidr {
            family: value.ip_family,
            prefix_len: value.cidr_prefix_len,
            network: value.ip_cidr_addr_bytes,
        }),
        x if x == DdbValueTag::Date as u32 => Ok(Value::DateDays(value.date_days)),
        x if x == DdbValueTag::Time as u32 => Ok(Value::TimeMicros(value.time_micros)),
        x if x == DdbValueTag::TimestamptzMicros as u32 => {
            Ok(Value::TimestampTzMicros(value.timestamptz_micros))
        }
        x if x == DdbValueTag::Interval as u32 => Ok(Value::Interval {
            months: value.interval_months,
            days: value.interval_days,
            micros: value.interval_micros,
        }),
        x if x == DdbValueTag::MacAddr as u32 => {
            let len = value.ip_family;
            let copy_len = match len {
                crate::record::value::MACADDR_LEN_6 => 6,
                crate::record::value::MACADDR_LEN_8 => 8,
                _ => return Err(DbError::sql("invalid MACADDR parameter length")),
            };
            let mut bytes = [0_u8; 8];
            bytes[..copy_len].copy_from_slice(&value.ip_cidr_addr_bytes[..copy_len]);
            Ok(Value::MacAddr { len, bytes })
        }
        other => Err(DbError::sql(format!("unsupported DDB value tag {other}"))),
    }
}

fn borrowed_bytes<'a>(data: *const u8, len: usize) -> Result<&'a [u8]> {
    if len == 0 {
        return Ok(&[]);
    }
    if data.is_null() {
        return Err(DbError::internal(
            "buffer pointer must not be null when len > 0",
        ));
    }
    // SAFETY: the caller provides a contiguous buffer of `len` bytes.
    Ok(unsafe { std::slice::from_raw_parts(data, len) })
}

fn value_tag_owns_bytes(tag: u32) -> bool {
    tag == DdbValueTag::Text as u32
        || tag == DdbValueTag::Blob as u32
        || tag == DdbValueTag::Geometry as u32
        || tag == DdbValueTag::Geography as u32
}

fn fill_ffi_value(out: &mut DdbValue, value: &Value) {
    if value_tag_owns_bytes(out.tag) {
        free_owned_bytes(out.data, out.len);
    }
    ddb_value_reset(out);
    if fill_semantic_ffi_value(out, value) {
        return;
    }
    match value {
        Value::Null => out.tag = DdbValueTag::Null as u32,
        Value::Int64(inner) => {
            out.tag = DdbValueTag::Int64 as u32;
            out.int64_value = *inner;
        }
        Value::Float64(inner) => {
            out.tag = DdbValueTag::Float64 as u32;
            out.float64_value = *inner;
        }
        Value::Bool(inner) => {
            out.tag = DdbValueTag::Bool as u32;
            out.bool_value = u8::from(*inner);
        }
        Value::Text(inner) => {
            out.tag = DdbValueTag::Text as u32;
            out.data = owned_bytes(inner.as_bytes().to_vec());
            out.len = inner.len();
        }
        Value::Blob(inner) => {
            out.tag = DdbValueTag::Blob as u32;
            out.data = owned_bytes(inner.clone());
            out.len = inner.len();
        }
        Value::Geometry(inner) => {
            out.tag = DdbValueTag::Geometry as u32;
            out.data = owned_bytes(inner.clone());
            out.len = inner.len();
        }
        Value::Geography(inner) => {
            out.tag = DdbValueTag::Geography as u32;
            out.data = owned_bytes(inner.clone());
            out.len = inner.len();
        }
        Value::Decimal { scaled, scale } => {
            out.tag = DdbValueTag::Decimal as u32;
            out.decimal_scaled = *scaled;
            out.decimal_scale = *scale;
        }
        Value::Uuid(inner) => {
            out.tag = DdbValueTag::Uuid as u32;
            out.uuid_bytes = *inner;
        }
        Value::TimestampMicros(inner) => {
            out.tag = DdbValueTag::TimestampMicros as u32;
            out.timestamp_micros = *inner;
        }
        Value::Enum { .. }
        | Value::IpAddr { .. }
        | Value::Cidr { .. }
        | Value::MacAddr { .. }
        | Value::DateDays(_)
        | Value::TimeMicros(_)
        | Value::TimestampTzMicros(_)
        | Value::Interval { .. } => {
            unreachable!("semantic values are handled before scalar C ABI fill")
        }
    }
}

fn fill_ffi_value_view(out: &mut DdbValueView, value: &Value) {
    if fill_semantic_ffi_value_view(out, value) {
        return;
    }
    match value {
        Value::Null => out.tag = DdbValueTag::Null as u32,
        Value::Int64(inner) => {
            out.tag = DdbValueTag::Int64 as u32;
            out.int64_value = *inner;
        }
        Value::Float64(inner) => {
            out.tag = DdbValueTag::Float64 as u32;
            out.float64_value = *inner;
        }
        Value::Bool(inner) => {
            out.tag = DdbValueTag::Bool as u32;
            out.bool_value = u8::from(*inner);
        }
        Value::Text(inner) => {
            out.tag = DdbValueTag::Text as u32;
            out.data = inner.as_bytes().as_ptr();
            out.len = inner.len();
        }
        Value::Blob(inner) => {
            out.tag = DdbValueTag::Blob as u32;
            out.data = inner.as_ptr();
            out.len = inner.len();
        }
        Value::Geometry(inner) => {
            out.tag = DdbValueTag::Geometry as u32;
            out.data = inner.as_ptr();
            out.len = inner.len();
        }
        Value::Geography(inner) => {
            out.tag = DdbValueTag::Geography as u32;
            out.data = inner.as_ptr();
            out.len = inner.len();
        }
        Value::Decimal { scaled, scale } => {
            out.tag = DdbValueTag::Decimal as u32;
            out.decimal_scaled = *scaled;
            out.decimal_scale = *scale;
        }
        Value::Uuid(inner) => {
            out.tag = DdbValueTag::Uuid as u32;
            out.uuid_bytes = *inner;
        }
        Value::TimestampMicros(inner) => {
            out.tag = DdbValueTag::TimestampMicros as u32;
            out.timestamp_micros = *inner;
        }
        Value::Enum { .. }
        | Value::IpAddr { .. }
        | Value::Cidr { .. }
        | Value::MacAddr { .. }
        | Value::DateDays(_)
        | Value::TimeMicros(_)
        | Value::TimestampTzMicros(_)
        | Value::Interval { .. } => {
            unreachable!("semantic values are handled before scalar C ABI view fill")
        }
    }
}

fn fill_semantic_ffi_value(_out: &mut DdbValue, _value: &Value) -> bool {
    match _value {
        Value::Enum {
            enum_type_id,
            label_id,
        } => {
            _out.tag = DdbValueTag::Enum as u32;
            _out.enum_type_id = *enum_type_id;
            _out.enum_label_id = *label_id;
            true
        }
        Value::IpAddr { family, addr } => {
            _out.tag = DdbValueTag::IpAddr as u32;
            _out.ip_family = *family;
            _out.ip_cidr_addr_bytes = *addr;
            true
        }
        Value::Cidr {
            family,
            prefix_len,
            network,
        } => {
            _out.tag = DdbValueTag::Cidr as u32;
            _out.ip_family = *family;
            _out.cidr_prefix_len = *prefix_len;
            _out.ip_cidr_addr_bytes = *network;
            true
        }
        Value::MacAddr { len, bytes } => {
            _out.tag = DdbValueTag::MacAddr as u32;
            _out.ip_family = *len;
            _out.ip_cidr_addr_bytes[..8].copy_from_slice(bytes);
            true
        }
        Value::DateDays(days) => {
            _out.tag = DdbValueTag::Date as u32;
            _out.date_days = *days;
            true
        }
        Value::TimeMicros(micros) => {
            _out.tag = DdbValueTag::Time as u32;
            _out.time_micros = *micros;
            true
        }
        Value::TimestampTzMicros(micros) => {
            _out.tag = DdbValueTag::TimestamptzMicros as u32;
            _out.timestamptz_micros = *micros;
            true
        }
        Value::Interval {
            months,
            days,
            micros,
        } => {
            _out.tag = DdbValueTag::Interval as u32;
            _out.interval_months = *months;
            _out.interval_days = *days;
            _out.interval_micros = *micros;
            true
        }
        _ => false,
    }
}

fn fill_semantic_ffi_value_view(_out: &mut DdbValueView, _value: &Value) -> bool {
    match _value {
        Value::Enum {
            enum_type_id,
            label_id,
        } => {
            _out.tag = DdbValueTag::Enum as u32;
            _out.enum_type_id = *enum_type_id;
            _out.enum_label_id = *label_id;
            true
        }
        Value::IpAddr { family, addr } => {
            _out.tag = DdbValueTag::IpAddr as u32;
            _out.ip_family = *family;
            _out.ip_cidr_addr_bytes = *addr;
            true
        }
        Value::Cidr {
            family,
            prefix_len,
            network,
        } => {
            _out.tag = DdbValueTag::Cidr as u32;
            _out.ip_family = *family;
            _out.cidr_prefix_len = *prefix_len;
            _out.ip_cidr_addr_bytes = *network;
            true
        }
        Value::MacAddr { len, bytes } => {
            _out.tag = DdbValueTag::MacAddr as u32;
            _out.ip_family = *len;
            _out.ip_cidr_addr_bytes[..8].copy_from_slice(bytes);
            true
        }
        Value::DateDays(days) => {
            _out.tag = DdbValueTag::Date as u32;
            _out.date_days = *days;
            true
        }
        Value::TimeMicros(micros) => {
            _out.tag = DdbValueTag::Time as u32;
            _out.time_micros = *micros;
            true
        }
        Value::TimestampTzMicros(micros) => {
            _out.tag = DdbValueTag::TimestamptzMicros as u32;
            _out.timestamptz_micros = *micros;
            true
        }
        Value::Interval {
            months,
            days,
            micros,
        } => {
            _out.tag = DdbValueTag::Interval as u32;
            _out.interval_months = *months;
            _out.interval_days = *days;
            _out.interval_micros = *micros;
            true
        }
        _ => false,
    }
}

fn populate_stmt_row_views(stmt: &mut StmtHandle) -> Result<()> {
    let result = stmt
        .result
        .as_ref()
        .ok_or_else(|| DbError::sql("statement has not been executed yet"))?;
    let row_index = stmt
        .current_row
        .ok_or_else(|| DbError::sql("statement is not positioned on a row"))?;
    let row = result
        .rows()
        .get(row_index)
        .ok_or_else(|| DbError::internal("statement row cursor is out of bounds"))?;
    let values = row.values();

    stmt.row_views.resize(values.len(), DdbValueView::default());
    for (idx, value) in values.iter().enumerate() {
        fill_ffi_value_view(&mut stmt.row_views[idx], value);
    }
    Ok(())
}

fn populate_all_stmt_row_views(stmt: &mut StmtHandle) -> Result<(usize, usize)> {
    let result = stmt
        .result
        .as_ref()
        .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?;
    let total_rows = result.rows().len();
    let col_count = result.columns().len();
    if total_rows == 0 {
        stmt.current_row = None;
        stmt.next_row_index = 0;
        stmt.row_views.clear();
        return Ok((0, col_count));
    }
    stmt.row_views.resize(
        total_rows.saturating_mul(col_count),
        DdbValueView::default(),
    );
    for row_index in 0..total_rows {
        let row = result
            .rows()
            .get(row_index)
            .ok_or_else(|| DbError::internal("statement row cursor is out of bounds"))?;
        for (column_index, value) in row.values().iter().enumerate() {
            let view_index = row_index
                .saturating_mul(col_count)
                .saturating_add(column_index);
            fill_ffi_value_view(&mut stmt.row_views[view_index], value);
        }
    }
    stmt.current_row = Some(total_rows - 1);
    stmt.next_row_index = total_rows;
    Ok((total_rows, col_count))
}

fn fill_compact_value(out: &mut DdbCompactValue, value: &Value) {
    *out = DdbCompactValue::default();
    match value {
        Value::Null => {}
        Value::Int64(inner) => {
            out.tag = DdbValueTag::Int64 as u32;
            out.value.int64_value = *inner;
        }
        Value::Float64(inner) => {
            out.tag = DdbValueTag::Float64 as u32;
            out.value.float64_value = *inner;
        }
        Value::Bool(inner) => {
            out.tag = DdbValueTag::Bool as u32;
            out.bool_value = u8::from(*inner);
        }
        Value::Text(inner) => {
            out.tag = DdbValueTag::Text as u32;
            out.value.bytes = DdbCompactBytes {
                data: inner.as_bytes().as_ptr(),
                len: inner.len(),
            };
        }
        Value::Blob(inner) => {
            out.tag = DdbValueTag::Blob as u32;
            out.value.bytes = DdbCompactBytes {
                data: inner.as_ptr(),
                len: inner.len(),
            };
        }
        Value::Geometry(inner) => {
            out.tag = DdbValueTag::Geometry as u32;
            out.value.bytes = DdbCompactBytes {
                data: inner.as_ptr(),
                len: inner.len(),
            };
        }
        Value::Geography(inner) => {
            out.tag = DdbValueTag::Geography as u32;
            out.value.bytes = DdbCompactBytes {
                data: inner.as_ptr(),
                len: inner.len(),
            };
        }
        Value::Decimal { scaled, scale } => {
            out.tag = DdbValueTag::Decimal as u32;
            out.decimal_scale = *scale;
            out.value.int64_value = *scaled;
        }
        Value::Uuid(inner) => {
            out.tag = DdbValueTag::Uuid as u32;
            out.value.uuid_bytes = *inner;
        }
        Value::TimestampMicros(inner) => {
            out.tag = DdbValueTag::TimestampMicros as u32;
            out.value.int64_value = *inner;
        }
        Value::Enum {
            enum_type_id,
            label_id,
        } => {
            out.tag = DdbValueTag::Enum as u32;
            out.value.pair = DdbCompactPair {
                first: *enum_type_id,
                second: *label_id,
            };
        }
        Value::IpAddr { family, addr } => {
            out.tag = DdbValueTag::IpAddr as u32;
            out.ip_family_or_mac_len = *family;
            out.value.network = *addr;
        }
        Value::Cidr {
            family,
            prefix_len,
            network,
        } => {
            out.tag = DdbValueTag::Cidr as u32;
            out.ip_family_or_mac_len = *family;
            out.cidr_prefix_len = *prefix_len;
            out.value.network = *network;
        }
        Value::MacAddr { len, bytes } => {
            out.tag = DdbValueTag::MacAddr as u32;
            out.ip_family_or_mac_len = *len;
            let mut network = [0_u8; 16];
            network[..8].copy_from_slice(bytes);
            out.value.network = network;
        }
        Value::DateDays(inner) => {
            out.tag = DdbValueTag::Date as u32;
            out.value.int64_value = i64::from(*inner);
        }
        Value::TimeMicros(inner) => {
            out.tag = DdbValueTag::Time as u32;
            out.value.int64_value = *inner;
        }
        Value::TimestampTzMicros(inner) => {
            out.tag = DdbValueTag::TimestamptzMicros as u32;
            out.value.int64_value = *inner;
        }
        Value::Interval {
            months,
            days,
            micros,
        } => {
            out.tag = DdbValueTag::Interval as u32;
            out.value.interval = DdbCompactInterval {
                months: *months,
                days: *days,
                micros: *micros,
            };
        }
    }
}

fn populate_all_stmt_compact_row_views(stmt: &mut StmtHandle) -> Result<(usize, usize)> {
    let result = stmt
        .result
        .as_ref()
        .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?;
    let total_rows = result.rows().len();
    let col_count = result.columns().len();
    if total_rows == 0 {
        stmt.current_row = None;
        stmt.next_row_index = 0;
        stmt.compact_row_views.clear();
        return Ok((0, col_count));
    }
    stmt.compact_row_views.resize(
        total_rows.saturating_mul(col_count),
        DdbCompactValue::default(),
    );
    for row_index in 0..total_rows {
        let row = result
            .rows()
            .get(row_index)
            .ok_or_else(|| DbError::internal("statement row cursor is out of bounds"))?;
        for (column_index, value) in row.values().iter().enumerate() {
            let view_index = row_index
                .saturating_mul(col_count)
                .saturating_add(column_index);
            fill_compact_value(&mut stmt.compact_row_views[view_index], value);
        }
    }
    stmt.current_row = Some(total_rows - 1);
    stmt.next_row_index = total_rows;
    Ok((total_rows, col_count))
}

fn row_i64_text_f64_view(result: &QueryResult, row_index: usize) -> Result<DdbRowI64TextF64View> {
    let row = result
        .rows()
        .get(row_index)
        .ok_or_else(|| DbError::internal("statement row cursor is out of bounds"))?;
    let values = row.values();
    if values.len() != 3 {
        return Err(DbError::sql(
            "statement row shape is not compatible with INT64/TEXT/FLOAT64 view",
        ));
    }
    match (&values[0], &values[1], &values[2]) {
        (Value::Int64(id), Value::Text(text), Value::Float64(number)) => Ok(DdbRowI64TextF64View {
            int64_value: *id,
            text_data: text.as_bytes().as_ptr(),
            text_len: text.len(),
            float64_value: *number,
        }),
        _ => Err(DbError::sql(
            "statement row shape is not compatible with INT64/TEXT/FLOAT64 view",
        )),
    }
}

fn populate_stmt_i64_text_f64_row_views(
    stmt: &mut StmtHandle,
    start_index: usize,
    row_count: usize,
) -> Result<()> {
    let result = stmt
        .result
        .as_ref()
        .ok_or_else(|| DbError::sql("statement has not been executed yet"))?;
    stmt.row_i64_text_f64_views.clear();
    stmt.row_i64_text_f64_views.reserve(row_count);
    for row_offset in 0..row_count {
        stmt.row_i64_text_f64_views
            .push(row_i64_text_f64_view(result, start_index + row_offset)?);
    }
    Ok(())
}

fn execute_stmt_if_needed(stmt: &mut StmtHandle) -> Result<()> {
    if stmt.result.is_some() {
        return Ok(());
    }

    let execute = || stmt.prepared.execute(&stmt.bindings);
    match execute() {
        Ok(result) => {
            stmt.result = Some(result);
            stmt.current_row = None;
            stmt.next_row_index = 0;
            Ok(())
        }
        Err(DbError::Sql { message }) if message.contains("schema changed") => {
            stmt.prepared = stmt.db.prepare(&stmt.sql)?;
            let result = stmt.prepared.execute(&stmt.bindings)?;
            stmt.result = Some(result);
            stmt.current_row = None;
            stmt.next_row_index = 0;
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn invalidate_stmt_result(stmt: &mut StmtHandle) {
    stmt.result = None;
    stmt.current_row = None;
    stmt.next_row_index = 0;
    stmt.row_views.clear();
    stmt.compact_row_views.clear();
    stmt.row_i64_text_f64_views.clear();
}

/// Assigns a core FFI parameter (`Null`, `Int64`, `Float64`, `Bool`, `Text`,
/// `Blob`) into an existing `Value` slot, reusing `String`/`Vec<u8>` heap
/// capacity when possible.
fn assign_core_ddb_value_slot(slot: &mut Value, value: &DdbValue) -> Result<()> {
    match value.tag {
        tag if tag == DdbValueTag::Null as u32 => *slot = Value::Null,
        tag if tag == DdbValueTag::Int64 as u32 => *slot = Value::Int64(value.int64_value),
        tag if tag == DdbValueTag::Float64 as u32 => *slot = Value::Float64(value.float64_value),
        tag if tag == DdbValueTag::Bool as u32 => *slot = Value::Bool(value.bool_value != 0),
        tag if tag == DdbValueTag::Text as u32 => {
            let bytes = borrowed_bytes(value.data.cast_const(), value.len)?;
            let text = std::str::from_utf8(bytes).map_err(|error| {
                DbError::sql(format!("TEXT parameter is not valid UTF-8: {error}"))
            })?;
            if let Value::Text(existing) = slot {
                existing.clear();
                existing.push_str(text);
            } else {
                *slot = Value::Text(text.to_string());
            }
        }
        tag if tag == DdbValueTag::Blob as u32 => {
            let bytes = borrowed_bytes(value.data.cast_const(), value.len)?;
            if let Value::Blob(existing) = slot {
                existing.clear();
                existing.extend_from_slice(bytes);
            } else {
                *slot = Value::Blob(bytes.to_vec());
            }
        }
        other => {
            return Err(DbError::internal(format!(
                "unsupported mixed-row parameter tag {other}"
            )));
        }
    }
    Ok(())
}

fn step_stmt_row_view_outputs(
    stmt: &mut StmtHandle,
    out_values: *mut *const DdbValueView,
    out_columns: *mut usize,
    out_has_row: *mut u8,
) -> Result<()> {
    let row_count = stmt
        .result
        .as_ref()
        .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?
        .rows()
        .len();
    if stmt.next_row_index >= row_count {
        stmt.current_row = None;
        *out_ptr(out_has_row, "out_has_row")? = 0;
        *out_ptr(out_columns, "out_columns")? = 0;
        *out_ptr(out_values, "out_values")? = ptr::null();
        return Ok(());
    }

    stmt.current_row = Some(stmt.next_row_index);
    stmt.next_row_index += 1;
    populate_stmt_row_views(stmt)?;

    *out_ptr(out_has_row, "out_has_row")? = 1;
    *out_ptr(out_columns, "out_columns")? = stmt.row_views.len();
    *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
        ptr::null()
    } else {
        stmt.row_views.as_ptr()
    };
    Ok(())
}

fn ensure_stmt_binding_slot(stmt: &mut StmtHandle, index_1_based: usize) -> Result<usize> {
    if index_1_based == 0 {
        return Err(DbError::sql("statement parameter indexes are 1-based"));
    }
    let slot = index_1_based - 1;
    if stmt.bindings.len() <= slot {
        stmt.bindings.resize(slot + 1, Value::Null);
    }
    Ok(slot)
}

fn stmt_current_value(stmt: &StmtHandle, column_index: usize) -> Result<&Value> {
    let result = stmt
        .result
        .as_ref()
        .ok_or_else(|| DbError::sql("statement has not been executed yet"))?;
    let row_index = stmt
        .current_row
        .ok_or_else(|| DbError::sql("statement is not positioned on a row"))?;
    let row = result
        .rows()
        .get(row_index)
        .ok_or_else(|| DbError::internal("statement row cursor is out of bounds"))?;
    row.values()
        .get(column_index)
        .ok_or_else(|| DbError::sql(format!("column index {column_index} is out of bounds")))
}

fn owned_bytes(bytes: Vec<u8>) -> *mut u8 {
    if bytes.is_empty() {
        return ptr::null_mut();
    }
    let len = bytes.len();
    let boxed = bytes.into_boxed_slice();
    let raw = Box::into_raw(boxed);
    let raw_u8 = raw.cast::<u8>();
    debug_assert!(!raw_u8.is_null() || len == 0);
    raw_u8
}

fn free_owned_bytes(data: *mut u8, len: usize) {
    if data.is_null() || len == 0 {
        return;
    }
    // SAFETY: `data` was allocated from `owned_bytes` with exactly `len` bytes.
    unsafe {
        let slice = ptr::slice_from_raw_parts_mut(data, len);
        drop(Box::from_raw(slice));
    }
}

fn ddb_value_reset(value: &mut DdbValue) {
    *value = DdbValue::default();
}

fn to_json_string<T: serde::Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|error| {
        DbError::internal(format!("failed to serialize metadata to JSON: {}", error))
    })
}

fn sync_request_root(request_json: &str) -> Result<serde_json::Value> {
    serde_json::from_str(request_json)
        .map_err(|error| DbError::sql(format!("invalid sync JSON request: {error}")))
}

fn watch_request_root(request_json: &str) -> Result<serde_json::Value> {
    serde_json::from_str(request_json)
        .map_err(|error| DbError::sql(format!("invalid watch JSON request: {error}")))
}

fn watch_request_object(
    request: &serde_json::Value,
) -> Result<&serde_json::Map<String, serde_json::Value>> {
    request
        .as_object()
        .ok_or_else(|| DbError::sql("watch JSON request must be an object"))
}

fn watch_string_list(
    request: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Result<Vec<String>> {
    match request.get(field) {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(values)) => values
            .iter()
            .map(|value| match value {
                serde_json::Value::String(value) => Ok(value.clone()),
                other => Err(DbError::sql(format!(
                    "watch field '{field}' must contain strings, got {other}"
                ))),
            })
            .collect(),
        Some(other) => Err(DbError::sql(format!(
            "watch field '{field}' must be an array of strings, got {other}"
        ))),
    }
}

fn watch_string_field(
    request: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Result<String> {
    match request.get(field) {
        Some(serde_json::Value::String(value)) => Ok(value.clone()),
        Some(other) => Err(DbError::sql(format!(
            "watch field '{field}' must be a string, got {other}"
        ))),
        None => Err(DbError::sql(format!("watch field '{field}' is required"))),
    }
}

fn watch_optional_usize(
    request: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Result<Option<usize>> {
    match request.get(field) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(value)) => value
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .map(Some)
            .ok_or_else(|| DbError::sql(format!("watch field '{field}' must fit in usize"))),
        Some(other) => Err(DbError::sql(format!(
            "watch field '{field}' must be an unsigned integer, got {other}"
        ))),
    }
}

fn watch_optional_bool(
    request: &serde_json::Map<String, serde_json::Value>,
    field: &str,
    default: bool,
) -> Result<bool> {
    match request.get(field) {
        None | Some(serde_json::Value::Null) => Ok(default),
        Some(serde_json::Value::Bool(value)) => Ok(*value),
        Some(other) => Err(DbError::sql(format!(
            "watch field '{field}' must be a bool, got {other}"
        ))),
    }
}

fn watch_optional_json(
    request: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Option<serde_json::Value> {
    request.get(field).filter(|value| !value.is_null()).cloned()
}

fn watch_params(request: &serde_json::Map<String, serde_json::Value>) -> Result<Vec<Value>> {
    match request.get("params") {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(values)) => values.iter().map(value_from_json).collect(),
        Some(other) => Err(DbError::sql(format!(
            "watch field 'params' must be an array, got {other}"
        ))),
    }
}

fn value_from_json(value: &serde_json::Value) -> Result<Value> {
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(value) => Ok(Value::Bool(*value)),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Ok(Value::Int64(value))
            } else if let Some(value) = value.as_f64() {
                Ok(Value::Float64(value))
            } else {
                Err(DbError::sql("JSON number cannot be represented"))
            }
        }
        serde_json::Value::String(value) => Ok(Value::Text(value.clone())),
        other => Err(DbError::sql(format!(
            "watch params support null, bool, number, and string values; got {other}"
        ))),
    }
}

fn sync_request_object<'a>(
    request: &'a serde_json::Value,
    op: &str,
) -> Result<&'a serde_json::Map<String, serde_json::Value>> {
    request
        .as_object()
        .ok_or_else(|| DbError::sql(format!("sync request for op '{op}' must be a JSON object")))
}

fn sync_request_field<'a>(
    request: &'a serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<&'a serde_json::Value> {
    request.get(field).ok_or_else(|| {
        DbError::sql(format!(
            "sync request for op '{op}' is missing field '{field}'"
        ))
    })
}

fn sync_request_op(request: &serde_json::Map<String, serde_json::Value>) -> Result<String> {
    match request.get("op") {
        Some(serde_json::Value::String(value)) => Ok(value.clone()),
        Some(serde_json::Value::Null) | None => {
            Err(DbError::sql("sync request is missing field 'op'"))
        }
        Some(other) => Err(DbError::sql(format!(
            "sync request field 'op' must be a string, got {other}"
        ))),
    }
}

fn sync_request_string_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<String> {
    match sync_request_field(request, op, field)? {
        serde_json::Value::String(value) => Ok(value.clone()),
        serde_json::Value::Null => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be a string"
        ))),
        other => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be a string, got {other}"
        ))),
    }
}

fn sync_request_optional_string_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<Option<String>> {
    match request.get(field) {
        None => Ok(None),
        Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
        Some(other) => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be null or a string, got {other}"
        ))),
    }
}

fn sync_request_bool_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<bool> {
    match sync_request_field(request, op, field)? {
        serde_json::Value::Bool(value) => Ok(*value),
        other => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be a boolean, got {other}"
        ))),
    }
}

fn sync_request_u64_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<u64> {
    match sync_request_field(request, op, field)? {
        serde_json::Value::Number(number) => number.as_u64().ok_or_else(|| {
            DbError::sql(format!(
                "sync request field '{field}' for op '{op}' must be an unsigned integer"
            ))
        }),
        other => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be an unsigned integer, got {other}"
        ))),
    }
}

fn sync_request_i64_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<i64> {
    match sync_request_field(request, op, field)? {
        serde_json::Value::Number(number) => number.as_i64().ok_or_else(|| {
            DbError::sql(format!(
                "sync request field '{field}' for op '{op}' must be a signed integer"
            ))
        }),
        other => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be a signed integer, got {other}"
        ))),
    }
}

fn sync_request_usize_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<usize> {
    let value = sync_request_u64_field(request, op, field)?;
    usize::try_from(value).map_err(|_| {
        DbError::sql(format!(
            "sync request field '{field}' for op '{op}' is too large"
        ))
    })
}

fn sync_request_string_list_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<Vec<String>> {
    let value = sync_request_field(request, op, field)?;
    let Some(items) = value.as_array() else {
        return Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be an array of strings"
        )));
    };
    items
        .iter()
        .enumerate()
        .map(|(index, item)| match item {
            serde_json::Value::String(value) => Ok(value.clone()),
            other => Err(DbError::sql(format!(
                "sync request field '{field}' for op '{op}' must contain only strings; item {index} was {other}"
            ))),
        })
        .collect()
}

fn sync_request_optional_string_list_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<Vec<String>> {
    match request.get(field) {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(_)) => sync_request_string_list_field(request, op, field),
        Some(other) => Err(DbError::sql(format!(
            "sync request field '{field}' for op '{op}' must be null or an array of strings, got {other}"
        ))),
    }
}

fn sync_request_json_value_field(
    request: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    field: &str,
) -> Result<serde_json::Value> {
    Ok(sync_request_field(request, op, field)?.clone())
}

fn sync_json_response<T: serde::Serialize>(value: &T) -> Result<*mut c_char> {
    cstring_from_string(to_json_string(value)?)
}

fn sync_to_value<T: serde::Serialize>(value: T) -> Result<serde_json::Value> {
    serde_json::to_value(value).map_err(|error| {
        DbError::internal(format!("failed to serialize sync JSON response: {error}"))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_abi_version() -> u32 {
    DDB_ABI_VERSION
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_version() -> *const c_char {
    static VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\0");
    ffi_cstr_boundary(|| VERSION.as_ptr().cast())
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_last_error_message() -> *const c_char {
    ffi_cstr_boundary(|| {
        LAST_ERROR.with(|slot| {
            slot.borrow()
                .as_ref()
                .map_or(ptr::null(), |value| value.as_ptr())
        })
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_last_error_json(out_json: *mut *mut c_char) -> u32 {
    match panic::catch_unwind(AssertUnwindSafe(|| {
        if out_json.is_null() {
            return set_internal_last_error("out_json pointer is null");
        }

        // SAFETY: `out_json` was checked for null and is caller-owned output
        // storage for this C ABI function. We only write either null or an
        // owned CString pointer created by `CString::into_raw`.
        unsafe {
            *out_json = ptr::null_mut();
        }

        let diagnostic = LAST_DIAGNOSTIC.with(|slot| slot.borrow().clone());
        let Some(diagnostic) = diagnostic else {
            return DDB_OK;
        };

        let json = match diagnostic.to_json() {
            Ok(json) => json,
            Err(error) => {
                return set_internal_last_error(format!(
                    "failed to serialize last error diagnostic: {error}"
                ));
            }
        };
        let cstring = match CString::new(json) {
            Ok(value) => value,
            Err(_) => {
                return set_internal_last_error(
                    "serialized last error diagnostic contained an interior nul byte",
                );
            }
        };

        // SAFETY: `out_json` is still the same validated output pointer; the
        // raw CString becomes caller-owned and must be released with
        // `ddb_string_free`.
        unsafe {
            *out_json = cstring.into_raw();
        }
        DDB_OK
    })) {
        Ok(status) => status,
        Err(payload) => {
            let error = DbError::panic(panic_payload_message(payload));
            set_last_error(error.to_string(), error.diagnostic());
            DbErrorCode::Panic.as_u32()
        }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_value_init(value: *mut DdbValue) -> u32 {
    ffi_boundary(|| {
        *out_ptr(value, "value")? = DdbValue::default();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_value_dispose(value: *mut DdbValue) -> u32 {
    ffi_boundary(|| {
        let value = out_ptr(value, "value")?;
        if value_tag_owns_bytes(value.tag) {
            free_owned_bytes(value.data, value.len);
        }
        ddb_value_reset(value);
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Frees a string previously returned by this API.
///
/// Call `ddb_string_free` exactly once for each successful string-returning
/// call. Failing to free the string leaks that allocation until process exit.
/// Do not call `ddb_string_free` concurrently from multiple threads on the
/// same pointer.
pub extern "C" fn ddb_string_free(value: *mut *mut c_char) -> u32 {
    ffi_boundary(|| {
        let value = out_ptr(value, "value")?;
        if (*value).is_null() {
            return Ok(());
        }
        // SAFETY: pointer was created by `CString::into_raw` in this module.
        unsafe {
            drop(CString::from_raw(*value));
        }
        *value = ptr::null_mut();
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Creates a database and transfers ownership of the returned handle to the
/// caller.
///
/// Call `ddb_db_free` exactly once for each successful `ddb_db_create` call.
/// The handle retains references to internal database state; failing to free
/// it leaks that state until process exit. Do not call `ddb_db_free`
/// concurrently from multiple threads on the same handle.
pub extern "C" fn ddb_db_create(path: *const c_char, out_db: *mut *mut DbHandle) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        let handle = Box::new(DbHandle {
            db: Db::create(path, DbConfig::default())?,
        });
        *out_ptr(out_db, "out_db")? = Box::into_raw(handle);
        Ok(())
    })
}

fn parse_bool_option(value: &str, key: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(DbError::sql(format!(
            "invalid boolean value for option {key}: {value}"
        ))),
    }
}

fn parse_process_coordination_option(value: &str) -> Result<ProcessCoordinationMode> {
    match value.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(ProcessCoordinationMode::Auto),
        "required" => Ok(ProcessCoordinationMode::Required),
        "single_process_unsafe" | "off" => Ok(ProcessCoordinationMode::SingleProcessUnsafe),
        _ => Err(DbError::sql(format!(
            "invalid process_coordination value: {value}"
        ))),
    }
}

fn parse_wal_sync_mode_option(value: &str, key: &str) -> Result<WalSyncMode> {
    match value.trim().to_ascii_lowercase().as_str() {
        "full" => Ok(WalSyncMode::Full),
        "normal" => Ok(WalSyncMode::Normal),
        other if other.starts_with("async_commit") => {
            let interval_ms = other
                .strip_prefix("async_commit")
                .and_then(|rest| rest.trim().strip_prefix(':'))
                .and_then(|rest| rest.trim().parse::<u32>().ok())
                .filter(|ms| *ms >= 1)
                .ok_or_else(|| {
                    DbError::sql(format!(
                        "invalid {key} async_commit value; expected async_commit:<ms>= {value}"
                    ))
                })?;
            Ok(WalSyncMode::AsyncCommit { interval_ms })
        }
        _ => Err(DbError::sql(format!("invalid {key} value: {value}"))),
    }
}

fn parse_u32_option(value: &str, key: &str) -> Result<u32> {
    value.trim().parse::<u32>().map_err(|_| {
        DbError::sql(format!(
            "invalid unsigned integer value for option {key}: {value}"
        ))
    })
}

fn parse_u64_option(value: &str, key: &str) -> Result<u64> {
    value.trim().parse::<u64>().map_err(|_| {
        DbError::sql(format!(
            "invalid unsigned integer value for option {key}: {value}"
        ))
    })
}

fn parse_usize_option(value: &str, key: &str) -> Result<usize> {
    value.trim().parse::<usize>().map_err(|_| {
        DbError::sql(format!(
            "invalid unsigned integer value for option {key}: {value}"
        ))
    })
}

fn parse_hex_option(value: &str, key: &str) -> Result<Vec<u8>> {
    let value = value.trim();
    if value.is_empty() || !value.len().is_multiple_of(2) {
        return Err(DbError::sql(format!(
            "invalid hex value for option {key}: expected an even number of hex digits"
        )));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for chunk in value.as_bytes().as_chunks::<2>().0 {
        let pair = std::str::from_utf8(chunk)
            .map_err(|_| DbError::sql(format!("invalid hex value for option {key}")))?;
        bytes.push(
            u8::from_str_radix(pair, 16)
                .map_err(|_| DbError::sql(format!("invalid hex value for option {key}")))?,
        );
    }
    Ok(bytes)
}

fn parse_cache_size_mb_option(value: &str, page_size: u32) -> Result<usize> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(DbError::sql("cache_size option requires a value"));
    }

    let lower = trimmed.to_ascii_lowercase();
    if let Some(number) = lower.strip_suffix("mb").or_else(|| lower.strip_suffix("m")) {
        return number
            .trim()
            .parse::<usize>()
            .map_err(|_| DbError::sql(format!("invalid cache_size value: {value}")));
    }
    if let Some(number) = lower.strip_suffix("gb").or_else(|| lower.strip_suffix("g")) {
        let gb = number
            .trim()
            .parse::<usize>()
            .map_err(|_| DbError::sql(format!("invalid cache_size value: {value}")))?;
        return gb
            .checked_mul(1024)
            .ok_or_else(|| DbError::sql(format!("cache_size value is too large: {value}")));
    }

    let pages = lower
        .parse::<usize>()
        .map_err(|_| DbError::sql(format!("invalid cache_size value: {value}")))?;
    let bytes = pages
        .checked_mul(page_size as usize)
        .ok_or_else(|| DbError::sql(format!("cache_size value is too large: {value}")))?;
    Ok(bytes.div_ceil(1024 * 1024).max(1))
}

fn parse_extension_trust_anchor_option(
    value: &str,
) -> Result<crate::extensions::ExtensionTrustAnchor> {
    let (name, rest) = value
        .split_once('@')
        .ok_or_else(|| DbError::sql("allow_extension option must be name@sha256:<hash>"))?;
    let parts = rest.split('@').collect::<Vec<_>>();
    match parts.as_slice() {
        [hash] => Ok(crate::extensions::ExtensionTrustAnchor::new(name, *hash)),
        [hash, key_id, public_key] => Ok(crate::extensions::ExtensionTrustAnchor::with_public_key(
            name,
            *hash,
            *key_id,
            *public_key,
        )),
        _ => Err(DbError::sql(
            "allow_extension option must be name@sha256:<hash> or name@sha256:<hash>@key_id@public_key",
        )),
    }
}

fn db_config_profile(profile: &str) -> Result<DbConfig> {
    let normalized = profile.trim().to_ascii_lowercase().replace(['-', ' '], "_");
    match normalized.as_str() {
        "default" => Ok(DbConfig::default()),
        "balanced" => Ok(DbConfig::balanced()),
        "low_memory" | "lowmemory" => Ok(DbConfig::low_memory()),
        "embedded_fast" | "embeddedfast" => Ok(DbConfig::embedded_fast()),
        "tuned_durable" | "tuneddurable" | "tuned" => Ok(DbConfig::tuned_durable()),
        _ => Err(DbError::sql(format!(
            "unknown database profile '{profile}'; expected default, low_memory, balanced, embedded_fast, or tuned_durable"
        ))),
    }
}

fn db_config_from_options(options: Option<&str>) -> Result<DbConfig> {
    let mut config = DbConfig::default();
    let Some(options) = options else {
        return Ok(config);
    };
    let trimmed = options.trim();
    if trimmed.is_empty() {
        return Ok(config);
    }

    let mut parsed_options = Vec::new();
    for token in trimmed.split(|ch: char| ch == ';' || ch == ',' || ch.is_whitespace()) {
        let token = token.trim();
        if token.is_empty() {
            continue;
        }
        let Some((key, value)) = token.split_once('=') else {
            return Err(DbError::sql(format!(
                "database option must be key=value: {token}"
            )));
        };
        let key = key.trim().to_ascii_lowercase();
        let value = value.trim().to_string();
        parsed_options.push((key, value));
    }

    for (key, value) in &parsed_options {
        if key == "profile" || key == "performance_profile" {
            config = db_config_profile(value)?;
        }
    }

    for (key, value) in parsed_options {
        match key.as_str() {
            "profile" | "performance_profile" => {}
            "cache_size" | "cache_size_mb" => {
                config.cache_size_mb = parse_cache_size_mb_option(&value, config.page_size)?;
            }
            "read_only" => {
                config.read_only = parse_bool_option(&value, key.as_str())?;
            }
            "retain_paged_row_sources_after_commit" => {
                config.retain_paged_row_sources_after_commit =
                    parse_bool_option(&value, key.as_str())?;
            }
            "paged_row_storage" => {
                config.paged_row_storage = parse_bool_option(&value, key.as_str())?;
            }
            "persistent_pk_index" => {
                config.persistent_pk_index = parse_bool_option(&value, key.as_str())?;
            }
            "wal_autocheckpoint" => {
                let pages = parse_u32_option(&value, key.as_str())?;
                config.wal_checkpoint_threshold_pages = pages;
                if pages == 0 {
                    config.wal_checkpoint_threshold_bytes = 0;
                }
            }
            "wal_checkpoint_threshold_pages" => {
                config.wal_checkpoint_threshold_pages = parse_u32_option(&value, key.as_str())?;
            }
            "wal_checkpoint_threshold_bytes" => {
                config.wal_checkpoint_threshold_bytes = parse_u64_option(&value, key.as_str())?;
            }
            "process_coordination" => {
                config.process_coordination = parse_process_coordination_option(&value)?;
            }
            "process_coordination_timeout_ms" => {
                config.process_coordination_timeout_ms = parse_u64_option(&value, key.as_str())?;
            }
            "write_queue_enabled" => {
                config.write_queue_enabled = parse_bool_option(&value, key.as_str())?;
            }
            "write_queue_capacity" => {
                config.write_queue_capacity = parse_usize_option(&value, key.as_str())?.max(1);
            }
            "write_queue_default_timeout_ms" => {
                config.write_queue_default_timeout_ms = parse_u64_option(&value, key.as_str())?;
            }
            "write_queue_strict_group_commit" | "write_queue_group_commit" => {
                config.write_queue_strict_group_commit = parse_bool_option(&value, key.as_str())?;
            }
            "write_queue_max_batch" => {
                config.write_queue_max_batch = parse_usize_option(&value, key.as_str())?.max(1);
            }
            "write_queue_max_group_delay_us" => {
                config.write_queue_max_group_delay_us = parse_u64_option(&value, key.as_str())?;
            }
            "max_database_bytes" => {
                config.max_database_bytes = Some(parse_u64_option(&value, key.as_str())?);
            }
            "max_result_rows" => {
                config.max_result_rows = Some(parse_usize_option(&value, key.as_str())?);
            }
            "max_result_bytes" => {
                config.max_result_bytes = Some(parse_u64_option(&value, key.as_str())?);
            }
            "max_query_bytes" => {
                config.max_query_bytes = Some(parse_usize_option(&value, key.as_str())?);
            }
            "max_temp_rows" => {
                config.max_temp_rows = Some(parse_usize_option(&value, key.as_str())?);
            }
            "encryption_key" | "tde_key" => {
                config.encryption = Some(DbEncryptionConfig::from_key_bytes(value.as_bytes())?);
            }
            "encryption_key_hex" | "tde_key_hex" => {
                config.encryption = Some(DbEncryptionConfig::from_key_bytes(parse_hex_option(
                    &value,
                    key.as_str(),
                )?)?);
            }
            "allow_extension" => {
                config
                    .extension_trust_anchors
                    .push(parse_extension_trust_anchor_option(&value)?);
            }
            "allow_unsigned_extensions" => {
                config.extension_unsigned_development_mode =
                    parse_bool_option(&value, key.as_str())?;
            }
            "plan_cache_enabled" => {
                config.plan_cache.enabled = parse_bool_option(&value, key.as_str())?;
            }
            "plan_cache_max_bytes" => {
                config.plan_cache.max_size_bytes = parse_u64_option(&value, key.as_str())?;
            }
            "wal_sync_mode" | "synchronous" => {
                config.wal_sync_mode = parse_wal_sync_mode_option(&value, key.as_str())?;
            }
            _ => {
                return Err(DbError::sql(format!("unsupported database option: {key}")));
            }
        }
    }

    Ok(config)
}

fn options_arg(options: *const c_char) -> Result<Option<String>> {
    if options.is_null() {
        return Ok(None);
    }
    Ok(Some(utf8_arg(options, "options")?.to_string()))
}

#[unsafe(no_mangle)]
/// Creates a database with open-time configuration options.
///
/// Options are a UTF-8 string of `key=value` pairs separated by whitespace,
/// comma, or semicolon. Supported keys include `profile`, `cache_size`,
/// `retain_paged_row_sources_after_commit`, `paged_row_storage`,
/// `persistent_pk_index`, `wal_autocheckpoint`,
/// `wal_checkpoint_threshold_pages`, `wal_checkpoint_threshold_bytes`,
/// `encryption_key`, and `encryption_key_hex`.
pub extern "C" fn ddb_db_create_with_options(
    path: *const c_char,
    options: *const c_char,
    out_db: *mut *mut DbHandle,
) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        let options = options_arg(options)?;
        let config = db_config_from_options(options.as_deref())?;
        let handle = Box::new(DbHandle {
            db: Db::create(path, config)?,
        });
        *out_ptr(out_db, "out_db")? = Box::into_raw(handle);
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Opens a database and transfers ownership of the returned handle to the
/// caller.
///
/// Call `ddb_db_free` exactly once for each successful `ddb_db_open` call.
/// The handle retains references to internal database state; failing to free
/// it leaks that state until process exit. Do not call `ddb_db_free`
/// concurrently from multiple threads on the same handle.
pub extern "C" fn ddb_db_open(path: *const c_char, out_db: *mut *mut DbHandle) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        let handle = Box::new(DbHandle {
            db: Db::open(path, DbConfig::default())?,
        });
        *out_ptr(out_db, "out_db")? = Box::into_raw(handle);
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Opens a database with open-time configuration options.
pub extern "C" fn ddb_db_open_with_options(
    path: *const c_char,
    options: *const c_char,
    out_db: *mut *mut DbHandle,
) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        let options = options_arg(options)?;
        let config = db_config_from_options(options.as_deref())?;
        let handle = Box::new(DbHandle {
            db: Db::open(path, config)?,
        });
        *out_ptr(out_db, "out_db")? = Box::into_raw(handle);
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Opens or creates a database and transfers ownership of the returned handle
/// to the caller.
///
/// Call `ddb_db_free` exactly once for each successful
/// `ddb_db_open_or_create` call. The handle retains references to internal
/// database state; failing to free it leaks that state until process exit. Do
/// not call `ddb_db_free` concurrently from multiple threads on the same
/// handle.
pub extern "C" fn ddb_db_open_or_create(path: *const c_char, out_db: *mut *mut DbHandle) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        let handle = Box::new(DbHandle {
            db: Db::open_or_create(path, DbConfig::default())?,
        });
        *out_ptr(out_db, "out_db")? = Box::into_raw(handle);
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Opens or creates a database with open-time configuration options.
pub extern "C" fn ddb_db_open_or_create_with_options(
    path: *const c_char,
    options: *const c_char,
    out_db: *mut *mut DbHandle,
) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        let options = options_arg(options)?;
        let config = db_config_from_options(options.as_deref())?;
        let handle = Box::new(DbHandle {
            db: Db::open_or_create(path, config)?,
        });
        *out_ptr(out_db, "out_db")? = Box::into_raw(handle);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_sync_execute_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let request_object = sync_request_object(&request, "request")?;
        let op = sync_request_op(request_object)?;
        let response = match op.as_str() {
            "status" => sync_to_value(db.db.sync_status()?)?,
            "init_replica" => {
                let replica_id = sync_request_string_field(request_object, &op, "replica_id")?;
                db.db.sync_init_replica(&replica_id)?;
                sync_to_value(db.db.sync_status()?)?
            }
            "set_enabled" => {
                let enabled = sync_request_bool_field(request_object, &op, "enabled")?;
                db.db.sync_set_enabled(enabled)?;
                sync_to_value(db.db.sync_status()?)?
            }
            "pending_changes" => {
                let since = sync_request_u64_field(request_object, &op, "since")?;
                let limit = sync_request_usize_field(request_object, &op, "limit")?;
                sync_to_value(db.db.sync_pending_changes(since, limit)?)?
            }
            "export_batch" => {
                let since = sync_request_u64_field(request_object, &op, "since")?;
                let limit = sync_request_usize_field(request_object, &op, "limit")?;
                let scope = sync_request_optional_string_field(request_object, &op, "scope")?;
                match scope.as_deref() {
                    Some(scope) => {
                        sync_to_value(db.db.sync_export_batch_for_scope(scope, since, limit)?)?
                    }
                    None => sync_to_value(db.db.sync_export_batch(since, limit)?)?,
                }
            }
            "changeset_create" => {
                let options = sync_request_json_value_field(request_object, &op, "options")?;
                let options: crate::sync::CreateChangesetOptions = serde_json::from_value(options)
                    .map_err(|error| {
                        DbError::sql(format!("invalid changeset create options: {error}"))
                    })?;
                sync_to_value(db.db.sync_create_changeset(options)?)?
            }
            "changeset_apply" => {
                let changeset = sync_request_json_value_field(request_object, &op, "changeset")?;
                let changeset: crate::sync::SyncChangeset = serde_json::from_value(changeset)
                    .map_err(|error| DbError::sql(format!("invalid changeset payload: {error}")))?;
                let options = request_object
                    .get("options")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let options: crate::sync::ApplyChangesetOptions = serde_json::from_value(options)
                    .map_err(|error| {
                    DbError::sql(format!("invalid changeset apply options: {error}"))
                })?;
                sync_to_value(db.db.sync_apply_changeset(&changeset, options)?)?
            }
            "changeset_inspect" => {
                let changeset = sync_request_json_value_field(request_object, &op, "changeset")?;
                let changeset: crate::sync::SyncChangeset = serde_json::from_value(changeset)
                    .map_err(|error| DbError::sql(format!("invalid changeset payload: {error}")))?;
                let options = request_object
                    .get("options")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let options: crate::sync::InspectChangesetOptions = serde_json::from_value(options)
                    .map_err(|error| {
                        DbError::sql(format!("invalid changeset inspect options: {error}"))
                    })?;
                sync_to_value(db.db.sync_inspect_changeset(&changeset, options)?)?
            }
            "changeset_invert" => {
                let changeset = sync_request_json_value_field(request_object, &op, "changeset")?;
                let changeset: crate::sync::SyncChangeset = serde_json::from_value(changeset)
                    .map_err(|error| DbError::sql(format!("invalid changeset payload: {error}")))?;
                let options = request_object
                    .get("options")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let options: crate::sync::InvertChangesetOptions = serde_json::from_value(options)
                    .map_err(|error| {
                        DbError::sql(format!("invalid changeset invert options: {error}"))
                    })?;
                sync_to_value(db.db.sync_invert_changeset(&changeset, options)?)?
            }
            "import_batch" => {
                let batch = sync_request_json_value_field(request_object, &op, "batch")?;
                let batch: crate::sync::SyncChangeBatch =
                    serde_json::from_value(batch).map_err(|error| {
                        DbError::sql(format!("invalid sync batch request body: {error}"))
                    })?;
                let scope = sync_request_optional_string_field(request_object, &op, "scope")?;
                let conflict_policy =
                    sync_request_optional_string_field(request_object, &op, "conflict_policy")?;
                let summary = match (scope.as_deref(), conflict_policy.as_deref()) {
                    (Some(scope), Some(policy)) => {
                        let policy = crate::sync::SyncConflictPolicy::from_str(policy)?;
                        db.db
                            .sync_import_batch_for_scope_with_policy(scope, &batch, policy)?
                    }
                    (Some(scope), None) => db.db.sync_import_batch_for_scope(scope, &batch)?,
                    (None, Some(policy)) => {
                        let policy = crate::sync::SyncConflictPolicy::from_str(policy)?;
                        db.db.sync_import_batch_with_policy(&batch, policy)?
                    }
                    (None, None) => db.db.sync_import_batch(&batch)?,
                };
                sync_to_value(summary)?
            }
            "add_peer" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                let endpoint = sync_request_string_field(request_object, &op, "endpoint")?;
                let token_env =
                    sync_request_optional_string_field(request_object, &op, "token_env")?;
                db.db
                    .sync_add_peer(&name, &endpoint, token_env.as_deref())?;
                sync_to_value(
                    db.db
                        .sync_peer(&name)?
                        .ok_or_else(|| DbError::internal("sync peer missing after add/update"))?,
                )?
            }
            "remove_peer" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                sync_to_value(serde_json::json!({
                    "removed": db.db.sync_remove_peer(&name)?,
                }))?
            }
            "peers" => sync_to_value(db.db.sync_peers()?)?,
            "create_scope" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                let include_tables =
                    sync_request_string_list_field(request_object, &op, "include_tables")?;
                let row_filter =
                    sync_request_optional_string_field(request_object, &op, "row_filter")?;
                let include_table_refs = include_tables
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                db.db
                    .sync_create_scope(&name, &include_table_refs, row_filter.as_deref())?;
                sync_to_value(
                    db.db.sync_scope(&name)?.ok_or_else(|| {
                        DbError::internal("sync scope missing after create/update")
                    })?,
                )?
            }
            "drop_scope" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                sync_to_value(serde_json::json!({
                    "removed": db.db.sync_drop_scope(&name)?,
                }))?
            }
            "scopes" => sync_to_value(db.db.sync_scopes()?)?,
            "bind_peer_scope" => {
                let peer_name = sync_request_string_field(request_object, &op, "peer_name")?;
                let scope_name = sync_request_string_field(request_object, &op, "scope_name")?;
                db.db.sync_bind_peer_scope(&peer_name, &scope_name)?;
                sync_to_value(db.db.sync_peer_scope(&peer_name)?.ok_or_else(|| {
                    DbError::internal("sync peer scope binding missing after bind")
                })?)?
            }
            "unbind_peer_scope" => {
                let peer_name = sync_request_string_field(request_object, &op, "peer_name")?;
                sync_to_value(serde_json::json!({
                    "removed": db.db.sync_unbind_peer_scope(&peer_name)?,
                }))?
            }
            "peer_scope_bindings" => sync_to_value(db.db.sync_peer_scope_bindings()?)?,
            "sessions" => sync_to_value(db.db.sync_sessions()?)?,
            "conflicts" => {
                let all = sync_request_bool_field(request_object, &op, "all")?;
                if all {
                    sync_to_value(db.db.sync_conflicts_all()?)?
                } else {
                    sync_to_value(db.db.sync_conflicts()?)?
                }
            }
            "conflict" => {
                let id = sync_request_i64_field(request_object, &op, "id")?;
                match db.db.sync_conflict(id)? {
                    Some(conflict) => sync_to_value(conflict)?,
                    None => serde_json::Value::Null,
                }
            }
            "resolve_conflict" => {
                let id = sync_request_i64_field(request_object, &op, "id")?;
                let action = sync_request_string_field(request_object, &op, "action")?;
                let by = sync_request_optional_string_field(request_object, &op, "by")?;
                let note = sync_request_optional_string_field(request_object, &op, "note")?;
                match action.as_str() {
                    "keep_local" => {
                        let _ = db.db.sync_resolve_conflict_keep_local(
                            id,
                            by.as_deref(),
                            note.as_deref(),
                        )?;
                    }
                    "apply_remote" => {
                        let _ = db.db.sync_resolve_conflict_apply_remote(
                            id,
                            by.as_deref(),
                            note.as_deref(),
                        )?;
                    }
                    other => {
                        return Err(DbError::sql(format!(
                            "unsupported sync conflict resolution action '{other}'"
                        )));
                    }
                }
                match db.db.sync_conflict(id)? {
                    Some(conflict) => sync_to_value(conflict)?,
                    None => serde_json::Value::Null,
                }
            }
            "reopen_conflict" => {
                let id = sync_request_i64_field(request_object, &op, "id")?;
                let _ = db.db.sync_reopen_conflict(id)?;
                match db.db.sync_conflict(id)? {
                    Some(conflict) => sync_to_value(conflict)?,
                    None => serde_json::Value::Null,
                }
            }
            "conflict_policy" => sync_to_value(db.db.sync_conflict_policy()?)?,
            "set_conflict_policy" => {
                let policy = sync_request_string_field(request_object, &op, "policy")?;
                let origin_priority = sync_request_optional_string_list_field(
                    request_object,
                    &op,
                    "origin_priority",
                )?;
                let origin_priority_refs = origin_priority
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                let policy = crate::sync::SyncConflictPolicy::from_str(&policy)?;
                db.db
                    .sync_set_conflict_policy(policy, &origin_priority_refs)?;
                sync_to_value(db.db.sync_conflict_policy()?)?
            }
            "doctor" => sync_to_value(db.db.sync_operational_doctor_report()?)?,
            "retention" => sync_to_value(db.db.sync_retention_report()?)?,
            "peer_lag" => sync_to_value(db.db.sync_peer_lag_report()?)?,
            "shape_create" => {
                let options = sync_request_json_value_field(request_object, &op, "options")?;
                let options: crate::sync::CreateShapeOptions = serde_json::from_value(options)
                    .map_err(|error| {
                        DbError::sql(format!("invalid shape create options: {error}"))
                    })?;
                sync_to_value(db.db.sync_create_shape(options)?)?
            }
            "shape_drop" => {
                let shape_id = sync_request_string_field(request_object, &op, "shape_id")?;
                sync_to_value(serde_json::json!({
                    "removed": db.db.sync_drop_shape(&shape_id)?,
                }))?
            }
            "shape_list" => sync_to_value(db.db.sync_shapes()?)?,
            "shape_snapshot" => {
                let shape_id = sync_request_string_field(request_object, &op, "shape_id")?;
                let client_replica_id =
                    sync_request_string_field(request_object, &op, "client_replica_id")?;
                let principal = request_object
                    .get("principal")
                    .cloned()
                    .map(serde_json::from_value::<crate::sync::SyncPrincipal>)
                    .transpose()
                    .map_err(|error| DbError::sql(format!("invalid principal: {error}")))?;
                sync_to_value(db.db.sync_shape_snapshot(
                    &shape_id,
                    &client_replica_id,
                    principal,
                )?)?
            }
            "shape_changes" => {
                let shape_id = sync_request_string_field(request_object, &op, "shape_id")?;
                let since_watermark =
                    sync_request_u64_field(request_object, &op, "since_watermark")?;
                let principal = request_object
                    .get("principal")
                    .cloned()
                    .map(serde_json::from_value::<crate::sync::SyncPrincipal>)
                    .transpose()
                    .map_err(|error| DbError::sql(format!("invalid principal: {error}")))?;
                sync_to_value(
                    db.db
                        .sync_shape_changes(&shape_id, since_watermark, principal)?,
                )?
            }
            "shape_ack" => {
                let ack = sync_request_json_value_field(request_object, &op, "ack")?;
                let ack: crate::sync::ShapeAckOptions = serde_json::from_value(ack)
                    .map_err(|error| DbError::sql(format!("invalid shape ack options: {error}")))?;
                sync_to_value(db.db.sync_ack_shape(ack)?)?
            }
            "shape_clients" => sync_to_value(db.db.sync_shape_clients()?)?,
            "changeset_history" => sync_to_value(db.db.sync_changeset_history()?)?,
            "relay_sessions" => sync_to_value(db.db.sync_relay_sessions()?)?,
            "prune" => {
                let through = sync_request_u64_field(request_object, &op, "through")?;
                let dry_run = sync_request_bool_field(request_object, &op, "dry_run")?;
                let allow_data_loss =
                    sync_request_bool_field(request_object, &op, "allow_data_loss")?;
                sync_to_value(
                    db.db
                        .sync_prune_journal(through, dry_run, allow_data_loss)?,
                )?
            }
            other => {
                return Err(DbError::sql(format!("unsupported sync JSON op '{other}'")));
            }
        };
        *out_ptr(out_json, "out_json")? = sync_json_response(&response)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_sync_changeset_create_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let options: crate::sync::CreateChangesetOptions = serde_json::from_value(request)
            .map_err(|error| {
                DbError::sql(format!("invalid changeset create JSON request: {error}"))
            })?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&db.db.sync_create_changeset(options)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_sync_changeset_apply_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "changeset_apply")?;
        let changeset: crate::sync::SyncChangeset = serde_json::from_value(
            sync_request_json_value_field(object, "changeset_apply", "changeset")?,
        )
        .map_err(|error| DbError::sql(format!("invalid changeset payload: {error}")))?;
        let options = object
            .get("options")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let options: crate::sync::ApplyChangesetOptions = serde_json::from_value(options)
            .map_err(|error| DbError::sql(format!("invalid changeset apply options: {error}")))?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&db.db.sync_apply_changeset(&changeset, options)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_sync_changeset_inspect_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "changeset_inspect")?;
        let changeset: crate::sync::SyncChangeset = serde_json::from_value(
            sync_request_json_value_field(object, "changeset_inspect", "changeset")?,
        )
        .map_err(|error| DbError::sql(format!("invalid changeset payload: {error}")))?;
        let options = object
            .get("options")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let options: crate::sync::InspectChangesetOptions = serde_json::from_value(options)
            .map_err(|error| DbError::sql(format!("invalid changeset inspect options: {error}")))?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&db.db.sync_inspect_changeset(&changeset, options)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_sync_changeset_invert_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "changeset_invert")?;
        let changeset: crate::sync::SyncChangeset = serde_json::from_value(
            sync_request_json_value_field(object, "changeset_invert", "changeset")?,
        )
        .map_err(|error| DbError::sql(format!("invalid changeset payload: {error}")))?;
        let options = object
            .get("options")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let options: crate::sync::InvertChangesetOptions = serde_json::from_value(options)
            .map_err(|error| DbError::sql(format!("invalid changeset invert options: {error}")))?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&db.db.sync_invert_changeset(&changeset, options)?)?;
        Ok(())
    })
}

fn extension_validation_options_from_request(
    object: &serde_json::Map<String, serde_json::Value>,
    op: &str,
) -> Result<crate::extensions::ExtensionValidationOptions> {
    let allow_unsigned = object
        .get("allow_unsigned")
        .map(|value| match value {
            serde_json::Value::Bool(value) => Ok(*value),
            other => Err(DbError::sql(format!(
                "extension request field 'allow_unsigned' for op '{op}' must be a boolean, got {other}"
            ))),
        })
        .transpose()?
        .unwrap_or(false);
    let trust_extensions = sync_request_optional_string_list_field(object, op, "trust_extensions")?;
    Ok(crate::extensions::ExtensionValidationOptions {
        allow_unsigned,
        trust_anchors: trust_extensions
            .iter()
            .map(|value| parse_extension_trust_anchor_option(value))
            .collect::<Result<Vec<_>>>()?,
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_validate_json(
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "extension_validate")?;
        let path = sync_request_string_field(object, "extension_validate", "path")?;
        let options = extension_validation_options_from_request(object, "extension_validate")?;
        *out_ptr(out_json, "out_json")? = sync_json_response(
            &crate::extensions::validate_extension_package(path, options)?,
        )?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_install_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "extension_install")?;
        let path = sync_request_string_field(object, "extension_install", "path")?;
        let options = extension_validation_options_from_request(object, "extension_install")?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&db.db.extensions().install_with_options(path, options)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_enable_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "extension_enable")?;
        let name = sync_request_string_field(object, "extension_enable", "name")?;
        db.db.extensions().enable(&name)?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&serde_json::json!({"name": name, "enabled": true}))?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_disable_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "extension_disable")?;
        let name = sync_request_string_field(object, "extension_disable", "name")?;
        db.db.extensions().disable(&name)?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&serde_json::json!({"name": name, "enabled": false}))?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_list_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        if !request_json.is_null() {
            let request_json = utf8_arg(request_json, "request_json")?;
            let _ = sync_request_root(&request_json)?;
        }
        *out_ptr(out_json, "out_json")? = sync_json_response(&db.db.extensions().list()?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_dependencies_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        if !request_json.is_null() {
            let request_json = utf8_arg(request_json, "request_json")?;
            let _ = sync_request_root(&request_json)?;
        }
        *out_ptr(out_json, "out_json")? = sync_json_response(&db.db.extensions().dependencies()?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_rebuild_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "extension_rebuild")?;
        let name = sync_request_string_field(object, "extension_rebuild", "name")?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&db.db.extensions().rebuild_dependents(&name)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_extension_purge_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let object = sync_request_object(&request, "extension_purge")?;
        let name = sync_request_string_field(object, "extension_purge", "name")?;
        let confirm = sync_request_bool_field(object, "extension_purge", "confirm")?;
        if !confirm {
            return Err(DbError::sql("extension purge requires confirm=true"));
        }
        db.db.extensions().purge(&name)?;
        *out_ptr(out_json, "out_json")? =
            sync_json_response(&serde_json::json!({"name": name, "purged": true}))?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_branch_execute_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request_json = utf8_arg(request_json, "request_json")?;
        let request = sync_request_root(&request_json)?;
        let request_object = sync_request_object(&request, "request")?;
        let op = sync_request_op(request_object)?;
        let response = match op.as_str() {
            "snapshot_create" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                sync_to_value(db.db.snapshot_create(&name)?)?
            }
            "snapshot_list" => sync_to_value(db.db.snapshot_list()?)?,
            "snapshot_delete" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                sync_to_value(serde_json::json!({
                    "name": name,
                    "deleted": db.db.snapshot_delete(&name)?,
                }))?
            }
            "branch_create" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                let from = sync_request_optional_string_field(request_object, &op, "from")?;
                sync_to_value(db.db.branch_create(&name, from.as_deref())?)?
            }
            "branch_list" => sync_to_value(db.db.branch_list()?)?,
            "branch_delete" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                sync_to_value(serde_json::json!({
                    "name": name,
                    "deleted": db.db.branch_delete(&name)?,
                }))?
            }
            "branch_rename" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                let new_name = sync_request_string_field(request_object, &op, "new_name")?;
                sync_to_value(serde_json::json!({
                    "old_name": name,
                    "new_name": new_name,
                    "renamed": db.db.branch_rename(&name, &new_name)?,
                }))?
            }
            "branch_commit" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                let message = sync_request_string_field(request_object, &op, "message")?;
                sync_to_value(db.db.branch_commit(&name, &message)?)?
            }
            "branch_log" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                sync_to_value(db.db.branch_log(&name)?)?
            }
            "branch_diff" => {
                let left = sync_request_string_field(request_object, &op, "left")?;
                let right = sync_request_string_field(request_object, &op, "right")?;
                sync_to_value(db.db.branch_diff(&left, &right)?)?
            }
            "branch_restore" => {
                let name = sync_request_string_field(request_object, &op, "name")?;
                let target = sync_request_string_field(request_object, &op, "target")?;
                let dry_run = sync_request_bool_field(request_object, &op, "dry_run")?;
                sync_to_value(db.db.branch_restore(&name, &target, dry_run)?)?
            }
            "branch_merge" => {
                let source = sync_request_string_field(request_object, &op, "source")?;
                let target = sync_request_string_field(request_object, &op, "target")?;
                let dry_run = sync_request_bool_field(request_object, &op, "dry_run")?;
                sync_to_value(db.db.branch_merge(&source, &target, dry_run)?)?
            }
            other => {
                return Err(DbError::sql(format!(
                    "unsupported branch JSON op '{other}'"
                )));
            }
        };
        *out_ptr(out_json, "out_json")? = sync_json_response(&response)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Frees a database handle returned by `ddb_db_create`, `ddb_db_open`, or
/// `ddb_db_open_or_create`.
///
/// Call `ddb_db_free` exactly once for each successful handle-creating call.
/// Failing to free the handle leaks retained database state until process
/// exit. Do not call `ddb_db_free` concurrently from multiple threads on the
/// same handle.
pub extern "C" fn ddb_db_free(db: *mut *mut DbHandle) -> u32 {
    ffi_boundary(|| {
        let db = out_ptr(db, "db")?;
        if (*db).is_null() {
            return Ok(());
        }
        // SAFETY: pointer was created by `Box::into_raw` in this module.
        unsafe {
            drop(Box::from_raw(*db));
        }
        *db = ptr::null_mut();
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Sets a text audit-context value on this database handle.
pub extern "C" fn ddb_db_set_audit_context_text(
    db: *mut DbHandle,
    key: *const c_char,
    value: *const c_char,
    value_len: usize,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let key = utf8_arg(key, "key")?;
        let value = borrowed_bytes(value.cast(), value_len)?;
        let value = std::str::from_utf8(value)
            .map_err(|error| DbError::sql(format!("value is not valid UTF-8: {error}")))?;
        db.db
            .set_audit_context_value(&key, Value::Text(value.to_string()))
    })
}

#[unsafe(no_mangle)]
/// Clears one audit-context value from this database handle.
pub extern "C" fn ddb_db_clear_audit_context(db: *mut DbHandle, key: *const c_char) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let key = utf8_arg(key, "key")?;
        db.db.clear_audit_context_value(&key)
    })
}

/// Plan cache summary accessor (F023 / ADR 0193).
#[repr(C)]
pub struct DdbPlanCacheSummary {
    pub scope: *const c_char,
    pub total_entries: u64,
    pub total_hits: u64,
    pub total_misses: u64,
    pub total_evictions: u64,
    pub total_size_bytes: u64,
    pub max_size_bytes: u64,
    pub total_oversized_refusals: u64,
    pub hit_rate: f64,
}

const PLAN_CACHE_SCOPE_CONNECTION: &[u8; 11] = b"connection\0";

#[unsafe(no_mangle)]
/// Returns a snapshot of the connection-local plan cache summary.
pub extern "C" fn ddb_plan_cache_summary(
    db: *mut DbHandle,
    out_summary: *mut DdbPlanCacheSummary,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let summary = db.db.plan_cache_summary()?;
        let out = out_ptr(out_summary, "out_summary")?;
        out.scope = match summary.scope {
            "connection" => PLAN_CACHE_SCOPE_CONNECTION.as_ptr().cast(),
            _ => std::ptr::null(),
        };
        out.total_entries = summary.total_entries;
        out.total_hits = summary.total_hits;
        out.total_misses = summary.total_misses;
        out.total_evictions = summary.total_evictions;
        out.total_size_bytes = summary.total_size_bytes;
        out.max_size_bytes = summary.max_size_bytes;
        out.total_oversized_refusals = summary.total_oversized_refusals;
        out.hit_rate = summary.hit_rate;
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Flushes the connection-local plan cache and resets its counters.
pub extern "C" fn ddb_plan_cache_flush(db: *mut DbHandle) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        db.db.flush_plan_cache()
    })
}

#[unsafe(no_mangle)]
/// Executes SQL and transfers ownership of the returned result handle to the
/// caller.
///
/// Call `ddb_result_free` exactly once for each successful `ddb_db_execute`
/// call. The handle retains references to internal database state; failing to
/// free it leaks that state until process exit. Do not call
/// `ddb_result_free` concurrently from multiple threads on the same handle.
pub extern "C" fn ddb_db_execute(
    db: *mut DbHandle,
    sql: *const c_char,
    params: *const DdbValue,
    params_len: usize,
    out_result: *mut *mut ResultHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let sql = utf8_arg(sql, "sql")?;
        let rust_params = params_slice(params, params_len)?
            .iter()
            .map(value_from_ffi)
            .collect::<Result<Vec<_>>>()?;
        let result = db.db.execute_with_params(&sql, &rust_params)?;
        *out_ptr(out_result, "out_result")? = Box::into_raw(Box::new(ResultHandle { result }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Executes SQL against a branch, including `main`, with positional parameters.
///
/// On success, ownership of the returned result handle transfers to the caller.
/// The handle must be released with `ddb_result_free`.
pub extern "C" fn ddb_db_execute_on_branch(
    db: *mut DbHandle,
    branch_name: *const c_char,
    sql: *const c_char,
    params: *const DdbValue,
    params_len: usize,
    out_result: *mut *mut ResultHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let branch_name = utf8_arg(branch_name, "branch_name")?;
        let sql = utf8_arg(sql, "sql")?;
        let rust_params = params_slice(params, params_len)?
            .iter()
            .map(value_from_ffi)
            .collect::<Result<Vec<_>>>()?;
        let mut result =
            db.db
                .execute_batch_on_branch_with_params(&sql, &branch_name, &rust_params)?;
        if result.len() != 1 {
            return Err(DbError::sql(format!(
                "expected exactly one SQL statement, got {}",
                result.len()
            )));
        }
        *out_ptr(out_result, "out_result")? = Box::into_raw(Box::new(ResultHandle {
            result: result.remove(0),
        }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Executes SQL through the engine-owned write queue.
///
/// Pass `UINT64_MAX` for `timeout_ms` to use the database's configured
/// default queue timeout. Pass `0` for immediate timeout behavior.
/// Call `ddb_result_free` exactly once for each successful call.
pub extern "C" fn ddb_db_execute_queued(
    db: *mut DbHandle,
    sql: *const c_char,
    params: *const DdbValue,
    params_len: usize,
    timeout_ms: u64,
    out_result: *mut *mut ResultHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let sql = utf8_arg(sql, "sql")?;
        let rust_params = params_slice(params, params_len)?
            .iter()
            .map(value_from_ffi)
            .collect::<Result<Vec<_>>>()?;
        let timeout = if timeout_ms == DDB_WRITE_QUEUE_TIMEOUT_DEFAULT {
            None
        } else {
            Some(Duration::from_millis(timeout_ms))
        };
        let mut result = db.db.execute_queued_batch_with_options(
            &sql,
            &rust_params,
            QueuedWriteOptions {
                timeout,
                cancel_token: None,
            },
        )?;
        if result.len() != 1 {
            return Err(DbError::sql(format!(
                "expected exactly one SQL statement, got {}",
                result.len()
            )));
        }
        *out_ptr(out_result, "out_result")? = Box::into_raw(Box::new(ResultHandle {
            result: result.remove(0),
        }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_write_queue_metrics(
    db: *mut DbHandle,
    out_metrics: *mut DdbWriteQueueMetrics,
) -> u32 {
    ffi_boundary(|| {
        let metrics = handle_ref(db, "db")?.db.write_queue_metrics();
        *out_ptr(out_metrics, "out_metrics")? = DdbWriteQueueMetrics {
            capacity: metrics.capacity,
            current_depth: metrics.current_depth,
            admitted: metrics.admitted,
            rejected: metrics.rejected,
            timed_out: metrics.timed_out,
            canceled: metrics.canceled,
            executed: metrics.executed,
            committed: metrics.committed,
            failed: metrics.failed,
            group_commit_batches: metrics.group_commit_batches,
            group_commit_syncs: metrics.group_commit_syncs,
            group_commit_max_batch: metrics.group_commit_max_batch,
            group_commit_commits_covered: metrics.group_commit_commits_covered,
            physical_syncs_saved: metrics.physical_syncs_saved,
            total_queue_wait_ns: metrics.total_queue_wait_ns,
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_watch_table_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_watch: *mut *mut WatchHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request = watch_request_root(&utf8_arg(request_json, "request_json")?)?;
        let object = watch_request_object(&request)?;
        let watch = db.db.watch_table(TableWatchOptions {
            tables: watch_string_list(object, "tables")?,
            queue_capacity: watch_optional_usize(object, "queue_capacity")?,
        })?;
        *out_ptr(out_watch, "out_watch")? = Box::into_raw(Box::new(WatchHandle { watch }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_watch_range_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_watch: *mut *mut WatchHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request = watch_request_root(&utf8_arg(request_json, "request_json")?)?;
        let object = watch_request_object(&request)?;
        let watch = db.db.watch_range(RangeWatchOptions {
            table: watch_string_field(object, "table")?,
            lower: watch_optional_json(object, "lower"),
            upper: watch_optional_json(object, "upper"),
            lower_inclusive: watch_optional_bool(object, "lower_inclusive", true)?,
            upper_inclusive: watch_optional_bool(object, "upper_inclusive", true)?,
            queue_capacity: watch_optional_usize(object, "queue_capacity")?,
        })?;
        *out_ptr(out_watch, "out_watch")? = Box::into_raw(Box::new(WatchHandle { watch }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_watch_query_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_watch: *mut *mut WatchHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request = watch_request_root(&utf8_arg(request_json, "request_json")?)?;
        let object = watch_request_object(&request)?;
        let sql = watch_string_field(object, "sql")?;
        let params = watch_params(object)?;
        let watch = db.db.watch_query(
            &sql,
            &params,
            QueryWatchOptions {
                queue_capacity: watch_optional_usize(object, "queue_capacity")?,
            },
        )?;
        *out_ptr(out_watch, "out_watch")? = Box::into_raw(Box::new(WatchHandle { watch }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_change_stream_json(
    db: *mut DbHandle,
    request_json: *const c_char,
    out_watch: *mut *mut WatchHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let request = watch_request_root(&utf8_arg(request_json, "request_json")?)?;
        let object = watch_request_object(&request)?;
        let watch = db.db.change_stream(ChangeStreamOptions {
            tables: watch_string_list(object, "tables")?,
            queue_capacity: watch_optional_usize(object, "queue_capacity")?,
        })?;
        *out_ptr(out_watch, "out_watch")? = Box::into_raw(Box::new(WatchHandle { watch }));
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_watch_next_json(
    watch: *mut WatchHandle,
    timeout_ms: u32,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let watch = handle_ref(watch, "watch")?;
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let Some(json) = watch.watch.next_json_timeout(timeout)? else {
            return Err(DbError::timeout("watch receive timed out"));
        };
        *out_ptr(out_json, "out_json")? = cstring_from_string(json)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_watch_close(watch: *mut *mut WatchHandle) -> u32 {
    ffi_boundary(|| {
        let watch = out_ptr(watch, "watch")?;
        if (*watch).is_null() {
            return Ok(());
        }
        // SAFETY: pointer was created by `Box::into_raw` in this module.
        unsafe {
            drop(Box::from_raw(*watch));
        }
        *watch = ptr::null_mut();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_checkpoint(db: *mut DbHandle) -> u32 {
    ffi_boundary(|| handle_ref(db, "db")?.db.checkpoint())
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_begin_transaction(db: *mut DbHandle) -> u32 {
    ffi_boundary(|| handle_ref(db, "db")?.db.begin_transaction())
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_commit_transaction(db: *mut DbHandle, out_lsn: *mut u64) -> u32 {
    ffi_boundary(|| {
        let lsn = handle_ref(db, "db")?.db.commit_transaction()?;
        *out_ptr(out_lsn, "out_lsn")? = lsn;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_rollback_transaction(db: *mut DbHandle) -> u32 {
    ffi_boundary(|| handle_ref(db, "db")?.db.rollback_transaction())
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_in_transaction(db: *mut DbHandle, out_flag: *mut u8) -> u32 {
    ffi_boundary(|| {
        *out_ptr(out_flag, "out_flag")? = u8::from(handle_ref(db, "db")?.db.in_transaction()?);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_save_as(db: *mut DbHandle, dest_path: *const c_char) -> u32 {
    ffi_boundary(|| {
        let dest = utf8_arg(dest_path, "dest_path")?;
        handle_ref(db, "db")?.db.save_as(dest)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_quota_json(db: *mut DbHandle, out_json: *mut *mut c_char) -> u32 {
    ffi_boundary(|| {
        let usage = handle_ref(db, "db")?.db.quota_usage()?;
        *out_ptr(out_json, "out_json")? = sync_json_response(&usage)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_backup_create_json(
    db: *mut DbHandle,
    dir_path: *const c_char,
    replace: u8,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let dir = utf8_arg(dir_path, "dir_path")?;
        let manifest = handle_ref(db, "db")?.db.backup_create(
            std::path::Path::new(&dir),
            &crate::backup::BackupCreateOptions {
                replace: replace != 0,
                marker: None,
            },
        )?;
        *out_ptr(out_json, "out_json")? = sync_json_response(&manifest)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_backup_incremental_json(
    db: *mut DbHandle,
    dir_path: *const c_char,
    marker_path: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let dir = utf8_arg(dir_path, "dir_path")?;
        let marker = if marker_path.is_null() {
            None
        } else {
            Some(utf8_arg(marker_path, "marker_path")?.to_string())
        };
        let manifest = handle_ref(db, "db")?.db.backup_incremental(
            std::path::Path::new(&dir),
            &crate::backup::BackupCreateOptions {
                replace: false,
                marker,
            },
        )?;
        *out_ptr(out_json, "out_json")? = sync_json_response(&manifest)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_backup_verify_json(
    db: *mut DbHandle,
    dir_path: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let dir = utf8_arg(dir_path, "dir_path")?;
        let manifest = handle_ref(db, "db")?
            .db
            .backup_verify(std::path::Path::new(&dir))?;
        *out_ptr(out_json, "out_json")? = sync_json_response(&manifest)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_backup_list_json(
    db: *mut DbHandle,
    dir_path: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let dir = utf8_arg(dir_path, "dir_path")?;
        let manifest = crate::backup::read_manifest(std::path::Path::new(&dir))?;
        let _ = handle_ref(db, "db")?;
        *out_ptr(out_json, "out_json")? = sync_json_response(&manifest)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_backup_restore_json(
    dir_path: *const c_char,
    dest_path: *const c_char,
    target: *const c_char,
    key_hex: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let dir = utf8_arg(dir_path, "dir_path")?;
        let dest = utf8_arg(dest_path, "dest_path")?;
        let target = utf8_arg(target, "target")?;
        let target = parse_backup_restore_target(&target)?;
        let mut config = crate::DbConfig::default();
        if !key_hex.is_null() {
            let key = utf8_arg(key_hex, "key_hex")?;
            config.encryption = Some(crate::DbEncryptionConfig::from_key_bytes(decode_hex_key(
                &key,
            )?)?);
        }
        let report = crate::backup::restore_backup(
            std::path::Path::new(&dir),
            std::path::Path::new(&dest),
            &target,
            config,
        )?;
        *out_ptr(out_json, "out_json")? = sync_json_response(&report)?;
        Ok(())
    })
}

fn parse_backup_restore_target(value: &str) -> Result<crate::backup::BackupRestoreTarget> {
    if value == "latest" {
        return Ok(crate::backup::BackupRestoreTarget::Latest);
    }
    if let Some(lsn) = value.strip_prefix("lsn:") {
        return Ok(crate::backup::BackupRestoreTarget::Lsn(
            lsn.parse()
                .map_err(|error| DbError::sql(format!("invalid backup LSN: {error}")))?,
        ));
    }
    if let Some(timestamp) = value.strip_prefix("timestamp:") {
        return Ok(crate::backup::BackupRestoreTarget::TimestampMicros(
            timestamp
                .parse()
                .map_err(|error| DbError::sql(format!("invalid backup timestamp: {error}")))?,
        ));
    }
    if let Some(marker) = value.strip_prefix("marker:") {
        return Ok(crate::backup::BackupRestoreTarget::Marker(
            marker.to_string(),
        ));
    }
    Err(DbError::sql(format!(
        "invalid backup restore target `{value}`; use latest, lsn:<n>, timestamp:<micros>, or marker:<name>"
    )))
}

fn decode_hex_key(value: &str) -> Result<Vec<u8>> {
    let value = value.trim();
    if !value.len().is_multiple_of(2) {
        return Err(DbError::sql("encryption key hex must have an even length"));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().as_chunks::<2>().0 {
        let text = std::str::from_utf8(pair)
            .map_err(|_| DbError::sql("encryption key hex is not valid UTF-8"))?;
        let byte = u8::from_str_radix(text, 16)
            .map_err(|_| DbError::sql("encryption key hex contains non-hex characters"))?;
        bytes.push(byte);
    }
    Ok(bytes)
}

#[unsafe(no_mangle)]
/// Prepares SQL and transfers ownership of the returned statement handle to
/// the caller.
///
/// Call `ddb_stmt_free` exactly once for each successful `ddb_db_prepare`
/// call. The handle retains references to internal database state; failing to
/// free it leaks that state until process exit. Do not call `ddb_stmt_free`
/// concurrently from multiple threads on the same handle.
pub extern "C" fn ddb_db_prepare(
    db: *mut DbHandle,
    sql: *const c_char,
    out_stmt: *mut *mut StmtHandle,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let sql = utf8_arg(sql, "sql")?;
        let prepared = db.db.prepare(&sql)?;
        let handle = Box::new(StmtHandle {
            db: db.db.clone(),
            sql,
            prepared,
            bindings: Vec::new(),
            result: None,
            current_row: None,
            next_row_index: 0,
            row_views: Vec::new(),
            compact_row_views: Vec::new(),
            row_i64_text_f64_views: Vec::new(),
        });
        *out_ptr(out_stmt, "out_stmt")? = Box::into_raw(handle);
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Frees a statement handle returned by `ddb_db_prepare`.
///
/// Call `ddb_stmt_free` exactly once for each successful `ddb_db_prepare`
/// call. Failing to free the handle leaks retained database state until
/// process exit. Do not call `ddb_stmt_free` concurrently from multiple
/// threads on the same handle.
pub extern "C" fn ddb_stmt_free(stmt: *mut *mut StmtHandle) -> u32 {
    ffi_boundary(|| {
        let stmt = out_ptr(stmt, "stmt")?;
        if (*stmt).is_null() {
            return Ok(());
        }
        unsafe {
            drop(Box::from_raw(*stmt));
        }
        *stmt = ptr::null_mut();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_reset(stmt: *mut StmtHandle) -> u32 {
    ffi_boundary(|| {
        invalidate_stmt_result(handle_mut(stmt, "stmt")?);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_clear_bindings(stmt: *mut StmtHandle) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        stmt.bindings.clear();
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_null(stmt: *mut StmtHandle, index_1_based: usize) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Null;
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_int64(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: i64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Int64(value);
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_int64_step_row_view(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: i64,
    out_values: *mut *const DdbValueView,
    out_columns: *mut usize,
    out_has_row: *mut u8,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Int64(value);
        invalidate_stmt_result(stmt);
        execute_stmt_if_needed(stmt)?;

        let row_count = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?
            .rows()
            .len();
        if stmt.next_row_index >= row_count {
            stmt.current_row = None;
            *out_ptr(out_has_row, "out_has_row")? = 0;
            *out_ptr(out_columns, "out_columns")? = 0;
            *out_ptr(out_values, "out_values")? = ptr::null();
            return Ok(());
        }

        stmt.current_row = Some(stmt.next_row_index);
        stmt.next_row_index += 1;
        populate_stmt_row_views(stmt)?;

        *out_ptr(out_has_row, "out_has_row")? = 1;
        *out_ptr(out_columns, "out_columns")? = stmt.row_views.len();
        *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_views.as_ptr()
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_text_step_row_view(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: *const c_char,
    byte_len: usize,
    out_values: *mut *const DdbValueView,
    out_columns: *mut usize,
    out_has_row: *mut u8,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(value.cast::<u8>(), byte_len)?;
        let text = std::str::from_utf8(bytes)
            .map_err(|error| DbError::sql(format!("TEXT parameter is not valid UTF-8: {error}")))?;
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Text(text.to_string());
        invalidate_stmt_result(stmt);
        execute_stmt_if_needed(stmt)?;

        let row_count = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?
            .rows()
            .len();
        if stmt.next_row_index >= row_count {
            stmt.current_row = None;
            *out_ptr(out_has_row, "out_has_row")? = 0;
            *out_ptr(out_columns, "out_columns")? = 0;
            *out_ptr(out_values, "out_values")? = ptr::null();
            return Ok(());
        }

        stmt.current_row = Some(stmt.next_row_index);
        stmt.next_row_index += 1;
        populate_stmt_row_views(stmt)?;

        *out_ptr(out_has_row, "out_has_row")? = 1;
        *out_ptr(out_columns, "out_columns")? = stmt.row_views.len();
        *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_views.as_ptr()
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_int64_step_i64_text_f64(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: i64,
    out_int64: *mut i64,
    out_text_data: *mut *const u8,
    out_text_len: *mut usize,
    out_float64: *mut f64,
    out_has_row: *mut u8,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Int64(value);
        invalidate_stmt_result(stmt);
        execute_stmt_if_needed(stmt)?;

        let row_count = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?
            .rows()
            .len();
        if stmt.next_row_index >= row_count {
            stmt.current_row = None;
            *out_ptr(out_has_row, "out_has_row")? = 0;
            *out_ptr(out_int64, "out_int64")? = 0;
            *out_ptr(out_text_data, "out_text_data")? = ptr::null();
            *out_ptr(out_text_len, "out_text_len")? = 0;
            *out_ptr(out_float64, "out_float64")? = 0.0;
            return Ok(());
        }

        let row_index = stmt.next_row_index;
        stmt.current_row = Some(row_index);
        stmt.next_row_index += 1;
        let row = {
            let result = stmt
                .result
                .as_ref()
                .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?;
            row_i64_text_f64_view(result, row_index)?
        };

        *out_ptr(out_has_row, "out_has_row")? = 1;
        *out_ptr(out_int64, "out_int64")? = row.int64_value;
        *out_ptr(out_text_data, "out_text_data")? = row.text_data;
        *out_ptr(out_text_len, "out_text_len")? = row.text_len;
        *out_ptr(out_float64, "out_float64")? = row.float64_value;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_float64(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: f64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Float64(value);
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_bool(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: u8,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Bool(value != 0);
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_text(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    value: *const c_char,
    byte_len: usize,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(value.cast::<u8>(), byte_len)?;
        let text = std::str::from_utf8(bytes)
            .map_err(|error| DbError::sql(format!("TEXT parameter is not valid UTF-8: {error}")))?;
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Text(text.to_string());
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_blob(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    data: *const u8,
    byte_len: usize,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(data, byte_len)?;
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Blob(bytes.to_vec());
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_geometry_wkb(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    data: *const u8,
    byte_len: usize,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(data, byte_len)?;
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Geometry(bytes.to_vec());
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_geography_wkb(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    data: *const u8,
    byte_len: usize,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(data, byte_len)?;
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Geography(bytes.to_vec());
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_uuid(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    uuid_bytes: *const u8,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(uuid_bytes, 16)?;
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        let mut uuid = [0_u8; 16];
        uuid.copy_from_slice(bytes);
        stmt.bindings[slot] = Value::Uuid(uuid);
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_decimal(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    scaled: i64,
    scale: u8,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::Decimal { scaled, scale };
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_bind_timestamp_micros(
    stmt: *mut StmtHandle,
    index_1_based: usize,
    timestamp_micros: i64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let slot = ensure_stmt_binding_slot(stmt, index_1_based)?;
        stmt.bindings[slot] = Value::TimestampMicros(timestamp_micros);
        invalidate_stmt_result(stmt);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_execute_batch_i64(
    stmt: *mut StmtHandle,
    row_count: usize,
    values_i64: *const i64,
    out_total_affected_rows: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let ids = ptr_slice(values_i64, row_count, "values_i64")?;
        let total_affected = stmt.db.execute_prepared_batch_with_builder(
            &stmt.prepared,
            row_count,
            1,
            |row_index, params| {
                params[0] = Value::Int64(ids[row_index]);
                Ok(())
            },
        )?;
        invalidate_stmt_result(stmt);

        *out_ptr(out_total_affected_rows, "out_total_affected_rows")? = total_affected;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_execute_batch_i64_text_f64(
    stmt: *mut StmtHandle,
    row_count: usize,
    values_i64: *const i64,
    values_text_ptrs: *const *const c_char,
    values_text_lens: *const usize,
    values_f64: *const f64,
    out_total_affected_rows: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let ids = ptr_slice(values_i64, row_count, "values_i64")?;
        let text_ptrs = ptr_slice(values_text_ptrs, row_count, "values_text_ptrs")?;
        let text_lens = ptr_slice(values_text_lens, row_count, "values_text_lens")?;
        let floats = ptr_slice(values_f64, row_count, "values_f64")?;
        let total_affected = stmt.db.execute_prepared_batch_with_builder(
            &stmt.prepared,
            row_count,
            3,
            |idx, params| {
                let text_bytes = borrowed_bytes(text_ptrs[idx].cast::<u8>(), text_lens[idx])?;
                let text = std::str::from_utf8(text_bytes).map_err(|error| {
                    DbError::sql(format!(
                        "TEXT parameter at batch row {idx} is not valid UTF-8: {error}"
                    ))
                })?;
                params[0] = Value::Int64(ids[idx]);
                params[1] = Value::Text(text.to_string());
                params[2] = Value::Float64(floats[idx]);
                Ok(())
            },
        )?;
        invalidate_stmt_result(stmt);

        *out_ptr(out_total_affected_rows, "out_total_affected_rows")? = total_affected;
        Ok(())
    })
}

/// Execute a batch of rows using a type signature string.
///
/// `signature` is a NUL-terminated ASCII string where each character describes
/// one column per row: `'i'` = INT64, `'b'` = BOOLEAN, `'t'` = TEXT,
/// `'f'` = FLOAT64.
///
/// The caller provides flat, row-major arrays for each type:
/// - `values_i64`: all INT64 and BOOLEAN values, packed in row order. BOOLEAN
///   uses `0` for false and non-zero for true.
/// - `values_f64`: all FLOAT64 values, packed in row order
/// - `values_text_ptrs` / `values_text_lens`: text pointer/length pairs, row order
///
/// # Safety
///
/// The caller must ensure that every array has exactly
/// `row_count * (count of that type character in signature)` elements.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_execute_batch_typed(
    stmt: *mut StmtHandle,
    row_count: usize,
    signature: *const c_char,
    values_i64: *const i64,
    values_f64: *const f64,
    values_text_ptrs: *const *const c_char,
    values_text_lens: *const usize,
    out_total_affected_rows: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        if signature.is_null() {
            return Err(DbError::internal("signature must not be null"));
        }
        // SAFETY: caller provides a NUL-terminated C string.
        let sig = unsafe { CStr::from_ptr(signature) }.to_bytes();
        if sig.is_empty() {
            return Err(DbError::internal("signature must not be empty"));
        }
        let param_count = sig.len();

        // Count each type so we can validate and index flat arrays.
        let mut i64_per_row: usize = 0;
        let mut f64_per_row: usize = 0;
        let mut text_per_row: usize = 0;
        for &ch in sig {
            match ch {
                b'i' | b'b' => i64_per_row += 1,
                b'f' => f64_per_row += 1,
                b't' => text_per_row += 1,
                other => {
                    return Err(DbError::internal(format!(
                        "unsupported signature character '{}'",
                        other as char
                    )));
                }
            }
        }

        let i64_vals = if i64_per_row > 0 {
            ptr_slice(values_i64, row_count * i64_per_row, "values_i64")?
        } else {
            &[]
        };
        let f64_vals = if f64_per_row > 0 {
            ptr_slice(values_f64, row_count * f64_per_row, "values_f64")?
        } else {
            &[]
        };
        let text_ptrs = if text_per_row > 0 {
            ptr_slice(
                values_text_ptrs,
                row_count * text_per_row,
                "values_text_ptrs",
            )?
        } else {
            &[]
        };
        let text_lens = if text_per_row > 0 {
            ptr_slice(
                values_text_lens,
                row_count * text_per_row,
                "values_text_lens",
            )?
        } else {
            &[]
        };

        let total_affected = stmt.db.execute_prepared_batch_with_builder(
            &stmt.prepared,
            row_count,
            param_count,
            |row_idx, params| {
                let mut i_off: usize = 0;
                let mut f_off: usize = 0;
                let mut t_off: usize = 0;
                for (col, &ch) in sig.iter().enumerate() {
                    match ch {
                        b'i' => {
                            params[col] = Value::Int64(i64_vals[row_idx * i64_per_row + i_off]);
                            i_off += 1;
                        }
                        b'b' => {
                            params[col] =
                                Value::Bool(i64_vals[row_idx * i64_per_row + i_off] != 0);
                            i_off += 1;
                        }
                        b'f' => {
                            params[col] = Value::Float64(f64_vals[row_idx * f64_per_row + f_off]);
                            f_off += 1;
                        }
                        b't' => {
                            let idx = row_idx * text_per_row + t_off;
                            let bytes =
                                borrowed_bytes(text_ptrs[idx].cast::<u8>(), text_lens[idx])?;
                            let text = std::str::from_utf8(bytes).map_err(|error| {
                                DbError::sql(format!(
                                    "TEXT parameter at batch row {row_idx} col {col} is not valid UTF-8: {error}"
                                ))
                            })?;
                            params[col] = Value::Text(text.to_string());
                            t_off += 1;
                        }
                        _ => unreachable!(),
                    }
                }
                Ok(())
            },
        )?;
        invalidate_stmt_result(stmt);

        *out_ptr(out_total_affected_rows, "out_total_affected_rows")? = total_affected;
        Ok(())
    })
}

#[unsafe(no_mangle)]
/// Resets and executes a zero-parameter statement, returning all row views in
/// one FFI boundary crossing.
///
/// The returned view matrix is borrowed from the statement and remains valid
/// until the next statement call or `ddb_stmt_free`.
pub extern "C" fn ddb_stmt_reset_step_fetch_row_views(
    stmt: *mut StmtHandle,
    out_values: *mut *const DdbValueView,
    out_rows: *mut usize,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        invalidate_stmt_result(stmt);
        execute_stmt_if_needed(stmt)?;
        let (rows, columns) = populate_all_stmt_row_views(stmt)?;
        *out_ptr(out_rows, "out_rows")? = rows;
        *out_ptr(out_columns, "out_columns")? = columns;
        *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_views.as_ptr()
        };
        Ok(())
    })
}

/// Resets and executes a zero-parameter statement, returning all rows in a
/// compact row-view matrix.
///
/// The returned view matrix is borrowed from the statement and remains valid
/// until the next statement call or `ddb_stmt_free`.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_reset_step_fetch_compact_row_views(
    stmt: *mut StmtHandle,
    out_values: *mut *const DdbCompactValue,
    out_rows: *mut usize,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        invalidate_stmt_result(stmt);
        execute_stmt_if_needed(stmt)?;
        let (rows, columns) = populate_all_stmt_compact_row_views(stmt)?;
        *out_ptr(out_rows, "out_rows")? = rows;
        *out_ptr(out_columns, "out_columns")? = columns;
        *out_ptr(out_values, "out_values")? = if stmt.compact_row_views.is_empty() {
            ptr::null()
        } else {
            stmt.compact_row_views.as_ptr()
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_step(stmt: *mut StmtHandle, out_has_row: *mut u8) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        let result = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?;
        if stmt.next_row_index >= result.rows().len() {
            stmt.current_row = None;
            *out_ptr(out_has_row, "out_has_row")? = 0;
            return Ok(());
        }
        stmt.current_row = Some(stmt.next_row_index);
        stmt.next_row_index += 1;
        *out_ptr(out_has_row, "out_has_row")? = 1;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_column_count(stmt: *mut StmtHandle, out_columns: *mut usize) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        *out_ptr(out_columns, "out_columns")? = stmt
            .result
            .as_ref()
            .map_or(0, |result| result.columns().len());
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_column_name_copy(
    stmt: *mut StmtHandle,
    column_index: usize,
    out_name: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        let result = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::sql("statement has not been executed yet"))?;
        let column = result
            .columns()
            .get(column_index)
            .ok_or_else(|| DbError::sql(format!("column index {column_index} is out of bounds")))?;
        *out_ptr(out_name, "out_name")? = CString::new(column.as_str())
            .map_err(|_| DbError::internal("column name contains an interior NUL"))?
            .into_raw();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_affected_rows(stmt: *mut StmtHandle, out_rows: *mut u64) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        *out_ptr(out_rows, "out_rows")? =
            stmt.result.as_ref().map_or(0, QueryResult::affected_rows);
        Ok(())
    })
}

/// Combined reset+bind(int64)+execute+affected_rows in a single FFI boundary
/// crossing, eliminating per-call overhead of catch_unwind and TLS access.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_rebind_int64_execute(
    stmt: *mut StmtHandle,
    value: i64,
    out_affected: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        stmt.result = None;
        stmt.current_row = None;
        stmt.next_row_index = 0;
        stmt.row_views.clear();
        stmt.row_i64_text_f64_views.clear();
        if stmt.bindings.is_empty() {
            stmt.bindings.push(Value::Int64(value));
        } else {
            stmt.bindings[0] = Value::Int64(value);
        }
        execute_stmt_if_needed(stmt)?;
        *out_ptr(out_affected, "out_affected")? =
            stmt.result.as_ref().map_or(0, QueryResult::affected_rows);
        Ok(())
    })
}

/// Combined reset+bind(mixed typed row)+execute+affected_rows in a single FFI
/// boundary crossing.
///
/// The parameter array is a borrowed `ddb_value_t` slice; TEXT/BLOB payloads
/// are copied into engine-owned values before this function returns, so the
/// caller may release its buffers immediately.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_rebind_values_execute(
    stmt: *mut StmtHandle,
    values: *const DdbValue,
    value_count: usize,
    out_affected: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let values = ptr_slice(values, value_count, "values")?;
        invalidate_stmt_result(stmt);
        if stmt.bindings.len() != value_count {
            stmt.bindings.resize(value_count, Value::Null);
        }
        for (slot, value) in stmt.bindings.iter_mut().zip(values.iter()) {
            assign_core_ddb_value_slot(slot, value)?;
        }
        execute_stmt_if_needed(stmt)?;
        *out_ptr(out_affected, "out_affected")? =
            stmt.result.as_ref().map_or(0, QueryResult::affected_rows);
        Ok(())
    })
}

/// Executes a schema-agnostic batch of mixed nullable parameter rows supplied
/// as a flat `row_count * col_count` array of `ddb_value_t` entries.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_execute_batch_values(
    stmt: *mut StmtHandle,
    values: *const DdbValue,
    row_count: usize,
    col_count: usize,
    out_affected: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let total_values = row_count
            .checked_mul(col_count)
            .ok_or_else(|| DbError::internal("batch parameter dimensions overflowed usize"))?;
        let values = ptr_slice(values, total_values, "values")?;
        let total_affected = stmt.db.execute_prepared_batch_with_builder(
            &stmt.prepared,
            row_count,
            col_count,
            |row_idx, params| {
                let row_slice = &values[row_idx * col_count..(row_idx + 1) * col_count];
                for (slot, value) in params.iter_mut().zip(row_slice.iter()) {
                    assign_core_ddb_value_slot(slot, value)?;
                }
                Ok(())
            },
        )?;
        invalidate_stmt_result(stmt);
        *out_ptr(out_affected, "out_affected")? = total_affected;
        Ok(())
    })
}

/// Combined reset + bind(mixed typed row) + execute + first-row view step in a
/// single FFI boundary crossing.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_rebind_values_step_row_view(
    stmt: *mut StmtHandle,
    values: *const DdbValue,
    value_count: usize,
    out_values: *mut *const DdbValueView,
    out_columns: *mut usize,
    out_has_row: *mut u8,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let values = ptr_slice(values, value_count, "values")?;
        invalidate_stmt_result(stmt);
        if stmt.bindings.len() != value_count {
            stmt.bindings.resize(value_count, Value::Null);
        }
        for (slot, value) in stmt.bindings.iter_mut().zip(values.iter()) {
            assign_core_ddb_value_slot(slot, value)?;
        }
        execute_stmt_if_needed(stmt)?;
        step_stmt_row_view_outputs(stmt, out_values, out_columns, out_has_row)
    })
}

#[unsafe(no_mangle)]
/// Rebinds core positional parameters, executes, and returns all row views in
/// one FFI boundary crossing.
///
/// The returned view matrix is borrowed from the statement and remains valid
/// until the next statement call or `ddb_stmt_free`.
pub extern "C" fn ddb_stmt_rebind_values_fetch_row_views(
    stmt: *mut StmtHandle,
    values: *const DdbValue,
    value_count: usize,
    out_values: *mut *const DdbValueView,
    out_rows: *mut usize,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let values = ptr_slice(values, value_count, "values")?;
        invalidate_stmt_result(stmt);
        if stmt.bindings.len() != value_count {
            stmt.bindings.resize(value_count, Value::Null);
        }
        for (slot, value) in stmt.bindings.iter_mut().zip(values.iter()) {
            assign_core_ddb_value_slot(slot, value)?;
        }
        execute_stmt_if_needed(stmt)?;
        let (rows, columns) = populate_all_stmt_row_views(stmt)?;
        *out_ptr(out_rows, "out_rows")? = rows;
        *out_ptr(out_columns, "out_columns")? = columns;
        *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_views.as_ptr()
        };
        Ok(())
    })
}

/// Combined reset+bind+execute+fetch of a parameterized statement into a
/// compact row-view matrix.
///
/// The returned view matrix is borrowed from the statement and remains valid
/// until the next statement call or `ddb_stmt_free`.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_rebind_values_fetch_compact_row_views(
    stmt: *mut StmtHandle,
    values: *const DdbValue,
    value_count: usize,
    out_values: *mut *const DdbCompactValue,
    out_rows: *mut usize,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        let values = ptr_slice(values, value_count, "values")?;
        invalidate_stmt_result(stmt);
        if stmt.bindings.len() != value_count {
            stmt.bindings.resize(value_count, Value::Null);
        }
        for (slot, value) in stmt.bindings.iter_mut().zip(values.iter()) {
            assign_core_ddb_value_slot(slot, value)?;
        }
        execute_stmt_if_needed(stmt)?;
        let (rows, columns) = populate_all_stmt_compact_row_views(stmt)?;
        *out_ptr(out_rows, "out_rows")? = rows;
        *out_ptr(out_columns, "out_columns")? = columns;
        *out_ptr(out_values, "out_values")? = if stmt.compact_row_views.is_empty() {
            ptr::null()
        } else {
            stmt.compact_row_views.as_ptr()
        };
        Ok(())
    })
}

/// Combined reset+bind(text,int64)+execute+affected_rows in a single FFI
/// boundary crossing.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_rebind_text_int64_execute(
    stmt: *mut StmtHandle,
    text_value: *const c_char,
    text_len: usize,
    int_value: i64,
    out_affected: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(text_value.cast::<u8>(), text_len)?;
        let text = std::str::from_utf8(bytes)
            .map_err(|error| DbError::sql(format!("TEXT parameter is not valid UTF-8: {error}")))?;
        let stmt = handle_mut(stmt, "stmt")?;
        stmt.result = None;
        stmt.current_row = None;
        stmt.next_row_index = 0;
        stmt.row_views.clear();
        stmt.row_i64_text_f64_views.clear();
        match stmt.bindings.len() {
            0 => {
                stmt.bindings.push(Value::Text(text.to_string()));
                stmt.bindings.push(Value::Int64(int_value));
            }
            1 => {
                if let Value::Text(buf) = &mut stmt.bindings[0] {
                    buf.clear();
                    buf.push_str(text);
                } else {
                    stmt.bindings[0] = Value::Text(text.to_string());
                }
                stmt.bindings.push(Value::Int64(int_value));
            }
            _ => {
                if let Value::Text(buf) = &mut stmt.bindings[0] {
                    buf.clear();
                    buf.push_str(text);
                } else {
                    stmt.bindings[0] = Value::Text(text.to_string());
                }
                stmt.bindings[1] = Value::Int64(int_value);
            }
        }
        execute_stmt_if_needed(stmt)?;
        *out_ptr(out_affected, "out_affected")? =
            stmt.result.as_ref().map_or(0, QueryResult::affected_rows);
        Ok(())
    })
}

/// Combined reset+bind(int64,text)+execute+affected_rows in a single FFI
/// boundary crossing.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_rebind_int64_text_execute(
    stmt: *mut StmtHandle,
    int_value: i64,
    text_value: *const c_char,
    text_len: usize,
    out_affected: *mut u64,
) -> u32 {
    ffi_boundary(|| {
        let bytes = borrowed_bytes(text_value.cast::<u8>(), text_len)?;
        let text = std::str::from_utf8(bytes)
            .map_err(|error| DbError::sql(format!("TEXT parameter is not valid UTF-8: {error}")))?;
        let stmt = handle_mut(stmt, "stmt")?;
        stmt.result = None;
        stmt.current_row = None;
        stmt.next_row_index = 0;
        stmt.row_views.clear();
        stmt.row_i64_text_f64_views.clear();
        let int_val = Value::Int64(int_value);
        match stmt.bindings.len() {
            0 => {
                stmt.bindings.push(int_val);
                stmt.bindings.push(Value::Text(text.to_string()));
            }
            1 => {
                stmt.bindings[0] = int_val;
                stmt.bindings.push(Value::Text(text.to_string()));
            }
            _ => {
                stmt.bindings[0] = int_val;
                if let Value::Text(buf) = &mut stmt.bindings[1] {
                    buf.clear();
                    buf.push_str(text);
                } else {
                    stmt.bindings[1] = Value::Text(text.to_string());
                }
            }
        }
        execute_stmt_if_needed(stmt)?;
        *out_ptr(out_affected, "out_affected")? =
            stmt.result.as_ref().map_or(0, QueryResult::affected_rows);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_value_copy(
    stmt: *mut StmtHandle,
    column_index: usize,
    out_value: *mut DdbValue,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        let value = stmt_current_value(stmt, column_index)?;
        fill_ffi_value(out_ptr(out_value, "out_value")?, value);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_row_view(
    stmt: *mut StmtHandle,
    out_values: *mut *const DdbValueView,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        populate_stmt_row_views(stmt)?;

        *out_ptr(out_columns, "out_columns")? = stmt.row_views.len();
        *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_views.as_ptr()
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_step_row_view(
    stmt: *mut StmtHandle,
    out_values: *mut *const DdbValueView,
    out_columns: *mut usize,
    out_has_row: *mut u8,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;
        step_stmt_row_view_outputs(stmt, out_values, out_columns, out_has_row)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_fetch_row_views(
    stmt: *mut StmtHandle,
    include_current_row: u8,
    max_rows: usize,
    out_values: *mut *const DdbValueView,
    out_rows: *mut usize,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;

        let result = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?;
        let total_rows = result.rows().len();
        let col_count = result.columns().len();
        let start_index = if include_current_row != 0 {
            stmt.current_row.unwrap_or(stmt.next_row_index)
        } else {
            stmt.next_row_index
        };
        if start_index >= total_rows {
            stmt.current_row = None;
            stmt.next_row_index = total_rows;
            stmt.row_views.clear();
            *out_ptr(out_rows, "out_rows")? = 0;
            *out_ptr(out_columns, "out_columns")? = col_count;
            *out_ptr(out_values, "out_values")? = ptr::null();
            return Ok(());
        }

        let available_rows = total_rows - start_index;
        let fetch_rows = if max_rows == 0 {
            available_rows
        } else {
            available_rows.min(max_rows)
        };
        let view_len = fetch_rows.saturating_mul(col_count);
        stmt.row_views.resize(view_len, DdbValueView::default());

        for row_offset in 0..fetch_rows {
            let row = &result.rows()[start_index + row_offset];
            for (col, value) in row.values().iter().enumerate() {
                let idx = row_offset * col_count + col;
                fill_ffi_value_view(&mut stmt.row_views[idx], value);
            }
        }

        let last_index = start_index + fetch_rows - 1;
        stmt.current_row = Some(last_index);
        stmt.next_row_index = last_index + 1;

        *out_ptr(out_rows, "out_rows")? = fetch_rows;
        *out_ptr(out_columns, "out_columns")? = col_count;
        *out_ptr(out_values, "out_values")? = if stmt.row_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_views.as_ptr()
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_stmt_fetch_rows_i64_text_f64(
    stmt: *mut StmtHandle,
    include_current_row: u8,
    max_rows: usize,
    out_rows_ptr: *mut *const DdbRowI64TextF64View,
    out_rows: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        let stmt = handle_mut(stmt, "stmt")?;
        execute_stmt_if_needed(stmt)?;

        let result = stmt
            .result
            .as_ref()
            .ok_or_else(|| DbError::internal("statement execution did not produce a result"))?;
        let total_rows = result.rows().len();
        let start_index = if include_current_row != 0 {
            stmt.current_row.unwrap_or(stmt.next_row_index)
        } else {
            stmt.next_row_index
        };
        if start_index >= total_rows {
            stmt.current_row = None;
            stmt.next_row_index = total_rows;
            stmt.row_i64_text_f64_views.clear();
            *out_ptr(out_rows, "out_rows")? = 0;
            *out_ptr(out_rows_ptr, "out_rows_ptr")? = ptr::null();
            return Ok(());
        }

        let available_rows = total_rows - start_index;
        let fetch_rows = if max_rows == 0 {
            available_rows
        } else {
            available_rows.min(max_rows)
        };

        populate_stmt_i64_text_f64_row_views(stmt, start_index, fetch_rows)?;
        let last_index = start_index + fetch_rows - 1;
        stmt.current_row = Some(last_index);
        stmt.next_row_index = last_index + 1;

        *out_ptr(out_rows, "out_rows")? = fetch_rows;
        *out_ptr(out_rows_ptr, "out_rows_ptr")? = if stmt.row_i64_text_f64_views.is_empty() {
            ptr::null()
        } else {
            stmt.row_i64_text_f64_views.as_ptr()
        };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_list_tables_json(db: *mut DbHandle, out_json: *mut *mut c_char) -> u32 {
    ffi_boundary(|| {
        let tables = handle_ref(db, "db")?.db.list_tables()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&tables)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_describe_table_json(
    db: *mut DbHandle,
    name: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let table = handle_ref(db, "db")?
            .db
            .describe_table(&utf8_arg(name, "name")?)?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&table)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_get_table_ddl(
    db: *mut DbHandle,
    name: *const c_char,
    out_ddl: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let ddl = handle_ref(db, "db")?
            .db
            .table_ddl(&utf8_arg(name, "name")?)?;
        *out_ptr(out_ddl, "out_ddl")? = cstring_from_string(ddl)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_list_indexes_json(db: *mut DbHandle, out_json: *mut *mut c_char) -> u32 {
    ffi_boundary(|| {
        let indexes = handle_ref(db, "db")?.db.list_indexes()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&indexes)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_list_views_json(db: *mut DbHandle, out_json: *mut *mut c_char) -> u32 {
    ffi_boundary(|| {
        let views = handle_ref(db, "db")?.db.list_views()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&views)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_get_view_ddl(
    db: *mut DbHandle,
    name: *const c_char,
    out_ddl: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let name = utf8_arg(name, "name")?;
        let ddl = handle_ref(db, "db")?.db.view_ddl(&name)?;
        *out_ptr(out_ddl, "out_ddl")? = cstring_from_string(ddl)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_list_triggers_json(db: *mut DbHandle, out_json: *mut *mut c_char) -> u32 {
    ffi_boundary(|| {
        let triggers = handle_ref(db, "db")?.db.list_triggers()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&triggers)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_get_schema_snapshot_json(
    db: *mut DbHandle,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let snapshot = handle_ref(db, "db")?.db.get_schema_snapshot()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&snapshot)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_get_tooling_metadata_json(
    db: *mut DbHandle,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let metadata = handle_ref(db, "db")?.db.get_tooling_metadata()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&metadata)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_describe_query_json(
    db: *mut DbHandle,
    sql: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let sql = utf8_arg(sql, "sql")?;
        let contract = handle_ref(db, "db")?.db.describe_query_contract(&sql)?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(to_json_string(&contract)?)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_db_inspect_storage_state_json(
    db: *mut DbHandle,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let payload = handle_ref(db, "db")?.db.inspect_storage_state_json()?;
        *out_ptr(out_json, "out_json")? = cstring_from_string(payload)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_evict_shared_wal(path: *const c_char) -> u32 {
    ffi_boundary(|| {
        let path = utf8_arg(path, "path")?;
        evict_shared_wal(path)
    })
}

#[unsafe(no_mangle)]
/// Frees a result handle returned by `ddb_db_execute`.
///
/// Call `ddb_result_free` exactly once for each successful `ddb_db_execute`
/// call. Failing to free the handle leaks retained database state until
/// process exit. Do not call `ddb_result_free` concurrently from multiple
/// threads on the same handle.
pub extern "C" fn ddb_result_free(result: *mut *mut ResultHandle) -> u32 {
    ffi_boundary(|| {
        let result = out_ptr(result, "result")?;
        if (*result).is_null() {
            return Ok(());
        }
        // SAFETY: pointer was created by `Box::into_raw` in this module.
        unsafe {
            drop(Box::from_raw(*result));
        }
        *result = ptr::null_mut();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_result_row_count(result: *mut ResultHandle, out_rows: *mut usize) -> u32 {
    ffi_boundary(|| {
        *out_ptr(out_rows, "out_rows")? = handle_ref(result, "result")?.result.rows().len();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_result_column_count(
    result: *mut ResultHandle,
    out_columns: *mut usize,
) -> u32 {
    ffi_boundary(|| {
        *out_ptr(out_columns, "out_columns")? =
            handle_ref(result, "result")?.result.columns().len();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_result_affected_rows(result: *mut ResultHandle, out_rows: *mut u64) -> u32 {
    ffi_boundary(|| {
        *out_ptr(out_rows, "out_rows")? = handle_ref(result, "result")?.result.affected_rows();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_result_column_name_copy(
    result: *mut ResultHandle,
    column_index: usize,
    out_name: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let result = handle_ref(result, "result")?;
        let column =
            result.result.columns().get(column_index).ok_or_else(|| {
                DbError::sql(format!("column index {column_index} is out of bounds"))
            })?;
        let cstring = CString::new(column.as_str())
            .map_err(|_| DbError::internal("column name contains an interior NUL"))?;
        *out_ptr(out_name, "out_name")? = cstring.into_raw();
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn ddb_result_value_copy(
    result: *mut ResultHandle,
    row_index: usize,
    column_index: usize,
    out_value: *mut DdbValue,
) -> u32 {
    ffi_boundary(|| {
        let result = handle_ref(result, "result")?;
        let row = result
            .result
            .rows()
            .get(row_index)
            .ok_or_else(|| DbError::sql(format!("row index {row_index} is out of bounds")))?;
        let value = row
            .values()
            .get(column_index)
            .ok_or_else(|| DbError::sql(format!("column index {column_index} is out of bounds")))?;
        fill_ffi_value(out_ptr(out_value, "out_value")?, value);
        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Runtime tracing C ABI
// ---------------------------------------------------------------------------

/// Snapshot runtime tracing data as JSON.
///
/// `kind` selects the trace view:
///   "slow_queries", "lock_waits", "sessions",
///   "index_usage", "doctor_findings", "fix_plan"
///
/// On success, `out_json` receives an owned JSON string.
/// The caller must free it with `ddb_string_free`.
#[unsafe(no_mangle)]
pub extern "C" fn ddb_runtime_tracing_snapshot(
    db: *mut DbHandle,
    kind: *const c_char,
    out_json: *mut *mut c_char,
) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let kind = utf8_arg(kind, "kind")?;
        let sql = match kind.as_str() {
            "slow_queries" => "SELECT * FROM sys.slow_queries",
            "lock_waits" => "SELECT * FROM sys.lock_waits",
            "sessions" => "SELECT * FROM sys.sessions",
            "index_usage" => "SELECT * FROM sys.index_usage",
            "doctor_findings" => "SELECT * FROM sys.doctor_findings",
            "fix_plan" => "SELECT * FROM sys.fix_plan",
            _ => return Err(DbError::sql(format!("unknown tracing kind: {kind}"))),
        };
        let result = db.db.execute(sql)?;
        let columns: Vec<&str> = result.columns().iter().map(|s| s.as_str()).collect();
        let rows: Vec<Vec<serde_json::Value>> = result
            .rows()
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(|v| match v {
                        Value::Null => serde_json::Value::Null,
                        Value::Int64(i) => serde_json::Value::Number((*i).into()),
                        Value::Float64(f) => serde_json::Number::from_f64(*f)
                            .map_or(serde_json::Value::Null, serde_json::Value::Number),
                        Value::Bool(b) => serde_json::Value::Bool(*b),
                        Value::Text(s) => serde_json::Value::String(s.clone()),
                        Value::Blob(b) => {
                            serde_json::Value::String(format!("<blob len={}>", b.len()))
                        }
                        Value::Decimal { scaled, scale } => {
                            serde_json::Value::String(format!("Decimal({scaled},{scale})"))
                        }
                        _ => serde_json::Value::String(format!("{:?}", v)),
                    })
                    .collect()
            })
            .collect();
        let json = serde_json::to_string(&serde_json::json!({
            "columns": columns,
            "rows": rows,
        }))
        .map_err(|e| DbError::internal(format!("JSON serialization failed: {e}")))?;
        *out_ptr(out_json, "out_json")? = CString::new(json)
            .map_err(|e| DbError::internal(format!("CString failed: {e}")))?
            .into_raw();
        Ok(())
    })
}

/// Reset a specific runtime trace ring buffer.
///
/// `kind` may be "slow_queries", "lock_waits", or "index_usage".
#[unsafe(no_mangle)]
pub extern "C" fn ddb_runtime_tracing_reset(db: *mut DbHandle, kind: *const c_char) -> u32 {
    ffi_boundary(|| {
        let db = handle_ref(db, "db")?;
        let kind = utf8_arg(kind, "kind")?;
        db.db.tracing_reset(&kind)?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value as JsonValue;
    use std::sync::Arc;

    type ExecuteFn = extern "C" fn(
        *mut DbHandle,
        *const c_char,
        *const DdbValue,
        usize,
        *mut *mut ResultHandle,
    ) -> u32;

    fn take_json(slot: &mut *mut c_char) -> String {
        let raw = *slot;
        assert!(!raw.is_null(), "json pointer should be populated");
        let value = unsafe { CStr::from_ptr(raw) }
            .to_str()
            .expect("utf8")
            .to_string();
        assert_eq!(ddb_string_free(slot), DDB_OK);
        value
    }

    fn parse_json(slot: &mut *mut c_char) -> JsonValue {
        serde_json::from_str(&take_json(slot)).expect("valid JSON payload")
    }

    fn sync_exec_json(db: *mut DbHandle, request: &JsonValue) -> JsonValue {
        let mut out = ptr::null_mut();
        let request = CString::new(request.to_string()).expect("request json");
        assert_eq!(
            ddb_db_sync_execute_json(db, request.as_ptr(), &mut out),
            DDB_OK
        );
        parse_json(&mut out)
    }

    fn changeset_exec_json(
        db: *mut DbHandle,
        f: extern "C" fn(*mut DbHandle, *const c_char, *mut *mut c_char) -> u32,
        request: &JsonValue,
    ) -> JsonValue {
        let mut out = ptr::null_mut();
        let request = CString::new(request.to_string()).expect("request json");
        assert_eq!(f(db, request.as_ptr(), &mut out), DDB_OK);
        parse_json(&mut out)
    }

    #[test]
    fn abi_shape_matches_expected_layout() {
        let _execute: ExecuteFn = ddb_db_execute;
        let _execute_on_branch: extern "C" fn(
            *mut DbHandle,
            *const c_char,
            *const c_char,
            *const DdbValue,
            usize,
            *mut *mut ResultHandle,
        ) -> u32 = ddb_db_execute_on_branch;
        let _execute_queued: extern "C" fn(
            *mut DbHandle,
            *const c_char,
            *const DdbValue,
            usize,
            u64,
            *mut *mut ResultHandle,
        ) -> u32 = ddb_db_execute_queued;
        let _set_audit_context_text: extern "C" fn(
            *mut DbHandle,
            *const c_char,
            *const c_char,
            usize,
        ) -> u32 = ddb_db_set_audit_context_text;
        let _clear_audit_context: extern "C" fn(*mut DbHandle, *const c_char) -> u32 =
            ddb_db_clear_audit_context;
        assert_eq!(std::mem::size_of::<DdbValue>(), 168);
        assert_eq!(std::mem::align_of::<DdbValue>(), 8);
        assert_eq!(std::mem::size_of::<DdbWriteQueueMetrics>(), 120);
        assert_eq!(std::mem::align_of::<DdbWriteQueueMetrics>(), 8);
    }

    #[test]
    fn abi_version_is_stable() {
        assert_eq!(ddb_abi_version(), DDB_ABI_VERSION);
    }

    #[test]
    fn ffi_bind_text_step_row_view_returns_first_row() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let mut result = ptr::null_mut();
        for sql in [
            "CREATE TABLE lookup (id TEXT PRIMARY KEY, value INT64)",
            "INSERT INTO lookup VALUES ('alpha', 7), ('beta', 11)",
        ] {
            let sql = CString::new(sql).expect("sql");
            assert_eq!(
                ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
                DDB_OK
            );
            assert_eq!(ddb_result_free(&mut result), DDB_OK);
        }

        let sql = CString::new("SELECT id, value FROM lookup WHERE id = $1").expect("sql");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, sql.as_ptr(), &mut stmt), DDB_OK);

        let param = CString::new("beta").expect("param");
        let mut values = ptr::null();
        let mut columns = 0_usize;
        let mut has_row = 0_u8;
        assert_eq!(
            ddb_stmt_bind_text_step_row_view(
                stmt,
                1,
                param.as_ptr(),
                4,
                &mut values,
                &mut columns,
                &mut has_row,
            ),
            DDB_OK
        );
        assert_eq!(has_row, 1);
        assert_eq!(columns, 2);
        assert!(!values.is_null());
        let row = unsafe { std::slice::from_raw_parts(values, columns) };
        assert_eq!(row[0].tag, DdbValueTag::Text as u32);
        let text = unsafe { std::slice::from_raw_parts(row[0].data, row[0].len) };
        assert_eq!(text, b"beta");
        assert_eq!(row[1].tag, DdbValueTag::Int64 as u32);
        assert_eq!(row[1].int64_value, 11);

        let missing = CString::new("missing").expect("param");
        assert_eq!(
            ddb_stmt_bind_text_step_row_view(
                stmt,
                1,
                missing.as_ptr(),
                7,
                &mut values,
                &mut columns,
                &mut has_row,
            ),
            DDB_OK
        );
        assert_eq!(has_row, 0);
        assert_eq!(columns, 0);
        assert!(values.is_null());

        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn db_config_options_parse_tuned_profile() {
        let config = db_config_from_options(Some(
            "cache_size=64MB;retain_paged_row_sources_after_commit=true;paged_row_storage=false;wal_autocheckpoint=0;process_coordination=single_process_unsafe;process_coordination_timeout_ms=125;write_queue_enabled=true;write_queue_capacity=17;write_queue_default_timeout_ms=25;write_queue_strict_group_commit=true;write_queue_max_batch=9;write_queue_max_group_delay_us=1000;encryption_key_hex=7464652d6b6579",
        ))
        .expect("options should parse");
        assert_eq!(config.cache_size_mb, 64);
        assert!(config.retain_paged_row_sources_after_commit);
        assert!(!config.paged_row_storage);
        assert_eq!(config.wal_checkpoint_threshold_pages, 0);
        assert_eq!(config.wal_checkpoint_threshold_bytes, 0);
        assert_eq!(
            config.process_coordination,
            ProcessCoordinationMode::SingleProcessUnsafe
        );
        assert_eq!(config.process_coordination_timeout_ms, 125);
        assert!(config.write_queue_enabled);
        assert_eq!(config.write_queue_capacity, 17);
        assert_eq!(config.write_queue_default_timeout_ms, 25);
        assert!(config.write_queue_strict_group_commit);
        assert_eq!(config.write_queue_max_batch, 9);
        assert_eq!(config.write_queue_max_group_delay_us, 1000);
        assert!(config.encryption.is_some());
    }

    #[test]
    fn db_config_options_parse_named_profile_with_overrides() {
        let config = db_config_from_options(Some(
            "profile=embedded_fast;cache_size=64MB;process_coordination=single_process_unsafe",
        ))
        .expect("profile options should parse");

        assert_eq!(config.cache_size_mb, 64);
        assert!(config.retain_paged_row_sources_after_commit);
        assert!(!config.paged_row_storage);
        assert_eq!(config.wal_checkpoint_threshold_pages, 0);
        assert_eq!(config.wal_checkpoint_threshold_bytes, 0);
        assert_eq!(
            config.process_coordination,
            ProcessCoordinationMode::SingleProcessUnsafe
        );
    }

    #[test]
    fn db_config_options_reject_unknown_profile() {
        let err = db_config_from_options(Some("profile=fastest")).expect_err("unknown profile");
        assert!(
            err.to_string()
                .contains("unknown database profile 'fastest'")
        );
    }

    #[test]
    fn c_api_sets_and_clears_audit_context() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let actor_key = CString::new("actor").expect("key");
        let actor = CString::new("c-api-user").expect("value");
        assert_eq!(
            ddb_db_set_audit_context_text(db, actor_key.as_ptr(), actor.as_ptr(), 10),
            DDB_OK
        );

        let sql = CString::new("SELECT current_actor()").expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        let mut copied = DdbValue::default();
        assert_eq!(ddb_result_value_copy(result, 0, 0, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::Text as u32);
        let text = unsafe { std::slice::from_raw_parts(copied.data, copied.len) };
        assert_eq!(text, b"c-api-user");
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(ddb_db_clear_audit_context(db, actor_key.as_ptr()), DDB_OK);
        assert_eq!(
            ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_value_copy(result, 0, 0, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::Null as u32);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_boundary_converts_panics_into_panic_error_code() {
        let code = ffi_boundary(|| -> Result<()> { panic!("boom") });
        assert_eq!(code, DbErrorCode::Panic.as_u32());
        let message = LAST_ERROR.with(|slot| {
            slot.borrow()
                .as_ref()
                .expect("panic message")
                .to_str()
                .expect("utf8")
                .to_string()
        });
        assert!(message.contains("boom"));

        let mut json = ptr::null_mut();
        assert_eq!(ddb_last_error_json(&mut json), DDB_OK);
        let diagnostic = parse_json(&mut json);
        assert_eq!(
            diagnostic["code"],
            JsonValue::from(DbErrorCode::Panic.as_u32())
        );
        assert_eq!(diagnostic["subcode"], "internal.panic_captured");
        assert!(
            diagnostic["message"]
                .as_str()
                .expect("panic message")
                .contains("boom")
        );
    }

    #[test]
    fn last_error_json_reports_no_error_without_mutating_state() {
        clear_last_error();

        let mut json = ptr::null_mut();
        assert_eq!(ddb_last_error_json(&mut json), DDB_OK);
        assert!(json.is_null());
        assert!(ddb_last_error_message().is_null());
    }

    #[test]
    fn last_error_json_null_output_sets_error_state() {
        clear_last_error();

        assert_eq!(
            ddb_last_error_json(ptr::null_mut()),
            DbErrorCode::Internal.as_u32()
        );
        let message = unsafe { CStr::from_ptr(ddb_last_error_message()) }
            .to_str()
            .expect("message utf8");
        assert!(message.contains("out_json"));

        let mut json = ptr::null_mut();
        assert_eq!(ddb_last_error_json(&mut json), DDB_OK);
        assert!(!json.is_null());
        let diagnostic_text = unsafe { CStr::from_ptr(json) }
            .to_str()
            .expect("diagnostic utf8");
        let diagnostic =
            serde_json::from_str::<JsonValue>(diagnostic_text).expect("diagnostic json");
        assert_eq!(
            diagnostic["code"],
            JsonValue::from(DbErrorCode::Internal.as_u32())
        );
        assert_eq!(diagnostic["subcode"], "internal.invariant");
        assert_eq!(ddb_string_free(&mut json), DDB_OK);
    }

    #[test]
    fn last_error_json_returns_owned_diagnostic_and_preserves_message() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let sql = CString::new("SELECT * FROM nope").expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_ERR_SQL
        );

        let message_before = unsafe { CStr::from_ptr(ddb_last_error_message()) }
            .to_str()
            .expect("message utf8")
            .to_string();
        assert!(message_before.contains("nope"));

        let mut json = ptr::null_mut();
        assert_eq!(ddb_last_error_json(&mut json), DDB_OK);
        assert!(!json.is_null());
        let message_after = unsafe { CStr::from_ptr(ddb_last_error_message()) }
            .to_str()
            .expect("message utf8")
            .to_string();
        assert_eq!(message_after, message_before);

        let diagnostic_text = unsafe { CStr::from_ptr(json) }
            .to_str()
            .expect("diagnostic utf8")
            .to_string();
        let diagnostic =
            serde_json::from_str::<JsonValue>(&diagnostic_text).expect("diagnostic json");
        assert_eq!(diagnostic["code"], JsonValue::from(DDB_ERR_SQL));
        assert_eq!(diagnostic["code_name"], "ERR_SQL");
        assert_eq!(diagnostic["subcode"], "sql.relation_not_found");
        assert_eq!(diagnostic["relation"], "nope");
        assert_eq!(diagnostic["retryable"], false);
        assert_eq!(diagnostic["permanent"], true);
        assert!(diagnostic.get("sql").is_none());

        assert_eq!(ddb_string_free(&mut json), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn successful_ffi_call_clears_message_and_diagnostic_together() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let bad_sql = CString::new("SELECT * FROM nope").expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, bad_sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_ERR_SQL
        );
        let mut json = ptr::null_mut();
        assert_eq!(ddb_last_error_json(&mut json), DDB_OK);
        assert!(!json.is_null());

        let good_sql = CString::new("SELECT 1").expect("sql");
        assert_eq!(
            ddb_db_execute(db, good_sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert!(ddb_last_error_message().is_null());

        let mut cleared_json = ptr::null_mut();
        assert_eq!(ddb_last_error_json(&mut cleared_json), DDB_OK);
        assert!(cleared_json.is_null());
        assert_eq!(ddb_string_free(&mut json), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn result_and_handle_free_are_idempotent_when_callers_null_out_pointers() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(
            ddb_db_open_or_create(path.as_ptr(), &mut db),
            DDB_OK,
            "open_or_create failed: {:?}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
        );

        let sql = CString::new("SELECT 1").expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ddb_db_execute_queued_updates_queue_metrics() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE queued_items (id INTEGER PRIMARY KEY)").expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let insert = CString::new("INSERT INTO queued_items (id) VALUES (1)").expect("sql");
        assert_eq!(
            ddb_db_execute_queued(
                db,
                insert.as_ptr(),
                ptr::null(),
                0,
                DDB_WRITE_QUEUE_TIMEOUT_DEFAULT,
                &mut result,
            ),
            DDB_OK,
            "queued execute failed: {:?}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let mut metrics = DdbWriteQueueMetrics::default();
        assert_eq!(ddb_db_write_queue_metrics(db, &mut metrics), DDB_OK);
        assert_eq!(metrics.admitted, 1);
        assert_eq!(metrics.executed, 1);
        assert_eq!(metrics.committed, 1);
        assert_eq!(metrics.failed, 0);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ddb_db_execute_on_branch_supports_main_and_branch_params() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE items (id INT64 PRIMARY KEY, value TEXT)").expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let snapshot_json =
            CString::new("{\"op\":\"snapshot_create\",\"name\":\"execute-on-branch-snapshot\"}")
                .expect("snapshot request");
        let mut snapshot_out = ptr::null_mut();
        assert_eq!(
            ddb_db_branch_execute_json(db, snapshot_json.as_ptr(), &mut snapshot_out),
            DDB_OK,
            "create snapshot failed: {}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
                .to_str()
                .expect("utf8")
        );
        assert_eq!(ddb_string_free(&mut snapshot_out), DDB_OK);

        let create_branch_json = CString::new(
            "{\"op\":\"branch_create\",\"name\":\"work\",\"from\":\"execute-on-branch-snapshot\"}",
        )
        .expect("branch create request");
        let mut branch_out = ptr::null_mut();
        assert_eq!(
            ddb_db_branch_execute_json(db, create_branch_json.as_ptr(), &mut branch_out),
            DDB_OK,
            "create branch failed: {}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
                .to_str()
                .expect("utf8")
        );
        assert_eq!(ddb_string_free(&mut branch_out), DDB_OK);

        let params = [DdbValue {
            tag: DdbValueTag::Int64 as u32,
            int64_value: 1,
            ..DdbValue::default()
        }];
        let main_branch = CString::new("main").expect("main branch");
        let insert_sql =
            CString::new("INSERT INTO items VALUES ($1, 'from main exec')").expect("insert sql");
        let select_sql =
            CString::new("SELECT id, value FROM items WHERE id = $1").expect("select sql");
        let branch_insert_sql =
            CString::new("INSERT INTO items VALUES ($1, $2)").expect("branch insert sql");
        let branch_name = CString::new("work").expect("branch name");
        assert_eq!(
            ddb_db_execute_on_branch(
                db,
                main_branch.as_ptr(),
                insert_sql.as_ptr(),
                params.as_ptr(),
                params.len(),
                &mut result,
            ),
            DDB_OK,
            "execute_on_branch on main failed: {}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
                .to_str()
                .expect("utf8")
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(
            ddb_db_execute_on_branch(
                db,
                main_branch.as_ptr(),
                select_sql.as_ptr(),
                params.as_ptr(),
                params.len(),
                &mut result,
            ),
            DDB_OK,
        );

        let mut selected_rows = 0;
        assert_eq!(ddb_result_row_count(result, &mut selected_rows), DDB_OK);
        assert_eq!(selected_rows, 1);
        let mut value = DdbValue::default();
        assert_eq!(ddb_result_value_copy(result, 0, 0, &mut value), DDB_OK);
        assert_eq!(value.tag, DdbValueTag::Int64 as u32);
        assert_eq!(value.int64_value, 1);
        assert_eq!(ddb_value_dispose(&mut value), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let branch_text = b"from branch exec";
        let branch_params = [
            DdbValue {
                tag: DdbValueTag::Int64 as u32,
                int64_value: 2,
                ..DdbValue::default()
            },
            DdbValue {
                tag: DdbValueTag::Text as u32,
                data: branch_text.as_ptr().cast_mut(),
                len: branch_text.len(),
                ..DdbValue::default()
            },
        ];
        assert_eq!(
            ddb_db_execute_on_branch(
                db,
                branch_name.as_ptr(),
                branch_insert_sql.as_ptr(),
                branch_params.as_ptr(),
                branch_params.len(),
                &mut result,
            ),
            DDB_OK,
            "execute_on_branch on named branch failed: {}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
                .to_str()
                .expect("utf8")
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let branch_id_param = [DdbValue {
            tag: DdbValueTag::Int64 as u32,
            int64_value: 2,
            ..DdbValue::default()
        }];
        assert_eq!(
            ddb_db_execute_on_branch(
                db,
                branch_name.as_ptr(),
                select_sql.as_ptr(),
                branch_id_param.as_ptr(),
                branch_id_param.len(),
                &mut result,
            ),
            DDB_OK,
        );
        selected_rows = 0;
        assert_eq!(ddb_result_row_count(result, &mut selected_rows), DDB_OK);
        assert_eq!(selected_rows, 1);
        assert_eq!(ddb_result_value_copy(result, 0, 1, &mut value), DDB_OK);
        assert_eq!(value.tag, DdbValueTag::Text as u32);
        let branch_text = std::str::from_utf8(unsafe {
            std::slice::from_raw_parts(value.data.cast_const(), value.len)
        })
        .expect("branch text");
        assert_eq!(branch_text, "from branch exec");
        assert_eq!(ddb_value_dispose(&mut value), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(
            ddb_db_execute_on_branch(
                db,
                main_branch.as_ptr(),
                select_sql.as_ptr(),
                branch_id_param.as_ptr(),
                branch_id_param.len(),
                &mut result,
            ),
            DDB_OK,
        );
        selected_rows = 0;
        assert_eq!(ddb_result_row_count(result, &mut selected_rows), DDB_OK);
        assert_eq!(selected_rows, 0);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(
            ddb_db_execute_on_branch(
                db,
                branch_name.as_ptr(),
                select_sql.as_ptr(),
                branch_id_param.as_ptr(),
                branch_id_param.len(),
                &mut result,
            ),
            DDB_OK,
            "logged branch SQL with params should replay successfully"
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let missing_param_status = ddb_db_execute_on_branch(
            db,
            branch_name.as_ptr(),
            branch_insert_sql.as_ptr(),
            ptr::null(),
            0,
            &mut result,
        );
        assert_eq!(missing_param_status, DDB_ERR_SQL);
        assert!(
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
                .to_str()
                .expect("utf8")
                .contains("parameter $1 was not provided")
        );

        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ddb_db_prepare_uses_cache() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let sql = CString::new("SELECT 1").expect("sql");
        let mut first = ptr::null_mut();
        let mut second = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, sql.as_ptr(), &mut first), DDB_OK);
        assert_eq!(ddb_db_prepare(db, sql.as_ptr(), &mut second), DDB_OK);

        let first_statement = unsafe { (*first).prepared.statement_arc_for_tests() };
        let second_statement = unsafe { (*second).prepared.statement_arc_for_tests() };
        assert!(Arc::ptr_eq(&first_statement, &second_statement));

        assert_eq!(ddb_stmt_free(&mut first), DDB_OK);
        assert_eq!(ddb_stmt_free(&mut second), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_roundtrip_executes_and_copies_values() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)").expect("create");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let params = [
            DdbValue {
                tag: DdbValueTag::Int64 as u32,
                int64_value: 1,
                ..DdbValue::default()
            },
            DdbValue {
                tag: DdbValueTag::Text as u32,
                data: b"Ada".as_ptr().cast_mut(),
                len: 3,
                ..DdbValue::default()
            },
        ];
        let insert = CString::new("INSERT INTO items (id, name) VALUES ($1, $2)").expect("insert");
        assert_eq!(
            ddb_db_execute(
                db,
                insert.as_ptr(),
                params.as_ptr(),
                params.len(),
                &mut result
            ),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let select = CString::new("SELECT id, name FROM items").expect("select");
        assert_eq!(
            ddb_db_execute(db, select.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );

        let mut columns = 0;
        let mut rows = 0;
        assert_eq!(ddb_result_column_count(result, &mut columns), DDB_OK);
        assert_eq!(ddb_result_row_count(result, &mut rows), DDB_OK);
        assert_eq!(columns, 2);
        assert_eq!(rows, 1);

        let mut copied = DdbValue::default();
        assert_eq!(ddb_result_value_copy(result, 0, 1, &mut copied), DDB_OK);
        let text = std::str::from_utf8(unsafe {
            std::slice::from_raw_parts(copied.data.cast_const(), copied.len)
        })
        .expect("text");
        assert_eq!(text, "Ada");
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_roundtrip_copies_semantic_value_tags() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create = CString::new(
            "CREATE TABLE semantic_values (
                id INT64 PRIMARY KEY,
                ip IPADDR,
                network CIDR,
                day DATE,
                tod TIME,
                tsz TIMESTAMPTZ,
                span INTERVAL,
                mac MACADDR
            )",
        )
        .expect("create");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let insert = CString::new(
            "INSERT INTO semantic_values VALUES (
                1,
                '10.1.2.3',
                '10.1.2.99/24',
                '1970-01-03',
                '01:02:03.004005',
                '1970-01-01T00:00:00Z',
                '12 -3 4000000',
                '08:00:2b:01:02:03'
            )",
        )
        .expect("insert");
        let insert_status = ddb_db_execute(db, insert.as_ptr(), ptr::null(), 0, &mut result);
        assert_eq!(
            insert_status,
            DDB_OK,
            "insert failed: {}",
            unsafe { CStr::from_ptr(ddb_last_error_message()) }
                .to_str()
                .expect("utf8")
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let select =
            CString::new("SELECT ip, network, day, tod, tsz, span, mac FROM semantic_values")
                .expect("select");
        assert_eq!(
            ddb_db_execute(db, select.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );

        let mut rows = 0;
        let mut columns = 0;
        assert_eq!(ddb_result_row_count(result, &mut rows), DDB_OK);
        assert_eq!(ddb_result_column_count(result, &mut columns), DDB_OK);
        assert_eq!(rows, 1);
        assert_eq!(columns, 7);

        let mut copied = DdbValue::default();

        assert_eq!(ddb_result_value_copy(result, 0, 0, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::IpAddr as u32);
        assert_eq!(copied.ip_family, 4);
        assert_eq!(copied.ip_cidr_addr_bytes[..4], [10, 1, 2, 3]);
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_value_copy(result, 0, 1, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::Cidr as u32);
        assert_eq!(copied.ip_family, 4);
        assert_eq!(copied.cidr_prefix_len, 24);
        assert_eq!(copied.ip_cidr_addr_bytes[..4], [10, 1, 2, 0]);
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_value_copy(result, 0, 2, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::Date as u32);
        assert_eq!(copied.date_days, 2);
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_value_copy(result, 0, 3, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::Time as u32);
        assert_eq!(copied.time_micros, 3_723_004_005);
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_value_copy(result, 0, 4, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::TimestamptzMicros as u32);
        assert_eq!(copied.timestamptz_micros, 0);
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_value_copy(result, 0, 5, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::Interval as u32);
        assert_eq!(copied.interval_months, 12);
        assert_eq!(copied.interval_days, -3);
        assert_eq!(copied.interval_micros, 4_000_000);
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_value_copy(result, 0, 6, &mut copied), DDB_OK);
        assert_eq!(copied.tag, DdbValueTag::MacAddr as u32);
        assert_eq!(copied.ip_family, 6);
        assert_eq!(
            copied.ip_cidr_addr_bytes[..6],
            [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]
        );
        assert_eq!(ddb_value_dispose(&mut copied), DDB_OK);

        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn metadata_json_helpers_return_current_catalog_state() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let mut result = ptr::null_mut();
        for sql in [
            "CREATE TABLE parent (id INT64 PRIMARY KEY)",
            "CREATE TABLE child (id INT64 PRIMARY KEY, parent_id INT64 REFERENCES parent(id) ON DELETE CASCADE)",
            "CREATE INDEX idx_child_parent ON child (parent_id)",
            "CREATE VIEW child_ids AS SELECT id, parent_id FROM child",
            "CREATE TABLE audit_log (msg TEXT)",
            "CREATE TRIGGER child_ai AFTER INSERT ON child FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO audit_log VALUES (''changed'')')",
            "INSERT INTO parent VALUES (1)",
            "INSERT INTO child VALUES (1, 1)",
        ] {
            let sql = CString::new(sql).expect("sql");
            assert_eq!(
                ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
                DDB_OK
            );
            assert_eq!(ddb_result_free(&mut result), DDB_OK);
        }

        let mut tables_json = ptr::null_mut();
        assert_eq!(ddb_db_list_tables_json(db, &mut tables_json), DDB_OK);
        let tables_json = take_json(&mut tables_json);
        assert!(tables_json.contains("\"name\":\"child\""));
        assert!(tables_json.contains("\"row_count\":1"));
        let tables = serde_json::from_str::<JsonValue>(&tables_json).expect("tables json");
        let tables = tables.as_array().expect("tables array");
        let child_table = tables
            .iter()
            .find(|table| table["name"] == "child")
            .expect("child table in narrow tables");

        let child_name = CString::new("child").expect("name");
        let mut describe_json = ptr::null_mut();
        assert_eq!(
            ddb_db_describe_table_json(db, child_name.as_ptr(), &mut describe_json),
            DDB_OK
        );
        let describe_json = take_json(&mut describe_json);
        assert!(describe_json.contains("\"primary_key\":true"));
        assert!(describe_json.contains("\"referenced_table\":\"parent\""));
        assert!(describe_json.contains("\"on_delete\":\"CASCADE\""));

        let mut table_ddl = ptr::null_mut();
        assert_eq!(
            ddb_db_get_table_ddl(db, child_name.as_ptr(), &mut table_ddl),
            DDB_OK
        );
        let table_ddl = take_json(&mut table_ddl);
        assert!(table_ddl.contains("CREATE TABLE \"child\""));

        let mut indexes_json = ptr::null_mut();
        assert_eq!(ddb_db_list_indexes_json(db, &mut indexes_json), DDB_OK);
        let indexes_json = take_json(&mut indexes_json);
        assert!(indexes_json.contains("\"name\":\"idx_child_parent\""));
        assert!(indexes_json.contains("\"kind\":\"btree\""));
        assert!(indexes_json.contains("\"include_columns\":[]"));
        let indexes = serde_json::from_str::<JsonValue>(&indexes_json).expect("indexes json");
        let indexes = indexes.as_array().expect("indexes array");
        let child_index = indexes
            .iter()
            .find(|index| index["name"] == "idx_child_parent")
            .expect("idx_child_parent in narrow indexes");

        let mut views_json = ptr::null_mut();
        assert_eq!(ddb_db_list_views_json(db, &mut views_json), DDB_OK);
        let views_json = take_json(&mut views_json);
        assert!(views_json.contains("\"name\":\"child_ids\""));
        assert!(views_json.contains("\"dependencies\":[\"child\"]"));
        let views = serde_json::from_str::<JsonValue>(&views_json).expect("views json");
        let views = views.as_array().expect("views array");
        let child_view = views
            .iter()
            .find(|view| view["name"] == "child_ids")
            .expect("child view in narrow views");

        let view_name = CString::new("child_ids").expect("view");
        let mut view_ddl = ptr::null_mut();
        assert_eq!(
            ddb_db_get_view_ddl(db, view_name.as_ptr(), &mut view_ddl),
            DDB_OK
        );
        let view_ddl = take_json(&mut view_ddl);
        assert!(view_ddl.contains("CREATE VIEW"));
        assert!(view_ddl.contains("child_ids"));
        assert!(view_ddl.contains("SELECT id, parent_id FROM child"));

        let mut triggers_json = ptr::null_mut();
        assert_eq!(ddb_db_list_triggers_json(db, &mut triggers_json), DDB_OK);
        let triggers_json = take_json(&mut triggers_json);
        assert!(triggers_json.contains("\"name\":\"child_ai\""));
        assert!(triggers_json.contains("\"target_name\":\"child\""));
        let triggers = serde_json::from_str::<JsonValue>(&triggers_json).expect("triggers json");
        let triggers = triggers.as_array().expect("triggers array");
        let child_trigger = triggers
            .iter()
            .find(|trigger| trigger["name"] == "child_ai")
            .expect("child trigger in narrow triggers");

        let mut schema_snapshot_json = ptr::null_mut();
        assert_eq!(
            ddb_db_get_schema_snapshot_json(db, &mut schema_snapshot_json),
            DDB_OK
        );
        let schema_snapshot = parse_json(&mut schema_snapshot_json);
        assert_eq!(schema_snapshot["snapshot_version"].as_u64(), Some(1));
        assert!(schema_snapshot["schema_cookie"].as_u64().is_some());

        let mut tooling_metadata_json = ptr::null_mut();
        assert_eq!(
            ddb_db_get_tooling_metadata_json(db, &mut tooling_metadata_json),
            DDB_OK
        );
        let tooling_metadata = parse_json(&mut tooling_metadata_json);
        assert_eq!(tooling_metadata["metadata_version"].as_u64(), Some(1));
        assert_eq!(
            tooling_metadata["schema_fingerprint_algorithm"].as_str(),
            Some("sha256:decentdb-tooling-schema-v1")
        );
        assert_eq!(
            tooling_metadata["schema_fingerprint"]
                .as_str()
                .expect("schema fingerprint")
                .len(),
            64
        );
        assert_eq!(
            tooling_metadata["schema"]["snapshot_version"].as_u64(),
            Some(1)
        );
        assert_eq!(
            tooling_metadata["capabilities"]["query_contract_version"].as_u64(),
            Some(1)
        );
        assert_eq!(
            tooling_metadata["capabilities"]["query_describe"].as_bool(),
            Some(true)
        );
        let child_parent_type = tooling_metadata["column_type_metadata"]
            .as_array()
            .expect("column type metadata array")
            .iter()
            .find(|column| column["table_name"] == "child" && column["column_name"] == "parent_id")
            .expect("child parent_id tooling type metadata");
        assert_eq!(child_parent_type["column_type"].as_str(), Some("INT64"));
        assert_eq!(
            child_parent_type["type_info"]["c_value_tag"].as_u64(),
            Some(1)
        );

        let describe_sql =
            CString::new("SELECT id, parent_id FROM child WHERE parent_id = $1").expect("sql");
        let mut query_contract_json = ptr::null_mut();
        assert_eq!(
            ddb_db_describe_query_json(db, describe_sql.as_ptr(), &mut query_contract_json),
            DDB_OK
        );
        let query_contract = parse_json(&mut query_contract_json);
        assert_eq!(query_contract["contract_version"].as_u64(), Some(1));
        assert_eq!(query_contract["statement_kind"].as_str(), Some("query"));
        assert_eq!(query_contract["read_only"].as_bool(), Some(true));
        assert_eq!(
            query_contract["schema_fingerprint"],
            tooling_metadata["schema_fingerprint"]
        );
        assert_eq!(
            query_contract["parameters"][0]["type_name"].as_str(),
            Some("INT64")
        );
        assert_eq!(
            query_contract["parameters"][0]["source_column"].as_str(),
            Some("parent_id")
        );
        assert_eq!(
            query_contract["result_columns"][0]["name"].as_str(),
            Some("id")
        );
        assert_eq!(
            query_contract["result_columns"][1]["type_name"].as_str(),
            Some("INT64")
        );

        let mut storage_state_json = ptr::null_mut();
        assert_eq!(
            ddb_db_inspect_storage_state_json(db, &mut storage_state_json),
            DDB_OK
        );
        let storage_state = parse_json(&mut storage_state_json);
        assert!(storage_state["wal_file_size"].as_u64().is_some());
        assert!(storage_state["wal_versions"].as_u64().is_some());
        assert!(storage_state["active_readers"].as_u64().is_some());

        let snapshot_tables = schema_snapshot["tables"]
            .as_array()
            .expect("snapshot tables");
        let snapshot_child = snapshot_tables
            .iter()
            .find(|table| table["name"] == "child")
            .expect("child table in schema snapshot");
        for field in [
            "name",
            "temporary",
            "ddl",
            "row_count",
            "primary_key_columns",
            "checks",
            "foreign_keys",
            "columns",
        ] {
            assert!(
                snapshot_child.get(field).is_some(),
                "snapshot child table missing field {field}"
            );
        }

        let snapshot_views = schema_snapshot["views"].as_array().expect("snapshot views");
        let snapshot_child_view = snapshot_views
            .iter()
            .find(|view| view["name"] == "child_ids")
            .expect("child_ids view in schema snapshot");
        assert!(
            snapshot_child_view["ddl"]
                .as_str()
                .expect("snapshot view ddl string")
                .contains("CREATE VIEW")
        );

        let snapshot_indexes = schema_snapshot["indexes"]
            .as_array()
            .expect("snapshot indexes");
        let snapshot_child_index = snapshot_indexes
            .iter()
            .find(|index| index["name"] == "idx_child_parent")
            .expect("idx_child_parent index in schema snapshot");

        let snapshot_triggers = schema_snapshot["triggers"]
            .as_array()
            .expect("snapshot triggers");
        let snapshot_child_trigger = snapshot_triggers
            .iter()
            .find(|trigger| trigger["name"] == "child_ai")
            .expect("child_ai trigger in schema snapshot");

        assert_eq!(child_table["row_count"], snapshot_child["row_count"]);
        assert_eq!(
            child_table["primary_key_columns"],
            snapshot_child["primary_key_columns"]
        );
        assert_eq!(child_view["sql_text"], snapshot_child_view["sql_text"]);
        assert_eq!(child_index["kind"], snapshot_child_index["kind"]);
        assert_eq!(snapshot_child_index["kind"], "btree");
        assert_eq!(
            child_trigger["target_name"],
            snapshot_child_trigger["target_name"]
        );

        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_prepared_delete_with_correlated_exists_reports_affected_rows() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let mut result = ptr::null_mut();
        for sql in [
            r#"CREATE TABLE "del_artists" ("Id" INT64 PRIMARY KEY, "LibraryId" INT64, "Name" TEXT)"#,
            r#"CREATE TABLE "del_contributors" ("Id" INT64 PRIMARY KEY, "ArtistId" INT64, "Name" TEXT)"#,
            r#"INSERT INTO "del_artists" VALUES (1, 10, 'Artist1')"#,
            r#"INSERT INTO "del_artists" VALUES (2, 20, 'Artist2')"#,
            r#"INSERT INTO "del_contributors" VALUES (1, 1, 'Contrib1')"#,
            r#"INSERT INTO "del_contributors" VALUES (2, 2, 'Contrib2')"#,
        ] {
            let sql = CString::new(sql).expect("sql");
            assert_eq!(
                ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
                DDB_OK
            );
            assert_eq!(ddb_result_free(&mut result), DDB_OK);
        }

        let delete = CString::new(
            r#"
            DELETE FROM "del_contributors"
            WHERE EXISTS (
                SELECT 1 FROM "del_contributors" AS "c"
                INNER JOIN "del_artists" AS "a" ON "c"."ArtistId" = "a"."Id"
                WHERE "a"."LibraryId" = $1
                AND "del_contributors"."Id" = "c"."Id"
            )"#,
        )
        .expect("delete sql");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, delete.as_ptr(), &mut stmt), DDB_OK);
        assert_eq!(ddb_stmt_bind_int64(stmt, 1, 10), DDB_OK);

        let mut has_row = 1;
        assert_eq!(ddb_stmt_step(stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 0);

        let mut affected_rows = 0;
        assert_eq!(ddb_stmt_affected_rows(stmt, &mut affected_rows), DDB_OK);
        assert_eq!(affected_rows, 1);

        let count = CString::new(r#"SELECT COUNT(*) FROM "del_contributors""#).expect("count sql");
        assert_eq!(
            ddb_db_execute(db, count.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        let mut remaining = DdbValue::default();
        assert_eq!(ddb_result_value_copy(result, 0, 0, &mut remaining), DDB_OK);
        assert_eq!(remaining.int64_value, 1);
        assert_eq!(ddb_value_dispose(&mut remaining), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_execute_batch_i64_text_f64_inserts_rows() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE t (id INT64, name TEXT, score FLOAT64)").expect("create");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let insert = CString::new("INSERT INTO t VALUES ($1, $2, $3)").expect("insert");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);

        let ids = [1_i64, 2_i64, 3_i64];
        let names = [
            CString::new("a").expect("a"),
            CString::new("b").expect("b"),
            CString::new("c").expect("c"),
        ];
        let name_ptrs = names.iter().map(|name| name.as_ptr()).collect::<Vec<_>>();
        let name_lens = names
            .iter()
            .map(|name| name.as_bytes().len())
            .collect::<Vec<_>>();
        let scores = [1.5_f64, 2.5_f64, 3.5_f64];
        let mut affected_rows = 0_u64;
        assert_eq!(
            ddb_stmt_execute_batch_i64_text_f64(
                stmt,
                ids.len(),
                ids.as_ptr(),
                name_ptrs.as_ptr(),
                name_lens.as_ptr(),
                scores.as_ptr(),
                &mut affected_rows
            ),
            DDB_OK
        );
        assert_eq!(affected_rows, 3);

        let count_sql = CString::new("SELECT COUNT(*) FROM t").expect("count");
        assert_eq!(
            ddb_db_execute(db, count_sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        let mut count_value = DdbValue::default();
        assert_eq!(
            ddb_result_value_copy(result, 0, 0, &mut count_value),
            DDB_OK
        );
        assert_eq!(count_value.int64_value, 3);
        assert_eq!(ddb_value_dispose(&mut count_value), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_execute_batch_i64_inserts_rows() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create = CString::new("CREATE TABLE t (id INT64)").expect("create");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let insert = CString::new("INSERT INTO t VALUES ($1)").expect("insert");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);

        let ids = [10_i64, 20_i64, 30_i64, 40_i64];
        let mut affected_rows = 0_u64;
        assert_eq!(
            ddb_stmt_execute_batch_i64(stmt, ids.len(), ids.as_ptr(), &mut affected_rows),
            DDB_OK
        );
        assert_eq!(affected_rows, 4);

        let count_sql = CString::new("SELECT COUNT(*) FROM t").expect("count");
        assert_eq!(
            ddb_db_execute(db, count_sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        let mut count_value = DdbValue::default();
        assert_eq!(
            ddb_result_value_copy(result, 0, 0, &mut count_value),
            DDB_OK
        );
        assert_eq!(count_value.int64_value, 4);
        assert_eq!(ddb_value_dispose(&mut count_value), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_execute_batch_typed_after_empty_table_delete_checkpoint_reopen() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("typed-empty-delete.ddb");
        let path_c = CString::new(path.to_str().expect("utf8 path")).expect("path");
        let mut db = ptr::null_mut();
        assert_eq!(
            ddb_db_open_or_create(path_c.as_ptr(), &mut db),
            DDB_OK,
            "create database"
        );
        run_sql(
            db,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, year INT64)",
        );
        run_sql(db, "DELETE FROM t");
        assert_eq!(ddb_db_checkpoint(db), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);

        assert_eq!(ddb_db_open(path_c.as_ptr(), &mut db), DDB_OK);
        let insert = CString::new("INSERT INTO t VALUES ($1, $2, $3)").expect("insert");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);
        // `values_i64` packs every INT64/BOOLEAN parameter in row order, so
        // the id and year columns both live in this array.
        let i64_values = [1372866_i64, 1998_i64];
        let name = CString::new("").expect("name");
        let name_ptrs = [name.as_ptr()];
        let name_lens = [0_usize];
        let signature = CString::new("iti").expect("signature");
        let mut affected_rows = 0_u64;
        assert_eq!(
            ddb_stmt_execute_batch_typed(
                stmt,
                1,
                signature.as_ptr(),
                i64_values.as_ptr(),
                ptr::null(),
                name_ptrs.as_ptr(),
                name_lens.as_ptr(),
                &mut affected_rows,
            ),
            DDB_OK,
            "typed batch insert after empty-table delete + checkpoint + reopen"
        );
        assert_eq!(affected_rows, 1);
        assert_eq!(run_count(db, "t"), 1);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_execute_batch_typed_after_delete_all_paged_rows_checkpoint_reopen() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("typed-delete-all.ddb");
        let path_c = CString::new(path.to_str().expect("utf8 path")).expect("path");
        let mut db = ptr::null_mut();
        assert_eq!(ddb_db_open_or_create(path_c.as_ptr(), &mut db), DDB_OK);
        run_sql(db, "CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT)");

        // Seed several paged row chunks so the delete-all checkpoint must
        // compact (and previously persisted) multiple chunks.
        let insert = CString::new("INSERT INTO t VALUES ($1, $2)").expect("insert");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);
        let seed_rows = 800usize;
        let payload = "x".repeat(192);
        let ids: Vec<i64> = (0..seed_rows as i64).collect();
        let payloads: Vec<CString> = (0..seed_rows)
            .map(|_| CString::new(payload.as_str()).expect("payload"))
            .collect();
        let payload_ptrs: Vec<*const c_char> = payloads.iter().map(|p| p.as_ptr()).collect();
        let payload_lens: Vec<usize> = payloads.iter().map(|_| payload.len()).collect();
        let signature = CString::new("it").expect("signature");
        let mut affected_rows = 0_u64;
        assert_eq!(
            ddb_stmt_execute_batch_typed(
                stmt,
                seed_rows,
                signature.as_ptr(),
                ids.as_ptr(),
                ptr::null(),
                payload_ptrs.as_ptr(),
                payload_lens.as_ptr(),
                &mut affected_rows,
            ),
            DDB_OK
        );
        assert_eq!(affected_rows as usize, seed_rows);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_checkpoint(db), DDB_OK);
        run_sql(db, "DELETE FROM t");
        assert_eq!(ddb_db_checkpoint(db), DDB_OK);
        assert_eq!(run_count(db, "t"), 0);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);

        assert_eq!(ddb_db_open(path_c.as_ptr(), &mut db), DDB_OK);
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);
        let ids = [9001_i64];
        let payload = CString::new("after-delete").expect("payload");
        let payload_ptrs = [payload.as_ptr()];
        let payload_lens = [payload.as_bytes().len()];
        assert_eq!(
            ddb_stmt_execute_batch_typed(
                stmt,
                ids.len(),
                signature.as_ptr(),
                ids.as_ptr(),
                ptr::null(),
                payload_ptrs.as_ptr(),
                payload_lens.as_ptr(),
                &mut affected_rows,
            ),
            DDB_OK,
            "typed batch insert after delete-all + checkpoint + reopen"
        );
        assert_eq!(affected_rows, 1);
        assert_eq!(run_count(db, "t"), 1);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_rebind_values_execute_binds_mixed_rows() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);
        run_sql(
            db,
            "CREATE TABLE t (id INT64, name TEXT, score FLOAT64, active BOOL, payload BLOB, note TEXT)",
        );
        let insert = CString::new("INSERT INTO t VALUES ($1, $2, $3, $4, $5, $6)").expect("insert");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);

        let name = b"alpha";
        let payload = [1_u8, 2, 3, 4];
        let mut values = [DdbValue::default(); 6];
        values[0].tag = DdbValueTag::Int64 as u32;
        values[0].int64_value = 7;
        values[1].tag = DdbValueTag::Text as u32;
        values[1].data = name.as_ptr().cast_mut();
        values[1].len = name.len();
        values[2].tag = DdbValueTag::Float64 as u32;
        values[2].float64_value = 1.5;
        values[3].tag = DdbValueTag::Bool as u32;
        values[3].bool_value = 1;
        values[4].tag = DdbValueTag::Blob as u32;
        values[4].data = payload.as_ptr().cast_mut();
        values[4].len = payload.len();
        values[5].tag = DdbValueTag::Null as u32;

        let mut affected = 0_u64;
        assert_eq!(
            ddb_stmt_rebind_values_execute(stmt, values.as_ptr(), values.len(), &mut affected,),
            DDB_OK
        );
        assert_eq!(affected, 1);
        assert_eq!(
            ddb_stmt_rebind_values_execute(stmt, values.as_ptr(), values.len(), &mut affected,),
            DDB_OK
        );
        assert_eq!(affected, 1);
        assert_eq!(run_count(db, "t"), 2);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_execute_batch_values_and_rebind_step_row_view() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);
        run_sql(
            db,
            "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, score FLOAT64, active BOOL, payload BLOB)",
        );

        let insert = CString::new("INSERT INTO t VALUES ($1, $2, $3, $4, $5)").expect("insert");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);

        // Empty batch is a valid no-op.
        let mut affected = 99_u64;
        assert_eq!(
            ddb_stmt_execute_batch_values(stmt, ptr::null(), 0, 5, &mut affected),
            DDB_OK
        );
        assert_eq!(affected, 0);

        // Two mixed-nullable rows flattened row-major.
        let n1 = b"alice";
        let blob1 = [10_u8, 20];
        let mut batch = [DdbValue::default(); 10];
        batch[0].tag = DdbValueTag::Int64 as u32;
        batch[0].int64_value = 1;
        batch[1].tag = DdbValueTag::Text as u32;
        batch[1].data = n1.as_ptr().cast_mut();
        batch[1].len = n1.len();
        batch[2].tag = DdbValueTag::Float64 as u32;
        batch[2].float64_value = 4.25;
        batch[3].tag = DdbValueTag::Bool as u32;
        batch[3].bool_value = 1;
        batch[4].tag = DdbValueTag::Blob as u32;
        batch[4].data = blob1.as_ptr().cast_mut();
        batch[4].len = blob1.len();

        batch[5].tag = DdbValueTag::Int64 as u32;
        batch[5].int64_value = 2;
        batch[6].tag = DdbValueTag::Null as u32;
        batch[7].tag = DdbValueTag::Null as u32;
        batch[8].tag = DdbValueTag::Bool as u32;
        batch[8].bool_value = 0;
        batch[9].tag = DdbValueTag::Null as u32;

        assert_eq!(
            ddb_stmt_execute_batch_values(stmt, batch.as_ptr(), 2, 5, &mut affected),
            DDB_OK
        );
        assert_eq!(affected, 2);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);

        // Rebind + step row view on hit and miss.
        let select = CString::new("SELECT id, name, score FROM t WHERE id = $1").expect("select");
        let mut sel = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, select.as_ptr(), &mut sel), DDB_OK);

        let mut key = [DdbValue::default(); 1];
        key[0].tag = DdbValueTag::Int64 as u32;
        key[0].int64_value = 1;
        let mut out_vals: *const DdbValueView = ptr::null();
        let mut out_cols = 0_usize;
        let mut has_row = 0_u8;
        assert_eq!(
            ddb_stmt_rebind_values_step_row_view(
                sel,
                key.as_ptr(),
                1,
                &mut out_vals,
                &mut out_cols,
                &mut has_row,
            ),
            DDB_OK
        );
        assert_eq!(has_row, 1);
        assert_eq!(out_cols, 3);
        let views = unsafe { std::slice::from_raw_parts(out_vals, out_cols) };
        assert_eq!(views[0].int64_value, 1);
        assert_eq!(views[1].tag, DdbValueTag::Text as u32);
        assert_eq!(views[2].float64_value, 4.25);

        key[0].int64_value = 999;
        assert_eq!(
            ddb_stmt_rebind_values_step_row_view(
                sel,
                key.as_ptr(),
                1,
                &mut out_vals,
                &mut out_cols,
                &mut has_row,
            ),
            DDB_OK
        );
        assert_eq!(has_row, 0);
        assert_eq!(out_cols, 0);
        assert!(out_vals.is_null());

        assert_eq!(ddb_stmt_free(&mut sel), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_combined_row_view_fetch_returns_all_rows() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);
        run_sql(
            db,
            "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, score FLOAT64)",
        );
        run_sql(
            db,
            "INSERT INTO t (id, name, score) VALUES (1, 'Ada', 1.5), (2, 'Grace', 2.5), (3, 'Linus', 3.5)",
        );

        let select = CString::new("SELECT id, name, score FROM t ORDER BY id").expect("select");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, select.as_ptr(), &mut stmt), DDB_OK);
        let mut out_values: *const DdbValueView = ptr::null();
        let mut out_rows = 0_usize;
        let mut out_columns = 0_usize;
        assert_eq!(
            ddb_stmt_reset_step_fetch_row_views(
                stmt,
                &mut out_values,
                &mut out_rows,
                &mut out_columns,
            ),
            DDB_OK
        );
        assert_eq!(out_rows, 3);
        assert_eq!(out_columns, 3);
        let views = unsafe { std::slice::from_raw_parts(out_values, out_rows * out_columns) };
        assert_eq!(views[0].int64_value, 1);
        assert_eq!(views[1].tag, DdbValueTag::Text as u32);
        assert_eq!(views[2].float64_value, 1.5);
        assert_eq!(views[6].int64_value, 3);
        assert_eq!(views[8].float64_value, 3.5);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);

        let select_one =
            CString::new("SELECT id, name, score FROM t WHERE id = $1").expect("select one");
        assert_eq!(ddb_db_prepare(db, select_one.as_ptr(), &mut stmt), DDB_OK);
        let mut key = [DdbValue::default(); 1];
        key[0].tag = DdbValueTag::Int64 as u32;
        key[0].int64_value = 2;
        assert_eq!(
            ddb_stmt_rebind_values_fetch_row_views(
                stmt,
                key.as_ptr(),
                1,
                &mut out_values,
                &mut out_rows,
                &mut out_columns,
            ),
            DDB_OK
        );
        assert_eq!(out_rows, 1);
        assert_eq!(out_columns, 3);
        let views = unsafe { std::slice::from_raw_parts(out_values, out_rows * out_columns) };
        assert_eq!(views[0].int64_value, 2);
        assert_eq!(views[1].tag, DdbValueTag::Text as u32);
        assert_eq!(views[2].float64_value, 2.5);

        key[0].int64_value = 999;
        assert_eq!(
            ddb_stmt_rebind_values_fetch_row_views(
                stmt,
                key.as_ptr(),
                1,
                &mut out_values,
                &mut out_rows,
                &mut out_columns,
            ),
            DDB_OK
        );
        assert_eq!(out_rows, 0);
        assert_eq!(out_columns, 3);
        assert!(out_values.is_null());
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_compact_row_view_fetch_returns_all_rows() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);
        run_sql(
            db,
            "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, score FLOAT64)",
        );
        run_sql(
            db,
            "INSERT INTO t (id, name, score) VALUES (1, 'Ada', 1.5), (2, 'Grace', 2.5), (3, 'Linus', 3.5)",
        );

        let select = CString::new("SELECT id, name, score FROM t ORDER BY id").expect("select");
        let mut stmt = ptr::null_mut();
        assert_eq!(ddb_db_prepare(db, select.as_ptr(), &mut stmt), DDB_OK);
        let mut out_values: *const DdbCompactValue = ptr::null();
        let mut out_rows = 0_usize;
        let mut out_columns = 0_usize;
        assert_eq!(
            ddb_stmt_reset_step_fetch_compact_row_views(
                stmt,
                &mut out_values,
                &mut out_rows,
                &mut out_columns,
            ),
            DDB_OK
        );
        assert_eq!(out_rows, 3);
        assert_eq!(out_columns, 3);
        let cells = unsafe { std::slice::from_raw_parts(out_values, out_rows * out_columns) };
        assert_eq!(cells[0].tag, DdbValueTag::Int64 as u32);
        assert_eq!(unsafe { cells[0].value.int64_value }, 1);
        assert_eq!(cells[1].tag, DdbValueTag::Text as u32);
        let name = unsafe { cells[1].value.bytes };
        let name_bytes = unsafe { std::slice::from_raw_parts(name.data, name.len) };
        assert_eq!(name_bytes, b"Ada");
        assert_eq!(cells[2].tag, DdbValueTag::Float64 as u32);
        assert_eq!(unsafe { cells[2].value.float64_value }, 1.5);
        assert_eq!(unsafe { cells[6].value.int64_value }, 3);
        assert_eq!(unsafe { cells[8].value.float64_value }, 3.5);
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);

        let select_one =
            CString::new("SELECT id, name, score FROM t WHERE id = $1").expect("select one");
        assert_eq!(ddb_db_prepare(db, select_one.as_ptr(), &mut stmt), DDB_OK);
        let mut key = [DdbValue::default(); 1];
        key[0].tag = DdbValueTag::Int64 as u32;
        key[0].int64_value = 2;
        assert_eq!(
            ddb_stmt_rebind_values_fetch_compact_row_views(
                stmt,
                key.as_ptr(),
                1,
                &mut out_values,
                &mut out_rows,
                &mut out_columns,
            ),
            DDB_OK
        );
        assert_eq!(out_rows, 1);
        assert_eq!(out_columns, 3);
        let cells = unsafe { std::slice::from_raw_parts(out_values, out_rows * out_columns) };
        assert_eq!(unsafe { cells[0].value.int64_value }, 2);
        assert_eq!(unsafe { cells[2].value.float64_value }, 2.5);

        key[0].int64_value = 999;
        assert_eq!(
            ddb_stmt_rebind_values_fetch_compact_row_views(
                stmt,
                key.as_ptr(),
                1,
                &mut out_values,
                &mut out_rows,
                &mut out_columns,
            ),
            DDB_OK
        );
        assert_eq!(out_rows, 0);
        assert_eq!(out_columns, 3);
        assert!(out_values.is_null());
        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_execute_batch_typed_foreign_key_after_paged_parent_commit_and_reopen() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("typed-fk-paged.ddb");
        let path_c = CString::new(path.to_str().expect("utf8 path")).expect("path");
        let options = CString::new(
            "cache_size=64MB;paged_row_storage=true;wal_sync_mode=full;retain_paged_row_sources_after_commit=false",
        )
        .expect("options");
        let mut db = ptr::null_mut();
        assert_eq!(
            ddb_db_open_or_create_with_options(path_c.as_ptr(), options.as_ptr(), &mut db),
            DDB_OK
        );
        run_sql(db, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)");
        run_sql(
            db,
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id), amount REAL)",
        );

        let user_insert =
            CString::new("INSERT INTO users (id, name) VALUES ($1, $2)").expect("insert");
        let mut user_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(db, user_insert.as_ptr(), &mut user_stmt),
            DDB_OK
        );
        assert_eq!(ddb_db_begin_transaction(db), DDB_OK);
        let mut has_row = 0_u8;
        for id in 0_i64..1200 {
            let name = CString::new(format!("user-{id}")).expect("name");
            assert_eq!(ddb_stmt_bind_int64(user_stmt, 1, id), DDB_OK);
            assert_eq!(
                ddb_stmt_bind_text(user_stmt, 2, name.as_ptr(), name.as_bytes().len()),
                DDB_OK
            );
            assert_eq!(ddb_stmt_step(user_stmt, &mut has_row), DDB_OK);
            assert_eq!(has_row, 0);
            assert_eq!(ddb_stmt_reset(user_stmt), DDB_OK);
        }
        let mut lsn = 0_u64;
        assert_eq!(ddb_db_commit_transaction(db, &mut lsn), DDB_OK);
        assert_eq!(ddb_stmt_free(&mut user_stmt), DDB_OK);

        let child_insert =
            CString::new("INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)")
                .expect("insert");
        let signature = CString::new("iif").expect("signature");
        let mut child_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(db, child_insert.as_ptr(), &mut child_stmt),
            DDB_OK
        );
        let mut affected = 0_u64;
        let child_i64 = [1_i64, 5, 2, 6];
        let child_f64 = [1.5_f64, 2.5];
        assert_eq!(
            ddb_stmt_execute_batch_typed(
                child_stmt,
                2,
                signature.as_ptr(),
                child_i64.as_ptr(),
                child_f64.as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut affected,
            ),
            DDB_OK,
            "typed child batch insert after paged parent commit"
        );
        assert_eq!(affected, 2);
        assert_eq!(run_count(db, "orders"), 2);
        assert_eq!(ddb_stmt_free(&mut child_stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);

        assert_eq!(
            ddb_db_open_or_create_with_options(path_c.as_ptr(), options.as_ptr(), &mut db),
            DDB_OK
        );
        assert_eq!(
            ddb_db_prepare(db, child_insert.as_ptr(), &mut child_stmt),
            DDB_OK
        );
        let reopened_i64 = [3_i64, 7, 4, 8];
        let reopened_f64 = [3.5_f64, 4.5];
        assert_eq!(
            ddb_stmt_execute_batch_typed(
                child_stmt,
                2,
                signature.as_ptr(),
                reopened_i64.as_ptr(),
                reopened_f64.as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut affected,
            ),
            DDB_OK,
            "typed child batch insert after reopen"
        );
        assert_eq!(affected, 2);
        assert_eq!(run_count(db, "orders"), 4);

        let missing_i64 = [5_i64, 99_999];
        let missing_f64 = [1.0_f64];
        assert_eq!(
            ddb_stmt_execute_batch_typed(
                child_stmt,
                1,
                signature.as_ptr(),
                missing_i64.as_ptr(),
                missing_f64.as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut affected,
            ),
            DDB_ERR_CONSTRAINT,
            "missing parent key must be rejected"
        );
        assert_eq!(run_count(db, "orders"), 4);
        assert_eq!(ddb_stmt_free(&mut child_stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    fn run_sql(db: *mut DbHandle, sql: &str) {
        let sql = CString::new(sql).expect("sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK,
            "execute {sql:?}"
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
    }

    fn run_count(db: *mut DbHandle, table: &str) -> i64 {
        let sql = CString::new(format!("SELECT COUNT(*) FROM {table}")).expect("count sql");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, sql.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        let mut value = DdbValue::default();
        assert_eq!(ddb_result_value_copy(result, 0, 0, &mut value), DDB_OK);
        let count = value.int64_value;
        assert_eq!(ddb_value_dispose(&mut value), DDB_OK);
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        count
    }

    #[test]
    fn ffi_stmt_bind_uuid_round_trips_through_uuid_predicate() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create = CString::new("CREATE TABLE t (id INT64 PRIMARY KEY, api_key UUID UNIQUE)")
            .expect("create");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let insert = CString::new("INSERT INTO t (id, api_key) VALUES ($1, $2)").expect("insert");
        let mut insert_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(db, insert.as_ptr(), &mut insert_stmt),
            DDB_OK
        );

        let uuid = [0x10_u8; 16];
        assert_eq!(ddb_stmt_bind_int64(insert_stmt, 1, 1), DDB_OK);
        assert_eq!(ddb_stmt_bind_uuid(insert_stmt, 2, uuid.as_ptr()), DDB_OK);

        let mut has_row = 1;
        assert_eq!(ddb_stmt_step(insert_stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 0);
        assert_eq!(ddb_stmt_free(&mut insert_stmt), DDB_OK);

        let select = CString::new("SELECT id FROM t WHERE api_key = $1").expect("select");
        let mut select_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(db, select.as_ptr(), &mut select_stmt),
            DDB_OK
        );
        assert_eq!(ddb_stmt_bind_uuid(select_stmt, 1, uuid.as_ptr()), DDB_OK);
        assert_eq!(ddb_stmt_step(select_stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 1);

        let mut id = DdbValue::default();
        assert_eq!(ddb_stmt_value_copy(select_stmt, 0, &mut id), DDB_OK);
        assert_eq!(id.int64_value, 1);
        assert_eq!(ddb_value_dispose(&mut id), DDB_OK);

        assert_eq!(ddb_stmt_free(&mut select_stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_stmt_bind_geography_wkb_round_trips_spatial_value() {
        let mut db = ptr::null_mut();
        let path = CString::new(":memory:").expect("path");
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE places (id INT64 PRIMARY KEY, geog GEOGRAPHY(POINT,4326))")
                .expect("create");
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let insert = CString::new("INSERT INTO places VALUES ($1, $2)").expect("insert");
        let mut insert_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(db, insert.as_ptr(), &mut insert_stmt),
            DDB_OK
        );

        let mut point_wkb = vec![1_u8];
        point_wkb.extend_from_slice(&1_u32.to_le_bytes());
        point_wkb.extend_from_slice(&(-97.7431_f64).to_le_bytes());
        point_wkb.extend_from_slice(&30.2672_f64.to_le_bytes());
        assert_eq!(ddb_stmt_bind_int64(insert_stmt, 1, 1), DDB_OK);
        assert_eq!(
            ddb_stmt_bind_geography_wkb(insert_stmt, 2, point_wkb.as_ptr(), point_wkb.len()),
            DDB_OK
        );
        let mut has_row = 1;
        assert_eq!(ddb_stmt_step(insert_stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 0);
        assert_eq!(ddb_stmt_free(&mut insert_stmt), DDB_OK);

        let select = CString::new("SELECT geog FROM places WHERE id = 1").expect("select");
        let mut select_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(db, select.as_ptr(), &mut select_stmt),
            DDB_OK
        );
        assert_eq!(ddb_stmt_step(select_stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 1);

        let mut geog = DdbValue::default();
        assert_eq!(ddb_stmt_value_copy(select_stmt, 0, &mut geog), DDB_OK);
        assert_eq!(geog.tag, DdbValueTag::Geography as u32);
        assert_eq!(geog.len, point_wkb.len());
        // SAFETY: ddb_stmt_value_copy returned an owned buffer with geog.len bytes.
        let copied = unsafe { std::slice::from_raw_parts(geog.data, geog.len) };
        assert_eq!(copied, point_wkb.as_slice());
        assert_eq!(ddb_value_dispose(&mut geog), DDB_OK);

        assert_eq!(ddb_stmt_free(&mut select_stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_prepared_explicit_txn_can_commit_after_checkpoint_truncates_wal() {
        let unique = format!(
            "ffi-checkpoint-{}-{}.ddb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let path_buf = std::env::temp_dir().join(unique);
        let path = CString::new(path_buf.to_string_lossy().as_bytes()).expect("path");
        let mut db = ptr::null_mut();
        let mut result = ptr::null_mut();

        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)").expect("create");
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let seed_insert =
            CString::new("INSERT INTO t VALUES (1, 'before-checkpoint')").expect("seed insert");
        assert_eq!(
            ddb_db_execute(db, seed_insert.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(ddb_db_checkpoint(db), DDB_OK);

        let insert = CString::new("INSERT INTO t VALUES ($1, $2)").expect("insert");
        let text = CString::new("after-checkpoint").expect("text");
        let mut stmt = ptr::null_mut();
        let mut has_row = 1;
        let mut lsn = u64::MAX;

        assert_eq!(ddb_db_begin_transaction(db), DDB_OK);
        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);
        assert_eq!(ddb_stmt_bind_int64(stmt, 1, 2), DDB_OK);
        assert_eq!(
            ddb_stmt_bind_text(stmt, 2, text.as_ptr(), text.as_bytes().len()),
            DDB_OK
        );
        assert_eq!(ddb_stmt_step(stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 0);
        assert_eq!(ddb_db_commit_transaction(db, &mut lsn), DDB_OK);
        assert_ne!(lsn, u64::MAX);

        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);

        let _ = std::fs::remove_file(&path_buf);
        let mut wal_path = path_buf.clone();
        wal_path.as_mut_os_string().push(".wal");
        let _ = std::fs::remove_file(wal_path);
        let _ = std::fs::remove_file(path_buf.with_extension("ddb.shm"));
    }

    #[test]
    fn ffi_cached_prepared_stmt_can_commit_after_checkpoint_truncates_wal() {
        let unique = format!(
            "ffi-checkpoint-cached-{}-{}.ddb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let path_buf = std::env::temp_dir().join(unique);
        let path = CString::new(path_buf.to_string_lossy().as_bytes()).expect("path");
        let mut db = ptr::null_mut();
        let mut result = ptr::null_mut();
        let insert = CString::new("INSERT INTO t VALUES ($1, $2)").expect("insert");
        let first_text = CString::new("before-checkpoint").expect("first text");
        let second_text = CString::new("after-checkpoint").expect("second text");
        let mut stmt = ptr::null_mut();
        let mut has_row = 1;
        let mut lsn = u64::MAX;

        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)").expect("create");
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);

        assert_eq!(ddb_db_begin_transaction(db), DDB_OK);
        assert_eq!(ddb_stmt_bind_int64(stmt, 1, 1), DDB_OK);
        assert_eq!(
            ddb_stmt_bind_text(stmt, 2, first_text.as_ptr(), first_text.as_bytes().len()),
            DDB_OK
        );
        assert_eq!(ddb_stmt_step(stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 0);
        assert_eq!(ddb_db_commit_transaction(db, &mut lsn), DDB_OK);
        assert_ne!(lsn, u64::MAX);
        assert_eq!(ddb_stmt_reset(stmt), DDB_OK);
        assert_eq!(ddb_stmt_clear_bindings(stmt), DDB_OK);

        assert_eq!(ddb_db_checkpoint(db), DDB_OK);

        has_row = 1;
        lsn = u64::MAX;
        assert_eq!(ddb_db_begin_transaction(db), DDB_OK);
        assert_eq!(ddb_stmt_bind_int64(stmt, 1, 2), DDB_OK);
        assert_eq!(
            ddb_stmt_bind_text(stmt, 2, second_text.as_ptr(), second_text.as_bytes().len()),
            DDB_OK
        );
        assert_eq!(ddb_stmt_step(stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 0);
        assert_eq!(ddb_db_commit_transaction(db, &mut lsn), DDB_OK);
        assert_ne!(lsn, u64::MAX);

        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);

        let _ = std::fs::remove_file(&path_buf);
        let mut wal_path = path_buf.clone();
        wal_path.as_mut_os_string().push(".wal");
        let _ = std::fs::remove_file(wal_path);
        let _ = std::fs::remove_file(path_buf.with_extension("ddb.shm"));
    }

    #[test]
    fn ffi_reader_prepared_statement_refreshes_after_external_checkpoint() {
        let unique = format!(
            "ffi-checkpoint-reader-refresh-{}-{}.ddb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let path_buf = std::env::temp_dir().join(unique);
        let path = CString::new(path_buf.to_string_lossy().as_bytes()).expect("path");
        let mut setup = ptr::null_mut();
        let mut reader = ptr::null_mut();
        let mut writer = ptr::null_mut();
        let mut result = ptr::null_mut();

        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut setup), DDB_OK);
        let create = CString::new("CREATE TABLE t (id INTEGER)").expect("create");
        assert_eq!(
            ddb_db_execute(setup, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);
        assert_eq!(ddb_db_begin_transaction(setup), DDB_OK);
        for id in 0_i64..100_i64 {
            let insert = CString::new(format!("INSERT INTO t VALUES ({id})")).expect("insert");
            assert_eq!(
                ddb_db_execute(setup, insert.as_ptr(), ptr::null(), 0, &mut result),
                DDB_OK
            );
            assert_eq!(ddb_result_free(&mut result), DDB_OK);
        }
        let mut lsn = 0;
        assert_eq!(ddb_db_commit_transaction(setup, &mut lsn), DDB_OK);
        assert_eq!(ddb_db_free(&mut setup), DDB_OK);

        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut reader), DDB_OK);
        let select_all = CString::new("SELECT * FROM t").expect("select all");
        let mut select_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(reader, select_all.as_ptr(), &mut select_stmt),
            DDB_OK
        );
        let mut seen_rows = 0;
        loop {
            let mut has_row = 0;
            assert_eq!(ddb_stmt_step(select_stmt, &mut has_row), DDB_OK);
            if has_row == 0 {
                break;
            }
            seen_rows += 1;
        }
        assert_eq!(seen_rows, 100);
        assert_eq!(ddb_stmt_free(&mut select_stmt), DDB_OK);

        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut writer), DDB_OK);
        assert_eq!(ddb_db_begin_transaction(writer), DDB_OK);
        for id in 100_i64..200_i64 {
            let insert = CString::new(format!("INSERT INTO t VALUES ({id})")).expect("insert");
            assert_eq!(
                ddb_db_execute(writer, insert.as_ptr(), ptr::null(), 0, &mut result),
                DDB_OK
            );
            assert_eq!(ddb_result_free(&mut result), DDB_OK);
        }
        assert_eq!(ddb_db_commit_transaction(writer, &mut lsn), DDB_OK);
        assert_eq!(ddb_db_checkpoint(writer), DDB_OK);

        let count = CString::new("SELECT COUNT(*) FROM t").expect("count");
        let mut count_stmt = ptr::null_mut();
        assert_eq!(
            ddb_db_prepare(reader, count.as_ptr(), &mut count_stmt),
            DDB_OK
        );
        let mut has_row = 0;
        assert_eq!(ddb_stmt_step(count_stmt, &mut has_row), DDB_OK);
        assert_eq!(has_row, 1);
        let mut value = DdbValue::default();
        assert_eq!(ddb_stmt_value_copy(count_stmt, 0, &mut value), DDB_OK);
        assert_eq!(value.int64_value, 200);
        assert_eq!(ddb_value_dispose(&mut value), DDB_OK);

        assert_eq!(ddb_stmt_free(&mut count_stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut writer), DDB_OK);
        assert_eq!(ddb_db_free(&mut reader), DDB_OK);

        let _ = std::fs::remove_file(&path_buf);
        let mut wal_path = path_buf.clone();
        wal_path.as_mut_os_string().push(".wal");
        let _ = std::fs::remove_file(wal_path);
        let _ = std::fs::remove_file(path_buf.with_extension("ddb.shm"));
    }

    #[test]
    fn ffi_reused_prepared_stmt_across_checkpoint_keeps_explicit_txn_commit_working() {
        let unique = format!(
            "ffi-checkpoint-reuse-{}-{}.ddb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let path_buf = std::env::temp_dir().join(unique);
        let path = CString::new(path_buf.to_string_lossy().as_bytes()).expect("path");
        let mut db = ptr::null_mut();
        let mut result = ptr::null_mut();
        let insert = CString::new("INSERT INTO t VALUES ($1, $2)").expect("insert");
        let mut stmt = ptr::null_mut();
        let mut has_row = 1;
        let mut lsn = u64::MAX;

        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create =
            CString::new("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)").expect("create");
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(ddb_db_prepare(db, insert.as_ptr(), &mut stmt), DDB_OK);

        for chunk in 0_i64..4_i64 {
            assert_eq!(ddb_db_begin_transaction(db), DDB_OK);
            for i in 0_i64..64_i64 {
                let id = chunk * 64 + i + 1;
                let text = CString::new(format!("payload-{id}")).expect("text");
                assert_eq!(ddb_stmt_bind_int64(stmt, 1, id), DDB_OK);
                assert_eq!(
                    ddb_stmt_bind_text(stmt, 2, text.as_ptr(), text.as_bytes().len()),
                    DDB_OK
                );
                assert_eq!(ddb_stmt_step(stmt, &mut has_row), DDB_OK);
                assert_eq!(has_row, 0);
                assert_eq!(ddb_stmt_reset(stmt), DDB_OK);
                assert_eq!(ddb_stmt_clear_bindings(stmt), DDB_OK);
                has_row = 1;
            }
            assert_eq!(ddb_db_commit_transaction(db, &mut lsn), DDB_OK);
            assert_ne!(lsn, u64::MAX);
            if chunk % 2 == 1 {
                assert_eq!(ddb_db_checkpoint(db), DDB_OK);
            }
        }

        assert_eq!(ddb_stmt_free(&mut stmt), DDB_OK);
        assert_eq!(ddb_db_free(&mut db), DDB_OK);

        let _ = std::fs::remove_file(&path_buf);
        let mut wal_path = path_buf.clone();
        wal_path.as_mut_os_string().push(".wal");
        let _ = std::fs::remove_file(wal_path);
        let _ = std::fs::remove_file(path_buf.with_extension("ddb.shm"));
    }

    #[test]
    fn ffi_sync_json_bridge_covers_status_init_peer_scope_and_doctor() {
        let dir = tempfile::TempDir::with_prefix("decentdb-c-api-sync-json").unwrap();
        let path = dir.path().join("sync-json.ddb");
        let path = CString::new(path.to_string_lossy().as_bytes()).expect("path");
        let mut db = ptr::null_mut();
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create = CString::new("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)").unwrap();
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let status = sync_exec_json(db, &serde_json::json!({"op":"status"}));
        assert_eq!(status["enabled"], false);
        assert_eq!(status["replica_id"], serde_json::Value::Null);

        let status = sync_exec_json(
            db,
            &serde_json::json!({"op":"init_replica","replica_id":"node-a"}),
        );
        assert_eq!(status["enabled"], true);
        assert_eq!(status["replica_id"], "node-a");

        let peer = sync_exec_json(
            db,
            &serde_json::json!({
                "op":"add_peer",
                "name":"central",
                "endpoint":"https://central.example"
            }),
        );
        assert_eq!(peer["name"], "central");
        assert_eq!(peer["endpoint"], "https://central.example");

        let scope = sync_exec_json(
            db,
            &serde_json::json!({
                "op":"create_scope",
                "name":"tenant_42",
                "include_tables":["items"]
            }),
        );
        assert_eq!(scope["name"], "tenant_42");

        let binding = sync_exec_json(
            db,
            &serde_json::json!({
                "op":"bind_peer_scope",
                "peer_name":"central",
                "scope_name":"tenant_42"
            }),
        );
        assert_eq!(binding["peer_name"], "central");
        assert_eq!(binding["scope_name"], "tenant_42");

        let doctor = sync_exec_json(db, &serde_json::json!({"op":"doctor"}));
        assert!(doctor["highest_severity"].is_string());

        let batch = sync_exec_json(
            db,
            &serde_json::json!({
                "op":"export_batch",
                "since":0,
                "limit":10
            }),
        );
        assert_eq!(batch["record_count"], 0);

        let policy = sync_exec_json(
            db,
            &serde_json::json!({
                "op":"set_conflict_policy",
                "policy":"record"
            }),
        );
        assert_eq!(policy["default_policy"], "record");
        assert!(
            policy["origin_priority"]
                .as_array()
                .is_some_and(|items| items.is_empty())
        );

        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }

    #[test]
    fn ffi_sync_changeset_json_entrypoints_round_trip() {
        let dir = tempfile::TempDir::with_prefix("decentdb-c-api-changeset").unwrap();
        let src_path = CString::new(dir.path().join("src.ddb").to_string_lossy().as_bytes())
            .expect("src path");
        let dst_path = CString::new(dir.path().join("dst.ddb").to_string_lossy().as_bytes())
            .expect("dst path");
        let mut src = ptr::null_mut();
        let mut dst = ptr::null_mut();
        assert_eq!(ddb_db_open_or_create(src_path.as_ptr(), &mut src), DDB_OK);
        assert_eq!(ddb_db_open_or_create(dst_path.as_ptr(), &mut dst), DDB_OK);

        let create = CString::new("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)").unwrap();
        for db in [src, dst] {
            let mut result = ptr::null_mut();
            assert_eq!(
                ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
                DDB_OK
            );
            assert_eq!(ddb_result_free(&mut result), DDB_OK);
        }
        let _ = sync_exec_json(
            src,
            &serde_json::json!({"op":"init_replica","replica_id":"src"}),
        );
        let _ = sync_exec_json(
            dst,
            &serde_json::json!({"op":"init_replica","replica_id":"dst"}),
        );

        let insert = CString::new("INSERT INTO items (id, name) VALUES (1, 'one')").unwrap();
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(src, insert.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let changeset = changeset_exec_json(
            src,
            ddb_sync_changeset_create_json,
            &serde_json::json!({
                "source": {
                    "kind": "checkpoint",
                    "peer": "dst",
                    "since_sequence": 0
                }
            }),
        );
        assert_eq!(changeset["changeset_version"], 1);
        assert_eq!(changeset["records"].as_array().map(Vec::len), Some(1));

        let inspection = changeset_exec_json(
            src,
            ddb_sync_changeset_inspect_json,
            &serde_json::json!({
                "changeset": changeset,
                "options": {"check_local_compatibility": true}
            }),
        );
        assert_eq!(inspection["valid_envelope"], true);
        assert_eq!(inspection["record_count"], 1);

        let apply = changeset_exec_json(
            dst,
            ddb_sync_changeset_apply_json,
            &serde_json::json!({ "changeset": changeset }),
        );
        assert_eq!(apply["outcome"], "applied");
        assert_eq!(apply["rows_applied"], 1);

        let replay = changeset_exec_json(
            dst,
            ddb_sync_changeset_apply_json,
            &serde_json::json!({ "changeset": changeset }),
        );
        assert_eq!(replay["outcome"], "already_applied");

        let inverse = changeset_exec_json(
            src,
            ddb_sync_changeset_invert_json,
            &serde_json::json!({ "changeset": changeset }),
        );
        assert_eq!(inverse["records"][0]["operation"], "delete");

        assert_eq!(ddb_db_free(&mut src), DDB_OK);
        assert_eq!(ddb_db_free(&mut dst), DDB_OK);
    }

    #[test]
    fn ffi_watch_query_json_delivers_initial_and_invalidation_events() {
        let dir = tempfile::TempDir::with_prefix("decentdb-c-api-reactive").unwrap();
        let path = dir.path().join("reactive-json.ddb");
        let path = CString::new(path.to_string_lossy().as_bytes()).expect("path");
        let mut db = ptr::null_mut();
        assert_eq!(ddb_db_open_or_create(path.as_ptr(), &mut db), DDB_OK);

        let create = CString::new("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)").unwrap();
        let mut result = ptr::null_mut();
        assert_eq!(
            ddb_db_execute(db, create.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        let request = CString::new(r#"{"sql":"SELECT name FROM users ORDER BY id"}"#).unwrap();
        let mut watch = ptr::null_mut();
        assert_eq!(
            ddb_db_watch_query_json(db, request.as_ptr(), &mut watch),
            DDB_OK
        );

        let mut json_ptr = ptr::null_mut();
        assert_eq!(ddb_watch_next_json(watch, 1000, &mut json_ptr), DDB_OK);
        let initial = parse_json(&mut json_ptr);
        assert_eq!(initial["type"], "initial");

        let insert = CString::new("INSERT INTO users (id, name) VALUES (1, 'Ada')").unwrap();
        assert_eq!(
            ddb_db_execute(db, insert.as_ptr(), ptr::null(), 0, &mut result),
            DDB_OK
        );
        assert_eq!(ddb_result_free(&mut result), DDB_OK);

        assert_eq!(ddb_watch_next_json(watch, 1000, &mut json_ptr), DDB_OK);
        let event = parse_json(&mut json_ptr);
        assert_eq!(event["type"], "invalidate");
        assert_eq!(event["tables"][0], "users");

        assert_eq!(ddb_watch_close(&mut watch), DDB_OK);
        assert!(watch.is_null());
        assert_eq!(ddb_db_free(&mut db), DDB_OK);
    }
}
