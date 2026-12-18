//! Row serialization for table payloads.

use crate::error::{DbError, Result};
use smallvec::SmallVec;

use crate::record::compression::CompressionMode;
use crate::record::key::{append_wrapped_index_field, encode_row_field_value_index_key_into};
use crate::record::overflow::{OverflowPointer, read_overflow, write_overflow};
use crate::record::value::{
    Value, cidr_payload_len, decode_cidr_payload, decode_ip_addr_payload, decode_mac_addr_payload,
    encode_cidr_payload, encode_ip_addr_payload, encode_mac_addr_payload, ip_addr_payload_len,
    mac_addr_payload_len,
};
use crate::record::{
    decode_varint_u64, encode_varint_u64_into, zigzag_decode_u64, zigzag_encode_i64,
};
use crate::storage::page::PageStore;

pub(crate) const TAG_NULL: u8 = 0;
pub(crate) const TAG_INT64: u8 = 1;
pub(crate) const TAG_FLOAT64: u8 = 2;
pub(crate) const TAG_BOOL: u8 = 3;
pub(crate) const TAG_TEXT: u8 = 4;
pub(crate) const TAG_BLOB: u8 = 5;
pub(crate) const TAG_DECIMAL: u8 = 6;
pub(crate) const TAG_UUID: u8 = 7;
pub(crate) const TAG_TIMESTAMP: u8 = 8;
pub(crate) const TAG_TEXT_OVERFLOW: u8 = 9;
pub(crate) const TAG_BLOB_OVERFLOW: u8 = 10;
pub(crate) const TAG_GEOMETRY: u8 = 11;
pub(crate) const TAG_GEOGRAPHY: u8 = 12;
pub(crate) const TAG_ENUM: u8 = 13;
pub(crate) const TAG_IPADDR: u8 = 14;
pub(crate) const TAG_CIDR: u8 = 15;
pub(crate) const TAG_DATE: u8 = 16;
pub(crate) const TAG_TIME: u8 = 17;
pub(crate) const TAG_TIMESTAMP_TZ: u8 = 18;
pub(crate) const TAG_INTERVAL: u8 = 19;
pub(crate) const TAG_MACADDR: u8 = 20;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RowFieldSpan {
    pub(crate) tag: u8,
    pub(crate) start: usize,
    pub(crate) end: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Row {
    values: Vec<Value>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RowOverflowOptions {
    pub(crate) inline_threshold: usize,
    pub(crate) compression: CompressionMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TextSliceAt<'a> {
    Text(&'a str),
    NullOrNonText,
    NeedsFallback,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FastInt64Decode {
    Hit(Option<i64>),
    Miss,
}

#[inline]
fn checked_payload_end(offset: usize, payload_len: usize) -> Result<usize> {
    offset
        .checked_add(payload_len)
        .ok_or_else(|| DbError::corruption("field payload length exceeds address space"))
}

impl Default for RowOverflowOptions {
    fn default() -> Self {
        Self {
            inline_threshold: 512,
            compression: CompressionMode::Auto,
        }
    }
}

/// Result of extracting an index key directly from stored row bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RowIndexKeyOutcome {
    /// The key was written to the caller's output buffer.
    Encoded,
    /// A unique index field was NULL, so the row is not indexed.
    Skipped,
    /// One or more fields need the generic value-decoding path.
    Fallback,
}

impl Row {
    #[must_use]
    pub(crate) fn new(values: Vec<Value>) -> Self {
        Self { values }
    }

    #[must_use]
    pub(crate) fn values(&self) -> &[Value] {
        &self.values
    }

    pub(crate) fn into_values(self) -> Vec<Value> {
        self.values
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        Self::encode_values(self.values())
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_overflow::<crate::storage::page::InMemoryPageStore>(bytes, None)
    }

    #[inline(always)]
    pub(crate) fn decode_int64_at(bytes: &[u8], column_index: usize) -> Result<Option<i64>> {
        match Self::try_decode_int64_at_fast(bytes, column_index) {
            FastInt64Decode::Hit(value) => Ok(value),
            FastInt64Decode::Miss => Self::decode_int64_at_slow(bytes, column_index),
        }
    }

    #[inline(always)]
    fn try_decode_int64_at_fast(bytes: &[u8], column_index: usize) -> FastInt64Decode {
        let Some(&field_count) = bytes.first() else {
            return FastInt64Decode::Miss;
        };
        if field_count & 0x80 != 0 || column_index >= usize::from(field_count) {
            return FastInt64Decode::Miss;
        }

        let mut offset = 1_usize;
        for field_index in 0..=column_index {
            let Some(&tag) = bytes.get(offset) else {
                return FastInt64Decode::Miss;
            };
            let Some(payload_len_offset) = offset.checked_add(1) else {
                return FastInt64Decode::Miss;
            };
            let Some(&payload_len) = bytes.get(payload_len_offset) else {
                return FastInt64Decode::Miss;
            };
            if payload_len & 0x80 != 0 {
                return FastInt64Decode::Miss;
            }

            let Some(payload_offset) = payload_len_offset.checked_add(1) else {
                return FastInt64Decode::Miss;
            };
            let Some(payload_end) = payload_offset.checked_add(usize::from(payload_len)) else {
                return FastInt64Decode::Miss;
            };
            let Some(payload) = bytes.get(payload_offset..payload_end) else {
                return FastInt64Decode::Miss;
            };
            offset = payload_end;

            if field_index != column_index {
                continue;
            }

            return match tag {
                TAG_NULL if payload.is_empty() => FastInt64Decode::Hit(None),
                TAG_INT64 => Self::try_decode_short_int64(payload)
                    .map_or(FastInt64Decode::Miss, |value| {
                        FastInt64Decode::Hit(Some(value))
                    }),
                _ => FastInt64Decode::Miss,
            };
        }

        FastInt64Decode::Miss
    }

    #[inline(always)]
    fn try_decode_short_int64(payload: &[u8]) -> Option<i64> {
        let encoded = match payload {
            [first] if first & 0x80 == 0 => u64::from(*first),
            [first, second] if first & 0x80 != 0 && second & 0x80 == 0 => {
                u64::from(first & 0x7f) | (u64::from(*second) << 7)
            }
            [first, second, third]
                if first & 0x80 != 0 && second & 0x80 != 0 && third & 0x80 == 0 =>
            {
                u64::from(first & 0x7f)
                    | (u64::from(second & 0x7f) << 7)
                    | (u64::from(*third) << 14)
            }
            _ => return None,
        };
        Some(zigzag_decode_u64(encoded))
    }

    #[cold]
    #[inline(never)]
    fn decode_int64_at_slow(bytes: &[u8], column_index: usize) -> Result<Option<i64>> {
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if column_index >= field_count {
            return Err(DbError::corruption("row field index exceeds field count"));
        }

        for field_index in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            if field_index != column_index {
                continue;
            }

            return match tag {
                TAG_NULL => {
                    if !payload.is_empty() {
                        return Err(DbError::corruption("NULL field must have empty payload"));
                    }
                    Ok(None)
                }
                TAG_INT64 => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption("INT64 payload has trailing bytes"));
                    }
                    Ok(Some(zigzag_decode_u64(encoded)))
                }
                _ => Err(DbError::corruption(
                    "row field is not encoded as an INT64 value",
                )),
            };
        }

        Err(DbError::corruption("row field index exceeds field count"))
    }

    pub(crate) fn text_slice_at<'a>(
        bytes: &'a [u8],
        column_index: usize,
    ) -> Result<TextSliceAt<'a>> {
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if column_index >= field_count {
            return Err(DbError::corruption("row field index exceeds field count"));
        }

        for field_index in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            if field_index != column_index {
                continue;
            }

            return match tag {
                TAG_TEXT => {
                    let text = std::str::from_utf8(payload)
                        .map_err(|_| DbError::corruption("invalid UTF-8 text payload"))?;
                    Ok(TextSliceAt::Text(text))
                }
                TAG_TEXT_OVERFLOW => Ok(TextSliceAt::NeedsFallback),
                _ => Ok(TextSliceAt::NullOrNonText),
            };
        }

        Err(DbError::corruption("row field index exceeds field count"))
    }

    pub(crate) fn decode_float64_at(bytes: &[u8], column_index: usize) -> Result<Option<f64>> {
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if column_index >= field_count {
            return Err(DbError::corruption("row field index exceeds field count"));
        }

        for field_index in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            if field_index != column_index {
                continue;
            }

            return match tag {
                TAG_NULL => {
                    if !payload.is_empty() {
                        return Err(DbError::corruption("NULL field must have empty payload"));
                    }
                    Ok(None)
                }
                TAG_FLOAT64 => {
                    let bytes: [u8; 8] = payload
                        .try_into()
                        .map_err(|_| DbError::corruption("FLOAT64 payload length is invalid"))?;
                    Ok(Some(f64::from_le_bytes(bytes)))
                }
                _ => Err(DbError::corruption(
                    "row field is not encoded as a FLOAT64 value",
                )),
            };
        }

        Err(DbError::corruption("row field index exceeds field count"))
    }

    pub(crate) fn decode_projection_with_overflow<S: PageStore>(
        bytes: &[u8],
        store: Option<&S>,
        projection_indexes: &[usize],
    ) -> Result<Vec<Value>> {
        if projection_indexes.is_empty() {
            return Ok(Vec::new());
        }
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if projection_indexes
            .iter()
            .any(|column_index| *column_index >= field_count)
        {
            return Err(DbError::corruption("row field index exceeds field count"));
        }

        let mut projected: Vec<Option<Value>> = vec![None; projection_indexes.len()];
        let mut remaining = projection_indexes.len();
        for field_index in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            let mut first_projection_offset: Option<usize> = None;
            for (projection_offset, projection_index) in projection_indexes.iter().enumerate() {
                if *projection_index != field_index {
                    continue;
                }
                if let Some(first_projection_offset) = first_projection_offset {
                    let value = projected[first_projection_offset]
                        .as_ref()
                        .ok_or_else(|| DbError::internal("projected row value missing"))?
                        .clone();
                    projected[projection_offset] = Some(value);
                    remaining = remaining.saturating_sub(1);
                } else {
                    projected[projection_offset] =
                        Some(Self::decode_value_with_overflow(tag, payload, store)?);
                    remaining = remaining.saturating_sub(1);
                    first_projection_offset = Some(projection_offset);
                }
            }
            if remaining == 0 {
                break;
            }
        }

        projected
            .into_iter()
            .map(|value| {
                value.ok_or_else(|| DbError::corruption("projected row field was not decoded"))
            })
            .collect()
    }

    pub(crate) fn decode_projection_sorted_unique_with_overflow<S: PageStore>(
        bytes: &[u8],
        store: Option<&S>,
        projection_indexes: &[usize],
    ) -> Result<Vec<Value>> {
        if projection_indexes.is_empty() {
            return Ok(Vec::new());
        }
        if projection_indexes
            .windows(2)
            .any(|window| window[0] >= window[1])
        {
            return Self::decode_projection_with_overflow(bytes, store, projection_indexes);
        }

        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if projection_indexes
            .last()
            .is_some_and(|column_index| *column_index >= field_count)
        {
            return Err(DbError::corruption("row field index exceeds field count"));
        }

        let mut projected = Vec::with_capacity(projection_indexes.len());
        let mut projection_offset = 0usize;
        let mut next_projection = projection_indexes[projection_offset];
        for field_index in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            if field_index != next_projection {
                continue;
            }

            projected.push(Self::decode_value_with_overflow(tag, payload, store)?);
            projection_offset += 1;
            if projection_offset == projection_indexes.len() {
                return Ok(projected);
            }
            next_projection = projection_indexes[projection_offset];
        }

        Err(DbError::corruption("projected row field was not decoded"))
    }

    /// Decodes only the columns at `projection_indexes` (which must be sorted
    /// and unique) into a full-width row buffer, filling every other column
    /// with `NULL`.
    ///
    /// Paged-table scans use this for column-projection pushdown: unreferenced
    /// columns are skipped without allocating their `Value`s, while the buffer
    /// keeps the column positions the evaluator expects. `values` is reused
    /// across rows, so a scan of millions of rows performs no per-row `Vec`
    /// allocation (DDB-113).
    pub(crate) fn decode_projection_scatter_into<S: PageStore>(
        bytes: &[u8],
        store: Option<&S>,
        projection_indexes: &[usize],
        column_count: usize,
        values: &mut Vec<Value>,
    ) -> Result<()> {
        values.clear();
        values.resize(column_count, Value::Null);
        if projection_indexes.is_empty() {
            return Ok(());
        }

        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        let mut projection_offset = 0usize;
        let mut next_projection = projection_indexes[projection_offset];
        for field_index in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            if field_index != next_projection {
                continue;
            }
            let value = Self::decode_value_with_overflow(tag, payload, store)?;
            if let Some(slot) = values.get_mut(field_index) {
                *slot = value;
            }
            projection_offset += 1;
            if projection_offset == projection_indexes.len() {
                return Ok(());
            }
            next_projection = projection_indexes[projection_offset];
        }
        // Rows written before a column was added encode fewer fields; the
        // missing columns stay `NULL`, matching their implicit default.
        Ok(())
    }

    /// Builds the transient equality-key encoding for the columns at
    /// `column_indexes` directly from stored row bytes.
    ///
    /// The bytes are identical to `Row::encode` over
    /// `row.iter().map(equality_key_value)` for the same columns, so grouped
    /// scans can probe a hash map without constructing `Value`s (DDB-113).
    /// `column_indexes` must be strictly ascending.
    ///
    /// Returns `Ok(false)` when a selected field uses an overflow-chain tag,
    /// which paged table chunks never contain; the caller then falls back to
    /// value decoding.
    pub(crate) fn encode_equality_key_from_row_into(
        bytes: &[u8],
        column_indexes: &[usize],
        output: &mut Vec<u8>,
    ) -> Result<bool> {
        output.clear();
        encode_varint_u64_into(
            u64::try_from(column_indexes.len())
                .map_err(|_| DbError::constraint("equality key field count exceeds u64"))?,
            output,
        );
        if column_indexes.is_empty() {
            return Ok(true);
        }
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        let mut column_offset = 0usize;
        let mut next_column = column_indexes[column_offset];
        for field_index in 0..field_count {
            let tag_offset = offset;
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;
            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload = bytes
                .get(offset..checked_payload_end(offset, payload_len)?)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset += payload_len;
            if field_index != next_column {
                continue;
            }
            match tag {
                TAG_TIMESTAMP_TZ => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption(
                            "TIMESTAMPTZ payload has trailing bytes",
                        ));
                    }
                    Self::encode_value_into(
                        &Value::TimestampMicros(zigzag_decode_u64(encoded)),
                        output,
                    )?;
                }
                TAG_DECIMAL => {
                    let scale = *payload
                        .first()
                        .ok_or_else(|| DbError::corruption("DECIMAL payload missing scale"))?;
                    let (encoded, consumed) = decode_varint_u64(&payload[1..])?;
                    if consumed + 1 != payload.len() {
                        return Err(DbError::corruption("DECIMAL payload has trailing bytes"));
                    }
                    let (scaled, scale) =
                        crate::record::value::normalize_decimal(zigzag_decode_u64(encoded), scale);
                    Self::encode_value_into(&Value::Decimal { scaled, scale }, output)?;
                }
                TAG_TEXT_OVERFLOW | TAG_BLOB_OVERFLOW => return Ok(false),
                _ => {
                    output.extend_from_slice(&bytes[tag_offset..offset]);
                }
            }
            column_offset += 1;
            if column_offset == column_indexes.len() {
                return Ok(true);
            }
            next_column = column_indexes[column_offset];
        }
        Err(DbError::corruption(
            "equality key column exceeds stored row field count",
        ))
    }

    /// Encodes an index key directly from stored row bytes for a plain-column
    /// index, avoiding intermediate `Value`/string allocations on the common
    /// path. `needed_positions` is the sorted, deduplicated set of row columns
    /// to read; `key_span_indices` maps each index column (in key order) to an
    /// entry in that set. Returns [`RowIndexKeyOutcome::Fallback`] when the
    /// caller must decode values instead (overflow chains, unsupported value
    /// types, or legacy composite-key encoding).
    pub(crate) fn row_field_spans(
        bytes: &[u8],
        needed_positions: &[usize],
        spans: &mut SmallVec<[RowFieldSpan; 8]>,
    ) -> Result<()> {
        debug_assert!(
            needed_positions
                .windows(2)
                .all(|window| window[0] < window[1])
        );
        spans.clear();
        spans.resize(
            needed_positions.len(),
            RowFieldSpan {
                tag: TAG_NULL,
                start: 0,
                end: 0,
            },
        );
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        let mut next_needed = 0usize;
        let mut field_index = 0usize;
        while field_index < field_count && next_needed < needed_positions.len() {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;
            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            if payload_end > bytes.len() {
                return Err(DbError::corruption("truncated row field payload"));
            }
            if field_index == needed_positions[next_needed] {
                spans[next_needed] = RowFieldSpan {
                    tag,
                    start: offset,
                    end: payload_end,
                };
                next_needed += 1;
            }
            offset = payload_end;
            field_index += 1;
        }
        Ok(())
    }

    /// Locates the raw serialized span `[field_start..field_end]` and payload
    /// slice `[span.start..span.end]` for a single column without decoding any
    /// other fields. Returns `Ok(None)` when the serialized row has fewer than
    /// `column_index + 1` fields.
    pub(crate) fn locate_field_span(
        bytes: &[u8],
        column_index: usize,
    ) -> Result<Option<(usize, usize, RowFieldSpan)>> {
        if let Some(&field_count_byte) = bytes.first()
            && field_count_byte & 0x80 == 0
        {
            let field_count = usize::from(field_count_byte);
            if column_index >= field_count {
                return Ok(None);
            }
            let mut offset = 1_usize;
            for field_index in 0..=column_index {
                let field_start = offset;
                let tag = *bytes
                    .get(offset)
                    .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
                offset += 1;
                let (payload_len, len_bytes) =
                    if let Some(&b) = bytes.get(offset) && b & 0x80 == 0 {
                        (usize::from(b), 1)
                    } else {
                        let (v, n) = decode_varint_u64(&bytes[offset..])?;
                        let v = usize::try_from(v)
                            .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
                        (v, n)
                    };
                offset += len_bytes;
                let payload_end = checked_payload_end(offset, payload_len)?;
                if payload_end > bytes.len() {
                    return Err(DbError::corruption("truncated row field payload"));
                }
                if field_index == column_index {
                    return Ok(Some((
                        field_start,
                        payload_end,
                        RowFieldSpan {
                            tag,
                            start: offset,
                            end: payload_end,
                        },
                    )));
                }
                offset = payload_end;
            }
            return Ok(None);
        }

        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if column_index >= field_count {
            return Ok(None);
        }
        for field_index in 0..=column_index {
            let field_start = offset;
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;
            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            if payload_end > bytes.len() {
                return Err(DbError::corruption("truncated row field payload"));
            }
            if field_index == column_index {
                return Ok(Some((
                    field_start,
                    payload_end,
                    RowFieldSpan {
                        tag,
                        start: offset,
                        end: payload_end,
                    },
                )));
            }
            offset = payload_end;
        }
        Ok(None)
    }

    #[inline(always)]
    pub(crate) fn decode_int64_span_payload(payload: &[u8]) -> Option<i64> {
        if let Some(v) = Self::try_decode_short_int64(payload) {
            return Some(v);
        }
        let (encoded, consumed) = decode_varint_u64(payload).ok()?;
        (consumed == payload.len()).then(|| zigzag_decode_u64(encoded))
    }

    #[inline(always)]
    pub(crate) fn encode_int64_field_into_buf(value: i64, out: &mut [u8; 16]) -> usize {
        let mut val_buf = [0_u8; 10];
        let val_len = encode_varint_u64_fixed(zigzag_encode_i64(value), &mut val_buf);
        out[0] = TAG_INT64;
        out[1] = val_len as u8;
        out[2..2 + val_len].copy_from_slice(&val_buf[..val_len]);
        2 + val_len
    }

    #[inline(always)]
    pub(crate) fn encode_float64_field_into_buf(value: f64, out: &mut [u8; 10]) {
        out[0] = TAG_FLOAT64;
        out[1] = 8;
        out[2..10].copy_from_slice(&value.to_le_bytes());
    }

    /// Encodes an index key directly from pre-extracted row field spans.
    pub(crate) fn encode_index_key_from_spans(
        bytes: &[u8],
        spans: &[RowFieldSpan],
        key_span_indices: &[usize],
        unique: bool,
        composite_v2: bool,
        field_scratch: &mut Vec<u8>,
        output: &mut Vec<u8>,
    ) -> Result<RowIndexKeyOutcome> {
        if key_span_indices.is_empty() {
            return Ok(RowIndexKeyOutcome::Fallback);
        }
        if key_span_indices.len() > 1 && !composite_v2 {
            return Ok(RowIndexKeyOutcome::Fallback);
        }
        if unique
            && key_span_indices
                .iter()
                .any(|&span_index| spans[span_index].tag == TAG_NULL)
        {
            return Ok(RowIndexKeyOutcome::Skipped);
        }
        if key_span_indices.len() == 1 {
            let span = spans[key_span_indices[0]];
            output.clear();
            if !encode_row_field_value_index_key_into(
                span.tag,
                &bytes[span.start..span.end],
                output,
            )? {
                output.clear();
                return Ok(RowIndexKeyOutcome::Fallback);
            }
            return Ok(RowIndexKeyOutcome::Encoded);
        }
        output.clear();
        for &span_index in key_span_indices {
            let span = spans[span_index];
            field_scratch.clear();
            if !encode_row_field_value_index_key_into(
                span.tag,
                &bytes[span.start..span.end],
                field_scratch,
            )? {
                output.clear();
                return Ok(RowIndexKeyOutcome::Fallback);
            }
            append_wrapped_index_field(output, field_scratch);
        }
        Ok(RowIndexKeyOutcome::Encoded)
    }

    /// Decodes one pre-extracted field span. Returns `None` for overflow
    /// fields because resolving them requires a page store.
    pub(crate) fn decode_span_value(bytes: &[u8], span: &RowFieldSpan) -> Result<Option<Value>> {
        if matches!(span.tag, TAG_TEXT_OVERFLOW | TAG_BLOB_OVERFLOW) {
            return Ok(None);
        }
        let payload = bytes
            .get(span.start..span.end)
            .ok_or_else(|| DbError::corruption("row field span exceeded row bytes"))?;
        Self::decode_value_with_overflow::<crate::storage::page::InMemoryPageStore>(
            span.tag, payload, None,
        )
        .map(Some)
    }

    /// Encodes an index key directly from stored row bytes for a plain-column
    /// index, avoiding intermediate `Value`/string allocations on the common
    /// path. `needed_positions` is the sorted, deduplicated set of row columns
    /// to read; `key_span_indices` maps each index column (in key order) to an
    /// entry in that set. Returns [`RowIndexKeyOutcome::Fallback`] when the
    /// caller must decode values instead (overflow chains, unsupported value
    /// types, or legacy composite-key encoding).
    pub(crate) fn encode_index_key_from_row_into(
        bytes: &[u8],
        needed_positions: &[usize],
        key_span_indices: &[usize],
        unique: bool,
        composite_v2: bool,
        field_scratch: &mut Vec<u8>,
        output: &mut Vec<u8>,
    ) -> Result<RowIndexKeyOutcome> {
        if key_span_indices.is_empty() {
            return Ok(RowIndexKeyOutcome::Fallback);
        }
        if key_span_indices.len() > 1 && !composite_v2 {
            return Ok(RowIndexKeyOutcome::Fallback);
        }
        let mut spans = SmallVec::<[RowFieldSpan; 8]>::new();
        Self::row_field_spans(bytes, needed_positions, &mut spans)?;
        Self::encode_index_key_from_spans(
            bytes,
            &spans,
            key_span_indices,
            unique,
            composite_v2,
            field_scratch,
            output,
        )
    }

    pub(crate) fn encoded_prefix_matches(bytes: &[u8], prefix: &[Value]) -> Result<bool> {
        if prefix.is_empty() {
            return Ok(true);
        }
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        let field_count = usize::try_from(field_count)
            .map_err(|_| DbError::corruption("row field count exceeds usize"))?;
        if prefix.len() > field_count {
            return Ok(false);
        }

        for expected in prefix {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            let actual = Self::decode_value_with_overflow::<crate::storage::page::InMemoryPageStore>(
                tag, payload, None,
            )?;
            if &actual != expected {
                return Ok(false);
            }
        }

        Ok(true)
    }

    pub(crate) fn encode_with_overflow<S: PageStore>(
        &self,
        store: Option<&mut S>,
        options: RowOverflowOptions,
    ) -> Result<Vec<u8>> {
        let mut encoded = Vec::new();
        Self::encode_values_into_with_overflow(self.values(), &mut encoded, store, options)?;
        Ok(encoded)
    }

    pub(crate) fn encode_values(values: &[Value]) -> Result<Vec<u8>> {
        let mut encoded = Vec::new();
        Self::encode_values_into_with_overflow::<crate::storage::page::InMemoryPageStore>(
            values,
            &mut encoded,
            None,
            RowOverflowOptions {
                inline_threshold: usize::MAX,
                compression: CompressionMode::Auto,
            },
        )?;
        Ok(encoded)
    }

    pub(crate) fn encode_values_into(values: &[Value], output: &mut Vec<u8>) -> Result<()> {
        output.clear();
        Self::encode_values_into_with_overflow::<crate::storage::page::InMemoryPageStore>(
            values,
            output,
            None,
            RowOverflowOptions {
                inline_threshold: usize::MAX,
                compression: CompressionMode::Auto,
            },
        )
    }

    fn encode_values_into_with_overflow<S: PageStore>(
        values: &[Value],
        output: &mut Vec<u8>,
        mut store: Option<&mut S>,
        options: RowOverflowOptions,
    ) -> Result<()> {
        encode_varint_u64_into(
            u64::try_from(values.len())
                .map_err(|_| DbError::constraint("row field count exceeds u64"))?,
            output,
        );

        for value in values {
            Self::encode_value_into_with_overflow(value, output, store.as_deref_mut(), options)?;
        }
        Ok(())
    }

    /// Encodes one value with the row-field encoding.
    ///
    /// Shared by full-row encoding and by transient equality-key encoding so
    /// both paths produce byte-identical keys (DDB-113).
    fn encode_value_into_with_overflow<S: PageStore>(
        value: &Value,
        output: &mut Vec<u8>,
        mut store: Option<&mut S>,
        options: RowOverflowOptions,
    ) -> Result<()> {
        match value {
            Value::Null => {
                output.push(TAG_NULL);
                encode_varint_u64_into(0, output);
            }
            Value::Int64(value) => {
                let mut encoded = [0_u8; 10];
                let len = encode_varint_u64_fixed(zigzag_encode_i64(*value), &mut encoded);
                output.push(TAG_INT64);
                encode_varint_u64_into(len as u64, output);
                output.extend_from_slice(&encoded[..len]);
            }
            Value::Float64(value) => {
                output.push(TAG_FLOAT64);
                encode_varint_u64_into(8, output);
                output.extend_from_slice(&value.to_le_bytes());
            }
            Value::Bool(value) => {
                output.push(TAG_BOOL);
                encode_varint_u64_into(1, output);
                output.push(u8::from(*value));
            }
            Value::Text(text) if text.len() > options.inline_threshold => {
                let store = store
                    .as_deref_mut()
                    .ok_or_else(|| DbError::constraint("TEXT overflow requires a page store"))?;
                let pointer = write_overflow(store, text.as_bytes(), options.compression)?;
                let encoded = encode_overflow_pointer(pointer);
                output.push(TAG_TEXT_OVERFLOW);
                encode_varint_u64_into(encoded.len() as u64, output);
                output.extend_from_slice(&encoded);
            }
            Value::Text(text) => {
                output.push(TAG_TEXT);
                encode_varint_u64_into(
                    u64::try_from(text.len())
                        .map_err(|_| DbError::constraint("TEXT payload exceeds u64"))?,
                    output,
                );
                output.extend_from_slice(text.as_bytes());
            }
            Value::Blob(blob) if blob.len() > options.inline_threshold => {
                let store = store
                    .take()
                    .ok_or_else(|| DbError::constraint("BLOB overflow requires a page store"))?;
                let pointer = write_overflow(store, blob, options.compression)?;
                let encoded = encode_overflow_pointer(pointer);
                output.push(TAG_BLOB_OVERFLOW);
                encode_varint_u64_into(encoded.len() as u64, output);
                output.extend_from_slice(&encoded);
            }
            Value::Blob(blob) => {
                output.push(TAG_BLOB);
                encode_varint_u64_into(
                    u64::try_from(blob.len())
                        .map_err(|_| DbError::constraint("BLOB payload exceeds u64"))?,
                    output,
                );
                output.extend_from_slice(blob);
            }
            Value::Enum {
                enum_type_id,
                label_id,
            } => {
                let mut payload = Vec::with_capacity(20);
                encode_varint_u64_into(*enum_type_id, &mut payload);
                encode_varint_u64_into(*label_id, &mut payload);
                output.push(TAG_ENUM);
                encode_varint_u64_into(payload.len() as u64, output);
                output.extend_from_slice(&payload);
            }
            Value::IpAddr { family, addr } => {
                output.push(TAG_IPADDR);
                encode_varint_u64_into(ip_addr_payload_len(*family)? as u64, output);
                encode_ip_addr_payload(*family, addr, output)?;
            }
            Value::Cidr {
                family,
                prefix_len,
                network,
            } => {
                output.push(TAG_CIDR);
                encode_varint_u64_into(cidr_payload_len(*family)? as u64, output);
                encode_cidr_payload(*family, *prefix_len, network, output)?;
            }
            Value::MacAddr { len, bytes } => {
                output.push(TAG_MACADDR);
                encode_varint_u64_into(mac_addr_payload_len(*len)? as u64, output);
                encode_mac_addr_payload(*len, bytes, output)?;
            }
            Value::DateDays(value) => {
                let mut encoded = [0_u8; 10];
                let len =
                    encode_varint_u64_fixed(zigzag_encode_i64(i64::from(*value)), &mut encoded);
                output.push(TAG_DATE);
                encode_varint_u64_into(len as u64, output);
                output.extend_from_slice(&encoded[..len]);
            }
            Value::TimeMicros(value) => {
                let mut encoded = [0_u8; 10];
                let len = encode_varint_u64_fixed(zigzag_encode_i64(*value), &mut encoded);
                output.push(TAG_TIME);
                encode_varint_u64_into(len as u64, output);
                output.extend_from_slice(&encoded[..len]);
            }
            Value::TimestampTzMicros(value) => {
                let mut encoded = [0_u8; 10];
                let len = encode_varint_u64_fixed(zigzag_encode_i64(*value), &mut encoded);
                output.push(TAG_TIMESTAMP_TZ);
                encode_varint_u64_into(len as u64, output);
                output.extend_from_slice(&encoded[..len]);
            }
            Value::Interval {
                months,
                days,
                micros,
            } => {
                let mut payload = Vec::with_capacity(24);
                encode_varint_u64_into(zigzag_encode_i64(i64::from(*months)), &mut payload);
                encode_varint_u64_into(zigzag_encode_i64(i64::from(*days)), &mut payload);
                encode_varint_u64_into(zigzag_encode_i64(*micros), &mut payload);
                output.push(TAG_INTERVAL);
                encode_varint_u64_into(payload.len() as u64, output);
                output.extend_from_slice(&payload);
            }
            Value::Geometry(bytes) => {
                output.push(TAG_GEOMETRY);
                encode_varint_u64_into(
                    u64::try_from(bytes.len())
                        .map_err(|_| DbError::constraint("GEOMETRY payload exceeds u64"))?,
                    output,
                );
                output.extend_from_slice(bytes);
            }
            Value::Geography(bytes) => {
                output.push(TAG_GEOGRAPHY);
                encode_varint_u64_into(
                    u64::try_from(bytes.len())
                        .map_err(|_| DbError::constraint("GEOGRAPHY payload exceeds u64"))?,
                    output,
                );
                output.extend_from_slice(bytes);
            }
            Value::Decimal { scaled, scale } => {
                let mut encoded = [0_u8; 10];
                let len = encode_varint_u64_fixed(zigzag_encode_i64(*scaled), &mut encoded);
                output.push(TAG_DECIMAL);
                encode_varint_u64_into((len + 1) as u64, output);
                output.push(*scale);
                output.extend_from_slice(&encoded[..len]);
            }
            Value::Uuid(uuid) => {
                output.push(TAG_UUID);
                encode_varint_u64_into(16, output);
                output.extend_from_slice(uuid);
            }
            Value::TimestampMicros(value) => {
                let mut encoded = [0_u8; 10];
                let len = encode_varint_u64_fixed(zigzag_encode_i64(*value), &mut encoded);
                output.push(TAG_TIMESTAMP);
                encode_varint_u64_into(len as u64, output);
                output.extend_from_slice(&encoded[..len]);
            }
        }
        Ok(())
    }

    /// Encodes one value into `output` using the same bytes `Row::encode`
    /// would produce for a single-field row (no overflow chain is available,
    /// so every payload is written inline).
    pub(crate) fn encode_value_into(value: &Value, output: &mut Vec<u8>) -> Result<()> {
        Self::encode_value_into_with_overflow::<crate::storage::page::InMemoryPageStore>(
            value,
            output,
            None,
            RowOverflowOptions {
                inline_threshold: usize::MAX,
                compression: crate::record::compression::CompressionMode::Auto,
            },
        )
    }

    pub(crate) fn decode_with_overflow<S: PageStore>(
        bytes: &[u8],
        store: Option<&S>,
    ) -> Result<Self> {
        let (field_count, mut offset) = decode_varint_u64(bytes)?;
        // Each field requires at least a tag byte and a payload-length byte,
        // so a count larger than the remaining input cannot be valid. Reject
        // it before sizing the allocation to avoid memory exhaustion on
        // malformed input.
        let max_possible_fields = bytes.len().saturating_sub(offset) / 2;
        if field_count > max_possible_fields as u64 {
            return Err(DbError::corruption("row field count exceeds input size"));
        }
        let mut values = Vec::with_capacity(field_count as usize);

        for _ in 0..field_count {
            let tag = *bytes
                .get(offset)
                .ok_or_else(|| DbError::corruption("truncated row field tag"))?;
            offset += 1;

            let (payload_len, len_bytes) = decode_varint_u64(&bytes[offset..])?;
            offset += len_bytes;
            let payload_len = usize::try_from(payload_len)
                .map_err(|_| DbError::corruption("field payload length exceeds usize"))?;
            let payload_end = checked_payload_end(offset, payload_len)?;
            let payload = bytes
                .get(offset..payload_end)
                .ok_or_else(|| DbError::corruption("truncated row field payload"))?;
            offset = payload_end;

            let value = match tag {
                TAG_NULL => {
                    if !payload.is_empty() {
                        return Err(DbError::corruption("NULL field must have empty payload"));
                    }
                    Value::Null
                }
                TAG_INT64 => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption("INT64 payload has trailing bytes"));
                    }
                    Value::Int64(zigzag_decode_u64(encoded))
                }
                TAG_FLOAT64 => {
                    let bytes: [u8; 8] = payload
                        .try_into()
                        .map_err(|_| DbError::corruption("FLOAT64 payload must be 8 bytes"))?;
                    Value::Float64(f64::from_le_bytes(bytes))
                }
                TAG_BOOL => match payload {
                    [0] => Value::Bool(false),
                    [1] => Value::Bool(true),
                    _ => return Err(DbError::corruption("BOOL payload must be 0 or 1")),
                },
                TAG_TEXT => Value::text_from_bytes(payload.to_vec())?,
                TAG_BLOB => Value::Blob(payload.to_vec()),
                TAG_ENUM => {
                    let (enum_type_id, consumed_a) = decode_varint_u64(payload)?;
                    let (label_id, consumed_b) = decode_varint_u64(&payload[consumed_a..])?;
                    if consumed_a + consumed_b != payload.len() {
                        return Err(DbError::corruption("ENUM payload has trailing bytes"));
                    }
                    Value::Enum {
                        enum_type_id,
                        label_id,
                    }
                }
                TAG_IPADDR => {
                    let (family, addr) = decode_ip_addr_payload(payload)?;
                    Value::IpAddr { family, addr }
                }
                TAG_CIDR => {
                    let (family, prefix_len, network) = decode_cidr_payload(payload)?;
                    Value::Cidr {
                        family,
                        prefix_len,
                        network,
                    }
                }
                TAG_MACADDR => {
                    let (len, bytes) = decode_mac_addr_payload(payload)?;
                    Value::MacAddr { len, bytes }
                }
                TAG_DATE => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption("DATE payload has trailing bytes"));
                    }
                    let value = zigzag_decode_u64(encoded);
                    let date = i32::try_from(value)
                        .map_err(|_| DbError::corruption("DATE payload exceeds i32 range"))?;
                    Value::DateDays(date)
                }
                TAG_TIME => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption("TIME payload has trailing bytes"));
                    }
                    Value::TimeMicros(zigzag_decode_u64(encoded))
                }
                TAG_TIMESTAMP_TZ => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption(
                            "TIMESTAMPTZ payload has trailing bytes",
                        ));
                    }
                    Value::TimestampTzMicros(zigzag_decode_u64(encoded))
                }
                TAG_INTERVAL => {
                    let (months_encoded, consumed_a) = decode_varint_u64(payload)?;
                    let (days_encoded, consumed_b) = decode_varint_u64(&payload[consumed_a..])?;
                    let (micros_encoded, consumed_c) =
                        decode_varint_u64(&payload[consumed_a + consumed_b..])?;
                    if consumed_a + consumed_b + consumed_c != payload.len() {
                        return Err(DbError::corruption("INTERVAL payload has trailing bytes"));
                    }
                    let months = i32::try_from(zigzag_decode_u64(months_encoded))
                        .map_err(|_| DbError::corruption("INTERVAL months exceed i32 range"))?;
                    let days = i32::try_from(zigzag_decode_u64(days_encoded))
                        .map_err(|_| DbError::corruption("INTERVAL days exceed i32 range"))?;
                    let micros = zigzag_decode_u64(micros_encoded);
                    Value::Interval {
                        months,
                        days,
                        micros,
                    }
                }
                TAG_GEOMETRY => Value::Geometry(payload.to_vec()),
                TAG_GEOGRAPHY => Value::Geography(payload.to_vec()),
                TAG_DECIMAL => {
                    let scale = *payload
                        .first()
                        .ok_or_else(|| DbError::corruption("DECIMAL payload missing scale"))?;
                    let (encoded, consumed) = decode_varint_u64(&payload[1..])?;
                    if consumed + 1 != payload.len() {
                        return Err(DbError::corruption("DECIMAL payload has trailing bytes"));
                    }
                    Value::Decimal {
                        scaled: zigzag_decode_u64(encoded),
                        scale,
                    }
                }
                TAG_UUID => {
                    let bytes: [u8; 16] = payload
                        .try_into()
                        .map_err(|_| DbError::corruption("UUID payload must be 16 bytes"))?;
                    Value::Uuid(bytes)
                }
                TAG_TIMESTAMP => {
                    let (encoded, consumed) = decode_varint_u64(payload)?;
                    if consumed != payload.len() {
                        return Err(DbError::corruption("TIMESTAMP payload has trailing bytes"));
                    }
                    Value::TimestampMicros(zigzag_decode_u64(encoded))
                }
                TAG_TEXT_OVERFLOW => {
                    let store = store.ok_or_else(|| {
                        DbError::constraint("TEXT overflow decoding requires a page store")
                    })?;
                    let pointer = decode_overflow_pointer(payload)?;
                    Value::text_from_bytes(read_overflow(store, pointer)?)?
                }
                TAG_BLOB_OVERFLOW => {
                    let store = store.ok_or_else(|| {
                        DbError::constraint("BLOB overflow decoding requires a page store")
                    })?;
                    let pointer = decode_overflow_pointer(payload)?;
                    Value::Blob(read_overflow(store, pointer)?)
                }
                _ => return Err(DbError::corruption(format!("unknown row value tag {tag}"))),
            };

            values.push(value);
        }

        Ok(Self { values })
    }

    fn decode_value_with_overflow<S: PageStore>(
        tag: u8,
        payload: &[u8],
        store: Option<&S>,
    ) -> Result<Value> {
        match tag {
            TAG_NULL => {
                if !payload.is_empty() {
                    return Err(DbError::corruption("NULL field must have empty payload"));
                }
                Ok(Value::Null)
            }
            TAG_INT64 => {
                let (encoded, consumed) = decode_varint_u64(payload)?;
                if consumed != payload.len() {
                    return Err(DbError::corruption("INT64 payload has trailing bytes"));
                }
                Ok(Value::Int64(zigzag_decode_u64(encoded)))
            }
            TAG_FLOAT64 => {
                let bytes: [u8; 8] = payload
                    .try_into()
                    .map_err(|_| DbError::corruption("FLOAT64 payload must be 8 bytes"))?;
                Ok(Value::Float64(f64::from_le_bytes(bytes)))
            }
            TAG_BOOL => match payload {
                [0] => Ok(Value::Bool(false)),
                [1] => Ok(Value::Bool(true)),
                _ => Err(DbError::corruption("BOOL payload must be 0 or 1")),
            },
            TAG_TEXT => Value::text_from_bytes(payload.to_vec()),
            TAG_BLOB => Ok(Value::Blob(payload.to_vec())),
            TAG_ENUM => {
                let (enum_type_id, consumed_a) = decode_varint_u64(payload)?;
                let (label_id, consumed_b) = decode_varint_u64(&payload[consumed_a..])?;
                if consumed_a + consumed_b != payload.len() {
                    return Err(DbError::corruption("ENUM payload has trailing bytes"));
                }
                Ok(Value::Enum {
                    enum_type_id,
                    label_id,
                })
            }
            TAG_IPADDR => {
                let (family, addr) = decode_ip_addr_payload(payload)?;
                Ok(Value::IpAddr { family, addr })
            }
            TAG_CIDR => {
                let (family, prefix_len, network) = decode_cidr_payload(payload)?;
                Ok(Value::Cidr {
                    family,
                    prefix_len,
                    network,
                })
            }
            TAG_MACADDR => {
                let (len, bytes) = decode_mac_addr_payload(payload)?;
                Ok(Value::MacAddr { len, bytes })
            }
            TAG_DATE => {
                let (encoded, consumed) = decode_varint_u64(payload)?;
                if consumed != payload.len() {
                    return Err(DbError::corruption("DATE payload has trailing bytes"));
                }
                let value = zigzag_decode_u64(encoded);
                let date = i32::try_from(value)
                    .map_err(|_| DbError::corruption("DATE payload exceeds i32 range"))?;
                Ok(Value::DateDays(date))
            }
            TAG_TIME => {
                let (encoded, consumed) = decode_varint_u64(payload)?;
                if consumed != payload.len() {
                    return Err(DbError::corruption("TIME payload has trailing bytes"));
                }
                Ok(Value::TimeMicros(zigzag_decode_u64(encoded)))
            }
            TAG_TIMESTAMP_TZ => {
                let (encoded, consumed) = decode_varint_u64(payload)?;
                if consumed != payload.len() {
                    return Err(DbError::corruption(
                        "TIMESTAMPTZ payload has trailing bytes",
                    ));
                }
                Ok(Value::TimestampTzMicros(zigzag_decode_u64(encoded)))
            }
            TAG_INTERVAL => {
                let (months_encoded, consumed_a) = decode_varint_u64(payload)?;
                let (days_encoded, consumed_b) = decode_varint_u64(&payload[consumed_a..])?;
                let (micros_encoded, consumed_c) =
                    decode_varint_u64(&payload[consumed_a + consumed_b..])?;
                if consumed_a + consumed_b + consumed_c != payload.len() {
                    return Err(DbError::corruption("INTERVAL payload has trailing bytes"));
                }
                let months = i32::try_from(zigzag_decode_u64(months_encoded))
                    .map_err(|_| DbError::corruption("INTERVAL months exceed i32 range"))?;
                let days = i32::try_from(zigzag_decode_u64(days_encoded))
                    .map_err(|_| DbError::corruption("INTERVAL days exceed i32 range"))?;
                Ok(Value::Interval {
                    months,
                    days,
                    micros: zigzag_decode_u64(micros_encoded),
                })
            }
            TAG_GEOMETRY => Ok(Value::Geometry(payload.to_vec())),
            TAG_GEOGRAPHY => Ok(Value::Geography(payload.to_vec())),
            TAG_DECIMAL => {
                let scale = *payload
                    .first()
                    .ok_or_else(|| DbError::corruption("DECIMAL payload missing scale"))?;
                let (encoded, consumed) = decode_varint_u64(&payload[1..])?;
                if consumed + 1 != payload.len() {
                    return Err(DbError::corruption("DECIMAL payload has trailing bytes"));
                }
                Ok(Value::Decimal {
                    scaled: zigzag_decode_u64(encoded),
                    scale,
                })
            }
            TAG_UUID => {
                let bytes: [u8; 16] = payload
                    .try_into()
                    .map_err(|_| DbError::corruption("UUID payload must be 16 bytes"))?;
                Ok(Value::Uuid(bytes))
            }
            TAG_TIMESTAMP => {
                let (encoded, consumed) = decode_varint_u64(payload)?;
                if consumed != payload.len() {
                    return Err(DbError::corruption("TIMESTAMP payload has trailing bytes"));
                }
                Ok(Value::TimestampMicros(zigzag_decode_u64(encoded)))
            }
            TAG_TEXT_OVERFLOW => {
                let store = store.ok_or_else(|| {
                    DbError::constraint("TEXT overflow decoding requires a page store")
                })?;
                let pointer = decode_overflow_pointer(payload)?;
                Value::text_from_bytes(read_overflow(store, pointer)?)
            }
            TAG_BLOB_OVERFLOW => {
                let store = store.ok_or_else(|| {
                    DbError::constraint("BLOB overflow decoding requires a page store")
                })?;
                let pointer = decode_overflow_pointer(payload)?;
                Ok(Value::Blob(read_overflow(store, pointer)?))
            }
            _ => Err(DbError::corruption(format!("unknown row value tag {tag}"))),
        }
    }
}

fn encode_overflow_pointer(pointer: OverflowPointer) -> [u8; 9] {
    let mut payload = [0_u8; 9];
    payload[0] = pointer.flags;
    payload[1..5].copy_from_slice(&pointer.head_page_id.to_le_bytes());
    payload[5..9].copy_from_slice(&pointer.logical_len.to_le_bytes());
    payload
}

fn encode_varint_u64_fixed(mut value: u64, output: &mut [u8; 10]) -> usize {
    let mut cursor = 0;
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        output[cursor] = byte;
        cursor += 1;
        if value == 0 {
            return cursor;
        }
    }
}

fn decode_overflow_pointer(payload: &[u8]) -> Result<OverflowPointer> {
    if payload.len() != 9 {
        return Err(DbError::corruption(
            "overflow pointer payload must be 9 bytes",
        ));
    }
    let flags = payload[0];
    let head_page_id = u32::from_le_bytes(payload[1..5].try_into().expect("page id"));
    let logical_len = u32::from_le_bytes(payload[5..9].try_into().expect("logical len"));
    Ok(OverflowPointer {
        head_page_id,
        logical_len,
        flags,
    })
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use crate::record::compression::CompressionMode;
    use crate::record::value::Value;
    use crate::storage::page::InMemoryPageStore;

    use super::{
        FastInt64Decode, Row, RowIndexKeyOutcome, RowOverflowOptions, TAG_INT64, TAG_NULL, TAG_TEXT,
    };

    fn assert_int64_decoder_parity(bytes: &[u8], column_index: usize) {
        let decoded = Row::decode_int64_at(bytes, column_index);
        let slow = Row::decode_int64_at_slow(bytes, column_index);
        match (decoded, slow) {
            (Ok(decoded), Ok(slow)) => assert_eq!(decoded, slow),
            (Err(decoded), Err(slow)) => assert_eq!(decoded.to_string(), slow.to_string()),
            (decoded, slow) => panic!("decoder mismatch: fast={decoded:?}, slow={slow:?}"),
        }
    }

    fn value_strategy() -> impl Strategy<Value = Value> {
        prop_oneof![
            Just(Value::Null),
            any::<i64>().prop_map(Value::Int64),
            any::<u64>().prop_map(|bits| Value::Float64(f64::from_bits(bits))),
            any::<bool>().prop_map(Value::Bool),
            proptest::string::string_regex(".*")
                .expect("regex")
                .prop_map(Value::Text),
            proptest::collection::vec(any::<u8>(), 0..64).prop_map(Value::Blob),
            (any::<i64>(), any::<u8>())
                .prop_map(|(scaled, scale)| Value::Decimal { scaled, scale }),
            proptest::array::uniform16(any::<u8>()).prop_map(Value::Uuid),
            any::<i64>().prop_map(Value::TimestampMicros),
            (any::<u64>(), any::<u64>()).prop_map(|(enum_type_id, label_id)| Value::Enum {
                enum_type_id,
                label_id,
            }),
            proptest::array::uniform4(any::<u8>()).prop_map(|octets| {
                let mut addr = [0_u8; 16];
                addr[..4].copy_from_slice(&octets);
                Value::IpAddr { family: 4, addr }
            }),
            proptest::array::uniform16(any::<u8>())
                .prop_map(|addr| Value::IpAddr { family: 6, addr }),
            prop_oneof![
                Just(Value::Cidr {
                    family: 4,
                    prefix_len: 24,
                    network: [10, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                }),
                Just(Value::Cidr {
                    family: 6,
                    prefix_len: 64,
                    network: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                }),
            ],
            prop_oneof![
                proptest::collection::vec(any::<u8>(), 6).prop_map(|octets| {
                    let mut bytes = [0_u8; 8];
                    bytes[..6].copy_from_slice(&octets);
                    Value::MacAddr { len: 6, bytes }
                }),
                proptest::array::uniform8(any::<u8>())
                    .prop_map(|bytes| Value::MacAddr { len: 8, bytes }),
            ],
            any::<i32>().prop_map(Value::DateDays),
            (0_i64..86_400_000_000_i64).prop_map(Value::TimeMicros),
            any::<i64>().prop_map(Value::TimestampTzMicros),
            (any::<i32>(), any::<i32>(), any::<i64>()).prop_map(|(months, days, micros)| {
                Value::Interval {
                    months,
                    days,
                    micros,
                }
            }),
        ]
    }

    proptest! {
        #[test]
        fn row_roundtrip_preserves_all_value_variants(values in proptest::collection::vec(value_strategy(), 0..16)) {
            let row = Row::new(values.clone());
            let encoded = row.encode().expect("encode");
            let decoded = Row::decode(&encoded).expect("decode");
            prop_assert!(rows_equal(decoded.values(), values.as_slice()));
        }
    }

    #[test]
    fn decode_int64_at_reads_one_encoded_field() {
        let row = Row::new(vec![
            Value::Text("skip".to_string()),
            Value::Int64(42),
            Value::Null,
        ]);
        let encoded = row.encode().expect("encode");

        assert_eq!(Row::decode_int64_at(&encoded, 1).expect("decode"), Some(42));
        assert_eq!(Row::decode_int64_at(&encoded, 2).expect("decode"), None);
        assert!(Row::decode_int64_at(&encoded, 0).is_err());
    }

    #[test]
    fn decode_int64_at_fast_path_reads_benchmark_shaped_row() {
        let row = Row::new(vec![
            Value::Int64(17),
            Value::Int64(5),
            Value::Int64(2),
            Value::Text("Song 17".to_string()),
            Value::Int64(240_000),
        ]);
        let encoded = row.encode().expect("encode");

        assert_eq!(
            Row::try_decode_int64_at_fast(&encoded, 4),
            FastInt64Decode::Hit(Some(240_000))
        );
        assert_int64_decoder_parity(&encoded, 4);
    }

    #[test]
    fn decode_int64_at_fast_path_handles_short_values_and_falls_back_for_long_values() {
        let cases = [
            (0_i64, true),
            (64_i64, true),
            (8_192_i64, true),
            (1_i64 << 20, false),
            (i64::MIN, false),
        ];

        for (value, should_hit_fast_path) in cases {
            let encoded = Row::new(vec![Value::Text("prefix".to_string()), Value::Int64(value)])
                .encode()
                .expect("encode");
            let fast = Row::try_decode_int64_at_fast(&encoded, 1);
            if should_hit_fast_path {
                assert_eq!(fast, FastInt64Decode::Hit(Some(value)));
            } else {
                assert_eq!(fast, FastInt64Decode::Miss);
            }
            assert_int64_decoder_parity(&encoded, 1);
        }
    }

    #[test]
    fn decode_int64_at_fast_path_preserves_null_and_metadata_fallbacks() {
        let encoded = Row::new(vec![Value::Text("prefix".to_string()), Value::Null])
            .encode()
            .expect("encode");
        assert_eq!(
            Row::try_decode_int64_at_fast(&encoded, 1),
            FastInt64Decode::Hit(None)
        );
        assert_int64_decoder_parity(&encoded, 1);

        for (text_len, should_hit_fast_path) in [(127_usize, true), (128_usize, false)] {
            let encoded = Row::new(vec![
                Value::Text("x".repeat(text_len)),
                Value::Int64(240_000),
            ])
            .encode()
            .expect("encode");
            let fast = Row::try_decode_int64_at_fast(&encoded, 1);
            if should_hit_fast_path {
                assert_eq!(fast, FastInt64Decode::Hit(Some(240_000)));
            } else {
                assert_eq!(fast, FastInt64Decode::Miss);
            }
            assert_int64_decoder_parity(&encoded, 1);
        }

        let mut values = vec![Value::Null; 127];
        values.push(Value::Int64(240_000));
        let encoded = Row::new(values).encode().expect("encode");
        assert_eq!(
            Row::try_decode_int64_at_fast(&encoded, 127),
            FastInt64Decode::Miss
        );
        assert_int64_decoder_parity(&encoded, 127);
    }

    #[test]
    fn decode_int64_at_fast_path_replays_ambiguous_and_corrupt_rows_through_slow_path() {
        let corrupt_rows: &[(&[u8], usize)] = &[
            (&[], 0),
            (&[1], 0),
            (&[1, TAG_INT64], 0),
            (&[1, TAG_INT64, 1], 0),
            (&[1, TAG_NULL, 1, 0], 0),
            (&[1, TAG_TEXT, 0], 0),
            (&[1, TAG_INT64, 2, 0, 0], 0),
            (&[1, TAG_INT64, 1, 0x80], 0),
            (
                &[
                    1, TAG_INT64, 10, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
                ],
                0,
            ),
            (&[1, TAG_INT64, 1, 0], 1),
        ];

        for (bytes, column_index) in corrupt_rows {
            assert_eq!(
                Row::try_decode_int64_at_fast(bytes, *column_index),
                FastInt64Decode::Miss
            );
            assert_int64_decoder_parity(bytes, *column_index);
            assert!(Row::decode_int64_at(bytes, *column_index).is_err());
        }

        let accepted_ambiguous_rows: &[&[u8]] =
            &[&[0x81, 0, TAG_INT64, 1, 0], &[1, TAG_INT64, 0x81, 0, 0]];
        for bytes in accepted_ambiguous_rows {
            assert_eq!(
                Row::try_decode_int64_at_fast(bytes, 0),
                FastInt64Decode::Miss
            );
            assert_int64_decoder_parity(bytes, 0);
            assert_eq!(Row::decode_int64_at(bytes, 0).expect("decode"), Some(0));
        }
    }

    #[test]
    fn row_decoders_reject_payload_length_address_overflow_without_panicking() {
        let encoded = [
            1, TAG_INT64, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ];
        let expected = "database corruption: field payload length exceeds address space";

        assert_eq!(
            Row::decode_int64_at(&encoded, 0)
                .expect_err("INT64 decoder must reject overflowing payload end")
                .to_string(),
            expected
        );
        assert_int64_decoder_parity(&encoded, 0);
        assert_eq!(
            Row::decode_float64_at(&encoded, 0)
                .expect_err("FLOAT64 decoder must reject overflowing payload end")
                .to_string(),
            expected
        );
        assert_eq!(
            Row::decode_projection_with_overflow::<InMemoryPageStore>(&encoded, None, &[0])
                .expect_err("projection decoder must reject overflowing payload end")
                .to_string(),
            expected
        );
        assert_eq!(
            Row::decode_projection_sorted_unique_with_overflow::<InMemoryPageStore>(
                &encoded,
                None,
                &[0],
            )
            .expect_err("sorted projection decoder must reject overflowing payload end")
            .to_string(),
            expected
        );
        assert_eq!(
            Row::encoded_prefix_matches(&encoded, &[Value::Int64(0)])
                .expect_err("prefix decoder must reject overflowing payload end")
                .to_string(),
            expected
        );
        assert_eq!(
            Row::decode(&encoded)
                .expect_err("full row decoder must reject overflowing payload end")
                .to_string(),
            expected
        );
    }

    #[test]
    fn decode_float64_at_reads_one_encoded_field() {
        let row = Row::new(vec![
            Value::Text("skip".to_string()),
            Value::Float64(4.25),
            Value::Null,
        ]);
        let encoded = row.encode().expect("encode");

        assert_eq!(
            Row::decode_float64_at(&encoded, 1).expect("decode"),
            Some(4.25)
        );
        assert_eq!(Row::decode_float64_at(&encoded, 2).expect("decode"), None);
        assert!(Row::decode_float64_at(&encoded, 0).is_err());
    }

    #[test]
    fn encoded_prefix_matches_leading_fields_without_full_projection() {
        let uuid = [7_u8; 16];
        let row = Row::new(vec![
            Value::Uuid(uuid),
            Value::Text("tail".to_string()),
            Value::Int64(9),
        ]);
        let encoded = row.encode().expect("encode");

        assert!(Row::encoded_prefix_matches(&encoded, &[Value::Uuid(uuid)]).expect("prefix"));
        assert!(
            Row::encoded_prefix_matches(
                &encoded,
                &[Value::Uuid(uuid), Value::Text("tail".to_string())]
            )
            .expect("prefix")
        );
        assert!(
            !Row::encoded_prefix_matches(&encoded, &[Value::Uuid([8_u8; 16])]).expect("prefix")
        );
        assert!(
            !Row::encoded_prefix_matches(
                &encoded,
                &[
                    Value::Uuid(uuid),
                    Value::Text("tail".to_string()),
                    Value::Int64(9),
                    Value::Null,
                ]
            )
            .expect("prefix")
        );
    }

    #[test]
    fn decode_projection_materializes_requested_columns_in_order() {
        let row = Row::new(vec![
            Value::Int64(7),
            Value::Text("selected".to_string()),
            Value::Bool(true),
        ]);
        let encoded = row.encode().expect("encode");

        let projected =
            Row::decode_projection_with_overflow::<InMemoryPageStore>(&encoded, None, &[1, 0, 1])
                .expect("decode projection");

        assert_eq!(
            projected,
            vec![
                Value::Text("selected".to_string()),
                Value::Int64(7),
                Value::Text("selected".to_string()),
            ]
        );
        assert!(
            Row::decode_projection_with_overflow::<InMemoryPageStore>(&encoded, None, &[3])
                .is_err()
        );
    }

    #[test]
    fn decode_sorted_unique_projection_uses_requested_columns_in_order() {
        let row = Row::new(vec![
            Value::Int64(7),
            Value::Text("selected".to_string()),
            Value::Bool(true),
            Value::Int64(11),
        ]);
        let encoded = row.encode().expect("encode");

        let projected = Row::decode_projection_sorted_unique_with_overflow::<InMemoryPageStore>(
            &encoded,
            None,
            &[1, 3],
        )
        .expect("decode projection");

        assert_eq!(
            projected,
            vec![Value::Text("selected".to_string()), Value::Int64(11)]
        );

        let fallback = Row::decode_projection_sorted_unique_with_overflow::<InMemoryPageStore>(
            &encoded,
            None,
            &[1, 0, 1],
        )
        .expect("decode fallback projection");
        assert_eq!(
            fallback,
            vec![
                Value::Text("selected".to_string()),
                Value::Int64(7),
                Value::Text("selected".to_string()),
            ]
        );
    }

    #[test]
    fn large_text_and_blob_values_spill_to_overflow_pages() {
        let mut store = InMemoryPageStore::default();
        let row = Row::new(vec![
            Value::Text("z".repeat(4_096)),
            Value::Blob(vec![0xAB; 4_096]),
        ]);

        let encoded = row
            .encode_with_overflow(
                Some(&mut store),
                RowOverflowOptions {
                    inline_threshold: 128,
                    compression: CompressionMode::Auto,
                },
            )
            .expect("encode with overflow");

        let decoded = Row::decode_with_overflow(&encoded, Some(&store)).expect("decode");
        assert_eq!(decoded, row);
        assert!(store.allocated_page_count() >= 2);
    }

    #[test]
    fn row_boundary_values_roundtrip() {
        let row = Row::new(vec![
            Value::Int64(i64::MIN),
            Value::Int64(i64::MAX),
            Value::TimestampMicros(i64::MIN),
            Value::TimestampMicros(i64::MAX),
            Value::Enum {
                enum_type_id: 7,
                label_id: u64::MAX,
            },
            Value::IpAddr {
                family: 4,
                addr: [127, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            },
            Value::IpAddr {
                family: 6,
                addr: [0xff; 16],
            },
            Value::Cidr {
                family: 4,
                prefix_len: 0,
                network: [0; 16],
            },
            Value::Cidr {
                family: 6,
                prefix_len: 128,
                network: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
            },
            Value::MacAddr {
                len: 6,
                bytes: [0, 1, 2, 3, 4, 5, 0, 0],
            },
            Value::MacAddr {
                len: 8,
                bytes: [0, 1, 2, 3, 4, 5, 6, 7],
            },
            Value::DateDays(i32::MIN),
            Value::DateDays(i32::MAX),
            Value::TimeMicros(0),
            Value::TimeMicros(86_399_999_999),
            Value::TimestampTzMicros(i64::MIN),
            Value::TimestampTzMicros(i64::MAX),
            Value::Interval {
                months: i32::MIN,
                days: i32::MAX,
                micros: i64::MIN,
            },
            Value::Decimal {
                scaled: i64::MIN,
                scale: u8::MAX,
            },
            Value::Decimal {
                scaled: i64::MAX,
                scale: 0,
            },
            Value::Text(String::new()),
            Value::Text("Grüße, 世界".to_string()),
            Value::Blob(Vec::new()),
        ]);

        let encoded = row.encode().expect("encode");
        let decoded = Row::decode(&encoded).expect("decode");
        assert_eq!(decoded, row);
    }

    #[test]
    fn row_roundtrip_handles_null_and_mixed_values() {
        let row = Row::new(vec![
            Value::Null,
            Value::Int64(0),
            Value::Int64(-1),
            Value::Int64(i64::MIN),
            Value::Int64(i64::MAX),
            Value::Text("".to_string()),
            Value::Text("空".to_string()),
            Value::Blob(Vec::new()),
            Value::Blob(vec![0_u8; 8_192]),
        ]);
        let decoded = Row::decode(&row.encode().expect("encode")).expect("decode");
        assert_eq!(decoded, row);
    }

    #[test]
    fn row_roundtrip_preserves_special_floats() {
        let row = Row::new(vec![
            Value::Float64(0.0),
            Value::Float64(-0.0),
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::NEG_INFINITY),
            Value::Float64(f64::from_bits(0x7ff8000000000000)),
        ]);
        let decoded = Row::decode(&row.encode().expect("encode")).expect("decode");
        assert!(rows_equal(decoded.values(), row.values()));
    }

    #[test]
    fn decode_rejects_truncated_row_bytes() {
        let row = Row::new(vec![Value::Int64(42), Value::Text("x".to_string())]);
        let mut encoded = row.encode().expect("encode");
        encoded.pop();
        assert!(Row::decode(&encoded).is_err());
    }

    #[test]
    fn decode_rejects_unknown_row_tag() {
        let encoded = vec![1_u8, 255_u8, 0_u8];
        let err = Row::decode(&encoded).expect_err("invalid tag should fail");
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("unknown row value tag") || msg.contains("truncated"),
            "unexpected error: {msg}"
        );
    }

    #[test]
    fn decode_rejects_oversized_field_count_without_huge_allocation() {
        // Regression: a malformed varint field count must be rejected as
        // corruption before sizing the values vector, not trigger an
        // out-of-memory allocation (found by the record_decode fuzz target).
        let encoded = vec![254_u8, 183, 183, 90];
        let err = Row::decode(&encoded).expect_err("oversized field count should fail");
        assert!(
            err.to_string().contains("field count"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn semantic_values_roundtrip_compact_payloads() {
        let row = Row::new(vec![
            Value::Enum {
                enum_type_id: 128,
                label_id: 3,
            },
            Value::IpAddr {
                family: 4,
                addr: [10, 1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            },
            Value::IpAddr {
                family: 6,
                addr: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
            },
            Value::Cidr {
                family: 4,
                prefix_len: 24,
                network: [10, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            },
            Value::Cidr {
                family: 6,
                prefix_len: 64,
                network: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            },
            Value::MacAddr {
                len: 6,
                bytes: [8, 0, 0x2b, 1, 2, 3, 0, 0],
            },
            Value::MacAddr {
                len: 8,
                bytes: [8, 0, 0x2b, 1, 2, 3, 4, 5],
            },
            Value::DateDays(20_000),
            Value::TimeMicros(12_345_678),
            Value::TimestampTzMicros(-9_876_543),
            Value::Interval {
                months: 14,
                days: -3,
                micros: 30_000_000,
            },
        ]);

        let encoded = row.encode().expect("encode");
        let decoded = Row::decode(&encoded).expect("decode");
        assert_eq!(decoded, row);
    }

    #[test]
    fn encode_values_into_matches_row_encode_and_clears_output() {
        let values = vec![
            Value::Int64(42),
            Value::Text("alpha".to_string()),
            Value::Bool(true),
        ];
        let expected = Row::new(values.clone()).encode().expect("encode");

        let mut scratch = vec![9_u8, 9_u8, 9_u8];
        Row::encode_values_into(&values, &mut scratch).expect("encode into scratch");
        assert_eq!(scratch, expected);

        let smaller = vec![Value::Null];
        let expected_smaller = Row::new(smaller.clone()).encode().expect("encode smaller");
        Row::encode_values_into(&smaller, &mut scratch).expect("encode smaller into scratch");
        assert_eq!(scratch, expected_smaller);
    }

    #[test]
    fn per_value_encoding_matches_full_row_encoding() {
        let values = vec![
            Value::Null,
            Value::Int64(-5),
            Value::Float64(1.5),
            Value::Bool(true),
            Value::Text("hello".to_string()),
            Value::Blob(vec![1, 2, 3]),
            Value::Uuid([7; 16]),
            Value::DateDays(-3),
            Value::TimeMicros(42),
            Value::TimestampMicros(99),
            Value::TimestampTzMicros(-1),
            Value::Decimal {
                scaled: -123,
                scale: 2,
            },
            Value::Enum {
                enum_type_id: 3,
                label_id: 9,
            },
            Value::Interval {
                months: 1,
                days: -2,
                micros: 500,
            },
        ];
        let expected = Row::new(values.clone()).encode().expect("full row encode");
        let mut encoded = Vec::new();
        crate::record::encode_varint_u64_into(
            u64::try_from(values.len()).expect("field count"),
            &mut encoded,
        );
        for value in &values {
            Row::encode_value_into(value, &mut encoded).expect("single value encode");
        }
        assert_eq!(encoded, expected);
    }

    fn rows_equal(left: &[Value], right: &[Value]) -> bool {
        left.len() == right.len()
            && left
                .iter()
                .zip(right)
                .all(|(left, right)| values_equal(left, right))
    }

    fn values_equal(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Float64(left), Value::Float64(right)) => left.to_bits() == right.to_bits(),
            _ => left == right,
        }
    }

    #[test]
    fn raw_row_index_key_matches_value_encoding() {
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Int64(-42),
            Value::Float64(3.25),
            Value::Text("Dark Shadow".to_string()),
            Value::Blob(vec![0, 1, 2, 255]),
            Value::Uuid([7_u8; 16]),
            Value::DateDays(-123),
            Value::TimeMicros(123_456),
            Value::TimestampMicros(-789),
            Value::TimestampTzMicros(42),
            Value::Decimal {
                scaled: 12_345,
                scale: 2,
            },
            Value::Enum {
                enum_type_id: 9,
                label_id: 17,
            },
            Value::Interval {
                months: -2,
                days: 3,
                micros: 999,
            },
        ];
        let row = Row::new(values.clone());
        let bytes = row.encode().expect("encode row");
        let mut scratch = Vec::new();
        let mut output = Vec::new();
        for (position, value) in values.iter().enumerate() {
            let expected =
                crate::record::key::encode_runtime_index_key(value).expect("encode expected key");
            let outcome = Row::encode_index_key_from_row_into(
                &bytes,
                &[position],
                &[0],
                false,
                true,
                &mut scratch,
                &mut output,
            )
            .expect("encode row key");
            assert_eq!(outcome, RowIndexKeyOutcome::Encoded, "field {position}");
            assert_eq!(
                output.as_slice(),
                expected.as_slice(),
                "field {position} encoding mismatch"
            );
        }

        let composite_positions = [4_usize, 8, 2];
        let composite_values = composite_positions
            .iter()
            .map(|position| values[*position].clone())
            .collect::<Vec<_>>();
        let expected = crate::record::key::encode_composite_index_key(&composite_values)
            .expect("encode composite expected key");
        let outcome = Row::encode_index_key_from_row_into(
            &bytes,
            &[2, 4, 8],
            &[1, 2, 0],
            false,
            true,
            &mut scratch,
            &mut output,
        )
        .expect("encode composite row key");
        assert_eq!(outcome, RowIndexKeyOutcome::Encoded);
        assert_eq!(output.as_slice(), expected.as_slice());

        let skipped = Row::encode_index_key_from_row_into(
            &bytes,
            &[0],
            &[0],
            true,
            true,
            &mut scratch,
            &mut output,
        )
        .expect("unique null");
        assert_eq!(skipped, RowIndexKeyOutcome::Skipped);

        let legacy = Row::encode_index_key_from_row_into(
            &bytes,
            &[2, 4],
            &[0, 1],
            false,
            false,
            &mut scratch,
            &mut output,
        )
        .expect("legacy composite");
        assert_eq!(legacy, RowIndexKeyOutcome::Fallback);
    }

    #[test]
    fn text_slice_at_reads_inline_null_non_text_and_flags_overflow() {
        let mut store = crate::storage::page::InMemoryPageStore::new(4096);
        let inline = Row::new(vec![
            Value::Int64(42),
            Value::Text("Dark Shadow Rising".to_string()),
            Value::Null,
        ])
        .encode()
        .expect("encode inline row");
        assert_eq!(
            Row::text_slice_at(&inline, 0).expect("non-text slice"),
            super::TextSliceAt::NullOrNonText
        );
        assert_eq!(
            Row::text_slice_at(&inline, 1).expect("text slice"),
            super::TextSliceAt::Text("Dark Shadow Rising")
        );
        assert_eq!(
            Row::text_slice_at(&inline, 2).expect("null slice"),
            super::TextSliceAt::NullOrNonText
        );

        let long_text = "Shadow ".repeat(200);
        let overflow_bytes = Row::new(vec![Value::Int64(1), Value::Text(long_text)])
            .encode_with_overflow(Some(&mut store), RowOverflowOptions::default())
            .expect("encode overflow row");
        assert_eq!(
            Row::text_slice_at(&overflow_bytes, 1).expect("overflow flag"),
            super::TextSliceAt::NeedsFallback
        );
    }
}
