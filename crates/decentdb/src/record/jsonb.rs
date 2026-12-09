//! Canonical binary JSONB encoding.

use serde_json::{Map, Value as JsonValue};

use crate::error::{DbError, Result};

const NULL: u8 = 0;
const FALSE: u8 = 1;
const TRUE: u8 = 2;
const INT: u8 = 3;
const FLOAT: u8 = 4;
const STRING: u8 = 5;
const ARRAY: u8 = 6;
const OBJECT: u8 = 7;

pub(crate) fn encode(value: &JsonValue) -> Vec<u8> {
    let mut output = Vec::new();
    encode_into(value, &mut output);
    output
}

fn encode_into(value: &JsonValue, output: &mut Vec<u8>) {
    match value {
        JsonValue::Null => output.push(NULL),
        JsonValue::Bool(false) => output.push(FALSE),
        JsonValue::Bool(true) => output.push(TRUE),
        JsonValue::Number(number) => {
            if let Some(integer) = number.as_i64() {
                output.push(INT);
                output.extend_from_slice(&integer.to_le_bytes());
            } else if let Some(integer) = number.as_u64() {
                output.push(INT);
                output.extend_from_slice(&(integer as i64).to_le_bytes());
            } else {
                output.push(FLOAT);
                output.extend_from_slice(&number.as_f64().unwrap_or(0.0).to_le_bytes());
            }
        }
        JsonValue::String(text) => {
            output.push(STRING);
            output.extend_from_slice(&(text.len() as u32).to_le_bytes());
            output.extend_from_slice(text.as_bytes());
        }
        JsonValue::Array(items) => {
            output.push(ARRAY);
            output.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for item in items {
                encode_into(item, output);
            }
        }
        JsonValue::Object(map) => {
            output.push(OBJECT);
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            output.extend_from_slice(&(keys.len() as u32).to_le_bytes());
            for key in keys {
                output.extend_from_slice(&(key.len() as u32).to_le_bytes());
                output.extend_from_slice(key.as_bytes());
                encode_into(&map[key], output);
            }
        }
    }
}

pub(crate) fn decode(bytes: &[u8]) -> Result<JsonValue> {
    let mut cursor = 0usize;
    let value = decode_from(bytes, &mut cursor)?;
    if cursor != bytes.len() {
        return Err(DbError::corruption("JSONB payload has trailing bytes"));
    }
    Ok(value)
}

fn decode_from(bytes: &[u8], cursor: &mut usize) -> Result<JsonValue> {
    let tag = *bytes
        .get(*cursor)
        .ok_or_else(|| DbError::corruption("truncated JSONB payload"))?;
    *cursor += 1;
    match tag {
        NULL => Ok(JsonValue::Null),
        FALSE => Ok(JsonValue::Bool(false)),
        TRUE => Ok(JsonValue::Bool(true)),
        INT => {
            let value = read_i64(bytes, cursor)?;
            Ok(JsonValue::Number(value.into()))
        }
        FLOAT => {
            let value = f64::from_le_bytes(read_array(bytes, cursor)?);
            Ok(JsonValue::Number(
                serde_json::Number::from_f64(value)
                    .ok_or_else(|| DbError::corruption("JSONB float is not finite"))?,
            ))
        }
        STRING => {
            let len = read_u32(bytes, cursor)? as usize;
            let text = read_slice(bytes, cursor, len)?;
            Ok(JsonValue::String(
                String::from_utf8(text.to_vec())
                    .map_err(|_| DbError::corruption("JSONB string is not UTF-8"))?,
            ))
        }
        ARRAY => {
            let count = read_u32(bytes, cursor)? as usize;
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(decode_from(bytes, cursor)?);
            }
            Ok(JsonValue::Array(items))
        }
        OBJECT => {
            let count = read_u32(bytes, cursor)? as usize;
            let mut map = Map::new();
            for _ in 0..count {
                let len = read_u32(bytes, cursor)? as usize;
                let key = String::from_utf8(read_slice(bytes, cursor, len)?.to_vec())
                    .map_err(|_| DbError::corruption("JSONB key is not UTF-8"))?;
                map.insert(key, decode_from(bytes, cursor)?);
            }
            Ok(JsonValue::Object(map))
        }
        _ => Err(DbError::corruption(format!("unknown JSONB tag {tag}"))),
    }
}

fn read_slice<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| DbError::corruption("JSONB length overflow"))?;
    let slice = bytes
        .get(*cursor..end)
        .ok_or_else(|| DbError::corruption("truncated JSONB payload"))?;
    *cursor = end;
    Ok(slice)
}

fn read_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_i64(bytes: &[u8], cursor: &mut usize) -> Result<i64> {
    Ok(i64::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_array<const N: usize>(bytes: &[u8], cursor: &mut usize) -> Result<[u8; N]> {
    let slice = read_slice(bytes, cursor, N)?;
    slice
        .try_into()
        .map_err(|_| DbError::corruption("JSONB payload has an invalid size"))
}

pub(crate) fn parse_text(text: &str) -> Result<Vec<u8>> {
    let value: JsonValue = serde_json::from_str(text)
        .map_err(|error| DbError::sql(format!("invalid JSONB input: {error}")))?;
    Ok(encode(&value))
}

pub(crate) fn canonical_text(bytes: &[u8]) -> Result<String> {
    Ok(decode(bytes)?.to_string())
}

pub(crate) fn decode_internal(bytes: &[u8]) -> Result<crate::json::JsonValue> {
    fn convert(value: JsonValue) -> crate::json::JsonValue {
        match value {
            JsonValue::Null => crate::json::JsonValue::Null,
            JsonValue::Bool(value) => crate::json::JsonValue::Bool(value),
            JsonValue::Number(value) => crate::json::JsonValue::Number(value.to_string()),
            JsonValue::String(value) => crate::json::JsonValue::String(value),
            JsonValue::Array(items) => {
                crate::json::JsonValue::Array(items.into_iter().map(convert).collect())
            }
            JsonValue::Object(map) => crate::json::JsonValue::Object(
                map.into_iter()
                    .map(|(key, value)| (key, convert(value)))
                    .collect(),
            ),
        }
    }
    Ok(convert(decode(bytes)?))
}
