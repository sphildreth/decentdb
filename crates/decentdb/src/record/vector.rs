//! Fixed-dimension VECTOR payload helpers.

use crate::error::{DbError, Result};

pub(crate) fn parse_components(text: &str) -> Result<Vec<f32>> {
    let trimmed = text.trim();
    let inner = trimmed
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .ok_or_else(|| DbError::sql("VECTOR text must be `[v1,v2,...]`"))?;
    let mut values = Vec::new();
    for part in inner.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let value = part
            .parse::<f32>()
            .map_err(|_| DbError::sql(format!("invalid VECTOR component `{part}`")))?;
        if !value.is_finite() {
            return Err(DbError::sql("VECTOR components must be finite"));
        }
        values.push(value);
    }
    Ok(values)
}

pub(crate) fn parse_text(text: &str, dim: u32) -> Result<Vec<u8>> {
    let values = parse_components(text)?;
    encode(&values, dim)
}

pub(crate) fn encode(values: &[f32], dim: u32) -> Result<Vec<u8>> {
    if values.len() != dim as usize {
        return Err(DbError::sql(format!(
            "VECTOR dimension mismatch: expected {dim}, got {}",
            values.len()
        )));
    }
    let mut bytes = Vec::with_capacity(values.len() * 4);
    for value in values {
        if !value.is_finite() {
            return Err(DbError::sql("VECTOR components must be finite"));
        }
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    Ok(bytes)
}

pub(crate) fn decode(bytes: &[u8], dim: u32) -> Result<Vec<f32>> {
    if bytes.len() != dim as usize * 4 {
        return Err(DbError::sql(format!(
            "VECTOR byte length mismatch: expected {}, got {}",
            dim as usize * 4,
            bytes.len()
        )));
    }
    Ok(bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect())
}

pub(crate) fn validate(bytes: &[u8], dim: u32) -> Result<()> {
    decode(bytes, dim).map(|_| ())
}

pub(crate) fn canonical_text(bytes: &[u8], dim: u32) -> Result<String> {
    let values = decode(bytes, dim)?;
    let rendered = values
        .iter()
        .map(|value| format!("{value}"))
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!("[{rendered}]"))
}

pub(crate) fn l2(left: &[u8], right: &[u8], dim: u32) -> Result<f64> {
    let left = decode(left, dim)?;
    let right = decode(right, dim)?;
    Ok(left
        .iter()
        .zip(right)
        .map(|(left, right)| {
            let difference = f64::from(*left) - f64::from(right);
            difference * difference
        })
        .sum::<f64>()
        .sqrt())
}

pub(crate) fn dot(left: &[u8], right: &[u8], dim: u32) -> Result<f64> {
    let left = decode(left, dim)?;
    let right = decode(right, dim)?;
    Ok(left
        .iter()
        .zip(right)
        .map(|(left, right)| f64::from(*left) * f64::from(right))
        .sum())
}

pub(crate) fn cosine(left: &[u8], right: &[u8], dim: u32) -> Result<f64> {
    let dot = dot(left, right, dim)?;
    let left_norm = l2(left, &vec![0u8; left.len()], dim)?;
    let right_norm = l2(right, &vec![0u8; right.len()], dim)?;
    if left_norm == 0.0 || right_norm == 0.0 {
        return Err(DbError::sql(
            "cosine distance is undefined for a zero vector",
        ));
    }
    Ok(1.0 - dot / (left_norm * right_norm))
}
