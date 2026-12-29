//! Thematic extraction (mechanical split; no behavior change).

use super::*;

#[cfg(test)]
pub(crate) fn paged_row_append_plan_count() -> u64 {
    PAGED_ROW_APPEND_PLAN_COUNT.with(std::cell::Cell::get)
}

const OVERLAY_COMPACT_MAX_BYTES: usize = 65_536;
const OVERLAY_COMPACT_MAX_ROWS: usize = 128;
const SMALL_PAGED_DELETE_INPLACE_LIMIT: usize = 64;

fn write_raw_payload_row(
    payload: &mut Vec<u8>,
    row_id: i64,
    encoded_values: &[u8],
) -> Result<RowLocatorV1> {
    encode_i64(payload, row_id);
    encode_u32(
        payload,
        u32::try_from(encoded_values.len())
            .map_err(|_| DbError::constraint("row payload length exceeds u32"))?,
    );
    let row_bytes_offset = payload.len();
    payload.extend_from_slice(encoded_values);
    Ok(RowLocatorV1 {
        byte_offset: u32::try_from(row_bytes_offset)
            .map_err(|_| DbError::constraint("row locator offset exceeds u32"))?,
        byte_len: u32::try_from(encoded_values.len())
            .map_err(|_| DbError::constraint("row locator length exceeds u32"))?,
    })
}

struct RewrittenOverlayPayload {
    payload: Option<Vec<u8>>,
    locators: Vec<(i64, RowLocatorV1)>,
}

/// Rewrites an overlay `TABLE_PAYLOAD_MAGIC` buffer in raw serialized bytes without
/// decoding row values, updating surviving row locators inside the new buffer.
fn rewrite_overlay_payload_raw(
    overlay_payload: &[u8],
    skip_row_ids: &BTreeSet<i64>,
    replace_row: Option<(i64, &[u8])>,
) -> Result<RewrittenOverlayPayload> {
    if overlay_payload.is_empty() {
        if let Some((target_id, encoded_values)) = replace_row {
            let mut out =
                Vec::with_capacity(TABLE_PAYLOAD_MAGIC.len() + 4 + 12 + encoded_values.len());
            let locator = append_encoded_table_payload_row(&mut out, target_id, encoded_values)?;
            return Ok(RewrittenOverlayPayload {
                payload: Some(out),
                locators: vec![(target_id, locator)],
            });
        }
        return Ok(RewrittenOverlayPayload {
            payload: None,
            locators: Vec::new(),
        });
    }

    let mut cursor = Cursor::new(overlay_payload);
    let magic = cursor.read_slice(TABLE_PAYLOAD_MAGIC.len())?;
    if magic != TABLE_PAYLOAD_MAGIC {
        return Err(DbError::corruption("table payload magic is invalid"));
    }
    let physical_row_count = cursor.read_u32()? as usize;

    let extra_bytes = replace_row.map_or(0, |(_, bytes)| 12 + bytes.len());
    let mut out = Vec::with_capacity(overlay_payload.len().saturating_add(extra_bytes));
    out.extend_from_slice(TABLE_PAYLOAD_MAGIC);
    out.extend_from_slice(&0_u32.to_le_bytes());

    let mut locators = Vec::with_capacity(physical_row_count.saturating_add(1));
    let mut live_row_count = 0_u32;
    let mut replaced = false;

    for _ in 0..physical_row_count {
        let row_id = cursor.read_i64()?;
        let (is_tombstone, row_bytes_len) = split_table_payload_row_len(cursor.read_u32()?);
        let row_bytes = cursor.read_slice(row_bytes_len)?;
        if is_tombstone || skip_row_ids.contains(&row_id) {
            continue;
        }
        if let Some((target_id, encoded_values)) = replace_row
            && row_id == target_id
        {
            let locator = write_raw_payload_row(&mut out, row_id, encoded_values)?;
            locators.push((row_id, locator));
            live_row_count = live_row_count
                .checked_add(1)
                .ok_or_else(|| DbError::constraint("paged table chunk row count overflow"))?;
            replaced = true;
            continue;
        }
        let locator = write_raw_payload_row(&mut out, row_id, row_bytes)?;
        locators.push((row_id, locator));
        live_row_count = live_row_count
            .checked_add(1)
            .ok_or_else(|| DbError::constraint("paged table chunk row count overflow"))?;
    }

    if !replaced && let Some((target_id, encoded_values)) = replace_row {
        let locator = write_raw_payload_row(&mut out, target_id, encoded_values)?;
        locators.push((target_id, locator));
        live_row_count = live_row_count
            .checked_add(1)
            .ok_or_else(|| DbError::constraint("paged table chunk row count overflow"))?;
    }

    if live_row_count == 0 {
        return Ok(RewrittenOverlayPayload {
            payload: None,
            locators: Vec::new(),
        });
    }
    out[TABLE_PAYLOAD_MAGIC.len()..TABLE_PAYLOAD_MAGIC.len() + 4]
        .copy_from_slice(&live_row_count.to_le_bytes());
    Ok(RewrittenOverlayPayload {
        payload: Some(out),
        locators,
    })
}

fn copy_live_raw_rows_from_payload(
    payload: &[u8],
    tombstoned: Option<&BTreeSet<i64>>,
    out: &mut Vec<u8>,
    written_locators: &mut Vec<(i64, RowLocatorV1)>,
    live_row_count: &mut u32,
) -> Result<()> {
    if payload.is_empty() {
        return Ok(());
    }
    let mut cursor = Cursor::new(payload);
    let magic = cursor.read_slice(TABLE_PAYLOAD_MAGIC.len())?;
    if magic != TABLE_PAYLOAD_MAGIC {
        return Err(DbError::corruption("table payload magic is invalid"));
    }
    let physical_row_count = cursor.read_u32()? as usize;
    for _ in 0..physical_row_count {
        let row_id = cursor.read_i64()?;
        let (is_tombstone, row_bytes_len) = split_table_payload_row_len(cursor.read_u32()?);
        let row_bytes = cursor.read_slice(row_bytes_len)?;
        if is_tombstone || tombstoned.is_some_and(|ids| ids.contains(&row_id)) {
            continue;
        }
        let locator = write_raw_payload_row(out, row_id, row_bytes)?;
        written_locators.push((row_id, locator));
        *live_row_count = live_row_count
            .checked_add(1)
            .ok_or_else(|| DbError::constraint("paged table chunk row count overflow"))?;
    }
    Ok(())
}

/// Folds a single chunk's `overlay_payload` into a clean base payload in raw byte space
/// and refreshes sparse directory locators without decoding row values.
fn compact_paged_chunk_with_directory(
    sparse: &mut SparsePagedRows,
    chunk: &mut TablePageManifestChunk,
    manifest_tombstoned_row_ids: &mut BTreeSet<i64>,
    chunk_index: u32,
) -> Result<()> {
    let overlay_len = chunk
        .overlay_payload
        .as_ref()
        .map_or(0, |payload| payload.len());
    let mut compacted = Vec::with_capacity(
        chunk
            .payload
            .len()
            .saturating_add(overlay_len)
            .max(TABLE_PAYLOAD_MAGIC.len() + 4),
    );
    compacted.extend_from_slice(TABLE_PAYLOAD_MAGIC);
    compacted.extend_from_slice(&0_u32.to_le_bytes());

    let mut written_locators = Vec::with_capacity(chunk.row_count);
    let mut live_row_count = 0_u32;

    copy_live_raw_rows_from_payload(
        chunk.payload.as_slice(),
        Some(chunk.tombstoned_row_ids.as_ref()),
        &mut compacted,
        &mut written_locators,
        &mut live_row_count,
    )?;
    if let Some(overlay_payload) = &chunk.overlay_payload {
        copy_live_raw_rows_from_payload(
            overlay_payload.as_slice(),
            None,
            &mut compacted,
            &mut written_locators,
            &mut live_row_count,
        )?;
    }

    compacted[TABLE_PAYLOAD_MAGIC.len()..TABLE_PAYLOAD_MAGIC.len() + 4]
        .copy_from_slice(&live_row_count.to_le_bytes());

    for id in chunk.tombstoned_row_ids.iter() {
        manifest_tombstoned_row_ids.remove(id);
    }

    chunk.pointer = OverflowPointer {
        head_page_id: 0,
        logical_len: 0,
        flags: 0,
    };
    chunk.checksum = 0;
    chunk.row_count = live_row_count as usize;
    chunk.payload = Arc::new(compacted);
    chunk.tombstoned_row_ids = Arc::new(BTreeSet::new());
    chunk.overlay_pointer = None;
    chunk.overlay_checksum = None;
    chunk.overlay_payload = None;

    for (row_id, locator) in written_locators {
        sparse.update_entry(TablePageEntry {
            row_id,
            chunk_index,
            is_overlay: false,
            locator,
        });
    }
    Ok(())
}

pub(crate) fn apply_paged_chunk_row_update(
    sparse: &mut SparsePagedRows,
    chunks: &mut [TablePageManifestChunk],
    tombstoned_row_ids: &mut BTreeSet<i64>,
    entry: TablePageEntry,
    next_values: &[Value],
) -> Result<bool> {
    let mut encoded_values = Vec::with_capacity(128);
    Row::encode_values_into(next_values, &mut encoded_values)?;
    apply_paged_chunk_encoded_row_update(sparse, chunks, tombstoned_row_ids, entry, &encoded_values)
}

pub(crate) fn apply_paged_chunk_encoded_row_update(
    sparse: &mut SparsePagedRows,
    chunks: &mut [TablePageManifestChunk],
    tombstoned_row_ids: &mut BTreeSet<i64>,
    entry: TablePageEntry,
    encoded_values: &[u8],
) -> Result<bool> {
    let chunk_index = usize::try_from(entry.chunk_index)
        .map_err(|_| DbError::corruption("paged table chunk index exceeded chunk list length"))?;
    let Some(chunk) = chunks.get_mut(chunk_index) else {
        return Err(DbError::corruption(
            "paged table chunk index exceeded chunk list length",
        ));
    };

    if !entry.is_overlay && !chunk.tombstoned_row_ids.contains(&entry.row_id) {
        let overlay_payload = chunk.overlay_payload.get_or_insert_with(|| {
            let mut payload = Vec::with_capacity(TABLE_PAYLOAD_MAGIC.len() + 4 + 128);
            payload.extend_from_slice(TABLE_PAYLOAD_MAGIC);
            payload.extend_from_slice(&0_u32.to_le_bytes());
            Arc::new(payload)
        });
        let locator = append_encoded_table_payload_row(
            Arc::make_mut(overlay_payload),
            entry.row_id,
            encoded_values,
        )?;
        Arc::make_mut(&mut chunk.tombstoned_row_ids).insert(entry.row_id);
        tombstoned_row_ids.insert(entry.row_id);
        sparse.update_entry(TablePageEntry {
            row_id: entry.row_id,
            chunk_index: entry.chunk_index,
            is_overlay: true,
            locator,
        });
    } else {
        // Repeated updates usually rewrite a row already stored in the chunk's
        // overlay with an encoded value of the same width. Overwrite those
        // bytes in place instead of re-encoding every overlay row; the locator
        // and all other rows' offsets stay valid.
        let in_place = {
            let existing_overlay = chunk
                .overlay_payload
                .as_deref()
                .map_or(&[][..], |payload| payload.as_slice());
            entry.is_overlay
                && entry.locator.byte_len as usize == encoded_values.len()
                && usize::try_from(entry.locator.byte_offset)
                    .ok()
                    .and_then(|offset| offset.checked_add(encoded_values.len()))
                    .is_some_and(|end| end <= existing_overlay.len())
        };
        if in_place {
            if let Some(payload) = chunk.overlay_payload.as_mut() {
                let payload = Arc::make_mut(payload);
                let offset = entry.locator.byte_offset as usize;
                let end = offset.saturating_add(encoded_values.len());
                let Some(slot) = payload.get_mut(offset..end) else {
                    return Err(DbError::corruption(
                        "paged row overlay locator is outside the overlay payload",
                    ));
                };
                slot.copy_from_slice(encoded_values);
            }
        } else {
            let existing_overlay = chunk
                .overlay_payload
                .as_deref()
                .map_or(&[][..], |payload| payload.as_slice());
            let empty_skip = BTreeSet::new();
            let rewritten = rewrite_overlay_payload_raw(
                existing_overlay,
                &empty_skip,
                Some((entry.row_id, encoded_values)),
            )?;
            chunk.overlay_payload = rewritten.payload.map(Arc::new);
            for (updated_row_id, locator) in rewritten.locators {
                sparse.update_entry(TablePageEntry {
                    row_id: updated_row_id,
                    chunk_index: entry.chunk_index,
                    is_overlay: true,
                    locator,
                });
            }
        }
        tombstoned_row_ids.insert(entry.row_id);
    }

    chunk.overlay_pointer = None;
    chunk.overlay_checksum = None;

    let should_compact = chunk.overlay_payload.as_ref().is_some_and(|payload| {
        payload.len() >= OVERLAY_COMPACT_MAX_BYTES
            || read_table_payload_row_count_from_bytes(payload.as_slice()).unwrap_or(0)
                >= OVERLAY_COMPACT_MAX_ROWS
    });
    if should_compact {
        compact_paged_chunk_with_directory(sparse, chunk, tombstoned_row_ids, entry.chunk_index)?;
    }

    Ok(true)
}

pub(crate) struct PagedRawArithmeticUpdateSpec<'a> {
    pub(crate) column_index: usize,
    pub(crate) column_type: ColumnType,
    pub(crate) nullable: bool,
    pub(crate) op: crate::sql::ast::BinaryOp,
    pub(crate) delta: &'a Value,
    pub(crate) collect_index_changes: bool,
    pub(crate) returning_projection_indexes: Option<&'a [usize]>,
}

pub(crate) struct PagedRawArithmeticUpdateOutcome {
    pub(crate) affected_rows: u64,
    pub(crate) changed_rows: u64,
    pub(crate) index_changes: Vec<(i64, Value, Value)>,
    pub(crate) returning_rows: Vec<(i64, Vec<Value>)>,
    pub(crate) pk_locators_preserved: bool,
}

#[derive(Clone, Copy)]
enum RawArithmeticDelta {
    Int64 { op_add: bool, delta: i64 },
    Float64 { op_add: bool, delta: f64 },
}

fn prepare_raw_arithmetic_delta(
    column_type: ColumnType,
    op: crate::sql::ast::BinaryOp,
    delta: &Value,
) -> Option<RawArithmeticDelta> {
    let op_add = match op {
        crate::sql::ast::BinaryOp::Add => true,
        crate::sql::ast::BinaryOp::Sub => false,
        _ => return None,
    };
    match (column_type, delta) {
        (ColumnType::Int64, Value::Int64(d)) => {
            Some(RawArithmeticDelta::Int64 { op_add, delta: *d })
        }
        (ColumnType::Float64, Value::Float64(d)) => {
            Some(RawArithmeticDelta::Float64 { op_add, delta: *d })
        }
        (ColumnType::Float64, Value::Int64(d)) => Some(RawArithmeticDelta::Float64 {
            op_add,
            delta: *d as f64,
        }),
        _ => None,
    }
}

type RawArithmeticCellResult = (usize, usize, Value, Value, usize, bool);

fn compute_raw_arithmetic_cell(
    row_bytes: &[u8],
    column_index: usize,
    nullable: bool,
    raw_delta: RawArithmeticDelta,
    encoded_buf: &mut [u8; 16],
) -> Result<Option<RawArithmeticCellResult>> {
    let Some((field_start, field_end, span)) = Row::locate_field_span(row_bytes, column_index)?
    else {
        return Ok(None);
    };
    let payload = &row_bytes[span.start..span.end];
    match raw_delta {
        RawArithmeticDelta::Int64 { op_add, delta } => match span.tag {
            crate::record::row::TAG_NULL => {
                if !payload.is_empty() {
                    return Err(DbError::corruption("NULL field must have empty payload"));
                }
                if !nullable {
                    return Err(DbError::constraint("column may not be NULL"));
                }
                Ok(Some((
                    field_start,
                    field_end,
                    Value::Null,
                    Value::Null,
                    0,
                    true,
                )))
            }
            crate::record::row::TAG_INT64 => {
                let Some(old_val) = Row::decode_int64_span_payload(payload) else {
                    return Ok(None);
                };
                let Some(next_val) = (if op_add {
                    old_val.checked_add(delta)
                } else {
                    old_val.checked_sub(delta)
                }) else {
                    return Ok(None);
                };
                let no_op = next_val == old_val;
                let encoded_len = if no_op {
                    0
                } else {
                    Row::encode_int64_field_into_buf(next_val, encoded_buf)
                };
                Ok(Some((
                    field_start,
                    field_end,
                    Value::Int64(old_val),
                    Value::Int64(next_val),
                    encoded_len,
                    no_op,
                )))
            }
            _ => Ok(None),
        },
        RawArithmeticDelta::Float64 { op_add, delta } => match span.tag {
            crate::record::row::TAG_NULL => {
                if !payload.is_empty() {
                    return Err(DbError::corruption("NULL field must have empty payload"));
                }
                if !nullable {
                    return Err(DbError::constraint("column may not be NULL"));
                }
                Ok(Some((
                    field_start,
                    field_end,
                    Value::Null,
                    Value::Null,
                    0,
                    true,
                )))
            }
            crate::record::row::TAG_FLOAT64 => {
                let Ok(bytes) = <[u8; 8]>::try_from(payload) else {
                    return Err(DbError::corruption("FLOAT64 payload length is invalid"));
                };
                let old_val = f64::from_le_bytes(bytes);
                let next_val = if op_add {
                    old_val + delta
                } else {
                    old_val - delta
                };
                let no_op = next_val == old_val;
                let encoded_len = if no_op {
                    0
                } else {
                    let mut float_buf = [0_u8; 10];
                    Row::encode_float64_field_into_buf(next_val, &mut float_buf);
                    encoded_buf[..10].copy_from_slice(&float_buf);
                    10
                };
                Ok(Some((
                    field_start,
                    field_end,
                    Value::Float64(old_val),
                    Value::Float64(next_val),
                    encoded_len,
                    no_op,
                )))
            }
            _ => Ok(None),
        },
    }
}

fn project_raw_returning_row(
    row_bytes: &[u8],
    projection_indexes: &[usize],
    updated_column_index: usize,
    updated_value: &Value,
) -> Result<Option<Vec<Value>>> {
    let mut values = match Row::decode_projection_with_overflow::<
        crate::storage::page::InMemoryPageStore,
    >(row_bytes, None, projection_indexes)
    {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    for (slot, &col_idx) in projection_indexes.iter().enumerate() {
        if col_idx == updated_column_index {
            values[slot] = updated_value.clone();
        }
    }
    Ok(Some(values))
}

fn update_chunk_directory_locators(
    directory: &mut TablePageDirectory,
    chunk_index: usize,
    row_locators: &[(i64, RowLocatorV1)],
) -> Result<()> {
    match directory {
        TablePageDirectory::Dense(dense) => {
            let chunk_start = if chunk_index == 0 {
                0
            } else {
                dense.chunk_ends.get(chunk_index - 1).copied().unwrap_or(0)
            };
            let chunk_end = dense.chunk_ends.get(chunk_index).copied().unwrap_or(0);
            if chunk_end.saturating_sub(chunk_start) != row_locators.len() {
                return Err(DbError::corruption(
                    "dense paged chunk row count diverged during arithmetic update",
                ));
            }
            for (offset, &(_, locator)) in row_locators.iter().enumerate() {
                dense.locators[chunk_start + offset] = locator;
            }
            Ok(())
        }
        TablePageDirectory::Sparse(sparse) => {
            let chunk_u32 = u32::try_from(chunk_index)
                .map_err(|_| DbError::constraint("table chunk index exceeds u32"))?;
            for &(row_id, locator) in row_locators {
                sparse.update_entry(TablePageEntry {
                    row_id,
                    chunk_index: chunk_u32,
                    is_overlay: false,
                    locator,
                });
            }
            Ok(())
        }
    }
}

/// Attempts a chunk-streaming raw-byte numeric (`+`/`-`) arithmetic update directly on
/// an owned `TablePageManifest`, updating only touched chunks and leaving untouched chunks'
/// `Arc`, `pointer`, and `checksum` completely intact.
///
/// Returns `(manifest, None)` cleanly before any mutation if a row requires the full
/// value-decoded path.
pub(crate) fn apply_raw_paged_numeric_arithmetic_update(
    mut manifest: TablePageManifest,
    matching_row_ids: &[i64],
    spec: PagedRawArithmeticUpdateSpec<'_>,
) -> Result<(TablePageManifest, Option<PagedRawArithmeticUpdateOutcome>)> {
    let Some(raw_delta) = prepare_raw_arithmetic_delta(spec.column_type, spec.op, spec.delta)
    else {
        return Ok((manifest, None));
    };
    if matching_row_ids.is_empty() {
        return Ok((
            manifest,
            Some(PagedRawArithmeticUpdateOutcome {
                affected_rows: 0,
                changed_rows: 0,
                index_changes: Vec::new(),
                returning_rows: Vec::new(),
                pk_locators_preserved: true,
            }),
        ));
    }
    if spec.returning_projection_indexes.is_some() && matching_row_ids.len() > 512 {
        return Ok((manifest, None));
    }

    const TARGETED_LIMIT: usize = 512;
    let is_targeted = matching_row_ids.len() <= TARGETED_LIMIT;

    let mut targeted_entries: Vec<(usize, i64, usize)> = Vec::new();
    let mut touched_chunks: Vec<usize> = Vec::new();
    let mut sorted_ids_owned: Vec<i64>;
    let sorted_ids_slice: &[i64] = if is_targeted {
        targeted_entries.reserve(matching_row_ids.len());
        for (order_pos, &row_id) in matching_row_ids.iter().enumerate() {
            let Some(entry) = manifest.rows.entry_for_row_id(row_id)? else {
                return Err(DbError::internal(format!(
                    "row {row_id} vanished during UPDATE"
                )));
            };
            targeted_entries.push((entry.1.chunk_index as usize, row_id, order_pos));
        }
        targeted_entries.sort_unstable_by_key(|&(c, r, _)| (c, r));
        for &(c, _, _) in &targeted_entries {
            if touched_chunks.last().copied() != Some(c) {
                touched_chunks.push(c);
            }
        }
        &[]
    } else {
        let already_sorted = matching_row_ids.windows(2).all(|w| w[0] < w[1]);
        if already_sorted {
            matching_row_ids
        } else {
            sorted_ids_owned = matching_row_ids.to_vec();
            sorted_ids_owned.sort_unstable();
            sorted_ids_owned.dedup();
            &sorted_ids_owned
        }
    };

    // Fold overlays/tombstones only on chunks we will actually modify so raw base payload
    // rewriting never diverges from chunk overlay state.
    let need_overlay_fold = if is_targeted {
        touched_chunks.iter().any(|&c| {
            manifest.chunks.get(c).is_some_and(|chunk| {
                chunk.overlay_payload.is_some() || !chunk.tombstoned_row_ids.is_empty()
            })
        })
    } else {
        manifest
            .chunks
            .iter()
            .any(|chunk| chunk.overlay_payload.is_some() || !chunk.tombstoned_row_ids.is_empty())
    };
    if need_overlay_fold {
        let sparse = Arc::make_mut(&mut manifest.rows).sparse_rows_mut()?;
        let chunks = Arc::make_mut(&mut manifest.chunks);
        let tombstoned_row_ids = Arc::make_mut(&mut manifest.tombstoned_row_ids);
        if is_targeted {
            for &chunk_index in &touched_chunks {
                if chunks[chunk_index].overlay_payload.is_some()
                    || !chunks[chunk_index].tombstoned_row_ids.is_empty()
                {
                    let c_u32 = u32::try_from(chunk_index)
                        .map_err(|_| DbError::constraint("table chunk index exceeds u32"))?;
                    compact_paged_chunk_with_directory(
                        sparse,
                        &mut chunks[chunk_index],
                        tombstoned_row_ids,
                        c_u32,
                    )?;
                }
            }
        } else {
            for (chunk_index, chunk) in chunks.iter_mut().enumerate() {
                if chunk.overlay_payload.is_some() || !chunk.tombstoned_row_ids.is_empty() {
                    let c_u32 = u32::try_from(chunk_index)
                        .map_err(|_| DbError::constraint("table chunk index exceeds u32"))?;
                    compact_paged_chunk_with_directory(sparse, chunk, tombstoned_row_ids, c_u32)?;
                }
            }
        }
    }

    let mut affected_rows = 0_u64;
    let mut changed_rows = 0_u64;
    let mut index_changes = Vec::new();
    let mut ordered_returning: Vec<Option<(i64, Vec<Value>)>> =
        if spec.returning_projection_indexes.is_some() {
            vec![None; matching_row_ids.len()]
        } else {
            Vec::new()
        };

    // Pass 1: fast validate rows when returning or overflow/width-change is possible before
    // mutating any chunk if there could be a fallback, OR track `any_manifest_mutated` so
    // non-first-chunk fallback would only trigger on unsupported column/row encoding.
    let mut any_manifest_mutated = false;
    let mut all_same_width = !need_overlay_fold;
    let chunks_len = manifest.chunks.len();

    let mut target_cursor = 0usize;
    let all_chunk_indices: Vec<usize>;
    let chunk_indices: &[usize] = if is_targeted {
        &touched_chunks
    } else {
        all_chunk_indices = (0..chunks_len).collect();
        &all_chunk_indices
    };

    for &chunk_index in chunk_indices {
        let chunk_targets_range = if is_targeted {
            let start = target_cursor;
            while target_cursor < targeted_entries.len()
                && targeted_entries[target_cursor].0 == chunk_index
            {
                target_cursor += 1;
            }
            Some(&targeted_entries[start..target_cursor])
        } else {
            None
        };

        // Read-only scan of chunk header + rows to plan same-width patches vs variable-width
        // rebuild BEFORE mutating chunk bytes.
        enum PlannedChunkWrite {
            NoChange,
            InPlaceSameWidth {
                patches: Vec<(usize, usize, [u8; 16])>,
            },
            Rebuild {
                payload: Vec<u8>,
                locators: Vec<(i64, RowLocatorV1)>,
            },
        }

        let plan = {
            let chunk = &manifest.chunks[chunk_index];
            let payload_slice = chunk.payload.as_slice();
            if payload_slice.is_empty() {
                PlannedChunkWrite::NoChange
            } else {
                let mut cursor = Cursor::new(payload_slice);
                let magic = cursor.read_slice(TABLE_PAYLOAD_MAGIC.len())?;
                if magic != TABLE_PAYLOAD_MAGIC {
                    return Err(DbError::corruption("table payload magic is invalid"));
                }
                let physical_row_count = cursor.read_u32()? as usize;

                let mut same_width_patches: Vec<(usize, usize, [u8; 16])> = Vec::new();
                let mut rebuild_buf: Option<Vec<u8>> = None;
                let mut rebuild_locators: Vec<(i64, RowLocatorV1)> = Vec::new();
                let mut copied_up_to = 0usize;
                let mut chunk_row_start_offsets: Vec<(i64, usize, usize)> = Vec::new();
                let mut enc_buf = [0_u8; 16];

                for _ in 0..physical_row_count {
                    let entry_start = cursor.offset;
                    let row_id = cursor.read_i64()?;
                    let (is_tombstone, row_bytes_len) =
                        split_table_payload_row_len(cursor.read_u32()?);
                    let row_bytes_offset = cursor.offset;
                    let row_bytes = cursor.read_slice(row_bytes_len)?;
                    if is_tombstone {
                        if !any_manifest_mutated {
                            return Ok((manifest, None));
                        }
                        return Err(DbError::internal(
                            "unexpected tombstone in clean paged chunk during arithmetic update",
                        ));
                    }

                    let matched_order_pos = if let Some(targets) = chunk_targets_range {
                        targets
                            .binary_search_by_key(&row_id, |t| t.1)
                            .ok()
                            .map(|idx| targets[idx].2)
                    } else if sorted_ids_slice.binary_search(&row_id).is_ok() {
                        Some(0)
                    } else {
                        None
                    };

                    if let Some(order_pos) = matched_order_pos {
                        let Some((field_start, field_end, old_val, next_val, new_len, no_op)) =
                            compute_raw_arithmetic_cell(
                                row_bytes,
                                spec.column_index,
                                spec.nullable,
                                raw_delta,
                                &mut enc_buf,
                            )?
                        else {
                            if !any_manifest_mutated {
                                return Ok((manifest, None));
                            }
                            return Err(DbError::internal(
                                "raw arithmetic update encountered non-inline cell after mutation started",
                            ));
                        };

                        if let Some(proj_cols) = spec.returning_projection_indexes {
                            let Some(projected) = project_raw_returning_row(
                                row_bytes,
                                proj_cols,
                                spec.column_index,
                                &next_val,
                            )?
                            else {
                                if !any_manifest_mutated {
                                    return Ok((manifest, None));
                                }
                                return Err(DbError::internal(
                                    "raw returning projection encountered overflow cell",
                                ));
                            };
                            ordered_returning[order_pos] = Some((row_id, projected));
                        }

                        affected_rows += 1;
                        if !no_op {
                            changed_rows += 1;
                            if spec.collect_index_changes {
                                index_changes.push((row_id, old_val, next_val));
                            }
                            let old_field_len = field_end - field_start;
                            if rebuild_buf.is_none() && old_field_len == new_len {
                                let abs_start = row_bytes_offset + field_start;
                                same_width_patches.push((abs_start, new_len, enc_buf));
                            } else {
                                if rebuild_buf.is_none() {
                                    let mut out = Vec::with_capacity(payload_slice.len() + 64);
                                    out.extend_from_slice(&payload_slice[..entry_start]);
                                    // Replay any prior same-width patches that belong to earlier rows.
                                    for &(abs_start, len, ref patch) in &same_width_patches {
                                        out[abs_start..abs_start + len]
                                            .copy_from_slice(&patch[..len]);
                                    }
                                    same_width_patches.clear();
                                    rebuild_locators.reserve(physical_row_count);
                                    for &(prior_id, prior_off, prior_len) in
                                        &chunk_row_start_offsets
                                    {
                                        rebuild_locators.push((
                                            prior_id,
                                            RowLocatorV1 {
                                                byte_offset: u32::try_from(prior_off).map_err(
                                                    |_| {
                                                        DbError::constraint(
                                                            "row locator offset exceeds u32",
                                                        )
                                                    },
                                                )?,
                                                byte_len: u32::try_from(prior_len).map_err(
                                                    |_| {
                                                        DbError::constraint(
                                                            "row locator length exceeds u32",
                                                        )
                                                    },
                                                )?,
                                            },
                                        ));
                                    }
                                    copied_up_to = entry_start;
                                    rebuild_buf = Some(out);
                                }
                                let out = rebuild_buf.as_mut().expect("rebuild buffer initialized");
                                if entry_start > copied_up_to {
                                    out.extend_from_slice(
                                        &payload_slice[copied_up_to..entry_start],
                                    );
                                }
                                let new_row_bytes_len = row_bytes_len - old_field_len + new_len;
                                encode_i64(out, row_id);
                                encode_u32(
                                    out,
                                    u32::try_from(new_row_bytes_len).map_err(|_| {
                                        DbError::constraint("row payload length exceeds u32")
                                    })?,
                                );
                                let out_row_bytes_offset = out.len();
                                out.extend_from_slice(&row_bytes[..field_start]);
                                out.extend_from_slice(&enc_buf[..new_len]);
                                out.extend_from_slice(&row_bytes[field_end..]);
                                copied_up_to = row_bytes_offset + row_bytes_len;
                                rebuild_locators.push((
                                    row_id,
                                    RowLocatorV1 {
                                        byte_offset: u32::try_from(out_row_bytes_offset).map_err(
                                            |_| {
                                                DbError::constraint(
                                                    "row locator offset exceeds u32",
                                                )
                                            },
                                        )?,
                                        byte_len: u32::try_from(new_row_bytes_len).map_err(
                                            |_| {
                                                DbError::constraint(
                                                    "row locator length exceeds u32",
                                                )
                                            },
                                        )?,
                                    },
                                ));
                                continue;
                            }
                        }
                    }

                    if let Some(out) = rebuild_buf.as_mut() {
                        if entry_start > copied_up_to {
                            out.extend_from_slice(&payload_slice[copied_up_to..entry_start]);
                        }
                        let locator = write_raw_payload_row(out, row_id, row_bytes)?;
                        copied_up_to = row_bytes_offset + row_bytes_len;
                        rebuild_locators.push((row_id, locator));
                    } else {
                        chunk_row_start_offsets.push((row_id, row_bytes_offset, row_bytes_len));
                    }
                }

                if let Some(mut out) = rebuild_buf {
                    if copied_up_to < payload_slice.len() {
                        out.extend_from_slice(&payload_slice[copied_up_to..]);
                    }
                    PlannedChunkWrite::Rebuild {
                        payload: out,
                        locators: rebuild_locators,
                    }
                } else if !same_width_patches.is_empty() {
                    PlannedChunkWrite::InPlaceSameWidth {
                        patches: same_width_patches,
                    }
                } else {
                    PlannedChunkWrite::NoChange
                }
            }
        };

        match plan {
            PlannedChunkWrite::NoChange => {}
            PlannedChunkWrite::InPlaceSameWidth { patches } => {
                any_manifest_mutated = true;
                let chunks = Arc::make_mut(&mut manifest.chunks);
                let chunk = &mut chunks[chunk_index];
                let payload_mut = Arc::make_mut(&mut chunk.payload);
                for (abs_start, len, patch) in patches {
                    payload_mut[abs_start..abs_start + len].copy_from_slice(&patch[..len]);
                }
                chunk.pointer = OverflowPointer {
                    head_page_id: 0,
                    logical_len: 0,
                    flags: 0,
                };
                chunk.checksum = 0;
            }
            PlannedChunkWrite::Rebuild { payload, locators } => {
                any_manifest_mutated = true;
                all_same_width = false;
                let chunks = Arc::make_mut(&mut manifest.chunks);
                let chunk = &mut chunks[chunk_index];
                chunk.payload = Arc::new(payload);
                chunk.pointer = OverflowPointer {
                    head_page_id: 0,
                    logical_len: 0,
                    flags: 0,
                };
                chunk.checksum = 0;
                update_chunk_directory_locators(
                    Arc::make_mut(&mut manifest.rows),
                    chunk_index,
                    &locators,
                )?;
            }
        }
    }

    let returning_rows = if spec.returning_projection_indexes.is_some() {
        ordered_returning.into_iter().flatten().collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    Ok((
        manifest,
        Some(PagedRawArithmeticUpdateOutcome {
            affected_rows,
            changed_rows,
            index_changes,
            returning_rows,
            pk_locators_preserved: all_same_width,
        }),
    ))
}

/// Applies row changes to a manifest the caller owns.
///
/// Update-only batches mutate the directory, chunks, and tombstones in place
/// when the caller holds the only `Arc` references (DDB-124); delete batches
/// and other shapes fall back to the rebuilding path.
pub(crate) fn apply_paged_row_changes_to_owned_manifest(
    mut manifest: TablePageManifest,
    row_changes: &BTreeMap<i64, Option<Vec<Value>>>,
) -> Result<TablePageManifest> {
    if row_changes.is_empty() {
        return Ok(manifest);
    }
    if try_apply_paged_row_changes_update_only_in_place(&mut manifest, row_changes)? {
        return Ok(manifest);
    }
    apply_paged_row_changes_to_manifest(&manifest, row_changes)
}

fn try_apply_paged_row_changes_update_only_in_place(
    manifest: &mut TablePageManifest,
    row_changes: &BTreeMap<i64, Option<Vec<Value>>>,
) -> Result<bool> {
    if row_changes.is_empty() {
        return Ok(false);
    }

    // Validate every change before mutating so declining the fast path never
    // leaves a half-updated manifest behind.
    let mut planned_changes = Vec::with_capacity(row_changes.len());
    for (row_id, change) in row_changes {
        let Some(next_values) = change.as_ref() else {
            return Ok(false);
        };
        if manifest.rows.entry_for_row_id(*row_id)?.is_none() {
            return Ok(false);
        }
        planned_changes.push((*row_id, next_values));
    }

    let sparse = Arc::make_mut(&mut manifest.rows).sparse_rows_mut()?;
    let chunks = Arc::make_mut(&mut manifest.chunks);
    let tombstoned_row_ids = Arc::make_mut(&mut manifest.tombstoned_row_ids);

    for (row_id, next_values) in planned_changes {
        // Re-read the live entry because an earlier row in the same chunk may
        // have triggered single-chunk compaction, turning overlay entries back
        // into base entries.
        let Some((_, entry)) = sparse.entry_for_row_id(row_id) else {
            return Err(DbError::internal(format!(
                "paged row {row_id} disappeared during UPDATE"
            )));
        };
        if !apply_paged_chunk_row_update(
            sparse,
            chunks,
            tombstoned_row_ids,
            entry,
            next_values.as_slice(),
        )? {
            return Err(DbError::internal(
                "paged chunk row update unexpectedly declined",
            ));
        }
    }

    Ok(true)
}

pub(crate) fn patch_manifest_table_next_row_id(
    payload: &mut [u8],
    offset: usize,
    next_row_id: i64,
) -> Result<()> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| DbError::internal("manifest next_row_id offset overflow"))?;
    if end > payload.len() {
        return Err(DbError::internal(
            "manifest next_row_id offset exceeded payload length",
        ));
    }
    payload[offset..end].copy_from_slice(&next_row_id.to_le_bytes());
    Ok(())
}

pub(crate) fn patch_manifest_table_state(
    payload: &mut [u8],
    offset: usize,
    state: PersistedTableState,
) -> Result<()> {
    let end = offset
        .checked_add(13)
        .ok_or_else(|| DbError::internal("manifest table-state offset overflow"))?;
    if end > payload.len() {
        return Err(DbError::internal(
            "manifest table-state offset exceeded payload length",
        ));
    }
    payload[offset..offset + 4].copy_from_slice(&state.checksum.to_le_bytes());
    payload[offset + 4..offset + 8].copy_from_slice(&state.pointer.head_page_id.to_le_bytes());
    payload[offset + 8..offset + 12].copy_from_slice(&state.pointer.logical_len.to_le_bytes());
    payload[offset + 12] = state.pointer.flags;
    Ok(())
}

pub(crate) fn patch_manifest_table_stats_row_count(
    payload: &mut [u8],
    offset: usize,
    row_count: i64,
) -> Result<()> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| DbError::internal("manifest table_stats row_count offset overflow"))?;
    if end > payload.len() {
        return Err(DbError::internal(
            "manifest table_stats row_count offset exceeded payload length",
        ));
    }
    payload[offset..end].copy_from_slice(&row_count.to_le_bytes());
    Ok(())
}

pub(crate) fn patch_manifest_table_pk_index_root(
    payload: &mut [u8],
    offset: usize,
    pk_index_root: Option<PageId>,
) -> Result<()> {
    let end = offset
        .checked_add(4)
        .ok_or_else(|| DbError::internal("manifest pk_index_root offset overflow"))?;
    if end > payload.len() {
        return Err(DbError::internal(
            "manifest pk_index_root offset exceeded payload length",
        ));
    }
    payload[offset..end].copy_from_slice(&pk_index_root.unwrap_or(0).to_le_bytes());
    Ok(())
}

pub(crate) fn paged_table_target_chunk_bytes(page_size: u32) -> usize {
    (page_size as usize)
        .saturating_mul(PAGED_TABLE_TARGET_CHUNK_PAGES)
        .max(TABLE_PAYLOAD_MAGIC.len() + 4)
}

pub(crate) fn paged_table_checkpoint_compaction_min_bytes(page_size: u32) -> usize {
    paged_table_target_chunk_bytes(page_size).saturating_div(2)
}

/// Minimum chunk size that is worth compressing at write time. Resident
/// appends can produce sub-64 KiB chunks for narrow tables; using the larger
/// checkpoint threshold here left those chunks uncompressed and inflated
/// bulk-loaded storage (DDB-110).
pub(crate) fn paged_table_chunk_compression_min_bytes(page_size: u32) -> usize {
    (page_size as usize).max(4096)
}

#[cfg(test)]
pub(crate) fn apply_paged_row_deletions_to_manifest(
    manifest: &TablePageManifest,
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<TablePageManifest> {
    apply_paged_row_deletions_to_owned_manifest(manifest.clone(), deleted_row_ids)
}

/// Deletes rows from a manifest the caller owns.
///
/// Taking the manifest out of the runtime row-source map (and dropping the
/// decoded-manifest cache entry) before calling this removes the writer's own
/// extra `Arc` clones, so the directory, chunk list, and tombstone sets are
/// mutated in place. Snapshot-isolating clones still happen when concurrent
/// readers share the manifest (DDB-124).
pub(crate) fn apply_paged_row_deletions_to_owned_manifest(
    mut manifest: TablePageManifest,
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<TablePageManifest> {
    if deleted_row_ids.is_empty() {
        return Ok(manifest);
    }

    if try_apply_paged_row_deletions_in_place(&mut manifest, deleted_row_ids)? {
        return Ok(manifest);
    }

    // Fallback: partition deleted row ids by the chunk that owns them, using
    // the manifest entry index. This avoids decoding any base payload row
    // during a pure bulk delete: base rows are immutable, so tombstoning by id
    // is sufficient, and only overlay rows that are updated-then-deleted need
    // to be decoded and dropped.
    let mut deletes_by_chunk: Vec<BTreeSet<i64>> = (0..manifest.chunks.len())
        .map(|_| BTreeSet::new())
        .collect();
    for &row_id in deleted_row_ids {
        let Some(chunk_index) = manifest.chunk_index_for_row_id(row_id) else {
            // Row id is not present in the manifest (already gone or never
            // existed). Skip it; callers already validated existence.
            continue;
        };
        if let Some(set) = deletes_by_chunk.get_mut(chunk_index) {
            set.insert(row_id);
        }
    }

    let mut new_chunks = Vec::with_capacity(manifest.chunks.len());
    let mut changed_chunk_indexes = BTreeSet::new();
    for (chunk_index, chunk) in manifest.chunks.iter().enumerate() {
        let Some(chunk_deletes) = deletes_by_chunk.get(chunk_index) else {
            new_chunks.push(chunk.clone());
            continue;
        };
        if chunk_deletes.is_empty() && chunk.overlay_payload.is_none() {
            new_chunks.push(chunk.clone());
            continue;
        }

        let mut new_tombstones: BTreeSet<i64> = chunk.tombstoned_row_ids.iter().copied().collect();
        let mut chunk_changed = false;
        let mut overlay_rows: BTreeMap<i64, StoredRow> = BTreeMap::new();

        // Drop overlay rows that are being deleted; keep the rest verbatim.
        if let Some(overlay_payload) = &chunk.overlay_payload {
            let previous_overlay_rows = decode_table_payload_rows(overlay_payload.as_slice())?;
            for previous_row in previous_overlay_rows {
                if chunk_deletes.contains(&previous_row.row_id) {
                    chunk_changed = true;
                } else {
                    overlay_rows.insert(previous_row.row_id, previous_row);
                }
            }
        }

        // Tombstone every deleted id that lives in this chunk's base payload.
        for &id in chunk_deletes {
            if new_tombstones.insert(id) {
                chunk_changed = true;
            }
        }

        if !chunk_changed {
            new_chunks.push(chunk.clone());
            continue;
        }

        let overlay_payload = if overlay_rows.is_empty() {
            None
        } else {
            let rows: Vec<StoredRow> = overlay_rows.into_values().collect();
            Some(Arc::new(encode_table_payload(&TableData::from_rows(rows))?))
        };

        new_chunks.push(TablePageManifestChunk {
            pointer: chunk.pointer,
            checksum: chunk.checksum,
            row_count: chunk.row_count,
            payload: Arc::clone(&chunk.payload),
            tombstoned_row_ids: Arc::new(new_tombstones),
            overlay_pointer: None,
            overlay_checksum: None,
            overlay_payload,
        });
        changed_chunk_indexes.insert(chunk_index);
    }

    rebuild_table_page_manifest_after_sparse_chunk_changes(
        &manifest,
        new_chunks,
        &changed_chunk_indexes,
    )
}

pub(crate) fn apply_paged_row_id_slice_deletions_to_owned_manifest(
    mut manifest: TablePageManifest,
    deleted_row_ids: &[i64],
) -> Result<TablePageManifest> {
    if deleted_row_ids.is_empty() {
        return Ok(manifest);
    }
    if deleted_row_ids.len() <= SMALL_PAGED_DELETE_INPLACE_LIMIT
        && manifest.rows.is_sparse()
        && try_apply_paged_row_deletions_in_place_from_iter(
            &mut manifest,
            deleted_row_ids.len(),
            deleted_row_ids.iter().copied(),
        )?
    {
        return Ok(manifest);
    }
    let deleted_set = deleted_row_ids.iter().copied().collect::<BTreeSet<_>>();
    apply_paged_row_deletions_to_owned_manifest(manifest, &deleted_set)
}

fn try_apply_paged_row_deletions_in_place(
    manifest: &mut TablePageManifest,
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<bool> {
    try_apply_paged_row_deletions_in_place_from_iter(
        manifest,
        deleted_row_ids.len(),
        deleted_row_ids.iter().copied(),
    )
}

fn try_apply_paged_row_deletions_in_place_from_iter(
    manifest: &mut TablePageManifest,
    count_hint: usize,
    deleted_row_ids: impl Iterator<Item = i64>,
) -> Result<bool> {
    let mut planned_deletions = Vec::new();
    try_reserve_paged_directory(&mut planned_deletions, count_hint, "paged row deletions")?;
    for row_id in deleted_row_ids {
        let Some((entry_index, entry)) = manifest.rows.entry_for_row_id(row_id)? else {
            continue;
        };
        let chunk_index = usize::try_from(entry.chunk_index).map_err(|_| {
            DbError::corruption("paged table chunk index exceeded chunk list length")
        })?;
        planned_deletions.push((entry_index, chunk_index, entry.is_overlay, row_id));
    }

    if planned_deletions.is_empty() {
        return Ok(false);
    }

    planned_deletions.sort_unstable_by_key(|(entry_index, _, _, _)| *entry_index);
    planned_deletions.dedup_by_key(|(entry_index, _, _, _)| *entry_index);

    if planned_deletions.len() <= SMALL_PAGED_DELETE_INPLACE_LIMIT && manifest.rows.is_sparse() {
        let sparse = Arc::make_mut(&mut manifest.rows).sparse_rows_mut()?;
        for &(_, _, _, row_id) in &planned_deletions {
            sparse.remove_entry(row_id);
        }
    } else {
        let mut remaining_deletions = planned_deletions.iter().peekable();
        let rebuilt_len = manifest.rows.len().saturating_sub(planned_deletions.len());
        let mut rebuilt_rows = Vec::new();
        try_reserve_paged_directory(&mut rebuilt_rows, rebuilt_len, "sparse paged row entries")?;
        for (entry_index, entry) in manifest.rows.iter().enumerate() {
            let entry = entry?;
            if remaining_deletions
                .peek()
                .is_some_and(|(delete_entry_index, _, _, _)| *delete_entry_index == entry_index)
            {
                remaining_deletions.next();
                continue;
            }
            rebuilt_rows.push(entry);
        }
        manifest.rows = Arc::new(TablePageDirectory::Sparse(SparsePagedRows::from_sorted(
            rebuilt_rows,
        )));
    }

    let chunks = Arc::make_mut(&mut manifest.chunks);
    let tombstoned_row_ids = Arc::make_mut(&mut manifest.tombstoned_row_ids);
    let mut overlay_deletions_by_chunk: BTreeMap<usize, BTreeSet<i64>> = BTreeMap::new();

    for &(_, chunk_index, is_overlay, row_id) in &planned_deletions {
        let chunk = chunks.get_mut(chunk_index).ok_or_else(|| {
            DbError::corruption("paged table chunk index exceeded chunk list length")
        })?;
        chunk.row_count = chunk
            .row_count
            .checked_sub(1)
            .ok_or_else(|| DbError::corruption("paged table chunk row count underflow"))?;
        // Keep `row_id` in tombstones even when deleting an overlay row: its
        // prior base version lives in `chunk.payload`, so `base_physical -
        // tombstoned.len() + overlay_physical` remains exact.
        Arc::make_mut(&mut chunk.tombstoned_row_ids).insert(row_id);
        tombstoned_row_ids.insert(row_id);
        if is_overlay || chunk.overlay_payload.is_some() {
            overlay_deletions_by_chunk
                .entry(chunk_index)
                .or_default()
                .insert(row_id);
        }
    }

    if !overlay_deletions_by_chunk.is_empty() {
        let sparse = Arc::make_mut(&mut manifest.rows).sparse_rows_mut()?;
        for (chunk_index, skip_row_ids) in overlay_deletions_by_chunk {
            let chunk = chunks.get_mut(chunk_index).ok_or_else(|| {
                DbError::corruption("paged table chunk index exceeded chunk list length")
            })?;
            let Some(existing_overlay) = chunk.overlay_payload.as_deref() else {
                continue;
            };
            let rewritten =
                rewrite_overlay_payload_raw(existing_overlay.as_slice(), &skip_row_ids, None)?;
            chunk.overlay_payload = rewritten.payload.map(Arc::new);
            chunk.overlay_pointer = None;
            chunk.overlay_checksum = None;
            let chunk_index_u32 = u32::try_from(chunk_index)
                .map_err(|_| DbError::constraint("table chunk index exceeds u32"))?;
            for (updated_row_id, locator) in rewritten.locators {
                sparse.update_entry(TablePageEntry {
                    row_id: updated_row_id,
                    chunk_index: chunk_index_u32,
                    is_overlay: true,
                    locator,
                });
            }
        }
    }

    Ok(true)
}

pub(crate) fn apply_paged_row_changes_to_manifest(
    manifest: &TablePageManifest,
    row_changes: &BTreeMap<i64, Option<Vec<Value>>>,
) -> Result<TablePageManifest> {
    if row_changes.is_empty() {
        return Ok(manifest.clone());
    }
    let mut updated_manifest = manifest.clone();
    if try_apply_paged_row_changes_update_only_in_place(&mut updated_manifest, row_changes)? {
        return Ok(updated_manifest);
    }

    let mut changes_by_chunk: Vec<BTreeMap<i64, &Option<Vec<Value>>>> = (0..manifest.chunks.len())
        .map(|_| BTreeMap::new())
        .collect();
    for (row_id, change) in row_changes {
        let Some(chunk_index) = manifest.chunk_index_for_row_id(*row_id) else {
            continue;
        };
        if let Some(chunk_changes) = changes_by_chunk.get_mut(chunk_index) {
            chunk_changes.insert(*row_id, change);
        }
    }

    let mut new_chunks = Vec::with_capacity(manifest.chunks.len());
    let mut changed_chunk_indexes = BTreeSet::new();
    for (chunk_index, chunk) in manifest.chunks.iter().enumerate() {
        let Some(chunk_changes) = changes_by_chunk.get(chunk_index) else {
            new_chunks.push(chunk.clone());
            continue;
        };
        if chunk_changes.is_empty() {
            new_chunks.push(chunk.clone());
            continue;
        }

        let mut new_tombstones: BTreeSet<i64> = chunk.tombstoned_row_ids.iter().copied().collect();
        // Use BTreeMap so each row_id appears at most once in the overlay.
        let mut overlay_rows: BTreeMap<i64, StoredRow> = BTreeMap::new();
        let mut reactivated_base_rows = BTreeSet::new();
        let mut chunk_changed = false;

        // Scan the base payload: tombstone touched rows and queue their
        // replacements in the overlay map.
        let previous_rows = decode_table_payload_rows(chunk.payload.as_slice())?;
        for previous_row in previous_rows {
            match chunk_changes.get(&previous_row.row_id).copied() {
                Some(Some(next_values)) => {
                    chunk_changed = true;
                    if chunk.tombstoned_row_ids.contains(&previous_row.row_id)
                        && previous_row.values == *next_values
                    {
                        new_tombstones.remove(&previous_row.row_id);
                        reactivated_base_rows.insert(previous_row.row_id);
                        overlay_rows.remove(&previous_row.row_id);
                    } else {
                        new_tombstones.insert(previous_row.row_id);
                        overlay_rows.insert(
                            previous_row.row_id,
                            StoredRow {
                                row_id: previous_row.row_id,
                                values: next_values.clone(),
                            },
                        );
                    }
                }
                Some(None) => {
                    chunk_changed = true;
                    new_tombstones.insert(previous_row.row_id);
                }
                None => {}
            }
        }

        // Scan any existing overlay: replace rows that are re-updated,
        // keep untouched rows, drop rows that are deleted.
        if let Some(overlay_payload) = &chunk.overlay_payload {
            let previous_overlay_rows = decode_table_payload_rows(overlay_payload.as_slice())?;
            for previous_row in previous_overlay_rows {
                match chunk_changes.get(&previous_row.row_id).copied() {
                    Some(Some(next_values)) => {
                        chunk_changed = true;
                        if reactivated_base_rows.contains(&previous_row.row_id) {
                            overlay_rows.remove(&previous_row.row_id);
                        } else {
                            overlay_rows.insert(
                                previous_row.row_id,
                                StoredRow {
                                    row_id: previous_row.row_id,
                                    values: next_values.clone(),
                                },
                            );
                        }
                    }
                    Some(None) => {
                        chunk_changed = true;
                        overlay_rows.remove(&previous_row.row_id);
                    }
                    None => {
                        overlay_rows
                            .entry(previous_row.row_id)
                            .or_insert(previous_row);
                    }
                }
            }
        }

        if !chunk_changed {
            new_chunks.push(chunk.clone());
            continue;
        }

        let overlay_payload = if overlay_rows.is_empty() {
            None
        } else {
            let rows: Vec<StoredRow> = overlay_rows.into_values().collect();
            Some(Arc::new(encode_table_payload(&TableData::from_rows(rows))?))
        };

        new_chunks.push(TablePageManifestChunk {
            pointer: chunk.pointer,
            checksum: chunk.checksum,
            row_count: chunk.row_count,
            payload: Arc::clone(&chunk.payload),
            tombstoned_row_ids: Arc::new(new_tombstones),
            overlay_pointer: None,
            overlay_checksum: None,
            overlay_payload,
        });
        changed_chunk_indexes.insert(chunk_index);
    }

    rebuild_table_page_manifest_after_sparse_chunk_changes(
        manifest,
        new_chunks,
        &changed_chunk_indexes,
    )
}

pub(crate) fn rebuild_table_page_manifest_after_sparse_chunk_changes(
    manifest: &TablePageManifest,
    mut new_chunks: Vec<TablePageManifestChunk>,
    changed_chunk_indexes: &BTreeSet<usize>,
) -> Result<TablePageManifest> {
    if changed_chunk_indexes.is_empty() {
        return Ok(manifest.clone());
    }

    let tombstoned_row_ids = new_chunks
        .iter()
        .flat_map(|chunk| chunk.tombstoned_row_ids.iter().copied())
        .collect::<BTreeSet<_>>();
    let mut rows = Vec::new();
    try_reserve_paged_directory(&mut rows, manifest.rows.len(), "sparse paged row entries")?;
    for entry in manifest.rows.iter() {
        let entry = entry?;
        if !changed_chunk_indexes.contains(&(entry.chunk_index as usize)) {
            rows.push(entry);
        }
    }
    for chunk_index in changed_chunk_indexes {
        let Some(chunk) = new_chunks.get(*chunk_index) else {
            return Err(DbError::corruption(
                "paged table changed chunk index exceeded chunk list length",
            ));
        };
        let chunk_rows = table_page_entries_for_chunk(*chunk_index, chunk)?;
        if let Some(chunk) = new_chunks.get_mut(*chunk_index) {
            chunk.row_count = chunk_rows.len();
        }
        rows.extend(chunk_rows);
    }
    rows.sort_by_key(|entry| entry.row_id);
    #[cfg(debug_assertions)]
    {
        for window in rows.windows(2) {
            assert_ne!(
                window[0].row_id, window[1].row_id,
                "duplicate row_id in TablePageManifest rows"
            );
        }
    }

    Ok(TablePageManifest {
        chunks: Arc::new(new_chunks),
        rows: Arc::new(TablePageDirectory::Sparse(SparsePagedRows::from_sorted(
            rows,
        ))),
        tombstoned_row_ids: Arc::new(tombstoned_row_ids),
    })
}

/// Bounded cache of decoded paged-table manifests.
///
/// A paged table's manifest lists one descriptor per row chunk. Large tables
/// produce thousands of chunks, so decoding the manifest (including inflating
/// its compressed overflow payload and validating its checksum) dominated warm
/// point-lookup latency: every probe re-decoded the same immutable manifest
/// (DDB-112).
///
/// The cache is keyed by the immutable manifest identity — overflow pointer
/// plus the CRC32C checksum stored in [`PersistedTableState`]. A write rewrites
/// the manifest, producing a different checksum (and usually a different
/// pointer), so stale entries are never returned for a mutated table. Entries
/// are bounded by both count and estimated bytes.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct PagedManifestCacheKey {
    head_page_id: u32,
    logical_len: u32,
    flags: u8,
    checksum: u32,
}

#[derive(Debug)]
struct CachedPagedManifest {
    manifest: Arc<PersistedPagedTableManifest>,
    bytes: usize,
    last_used: u64,
}

#[derive(Debug, Default)]
struct PagedManifestCache {
    entries: HashMap<PagedManifestCacheKey, CachedPagedManifest>,
    clock: u64,
    bytes: usize,
}

const PAGED_MANIFEST_CACHE_MAX_ENTRIES: usize = 64;
const PAGED_MANIFEST_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

static PAGED_MANIFEST_CACHE: OnceLock<Mutex<PagedManifestCache>> = OnceLock::new();

fn paged_manifest_cache_key(state: PersistedTableState) -> PagedManifestCacheKey {
    PagedManifestCacheKey {
        head_page_id: state.pointer.head_page_id,
        logical_len: state.pointer.logical_len,
        flags: state.pointer.flags,
        checksum: state.checksum,
    }
}

fn estimated_paged_manifest_bytes(manifest: &PersistedPagedTableManifest) -> usize {
    let per_chunk = std::mem::size_of::<PersistedTableChunkState>();
    manifest.chunks.iter().fold(
        64usize.saturating_add(per_chunk.saturating_mul(manifest.chunks.len())),
        |total, chunk| {
            total.saturating_add(
                chunk
                    .tombstoned_row_ids
                    .len()
                    .saturating_mul(std::mem::size_of::<i64>()),
            )
        },
    )
}

fn cached_paged_manifest(key: PagedManifestCacheKey) -> Option<Arc<PersistedPagedTableManifest>> {
    let mut cache = PAGED_MANIFEST_CACHE
        .get_or_init(|| Mutex::new(PagedManifestCache::default()))
        .lock()
        .ok()?;
    let manifest = Arc::clone(&cache.entries.get(&key)?.manifest);
    cache.clock = cache.clock.wrapping_add(1);
    let clock = cache.clock;
    if let Some(entry) = cache.entries.get_mut(&key) {
        entry.last_used = clock;
    }
    Some(manifest)
}

fn cache_paged_manifest(key: PagedManifestCacheKey, manifest: Arc<PersistedPagedTableManifest>) {
    let bytes = estimated_paged_manifest_bytes(&manifest);
    if bytes > PAGED_MANIFEST_CACHE_MAX_BYTES {
        return;
    }
    let Ok(mut cache) = PAGED_MANIFEST_CACHE
        .get_or_init(|| Mutex::new(PagedManifestCache::default()))
        .lock()
    else {
        return;
    };
    if let Some(previous) = cache.entries.remove(&key) {
        cache.bytes = cache.bytes.saturating_sub(previous.bytes);
    }
    cache.bytes = cache.bytes.saturating_add(bytes);
    cache.clock = cache.clock.wrapping_add(1);
    let last_used = cache.clock;
    cache.entries.insert(
        key,
        CachedPagedManifest {
            manifest,
            bytes,
            last_used,
        },
    );
    while cache.entries.len() > PAGED_MANIFEST_CACHE_MAX_ENTRIES
        || cache.bytes > PAGED_MANIFEST_CACHE_MAX_BYTES
    {
        let Some(oldest) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| *key)
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&oldest) {
            cache.bytes = cache.bytes.saturating_sub(removed.bytes);
        }
    }
}

/// Return the decoded paged-table manifest for `state`, reusing a bounded
/// process-wide cache when the immutable manifest identity is unchanged.
///
/// The caller must have checked that `state.pointer` is a paged-table
/// manifest. Missing payloads are validated exactly like the uncached path:
/// the overflow payload is read once, its CRC32C must match `state.checksum`,
/// and every chunk descriptor is decoded from that verified payload.
pub(crate) fn read_cached_paged_table_manifest<S: PageStore>(
    store: &S,
    state: PersistedTableState,
) -> Result<Arc<PersistedPagedTableManifest>> {
    let key = paged_manifest_cache_key(state);
    if let Some(manifest) = cached_paged_manifest(key) {
        return Ok(manifest);
    }
    let manifest_payload = read_overflow(store, state.pointer)?;
    if crc32c_parts(&[manifest_payload.as_slice()]) != state.checksum {
        return Err(DbError::corruption(
            "paged table manifest checksum mismatch",
        ));
    }
    let manifest = Arc::new(decode_paged_table_manifest_payload(&manifest_payload)?);
    cache_paged_manifest(key, Arc::clone(&manifest));
    Ok(manifest)
}

/// Test-only hook reporting `(entry_count, accounted_bytes)` for the bounded
/// manifest cache.
#[cfg(test)]
pub(crate) fn paged_manifest_cache_stats() -> (usize, usize) {
    PAGED_MANIFEST_CACHE
        .get()
        .and_then(|cache| {
            cache
                .lock()
                .ok()
                .map(|cache| (cache.entries.len(), cache.bytes))
        })
        .unwrap_or((0, 0))
}

/// Test-only hook that clears the manifest cache between unit tests that reuse
/// page identifiers in independent in-memory stores.
#[cfg(test)]
pub(crate) fn clear_paged_manifest_cache() {
    if let Some(cache) = PAGED_MANIFEST_CACHE.get()
        && let Ok(mut cache) = cache.lock()
    {
        *cache = PagedManifestCache::default();
    }
}

pub(crate) fn read_table_page_manifest_from_state<S: PageStore>(
    store: &S,
    state: PersistedTableState,
) -> Result<TablePageManifest> {
    if state.pointer.head_page_id == 0 || state.pointer.logical_len == 0 {
        return TablePageManifest::from_chunks(Vec::new());
    }
    if state.pointer.is_table_paged_manifest() {
        return TablePageManifest::from_chunks(read_paged_table_chunk_payloads(store, state)?);
    }
    let payload = Arc::new(read_overflow(store, state.pointer)?);
    if crc32c_parts(&[payload.as_slice()]) != state.checksum {
        return Err(DbError::corruption("table payload checksum mismatch"));
    }
    TablePageManifest::from_payload(payload)
}

/// Visit rows in `[start_row_id, end_exclusive)` by jumping straight to the
/// paged chunk that holds the start row id, without materializing the table
/// or a row locator cache.
///
/// The fast path is only valid when row ids are dense and ascending across
/// chunks (`INTEGER PRIMARY KEY` append shape). Every visited chunk is
/// verified against the expected row id, and tombstones/overlays or gaps make
/// the function return `Ok(false)` so the caller can fall back to a full scan
/// instead of returning a wrong keyset page.
pub(crate) fn visit_dense_paged_manifest_rows_in_rowid_range<S, F>(
    store: &S,
    state: PersistedTableState,
    start_row_id: i64,
    end_exclusive: i64,
    mut visit: F,
) -> Result<bool>
where
    S: PageStore,
    F: FnMut(i64, &[Value]) -> Result<bool>,
{
    if start_row_id >= end_exclusive {
        return Ok(true);
    }
    // Row ids start at 1; a lower bound at or below zero (for example the
    // first keyset page's `id > -1`) still starts at the first row.
    let start_row_id = start_row_id.max(1);
    if start_row_id >= end_exclusive {
        return Ok(true);
    }
    if !state.pointer.is_table_paged_manifest()
        || state.pointer.head_page_id == 0
        || state.pointer.logical_len == 0
    {
        return Ok(false);
    }
    let manifest = read_cached_paged_table_manifest(store, state)?;
    if manifest.chunks.is_empty() {
        return Ok(state.row_count == 0);
    }
    let target_position = usize::try_from(start_row_id - 1)
        .map_err(|_| DbError::internal("row id position exceeds usize"))?;
    let mut visible_before = 0usize;
    let mut start_chunk = None;
    for (index, chunk) in manifest.chunks.iter().enumerate() {
        let visible = chunk
            .row_count
            .saturating_sub(chunk.tombstoned_row_ids.len());
        let end = visible_before.saturating_add(visible);
        if target_position < end {
            start_chunk = Some(index);
            break;
        }
        visible_before = end;
    }
    let Some(start_chunk) = start_chunk else {
        return Ok(true);
    };
    let mut expected_row_id = i64::try_from(visible_before)
        .ok()
        .and_then(|position| position.checked_add(1))
        .ok_or_else(|| DbError::internal("row id position exceeds i64"))?;
    for chunk in &manifest.chunks[start_chunk..] {
        if !chunk.tombstoned_row_ids.is_empty() || chunk.overlay_pointer.is_some() {
            return Ok(false);
        }
        let payload = read_overflow(store, chunk.pointer)?;
        for row in decode_table_payload_rows(&payload)? {
            if row.row_id != expected_row_id {
                return Ok(false);
            }
            expected_row_id = expected_row_id.saturating_add(1);
            if row.row_id < start_row_id {
                continue;
            }
            if row.row_id >= end_exclusive {
                return Ok(true);
            }
            if visit(row.row_id, &row.values)? {
                return Ok(true);
            }
        }
    }
    Ok(true)
}

pub(crate) fn table_page_manifest_chunk_is_plain(chunk: &TablePageManifestChunk) -> bool {
    chunk.tombstoned_row_ids.is_empty()
        && chunk.overlay_pointer.is_none()
        && chunk.overlay_checksum.is_none()
        && chunk.overlay_payload.is_none()
}

pub(crate) fn table_page_manifest_chunk_visible_row_count(
    chunk: &TablePageManifestChunk,
) -> Result<usize> {
    let base_physical = read_table_payload_row_count_from_bytes(&chunk.payload)?;
    let overlay_physical = chunk
        .overlay_payload
        .as_deref()
        .filter(|payload| !payload.is_empty())
        .map(|payload| read_table_payload_row_count_from_bytes(payload.as_slice()))
        .transpose()?
        .unwrap_or(0);
    Ok(base_physical
        .saturating_sub(chunk.tombstoned_row_ids.len())
        .saturating_add(overlay_physical))
}

/// Returns true when a manifest chunk carries no persisted row data at all.
///
/// Checkpoint compaction must never persist such chunks: an empty payload is
/// not a decodable chunk payload, and older checkpoints that left them behind
/// made the next INSERT fail with `truncated catalog state`.
pub(crate) fn table_page_manifest_chunk_is_empty_entry(chunk: &TablePageManifestChunk) -> bool {
    chunk.row_count == 0
        && chunk.payload.is_empty()
        && chunk
            .overlay_payload
            .as_deref()
            .is_none_or(|payload| payload.is_empty())
        && chunk.tombstoned_row_ids.is_empty()
        && chunk.pointer.head_page_id == 0
        && chunk
            .overlay_pointer
            .is_none_or(|pointer| pointer.head_page_id == 0)
}

/// Same as [`table_page_manifest_chunk_is_empty_entry`] for a chunk entry that
/// has already been read from a persisted manifest.
pub(crate) fn persisted_table_chunk_is_empty_entry(chunk: &PersistedTableChunkState) -> bool {
    chunk.row_count == 0
        && chunk.tombstoned_row_ids.is_empty()
        && chunk.pointer.head_page_id == 0
        && chunk
            .overlay_pointer
            .is_none_or(|pointer| pointer.head_page_id == 0)
}

pub(crate) fn table_page_manifest_with_persisted_chunks(
    current: &TablePageManifest,
    persisted_chunks: &[TablePageManifestChunk],
) -> TablePageManifest {
    let rows = match current.rows.as_ref() {
        // Dense directories have no pending overlay state to flush. Keep the
        // Arc so its amortized spare capacity survives the commit instead of
        // cloning a million-entry locator vector into an exact-capacity copy.
        TablePageDirectory::Dense(_) => Arc::clone(&current.rows),
        TablePageDirectory::Sparse(_) => {
            let mut rows = Arc::clone(&current.rows);
            Arc::make_mut(&mut rows).flush_pending_rows();
            rows
        }
    };
    TablePageManifest {
        chunks: Arc::new(persisted_chunks.to_vec()),
        rows,
        tombstoned_row_ids: Arc::clone(&current.tombstoned_row_ids),
    }
}

pub(crate) fn try_append_only_paged_table_from_manifest<S: PageStore>(
    store: &mut S,
    previous_state: PersistedTableState,
    manifest: &TablePageManifest,
) -> Result<Option<(PersistedTableState, Vec<TablePageManifestChunk>)>> {
    if previous_state.pointer.head_page_id == 0 || !previous_state.pointer.is_table_paged_manifest()
    {
        return Ok(None);
    }
    if manifest.chunks.is_empty() {
        return Ok(None);
    }

    let manifest_payload = read_overflow(store, previous_state.pointer)?;
    if crc32c_parts(&[manifest_payload.as_slice()]) != previous_state.checksum {
        return Err(DbError::corruption(
            "paged table manifest checksum mismatch",
        ));
    }
    let previous_manifest = decode_paged_table_manifest_payload(&manifest_payload)?;
    if previous_manifest.chunks.is_empty()
        || manifest.chunks.len() < previous_manifest.chunks.len()
        || previous_manifest
            .chunks
            .iter()
            .any(persisted_table_chunk_is_empty_entry)
    {
        return Ok(None);
    }

    let previous_tail_index = previous_manifest.chunks.len() - 1;
    let mut first_changed_index = None;
    let mut current_checksums = Vec::with_capacity(manifest.chunks.len());
    let mut current_unchanged = Vec::with_capacity(manifest.chunks.len());
    for (index, current_chunk) in manifest.chunks.iter().enumerate() {
        let Some(previous_chunk) = previous_manifest.chunks.get(index) else {
            current_checksums.push(crc32c_parts(&[current_chunk.payload.as_slice()]));
            current_unchanged.push(false);
            continue;
        };
        let tombstones_unchanged = previous_chunk.tombstoned_row_ids.len()
            == current_chunk.tombstoned_row_ids.len()
            && previous_chunk
                .tombstoned_row_ids
                .iter()
                .copied()
                .eq(current_chunk.tombstoned_row_ids.iter().copied());
        let overlay_unchanged = previous_chunk.overlay_pointer == current_chunk.overlay_pointer
            && previous_chunk.overlay_checksum == current_chunk.overlay_checksum;
        let base_unchanged = previous_chunk.pointer == current_chunk.pointer
            && previous_chunk.checksum == current_chunk.checksum;
        let unchanged = base_unchanged
            && previous_chunk.row_count == current_chunk.row_count
            && tombstones_unchanged
            && overlay_unchanged;
        let checksum = if base_unchanged {
            previous_chunk.checksum
        } else {
            crc32c_parts(&[current_chunk.payload.as_slice()])
        };
        current_checksums.push(checksum);
        current_unchanged.push(unchanged);
        if unchanged {
            continue;
        }
        // Changed rows may live in the previous tail chunk or in newly added
        // tail chunks. A change in an older chunk still falls back to the full
        // rewrite path.
        if index != previous_tail_index {
            return Ok(None);
        }
        first_changed_index = Some(index);
    }

    if first_changed_index.is_none() && manifest.chunks.len() == previous_manifest.chunks.len() {
        return Ok(None);
    }

    let mut new_chunks = Vec::with_capacity(manifest.chunks.len());
    let mut persisted_chunks = Vec::with_capacity(manifest.chunks.len());

    for (index, current_chunk) in manifest.chunks.iter().enumerate() {
        let previous_chunk = previous_manifest.chunks.get(index);
        if current_unchanged[index]
            && let Some(previous_chunk) = previous_chunk
        {
            new_chunks.push(previous_chunk.clone());
            persisted_chunks.push(TablePageManifestChunk {
                pointer: previous_chunk.pointer,
                checksum: previous_chunk.checksum,
                row_count: previous_chunk.row_count,
                payload: Arc::clone(&current_chunk.payload),
                tombstoned_row_ids: Arc::clone(&current_chunk.tombstoned_row_ids),
                overlay_pointer: previous_chunk.overlay_pointer,
                overlay_checksum: previous_chunk.overlay_checksum,
                overlay_payload: current_chunk.overlay_payload.clone(),
            });
            continue;
        }

        let base_unchanged = previous_chunk.is_some_and(|previous_chunk| {
            previous_chunk.pointer == current_chunk.pointer
                && previous_chunk.checksum == current_chunk.checksum
        });
        let (pointer, base_checksum) = if base_unchanged {
            let previous_chunk = previous_chunk.expect("base_unchanged requires a previous chunk");
            (previous_chunk.pointer, previous_chunk.checksum)
        } else {
            let checksum = current_checksums[index];
            let pointer = if let Some(previous_chunk) = previous_chunk {
                rewrite_overflow(
                    store,
                    previous_chunk.pointer,
                    current_chunk.payload.as_slice(),
                    CompressionMode::Never,
                )?
            } else {
                write_overflow(
                    store,
                    current_chunk.payload.as_slice(),
                    CompressionMode::Never,
                )?
            };
            (pointer, checksum)
        };

        let (overlay_pointer, overlay_checksum) =
            if let Some(overlay_payload) = current_chunk.overlay_payload.as_ref() {
                let pointer = if let Some(previous_overlay) =
                    previous_chunk.and_then(|previous_chunk| previous_chunk.overlay_pointer)
                {
                    rewrite_overflow(
                        store,
                        previous_overlay,
                        overlay_payload.as_slice(),
                        CompressionMode::Never,
                    )?
                } else {
                    write_overflow(store, overlay_payload.as_slice(), CompressionMode::Never)?
                };
                (
                    Some(pointer),
                    Some(crc32c_parts(&[overlay_payload.as_slice()])),
                )
            } else {
                if let Some(previous_overlay) =
                    previous_chunk.and_then(|previous_chunk| previous_chunk.overlay_pointer)
                {
                    let _ = rewrite_overflow(store, previous_overlay, &[], CompressionMode::Never)?;
                }
                (None, None)
            };

        let tombstoned_row_ids = current_chunk.tombstoned_row_ids.iter().copied().collect();
        new_chunks.push(PersistedTableChunkState {
            pointer,
            checksum: base_checksum,
            row_count: current_chunk.row_count,
            tombstoned_row_ids,
            overlay_pointer,
            overlay_checksum,
        });
        persisted_chunks.push(TablePageManifestChunk {
            pointer,
            checksum: base_checksum,
            row_count: current_chunk.row_count,
            payload: Arc::clone(&current_chunk.payload),
            tombstoned_row_ids: Arc::clone(&current_chunk.tombstoned_row_ids),
            overlay_pointer,
            overlay_checksum,
            overlay_payload: current_chunk.overlay_payload.clone(),
        });
    }

    let updated_manifest_payload =
        encode_paged_table_manifest_payload(&PersistedPagedTableManifest { chunks: new_chunks })?;
    let checksum = crc32c_parts(&[updated_manifest_payload.as_slice()]);
    let pointer = rewrite_overflow(
        store,
        previous_state.pointer.with_table_paged_manifest(false),
        &updated_manifest_payload,
        CompressionMode::Never,
    )?
    .with_table_paged_manifest(true);
    let tail = read_uncompressed_overflow_tail(store, pointer)?.unwrap_or_default();

    Ok(Some((
        PersistedTableState {
            pointer,
            checksum,
            row_count: manifest.row_count(),
            tail,
            pk_index_root: previous_state.pk_index_root,
        },
        persisted_chunks,
    )))
}

pub(crate) fn paged_table_state_needs_checkpoint_compaction<S: PageStore>(
    store: &S,
    state: PersistedTableState,
) -> Result<bool> {
    if state.pointer.head_page_id == 0 || !state.pointer.is_table_paged_manifest() {
        return Ok(false);
    }

    let manifest_payload = read_overflow(store, state.pointer)?;
    if crc32c_parts(&[manifest_payload.as_slice()]) != state.checksum {
        return Err(DbError::corruption(
            "paged table manifest checksum mismatch",
        ));
    }
    let manifest = decode_paged_table_manifest_payload(&manifest_payload)?;
    let chunk_compaction_min_bytes = paged_table_checkpoint_compaction_min_bytes(store.page_size());
    for chunk in &manifest.chunks {
        if !chunk.tombstoned_row_ids.is_empty() || chunk.overlay_pointer.is_some() {
            return Ok(true);
        }
        if chunk.pointer.head_page_id != 0
            && !chunk.pointer.is_compressed()
            && usize::try_from(chunk.pointer.logical_len)
                .ok()
                .is_some_and(|len| len >= chunk_compaction_min_bytes)
        {
            return Ok(true);
        }
    }

    Ok(!state.pointer.is_compressed()
        && usize::try_from(state.pointer.logical_len)
            .ok()
            .is_some_and(|len| len >= AUTO_MIN_PAYLOAD_BYTES))
}

pub(crate) fn rewrite_paged_table_from_resident<S: PageStore>(
    store: &mut S,
    previous_state: PersistedTableState,
    data: &TableData,
    page_size: u32,
) -> Result<PersistedTableState> {
    if previous_state.pointer.head_page_id == 0 || !previous_state.pointer.is_table_paged_manifest()
    {
        let encoded_chunks = encode_paged_table_chunks(data, page_size)?;
        return persist_paged_table(
            store,
            previous_state,
            &encoded_chunks,
            data.rows.len(),
            false,
        );
    }

    let manifest_payload = read_overflow(store, previous_state.pointer)?;
    if crc32c_parts(&[manifest_payload.as_slice()]) != previous_state.checksum {
        return Err(DbError::corruption(
            "paged table manifest checksum mismatch",
        ));
    }
    let manifest = decode_paged_table_manifest_payload(&manifest_payload)?;
    let mut current_rows_by_id = Int64Map::default();
    for row in data.visible_rows() {
        current_rows_by_id.insert(row.row_id, row);
    }

    let mut seen_old_row_ids = std::collections::BTreeSet::new();
    let mut new_chunks = Vec::with_capacity(manifest.chunks.len());
    let mut replaced_chunk_pointers = Vec::new();
    let mut changed = false;

    for chunk in manifest.chunks {
        if persisted_table_chunk_is_empty_entry(&chunk) {
            changed = true;
            continue;
        }
        let payload = read_overflow(store, chunk.pointer)?;
        if crc32c_parts(&[payload.as_slice()]) != chunk.checksum {
            return Err(DbError::corruption("paged table chunk checksum mismatch"));
        }
        let previous_rows = decode_table_payload_rows(payload.as_slice())?;
        let mut current_chunk_rows = Vec::with_capacity(previous_rows.len());
        let mut chunk_changed = false;

        for previous_row in &previous_rows {
            seen_old_row_ids.insert(previous_row.row_id);
            if let Some(current_row) = current_rows_by_id.get(&previous_row.row_id).copied() {
                if current_row.values != previous_row.values {
                    chunk_changed = true;
                }
                current_chunk_rows.push(current_row.clone());
            } else {
                chunk_changed = true;
            }
        }

        if !chunk_changed {
            new_chunks.push(chunk);
            continue;
        }

        changed = true;
        replaced_chunk_pointers.push(chunk.pointer);
        for encoded_chunk in encode_paged_table_chunks_from_rows(&current_chunk_rows, page_size)? {
            let pointer = write_overflow(store, &encoded_chunk.payload, CompressionMode::Never)?;
            new_chunks.push(PersistedTableChunkState {
                pointer,
                checksum: encoded_chunk.checksum,
                row_count: encoded_chunk.row_count,
                tombstoned_row_ids: Vec::new(),
                overlay_pointer: None,
                overlay_checksum: None,
            });
        }
    }

    let appended_rows = data
        .visible_rows()
        .filter(|row| !seen_old_row_ids.contains(&row.row_id))
        .cloned()
        .collect::<Vec<_>>();
    if !appended_rows.is_empty() {
        changed = true;
        for encoded_chunk in encode_paged_table_chunks_from_rows(&appended_rows, page_size)? {
            let pointer = write_overflow(store, &encoded_chunk.payload, CompressionMode::Never)?;
            new_chunks.push(PersistedTableChunkState {
                pointer,
                checksum: encoded_chunk.checksum,
                row_count: encoded_chunk.row_count,
                tombstoned_row_ids: Vec::new(),
                overlay_pointer: None,
                overlay_checksum: None,
            });
        }
    }

    if !changed {
        return Ok(previous_state);
    }

    if new_chunks.is_empty() {
        free_persisted_table_bytes(store, previous_state)?;
        return Ok(PersistedTableState {
            pointer: OverflowPointer {
                head_page_id: 0,
                logical_len: 0,
                flags: 0,
            },
            checksum: 0,
            row_count: 0,
            tail: OverflowTailInfo::default(),
            pk_index_root: previous_state.pk_index_root,
        });
    }

    let updated_manifest_payload =
        encode_paged_table_manifest_payload(&PersistedPagedTableManifest { chunks: new_chunks })?;
    let checksum = crc32c_parts(&[updated_manifest_payload.as_slice()]);
    let pointer = rewrite_overflow(
        store,
        previous_state.pointer.with_table_paged_manifest(false),
        &updated_manifest_payload,
        CompressionMode::Never,
    )?
    .with_table_paged_manifest(true);
    let tail = read_uncompressed_overflow_tail(store, pointer)?.unwrap_or_default();

    for replaced_pointer in replaced_chunk_pointers {
        if replaced_pointer.head_page_id != 0 {
            free_overflow(store, replaced_pointer.head_page_id)?;
        }
    }

    Ok(PersistedTableState {
        pointer,
        checksum,
        row_count: data.row_count(),
        tail,
        pk_index_root: previous_state.pk_index_root,
    })
}

/// Delete-only variant of [`rewrite_paged_table_from_resident`]. When the
/// transaction only deleted rows (no updates, no appends), the surviving rows
/// are a strict subset of the previous on-disk rows. Chunks that contain no
/// deleted row id are byte-for-byte unchanged and can be reused verbatim
/// without decoding their row values; only chunks that actually hold deleted
/// rows are re-encoded. This avoids decoding every row's values during a bulk
/// delete on a paged table, which previously dominated commit wall time.
pub(crate) fn rewrite_paged_table_from_resident_delete_only<S: PageStore>(
    store: &mut S,
    previous_state: PersistedTableState,
    data: &TableData,
    page_size: u32,
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<PersistedTableState> {
    if previous_state.pointer.head_page_id == 0 || !previous_state.pointer.is_table_paged_manifest()
    {
        let encoded_chunks = encode_paged_table_chunks(data, page_size)?;
        return persist_paged_table(
            store,
            previous_state,
            &encoded_chunks,
            data.rows.len(),
            false,
        );
    }

    let manifest_payload = read_overflow(store, previous_state.pointer)?;
    if crc32c_parts(&[manifest_payload.as_slice()]) != previous_state.checksum {
        return Err(DbError::corruption(
            "paged table manifest checksum mismatch",
        ));
    }
    let manifest = decode_paged_table_manifest_payload(&manifest_payload)?;

    // Index the surviving rows by id so we can re-encode affected chunks from
    // the resident data without re-reading them from disk.
    let mut current_rows_by_id = Int64Map::default();
    for row in data.visible_rows() {
        current_rows_by_id.insert(row.row_id, row);
    }

    let mut new_chunks = Vec::with_capacity(manifest.chunks.len());
    let mut replaced_chunk_pointers = Vec::new();
    let mut changed = false;

    for chunk in manifest.chunks {
        if persisted_table_chunk_is_empty_entry(&chunk) {
            changed = true;
            continue;
        }
        let payload = read_overflow(store, chunk.pointer)?;
        if crc32c_parts(&[payload.as_slice()]) != chunk.checksum {
            return Err(DbError::corruption("paged table chunk checksum mismatch"));
        }
        // Fast path: scan row ids only (skip value decode) to determine whether
        // this chunk contains any deleted row. If not, reuse the chunk as-is.
        let chunk_row_ids = scan_table_payload_row_ids(payload.as_slice())?;
        let chunk_has_deletes = chunk_row_ids.iter().any(|id| deleted_row_ids.contains(id));
        if !chunk_has_deletes {
            new_chunks.push(chunk);
            continue;
        }

        changed = true;
        replaced_chunk_pointers.push(chunk.pointer);
        let previous_rows = decode_table_payload_rows(payload.as_slice())?;
        let mut current_chunk_rows = Vec::with_capacity(previous_rows.len());
        for previous_row in &previous_rows {
            if let Some(current_row) = current_rows_by_id.get(&previous_row.row_id).copied() {
                current_chunk_rows.push(current_row.clone());
            }
        }
        for encoded_chunk in encode_paged_table_chunks_from_rows(&current_chunk_rows, page_size)? {
            let pointer = write_overflow(store, &encoded_chunk.payload, CompressionMode::Never)?;
            new_chunks.push(PersistedTableChunkState {
                pointer,
                checksum: encoded_chunk.checksum,
                row_count: encoded_chunk.row_count,
                tombstoned_row_ids: Vec::new(),
                overlay_pointer: None,
                overlay_checksum: None,
            });
        }
    }

    if !changed {
        return Ok(previous_state);
    }

    if new_chunks.is_empty() {
        free_persisted_table_bytes(store, previous_state)?;
        return Ok(PersistedTableState {
            pointer: OverflowPointer {
                head_page_id: 0,
                logical_len: 0,
                flags: 0,
            },
            checksum: 0,
            row_count: 0,
            tail: OverflowTailInfo::default(),
            pk_index_root: previous_state.pk_index_root,
        });
    }

    let updated_manifest_payload =
        encode_paged_table_manifest_payload(&PersistedPagedTableManifest { chunks: new_chunks })?;
    let checksum = crc32c_parts(&[updated_manifest_payload.as_slice()]);
    let pointer = rewrite_overflow(
        store,
        previous_state.pointer.with_table_paged_manifest(false),
        &updated_manifest_payload,
        CompressionMode::Never,
    )?
    .with_table_paged_manifest(true);
    let tail = read_uncompressed_overflow_tail(store, pointer)?.unwrap_or_default();

    for replaced_pointer in replaced_chunk_pointers {
        if replaced_pointer.head_page_id != 0 {
            free_overflow(store, replaced_pointer.head_page_id)?;
        }
    }

    Ok(PersistedTableState {
        pointer,
        checksum,
        row_count: data.row_count(),
        tail,
        pk_index_root: previous_state.pk_index_root,
    })
}

pub(crate) fn rewrite_paged_table_from_manifest<S: PageStore>(
    store: &mut S,
    previous_state: PersistedTableState,
    manifest: &TablePageManifest,
) -> Result<(PersistedTableState, Vec<TablePageManifestChunk>)> {
    if manifest.chunks.is_empty() {
        if previous_state.pointer.head_page_id != 0 {
            free_persisted_table_bytes(store, previous_state)?;
        }
        return Ok((
            PersistedTableState {
                pointer: OverflowPointer {
                    head_page_id: 0,
                    logical_len: 0,
                    flags: 0,
                },
                checksum: 0,
                row_count: 0,
                tail: OverflowTailInfo::default(),
                pk_index_root: previous_state.pk_index_root,
            },
            Vec::new(),
        ));
    }

    let previous_chunks = if previous_state.pointer.head_page_id != 0
        && previous_state.pointer.is_table_paged_manifest()
    {
        let manifest_payload = read_overflow(store, previous_state.pointer)?;
        if crc32c_parts(&[manifest_payload.as_slice()]) != previous_state.checksum {
            return Err(DbError::corruption(
                "paged table manifest checksum mismatch",
            ));
        }
        decode_paged_table_manifest_payload(&manifest_payload)?.chunks
    } else {
        Vec::new()
    };
    let mut reused_previous = vec![false; previous_chunks.len()];
    let mut replaced_overlay_pointers = Vec::new();
    let active_chunks: Vec<(usize, &TablePageManifestChunk)> = manifest
        .chunks
        .iter()
        .enumerate()
        .filter(|(_, chunk)| !table_page_manifest_chunk_is_empty_entry(chunk))
        .collect();
    let mut slots: Vec<Option<(PersistedTableChunkState, TablePageManifestChunk)>> =
        vec![None; active_chunks.len()];

    // Pass 1 (zero I/O): reuse same-index chunks whose metadata or overflow
    // pointer + checksum match the previously persisted chunk state before
    // computing checksums or touching disk payloads for any changed chunks.
    for (slot_idx, &(current_index, current_chunk)) in active_chunks.iter().enumerate() {
        let Some(chunk_state) = previous_chunks.get(current_index) else {
            continue;
        };
        if persisted_chunk_metadata_matches_current(chunk_state, current_chunk) {
            reused_previous[current_index] = true;
            let persisted = TablePageManifestChunk {
                pointer: chunk_state.pointer,
                checksum: chunk_state.checksum,
                row_count: chunk_state.row_count,
                payload: Arc::clone(&current_chunk.payload),
                tombstoned_row_ids: Arc::clone(&current_chunk.tombstoned_row_ids),
                overlay_pointer: chunk_state.overlay_pointer,
                overlay_checksum: chunk_state.overlay_checksum,
                overlay_payload: current_chunk.overlay_payload.clone(),
            };
            slots[slot_idx] = Some((chunk_state.clone(), persisted));
            continue;
        }
        if chunk_state.pointer.head_page_id != 0
            && chunk_state.pointer == current_chunk.pointer
            && chunk_state.checksum == current_chunk.checksum
        {
            reused_previous[current_index] = true;
            let current_overlay_checksum = current_chunk
                .overlay_payload
                .as_ref()
                .map(|payload| crc32c_parts(&[payload.as_slice()]));
            let (overlay_pointer, overlay_checksum) = match (
                &current_chunk.overlay_payload,
                current_chunk.overlay_pointer,
                current_chunk.overlay_checksum,
            ) {
                (Some(_), Some(pointer), Some(checksum))
                    if Some(pointer) == chunk_state.overlay_pointer
                        && Some(checksum) == chunk_state.overlay_checksum =>
                {
                    (Some(pointer), Some(checksum))
                }
                (Some(overlay_payload), _, _) => {
                    let pointer =
                        write_overflow(store, overlay_payload.as_slice(), CompressionMode::Never)?;
                    let checksum = current_overlay_checksum.ok_or_else(|| {
                        DbError::internal("overlay checksum missing for paged table chunk")
                    })?;
                    (Some(pointer), Some(checksum))
                }
                (None, _, _) => (None, None),
            };
            if let Some(previous_overlay_pointer) = chunk_state.overlay_pointer
                && Some(previous_overlay_pointer) != overlay_pointer
                && previous_overlay_pointer.head_page_id != 0
            {
                replaced_overlay_pointers.push(previous_overlay_pointer);
            }
            let visible = table_page_manifest_chunk_visible_row_count(current_chunk)?;
            let next_state = PersistedTableChunkState {
                pointer: chunk_state.pointer,
                checksum: chunk_state.checksum,
                row_count: visible,
                tombstoned_row_ids: current_chunk.tombstoned_row_ids.iter().copied().collect(),
                overlay_pointer,
                overlay_checksum,
            };
            let persisted = TablePageManifestChunk {
                pointer: chunk_state.pointer,
                checksum: chunk_state.checksum,
                row_count: visible,
                payload: Arc::clone(&current_chunk.payload),
                tombstoned_row_ids: Arc::clone(&current_chunk.tombstoned_row_ids),
                overlay_pointer,
                overlay_checksum,
                overlay_payload: current_chunk.overlay_payload.clone(),
            };
            slots[slot_idx] = Some((next_state, persisted));
        }
    }

    // Pass 2: for changed/unmatched chunks only, lazily read un-reused previous
    // chunks only when checksum and metadata match (e.g. reverted chunk content).
    let can_reuse_previous_bytes = !previous_chunks.is_empty()
        && previous_state.pointer.head_page_id != 0
        && previous_state.pointer.is_table_paged_manifest();
    type DecodedPreviousChunk = (Vec<u8>, Option<Vec<u8>>);
    let mut decoded_previous_cache: Vec<Option<DecodedPreviousChunk>> = Vec::new();

    for (slot_idx, &(_, current_chunk)) in active_chunks.iter().enumerate() {
        if slots[slot_idx].is_some() {
            continue;
        }
        let checksum = crc32c_parts(&[current_chunk.payload.as_slice()]);
        let current_overlay_checksum = current_chunk
            .overlay_payload
            .as_ref()
            .map(|payload| crc32c_parts(&[payload.as_slice()]));
        let reused_index = if can_reuse_previous_bytes {
            let mut found = None;
            for (prev_idx, chunk_state) in previous_chunks.iter().enumerate() {
                if reused_previous[prev_idx]
                    || chunk_state.pointer.head_page_id == 0
                    || chunk_state.checksum != checksum
                    || chunk_state.row_count != current_chunk.row_count
                    || chunk_state.tombstoned_row_ids.len()
                        != current_chunk.tombstoned_row_ids.len()
                    || !chunk_state
                        .tombstoned_row_ids
                        .iter()
                        .all(|id| current_chunk.tombstoned_row_ids.contains(id))
                {
                    continue;
                }
                let overlay_shape_matches =
                    match (chunk_state.overlay_checksum, current_overlay_checksum) {
                        (None, None) => chunk_state.overlay_pointer.is_none(),
                        (Some(prev_oc), Some(cur_oc)) => {
                            prev_oc == cur_oc && chunk_state.overlay_pointer.is_some()
                        }
                        _ => false,
                    };
                if !overlay_shape_matches {
                    continue;
                }
                if decoded_previous_cache.is_empty() {
                    decoded_previous_cache.resize_with(previous_chunks.len(), || None);
                }
                if decoded_previous_cache[prev_idx].is_none() {
                    let prev_payload = read_overflow(store, chunk_state.pointer)?;
                    if crc32c_parts(&[prev_payload.as_slice()]) != chunk_state.checksum {
                        return Err(DbError::corruption("paged table chunk checksum mismatch"));
                    }
                    let prev_overlay = if let Some(overlay_ptr) = chunk_state.overlay_pointer {
                        let p = read_overflow(store, overlay_ptr)?;
                        if Some(crc32c_parts(&[p.as_slice()])) != chunk_state.overlay_checksum {
                            return Err(DbError::corruption(
                                "paged table overlay chunk checksum mismatch",
                            ));
                        }
                        Some(p)
                    } else {
                        None
                    };
                    decoded_previous_cache[prev_idx] = Some((prev_payload, prev_overlay));
                }
                let (prev_payload, prev_overlay) = decoded_previous_cache[prev_idx]
                    .as_ref()
                    .expect("decoded previous chunk populated");
                let overlay_bytes_match = match (
                    prev_overlay.as_deref(),
                    current_chunk.overlay_payload.as_deref(),
                ) {
                    (None, None) => true,
                    (Some(prev), Some(cur)) => prev == cur,
                    _ => false,
                };
                if prev_payload.as_slice() == current_chunk.payload.as_slice()
                    && overlay_bytes_match
                {
                    found = Some(prev_idx);
                    break;
                }
            }
            found
        } else {
            None
        };
        if let Some(index) = reused_index {
            reused_previous[index] = true;
            let chunk_state = previous_chunks[index].clone();
            let persisted = TablePageManifestChunk {
                pointer: chunk_state.pointer,
                checksum: chunk_state.checksum,
                row_count: chunk_state.row_count,
                payload: Arc::clone(&current_chunk.payload),
                tombstoned_row_ids: Arc::clone(&current_chunk.tombstoned_row_ids),
                overlay_pointer: chunk_state.overlay_pointer,
                overlay_checksum: chunk_state.overlay_checksum,
                overlay_payload: current_chunk.overlay_payload.clone(),
            };
            slots[slot_idx] = Some((chunk_state, persisted));
            continue;
        }

        let pointer = write_overflow(store, &current_chunk.payload, CompressionMode::Never)?;
        let (overlay_pointer, overlay_checksum) =
            if let Some(overlay_payload) = &current_chunk.overlay_payload {
                let overlay_pointer =
                    write_overflow(store, overlay_payload.as_slice(), CompressionMode::Auto)?;
                let overlay_checksum = crc32c_parts(&[overlay_payload.as_slice()]);
                (Some(overlay_pointer), Some(overlay_checksum))
            } else {
                (None, None)
            };
        let visible = table_page_manifest_chunk_visible_row_count(current_chunk)?;
        let next_state = PersistedTableChunkState {
            pointer,
            checksum,
            row_count: visible,
            tombstoned_row_ids: current_chunk.tombstoned_row_ids.iter().copied().collect(),
            overlay_pointer,
            overlay_checksum,
        };
        let persisted = TablePageManifestChunk {
            pointer,
            checksum,
            row_count: visible,
            payload: Arc::clone(&current_chunk.payload),
            tombstoned_row_ids: Arc::clone(&current_chunk.tombstoned_row_ids),
            overlay_pointer,
            overlay_checksum,
            overlay_payload: current_chunk.overlay_payload.clone(),
        };
        slots[slot_idx] = Some((next_state, persisted));
    }

    let mut new_chunks = Vec::with_capacity(slots.len());
    let mut persisted_chunks = Vec::with_capacity(slots.len());
    for slot in slots {
        let (next_state, persisted) =
            slot.ok_or_else(|| DbError::internal("paged table rewrite slot missing"))?;
        new_chunks.push(next_state);
        persisted_chunks.push(persisted);
    }

    if new_chunks == previous_chunks {
        return Ok((previous_state, persisted_chunks));
    }

    let updated_manifest_payload =
        encode_paged_table_manifest_payload(&PersistedPagedTableManifest { chunks: new_chunks })?;
    let checksum = crc32c_parts(&[updated_manifest_payload.as_slice()]);
    let pointer = rewrite_overflow(
        store,
        previous_state.pointer.with_table_paged_manifest(false),
        &updated_manifest_payload,
        CompressionMode::Never,
    )?
    .with_table_paged_manifest(true);
    let tail = read_uncompressed_overflow_tail(store, pointer)?.unwrap_or_default();

    for (index, chunk_state) in previous_chunks.iter().enumerate() {
        if reused_previous[index] || chunk_state.pointer.head_page_id == 0 {
            continue;
        }
        free_overflow(store, chunk_state.pointer.head_page_id)?;
        if let Some(overlay_pointer) = chunk_state.overlay_pointer
            && overlay_pointer.head_page_id != 0
        {
            free_overflow(store, overlay_pointer.head_page_id)?;
        }
    }
    for overlay_pointer in replaced_overlay_pointers {
        if overlay_pointer.head_page_id != 0 {
            free_overflow(store, overlay_pointer.head_page_id)?;
        }
    }

    Ok((
        PersistedTableState {
            pointer,
            checksum,
            row_count: manifest.row_count(),
            tail,
            pk_index_root: previous_state.pk_index_root,
        },
        persisted_chunks,
    ))
}

pub(crate) fn splice_updated_rows_payload_in_place(
    payload: &mut [u8],
    data: &TableData,
    dirty_indices: &[usize],
) -> Result<Option<SpliceDirtyRange>> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if payload.len() < HEADER_LEN || payload[..8] != *TABLE_PAYLOAD_MAGIC {
        return Ok(None);
    }
    let old_row_count =
        u32::from_le_bytes(payload[8..12].try_into().expect("row-count header length")) as usize;
    if old_row_count != data.rows.len() {
        return Ok(None);
    }

    let mut sorted_dirty: Vec<usize> = dirty_indices.to_vec();
    sorted_dirty.sort_unstable();
    sorted_dirty.dedup();
    if sorted_dirty.is_empty() {
        return Ok(Some(SpliceDirtyRange {
            first_dirty_byte: payload.len(),
            last_dirty_byte: payload.len(),
        }));
    }

    let mut row_spans: Vec<(usize, usize)> = Vec::with_capacity(sorted_dirty.len());
    let mut scan_offset = HEADER_LEN;
    let mut dirty_cursor = 0;
    let mut row_idx = 0;
    while dirty_cursor < sorted_dirty.len() && scan_offset + 12 <= payload.len() {
        if row_idx >= old_row_count {
            break;
        }
        let row_id = i64::from_le_bytes(
            payload[scan_offset..scan_offset + 8]
                .try_into()
                .expect("row id length"),
        );
        let row_data_len = u32::from_le_bytes(
            payload[scan_offset + 8..scan_offset + 12]
                .try_into()
                .expect("row data len"),
        ) as usize;
        let row_end = scan_offset.saturating_add(12).saturating_add(row_data_len);
        if row_end > payload.len() {
            return Ok(None);
        }
        if row_idx == sorted_dirty[dirty_cursor] {
            let Some(row) = data.rows.get(row_idx) else {
                return Ok(None);
            };
            if row.row_id != row_id {
                return Ok(None);
            }
            row_spans.push((scan_offset, row_end));
            dirty_cursor += 1;
            if dirty_cursor == sorted_dirty.len() {
                break;
            }
        }
        scan_offset = row_end;
        row_idx += 1;
    }
    if row_spans.len() != sorted_dirty.len() {
        return Ok(None);
    }

    let mut encoded_rows: Vec<Vec<u8>> = Vec::with_capacity(sorted_dirty.len());
    let mut encoded_row = Vec::with_capacity(128);
    for (span_idx, &dirty_row) in sorted_dirty.iter().enumerate() {
        let Some(row) = data.rows.get(dirty_row) else {
            return Ok(None);
        };
        let (span_start, span_end) = row_spans[span_idx];
        let old_row_body_len = span_end.saturating_sub(span_start).saturating_sub(12);
        encoded_row.clear();
        Row::encode_values_into(&row.values, &mut encoded_row)?;
        if encoded_row.len() > old_row_body_len {
            return Ok(None);
        }
        encoded_rows.push(encoded_row.clone());
    }

    for (span_idx, encoded_row) in encoded_rows.iter().enumerate() {
        let (span_start, span_end) = row_spans[span_idx];
        let body_start = span_start.saturating_add(12);
        let body_written_end = body_start.saturating_add(encoded_row.len());
        payload[body_start..body_written_end].copy_from_slice(encoded_row);
        payload[body_written_end..span_end].fill(0);
    }

    Ok(Some(SpliceDirtyRange {
        first_dirty_byte: row_spans
            .first()
            .map_or(0, |span| span.0.saturating_add(12)),
        last_dirty_byte: row_spans.last().map_or(payload.len(), |span| span.1),
    }))
}

/// ADR 0200: mark the given row ids as deleted in place by setting the
/// tombstone flag on each slot's `row_body_len` field. The body bytes are left
/// untouched, so only four bytes per deleted row change and the payload length
/// is unchanged. This collapses a scattered delete from "rewrite every byte
/// after the first deletion" down to "patch one length field per deleted row".
///
/// Returns the dirty byte ranges to persist, or `None` when the payload is not
/// a recognizable resident table payload or a targeted row id is absent / already
/// tombstoned — in which case the caller falls back to the splice / full
/// re-encode path.
pub(crate) fn tombstone_deleted_rows_payload_in_place(
    payload: &mut [u8],
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<Option<Vec<Range<usize>>>> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if deleted_row_ids.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if payload.len() < HEADER_LEN || payload[..8] != *TABLE_PAYLOAD_MAGIC {
        return Ok(None);
    }
    let row_count =
        u32::from_le_bytes(payload[8..12].try_into().expect("row-count header length")) as usize;

    let mut remaining = deleted_row_ids.len();
    let mut dirty_ranges = Vec::with_capacity(deleted_row_ids.len());
    let mut offset = HEADER_LEN;
    let mut scanned_rows = 0usize;
    while remaining > 0 && offset + 12 <= payload.len() {
        if scanned_rows >= row_count {
            break;
        }
        let row_id = i64::from_le_bytes(
            payload[offset..offset + 8]
                .try_into()
                .expect("row id length"),
        );
        let len_field_offset = offset + 8;
        let raw_len = u32::from_le_bytes(
            payload[len_field_offset..len_field_offset + 4]
                .try_into()
                .expect("row data len"),
        );
        let (is_tombstone, body_len) = split_table_payload_row_len(raw_len);
        let Some(row_end) = len_field_offset
            .checked_add(4)
            .and_then(|value| value.checked_add(body_len))
        else {
            return Ok(None);
        };
        if row_end > payload.len() {
            return Ok(None);
        }
        if !is_tombstone && deleted_row_ids.contains(&row_id) {
            let flagged = raw_len | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG;
            payload[len_field_offset..len_field_offset + 4].copy_from_slice(&flagged.to_le_bytes());
            dirty_ranges.push(len_field_offset..len_field_offset + 4);
            remaining -= 1;
        }
        offset = row_end;
        scanned_rows += 1;
    }

    if remaining > 0 {
        // A targeted row id was not found as a live slot. Fall back so the
        // caller re-encodes from the authoritative resident rows.
        return Ok(None);
    }
    Ok(Some(dirty_ranges))
}

pub(crate) fn tombstone_deleted_rows_payload_by_locator(
    payload: &mut [u8],
    deleted_row_ids: &BTreeSet<i64>,
    locators: &Int64Map<u32>,
) -> Result<Option<Vec<Range<usize>>>> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if deleted_row_ids.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if payload.len() < HEADER_LEN || payload[..8] != *TABLE_PAYLOAD_MAGIC {
        return Ok(None);
    }

    let mut dirty_ranges = Vec::with_capacity(deleted_row_ids.len());
    for row_id in deleted_row_ids {
        let Some(&len_field_offset) = locators.get(row_id) else {
            return Ok(None);
        };
        let len_field_offset = len_field_offset as usize;
        if len_field_offset < 8 || len_field_offset + 4 > payload.len() {
            return Ok(None);
        }
        let row_id_offset = len_field_offset - 8;
        let actual_row_id = i64::from_le_bytes(
            payload[row_id_offset..row_id_offset + 8]
                .try_into()
                .expect("row id length"),
        );
        if actual_row_id != *row_id {
            return Ok(None);
        }
        let raw_len = u32::from_le_bytes(
            payload[len_field_offset..len_field_offset + 4]
                .try_into()
                .expect("row data len"),
        );
        let (is_tombstone, body_len) = split_table_payload_row_len(raw_len);
        let Some(row_end) = len_field_offset
            .checked_add(4)
            .and_then(|value| value.checked_add(body_len))
        else {
            return Ok(None);
        };
        if row_end > payload.len() || is_tombstone {
            return Ok(None);
        }

        let flagged = raw_len | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG;
        payload[len_field_offset..len_field_offset + 4].copy_from_slice(&flagged.to_le_bytes());
        dirty_ranges.push(len_field_offset..len_field_offset + 4);
    }
    Ok(Some(dirty_ranges))
}

pub(crate) fn tombstone_deleted_rows_cached_payload_by_locator(
    payload: &mut [u8],
    deleted_row_ids: &BTreeSet<i64>,
    locators: &Int64Map<u32>,
    previous_checksum: u32,
) -> Result<Option<(Vec<Range<usize>>, u32)>> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if deleted_row_ids.is_empty() {
        return Ok(Some((Vec::new(), previous_checksum)));
    }
    if payload.len() < HEADER_LEN || payload[..8] != *TABLE_PAYLOAD_MAGIC {
        return Ok(None);
    }

    let mut patches = Vec::with_capacity(deleted_row_ids.len());
    let mut span_start = usize::MAX;
    let mut span_end = 0usize;
    for row_id in deleted_row_ids {
        let Some(&len_field_offset) = locators.get(row_id) else {
            return Ok(None);
        };
        let len_field_offset = len_field_offset as usize;
        if len_field_offset < 8 || len_field_offset + 4 > payload.len() {
            return Ok(None);
        }
        let row_id_offset = len_field_offset - 8;
        let actual_row_id = i64::from_le_bytes(
            payload[row_id_offset..row_id_offset + 8]
                .try_into()
                .expect("row id length"),
        );
        if actual_row_id != *row_id {
            return Ok(None);
        }
        let raw_len = u32::from_le_bytes(
            payload[len_field_offset..len_field_offset + 4]
                .try_into()
                .expect("row data len"),
        );
        let (is_tombstone, body_len) = split_table_payload_row_len(raw_len);
        let Some(row_end) = len_field_offset
            .checked_add(4)
            .and_then(|value| value.checked_add(body_len))
        else {
            return Ok(None);
        };
        if row_end > payload.len() || is_tombstone {
            return Ok(None);
        }
        let new_bytes = (raw_len | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG).to_le_bytes();
        span_start = span_start.min(len_field_offset);
        span_end = span_end.max(len_field_offset + 4);
        patches.push((len_field_offset, new_bytes));
    }

    if patches.is_empty() {
        return Ok(Some((Vec::new(), previous_checksum)));
    }
    let old_span = payload[span_start..span_end].to_vec();
    let mut dirty_ranges = Vec::with_capacity(patches.len());
    for (offset, new_bytes) in patches {
        if payload[offset..offset + 4] != new_bytes {
            payload[offset..offset + 4].copy_from_slice(&new_bytes);
            dirty_ranges.push(offset..offset + 4);
        }
    }
    let checksum = crc32c_patch_bytes(
        previous_checksum,
        payload.len(),
        span_start,
        &old_span,
        &payload[span_start..span_end],
    )
    .ok_or_else(|| DbError::internal("resident tombstone checksum patch failed"))?;
    Ok(Some((dirty_ranges, checksum)))
}

pub(crate) fn tombstone_deleted_rows_overflow_by_locator<S: PageStore>(
    store: &mut S,
    previous_state: PersistedTableState,
    chain_cache: &OverflowChainCache,
    deleted_row_ids: &BTreeSet<i64>,
    locators: &Int64Map<u32>,
    live_row_count: usize,
) -> Result<Option<(PersistedTableState, OverflowChainCache)>> {
    if deleted_row_ids.is_empty() {
        return Ok(Some((previous_state, chain_cache.clone())));
    }
    let pointer = previous_state.pointer;
    if pointer.head_page_id == 0
        || pointer.logical_len == 0
        || pointer.is_compressed()
        || pointer.is_table_paged_manifest()
    {
        return Ok(None);
    }
    if locators.is_empty() {
        return Ok(None);
    }
    let dead_after = locators.len().saturating_sub(live_row_count);
    if live_row_count == 0 || dead_after > live_row_count {
        return Ok(None);
    }

    let logical_len = pointer.logical_len as usize;
    let mut patch_bytes = Vec::with_capacity(deleted_row_ids.len());
    for row_id in deleted_row_ids {
        let Some(&len_field_offset) = locators.get(row_id) else {
            return Ok(None);
        };
        let len_field_offset = len_field_offset as usize;
        if len_field_offset < 8 || len_field_offset + 4 > logical_len {
            return Ok(None);
        }

        let mut row_id_bytes = [0_u8; 8];
        if !read_overflow_cached_logical_bytes(
            store,
            pointer,
            &chain_cache.page_ids,
            len_field_offset - 8,
            &mut row_id_bytes,
        )? {
            return Ok(None);
        }
        let actual_row_id = i64::from_le_bytes(row_id_bytes);
        if actual_row_id != *row_id {
            return Ok(None);
        }

        let mut len_bytes = [0_u8; 4];
        if !read_overflow_cached_logical_bytes(
            store,
            pointer,
            &chain_cache.page_ids,
            len_field_offset,
            &mut len_bytes,
        )? {
            return Ok(None);
        }
        let raw_len = u32::from_le_bytes(len_bytes);
        let (is_tombstone, body_len) = split_table_payload_row_len(raw_len);
        let Some(row_end) = len_field_offset
            .checked_add(4)
            .and_then(|value| value.checked_add(body_len))
        else {
            return Ok(None);
        };
        if row_end > logical_len || is_tombstone {
            return Ok(None);
        }

        patch_bytes.push((
            len_field_offset,
            (raw_len | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG).to_le_bytes(),
        ));
    }

    let patches = patch_bytes
        .iter()
        .map(|(offset, bytes)| OverflowBytePatch {
            offset: *offset,
            bytes: bytes.as_slice(),
        })
        .collect::<Vec<_>>();
    let (pointer, new_chain_cache, tail, checksum) =
        rewrite_overflow_cached_with_sparse_byte_patches(
            store,
            pointer,
            previous_state.checksum,
            &chain_cache.page_ids,
            &patches,
        )?;
    Ok(Some((
        PersistedTableState {
            pointer,
            checksum,
            row_count: live_row_count,
            tail,
            pk_index_root: previous_state.pk_index_root,
        },
        new_chain_cache,
    )))
}

pub(crate) fn splice_deleted_rows_payload_in_place(
    payload: &mut Vec<u8>,
    data: &TableData,
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<Option<Vec<Range<usize>>>> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if deleted_row_ids.is_empty() {
        return Ok(Some(single_dirty_range(payload.len()..payload.len())));
    }
    if payload.len() < HEADER_LEN || payload[..8] != *TABLE_PAYLOAD_MAGIC {
        return Ok(None);
    }
    let old_row_count =
        u32::from_le_bytes(payload[8..12].try_into().expect("row-count header length")) as usize;
    if old_row_count != data.rows.len().saturating_add(deleted_row_ids.len()) {
        return Ok(None);
    }

    let mut deleted_spans: Vec<(usize, usize)> = Vec::with_capacity(deleted_row_ids.len());
    let mut remaining = deleted_row_ids.len();
    let mut scan_offset = HEADER_LEN;
    let mut scanned_rows = 0usize;
    while remaining > 0 && scan_offset + 12 <= payload.len() {
        if scanned_rows >= old_row_count {
            break;
        }
        let row_id = i64::from_le_bytes(
            payload[scan_offset..scan_offset + 8]
                .try_into()
                .expect("row id length"),
        );
        let row_data_len = u32::from_le_bytes(
            payload[scan_offset + 8..scan_offset + 12]
                .try_into()
                .expect("row data len"),
        ) as usize;
        let row_end = scan_offset.saturating_add(12).saturating_add(row_data_len);
        if row_end > payload.len() {
            return Ok(None);
        }
        if deleted_row_ids.contains(&row_id) {
            deleted_spans.push((scan_offset, row_end));
            remaining -= 1;
        }
        scan_offset = row_end;
        scanned_rows += 1;
    }

    if remaining > 0 || deleted_spans.len() != deleted_row_ids.len() {
        return Ok(None);
    }

    let original_len = payload.len();
    let first_deleted_byte = deleted_spans.first().map_or(HEADER_LEN, |span| span.0);
    payload[8..12].copy_from_slice(
        &u32::try_from(data.rows.len())
            .map_err(|_| DbError::constraint("table row count exceeds u32"))?
            .to_le_bytes(),
    );

    let mut copy_from = HEADER_LEN;
    let mut write_at = HEADER_LEN;
    for (span_start, span_end) in deleted_spans {
        if copy_from < span_start {
            if copy_from != write_at {
                payload.copy_within(copy_from..span_start, write_at);
            }
            write_at += span_start - copy_from;
        }
        copy_from = span_end;
    }
    if copy_from < original_len {
        let tail_len = original_len - copy_from;
        if copy_from != write_at {
            payload.copy_within(copy_from..original_len, write_at);
        }
        write_at += tail_len;
    }
    payload.truncate(write_at);

    let mut ranges = single_dirty_range(8..HEADER_LEN);
    if !payload.is_empty() {
        let tail_dirty_start = first_deleted_byte.saturating_sub(1).min(payload.len());
        if tail_dirty_start < payload.len() {
            ranges.push(tail_dirty_start..payload.len());
        }
    }
    Ok(Some(ranges))
}

pub(crate) fn splice_updated_rows_payload(
    old: &[u8],
    data: &TableData,
    dirty_indices: &[usize],
) -> Result<SpliceResult> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if old.len() < HEADER_LEN || old[..8] != *TABLE_PAYLOAD_MAGIC {
        let payload = encode_table_payload(data)?;
        let payload_len = payload.len();
        return Ok(SpliceResult {
            payload,
            first_dirty_byte: 0,
            last_dirty_byte: payload_len,
            pk_locator_preserved: false,
        });
    }
    let old_row_count =
        u32::from_le_bytes(old[8..12].try_into().expect("row-count header length")) as usize;
    if old_row_count != data.rows.len() {
        // Row count changed (e.g. concurrent insert/delete after the cache
        // was stored) — fall back to full encode for safety.
        let payload = encode_table_payload(data)?;
        let payload_len = payload.len();
        return Ok(SpliceResult {
            payload,
            first_dirty_byte: 0,
            last_dirty_byte: payload_len,
            pk_locator_preserved: false,
        });
    }

    // Fast path: only a handful of rows changed.  Scan the old payload to
    // locate byte ranges of each dirty row, then splice new encodings in.
    //
    // Row wire format:
    //   row_id       (8 bytes, i64 LE)
    //   row_data_len (4 bytes, u32 LE)
    //   row_data     (row_data_len bytes)
    //
    // We need the byte offset of each dirty row (and the one after it) so
    // we can copy unchanged prefix / suffix regions.

    // Sort dirty indices so we splice left-to-right.
    let mut sorted_dirty: Vec<usize> = dirty_indices.to_vec();
    sorted_dirty.sort_unstable();
    sorted_dirty.dedup();

    // Scan the old payload to locate dirty row byte ranges.
    // row_spans[i] = (start, end) byte offsets in `old` for dirty row i.
    let mut row_spans: Vec<(usize, usize)> = Vec::with_capacity(sorted_dirty.len());
    let mut scan_offset = HEADER_LEN;
    let mut dirty_cursor = 0;
    let mut row_idx = 0;
    while dirty_cursor < sorted_dirty.len() && scan_offset + 12 <= old.len() {
        if row_idx >= old_row_count {
            break;
        }
        let rd_len = u32::from_le_bytes(
            old[scan_offset + 8..scan_offset + 12]
                .try_into()
                .expect("row data len"),
        ) as usize;
        let row_end = scan_offset + 12 + rd_len;
        if row_end > old.len() {
            let payload = encode_table_payload(data)?;
            let payload_len = payload.len();
            return Ok(SpliceResult {
                payload,
                first_dirty_byte: 0,
                last_dirty_byte: payload_len,
                pk_locator_preserved: false,
            });
        }
        if row_idx == sorted_dirty[dirty_cursor] {
            row_spans.push((scan_offset, row_end));
            dirty_cursor += 1;
            if dirty_cursor == sorted_dirty.len() {
                break;
            }
        }
        scan_offset = row_end;
        row_idx += 1;
    }

    if row_spans.len() != sorted_dirty.len() {
        // Could not find all dirty rows in the old payload; fall back.
        let payload = encode_table_payload(data)?;
        let payload_len = payload.len();
        return Ok(SpliceResult {
            payload,
            first_dirty_byte: 0,
            last_dirty_byte: payload_len,
            pk_locator_preserved: false,
        });
    }

    if row_spans.is_empty() {
        return Ok(SpliceResult {
            payload: old.to_vec(),
            first_dirty_byte: 0,
            last_dirty_byte: old.len(),
            pk_locator_preserved: false,
        });
    }

    let mut can_preserve_body = true;
    let mut encoded_rows: Vec<Vec<u8>> = Vec::with_capacity(sorted_dirty.len());
    let mut encoded_row = Vec::with_capacity(128);
    for (span_idx, &dirty_row) in sorted_dirty.iter().enumerate() {
        if dirty_row >= data.rows.len() {
            let payload = encode_table_payload(data)?;
            let payload_len = payload.len();
            return Ok(SpliceResult {
                payload,
                first_dirty_byte: 0,
                last_dirty_byte: payload_len,
                pk_locator_preserved: false,
            });
        }
        let (span_start, span_end) = row_spans[span_idx];
        let old_row_body_len = span_end.saturating_sub(span_start).saturating_sub(12);

        let row = &data.rows[dirty_row];
        encoded_row.clear();
        Row::encode_values_into(&row.values, &mut encoded_row)?;
        if encoded_row.len() > old_row_body_len {
            can_preserve_body = false;
        }
        encoded_rows.push(encoded_row.clone());
    }

    let mut output = Vec::with_capacity(if can_preserve_body {
        old.len()
    } else {
        old.len().saturating_add(sorted_dirty.len() * 32)
    });
    output.extend_from_slice(&old[..8]); // magic
    encode_u32(&mut output, data.rows.len() as u32);

    let first_dirty_byte = if can_preserve_body {
        row_spans.first().map_or(0, |s| s.0.saturating_add(12))
    } else {
        row_spans.first().map_or(0, |s| s.0)
    };
    let last_dirty_byte = if can_preserve_body {
        row_spans.last().map_or(first_dirty_byte, |s| s.1)
    } else {
        old.len()
    };

    let mut copy_from = HEADER_LEN;
    for (span_idx, &dirty_row) in sorted_dirty.iter().enumerate() {
        let (span_start, span_end) = row_spans[span_idx];
        let old_row_body_len = span_end.saturating_sub(span_start).saturating_sub(12);
        let encoded_row = &encoded_rows[span_idx];

        // Copy unchanged bytes before this dirty row.
        if copy_from < span_start {
            output.extend_from_slice(&old[copy_from..span_start]);
        }

        // Encode the updated row.
        let row = &data.rows[dirty_row];
        encode_i64(&mut output, row.row_id);
        if can_preserve_body {
            let row_body_len = u32::try_from(old_row_body_len)
                .map_err(|_| DbError::constraint("table row body length exceeds u32"))?;
            output.extend_from_slice(&row_body_len.to_le_bytes());
            output.extend_from_slice(encoded_row);
            output.extend(std::iter::repeat_n(
                0u8,
                old_row_body_len.saturating_sub(encoded_row.len()),
            ));
        } else {
            encode_u32(
                &mut output,
                u32::try_from(encoded_row.len())
                    .map_err(|_| DbError::constraint("table row body length exceeds u32"))?,
            );
            output.extend_from_slice(encoded_row);
        }

        copy_from = span_end;
    }
    // Copy any remaining unchanged tail.
    if copy_from < old.len() {
        output.extend_from_slice(&old[copy_from..]);
    }

    Ok(SpliceResult {
        payload: output,
        first_dirty_byte,
        last_dirty_byte,
        pk_locator_preserved: can_preserve_body,
    })
}

pub(crate) fn splice_deleted_rows_payload(
    old: &[u8],
    data: &TableData,
    deleted_row_ids: &BTreeSet<i64>,
) -> Result<SpliceResult> {
    const HEADER_LEN: usize = 8 /* magic */ + 4 /* row_count */;

    if deleted_row_ids.is_empty() {
        return Ok(SpliceResult {
            payload: old.to_vec(),
            first_dirty_byte: old.len(),
            last_dirty_byte: old.len(),
            pk_locator_preserved: false,
        });
    }
    if old.len() < HEADER_LEN || old[..8] != *TABLE_PAYLOAD_MAGIC {
        let payload = encode_table_payload(data)?;
        let payload_len = payload.len();
        return Ok(SpliceResult {
            payload,
            first_dirty_byte: 0,
            last_dirty_byte: payload_len,
            pk_locator_preserved: false,
        });
    }
    let old_row_count =
        u32::from_le_bytes(old[8..12].try_into().expect("row-count header length")) as usize;
    if old_row_count != data.rows.len().saturating_add(deleted_row_ids.len()) {
        let payload = encode_table_payload(data)?;
        let payload_len = payload.len();
        return Ok(SpliceResult {
            payload,
            first_dirty_byte: 0,
            last_dirty_byte: payload_len,
            pk_locator_preserved: false,
        });
    }

    let mut deleted_spans: Vec<(usize, usize)> = Vec::with_capacity(deleted_row_ids.len());
    let mut remaining = deleted_row_ids.len();
    let mut scan_offset = HEADER_LEN;
    while remaining > 0 && scan_offset + 12 <= old.len() {
        let row_id = i64::from_le_bytes(
            old[scan_offset..scan_offset + 8]
                .try_into()
                .expect("row id length"),
        );
        let row_data_len = u32::from_le_bytes(
            old[scan_offset + 8..scan_offset + 12]
                .try_into()
                .expect("row data len"),
        ) as usize;
        let row_end = scan_offset.saturating_add(12).saturating_add(row_data_len);
        if row_end > old.len() {
            let payload = encode_table_payload(data)?;
            let payload_len = payload.len();
            return Ok(SpliceResult {
                payload,
                first_dirty_byte: 0,
                last_dirty_byte: payload_len,
                pk_locator_preserved: false,
            });
        }
        if deleted_row_ids.contains(&row_id) {
            deleted_spans.push((scan_offset, row_end));
            remaining -= 1;
        }
        scan_offset = row_end;
    }

    if remaining > 0 || deleted_spans.len() != deleted_row_ids.len() {
        let payload = encode_table_payload(data)?;
        let payload_len = payload.len();
        return Ok(SpliceResult {
            payload,
            first_dirty_byte: 0,
            last_dirty_byte: payload_len,
            pk_locator_preserved: false,
        });
    }

    let first_dirty_byte = deleted_spans.first().map_or(0, |span| span.0);
    let mut output = Vec::with_capacity(old.len());
    output.extend_from_slice(&old[..TABLE_PAYLOAD_MAGIC.len()]);
    encode_u32(&mut output, data.rows.len() as u32);

    let mut copy_from = HEADER_LEN;
    for (span_start, span_end) in deleted_spans {
        if copy_from < span_start {
            output.extend_from_slice(&old[copy_from..span_start]);
        }
        copy_from = span_end;
    }
    if copy_from < old.len() {
        output.extend_from_slice(&old[copy_from..]);
    }

    let last_dirty_byte = output.len();
    Ok(SpliceResult {
        payload: output,
        first_dirty_byte,
        last_dirty_byte,
        pk_locator_preserved: false,
    })
}

pub(crate) fn manifest_chunk_index_for_row_position(
    chunks: &[PersistedTableChunkState],
    row_position: usize,
) -> Option<usize> {
    let mut start = 0usize;
    for (index, chunk) in chunks.iter().enumerate() {
        let end = start.saturating_add(chunk.row_count);
        if row_position < end {
            return Some(index);
        }
        start = end;
    }
    None
}

impl EngineRuntime {
    /// Returns the paged row locator cache for `table_name`, when one was
    /// built for the current persisted state.
    pub(crate) fn deferred_paged_row_locator_cache(
        &self,
        table_name: &str,
    ) -> Option<&DeferredPagedRowLocatorCache> {
        self.catalog
            .table(table_name)
            .and_then(|table| self.deferred_paged_row_locator_caches.get(&table.name))
            .map(|cache| cache.as_ref())
    }

    pub(crate) fn deferred_paged_row_locator_caches_mut(
        &mut self,
    ) -> &mut BTreeMap<String, Arc<DeferredPagedRowLocatorCache>> {
        Arc::make_mut(&mut self.deferred_paged_row_locator_caches)
    }
    #[cfg(test)]
    pub(crate) fn deferred_paged_row_locator_cache_is_dense_for_tests(
        &self,
        table_name: &str,
    ) -> Option<bool> {
        let canonical = map_key_ci(self.deferred_paged_row_locator_caches.as_ref(), table_name)?;
        self.deferred_paged_row_locator_caches
            .get(&canonical)
            .map(|cache| cache.locators.is_dense())
    }
    #[cfg(test)]
    pub(crate) fn deferred_paged_row_locator_cache_sparse_len_for_tests(
        &self,
        table_name: &str,
    ) -> Option<usize> {
        let canonical = map_key_ci(self.deferred_paged_row_locator_caches.as_ref(), table_name)?;
        self.deferred_paged_row_locator_caches
            .get(&canonical)
            .map(|cache| cache.locators.sparse_len())
    }
    pub(crate) fn manifest_payload(&mut self) -> Result<&[u8]> {
        let use_template =
            self.manifest_template.as_ref().is_some_and(|template| {
                template.schema_cookie == self.catalog.schema_cookie
                    && template.table_next_row_id_offsets.len() == self.catalog.tables.len()
                    && template.table_state_offsets.len() == self.catalog.tables.len()
                    && template.table_pk_index_root_offsets.len() == self.catalog.tables.len()
                    && self.catalog.tables.keys().all(|table_name| {
                        template.table_next_row_id_offsets.contains_key(table_name)
                    })
                    && self
                        .catalog
                        .tables
                        .keys()
                        .all(|table_name| template.table_state_offsets.contains_key(table_name))
                    && self.catalog.tables.keys().all(|table_name| {
                        template
                            .table_pk_index_root_offsets
                            .contains_key(table_name)
                    })
                    && template.table_stats_row_count_offsets.len()
                        == self
                            .catalog
                            .table_stats
                            .keys()
                            .filter(|table_name| self.catalog.tables.contains_key(*table_name))
                            .count()
                    && self
                        .catalog
                        .table_stats
                        .keys()
                        .filter(|table_name| self.catalog.tables.contains_key(*table_name))
                        .all(|table_name| {
                            template
                                .table_stats_row_count_offsets
                                .contains_key(table_name)
                        })
            });

        if !use_template {
            let encoded = encode_manifest_payload_with_offsets(self, &self.persisted_tables)?;
            self.manifest_template = Some(ManifestTemplate {
                schema_cookie: self.catalog.schema_cookie,
                table_next_row_id_offsets: encoded.table_next_row_id_offsets,
                table_state_offsets: encoded.table_state_offsets,
                table_pk_index_root_offsets: encoded.table_pk_index_root_offsets,
                table_stats_row_count_offsets: encoded.table_stats_row_count_offsets,
                bytes: encoded.bytes,
            });
        }

        let template = self
            .manifest_template
            .as_mut()
            .ok_or_else(|| DbError::internal("manifest template was not initialized"))?;
        for (table_name, offset) in &template.table_next_row_id_offsets {
            let next_row_id = self
                .catalog
                .tables
                .get(table_name)
                .map(|table| table.next_row_id)
                .ok_or_else(|| {
                    DbError::internal(format!(
                        "manifest next_row_id offset referenced unknown table {table_name}"
                    ))
                })?;
            patch_manifest_table_next_row_id(&mut template.bytes, *offset, next_row_id)?;
        }
        for (table_name, offset) in &template.table_state_offsets {
            let state = self
                .persisted_tables
                .get(table_name)
                .copied()
                .unwrap_or_default();
            patch_manifest_table_state(&mut template.bytes, *offset, state)?;
        }
        for (table_name, offset) in &template.table_pk_index_root_offsets {
            let pk_index_root = self
                .catalog
                .tables
                .get(table_name)
                .map(|table| table.pk_index_root)
                .ok_or_else(|| {
                    DbError::internal(format!(
                        "manifest pk_index_root offset referenced unknown table {table_name}"
                    ))
                })?;
            patch_manifest_table_pk_index_root(&mut template.bytes, *offset, pk_index_root)?;
        }
        for (table_name, offset) in &template.table_stats_row_count_offsets {
            let row_count = self
                .catalog
                .table_stats
                .get(table_name)
                .map(|stats| stats.row_count)
                .ok_or_else(|| {
                    DbError::internal(format!(
                        "manifest table_stats row_count offset referenced unknown table {table_name}"
                    ))
                })?;
            patch_manifest_table_stats_row_count(&mut template.bytes, *offset, row_count)?;
        }
        Ok(template.bytes.as_slice())
    }
}

/// Result of validating one table's persisted row state.
///
/// `error` is `None` when the state decoded cleanly and `Some` with a
/// human-readable corruption reason otherwise. `visible_rows` is the number of
/// live rows discovered in the persisted rows (0 when the state is invalid).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TableStateVerification {
    pub(crate) table_name: String,
    pub(crate) visible_rows: usize,
    pub(crate) error: Option<String>,
}

fn verify_persisted_table_state<S: PageStore>(
    store: &S,
    state: PersistedTableState,
) -> Result<usize> {
    if state.pointer.head_page_id == 0 {
        if state.pointer.logical_len != 0 {
            return Err(DbError::corruption(
                "stored table state has no data pages but a nonzero logical length",
            ));
        }
        if state.checksum != 0 {
            return Err(DbError::corruption(
                "stored table state has no data pages but a nonzero checksum",
            ));
        }
        return Ok(0);
    }

    if state.pointer.is_table_paged_manifest() {
        let manifest_payload = read_overflow(store, state.pointer)?;
        if crc32c_parts(&[manifest_payload.as_slice()]) != state.checksum {
            return Err(DbError::corruption(
                "paged table manifest checksum mismatch",
            ));
        }
        let manifest = decode_paged_table_manifest_payload(&manifest_payload)?;
        if manifest.chunks.is_empty() {
            return Err(DbError::corruption(
                "paged table manifest has no row chunks",
            ));
        }
        let mut total_visible = 0usize;
        for (index, chunk) in manifest.chunks.iter().enumerate() {
            if persisted_table_chunk_is_empty_entry(chunk) {
                return Err(DbError::corruption(format!(
                    "paged table chunk {index} is an empty placeholder"
                )));
            }
            let payload = read_overflow(store, chunk.pointer)?;
            if payload.is_empty() {
                return Err(DbError::corruption(format!(
                    "paged table chunk {index} payload is empty"
                )));
            }
            if crc32c_parts(&[payload.as_slice()]) != chunk.checksum {
                return Err(DbError::corruption(format!(
                    "paged table chunk {index} checksum mismatch"
                )));
            }
            let physical_rows = read_table_payload_row_count_from_bytes(&payload)?;
            let mut decoded_rows = 0usize;
            visit_table_payload_rows_from_bytes(&payload, &mut |_row_id, _values| {
                decoded_rows += 1;
                Ok(())
            })?;
            if decoded_rows != physical_rows {
                return Err(DbError::corruption(format!(
                    "paged table chunk {index} declares {physical_rows} rows but decoded {decoded_rows}"
                )));
            }
            let overlay_rows = if let Some(overlay_pointer) = chunk.overlay_pointer {
                let overlay = read_overflow(store, overlay_pointer)?;
                if Some(crc32c_parts(&[overlay.as_slice()])) != chunk.overlay_checksum {
                    return Err(DbError::corruption(format!(
                        "paged table chunk {index} overlay checksum mismatch"
                    )));
                }
                let mut overlay_decoded = 0usize;
                visit_table_payload_rows_from_bytes(&overlay, &mut |_row_id, _values| {
                    overlay_decoded += 1;
                    Ok(())
                })?;
                overlay_decoded
            } else {
                0
            };
            let visible = physical_rows
                .saturating_sub(chunk.tombstoned_row_ids.len())
                .saturating_add(overlay_rows);
            if visible != chunk.row_count {
                return Err(DbError::corruption(format!(
                    "paged table chunk {index} declares {} visible rows but encodes {visible}",
                    chunk.row_count
                )));
            }
            total_visible += visible;
        }
        if state.row_count != 0 && total_visible != state.row_count {
            return Err(DbError::corruption(format!(
                "paged table state declares {} rows but chunks encode {total_visible}",
                state.row_count
            )));
        }
        return Ok(total_visible);
    }

    let payload = read_overflow(store, state.pointer)?;
    if payload.is_empty() {
        return Err(DbError::corruption(
            "stored table state points at an empty table payload",
        ));
    }
    if crc32c_parts(&[payload.as_slice()]) != state.checksum {
        return Err(DbError::corruption("table payload checksum mismatch"));
    }
    let physical_rows = read_table_payload_row_count_from_bytes(&payload)?;
    let mut decoded_rows = 0usize;
    visit_table_payload_rows_from_bytes(&payload, &mut |_row_id, _values| {
        decoded_rows += 1;
        Ok(())
    })?;
    if decoded_rows != physical_rows {
        return Err(DbError::corruption(format!(
            "table payload declares {physical_rows} rows but decoded {decoded_rows}"
        )));
    }
    let visible_rows = read_table_payload_live_row_count_from_bytes(&payload)?;
    if state.row_count != 0 && visible_rows != state.row_count {
        return Err(DbError::corruption(format!(
            "table state declares {} rows but payload encodes {visible_rows}",
            state.row_count
        )));
    }
    Ok(visible_rows)
}

impl EngineRuntime {
    /// Validate every persisted table row state against the pages visible at
    /// `snapshot_lsn`.
    ///
    /// This is a read-only integrity check used by `decentdb doctor`. It reads
    /// each table state's overflow chain, verifies checksums, and fully decodes
    /// the row payloads so truncated or otherwise unreadable state is reported
    /// instead of appearing healthy.
    pub(crate) fn verify_persisted_table_states_at_snapshot(
        &self,
        pager: &PagerHandle,
        wal: &WalHandle,
        snapshot_lsn: u64,
    ) -> Vec<TableStateVerification> {
        let store = SnapshotPageStore {
            pager,
            wal,
            snapshot_lsn,
        };
        let mut verifications = Vec::with_capacity(self.persisted_tables.len());
        for (table_name, state) in self.persisted_tables.iter() {
            verifications.push(match verify_persisted_table_state(&store, *state) {
                Ok(visible_rows) => TableStateVerification {
                    table_name: table_name.clone(),
                    visible_rows,
                    error: None,
                },
                Err(error) => TableStateVerification {
                    table_name: table_name.clone(),
                    visible_rows: 0,
                    error: Some(error.to_string()),
                },
            });
        }
        verifications.sort_by(|a, b| a.table_name.cmp(&b.table_name));
        verifications
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page::InMemoryPageStore;

    fn synthetic_manifest(chunks: usize) -> Arc<PersistedPagedTableManifest> {
        Arc::new(PersistedPagedTableManifest {
            chunks: (0..chunks)
                .map(|index| PersistedTableChunkState {
                    pointer: OverflowPointer {
                        head_page_id: u32::try_from(index + 1).expect("page id"),
                        logical_len: 4096,
                        flags: 0,
                    },
                    checksum: 7,
                    row_count: 32,
                    tombstoned_row_ids: Vec::new(),
                    overlay_pointer: None,
                    overlay_checksum: None,
                })
                .collect(),
        })
    }

    #[test]
    fn manifest_cache_is_bounded_and_evicts_oldest_entries() {
        clear_paged_manifest_cache();
        for index in 0..(PAGED_MANIFEST_CACHE_MAX_ENTRIES + 16) {
            let key = PagedManifestCacheKey {
                head_page_id: u32::try_from(index + 1).expect("page id"),
                logical_len: 4096,
                flags: 0,
                checksum: u32::try_from(index).expect("checksum"),
            };
            cache_paged_manifest(key, synthetic_manifest(2));
        }
        let (entries, bytes) = paged_manifest_cache_stats();
        assert!(
            entries <= PAGED_MANIFEST_CACHE_MAX_ENTRIES,
            "manifest cache exceeded its entry budget: {entries}"
        );
        assert!(
            bytes <= PAGED_MANIFEST_CACHE_MAX_BYTES,
            "manifest cache exceeded its byte budget: {bytes}"
        );
        clear_paged_manifest_cache();
        assert_eq!(paged_manifest_cache_stats(), (0, 0));
    }

    #[test]
    fn manifest_cache_reuses_verified_manifests_and_observes_rewrites() {
        clear_paged_manifest_cache();
        let mut store = InMemoryPageStore::new(4096);
        let rows = vec![StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1), Value::Text("alpha".to_string())],
        }];
        let chunks = encode_paged_table_chunks_from_rows(&rows, 4096).expect("encode chunks");
        let state = persist_paged_table(
            &mut store,
            PersistedTableState::default(),
            &chunks,
            rows.len(),
            false,
        )
        .expect("persist paged table");
        let first = read_cached_paged_table_manifest(&store, state).expect("first read");
        let second = read_cached_paged_table_manifest(&store, state).expect("cached read");
        assert!(
            Arc::ptr_eq(&first, &second),
            "repeated reads must reuse the decoded manifest"
        );
        assert_eq!(first.chunks.len(), 1);

        let more_rows = vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Text("alpha".to_string())],
            },
            StoredRow {
                row_id: 2,
                values: vec![Value::Int64(2), Value::Text("beta".to_string())],
            },
        ];
        let rewritten_chunks =
            encode_paged_table_chunks_from_rows(&more_rows, 4096).expect("encode rewritten");
        let rewritten = persist_paged_table(&mut store, state, &rewritten_chunks, 2, false)
            .expect("rewrite paged table");
        assert_ne!(rewritten.checksum, state.checksum);
        let third = read_cached_paged_table_manifest(&store, rewritten).expect("rewritten read");
        assert!(
            !Arc::ptr_eq(&first, &third),
            "a rewritten manifest must not be served from the previous cache entry"
        );
        assert_eq!(third.chunks.len(), 1);
        clear_paged_manifest_cache();
    }

    #[test]
    fn verify_persisted_table_state_rejects_empty_chunk_placeholders() {
        let mut store = InMemoryPageStore::new(4096);
        let manifest = PersistedPagedTableManifest {
            chunks: vec![PersistedTableChunkState {
                pointer: OverflowPointer {
                    head_page_id: 0,
                    logical_len: 0,
                    flags: 0,
                },
                checksum: 0,
                row_count: 0,
                tombstoned_row_ids: Vec::new(),
                overlay_pointer: None,
                overlay_checksum: None,
            }],
        };
        let manifest_payload = encode_paged_table_manifest_payload(&manifest).expect("manifest");
        let pointer = write_overflow(&mut store, &manifest_payload, CompressionMode::Never)
            .expect("write manifest")
            .with_table_paged_manifest(true);
        let state = PersistedTableState {
            pointer,
            checksum: crc32c_parts(&[manifest_payload.as_slice()]),
            row_count: 0,
            tail: OverflowTailInfo::default(),
            pk_index_root: None,
        };

        let error = verify_persisted_table_state(&store, state)
            .expect_err("empty chunk placeholders must be rejected");
        assert!(
            error.to_string().contains("empty placeholder"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn verify_persisted_table_state_accepts_canonical_empty_state() {
        let store = InMemoryPageStore::new(4096);
        assert!(
            matches!(
                verify_persisted_table_state(&store, PersistedTableState::default()),
                Ok(0)
            ),
            "canonical empty state must verify"
        );
    }
}
