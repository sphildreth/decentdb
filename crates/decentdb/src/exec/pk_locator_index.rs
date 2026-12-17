//! Incremental maintenance of the paged-table primary-key locator map.
//!
//! The locator map maps encoded row ids to row locators in the chunked table
//! payload. It can be rebuilt from every chunk, but the foundation for native
//! table storage needs update cost proportional to changed chunks. This helper
//! reuses the existing locator encoding and updates only chunks whose persisted
//! identity changed. Stale entries for deleted rows are intentionally left for
//! table visibility checks and a later compaction pass.

use std::collections::BTreeMap;

use crate::btree::incremental::IncrementalBtree;
use crate::btree::write::Btree;
use crate::error::Result;
use crate::storage::page::PageId;

use super::{
    TablePageManifestChunk, append_paged_row_locator_entries,
    build_paged_row_locator_entries_from_chunk_payloads,
};

fn chunk_identity_matches(
    previous: &TablePageManifestChunk,
    current: &TablePageManifestChunk,
) -> bool {
    previous.pointer == current.pointer
        && previous.checksum == current.checksum
        && previous.row_count == current.row_count
        && previous.overlay_pointer == current.overlay_pointer
        && previous.overlay_checksum == current.overlay_checksum
        && previous.tombstoned_row_ids == current.tombstoned_row_ids
}

fn append_chunk_locator_entries(
    entries: &mut BTreeMap<u64, Vec<u8>>,
    chunk: &TablePageManifestChunk,
    chunk_index: usize,
) -> Result<()> {
    let chunk_index = u32::try_from(chunk_index)
        .map_err(|_| crate::error::DbError::constraint("table chunk index exceeds u32"))?;
    let tombstones = chunk
        .tombstoned_row_ids
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    append_paged_row_locator_entries(
        entries,
        chunk.payload.as_slice(),
        chunk_index,
        false,
        &tombstones,
    )?;
    if let Some(overlay) = chunk.overlay_payload.as_deref() {
        append_paged_row_locator_entries(
            entries,
            overlay,
            chunk_index,
            true,
            &std::collections::BTreeSet::new(),
        )?;
    }
    Ok(())
}

/// Adds only newly appended chunks to an existing locator root.
///
/// The caller knows the old chunk count and that no existing chunk changed.
/// This avoids reading or comparing the previous chunk payloads on an append
/// commit.
pub(crate) fn append_chunks_to_paged_row_locator_index<S: crate::storage::page::PageStore>(
    store: &mut S,
    previous_root: PageId,
    first_chunk_index: usize,
    appended: &[super::EncodedPagedTableChunk],
) -> Result<Option<PageId>> {
    let mut tree = IncrementalBtree::with_root(store, Some(previous_root));
    for (offset, chunk) in appended.iter().enumerate() {
        let chunk_index = u32::try_from(first_chunk_index + offset)
            .map_err(|_| crate::error::DbError::constraint("table chunk index exceeds u32"))?;
        let mut entries = BTreeMap::new();
        append_paged_row_locator_entries(
            &mut entries,
            &chunk.payload,
            chunk_index,
            false,
            &std::collections::BTreeSet::new(),
        )?;
        for (key, value) in entries {
            tree.insert(key, value)?;
        }
    }
    Ok(tree.root_page_id())
}

/// Updates `previous_root` with the rows of every chunk whose metadata changed.
///
/// A missing root is bulk-built from all rows. Existing roots are opened with
/// the incremental B-tree and receive inserts/replacements only; this helper
/// never frees the old root because an incremental root may still reference it.
pub(crate) fn update_paged_row_locator_index<S: crate::storage::page::PageStore>(
    store: &mut S,
    previous_chunks: Option<&[TablePageManifestChunk]>,
    new_chunks: &[TablePageManifestChunk],
    previous_root: Option<PageId>,
) -> Result<Option<PageId>> {
    let Some(previous_root) = previous_root else {
        let entries = build_paged_row_locator_entries_from_chunk_payloads(new_chunks)?;
        if entries.is_empty() {
            return Ok(None);
        }
        let mut tree = Btree::new(&mut *store);
        tree.replace_entries(entries)?;
        return Ok(tree.root_page_id());
    };

    let mut tree = IncrementalBtree::with_root(&mut *store, Some(previous_root));
    for (chunk_index, chunk) in new_chunks.iter().enumerate() {
        let unchanged = previous_chunks
            .and_then(|previous| previous.get(chunk_index))
            .is_some_and(|previous| chunk_identity_matches(previous, chunk));
        if unchanged {
            continue;
        }
        let mut entries = BTreeMap::new();
        append_chunk_locator_entries(&mut entries, chunk, chunk_index)?;
        for (key, value) in entries {
            tree.insert(key, value)?;
        }
    }
    Ok(tree.root_page_id())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::update_paged_row_locator_index;
    use crate::Value;
    use crate::btree::incremental::IncrementalBtree;
    use crate::error::Result;
    use crate::exec::{
        StoredRow, TablePageManifestChunk, build_paged_row_locator_entries_from_chunk_payloads,
        codec::encode_paged_table_chunks_from_rows,
    };
    use crate::record::overflow::OverflowPointer;
    use crate::storage::page::InMemoryPageStore;

    fn rows(start: i64, count: i64) -> Vec<StoredRow> {
        (start..start + count)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text(format!("row-{row_id}"))],
            })
            .collect()
    }

    fn chunks(
        rows: &[StoredRow],
        first_pointer: u32,
        page_size: u32,
    ) -> Result<Vec<TablePageManifestChunk>> {
        let encoded = encode_paged_table_chunks_from_rows(rows, page_size)?;
        Ok(encoded
            .into_iter()
            .enumerate()
            .map(|(index, chunk)| TablePageManifestChunk {
                pointer: OverflowPointer {
                    head_page_id: first_pointer + index as u32,
                    logical_len: chunk.payload.len() as u32,
                    flags: 0,
                },
                checksum: chunk.checksum,
                row_count: chunk.row_count,
                payload: Arc::new(chunk.payload),
                tombstoned_row_ids: Arc::new(Default::default()),
                overlay_pointer: None,
                overlay_checksum: None,
                overlay_payload: None,
            })
            .collect())
    }

    fn assert_matches(
        root: Option<u32>,
        store: &mut InMemoryPageStore,
        chunks: &[TablePageManifestChunk],
    ) -> Result<()> {
        let expected = build_paged_row_locator_entries_from_chunk_payloads(chunks)?;
        let tree = IncrementalBtree::with_root(store, root);
        for (key, value) in expected {
            assert_eq!(tree.get(key)?.as_deref(), Some(value.as_slice()));
        }
        Ok(())
    }

    #[test]
    fn initial_build_and_changed_chunk_updates_match_rebuilt_reference() -> Result<()> {
        let page_size = 256;
        let mut store = InMemoryPageStore::new(page_size);
        let input = rows(1, 400);
        let previous = chunks(&input, 100, page_size)?;
        let root = update_paged_row_locator_index(&mut store, None, &previous, None)?;
        assert_matches(root, &mut store, &previous)?;

        let mut updated = input;
        updated[200].values[1] = Value::Text("changed".to_string());
        updated.push(StoredRow {
            row_id: 401,
            values: vec![Value::Int64(401), Value::Text("new".to_string())],
        });
        let current = chunks(&updated, 500, page_size)?;
        let root = update_paged_row_locator_index(&mut store, Some(&previous), &current, root)?;
        assert_matches(root, &mut store, &current)?;
        Ok(())
    }
}
