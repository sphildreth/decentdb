//! Persisted secondary-index snapshots.
//!
//! A snapshot is an immutable, sorted run stored in ordinary pager pages:
//! a `TableBtree` directory maps small integer keys to chunk metadata, and each
//! chunk is an overflow payload containing `(encoded_key, row_ids)` entries.
//! Readers binary-search the directory and decode only the matching chunk, so
//! a cold point lookup never materializes the whole index in memory.

use crate::btree::table::{TableBtree, TableBtreeView, free_table_btree};
use crate::error::{DbError, Result};
use crate::record::overflow::{OverflowPointer, free_overflow, read_overflow, write_overflow};
use crate::record::value::Value;
use crate::storage::page::{PageId, PageStore};

use super::runtime_keys::RuntimeBtreeKeys;

const SNAPSHOT_MAGIC: &[u8; 8] = b"DDBSIDX1";
const SNAPSHOT_VERSION: u8 = 1;
const CHUNK_MAGIC: &[u8; 8] = b"DDBSCHK1";
const CHUNK_TARGET_ENTRIES: usize = 4096;

#[derive(Clone, Debug)]
pub(crate) struct PersistedIndexChunk {
    pub(crate) first_key: Vec<u8>,
    pub(crate) pointer: OverflowPointer,
    pub(crate) entry_count: u32,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PersistedIndexDirectory {
    pub(crate) chunks: Vec<PersistedIndexChunk>,
}

pub(crate) fn build_index_snapshot<S: PageStore>(
    store: &mut S,
    table_name: &str,
    index_name: &str,
    table_row_count: u64,
    table_checksum: u32,
    content_signature: u64,
    keys: &RuntimeBtreeKeys,
) -> Result<PageId> {
    let mut chunks = Vec::new();
    let mut pending: Vec<(Vec<u8>, Vec<i64>)> = Vec::new();
    let mut pending_entries = 0usize;
    let flush = |pending: &mut Vec<(Vec<u8>, Vec<i64>)>,
                 store: &mut S,
                 chunks: &mut Vec<PersistedIndexChunk>|
     -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let entry_count = if pending.len() > u32::MAX as usize {
            return Err(DbError::constraint(
                "index snapshot chunk has too many entries",
            ));
        } else {
            pending.len() as u32
        };
        let first_key = pending[0].0.clone();
        let payload = encode_chunk(pending)?;
        let pointer = write_overflow(
            store,
            &payload,
            crate::record::compression::CompressionMode::Never,
        )?;
        chunks.push(PersistedIndexChunk {
            first_key,
            pointer,
            entry_count,
        });
        pending.clear();
        Ok(())
    };
    keys.for_each_persistent_entry(&mut |key, row_ids| {
        if pending_entries >= CHUNK_TARGET_ENTRIES
            && pending
                .last()
                .is_some_and(|(last_key, _)| last_key.as_slice() != key.as_slice())
        {
            flush(&mut pending, store, &mut chunks)?;
            pending_entries = 0;
        }
        pending_entries += 1;
        pending.push((key, row_ids));
        Ok(())
    })?;
    flush(&mut pending, store, &mut chunks)?;

    let mut rows = Vec::with_capacity(chunks.len() + 1);
    rows.push(crate::btree::table::TableRow {
        row_id: 0,
        values: vec![Value::Blob(encode_metadata(
            table_name,
            index_name,
            table_row_count,
            table_checksum,
            content_signature,
            chunks.len(),
        )?)],
    });
    for (index, chunk) in chunks.iter().enumerate() {
        let metadata = encode_chunk_metadata(chunk);
        rows.push(crate::btree::table::TableRow {
            row_id: i64::try_from(index + 1)
                .map_err(|_| DbError::constraint("index snapshot has too many chunks"))?,
            values: vec![Value::Blob(metadata)],
        });
    }
    let mut tree = TableBtree::new(store);
    tree.replace_rows(&rows)?;
    tree.root_page_id()
        .ok_or_else(|| DbError::internal("persisted index snapshot directory has no root"))
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct IndexSnapshotMetadata {
    pub(crate) table_row_count: u64,
    pub(crate) table_checksum: u32,
}

pub(crate) fn load_index_metadata<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<IndexSnapshotMetadata> {
    let view = TableBtreeView::new(store, Some(root_page_id));
    let row = view
        .get_row(0)?
        .ok_or_else(|| DbError::corruption("persisted index is missing its metadata row"))?;
    let Some(Value::Blob(bytes)) = row.values.first() else {
        return Err(DbError::corruption(
            "persisted index metadata is not a blob",
        ));
    };
    let mut cursor = ByteCursor::new(bytes);
    if cursor.read_exact(8)? != SNAPSHOT_MAGIC {
        return Err(DbError::corruption("invalid persisted index magic"));
    }
    if cursor.read_u8()? != SNAPSHOT_VERSION {
        return Err(DbError::corruption("unsupported persisted index version"));
    }
    let _table_name = cursor.read_bytes()?;
    let _index_name = cursor.read_bytes()?;
    let table_row_count = u64::from_le_bytes(
        cursor
            .read_exact(8)?
            .try_into()
            .map_err(|_| DbError::corruption("truncated persisted index metadata"))?,
    );
    let table_checksum = u32::from_le_bytes(
        cursor
            .read_exact(4)?
            .try_into()
            .map_err(|_| DbError::corruption("truncated persisted index metadata"))?,
    );
    let _content_signature = u64::from_le_bytes(
        cursor
            .read_exact(8)?
            .try_into()
            .map_err(|_| DbError::corruption("truncated persisted index metadata"))?,
    );
    let _chunk_count = cursor.read_u32()?;
    Ok(IndexSnapshotMetadata {
        table_row_count,
        table_checksum,
    })
}

pub(crate) fn snapshot_matches_table(
    store: &impl PageStore,
    root_page_id: PageId,
    table_row_count: u64,
    table_checksum: u32,
) -> Result<bool> {
    let metadata = load_index_metadata(store, root_page_id)?;
    Ok(metadata.table_row_count == table_row_count && metadata.table_checksum == table_checksum)
}

pub(crate) fn load_index_directory<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<PersistedIndexDirectory> {
    let view = TableBtreeView::new(store, Some(root_page_id));
    let mut directory = PersistedIndexDirectory::default();
    let mut cursor = view.cursor_from_start()?;
    let mut first = true;
    while let Some(row) = cursor.next()? {
        if first {
            first = false;
            continue;
        }
        let Some(Value::Blob(bytes)) = row.values.first() else {
            return Err(DbError::corruption(
                "persisted index directory row is not a blob",
            ));
        };
        directory.chunks.push(decode_chunk_metadata(bytes)?);
    }
    Ok(directory)
}

pub(crate) fn lookup_index_row_ids<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    key: &[u8],
) -> Result<Vec<i64>> {
    let directory = load_index_directory(store, root_page_id)?;
    if directory.chunks.is_empty() {
        return Ok(Vec::new());
    }
    let position = directory
        .chunks
        .partition_point(|chunk| chunk.first_key.as_slice() <= key);
    let mut row_ids = Vec::new();
    let mut index = position.saturating_sub(1);
    while index < directory.chunks.len() {
        let chunk = &directory.chunks[index];
        let payload = read_overflow(store, chunk.pointer)?;
        let entries = decode_chunk(&payload)?;
        for (entry_key, ids) in entries {
            if entry_key == key {
                row_ids.extend(ids);
            } else if entry_key.as_slice() > key {
                return Ok(row_ids);
            }
        }
        index += 1;
        if index >= directory.chunks.len() || directory.chunks[index].first_key.as_slice() > key {
            break;
        }
    }
    Ok(row_ids)
}

pub(crate) fn free_index_snapshot<S: PageStore>(store: &mut S, root_page_id: PageId) -> Result<()> {
    if let Ok(directory) = load_index_directory(store, root_page_id) {
        for chunk in directory.chunks {
            if chunk.pointer.head_page_id != 0 {
                free_overflow(store, chunk.pointer.head_page_id)?;
            }
        }
    }
    free_table_btree(store, Some(root_page_id))
}

fn encode_metadata(
    table_name: &str,
    index_name: &str,
    table_row_count: u64,
    table_checksum: u32,
    content_signature: u64,
    chunk_count: usize,
) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    output.extend_from_slice(SNAPSHOT_MAGIC);
    output.push(SNAPSHOT_VERSION);
    encode_bytes(&mut output, table_name.as_bytes());
    encode_bytes(&mut output, index_name.as_bytes());
    output.extend_from_slice(&table_row_count.to_le_bytes());
    output.extend_from_slice(&table_checksum.to_le_bytes());
    output.extend_from_slice(&content_signature.to_le_bytes());
    output.extend_from_slice(
        &u32::try_from(chunk_count)
            .map_err(|_| DbError::constraint("index snapshot has too many chunks"))?
            .to_le_bytes(),
    );
    Ok(output)
}

fn encode_chunk_metadata(chunk: &PersistedIndexChunk) -> Vec<u8> {
    let mut output = Vec::new();
    encode_bytes(&mut output, &chunk.first_key);
    output.extend_from_slice(&chunk.pointer.head_page_id.to_le_bytes());
    output.extend_from_slice(&chunk.pointer.logical_len.to_le_bytes());
    output.push(chunk.pointer.flags);
    output.extend_from_slice(&chunk.entry_count.to_le_bytes());
    output
}

fn decode_chunk_metadata(bytes: &[u8]) -> Result<PersistedIndexChunk> {
    let mut cursor = ByteCursor::new(bytes);
    let first_key = cursor.read_bytes()?;
    let head_page_id = cursor.read_u32()?;
    let logical_len = cursor.read_u32()?;
    let flags = cursor.read_u8()?;
    let entry_count = cursor.read_u32()?;
    if head_page_id == 0 {
        return Err(DbError::corruption(
            "persisted index chunk has no page pointer",
        ));
    }
    Ok(PersistedIndexChunk {
        first_key,
        pointer: OverflowPointer {
            head_page_id,
            logical_len,
            flags,
        },
        entry_count,
    })
}

fn encode_chunk(entries: &[(Vec<u8>, Vec<i64>)]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    output.extend_from_slice(CHUNK_MAGIC);
    output.push(SNAPSHOT_VERSION);
    output.extend_from_slice(
        &u32::try_from(entries.len())
            .map_err(|_| DbError::constraint("index snapshot chunk has too many entries"))?
            .to_le_bytes(),
    );
    for (key, row_ids) in entries {
        encode_bytes(&mut output, key);
        output.extend_from_slice(
            &u32::try_from(row_ids.len())
                .map_err(|_| DbError::constraint("index posting has too many row ids"))?
                .to_le_bytes(),
        );
        for row_id in row_ids {
            output.extend_from_slice(&row_id.to_le_bytes());
        }
    }
    Ok(output)
}

fn decode_chunk(bytes: &[u8]) -> Result<Vec<(Vec<u8>, Vec<i64>)>> {
    let mut cursor = ByteCursor::new(bytes);
    if cursor.read_exact(8)? != CHUNK_MAGIC {
        return Err(DbError::corruption("invalid persisted index chunk magic"));
    }
    if cursor.read_u8()? != SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported persisted index chunk version",
        ));
    }
    let count = cursor.read_u32()?;
    let mut entries = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let key = cursor.read_bytes()?;
        let row_count = cursor.read_u32()?;
        let mut row_ids = Vec::with_capacity(row_count as usize);
        for _ in 0..row_count {
            let raw: [u8; 8] = cursor
                .read_exact(8)?
                .try_into()
                .map_err(|_| DbError::corruption("truncated persisted index posting"))?;
            row_ids.push(i64::from_le_bytes(raw));
        }
        entries.push((key, row_ids));
    }
    Ok(entries)
}

fn encode_bytes(output: &mut Vec<u8>, bytes: &[u8]) {
    output.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    output.extend_from_slice(bytes);
}

struct ByteCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| DbError::corruption("persisted index offset overflow"))?;
        let slice = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| DbError::corruption("truncated persisted index payload"))?;
        self.offset = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        let raw: [u8; 4] = self
            .read_exact(4)?
            .try_into()
            .map_err(|_| DbError::corruption("truncated persisted index payload"))?;
        Ok(u32::from_le_bytes(raw))
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>> {
        let len = usize::try_from(self.read_u32()?)
            .map_err(|_| DbError::corruption("persisted index length overflow"))?;
        Ok(self.read_exact(len)?.to_vec())
    }
}

pub(crate) fn validate_index_snapshot<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<bool> {
    let directory = load_index_directory(store, root_page_id)?;
    for chunk in directory.chunks {
        let payload = read_overflow(store, chunk.pointer)?;
        let entries = decode_chunk(&payload)?;
        if entries.len() != chunk.entry_count as usize {
            return Ok(false);
        }
    }
    Ok(true)
}
