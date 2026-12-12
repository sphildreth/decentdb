//! Persisted secondary-index snapshots.
//!
//! A snapshot is an immutable, sorted run stored in ordinary pager pages:
//! a `TableBtree` directory maps small integer keys to chunk metadata, and each
//! chunk is an overflow payload containing `(encoded_key, row_ids)` entries.
//! Readers binary-search the directory and decode only the matching chunk, so
//! a cold point lookup never materializes the whole index in memory.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use crate::btree::table::{TableBtree, TableBtreeView, free_table_btree};
use crate::error::{DbError, Result};
use crate::record::overflow::{OverflowPointer, free_overflow, read_overflow, write_overflow};
use crate::record::value::Value;
use crate::storage::page::{PageId, PageStore};

use super::runtime_keys::RuntimeBtreeKeys;

const SNAPSHOT_MAGIC: &[u8; 8] = b"DDBSIDX1";
/// Snapshot format version. Version 2 (DDB-101) guarantees that chunk entries
/// are stored in ascending encoded-key order so the directory can be
/// binary-searched. Version 1 snapshots streamed keys in runtime-container
/// order, which is hash-map order for sparse INT64 indexes; they are still
/// readable but need a linear chunk scan.
const SNAPSHOT_VERSION: u8 = 2;
const LEGACY_SNAPSHOT_VERSION: u8 = 1;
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
    /// Whether `chunks` (and each chunk's key run) are in ascending key order.
    pub(crate) keys_sorted: bool,
    /// Legacy version-1 snapshots do not promise ordering, but indexes backed
    /// by a sorted runtime container still wrote non-decreasing `first_key`s.
    /// This heuristic enables the binary-search path for them while keeping a
    /// full-scan fallback for genuinely unordered snapshots (DDB-109).
    pub(crate) first_keys_sorted: bool,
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
    let mut last_key: Vec<u8> = Vec::new();
    let mut has_last_key = false;
    keys.for_each_persistent_entry(&mut |key, row_ids| {
        // The snapshot directory binary-searches each chunk's first key, so a
        // non-monotonic stream would silently hide whole key ranges (DDB-101).
        if has_last_key && key.as_slice() <= last_key.as_slice() {
            return Err(DbError::internal(
                "persisted index snapshot keys must be strictly increasing",
            ));
        }
        has_last_key = true;
        last_key.clear();
        last_key.extend_from_slice(&key);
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
    /// Content hash of the index key set. Changes whenever the snapshot is
    /// rebuilt, so it also validates cached point-lookup results.
    pub(crate) content_signature: u64,
    /// Version-2 snapshots store keys in ascending order.
    pub(crate) keys_sorted: bool,
    pub(crate) chunk_count: u32,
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
    let version = cursor.read_u8()?;
    if version != SNAPSHOT_VERSION && version != LEGACY_SNAPSHOT_VERSION {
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
    let content_signature = u64::from_le_bytes(
        cursor
            .read_exact(8)?
            .try_into()
            .map_err(|_| DbError::corruption("truncated persisted index metadata"))?,
    );
    let chunk_count = cursor.read_u32()?;
    Ok(IndexSnapshotMetadata {
        table_row_count,
        table_checksum,
        content_signature,
        keys_sorted: version >= SNAPSHOT_VERSION,
        chunk_count,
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
    let metadata = load_index_metadata(store, root_page_id)?;
    let view = TableBtreeView::new(store, Some(root_page_id));
    let mut directory = PersistedIndexDirectory {
        chunks: Vec::new(),
        keys_sorted: metadata.keys_sorted,
        first_keys_sorted: false,
    };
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
    directory.first_keys_sorted = directory
        .chunks
        .windows(2)
        .all(|window| window[0].first_key <= window[1].first_key);
    Ok(directory)
}

/// Bounded cache of point-lookup results keyed by the immutable snapshot
/// identity. Warm multi-hop queries probe the same handful of unique keys over
/// and over; re-walking the directory B-tree for each probe dominates their
/// latency once table chunks are cached (DDB-107/DDB-109).
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct IndexLookupCacheKey {
    root_page_id: PageId,
    content_signature: u64,
    key: Vec<u8>,
}

#[derive(Debug, Default)]
struct IndexLookupCache {
    order: VecDeque<IndexLookupCacheKey>,
    entries: HashMap<IndexLookupCacheKey, Vec<i64>>,
}

const INDEX_LOOKUP_CACHE_MAX_ENTRIES: usize = 16_384;

static INDEX_LOOKUP_CACHE: OnceLock<Mutex<IndexLookupCache>> = OnceLock::new();

fn cached_index_lookup(key: &IndexLookupCacheKey) -> Option<Vec<i64>> {
    INDEX_LOOKUP_CACHE
        .get_or_init(|| Mutex::new(IndexLookupCache::default()))
        .lock()
        .ok()?
        .entries
        .get(key)
        .cloned()
}

fn cache_index_lookup(key: IndexLookupCacheKey, row_ids: &[i64]) {
    let Ok(mut cache) = INDEX_LOOKUP_CACHE
        .get_or_init(|| Mutex::new(IndexLookupCache::default()))
        .lock()
    else {
        return;
    };
    if cache.entries.contains_key(&key) {
        return;
    }
    while cache.order.len() >= INDEX_LOOKUP_CACHE_MAX_ENTRIES {
        let Some(evicted) = cache.order.pop_front() else {
            break;
        };
        cache.entries.remove(&evicted);
    }
    cache.order.push_back(key.clone());
    cache.entries.insert(key, row_ids.to_vec());
}

/// Adaptive cache of full chunk directories.
///
/// A single point lookup is cheaper with an O(log chunks) directory B-tree
/// walk, but a multi-hop join probes the same index thousands of times with
/// different keys. After a handful of probes the directory is materialised
/// once and subsequent probes binary-search it in memory (DDB-108/DDB-109).
#[derive(Debug)]
struct CachedIndexDirectory {
    content_signature: u64,
    directory: Arc<PersistedIndexDirectory>,
    last_used: u64,
}

#[derive(Debug, Default)]
struct IndexDirectoryCache {
    entries: HashMap<PageId, CachedIndexDirectory>,
    probe_counts: HashMap<PageId, (u64, u32)>,
    clock: u64,
    total_chunks: usize,
}

const INDEX_DIRECTORY_CACHE_MAX_ENTRIES: usize = 16;
const INDEX_DIRECTORY_CACHE_MAX_CHUNKS: usize = 150_000;
const INDEX_DIRECTORY_LOAD_PROBE_THRESHOLD: u32 = 8;

static INDEX_DIRECTORY_CACHE: OnceLock<Mutex<IndexDirectoryCache>> = OnceLock::new();

fn cached_index_directory(
    root_page_id: PageId,
    content_signature: u64,
) -> Option<Arc<PersistedIndexDirectory>> {
    let mut cache = INDEX_DIRECTORY_CACHE
        .get_or_init(|| Mutex::new(IndexDirectoryCache::default()))
        .lock()
        .ok()?;
    let directory = {
        let entry = cache.entries.get(&root_page_id)?;
        if entry.content_signature != content_signature {
            return None;
        }
        Arc::clone(&entry.directory)
    };
    cache.clock = cache.clock.wrapping_add(1);
    let clock = cache.clock;
    if let Some(entry) = cache.entries.get_mut(&root_page_id) {
        entry.last_used = clock;
    }
    Some(directory)
}

/// Counts a probe and reports whether the caller should materialise the
/// directory because this index is being probed repeatedly.
fn should_load_index_directory(root_page_id: PageId, content_signature: u64) -> bool {
    let Ok(mut cache) = INDEX_DIRECTORY_CACHE
        .get_or_init(|| Mutex::new(IndexDirectoryCache::default()))
        .lock()
    else {
        return false;
    };
    let count = match cache.probe_counts.get_mut(&root_page_id) {
        Some((signature, count)) if *signature == content_signature => {
            *count = count.saturating_add(1);
            *count
        }
        _ => {
            cache
                .probe_counts
                .insert(root_page_id, (content_signature, 1));
            1
        }
    };
    count >= INDEX_DIRECTORY_LOAD_PROBE_THRESHOLD
}

fn store_index_directory(
    root_page_id: PageId,
    content_signature: u64,
    directory: Arc<PersistedIndexDirectory>,
) {
    let Ok(mut cache) = INDEX_DIRECTORY_CACHE
        .get_or_init(|| Mutex::new(IndexDirectoryCache::default()))
        .lock()
    else {
        return;
    };
    cache.probe_counts.remove(&root_page_id);
    if let Some(previous) = cache.entries.remove(&root_page_id) {
        cache.total_chunks = cache
            .total_chunks
            .saturating_sub(previous.directory.chunks.len());
    }
    cache.total_chunks = cache.total_chunks.saturating_add(directory.chunks.len());
    cache.clock = cache.clock.wrapping_add(1);
    let last_used = cache.clock;
    cache.entries.insert(
        root_page_id,
        CachedIndexDirectory {
            content_signature,
            directory,
            last_used,
        },
    );
    while cache.entries.len() > INDEX_DIRECTORY_CACHE_MAX_ENTRIES
        || cache.total_chunks > INDEX_DIRECTORY_CACHE_MAX_CHUNKS
    {
        let Some(oldest) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(root, _)| *root)
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&oldest) {
            cache.total_chunks = cache
                .total_chunks
                .saturating_sub(removed.directory.chunks.len());
        }
    }
}

fn lookup_index_row_ids_in_directory<S: PageStore>(
    store: &S,
    directory: &PersistedIndexDirectory,
    key: &[u8],
) -> Result<Vec<i64>> {
    if directory.chunks.is_empty() {
        return Ok(Vec::new());
    }
    if !directory.keys_sorted {
        // Try the sorted layout first for legacy snapshots whose directory is
        // non-decreasing. If the key is not found, fall back to the exhaustive
        // scan so unordered version-1 snapshots stay correct.
        if directory.first_keys_sorted {
            let row_ids = lookup_index_row_ids_sorted_in_directory(store, directory, key)?;
            if !row_ids.is_empty() {
                return Ok(row_ids);
            }
        }
        return lookup_index_row_ids_unsorted(store, directory, key);
    }
    lookup_index_row_ids_sorted_in_directory(store, directory, key)
}

fn lookup_index_row_ids_sorted_in_directory<S: PageStore>(
    store: &S,
    directory: &PersistedIndexDirectory,
    key: &[u8],
) -> Result<Vec<i64>> {
    let mut index = directory
        .chunks
        .partition_point(|chunk| chunk.first_key.as_slice() < key)
        .saturating_sub(1);
    let mut row_ids = Vec::new();
    while index < directory.chunks.len() {
        let chunk = &directory.chunks[index];
        if chunk.first_key.as_slice() > key {
            break;
        }
        let payload = read_overflow(store, chunk.pointer)?;
        row_ids.extend(lookup_key_in_chunk_payload(&payload, key, true)?);
        index += 1;
    }
    Ok(row_ids)
}

/// Legacy (version-1) non-unique snapshots stream keys in hash-map order, so
/// locating one key means scanning every chunk. Multi-hop joins probe the same
/// legacy index with thousands of distinct keys; after a few probes we build a
/// compact `(encoded 8-byte key -> chunk ordinal)` map so subsequent probes are
/// O(log keys) instead of O(chunks) (DDB-108).
#[derive(Debug)]
struct LegacyKeyChunkMap {
    entries: Vec<([u8; 8], u32)>,
}

#[derive(Debug)]
struct CachedLegacyKeyChunkMap {
    content_signature: u64,
    map: Arc<LegacyKeyChunkMap>,
    last_used: u64,
}

#[derive(Debug, Default)]
struct LegacyKeyChunkMapCache {
    entries: HashMap<PageId, CachedLegacyKeyChunkMap>,
    probe_counts: HashMap<PageId, (u64, u32)>,
    clock: u64,
    total_keys: usize,
}

const LEGACY_KEY_CHUNK_MAP_MAX_KEYS: usize = 3_000_000;
const LEGACY_KEY_CHUNK_MAP_MAX_INDEXES: usize = 4;
const LEGACY_KEY_CHUNK_MAP_PROBE_THRESHOLD: u32 = 8;

static LEGACY_KEY_CHUNK_MAP_CACHE: OnceLock<Mutex<LegacyKeyChunkMapCache>> = OnceLock::new();

fn cached_legacy_key_chunk(
    root_page_id: PageId,
    content_signature: u64,
    key: &[u8],
) -> Option<u32> {
    if key.len() != 8 {
        return None;
    }
    let mut key_bytes = [0_u8; 8];
    key_bytes.copy_from_slice(key);
    let mut cache = LEGACY_KEY_CHUNK_MAP_CACHE
        .get_or_init(|| Mutex::new(LegacyKeyChunkMapCache::default()))
        .lock()
        .ok()?;
    let entry = cache.entries.get(&root_page_id)?;
    if entry.content_signature != content_signature {
        return None;
    }
    let map = Arc::clone(&entry.map);
    let found = map
        .entries
        .binary_search_by_key(&key_bytes, |(candidate, _)| *candidate)
        .ok()
        .map(|index| map.entries[index].1);
    if found.is_some() {
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        if let Some(entry) = cache.entries.get_mut(&root_page_id) {
            entry.last_used = clock;
        }
    }
    found
}

fn should_build_legacy_key_chunk_map(root_page_id: PageId, content_signature: u64) -> bool {
    let Ok(mut cache) = LEGACY_KEY_CHUNK_MAP_CACHE
        .get_or_init(|| Mutex::new(LegacyKeyChunkMapCache::default()))
        .lock()
    else {
        return false;
    };
    let count = match cache.probe_counts.get_mut(&root_page_id) {
        Some((signature, count)) if *signature == content_signature => {
            *count = count.saturating_add(1);
            *count
        }
        _ => {
            cache
                .probe_counts
                .insert(root_page_id, (content_signature, 1));
            1
        }
    };
    count >= LEGACY_KEY_CHUNK_MAP_PROBE_THRESHOLD
}

fn store_legacy_key_chunk_map(
    root_page_id: PageId,
    content_signature: u64,
    map: Arc<LegacyKeyChunkMap>,
) {
    let Ok(mut cache) = LEGACY_KEY_CHUNK_MAP_CACHE
        .get_or_init(|| Mutex::new(LegacyKeyChunkMapCache::default()))
        .lock()
    else {
        return;
    };
    cache.probe_counts.remove(&root_page_id);
    if let Some(previous) = cache.entries.remove(&root_page_id) {
        cache.total_keys = cache.total_keys.saturating_sub(previous.map.entries.len());
    }
    cache.total_keys = cache.total_keys.saturating_add(map.entries.len());
    cache.clock = cache.clock.wrapping_add(1);
    let last_used = cache.clock;
    cache.entries.insert(
        root_page_id,
        CachedLegacyKeyChunkMap {
            content_signature,
            map,
            last_used,
        },
    );
    while cache.entries.len() > LEGACY_KEY_CHUNK_MAP_MAX_INDEXES
        || cache.total_keys > LEGACY_KEY_CHUNK_MAP_MAX_KEYS
    {
        let Some(oldest) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(root, _)| *root)
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&oldest) {
            cache.total_keys = cache.total_keys.saturating_sub(removed.map.entries.len());
        }
    }
}

fn build_legacy_key_chunk_map(
    store: &impl PageStore,
    directory: &PersistedIndexDirectory,
) -> Result<Option<LegacyKeyChunkMap>> {
    let mut entries = Vec::new();
    for (chunk_index, chunk) in directory.chunks.iter().enumerate() {
        let chunk_index = u32::try_from(chunk_index)
            .map_err(|_| DbError::constraint("persisted index has too many chunks"))?;
        let payload = read_overflow(store, chunk.pointer)?;
        if !collect_i64_chunk_keys(&payload, chunk_index, &mut entries)? {
            return Ok(None);
        }
    }
    entries.sort_unstable_by_key(|(key, _)| *key);
    entries.dedup_by_key(|(key, _)| *key);
    Ok(Some(LegacyKeyChunkMap { entries }))
}

/// Collect the encoded keys of a chunk when every key is exactly 8 bytes.
/// Returns `false` for other key widths so the caller keeps the generic path.
fn collect_i64_chunk_keys(
    payload: &[u8],
    chunk_index: u32,
    out: &mut Vec<([u8; 8], u32)>,
) -> Result<bool> {
    let mut cursor = ByteCursor::new(payload);
    if cursor.read_exact(8)? != CHUNK_MAGIC {
        return Err(DbError::corruption("invalid persisted index chunk magic"));
    }
    let version = cursor.read_u8()?;
    if version != SNAPSHOT_VERSION && version != LEGACY_SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported persisted index chunk version",
        ));
    }
    let count = cursor.read_u32()?;
    for _ in 0..count {
        let entry_key = cursor.read_bytes_slice()?;
        let row_count = cursor.read_u32()? as usize;
        let byte_len = row_count
            .checked_mul(std::mem::size_of::<i64>())
            .ok_or_else(|| DbError::corruption("persisted index posting length overflow"))?;
        cursor.read_exact(byte_len)?;
        let Ok(key) = <[u8; 8]>::try_from(entry_key) else {
            return Ok(false);
        };
        out.push((key, chunk_index));
    }
    Ok(true)
}

pub(crate) fn lookup_index_row_ids<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    key: &[u8],
) -> Result<Vec<i64>> {
    let metadata = load_index_metadata(store, root_page_id)?;
    if metadata.chunk_count == 0 {
        return Ok(Vec::new());
    }
    let cache_key = IndexLookupCacheKey {
        root_page_id,
        content_signature: metadata.content_signature,
        key: key.to_vec(),
    };
    if let Some(row_ids) = cached_index_lookup(&cache_key) {
        return Ok(row_ids);
    }
    if let Some(directory) = cached_index_directory(root_page_id, metadata.content_signature) {
        let row_ids = lookup_index_row_ids_in_directory(store, &directory, key)?;
        cache_index_lookup(cache_key, &row_ids);
        return Ok(row_ids);
    }
    if !metadata.keys_sorted {
        if key.len() == 8 {
            if let Some(chunk_index) =
                cached_legacy_key_chunk(root_page_id, metadata.content_signature, key)
                && let Some(directory) =
                    cached_index_directory(root_page_id, metadata.content_signature)
                && let Some(chunk) = directory.chunks.get(chunk_index as usize)
            {
                let payload = read_overflow(store, chunk.pointer)?;
                let row_ids = lookup_key_in_chunk_payload(&payload, key, false)?;
                cache_index_lookup(cache_key, &row_ids);
                return Ok(row_ids);
            }
            if should_build_legacy_key_chunk_map(root_page_id, metadata.content_signature) {
                let directory = Arc::new(load_index_directory(store, root_page_id)?);
                if let Some(map) = build_legacy_key_chunk_map(store, &directory)? {
                    store_index_directory(
                        root_page_id,
                        metadata.content_signature,
                        Arc::clone(&directory),
                    );
                    store_legacy_key_chunk_map(
                        root_page_id,
                        metadata.content_signature,
                        Arc::new(map),
                    );
                    if let Some(chunk_index) =
                        cached_legacy_key_chunk(root_page_id, metadata.content_signature, key)
                        && let Some(chunk) = directory.chunks.get(chunk_index as usize)
                    {
                        let payload = read_overflow(store, chunk.pointer)?;
                        let row_ids = lookup_key_in_chunk_payload(&payload, key, false)?;
                        cache_index_lookup(cache_key, &row_ids);
                        return Ok(row_ids);
                    }
                }
            }
        }
        let directory = load_index_directory(store, root_page_id)?;
        let row_ids = lookup_index_row_ids_in_directory(store, &directory, key)?;
        cache_index_lookup(cache_key, &row_ids);
        return Ok(row_ids);
    }
    if should_load_index_directory(root_page_id, metadata.content_signature) {
        let directory = Arc::new(load_index_directory(store, root_page_id)?);
        store_index_directory(
            root_page_id,
            metadata.content_signature,
            Arc::clone(&directory),
        );
        let row_ids = lookup_index_row_ids_in_directory(store, &directory, key)?;
        cache_index_lookup(cache_key, &row_ids);
        return Ok(row_ids);
    }
    // The directory is itself a `TableBtree` keyed by chunk ordinal, so the
    // first key at or after `key` can be located with O(log chunks) row reads
    // instead of materializing every chunk descriptor. Cold lookups then touch
    // a handful of directory pages plus the matching chunk (DDB-109).
    let view = TableBtreeView::new(store, Some(root_page_id));
    let chunk_count = metadata.chunk_count as usize;
    let mut low = 0usize;
    let mut high = chunk_count;
    while low < high {
        let mid = low + (high - low) / 2;
        let chunk = read_directory_chunk(&view, mid)?;
        if chunk.first_key.as_slice() < key {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    let mut index = low.saturating_sub(1);
    let mut row_ids = Vec::new();
    while index < chunk_count {
        let chunk = read_directory_chunk(&view, index)?;
        if chunk.first_key.as_slice() > key {
            break;
        }
        let payload = read_overflow(store, chunk.pointer)?;
        row_ids.extend(lookup_key_in_chunk_payload(&payload, key, true)?);
        index += 1;
    }
    cache_index_lookup(cache_key, &row_ids);
    Ok(row_ids)
}

fn read_directory_chunk<S: PageStore>(
    view: &TableBtreeView<'_, S>,
    chunk_index: usize,
) -> Result<PersistedIndexChunk> {
    let row_id = i64::try_from(chunk_index + 1)
        .map_err(|_| DbError::corruption("persisted index directory index overflow"))?;
    let row = view.get_row(row_id)?.ok_or_else(|| {
        DbError::corruption("persisted index directory is missing a chunk descriptor")
    })?;
    let Some(Value::Blob(bytes)) = row.values.first() else {
        return Err(DbError::corruption(
            "persisted index directory row is not a blob",
        ));
    };
    decode_chunk_metadata(bytes)
}

fn lookup_index_row_ids_unsorted<S: PageStore>(
    store: &S,
    directory: &PersistedIndexDirectory,
    key: &[u8],
) -> Result<Vec<i64>> {
    if directory.chunks.is_empty() {
        return Ok(Vec::new());
    }
    // Legacy (version 1) snapshots streamed keys in runtime-container order,
    // which is hash-map order for sparse INT64 indexes. Try the chunk the
    // directory points at first: for the many version-1 snapshots that
    // happened to be sorted (encoded TEXT/UUID and dense INT64 indexes) this
    // stays a single-chunk lookup. If the key is not there, scan every other
    // chunk so unsorted snapshots stay correct; the next ANALYZE/CREATE INDEX
    // rewrites them in version-2 order. A writer never splits one key's
    // postings across chunks, so a match in any chunk is complete.
    let candidate = directory
        .chunks
        .partition_point(|chunk| chunk.first_key.as_slice() <= key)
        .saturating_sub(1);
    if let Some(chunk) = directory.chunks.get(candidate)
        && let Some(row_ids) = lookup_key_in_chunk(store, chunk, key)?
    {
        return Ok(row_ids);
    }
    let mut row_ids = Vec::new();
    for (index, chunk) in directory.chunks.iter().enumerate() {
        if index == candidate {
            continue;
        }
        if let Some(ids) = lookup_key_in_chunk(store, chunk, key)? {
            row_ids.extend(ids);
        }
    }
    Ok(row_ids)
}

/// Return the row ids for every snapshot entry whose encoded key falls inside
/// `[lower, upper]`, with each bound's inclusivity supplied by the caller.
pub(crate) fn lookup_index_row_ids_in_range<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    lower: Option<(&[u8], bool)>,
    upper: Option<(&[u8], bool)>,
) -> Result<Vec<i64>> {
    let directory = load_index_directory(store, root_page_id)?;
    let mut row_ids = Vec::new();
    if directory.chunks.is_empty() {
        return Ok(row_ids);
    }
    let in_lower = |key: &[u8]| match lower {
        Some((bound, inclusive)) => {
            if inclusive {
                key >= bound
            } else {
                key > bound
            }
        }
        None => true,
    };
    let below_upper = |key: &[u8]| match upper {
        Some((bound, inclusive)) => {
            if inclusive {
                key <= bound
            } else {
                key < bound
            }
        }
        None => true,
    };
    if !directory.keys_sorted {
        // Legacy version 1 snapshots have no reliable global ordering.
        for chunk in &directory.chunks {
            let payload = read_overflow(store, chunk.pointer)?;
            for (entry_key, ids) in decode_chunk(&payload)? {
                if in_lower(entry_key.as_slice()) && below_upper(entry_key.as_slice()) {
                    row_ids.extend(ids);
                }
            }
        }
        return Ok(row_ids);
    }
    let start = match lower {
        Some((bound, _)) => directory
            .chunks
            .partition_point(|chunk| chunk.first_key.as_slice() < bound)
            .saturating_sub(1),
        None => 0,
    };
    for chunk in &directory.chunks[start..] {
        if let Some((bound, inclusive)) = upper {
            let beyond = if inclusive {
                chunk.first_key.as_slice() > bound
            } else {
                chunk.first_key.as_slice() >= bound
            };
            if beyond {
                break;
            }
        }
        let payload = read_overflow(store, chunk.pointer)?;
        let mut passed_upper = false;
        for (entry_key, ids) in decode_chunk(&payload)? {
            if !below_upper(entry_key.as_slice()) {
                passed_upper = true;
                break;
            }
            if in_lower(entry_key.as_slice()) {
                row_ids.extend(ids);
            }
        }
        if passed_upper {
            break;
        }
    }
    Ok(row_ids)
}

/// Return the row ids for every snapshot entry whose encoded key starts with
/// `prefix`. Used for expression/text prefix `LIKE` and composite leading-key
/// equality.
pub(crate) fn lookup_index_row_ids_with_prefix<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    prefix: &[u8],
) -> Result<Vec<i64>> {
    match prefix_successor(prefix) {
        Some(upper) => lookup_index_row_ids_in_range(
            store,
            root_page_id,
            Some((prefix, true)),
            Some((upper.as_slice(), false)),
        ),
        None => lookup_index_row_ids_in_range(store, root_page_id, Some((prefix, true)), None),
    }
}

/// Lexicographic successor of a byte prefix: the smallest byte string greater
/// than every string that starts with `prefix`.
fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.last_mut() {
        if *last == u8::MAX {
            end.pop();
        } else {
            *last = last.saturating_add(1);
            return Some(end);
        }
    }
    None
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

fn lookup_key_in_chunk<S: PageStore>(
    store: &S,
    chunk: &PersistedIndexChunk,
    key: &[u8],
) -> Result<Option<Vec<i64>>> {
    let payload = read_overflow(store, chunk.pointer)?;
    let row_ids = lookup_key_in_chunk_payload(&payload, key, false)?;
    Ok((!row_ids.is_empty()).then_some(row_ids))
}

/// Scan one encoded chunk for `key` without materialising every entry.
/// `decode_chunk` allocates a `Vec` of keys and postings; a multi-hop join
/// probes thousands of keys, so this allocation-free early-exit scan is the hot
/// path (DDB-108).
fn lookup_key_in_chunk_payload(payload: &[u8], key: &[u8], keys_sorted: bool) -> Result<Vec<i64>> {
    let mut cursor = ByteCursor::new(payload);
    if cursor.read_exact(8)? != CHUNK_MAGIC {
        return Err(DbError::corruption("invalid persisted index chunk magic"));
    }
    let version = cursor.read_u8()?;
    if version != SNAPSHOT_VERSION && version != LEGACY_SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported persisted index chunk version",
        ));
    }
    let count = cursor.read_u32()?;
    let mut row_ids = Vec::new();
    for _ in 0..count {
        let entry_key = cursor.read_bytes_slice()?;
        let row_count = cursor.read_u32()? as usize;
        let byte_len = row_count
            .checked_mul(std::mem::size_of::<i64>())
            .ok_or_else(|| DbError::corruption("persisted index posting length overflow"))?;
        let bytes = cursor.read_exact(byte_len)?;
        match entry_key.cmp(key) {
            std::cmp::Ordering::Equal => {
                let (postings, remainder) = bytes.as_chunks::<8>();
                if !remainder.is_empty() {
                    return Err(DbError::corruption("truncated persisted index posting"));
                }
                for raw in postings {
                    row_ids.push(i64::from_le_bytes(*raw));
                }
            }
            // Legacy version-1 snapshots stream keys in runtime-container
            // order, not sorted order, so a greater key cannot terminate the
            // scan (DDB-108).
            std::cmp::Ordering::Greater if keys_sorted => break,
            _ => {}
        }
    }
    Ok(row_ids)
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
    let version = cursor.read_u8()?;
    if version != SNAPSHOT_VERSION && version != LEGACY_SNAPSHOT_VERSION {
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
        Ok(self.read_bytes_slice()?.to_vec())
    }

    fn read_bytes_slice(&mut self) -> Result<&'a [u8]> {
        let len = usize::try_from(self.read_u32()?)
            .map_err(|_| DbError::corruption("persisted index length overflow"))?;
        self.read_exact(len)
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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use crate::exec::runtime_keys::NonUniqueInt64Keys;
    use crate::record::key::encode_runtime_index_key;
    use crate::storage::page::InMemoryPageStore;

    use super::*;

    #[test]
    fn chunk_key_scan_matches_full_decode() {
        let entries = vec![
            (b"alpha".to_vec(), vec![1_i64, 9]),
            (b"beta".to_vec(), vec![2, 3]),
            (b"gamma".to_vec(), vec![4]),
        ];
        let payload = encode_chunk(&entries).expect("encode chunk");
        assert_eq!(
            lookup_key_in_chunk_payload(&payload, b"alpha", true).expect("alpha"),
            vec![1, 9]
        );
        assert_eq!(
            lookup_key_in_chunk_payload(&payload, b"beta", true).expect("beta"),
            vec![2, 3]
        );
        assert_eq!(
            lookup_key_in_chunk_payload(&payload, b"gamma", true).expect("gamma"),
            vec![4]
        );
        assert!(
            lookup_key_in_chunk_payload(&payload, b"delta", true)
                .expect("missing")
                .is_empty()
        );
        assert!(
            lookup_key_in_chunk_payload(&payload, b"zeta", true)
                .expect("past end")
                .is_empty()
        );

        let many: Vec<i64> = (0..10_000).collect();
        let payload = encode_chunk(&[(b"hot".to_vec(), many.clone())]).expect("encode hot");
        assert_eq!(
            lookup_key_in_chunk_payload(&payload, b"hot", true).expect("hot"),
            many
        );
    }

    #[test]
    fn multi_chunk_point_lookups_match_every_posted_key() {
        let mut keys = NonUniqueInt64Keys::new();
        let mut expected: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        for row_id in 1..=10_000_i64 {
            keys.insert_row_id(row_id, row_id);
            expected.entry(row_id).or_default().push(row_id);
        }
        let mut hot = Vec::new();
        for row_id in 100_000..102_000_i64 {
            keys.insert_row_id(0, row_id);
            hot.push(row_id);
        }
        expected.insert(0, hot);
        let runtime = RuntimeBtreeKeys::NonUniqueInt64(Arc::new(keys), BTreeSet::new());
        let mut store = InMemoryPageStore::new(4096);
        let root = build_index_snapshot(&mut store, "t", "idx_t_key", 12_000, 0, 0, &runtime)
            .expect("build snapshot");
        let metadata = load_index_metadata(&store, root).expect("metadata");
        assert!(
            metadata.chunk_count >= 3,
            "expected a multi-chunk snapshot, got {} chunks",
            metadata.chunk_count
        );
        for (key, row_ids) in expected {
            let encoded = encode_runtime_index_key(&Value::Int64(key)).expect("encode key");
            let found = lookup_index_row_ids(&store, root, encoded.as_slice()).expect("lookup");
            assert_eq!(found, row_ids, "key {key}");
        }

        // Legacy version-1 snapshots do not set the sorted flag, but sorted
        // runtime containers still produce a non-decreasing directory. The
        // heuristic must return the same postings as the full scan.
        let mut legacy_sorted = load_index_directory(&store, root).expect("directory");
        assert!(legacy_sorted.first_keys_sorted);
        legacy_sorted.keys_sorted = false;
        for key in [0_i64, 1, 4_097, 5_000, 7_777, 9_999] {
            let encoded = encode_runtime_index_key(&Value::Int64(key)).expect("encode key");
            let expected = lookup_index_row_ids(&store, root, encoded.as_slice()).expect("lookup");
            let found =
                lookup_index_row_ids_in_directory(&store, &legacy_sorted, encoded.as_slice())
                    .expect("legacy sorted lookup");
            assert_eq!(found, expected, "legacy sorted key {key}");
        }

        // A genuinely unordered legacy directory must fall back to the
        // exhaustive chunk scan instead of trusting first-key ordering.
        let mut legacy_unsorted = load_index_directory(&store, root).expect("directory");
        legacy_unsorted.keys_sorted = false;
        legacy_unsorted.first_keys_sorted = false;
        legacy_unsorted.chunks.reverse();
        for key in [0_i64, 1, 4_097, 9_999] {
            let encoded = encode_runtime_index_key(&Value::Int64(key)).expect("encode key");
            let expected = lookup_index_row_ids(&store, root, encoded.as_slice()).expect("lookup");
            let found =
                lookup_index_row_ids_in_directory(&store, &legacy_unsorted, encoded.as_slice())
                    .expect("legacy unsorted lookup");
            assert_eq!(found, expected, "legacy unsorted key {key}");
        }
    }
}
