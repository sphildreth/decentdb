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
use crate::record::overflow::{
    OverflowPointer, free_overflow, read_overflow, read_overflow_into, write_overflow,
};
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
    /// Immutable identity of the snapshot this directory was loaded from.
    /// Together with the chunk ordinal it keys the decoded-chunk cache
    /// (DDB-112).
    pub(crate) root_page_id: PageId,
    pub(crate) content_signature: u64,
}

/// Streaming writer for a persisted index snapshot directory.
///
/// Entries must be appended in strictly increasing encoded-key order. The
/// writer batches entries into overflow chunks and writes the directory
/// `TableBtree` at [`Self::finish`]. It never holds more than one chunk's worth
/// of entries in memory, so external merge-sort builders can stream an entire
/// index into persisted pages with bounded memory (DDB-114).
pub(crate) struct IndexSnapshotWriter<'a, S: PageStore> {
    store: &'a mut S,
    chunks: Vec<PersistedIndexChunk>,
    pending: Vec<(Vec<u8>, Vec<i64>)>,
    last_key: Vec<u8>,
    has_last_key: bool,
}

impl<'a, S: PageStore> IndexSnapshotWriter<'a, S> {
    pub(crate) fn new(store: &'a mut S) -> Self {
        Self {
            store,
            chunks: Vec::new(),
            pending: Vec::new(),
            last_key: Vec::new(),
            has_last_key: false,
        }
    }

    pub(crate) fn append(&mut self, key: Vec<u8>, row_ids: Vec<i64>) -> Result<()> {
        // The snapshot directory binary-searches each chunk's first key, so a
        // non-monotonic stream would silently hide whole key ranges (DDB-101).
        if self.has_last_key && key.as_slice() <= self.last_key.as_slice() {
            return Err(DbError::internal(
                "persisted index snapshot keys must be strictly increasing",
            ));
        }
        self.has_last_key = true;
        self.last_key.clear();
        self.last_key.extend_from_slice(&key);
        if self.pending.len() >= CHUNK_TARGET_ENTRIES
            && self
                .pending
                .last()
                .is_some_and(|(last_key, _)| last_key.as_slice() != key.as_slice())
        {
            self.flush_chunk()?;
        }
        self.pending.push((key, row_ids));
        Ok(())
    }

    fn flush_chunk(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let entry_count = u32::try_from(self.pending.len())
            .map_err(|_| DbError::constraint("index snapshot chunk has too many entries"))?;
        let first_key = self.pending[0].0.clone();
        let payload = encode_chunk(&self.pending)?;
        let pointer = write_overflow(
            self.store,
            &payload,
            crate::record::compression::CompressionMode::Never,
        )?;
        self.chunks.push(PersistedIndexChunk {
            first_key,
            pointer,
            entry_count,
        });
        self.pending.clear();
        Ok(())
    }

    pub(crate) fn finish(
        mut self,
        table_name: &str,
        index_name: &str,
        table_row_count: u64,
        table_checksum: u32,
        content_signature: u64,
    ) -> Result<PageId> {
        self.flush_chunk()?;
        let mut rows = Vec::with_capacity(self.chunks.len() + 1);
        rows.push(crate::btree::table::TableRow {
            row_id: 0,
            values: vec![Value::Blob(encode_metadata(
                table_name,
                index_name,
                table_row_count,
                table_checksum,
                content_signature,
                self.chunks.len(),
            )?)],
        });
        for (index, chunk) in self.chunks.iter().enumerate() {
            let metadata = encode_chunk_metadata(chunk);
            rows.push(crate::btree::table::TableRow {
                row_id: i64::try_from(index + 1)
                    .map_err(|_| DbError::constraint("index snapshot has too many chunks"))?,
                values: vec![Value::Blob(metadata)],
            });
        }
        let mut tree = TableBtree::new(self.store);
        tree.replace_rows(&rows)?;
        tree.root_page_id()
            .ok_or_else(|| DbError::internal("persisted index snapshot directory has no root"))
    }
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
    let mut writer = IndexSnapshotWriter::new(store);
    keys.for_each_persistent_entry(&mut |key, row_ids| writer.append(key, row_ids))?;
    writer.finish(
        table_name,
        index_name,
        table_row_count,
        table_checksum,
        content_signature,
    )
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

/// Load the snapshot metadata and report whether it still describes
/// `(table_row_count, table_checksum)`.
///
/// Point-lookup fast paths need both facts. Returning the already-decoded
/// metadata lets them skip a second directory B-tree read of the metadata row
/// for the subsequent key lookup (DDB-112).
pub(crate) fn load_matching_index_metadata<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    table_row_count: u64,
    table_checksum: u32,
) -> Result<Option<IndexSnapshotMetadata>> {
    let metadata = load_index_metadata(store, root_page_id)?;
    if metadata.table_row_count == table_row_count && metadata.table_checksum == table_checksum {
        Ok(Some(metadata))
    } else {
        Ok(None)
    }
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
        root_page_id,
        content_signature: metadata.content_signature,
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

/// Streams a persisted chunk snapshot and returns
/// `(entry_count, distinct_key_count)`.
///
/// Chunk metadata already records how many distinct keys each chunk holds, so
/// the distinct count is free. The entry count additionally requires the
/// per-key posting lengths, which are read from the chunk payload without
/// decoding the row ids themselves. `ANALYZE` uses this to refresh catalog
/// statistics from an existing snapshot instead of rebuilding it or
/// materializing the base table (DDB-123).
pub(crate) fn snapshot_entry_and_distinct_key_counts<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<(u64, u64)> {
    let directory = load_index_directory(store, root_page_id)?;
    let mut entry_count = 0_u64;
    let mut distinct_key_count = 0_u64;
    let mut payload = Vec::new();
    for chunk in &directory.chunks {
        distinct_key_count = distinct_key_count.saturating_add(u64::from(chunk.entry_count));
        read_overflow_into(store, chunk.pointer, &mut payload)?;
        let mut cursor = ByteCursor::new(&payload);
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
            let _key = cursor.read_bytes_slice()?;
            let row_count = cursor.read_u32()?;
            entry_count = entry_count.saturating_add(u64::from(row_count));
            let row_bytes = usize::try_from(row_count)
                .ok()
                .and_then(|count| count.checked_mul(std::mem::size_of::<i64>()))
                .ok_or_else(|| DbError::corruption("persisted index posting length overflow"))?;
            let _row_ids = cursor.read_exact(row_bytes)?;
        }
    }
    Ok((entry_count, distinct_key_count))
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
    entries: HashMap<IndexLookupCacheKey, (Vec<i64>, usize)>,
    bytes: usize,
}

const INDEX_LOOKUP_CACHE_MAX_ENTRIES: usize = 16_384;
/// High-fan-out keys can post thousands of row ids; bound the cache by
/// estimated bytes so a hot `WHERE col = $1` cannot grow it without limit.
const INDEX_LOOKUP_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;

static INDEX_LOOKUP_CACHE: OnceLock<Mutex<IndexLookupCache>> = OnceLock::new();

fn estimated_index_lookup_bytes(key: &IndexLookupCacheKey, row_ids: &[i64]) -> usize {
    std::mem::size_of::<IndexLookupCacheKey>()
        .saturating_add(key.key.len())
        .saturating_add(row_ids.len().saturating_mul(std::mem::size_of::<i64>()))
}

fn cached_index_lookup(key: &IndexLookupCacheKey) -> Option<Vec<i64>> {
    INDEX_LOOKUP_CACHE
        .get_or_init(|| Mutex::new(IndexLookupCache::default()))
        .lock()
        .ok()?
        .entries
        .get(key)
        .map(|(row_ids, _)| row_ids.clone())
}

fn cache_index_lookup(key: IndexLookupCacheKey, row_ids: &[i64]) {
    let bytes = estimated_index_lookup_bytes(&key, row_ids);
    if bytes > INDEX_LOOKUP_CACHE_MAX_BYTES {
        return;
    }
    let Ok(mut cache) = INDEX_LOOKUP_CACHE
        .get_or_init(|| Mutex::new(IndexLookupCache::default()))
        .lock()
    else {
        return;
    };
    if cache.entries.contains_key(&key) {
        return;
    }
    cache.order.push_back(key.clone());
    cache.bytes = cache.bytes.saturating_add(bytes);
    cache.entries.insert(key, (row_ids.to_vec(), bytes));
    while cache.entries.len() > INDEX_LOOKUP_CACHE_MAX_ENTRIES
        || cache.bytes > INDEX_LOOKUP_CACHE_MAX_BYTES
    {
        let Some(evicted) = cache.order.pop_front() else {
            break;
        };
        if let Some((_, evicted_bytes)) = cache.entries.remove(&evicted) {
            cache.bytes = cache.bytes.saturating_sub(evicted_bytes);
        }
    }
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

/// A cached persisted-index chunk.
///
/// Rather than materializing a key and posting vector for every entry, the
/// cached form keeps the verified chunk payload plus a compact
/// entry-offset table. Point and range lookups binary-search the offsets and
/// decode just the matching posting. A decoded chunk holds up to 4,096 keys
/// with high-fan-out postings, so avoiding per-entry allocations keeps the
/// cache's memory footprint several times smaller and removes thousands of
/// small allocations per join (DDB-112).
#[derive(Debug)]
struct DecodedIndexChunk {
    payload: Arc<Vec<u8>>,
    /// Byte offset of each entry's length-prefixed key inside `payload`.
    entry_offsets: Vec<u32>,
}

impl DecodedIndexChunk {
    fn from_payload(payload: Vec<u8>) -> Result<Self> {
        let mut cursor = ByteCursor::new(&payload);
        if cursor.read_exact(8)? != CHUNK_MAGIC {
            return Err(DbError::corruption("invalid persisted index chunk magic"));
        }
        let version = cursor.read_u8()?;
        if version != SNAPSHOT_VERSION && version != LEGACY_SNAPSHOT_VERSION {
            return Err(DbError::corruption(
                "unsupported persisted index chunk version",
            ));
        }
        let count = cursor.read_u32()? as usize;
        let mut entry_offsets = Vec::with_capacity(count);
        for _ in 0..count {
            let offset = u32::try_from(cursor.offset)
                .map_err(|_| DbError::corruption("persisted index chunk offset overflow"))?;
            entry_offsets.push(offset);
            let _key = cursor.read_bytes_slice()?;
            let row_count = cursor.read_u32()? as usize;
            let byte_len = row_count
                .checked_mul(std::mem::size_of::<i64>())
                .ok_or_else(|| DbError::corruption("persisted index posting length overflow"))?;
            cursor.read_exact(byte_len)?;
        }
        if cursor.offset != payload.len() {
            return Err(DbError::corruption(
                "persisted index chunk had trailing bytes",
            ));
        }
        Ok(Self {
            payload: Arc::new(payload),
            entry_offsets,
        })
    }

    fn estimated_bytes(&self) -> usize {
        64usize.saturating_add(self.payload.len()).saturating_add(
            self.entry_offsets
                .len()
                .saturating_mul(std::mem::size_of::<u32>()),
        )
    }

    fn len(&self) -> usize {
        self.entry_offsets.len()
    }

    /// Returns `(key, posting bytes)` for one entry.
    fn entry(&self, index: usize) -> Option<(&[u8], &[u8])> {
        let offset = *self.entry_offsets.get(index)? as usize;
        let mut cursor = ByteCursor::new_at(&self.payload, offset);
        let key = cursor.read_bytes_slice().ok()?;
        let row_count = cursor.read_u32().ok()? as usize;
        let byte_len = row_count.checked_mul(std::mem::size_of::<i64>())?;
        let posting = cursor.read_exact(byte_len).ok()?;
        Some((key, posting))
    }

    fn posting_row_ids(posting: &[u8], row_ids: &mut Vec<i64>) -> Result<()> {
        let (postings, remainder) = posting.as_chunks::<8>();
        if !remainder.is_empty() {
            return Err(DbError::corruption("truncated persisted index posting"));
        }
        row_ids.reserve(postings.len());
        for raw in postings {
            row_ids.push(i64::from_le_bytes(*raw));
        }
        Ok(())
    }

    fn row_ids_for(&self, key: &[u8], keys_sorted: bool) -> Result<Vec<i64>> {
        let mut row_ids = Vec::new();
        if keys_sorted {
            let index = self
                .entry_offsets
                .binary_search_by(|offset| {
                    let mut cursor = ByteCursor::new_at(&self.payload, *offset as usize);
                    cursor
                        .read_bytes_slice()
                        .map_or(std::cmp::Ordering::Greater, |candidate| candidate.cmp(key))
                })
                .ok();
            if let Some((_, posting)) = index.and_then(|index| self.entry(index)) {
                Self::posting_row_ids(posting, &mut row_ids)?;
            }
            return Ok(row_ids);
        }
        for index in 0..self.len() {
            let Some((candidate, posting)) = self.entry(index) else {
                return Err(DbError::corruption("truncated persisted index chunk entry"));
            };
            if candidate == key {
                Self::posting_row_ids(posting, &mut row_ids)?;
            }
        }
        Ok(row_ids)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct IndexChunkCacheKey {
    root_page_id: PageId,
    content_signature: u64,
    chunk_index: u32,
}

#[derive(Debug, Default)]
struct IndexChunkCache {
    entries: HashMap<IndexChunkCacheKey, CachedIndexChunk>,
    /// First-access counters. A chunk is admitted only on its second access so
    /// one-shot range scans and wide joins do not retain every chunk they touch
    /// in a short-lived process (cold-start RSS), while repeated probes still
    /// build up the cache (DDB-112).
    probe_counts: HashMap<IndexChunkCacheKey, u32>,
    clock: u64,
    bytes: usize,
}

#[derive(Debug)]
struct CachedIndexChunk {
    chunk: Arc<DecodedIndexChunk>,
    bytes: usize,
    last_used: u64,
}

const INDEX_CHUNK_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
const INDEX_CHUNK_CACHE_MAX_ENTRIES: usize = 16_384;
const INDEX_CHUNK_CACHE_ADMIT_PROBES: u32 = 2;

static INDEX_CHUNK_CACHE: OnceLock<Mutex<IndexChunkCache>> = OnceLock::new();

fn cached_index_chunk(key: IndexChunkCacheKey) -> Option<Arc<DecodedIndexChunk>> {
    let mut cache = INDEX_CHUNK_CACHE
        .get_or_init(|| Mutex::new(IndexChunkCache::default()))
        .lock()
        .ok()?;
    let chunk = Arc::clone(&cache.entries.get(&key)?.chunk);
    cache.clock = cache.clock.wrapping_add(1);
    let clock = cache.clock;
    if let Some(entry) = cache.entries.get_mut(&key) {
        entry.last_used = clock;
    }
    Some(chunk)
}

fn cache_index_chunk(key: IndexChunkCacheKey, chunk: Arc<DecodedIndexChunk>) {
    let bytes = chunk.estimated_bytes();
    if bytes > INDEX_CHUNK_CACHE_MAX_BYTES {
        return;
    }
    let Ok(mut cache) = INDEX_CHUNK_CACHE
        .get_or_init(|| Mutex::new(IndexChunkCache::default()))
        .lock()
    else {
        return;
    };
    cache.probe_counts.remove(&key);
    if let Some(previous) = cache.entries.remove(&key) {
        cache.bytes = cache.bytes.saturating_sub(previous.bytes);
    }
    cache.bytes = cache.bytes.saturating_add(bytes);
    cache.clock = cache.clock.wrapping_add(1);
    let last_used = cache.clock;
    cache.entries.insert(
        key,
        CachedIndexChunk {
            chunk,
            bytes,
            last_used,
        },
    );
    while cache.entries.len() > INDEX_CHUNK_CACHE_MAX_ENTRIES
        || cache.bytes > INDEX_CHUNK_CACHE_MAX_BYTES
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

/// Load one chunk in decoded form, reusing a bounded process-wide cache keyed
/// by the immutable snapshot identity and chunk ordinal. A write rebuilds the
/// index snapshot with a new root page and/or content signature, so cached
/// chunks from a previous snapshot can never be observed (DDB-112).
fn read_decoded_index_chunk<S: PageStore>(
    store: &S,
    directory: &PersistedIndexDirectory,
    chunk_index: usize,
) -> Result<Arc<DecodedIndexChunk>> {
    let chunk = directory
        .chunks
        .get(chunk_index)
        .ok_or_else(|| DbError::corruption("persisted index chunk ordinal is out of range"))?;
    read_decoded_index_chunk_with_identity(
        store,
        directory.root_page_id,
        directory.content_signature,
        chunk,
        chunk_index,
    )
}

fn read_decoded_index_chunk_with_identity<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    content_signature: u64,
    chunk: &PersistedIndexChunk,
    chunk_index: usize,
) -> Result<Arc<DecodedIndexChunk>> {
    let key = IndexChunkCacheKey {
        root_page_id,
        content_signature,
        chunk_index: u32::try_from(chunk_index)
            .map_err(|_| DbError::constraint("persisted index has too many chunks"))?,
    };
    if let Some(decoded) = cached_index_chunk(key) {
        return Ok(decoded);
    }
    let payload = read_overflow(store, chunk.pointer)?;
    let decoded = Arc::new(DecodedIndexChunk::from_payload(payload)?);
    if should_admit_index_chunk(key) {
        cache_index_chunk(key, Arc::clone(&decoded));
    }
    Ok(decoded)
}

/// Counts one access to a decoded chunk and reports whether it has now been
/// probed often enough to retain.
fn should_admit_index_chunk(key: IndexChunkCacheKey) -> bool {
    let Ok(mut cache) = INDEX_CHUNK_CACHE
        .get_or_init(|| Mutex::new(IndexChunkCache::default()))
        .lock()
    else {
        return false;
    };
    if cache.probe_counts.len() >= INDEX_CHUNK_CACHE_MAX_ENTRIES {
        // Keep the first-access bookkeeping itself bounded for very wide
        // one-shot scans that touch more chunks than the cache could hold.
        cache.probe_counts.clear();
    }
    let count = cache.probe_counts.entry(key).or_insert(0);
    *count = count.saturating_add(1);
    if *count >= INDEX_CHUNK_CACHE_ADMIT_PROBES {
        cache.probe_counts.remove(&key);
        return true;
    }
    false
}

/// Test-only hook reporting `(entry_count, accounted_bytes)` for the bounded
/// decoded-chunk cache.
#[cfg(test)]
pub(crate) fn index_chunk_cache_stats() -> (usize, usize) {
    INDEX_CHUNK_CACHE
        .get()
        .and_then(|cache| {
            cache
                .lock()
                .ok()
                .map(|cache| (cache.entries.len(), cache.bytes))
        })
        .unwrap_or((0, 0))
}

/// Test-only hook that clears decoded index chunks between unit tests that
/// reuse page identifiers in independent in-memory stores.
#[cfg(test)]
pub(crate) fn clear_index_chunk_cache() {
    if let Some(cache) = INDEX_CHUNK_CACHE.get()
        && let Ok(mut cache) = cache.lock()
    {
        *cache = IndexChunkCache::default();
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
        let decoded = read_decoded_index_chunk(store, directory, index)?;
        row_ids.extend(decoded.row_ids_for(key, true)?);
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

/// Convenience wrapper that loads the snapshot metadata itself. Production
/// callers hold validated metadata and use
/// [`lookup_index_row_ids_with_metadata`] to avoid re-reading it per probe.
#[cfg(test)]
pub(crate) fn lookup_index_row_ids<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    key: &[u8],
) -> Result<Vec<i64>> {
    let metadata = load_index_metadata(store, root_page_id)?;
    lookup_index_row_ids_with_metadata(store, root_page_id, metadata, key)
}

/// Point lookup using snapshot metadata the caller already loaded and
/// validated against the table.
pub(crate) fn lookup_index_row_ids_with_metadata<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    metadata: IndexSnapshotMetadata,
    key: &[u8],
) -> Result<Vec<i64>> {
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
            {
                let row_ids = read_decoded_index_chunk(store, &directory, chunk_index as usize)?
                    .row_ids_for(key, false)?;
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
                    {
                        let row_ids =
                            read_decoded_index_chunk(store, &directory, chunk_index as usize)?
                                .row_ids_for(key, false)?;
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
        let decoded = read_decoded_index_chunk_with_identity(
            store,
            root_page_id,
            metadata.content_signature,
            &chunk,
            index,
        )?;
        row_ids.extend(decoded.row_ids_for(key, true)?);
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
    if !directory.chunks.is_empty()
        && let Some(row_ids) = lookup_key_in_chunk(store, directory, candidate, key, false)?
    {
        return Ok(row_ids);
    }
    let mut row_ids = Vec::new();
    for index in 0..directory.chunks.len() {
        if index == candidate {
            continue;
        }
        if let Some(ids) = lookup_key_in_chunk(store, directory, index, key, false)? {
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
        for chunk_index in 0..directory.chunks.len() {
            let decoded = read_decoded_index_chunk(store, &directory, chunk_index)?;
            for entry_index in 0..decoded.len() {
                let Some((entry_key, posting)) = decoded.entry(entry_index) else {
                    return Err(DbError::corruption("truncated persisted index chunk entry"));
                };
                if in_lower(entry_key) && below_upper(entry_key) {
                    DecodedIndexChunk::posting_row_ids(posting, &mut row_ids)?;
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
    for (offset, chunk) in directory.chunks[start..].iter().enumerate() {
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
        let decoded = read_decoded_index_chunk(store, &directory, start + offset)?;
        let mut passed_upper = false;
        for entry_index in 0..decoded.len() {
            let Some((entry_key, posting)) = decoded.entry(entry_index) else {
                return Err(DbError::corruption("truncated persisted index chunk entry"));
            };
            if !below_upper(entry_key) {
                passed_upper = true;
                break;
            }
            if in_lower(entry_key) {
                DecodedIndexChunk::posting_row_ids(posting, &mut row_ids)?;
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

/// Bounded cache of native B+Tree exact-key lookups keyed by immutable root
/// page and index key. Native roots never change in place: a DML publishes a
/// new root, and freeing a tree purges its entries.
struct NativeLookupCache {
    entries: HashMap<(PageId, Vec<u8>), Arc<Vec<i64>>>,
    order: std::collections::VecDeque<(PageId, Vec<u8>)>,
    bytes: usize,
}

const NATIVE_LOOKUP_CACHE_MAX_ENTRIES: usize = 8_192;
const NATIVE_LOOKUP_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;

static NATIVE_LOOKUP_CACHE: std::sync::OnceLock<std::sync::Mutex<NativeLookupCache>> =
    std::sync::OnceLock::new();

fn native_lookup_cache() -> &'static std::sync::Mutex<NativeLookupCache> {
    NATIVE_LOOKUP_CACHE.get_or_init(|| {
        std::sync::Mutex::new(NativeLookupCache {
            entries: HashMap::new(),
            order: std::collections::VecDeque::new(),
            bytes: 0,
        })
    })
}

fn cached_native_lookup(root_page_id: PageId, key: &[u8]) -> Option<Vec<i64>> {
    native_lookup_cache()
        .lock()
        .ok()?
        .entries
        .get(&(root_page_id, key.to_vec()))
        .map(|row_ids| row_ids.as_ref().clone())
}

fn cache_native_lookup(root_page_id: PageId, key: &[u8], row_ids: &[i64]) {
    let cache_key = (root_page_id, key.to_vec());
    let bytes = cache_key.1.len() + row_ids.len() * 8 + 32;
    if bytes > NATIVE_LOOKUP_CACHE_MAX_BYTES {
        return;
    }
    let Ok(mut cache) = native_lookup_cache().lock() else {
        return;
    };
    if cache.entries.contains_key(&cache_key) {
        return;
    }
    cache.order.push_back(cache_key.clone());
    cache.bytes += bytes;
    cache.entries.insert(cache_key, Arc::new(row_ids.to_vec()));
    while cache.entries.len() > NATIVE_LOOKUP_CACHE_MAX_ENTRIES
        || cache.bytes > NATIVE_LOOKUP_CACHE_MAX_BYTES
    {
        let Some(oldest) = cache.order.pop_front() else {
            break;
        };
        if let Some(values) = cache.entries.remove(&oldest) {
            cache.bytes = cache
                .bytes
                .saturating_sub(oldest.1.len() + values.len() * 8 + 32);
        }
    }
}

fn purge_native_lookup_root(root_page_id: PageId) {
    let Ok(mut cache) = native_lookup_cache().lock() else {
        return;
    };
    let stale = cache
        .entries
        .keys()
        .filter(|(root, _)| *root == root_page_id)
        .cloned()
        .collect::<Vec<_>>();
    for key in stale {
        if let Some(values) = cache.entries.remove(&key) {
            cache.bytes = cache
                .bytes
                .saturating_sub(key.1.len() + values.len() * 8 + 32);
        }
    }
}

/// Native exact-key lookup with the bounded warm cache.
pub(crate) fn native_row_ids_for_exact_key<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    index_key: &[u8],
) -> Result<Vec<i64>> {
    if let Some(row_ids) = cached_native_lookup(root_page_id, index_key) {
        return Ok(row_ids);
    }
    let row_ids = crate::btree::secondary::SecondaryBtreeView::new(store, Some(root_page_id))
        .row_ids_for_exact_key(index_key)?;
    cache_native_lookup(root_page_id, index_key, &row_ids);
    Ok(row_ids)
}

/// Returns whether a persisted index root is a native page-level secondary
/// B+Tree (ADR 0236) rather than a chunk snapshot.
pub(crate) fn is_native_secondary_root<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<bool> {
    let bytes = store.read_page(root_page_id)?;
    Ok(bytes.starts_with(crate::btree::secondary::SECONDARY_BTREE_MAGIC))
}

/// Frees a persisted index root of either kind.
pub(crate) fn free_persisted_index_root<S: PageStore>(
    store: &mut S,
    root_page_id: PageId,
) -> Result<()> {
    if is_native_secondary_root(store, root_page_id)? {
        purge_native_lookup_root(root_page_id);
        crate::btree::secondary::free_secondary_tree(store, root_page_id)
    } else {
        free_index_snapshot(store, root_page_id)
    }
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
    directory: &PersistedIndexDirectory,
    chunk_index: usize,
    key: &[u8],
    keys_sorted: bool,
) -> Result<Option<Vec<i64>>> {
    let decoded = read_decoded_index_chunk(store, directory, chunk_index)?;
    let row_ids = decoded.row_ids_for(key, keys_sorted)?;
    Ok((!row_ids.is_empty()).then_some(row_ids))
}

/// Scan one encoded chunk for `key` without materialising every entry.
/// Kept for unit tests that compare the allocation-free scan against the
/// decoded-chunk cache used by the query paths (DDB-108/DDB-112).
#[cfg(test)]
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

    fn new_at(bytes: &'a [u8], offset: usize) -> Self {
        Self { bytes, offset }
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
    fn decoded_chunk_cache_is_bounded_and_evicts_oldest_entries() {
        clear_index_chunk_cache();
        for index in 0..(INDEX_CHUNK_CACHE_MAX_ENTRIES + 8) {
            let key = IndexChunkCacheKey {
                root_page_id: u32::try_from(index + 1).expect("page id"),
                content_signature: u64::try_from(index).expect("signature"),
                chunk_index: 0,
            };
            let payload = encode_chunk(&[(vec![1, 2, 3], vec![i64::from(index as u32)])])
                .expect("encode synthetic chunk");
            let chunk =
                Arc::new(DecodedIndexChunk::from_payload(payload).expect("decode synthetic chunk"));
            cache_index_chunk(key, chunk);
        }
        let (entries, bytes) = index_chunk_cache_stats();
        assert!(
            entries <= INDEX_CHUNK_CACHE_MAX_ENTRIES,
            "decoded chunk cache exceeded its entry budget: {entries}"
        );
        assert!(
            bytes <= INDEX_CHUNK_CACHE_MAX_BYTES,
            "decoded chunk cache exceeded its byte budget: {bytes}"
        );
        clear_index_chunk_cache();
        assert_eq!(index_chunk_cache_stats(), (0, 0));
    }

    #[test]
    fn decoded_chunk_cache_reuses_chunks_and_observes_snapshot_identity() {
        clear_index_chunk_cache();
        let mut keys = NonUniqueInt64Keys::new();
        for row_id in 1..=1_000_i64 {
            keys.insert_row_id(row_id, row_id);
        }
        let runtime = RuntimeBtreeKeys::NonUniqueInt64(Arc::new(keys), BTreeSet::new());
        let mut store = InMemoryPageStore::new(4096);
        let root = build_index_snapshot(&mut store, "t", "idx_t_key", 1_000, 0, 0, &runtime)
            .expect("build snapshot");
        let directory = load_index_directory(&store, root).expect("directory");
        // The cache admits a chunk on its second access (so one-shot cold
        // scans do not retain every chunk they touch).
        let first = read_decoded_index_chunk(&store, &directory, 0).expect("first chunk");
        let second = read_decoded_index_chunk(&store, &directory, 0).expect("admitted chunk");
        let third = read_decoded_index_chunk(&store, &directory, 0).expect("cached chunk");
        assert!(
            Arc::ptr_eq(&second, &third),
            "repeated chunk reads must reuse the admitted decoded chunk"
        );
        assert_eq!(first.len(), third.len());

        // A different snapshot identity must not be served the old chunk.
        let mut other_identity = directory.clone();
        other_identity.content_signature = directory.content_signature.wrapping_add(1);
        let other_first =
            read_decoded_index_chunk(&store, &other_identity, 0).expect("other identity chunk");
        let _ = read_decoded_index_chunk(&store, &other_identity, 0)
            .expect("other identity admitted chunk");
        let other_cached = read_decoded_index_chunk(&store, &other_identity, 0)
            .expect("other identity cached chunk");
        assert!(!Arc::ptr_eq(&third, &other_cached));
        assert_eq!(other_first.len(), other_cached.len());
        clear_index_chunk_cache();
    }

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
