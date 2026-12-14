//! Persisted Full-Text and Trigram search snapshots (ADR 0235, DDB-115).
//!
//! Both search index kinds are immutable, rebuildable caches stored in ordinary
//! pager pages and linked from the catalog `index_roots` map exactly like the
//! B-tree snapshots of ADR 0233. The layout is documented in
//! `design/adr/0235-persisted-search-index-snapshots.md`.
//!
//! Cold queries read the dictionary chunk that can contain a term (or trigram)
//! and the postings blocks for the query's terms instead of rebuilding the
//! whole inverted index in RAM. Unsupported query shapes fall back to the
//! existing in-memory materialization path, so correctness never depends on a
//! snapshot being present or understood.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

use super::*;
use crate::search::fulltext::query::{FtsQueryTermKind, parse_fts_query};
use crate::search::fulltext::ranking::{
    Bm25Context, Bm25DocumentStats, Bm25TermStats, bm25_score_iter,
};
use crate::search::fulltext::{
    AnalyzerConfig, FullTextPosting, FullTextSearchHit, FullTextTermPostings,
};
use crate::search::trigram::{
    GuardrailDecision, decide_guardrails_for_len, like_required_char_len, like_required_tokens,
};

const FTS_METADATA_MAGIC: &[u8; 8] = b"DDBFTS01";
const FTS_DICTIONARY_CHUNK_MAGIC: &[u8; 8] = b"DDBFTD01";
const FTS_POSTINGS_BLOCK_MAGIC: &[u8; 8] = b"DDBFTB01";
const FTS_DOC_LENGTHS_MAGIC: &[u8; 8] = b"DDBFTL01";
const TRIGRAM_METADATA_MAGIC: &[u8; 8] = b"DDBTRG01";
const TRIGRAM_DICTIONARY_CHUNK_MAGIC: &[u8; 8] = b"DDBTRD01";
const TRIGRAM_POSTINGS_BLOCK_MAGIC: &[u8; 8] = b"DDBTRB01";
const SEARCH_SNAPSHOT_VERSION: u8 = 1;
const SEARCH_DICTIONARY_CHUNK_ENTRIES: usize = 4096;
const SEARCH_POSTINGS_BLOCK_TARGET_BYTES: usize = 64 * 1024;
const SEARCH_SNAPSHOT_CACHE_MAX_ENTRIES: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SearchSnapshotKind {
    FullText,
    Trigram,
}

impl SearchSnapshotKind {
    fn metadata_magic(self) -> &'static [u8; 8] {
        match self {
            Self::FullText => FTS_METADATA_MAGIC,
            Self::Trigram => TRIGRAM_METADATA_MAGIC,
        }
    }
}

#[derive(Clone, Debug)]
struct SearchSnapshotMeta {
    kind: SearchSnapshotKind,
    table_name: String,
    table_row_count: u64,
    dictionary_chunk_count: u32,
    /// Full-text only: analyzer configuration and BM25 corpus statistics.
    analyzer: Option<AnalyzerConfig>,
    non_empty_document_count: u64,
    total_document_length: u64,
    doc_lengths_pointer: Option<OverflowPointer>,
    /// Trigram only: the configured posting-count guardrail threshold.
    postings_threshold: usize,
}

#[derive(Debug)]
struct CachedSearchSnapshot {
    kind: SearchSnapshotKind,
    table_name: String,
    table_row_count: u64,
    dictionary_chunk_count: u32,
    analyzer: Option<AnalyzerConfig>,
    non_empty_document_count: u64,
    total_document_length: u64,
    postings_threshold: usize,
    trigram_posting_cache: Mutex<HashMap<u32, Arc<Vec<u64>>>>,
    fulltext_posting_cache: Mutex<HashMap<String, Arc<Vec<FullTextPosting>>>>,
}

#[derive(Debug, Default)]
struct SearchSnapshotCache {
    entries: HashMap<PageId, Arc<CachedSearchSnapshot>>,
    clock: u64,
}

static SEARCH_SNAPSHOT_CACHE: OnceLock<Mutex<SearchSnapshotCache>> = OnceLock::new();

fn cached_search_snapshot(root_page_id: PageId) -> Option<Arc<CachedSearchSnapshot>> {
    let mut cache = SEARCH_SNAPSHOT_CACHE
        .get_or_init(|| Mutex::new(SearchSnapshotCache::default()))
        .lock()
        .ok()?;
    let snapshot = Arc::clone(cache.entries.get(&root_page_id)?);
    cache.clock = cache.clock.wrapping_add(1);
    Some(snapshot)
}

fn store_cached_search_snapshot(root_page_id: PageId, snapshot: Arc<CachedSearchSnapshot>) {
    let Ok(mut cache) = SEARCH_SNAPSHOT_CACHE
        .get_or_init(|| Mutex::new(SearchSnapshotCache::default()))
        .lock()
    else {
        return;
    };
    while cache.entries.len() >= SEARCH_SNAPSHOT_CACHE_MAX_ENTRIES
        && !cache.entries.contains_key(&root_page_id)
    {
        let Some(oldest) = cache.entries.keys().next().copied() else {
            break;
        };
        cache.entries.remove(&oldest);
    }
    cache.entries.insert(root_page_id, snapshot);
}

fn encode_pointer(output: &mut Vec<u8>, pointer: OverflowPointer) {
    encode_u32(output, pointer.head_page_id);
    encode_u32(output, pointer.logical_len);
    output.push(pointer.flags);
}

fn decode_pointer(cursor: &mut Cursor<'_>) -> Result<OverflowPointer> {
    Ok(OverflowPointer {
        head_page_id: cursor.read_u32()?,
        logical_len: cursor.read_u32()?,
        flags: cursor.read_u8()?,
    })
}

fn encode_varint(output: &mut Vec<u8>, value: u64) {
    crate::record::encode_varint_u64_into(value, output);
}

fn read_cursor_varint(cursor: &mut Cursor<'_>) -> Result<u64> {
    let (value, consumed) = crate::record::decode_varint_u64(
        cursor
            .bytes
            .get(cursor.offset..)
            .ok_or_else(|| DbError::corruption("truncated search snapshot varint"))?,
    )?;
    cursor.offset += consumed;
    Ok(value)
}

fn read_length_prefixed_bytes<'a>(cursor: &mut Cursor<'a>) -> Result<&'a [u8]> {
    let len = cursor.read_u32()? as usize;
    cursor.read_slice(len)
}

fn decode_varint(input: &[u8], offset: &mut usize) -> Result<u64> {
    let (value, consumed) = crate::record::decode_varint_u64(
        input
            .get(*offset..)
            .ok_or_else(|| DbError::corruption("truncated search snapshot varint"))?,
    )?;
    *offset += consumed;
    Ok(value)
}

/// Streaming writer for search postings blocks. Each appended posting list gets
/// a stable `(block ordinal, offset, length)` handle; the block pointer is
/// resolved when the block is flushed.
struct PostingsBlockWriter<'a, S: PageStore> {
    store: &'a mut S,
    buffer: Vec<u8>,
    blocks: Vec<OverflowPointer>,
}

#[derive(Clone, Copy, Debug)]
struct PostingsReference {
    block: u32,
    offset: u32,
    len: u32,
}

impl<'a, S: PageStore> PostingsBlockWriter<'a, S> {
    fn new(store: &'a mut S) -> Self {
        Self {
            store,
            buffer: Vec::with_capacity(SEARCH_POSTINGS_BLOCK_TARGET_BYTES),
            blocks: Vec::new(),
        }
    }

    fn append(&mut self, encoded: &[u8]) -> Result<PostingsReference> {
        if !self.buffer.is_empty()
            && self
                .buffer
                .len()
                .saturating_add(encoded.len())
                .saturating_add(16)
                > SEARCH_POSTINGS_BLOCK_TARGET_BYTES
        {
            self.flush()?;
        }
        let offset = u32::try_from(self.buffer.len())
            .map_err(|_| DbError::constraint("search postings block offset exceeds u32"))?;
        let len = u32::try_from(encoded.len())
            .map_err(|_| DbError::constraint("search postings entry exceeds u32"))?;
        self.buffer.extend_from_slice(encoded);
        Ok(PostingsReference {
            block: u32::try_from(self.blocks.len())
                .map_err(|_| DbError::constraint("search postings block count exceeds u32"))?,
            offset,
            len,
        })
    }

    fn flush(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let pointer = write_overflow(
            self.store,
            &self.buffer,
            crate::record::compression::CompressionMode::AutoMinBytes(4096),
        )?;
        self.blocks.push(pointer);
        self.buffer.clear();
        Ok(())
    }

    fn finish(&mut self) -> Result<&[OverflowPointer]> {
        self.flush()?;
        Ok(&self.blocks)
    }
}

fn complete_postings_reference(
    reference: PostingsReference,
    blocks: &[OverflowPointer],
) -> Result<(OverflowPointer, u32, u32)> {
    let pointer = blocks
        .get(reference.block as usize)
        .copied()
        .ok_or_else(|| DbError::internal("search postings block reference is invalid"))?;
    Ok((pointer, reference.offset, reference.len))
}

/// One dictionary entry while a snapshot is being assembled.
struct PendingDictionaryEntry {
    key: Vec<u8>,
    document_frequency: u32,
    postings: PostingsReference,
}

fn write_dictionary_chunks<S: PageStore>(
    store: &mut S,
    kind: SearchSnapshotKind,
    magic: &[u8; 8],
    entries: &[PendingDictionaryEntry],
    blocks: &[OverflowPointer],
    rows: &mut Vec<crate::btree::table::TableRow>,
) -> Result<u32> {
    let mut chunks = 0u32;
    let mut index = 0usize;
    while index < entries.len() {
        let end = (index + SEARCH_DICTIONARY_CHUNK_ENTRIES).min(entries.len());
        let chunk_entries = &entries[index..end];
        let mut payload = Vec::with_capacity(chunk_entries.len().saturating_mul(48) + 32);
        payload.extend_from_slice(magic);
        payload.push(SEARCH_SNAPSHOT_VERSION);
        encode_u32(
            &mut payload,
            u32::try_from(chunk_entries.len())
                .map_err(|_| DbError::constraint("search dictionary chunk exceeds u32 entries"))?,
        );
        for entry in chunk_entries {
            encode_bytes(&mut payload, &entry.key)?;
            encode_u32(&mut payload, entry.document_frequency);
            let (pointer, offset, len) = complete_postings_reference(entry.postings, blocks)?;
            encode_pointer(&mut payload, pointer);
            encode_u32(&mut payload, offset);
            encode_u32(&mut payload, len);
        }
        let pointer = write_overflow(
            store,
            &payload,
            crate::record::compression::CompressionMode::Never,
        )?;
        let first_key = chunk_entries
            .first()
            .map(|entry| entry.key.clone())
            .unwrap_or_default();
        let mut descriptor = Vec::with_capacity(first_key.len() + 32);
        descriptor.extend_from_slice(&first_key);
        encode_pointer(&mut descriptor, pointer);
        encode_u32(
            &mut descriptor,
            u32::try_from(chunk_entries.len())
                .map_err(|_| DbError::constraint("search dictionary chunk exceeds u32 entries"))?,
        );
        rows.push(crate::btree::table::TableRow {
            row_id: i64::from(chunks) + 1,
            values: vec![Value::Blob(descriptor)],
        });
        chunks += 1;
        index = end;
    }
    let _ = kind;
    Ok(chunks)
}

fn finish_snapshot_directory<S: PageStore>(
    store: &mut S,
    metadata: &[u8],
    rows: &mut Vec<crate::btree::table::TableRow>,
) -> Result<PageId> {
    let mut all = Vec::with_capacity(rows.len() + 1);
    all.push(crate::btree::table::TableRow {
        row_id: 0,
        values: vec![Value::Blob(metadata.to_vec())],
    });
    all.append(rows);
    let mut tree = crate::btree::table::TableBtree::new(store);
    tree.replace_rows(&all)?;
    tree.root_page_id()
        .ok_or_else(|| DbError::internal("search snapshot directory has no root"))
}

fn encode_trigram_postings(row_ids: &[u64]) -> Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(row_ids.len().saturating_mul(2) + 8);
    encode_u32(
        &mut encoded,
        u32::try_from(row_ids.len())
            .map_err(|_| DbError::constraint("trigram postings exceed u32 entries"))?,
    );
    let mut previous = 0u64;
    for row_id in row_ids {
        let delta = row_id
            .checked_sub(previous)
            .ok_or_else(|| DbError::internal("trigram postings are not sorted"))?;
        encode_varint(&mut encoded, delta);
        previous = *row_id;
    }
    Ok(encoded)
}

fn decode_trigram_postings(bytes: &[u8]) -> Result<Vec<u64>> {
    let mut cursor = Cursor::new(bytes);
    let magic = cursor.read_slice(TRIGRAM_POSTINGS_BLOCK_MAGIC.len())?;
    if magic != TRIGRAM_POSTINGS_BLOCK_MAGIC {
        return Err(DbError::corruption(
            "trigram postings block magic is invalid",
        ));
    }
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Err(DbError::corruption("unsupported trigram postings version"));
    }
    let entry_count = cursor.read_u32()? as usize;
    let mut row_ids = Vec::with_capacity(entry_count);
    let mut previous = 0u64;
    for _ in 0..entry_count {
        let delta = read_cursor_varint(&mut cursor)?;
        previous = previous
            .checked_add(delta)
            .ok_or_else(|| DbError::corruption("trigram posting row id overflow"))?;
        row_ids.push(previous);
    }
    Ok(row_ids)
}

fn encode_fts_postings(entries: &[(u64, u32, u32)]) -> Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(entries.len().saturating_mul(3) + 8);
    encode_u32(
        &mut encoded,
        u32::try_from(entries.len())
            .map_err(|_| DbError::constraint("fulltext postings exceed u32 entries"))?,
    );
    let mut previous = 0u64;
    for (row_id, frequency, doc_len) in entries {
        let delta = row_id
            .checked_sub(previous)
            .ok_or_else(|| DbError::internal("fulltext postings are not sorted"))?;
        encode_varint(&mut encoded, delta);
        encode_varint(&mut encoded, u64::from(*frequency));
        encode_varint(&mut encoded, u64::from(*doc_len));
        previous = *row_id;
    }
    Ok(encoded)
}

fn decode_fts_postings(bytes: &[u8]) -> Result<Vec<(u64, u32, u32)>> {
    if !bytes.starts_with(FTS_POSTINGS_BLOCK_MAGIC) {
        return Err(DbError::corruption(
            "fulltext postings block magic is invalid",
        ));
    }
    if bytes.get(8).copied() != Some(SEARCH_SNAPSHOT_VERSION) {
        return Err(DbError::corruption("unsupported fulltext postings version"));
    }
    let body = bytes.get(9..).unwrap_or_default();
    if body.len() < 4 {
        return Err(DbError::corruption("truncated fulltext postings"));
    }
    let entry_count = u32::from_le_bytes(body[..4].try_into().unwrap_or_default()) as usize;
    let mut offset = 4usize;
    let mut entries = Vec::with_capacity(entry_count);
    let mut previous = 0u64;
    for _ in 0..entry_count {
        let delta = decode_varint(body, &mut offset)?;
        previous = previous
            .checked_add(delta)
            .ok_or_else(|| DbError::corruption("fulltext posting row id overflow"))?;
        let frequency = u32::try_from(decode_varint(body, &mut offset)?)
            .map_err(|_| DbError::corruption("fulltext term frequency exceeds u32"))?;
        let doc_len = u32::try_from(decode_varint(body, &mut offset)?)
            .map_err(|_| DbError::corruption("fulltext document length exceeds u32"))?;
        entries.push((previous, frequency, doc_len));
    }
    Ok(entries)
}

/// Builds a persisted trigram snapshot from a fully checkpointed runtime index.
pub(crate) fn build_trigram_snapshot<S: PageStore>(
    store: &mut S,
    table_name: &str,
    index_name: &str,
    table_row_count: u64,
    table_checksum: u32,
    content_signature: u64,
    index: &TrigramIndex,
) -> Result<PageId> {
    let entries = index.snapshot_entries()?;
    let mut blocks = PostingsBlockWriter::new(store);
    let mut dictionary = Vec::with_capacity(entries.len());
    for (trigram, row_ids) in entries {
        let encoded = encode_trigram_postings(&row_ids)?;
        let mut block_payload = Vec::with_capacity(encoded.len() + 16);
        block_payload.extend_from_slice(TRIGRAM_POSTINGS_BLOCK_MAGIC);
        block_payload.push(SEARCH_SNAPSHOT_VERSION);
        block_payload.extend_from_slice(&encoded);
        let postings = blocks.append(&block_payload)?;
        dictionary.push(PendingDictionaryEntry {
            key: trigram.to_be_bytes().to_vec(),
            document_frequency: u32::try_from(row_ids.len())
                .map_err(|_| DbError::constraint("trigram postings exceed u32"))?,
            postings,
        });
    }
    let block_pointers = blocks.finish()?.to_vec();
    let mut rows = Vec::with_capacity(dictionary.len() / SEARCH_DICTIONARY_CHUNK_ENTRIES + 1);
    let chunk_count = write_dictionary_chunks(
        blocks.store,
        SearchSnapshotKind::Trigram,
        TRIGRAM_DICTIONARY_CHUNK_MAGIC,
        &dictionary,
        &block_pointers,
        &mut rows,
    )?;
    let mut metadata = Vec::with_capacity(128);
    metadata.extend_from_slice(TRIGRAM_METADATA_MAGIC);
    metadata.push(SEARCH_SNAPSHOT_VERSION);
    encode_string(&mut metadata, table_name)?;
    encode_string(&mut metadata, index_name)?;
    encode_u64(&mut metadata, table_row_count);
    encode_u32(&mut metadata, table_checksum);
    encode_u64(&mut metadata, content_signature);
    encode_u32(&mut metadata, chunk_count);
    encode_u64(
        &mut metadata,
        u64::try_from(dictionary.len())
            .map_err(|_| DbError::constraint("trigram dictionary size exceeds u64"))?,
    );
    encode_u64(
        &mut metadata,
        u64::try_from(index.postings_threshold()).unwrap_or(u64::MAX),
    );
    finish_snapshot_directory(blocks.store, &metadata, &mut rows)
}

/// Inputs for `build_fulltext_snapshot`, grouped to keep the call readable.
/// Borrowed pager state for a deferred trigram lookup.
pub(crate) struct DeferredTrigramContext<'a, S: PageStore> {
    pub(crate) store: &'a S,
    pub(crate) state: PersistedTableState,
}

pub(crate) struct FullTextSnapshotInput<'a> {
    pub(crate) table_name: &'a str,
    pub(crate) index_name: &'a str,
    pub(crate) table_row_count: u64,
    pub(crate) table_checksum: u32,
    pub(crate) content_signature: u64,
    pub(crate) config: &'a AnalyzerConfig,
    pub(crate) non_empty_document_count: u64,
    pub(crate) total_document_length: u64,
    pub(crate) term_frequencies: &'a [FullTextTermPostings],
    pub(crate) document_lengths: &'a [(u64, u32)],
}

/// Builds a persisted full-text snapshot from a fully checkpointed runtime
/// index. `config` is the index's canonical analyzer configuration.
pub(crate) fn build_fulltext_snapshot<S: PageStore>(
    store: &mut S,
    input: FullTextSnapshotInput<'_>,
) -> Result<PageId> {
    let FullTextSnapshotInput {
        table_name,
        index_name,
        table_row_count,
        table_checksum,
        content_signature,
        config,
        non_empty_document_count,
        total_document_length,
        term_frequencies,
        document_lengths,
    } = input;
    let mut blocks = PostingsBlockWriter::new(store);
    let mut dictionary = Vec::with_capacity(term_frequencies.len());
    for (term, postings) in term_frequencies {
        let encoded = encode_fts_postings(postings)?;
        let mut block_payload = Vec::with_capacity(encoded.len() + 16);
        block_payload.extend_from_slice(FTS_POSTINGS_BLOCK_MAGIC);
        block_payload.push(SEARCH_SNAPSHOT_VERSION);
        block_payload.extend_from_slice(&encoded);
        let reference = blocks.append(&block_payload)?;
        dictionary.push(PendingDictionaryEntry {
            key: term.as_bytes().to_vec(),
            document_frequency: u32::try_from(postings.len())
                .map_err(|_| DbError::constraint("fulltext postings exceed u32"))?,
            postings: reference,
        });
    }
    let block_pointers = blocks.finish()?.to_vec();
    let doc_lengths_payload = encode_doc_lengths(document_lengths)?;
    let doc_lengths_pointer = write_overflow(
        blocks.store,
        &doc_lengths_payload,
        crate::record::compression::CompressionMode::AutoMinBytes(4096),
    )?;
    let mut rows = Vec::with_capacity(dictionary.len() / SEARCH_DICTIONARY_CHUNK_ENTRIES + 1);
    let chunk_count = write_dictionary_chunks(
        blocks.store,
        SearchSnapshotKind::FullText,
        FTS_DICTIONARY_CHUNK_MAGIC,
        &dictionary,
        &block_pointers,
        &mut rows,
    )?;
    let mut metadata = Vec::with_capacity(256);
    metadata.extend_from_slice(FTS_METADATA_MAGIC);
    metadata.push(SEARCH_SNAPSHOT_VERSION);
    encode_string(&mut metadata, table_name)?;
    encode_string(&mut metadata, index_name)?;
    encode_u64(&mut metadata, table_row_count);
    encode_u32(&mut metadata, table_checksum);
    encode_u64(&mut metadata, content_signature);
    encode_u32(&mut metadata, chunk_count);
    encode_u64(
        &mut metadata,
        u64::try_from(dictionary.len())
            .map_err(|_| DbError::constraint("fulltext dictionary size exceeds u64"))?,
    );
    let config_json = serde_json::to_vec(config)
        .map_err(|error| DbError::internal(format!("failed to encode analyzer config: {error}")))?;
    encode_bytes(&mut metadata, &config_json)?;
    encode_u64(&mut metadata, non_empty_document_count);
    encode_u64(&mut metadata, total_document_length);
    encode_pointer(&mut metadata, doc_lengths_pointer);
    finish_snapshot_directory(blocks.store, &metadata, &mut rows)
}

fn encode_doc_lengths(document_lengths: &[(u64, u32)]) -> Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(document_lengths.len().saturating_mul(2) + 32);
    payload.extend_from_slice(FTS_DOC_LENGTHS_MAGIC);
    payload.push(SEARCH_SNAPSHOT_VERSION);
    let base = document_lengths.first().map_or(0, |(row_id, _)| *row_id);
    let dense = document_lengths
        .iter()
        .enumerate()
        .all(|(offset, (row_id, _))| *row_id == base.saturating_add(offset as u64))
        && document_lengths.len() <= u32::MAX as usize;
    encode_i64(
        &mut payload,
        i64::try_from(base).map_err(|_| DbError::constraint("document row id exceeds i64"))?,
    );
    encode_u32(
        &mut payload,
        u32::try_from(document_lengths.len())
            .map_err(|_| DbError::constraint("document length count exceeds u32"))?,
    );
    payload.push(u8::from(!dense));
    if dense {
        for (_, doc_len) in document_lengths {
            encode_varint(&mut payload, u64::from(*doc_len));
        }
    } else {
        let mut previous = 0u64;
        for (row_id, doc_len) in document_lengths {
            let delta = row_id
                .checked_sub(previous)
                .ok_or_else(|| DbError::internal("document row ids are not sorted"))?;
            encode_varint(&mut payload, delta);
            encode_varint(&mut payload, u64::from(*doc_len));
            previous = *row_id;
        }
    }
    Ok(payload)
}

fn decode_doc_lengths(payload: &[u8]) -> Result<()> {
    let mut cursor = Cursor::new(payload);
    let magic = cursor.read_slice(FTS_DOC_LENGTHS_MAGIC.len())?;
    if magic != FTS_DOC_LENGTHS_MAGIC {
        return Err(DbError::corruption("fulltext doc length magic is invalid"));
    }
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported fulltext doc length version",
        ));
    }
    let _base = cursor.read_i64()?;
    let count = cursor.read_u32()? as usize;
    let sparse = cursor.read_u8()? != 0;
    let mut previous = 0u64;
    for _ in 0..count {
        if sparse {
            let delta = read_cursor_varint(&mut cursor)?;
            previous = previous
                .checked_add(delta)
                .ok_or_else(|| DbError::corruption("doc length row id overflow"))?;
        }
        let _doc_len = u32::try_from(read_cursor_varint(&mut cursor)?)
            .map_err(|_| DbError::corruption("document length exceeds u32"))?;
    }
    Ok(())
}

fn load_snapshot_meta<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<Option<SearchSnapshotMeta>> {
    let view = crate::btree::table::TableBtreeView::new(store, Some(root_page_id));
    let Some(row) = view.get_row(0)? else {
        return Ok(None);
    };
    let Some(Value::Blob(metadata)) = row.values.first() else {
        return Ok(None);
    };
    let kind = if metadata.starts_with(FTS_METADATA_MAGIC) {
        SearchSnapshotKind::FullText
    } else if metadata.starts_with(TRIGRAM_METADATA_MAGIC) {
        SearchSnapshotKind::Trigram
    } else {
        return Ok(None);
    };
    let mut cursor = Cursor::new(metadata);
    let magic = cursor.read_slice(8)?;
    if magic != kind.metadata_magic() {
        return Ok(None);
    }
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Ok(None);
    }
    let table_name = cursor.read_string()?;
    let _index_name = cursor.read_string()?;
    let table_row_count = cursor.read_u64()?;
    let _table_checksum = cursor.read_u32()?;
    let _content_signature = cursor.read_u64()?;
    let dictionary_chunk_count = cursor.read_u32()?;
    let term_count = cursor.read_u64()?;
    let mut meta = SearchSnapshotMeta {
        kind,
        table_name,
        table_row_count,
        dictionary_chunk_count,
        analyzer: None,
        non_empty_document_count: 0,
        total_document_length: 0,
        doc_lengths_pointer: None,
        postings_threshold: 0,
    };
    match kind {
        SearchSnapshotKind::FullText => {
            let config_bytes = read_length_prefixed_bytes(&mut cursor)?;
            meta.analyzer = Some(serde_json::from_slice(config_bytes).map_err(|error| {
                DbError::corruption(format!(
                    "fulltext snapshot analyzer config is invalid: {error}"
                ))
            })?);
            meta.non_empty_document_count = cursor.read_u64()?;
            meta.total_document_length = cursor.read_u64()?;
            meta.doc_lengths_pointer = Some(decode_pointer(&mut cursor)?);
            let _ = term_count;
        }
        SearchSnapshotKind::Trigram => {
            meta.postings_threshold = usize::try_from(cursor.read_u64()?)
                .map_err(|_| DbError::corruption("trigram posting threshold exceeds usize"))?;
            let _ = term_count;
        }
    }
    Ok(Some(meta))
}

/// Returns `(document_count, term_count)` for a persisted full-text snapshot.
///
/// `ANALYZE` refreshes `index_stats` from these counts instead of rebuilding
/// the inverted index or materializing the base table (DDB-123).
pub(crate) fn persisted_fulltext_stats<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<Option<(u64, u64)>> {
    let view = crate::btree::table::TableBtreeView::new(store, Some(root_page_id));
    let Some(row) = view.get_row(0)? else {
        return Ok(None);
    };
    let Some(Value::Blob(metadata)) = row.values.first() else {
        return Ok(None);
    };
    if !metadata.starts_with(FTS_METADATA_MAGIC) {
        return Ok(None);
    }
    let mut cursor = Cursor::new(metadata);
    let _magic = cursor.read_slice(FTS_METADATA_MAGIC.len())?;
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Ok(None);
    }
    let _table_name = cursor.read_string()?;
    let _index_name = cursor.read_string()?;
    let _table_row_count = cursor.read_u64()?;
    let _table_checksum = cursor.read_u32()?;
    let _content_signature = cursor.read_u64()?;
    let _dictionary_chunk_count = cursor.read_u32()?;
    let term_count = cursor.read_u64()?;
    let _config_bytes = read_length_prefixed_bytes(&mut cursor)?;
    let _non_empty_document_count = cursor.read_u64()?;
    let _total_document_length = cursor.read_u64()?;
    let doc_lengths_pointer = decode_pointer(&mut cursor)?;
    let payload = read_overflow(store, doc_lengths_pointer)?;
    let document_count = doc_lengths_document_count(&payload)?;
    Ok(Some((document_count, term_count)))
}

fn doc_lengths_document_count(payload: &[u8]) -> Result<u64> {
    let mut cursor = Cursor::new(payload);
    if cursor.read_slice(FTS_DOC_LENGTHS_MAGIC.len())? != FTS_DOC_LENGTHS_MAGIC {
        return Err(DbError::corruption("fulltext doc length magic is invalid"));
    }
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported fulltext doc length version",
        ));
    }
    let _base_row_id = cursor.read_i64()?;
    Ok(u64::from(cursor.read_u32()?))
}

fn load_cached_search_snapshot<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<Option<Arc<CachedSearchSnapshot>>> {
    if let Some(snapshot) = cached_search_snapshot(root_page_id) {
        return Ok(Some(snapshot));
    }
    let Some(meta) = load_snapshot_meta(store, root_page_id)? else {
        return Ok(None);
    };
    let snapshot = Arc::new(CachedSearchSnapshot {
        kind: meta.kind,
        table_name: meta.table_name,
        table_row_count: meta.table_row_count,
        dictionary_chunk_count: meta.dictionary_chunk_count,
        analyzer: meta.analyzer,
        non_empty_document_count: meta.non_empty_document_count,
        total_document_length: meta.total_document_length,
        postings_threshold: meta.postings_threshold,
        trigram_posting_cache: Mutex::new(HashMap::new()),
        fulltext_posting_cache: Mutex::new(HashMap::new()),
    });
    store_cached_search_snapshot(root_page_id, Arc::clone(&snapshot));
    Ok(Some(snapshot))
}

/// Validates that a snapshot still describes `state`'s table image.
fn snapshot_matches_table(snapshot: &CachedSearchSnapshot, state: PersistedTableState) -> bool {
    // The table payload may be re-encoded (legacy payload -> paged manifest)
    // after the snapshot is written, which changes the payload checksum without
    // changing any row, so the row count is the authoritative identity here.
    // DML invalidates the root before any row can change (ADR 0235).
    state.row_count == 0
        || snapshot.table_row_count == u64::try_from(state.row_count).unwrap_or(u64::MAX)
}

/// Reads one dictionary chunk descriptor: `(first_key, chunk pointer, count)`.
fn read_dictionary_descriptor<S: PageStore>(
    view: &crate::btree::table::TableBtreeView<'_, S>,
    chunk_index: u32,
) -> Result<(Vec<u8>, OverflowPointer, u32)> {
    let row = view
        .get_row(i64::from(chunk_index) + 1)?
        .ok_or_else(|| DbError::corruption("search dictionary chunk descriptor is missing"))?;
    let Some(Value::Blob(descriptor)) = row.values.first() else {
        return Err(DbError::corruption(
            "search dictionary chunk descriptor is not a blob",
        ));
    };
    let mut cursor = Cursor::new(descriptor);
    // The first key is not length-prefixed (it is the descriptor's prefix); the
    // descriptor layout is [key bytes][pointer][entry_count]. Key length is
    // implied by the remaining 17 bytes.
    let fixed_len = 4 + 4 + 1 + 4;
    if descriptor.len() < fixed_len {
        return Err(DbError::corruption(
            "search dictionary chunk descriptor is truncated",
        ));
    }
    let key_len = descriptor.len() - fixed_len;
    let key = cursor.read_slice(key_len)?.to_vec();
    let pointer = decode_pointer(&mut cursor)?;
    let count = cursor.read_u32()?;
    Ok((key, pointer, count))
}

/// Finds the dictionary chunk whose first key can contain `key`.
fn find_dictionary_chunk<S: PageStore>(
    store: &S,
    snapshot: &CachedSearchSnapshot,
    root_page_id: PageId,
    key: &[u8],
) -> Result<Option<(OverflowPointer, u32)>> {
    let view = crate::btree::table::TableBtreeView::new(store, Some(root_page_id));
    let chunk_count = snapshot.dictionary_chunk_count;
    if chunk_count == 0 {
        return Ok(None);
    }
    let mut low = 0u32;
    let mut high = chunk_count;
    while low < high {
        let mid = low + (high - low) / 2;
        let (first_key, _, _) = read_dictionary_descriptor(&view, mid)?;
        if first_key.as_slice() < key {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    let index = low.saturating_sub(1);
    let (_, pointer, count) = read_dictionary_descriptor(&view, index)?;
    Ok(Some((pointer, count)))
}

fn read_postings_bytes<S: PageStore>(
    store: &S,
    pointer: OverflowPointer,
    offset: u32,
    len: u32,
) -> Result<Vec<u8>> {
    let payload = read_overflow(store, pointer)?;
    let start = offset as usize;
    let end = start
        .checked_add(len as usize)
        .ok_or_else(|| DbError::corruption("search postings slice overflow"))?;
    let bytes = payload
        .get(start..end)
        .ok_or_else(|| DbError::corruption("search postings slice is truncated"))?;
    Ok(bytes.to_vec())
}

/// Looks up the posting list for one full-text term.
fn fulltext_term_postings<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    snapshot: &CachedSearchSnapshot,
    term: &str,
) -> Result<Option<Vec<(u64, u32, u32)>>> {
    let key = term.as_bytes();
    if let Ok(cache) = snapshot.fulltext_posting_cache.lock()
        && let Some(postings) = cache.get(term)
    {
        return Ok(Some(postings.as_ref().clone()));
    }
    let Some((chunk_pointer, entry_count)) =
        find_dictionary_chunk(store, snapshot, root_page_id, key)?
    else {
        return Ok(None);
    };
    let payload = read_overflow(store, chunk_pointer)?;
    let mut cursor = Cursor::new(&payload);
    let magic = cursor.read_slice(FTS_DICTIONARY_CHUNK_MAGIC.len())?;
    if magic != FTS_DICTIONARY_CHUNK_MAGIC {
        return Err(DbError::corruption(
            "fulltext dictionary chunk magic is invalid",
        ));
    }
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported fulltext dictionary chunk version",
        ));
    }
    let entries = cursor.read_u32()?;
    if entries != entry_count {
        return Err(DbError::corruption(
            "fulltext dictionary chunk entry count mismatch",
        ));
    }
    for _ in 0..entries {
        let candidate = read_length_prefixed_bytes(&mut cursor)?;
        let _frequency = cursor.read_u32()?;
        let pointer = decode_pointer(&mut cursor)?;
        let offset = cursor.read_u32()?;
        let len = cursor.read_u32()?;
        if candidate == key {
            let bytes = read_postings_bytes(store, pointer, offset, len)?;
            let postings = decode_fts_postings(&bytes)?;
            if let Ok(mut cache) = snapshot.fulltext_posting_cache.lock()
                && cache.len() < 1024
            {
                cache.insert(term.to_string(), Arc::new(postings.clone()));
            }
            return Ok(Some(postings));
        }
    }
    Ok(None)
}

fn trigram_postings<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    snapshot: &CachedSearchSnapshot,
    trigram: u32,
) -> Result<Option<Vec<u64>>> {
    let key = trigram.to_be_bytes();
    if let Ok(cache) = snapshot.trigram_posting_cache.lock()
        && let Some(postings) = cache.get(&trigram)
    {
        return Ok(Some(postings.as_ref().clone()));
    }
    let Some((chunk_pointer, entry_count)) =
        find_dictionary_chunk(store, snapshot, root_page_id, &key)?
    else {
        return Ok(None);
    };
    let payload = read_overflow(store, chunk_pointer)?;
    let mut cursor = Cursor::new(&payload);
    let magic = cursor.read_slice(TRIGRAM_DICTIONARY_CHUNK_MAGIC.len())?;
    if magic != TRIGRAM_DICTIONARY_CHUNK_MAGIC {
        return Err(DbError::corruption(
            "trigram dictionary chunk magic is invalid",
        ));
    }
    let version = cursor.read_u8()?;
    if version != SEARCH_SNAPSHOT_VERSION {
        return Err(DbError::corruption(
            "unsupported trigram dictionary chunk version",
        ));
    }
    let entries = cursor.read_u32()?;
    if entries != entry_count {
        return Err(DbError::corruption(
            "trigram dictionary chunk entry count mismatch",
        ));
    }
    for _ in 0..entries {
        let candidate = read_length_prefixed_bytes(&mut cursor)?;
        let _frequency = cursor.read_u32()?;
        let pointer = decode_pointer(&mut cursor)?;
        let offset = cursor.read_u32()?;
        let len = cursor.read_u32()?;
        if candidate == key {
            let bytes = read_postings_bytes(store, pointer, offset, len)?;
            let postings = decode_trigram_postings(&bytes)?;
            if let Ok(mut cache) = snapshot.trigram_posting_cache.lock()
                && cache.len() < 1024
            {
                cache.insert(trigram, Arc::new(postings.clone()));
            }
            return Ok(Some(postings));
        }
    }
    Ok(None)
}

/// Returns the persisted trigram candidate row ids for `pattern`, applying the
/// same minimum-length and posting-count guardrails as the runtime index.
///
/// Returns `Ok(None)` when the pattern cannot use an index or the snapshot is
/// absent/stale, so the caller can keep the existing fallback behavior.
pub(crate) fn persisted_trigram_candidates<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    state: PersistedTableState,
    table_name: &str,
    pattern: &str,
    has_additional_filter: bool,
) -> Result<Option<Vec<u64>>> {
    let Some(snapshot) = load_cached_search_snapshot(store, root_page_id)? else {
        return Ok(None);
    };
    if snapshot.kind != SearchSnapshotKind::Trigram
        || !snapshot.table_name.eq_ignore_ascii_case(table_name)
        || !snapshot_matches_table(&snapshot, state)
    {
        return Ok(None);
    }
    let tokens = like_required_tokens(pattern);
    if tokens.is_empty() {
        return Ok(None);
    }
    let mut postings = Vec::with_capacity(tokens.len());
    for token in tokens {
        let Some(rows) = trigram_postings(store, root_page_id, &snapshot, token)? else {
            return Ok(Some(Vec::new()));
        };
        postings.push(rows);
    }
    postings.sort_by_key(|rows| rows.len());
    let rarest_count = postings.first().map_or(0, Vec::len);
    let decision = decide_guardrails_for_len(
        like_required_char_len(pattern),
        rarest_count,
        has_additional_filter,
        snapshot.postings_threshold,
    );
    let mut candidates = intersect_row_id_lists(&postings);
    match decision {
        GuardrailDecision::UseIndex => Ok(Some(candidates)),
        GuardrailDecision::CapResults { limit } => {
            candidates.truncate(limit);
            Ok(Some(candidates))
        }
        GuardrailDecision::TooShort | GuardrailDecision::RequireAdditionalFilter => Ok(None),
    }
}

fn intersect_row_id_lists(lists: &[Vec<u64>]) -> Vec<u64> {
    let Some(first) = lists.first() else {
        return Vec::new();
    };
    let mut intersection = first.clone();
    if !intersection.windows(2).all(|pair| pair[0] <= pair[1]) {
        intersection.sort_unstable();
        intersection.dedup();
    }
    for list in lists.iter().skip(1) {
        if intersection.is_empty() || list.is_empty() {
            intersection.clear();
            break;
        }
        let sorted_buf: Vec<u64>;
        let right: &[u64] = if list.windows(2).all(|pair| pair[0] <= pair[1]) {
            list.as_slice()
        } else {
            let mut copy = list.clone();
            copy.sort_unstable();
            copy.dedup();
            sorted_buf = copy;
            sorted_buf.as_slice()
        };
        let mut write = 0usize;
        let mut j = 0usize;
        for i in 0..intersection.len() {
            let target = intersection[i];
            while j < right.len() && right[j] < target {
                j += 1;
            }
            if j == right.len() {
                break;
            }
            if right[j] == target {
                intersection[write] = target;
                write += 1;
                j += 1;
            }
        }
        intersection.truncate(write);
        if intersection.is_empty() {
            break;
        }
    }
    intersection
}

/// Runs a postings-resolvable full-text query against a persisted snapshot and
/// returns the same top-k hits (score descending, row id ascending) as the
/// runtime index. Returns `Ok(None)` for query shapes that need document-level
/// position information; callers then use the existing rebuild path.
pub(crate) fn persisted_fulltext_search<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    state: PersistedTableState,
    table_name: &str,
    query_text: &str,
    limit: usize,
) -> Result<Option<Vec<FullTextSearchHit>>> {
    let Some(snapshot) = load_cached_search_snapshot(store, root_page_id)? else {
        return Ok(None);
    };
    if snapshot.kind != SearchSnapshotKind::FullText
        || !snapshot.table_name.eq_ignore_ascii_case(table_name)
        || !snapshot_matches_table(&snapshot, state)
    {
        return Ok(None);
    }
    let Some(config) = snapshot.analyzer.as_ref() else {
        return Ok(None);
    };
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }
    let query = match parse_fts_query(query_text) {
        Ok(query) => query,
        Err(error) => return Err(DbError::sql(error.message)),
    };
    if !query
        .clauses
        .iter()
        .flatten()
        .all(|term| !term.excluded && term.kind == FtsQueryTermKind::Word)
    {
        // Phrases, prefixes, and excluded terms need positional/document-level
        // data that the snapshot does not persist.
        return Ok(None);
    }

    // Analyze each term and resolve its posting list once.
    let mut postings_cache = HashMap::<String, Vec<(u64, u32, u32)>>::new();
    let mut clause_tokens = Vec::with_capacity(query.clauses.len());
    let mut scoring_terms = BTreeSet::new();
    for clause in &query.clauses {
        let mut tokens = Vec::new();
        for term in clause {
            for token in config.analyze(&term.text) {
                if !tokens.contains(&token) {
                    tokens.push(token.clone());
                }
                scoring_terms.insert(token);
            }
        }
        if tokens.is_empty() {
            return Ok(Some(Vec::new()));
        }
        clause_tokens.push(tokens);
    }
    for token in &scoring_terms {
        let postings =
            fulltext_term_postings(store, root_page_id, &snapshot, token)?.unwrap_or_default();
        postings_cache.insert(token.clone(), postings);
    }
    let context = Bm25Context {
        corpus_size: snapshot.non_empty_document_count as f64,
        avg_doc_len: if snapshot.non_empty_document_count == 0 {
            0.0
        } else {
            snapshot.total_document_length as f64 / snapshot.non_empty_document_count as f64
        },
        ..Bm25Context::default()
    };
    let scoring_stats = scoring_terms
        .iter()
        .map(|term| (term.clone(), postings_cache.get(term).map_or(0, Vec::len)))
        .collect::<Vec<_>>();

    // Candidate set is the union of per-clause intersections, matching
    // `candidate_row_ids_for_query`.
    let mut candidates = BTreeSet::new();
    for tokens in &clause_tokens {
        let lists = tokens
            .iter()
            .map(|token| {
                postings_cache
                    .get(token)
                    .map(|postings| postings.iter().map(|(row_id, _, _)| *row_id).collect())
                    .unwrap_or_default()
            })
            .collect::<Vec<Vec<u64>>>();
        candidates.extend(intersect_row_id_lists(&lists));
    }
    let mut hits = Vec::with_capacity(candidates.len());
    for row_id in candidates {
        let mut doc_len = None;
        let mut term_stats = Vec::with_capacity(scoring_stats.len());
        for (term, doc_freq) in &scoring_stats {
            let Some(postings) = postings_cache.get(term) else {
                continue;
            };
            let Ok(index) = postings.binary_search_by_key(&row_id, |(candidate, _, _)| *candidate)
            else {
                continue;
            };
            let (_, term_freq, posting_doc_len) = postings[index];
            doc_len.get_or_insert(posting_doc_len);
            term_stats.push(Bm25TermStats {
                term_freq: f64::from(term_freq),
                doc_freq: *doc_freq as f64,
            });
        }
        let Some(doc_len) = doc_len else {
            continue;
        };
        let score = bm25_score_iter(
            &context,
            &Bm25DocumentStats {
                doc_len: f64::from(doc_len),
            },
            term_stats,
        );
        hits.push(FullTextSearchHit { row_id, score });
    }
    if hits.len() > limit {
        let cmp = |left: &FullTextSearchHit, right: &FullTextSearchHit| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.row_id.cmp(&right.row_id))
        };
        hits.select_nth_unstable_by(limit - 1, cmp);
        hits.truncate(limit);
    }
    hits.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.row_id.cmp(&right.row_id))
    });
    Ok(Some(hits))
}

/// Frees the pager pages referenced by a search snapshot.
pub(crate) fn free_search_snapshot<S: PageStore>(
    store: &mut S,
    root_page_id: PageId,
) -> Result<()> {
    let mut overflow_pages = Vec::new();
    {
        let view = crate::btree::table::TableBtreeView::new(&*store, Some(root_page_id));
        let mut cursor = view.cursor_from_start()?;
        while let Some(row) = cursor.next()? {
            let Some(Value::Blob(bytes)) = row.values.first() else {
                continue;
            };
            if row.row_id == 0 {
                if let Some(pointer) = metadata_doc_lengths_pointer(bytes)? {
                    overflow_pages.push(pointer.head_page_id);
                }
                continue;
            }
            if let Some(pointer) = dictionary_chunk_pointer(bytes)? {
                overflow_pages.push(pointer.head_page_id);
            }
        }
    }
    for head_page_id in overflow_pages {
        if head_page_id != 0 {
            free_overflow(store, head_page_id)?;
        }
    }
    crate::btree::table::free_table_btree(store, Some(root_page_id))?;
    Ok(())
}

fn metadata_doc_lengths_pointer(metadata: &[u8]) -> Result<Option<OverflowPointer>> {
    let kind = if metadata.starts_with(FTS_METADATA_MAGIC) {
        SearchSnapshotKind::FullText
    } else if metadata.starts_with(TRIGRAM_METADATA_MAGIC) {
        SearchSnapshotKind::Trigram
    } else {
        return Ok(None);
    };
    if kind != SearchSnapshotKind::FullText {
        return Ok(None);
    }
    let mut cursor = Cursor::new(metadata);
    let _ = cursor.read_slice(8)?;
    let _ = cursor.read_u8()?;
    let _ = cursor.read_string()?;
    let _ = cursor.read_string()?;
    let _ = cursor.read_u64()?;
    let _ = cursor.read_u32()?;
    let _ = cursor.read_u64()?;
    let _ = cursor.read_u32()?;
    let _ = cursor.read_u64()?;
    let _ = read_length_prefixed_bytes(&mut cursor)?;
    let _ = cursor.read_u64()?;
    let _ = cursor.read_u64()?;
    Ok(Some(decode_pointer(&mut cursor)?))
}

fn dictionary_chunk_pointer(descriptor: &[u8]) -> Result<Option<OverflowPointer>> {
    let fixed_len = 4 + 4 + 1 + 4;
    if descriptor.len() < fixed_len {
        return Ok(None);
    }
    let mut cursor = Cursor::new(&descriptor[descriptor.len() - fixed_len..]);
    Ok(Some(decode_pointer(&mut cursor)?))
}

/// Validates every dictionary chunk, postings block, and document-length
/// section of a search snapshot. Used by `verify_index` and `doctor`.
pub(crate) fn validate_search_snapshot<S: PageStore>(
    store: &S,
    root_page_id: PageId,
) -> Result<bool> {
    let Some(meta) = load_snapshot_meta(store, root_page_id)? else {
        return Ok(false);
    };
    let view = crate::btree::table::TableBtreeView::new(store, Some(root_page_id));
    for chunk_index in 0..meta.dictionary_chunk_count {
        let (first_key, pointer, count) = read_dictionary_descriptor(&view, chunk_index)?;
        if count == 0 {
            return Ok(false);
        }
        let payload = read_overflow(store, pointer)?;
        let mut cursor = Cursor::new(&payload);
        let expected_magic = match meta.kind {
            SearchSnapshotKind::FullText => FTS_DICTIONARY_CHUNK_MAGIC,
            SearchSnapshotKind::Trigram => TRIGRAM_DICTIONARY_CHUNK_MAGIC,
        };
        if cursor.read_slice(8)? != expected_magic {
            return Ok(false);
        }
        if cursor.read_u8()? != SEARCH_SNAPSHOT_VERSION {
            return Ok(false);
        }
        if cursor.read_u32()? != count {
            return Ok(false);
        }
        for entry_index in 0..count {
            let key = read_length_prefixed_bytes(&mut cursor)?.to_vec();
            if entry_index == 0 && key != first_key {
                return Ok(false);
            }
            let _frequency = cursor.read_u32()?;
            let postings_pointer = decode_pointer(&mut cursor)?;
            let offset = cursor.read_u32()?;
            let len = cursor.read_u32()?;
            let bytes = read_postings_bytes(store, postings_pointer, offset, len)?;
            let valid = match meta.kind {
                SearchSnapshotKind::FullText => decode_fts_postings(&bytes).is_ok(),
                SearchSnapshotKind::Trigram => decode_trigram_postings(&bytes).is_ok(),
            };
            if !valid {
                return Ok(false);
            }
        }
    }
    if meta.kind == SearchSnapshotKind::FullText
        && let Some(pointer) = meta.doc_lengths_pointer
    {
        let payload = read_overflow(store, pointer)?;
        if decode_doc_lengths(&payload).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}
