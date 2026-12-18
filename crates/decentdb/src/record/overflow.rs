//! Overflow-page storage for large record payloads.
//!
//! Implements:
//! - design/adr/0020-overflow-pages-for-blobs.md
//! - design/adr/0031-overflow-page-format.md

use std::ops::Range;
use std::sync::Arc;

use crate::error::{DbError, Result};
use crate::record::compression::{CompressionMode, decompress, maybe_compress};
use crate::storage::checksum::{crc32c_extend, crc32c_patch_bytes};
use crate::storage::page::{PageId, PageStore};

type ChainPages = Vec<(PageId, Arc<[u8]>)>;

pub(crate) const OVERFLOW_HEADER_SIZE: usize = 8;
const FLAG_COMPRESSED: u8 = 0x01;
const FLAG_TABLE_PAGED_MANIFEST: u8 = 0x02;
const FLAG_TABLE_PAGE_BTREE: u8 = 0x04;

/// Cached page IDs for an overflow chain.  Used by
/// [`rewrite_overflow_cached`] to skip the chain walk and compare pages
/// lazily via memcmp instead of reading the entire chain upfront.
#[derive(Clone, Debug, Default)]
pub(crate) struct OverflowChainCache {
    pub(crate) page_ids: Vec<PageId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OverflowPointer {
    pub(crate) head_page_id: PageId,
    pub(crate) logical_len: u32,
    pub(crate) flags: u8,
}

impl OverflowPointer {
    #[must_use]
    pub(crate) fn is_compressed(self) -> bool {
        self.flags & FLAG_COMPRESSED != 0
    }

    #[must_use]
    pub(crate) fn is_table_paged_manifest(self) -> bool {
        self.flags & FLAG_TABLE_PAGED_MANIFEST != 0
    }

    #[must_use]
    pub(crate) fn with_table_paged_manifest(mut self, paged: bool) -> Self {
        if paged {
            self.flags |= FLAG_TABLE_PAGED_MANIFEST;
        } else {
            self.flags &= !FLAG_TABLE_PAGED_MANIFEST;
        }
        self
    }

    /// True when the pointer's head page is a clustered table B+tree root.
    /// The row count and checksum live in the persisted table state exactly as
    /// they do for a paged manifest.
    #[must_use]
    pub(crate) fn is_table_page_btree(self) -> bool {
        self.flags & FLAG_TABLE_PAGE_BTREE != 0
    }

    #[must_use]
    pub(crate) fn with_table_page_btree(mut self, page_btree: bool) -> Self {
        if page_btree {
            self.flags |= FLAG_TABLE_PAGE_BTREE;
        } else {
            self.flags &= !FLAG_TABLE_PAGE_BTREE;
        }
        self
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct OverflowTailInfo {
    pub(crate) page_id: PageId,
    pub(crate) chunk_len: usize,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct OverflowBytePatch<'a> {
    /// Byte offset in the uncompressed overflow payload.
    pub(crate) offset: usize,
    /// Replacement bytes for the given range.
    pub(crate) bytes: &'a [u8],
}

pub(crate) fn write_overflow<S: PageStore>(
    store: &mut S,
    bytes: &[u8],
    compression: CompressionMode,
) -> Result<OverflowPointer> {
    let compressed = maybe_compress(bytes, compression);
    let flags = if compressed.compressed {
        FLAG_COMPRESSED
    } else {
        0
    };
    let head_page_id = write_chain(store, &compressed.bytes)?;
    Ok(OverflowPointer {
        head_page_id,
        logical_len: u32::try_from(bytes.len())
            .map_err(|_| DbError::constraint("overflow payload exceeds u32 logical length"))?,
        flags,
    })
}

pub(crate) fn rewrite_overflow_with_metadata<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    bytes: &[u8],
    compression: CompressionMode,
) -> Result<(OverflowPointer, OverflowChainCache, OverflowTailInfo)> {
    let compressed = maybe_compress(bytes, compression);
    let flags = if compressed.compressed {
        FLAG_COMPRESSED
    } else {
        0
    };
    let logical_len = u32::try_from(bytes.len())
        .map_err(|_| DbError::constraint("overflow payload exceeds u32 logical length"))?;

    if compressed.bytes.is_empty() {
        if previous.head_page_id != 0 {
            free_overflow(store, previous.head_page_id)?;
        }
        return Ok((
            OverflowPointer {
                head_page_id: 0,
                logical_len,
                flags,
            },
            OverflowChainCache {
                page_ids: Vec::new(),
            },
            OverflowTailInfo::default(),
        ));
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;
    let needed_pages = compressed.bytes.len().div_ceil(chunk_capacity);
    let page_ids = if previous.head_page_id == 0 {
        let mut page_ids = Vec::with_capacity(needed_pages);
        for _ in 0..needed_pages {
            page_ids.push(store.allocate_page()?);
        }
        write_chain_pages(
            store,
            &page_ids,
            &compressed.bytes,
            page_size,
            chunk_capacity,
            false,
            None,
        )?;
        page_ids
    } else {
        let existing_chain_pages = collect_chain_pages(store, previous.head_page_id)?;
        let mut page_ids = existing_chain_pages
            .iter()
            .map(|(page_id, _)| *page_id)
            .collect::<Vec<_>>();
        if page_ids.len() < needed_pages {
            for _ in 0..(needed_pages - page_ids.len()) {
                page_ids.push(store.allocate_page()?);
            }
        }
        write_chain_pages(
            store,
            &page_ids[..needed_pages],
            &compressed.bytes,
            page_size,
            chunk_capacity,
            true,
            Some(&existing_chain_pages),
        )?;
        for page_id in page_ids.drain(needed_pages..) {
            store.free_page(page_id)?;
        }
        page_ids
    };
    let head_page_id = page_ids[0];
    let tail = if !compressed.compressed {
        let rem = compressed.bytes.len() % chunk_capacity;
        OverflowTailInfo {
            page_id: *page_ids.last().unwrap_or(&0),
            chunk_len: if rem == 0 { chunk_capacity } else { rem },
        }
    } else {
        OverflowTailInfo::default()
    };

    Ok((
        OverflowPointer {
            head_page_id,
            logical_len,
            flags,
        },
        OverflowChainCache { page_ids },
        tail,
    ))
}

pub(crate) fn rewrite_overflow<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    bytes: &[u8],
    compression: CompressionMode,
) -> Result<OverflowPointer> {
    let compressed = maybe_compress(bytes, compression);
    let flags = if compressed.compressed {
        FLAG_COMPRESSED
    } else {
        0
    };
    let logical_len = u32::try_from(bytes.len())
        .map_err(|_| DbError::constraint("overflow payload exceeds u32 logical length"))?;

    if compressed.bytes.is_empty() {
        if previous.head_page_id != 0 {
            free_overflow(store, previous.head_page_id)?;
        }
        return Ok(OverflowPointer {
            head_page_id: 0,
            logical_len,
            flags,
        });
    }

    if previous.head_page_id == 0 {
        let head_page_id = write_chain(store, &compressed.bytes)?;
        return Ok(OverflowPointer {
            head_page_id,
            logical_len,
            flags,
        });
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;
    let needed_pages = compressed.bytes.len().div_ceil(chunk_capacity);
    let existing_chain_pages = collect_chain_pages(store, previous.head_page_id)?;
    let mut page_ids = existing_chain_pages
        .iter()
        .map(|(page_id, _)| *page_id)
        .collect::<Vec<_>>();
    if page_ids.len() < needed_pages {
        for _ in 0..(needed_pages - page_ids.len()) {
            page_ids.push(store.allocate_page()?);
        }
    }
    let head_page_id = page_ids[0];
    write_chain_pages(
        store,
        &page_ids[..needed_pages],
        &compressed.bytes,
        page_size,
        chunk_capacity,
        true,
        Some(&existing_chain_pages),
    )?;
    for page_id in page_ids.into_iter().skip(needed_pages) {
        store.free_page(page_id)?;
    }

    Ok(OverflowPointer {
        head_page_id,
        logical_len,
        flags,
    })
}

/// Like [`rewrite_overflow`] but uses a cached chain of page IDs and per-page
/// Rewrite an overflow chain using cached page IDs, comparing pages lazily
/// via vectorized memcmp instead of hashing.  Returns the updated pointer
/// together with a fresh [`OverflowChainCache`] for the next call.
///
/// Callers must pass `bytes` that are **uncompressed** (this function always
/// stores uncompressed data and sets flags to 0).
pub(crate) fn rewrite_overflow_cached<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    bytes: &[u8],
    cached_page_ids: &[PageId],
    skip_first_n_pages: usize,
) -> Result<(OverflowPointer, OverflowChainCache, OverflowTailInfo)> {
    rewrite_overflow_cached_with_dirty_byte_range(
        store,
        previous,
        bytes,
        cached_page_ids,
        skip_first_n_pages,
        None,
    )
}

/// Like [`rewrite_overflow_cached`] but allows callers to limit the dirty
/// overflow page window when the page count is unchanged.
pub(crate) fn rewrite_overflow_cached_with_dirty_byte_range<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    bytes: &[u8],
    cached_page_ids: &[PageId],
    skip_first_n_pages: usize,
    dirty_byte_range: Option<Range<usize>>,
) -> Result<(OverflowPointer, OverflowChainCache, OverflowTailInfo)> {
    if let Some(range) = dirty_byte_range {
        let ranges = [range];
        return rewrite_overflow_cached_with_dirty_byte_ranges(
            store,
            previous,
            bytes,
            cached_page_ids,
            skip_first_n_pages,
            Some(&ranges),
        );
    }
    rewrite_overflow_cached_with_dirty_byte_ranges(
        store,
        previous,
        bytes,
        cached_page_ids,
        skip_first_n_pages,
        None,
    )
}

/// Like [`rewrite_overflow_cached`] but allows callers to limit the dirty
/// overflow page windows. This is useful for resident-table DELETE, where the
/// row-count header and shifted tail are dirty but the middle of the payload is
/// unchanged.
pub(crate) fn rewrite_overflow_cached_with_dirty_byte_ranges<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    bytes: &[u8],
    cached_page_ids: &[PageId],
    skip_first_n_pages: usize,
    dirty_byte_ranges: Option<&[Range<usize>]>,
) -> Result<(OverflowPointer, OverflowChainCache, OverflowTailInfo)> {
    let logical_len = u32::try_from(bytes.len())
        .map_err(|_| DbError::constraint("overflow payload exceeds u32 logical length"))?;

    if bytes.is_empty() {
        if previous.head_page_id != 0 {
            free_overflow(store, previous.head_page_id)?;
        }
        return Ok((
            OverflowPointer {
                head_page_id: 0,
                logical_len,
                flags: 0,
            },
            OverflowChainCache::default(),
            OverflowTailInfo::default(),
        ));
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;
    let needed_pages = bytes.len().div_ceil(chunk_capacity);

    // Reuse cached page IDs; allocate extras only if the payload grew.
    let mut page_ids = Vec::with_capacity(needed_pages);
    for i in 0..needed_pages {
        if i < cached_page_ids.len() {
            page_ids.push(cached_page_ids[i]);
        } else {
            page_ids.push(store.allocate_page()?);
        }
    }

    let rewrite_page_ranges = dirty_byte_ranges
        .filter(|ranges| !ranges.is_empty())
        .map(|ranges| {
            let mut page_ranges = Vec::with_capacity(ranges.len() + 1);
            for dirty_range in ranges {
                let range_start = dirty_range.start.min(bytes.len());
                let range_end = dirty_range.end.min(bytes.len());
                if range_start >= range_end {
                    continue;
                }
                let rewrite_from_page = range_start
                    .checked_div(chunk_capacity)
                    .unwrap_or(0)
                    .max(skip_first_n_pages)
                    .min(needed_pages);
                let rewrite_to_page = ((range_end.saturating_sub(1)) / chunk_capacity)
                    .saturating_add(1)
                    .min(needed_pages);
                if rewrite_from_page < rewrite_to_page {
                    page_ranges.push(rewrite_from_page..rewrite_to_page);
                }
            }
            if needed_pages != cached_page_ids.len() && needed_pages > 0 {
                let rewrite_from_page = if needed_pages > cached_page_ids.len() {
                    cached_page_ids.len().saturating_sub(1)
                } else {
                    needed_pages - 1
                }
                .max(skip_first_n_pages)
                .min(needed_pages);
                if rewrite_from_page < needed_pages {
                    page_ranges.push(rewrite_from_page..needed_pages);
                }
            }
            if page_ranges.is_empty() {
                return page_ranges;
            }
            page_ranges.sort_by_key(|range| range.start);
            let mut merged: Vec<Range<usize>> = Vec::with_capacity(page_ranges.len());
            for range in page_ranges {
                if let Some(last) = merged.last_mut()
                    && range.start <= last.end
                {
                    last.end = last.end.max(range.end);
                    continue;
                }
                merged.push(range);
            }
            merged
        });

    // Single reusable buffer avoids per-page allocation.
    let mut page_buf = vec![0u8; page_size];

    if let Some(page_ranges) = rewrite_page_ranges {
        for page_range in page_ranges {
            for index in page_range {
                write_cached_overflow_page(
                    store,
                    bytes,
                    &page_ids,
                    cached_page_ids,
                    chunk_capacity,
                    &mut page_buf,
                    index,
                )?;
            }
        }
    } else {
        let rewrite_from_page = if needed_pages == cached_page_ids.len() {
            skip_first_n_pages.min(needed_pages)
        } else {
            0
        };
        for index in rewrite_from_page..needed_pages {
            write_cached_overflow_page(
                store,
                bytes,
                &page_ids,
                cached_page_ids,
                chunk_capacity,
                &mut page_buf,
                index,
            )?;
        }
    }

    // Free excess pages if the payload shrank.
    for &old_page_id in cached_page_ids.iter().skip(needed_pages) {
        store.free_page(old_page_id)?;
    }

    // Compute tail info from the chain structure.
    let last_page_id = page_ids[needed_pages - 1];
    let total_full_pages = needed_pages.saturating_sub(1);
    let last_chunk_len = bytes
        .len()
        .saturating_sub(total_full_pages * chunk_capacity);
    let tail = OverflowTailInfo {
        page_id: last_page_id,
        chunk_len: last_chunk_len,
    };

    Ok((
        OverflowPointer {
            head_page_id: page_ids[0],
            logical_len,
            flags: 0,
        },
        OverflowChainCache { page_ids },
        tail,
    ))
}

/// Like [`rewrite_overflow_cached`] but applies sparse in-place byte patches
/// directly into the existing overflow pages without materializing the full
/// logical payload.
///
/// This is intended for resident-table delete-paths where each patch is a small
/// replacement (for example, a 4-byte tombstone flag write). It updates the
/// whole-payload checksum from the previous checksum and the changed bytes.
pub(crate) fn rewrite_overflow_cached_with_sparse_byte_patches<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    previous_checksum: u32,
    cached_page_ids: &[PageId],
    patches: &[OverflowBytePatch<'_>],
) -> Result<(OverflowPointer, OverflowChainCache, OverflowTailInfo, u32)> {
    if previous.is_compressed() {
        return Err(DbError::internal(
            "sparse byte patches do not support compressed overflow payloads",
        ));
    }
    if previous.head_page_id == 0 {
        if previous.logical_len == 0 {
            return Ok((
                previous,
                OverflowChainCache {
                    page_ids: cached_page_ids.to_vec(),
                },
                OverflowTailInfo::default(),
                previous_checksum,
            ));
        }
        return Err(DbError::internal(
            "cannot patch a non-empty overflow payload without page chain",
        ));
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;

    let logical_len = previous.logical_len as usize;
    for patch in patches {
        if patch.bytes.is_empty() {
            continue;
        }
        let end = patch.offset.checked_add(patch.bytes.len()).ok_or_else(|| {
            DbError::constraint("overflow byte patch offset + length overflows usize")
        })?;
        if end > logical_len || patch.offset > logical_len {
            return Err(DbError::constraint(
                "overflow byte patch exceeds logical payload length",
            ));
        }
    }

    if logical_len == 0 {
        return Err(DbError::internal(
            "overflow logical length is zero for non-empty payload chain",
        ));
    }
    let needed_pages = logical_len.div_ceil(chunk_capacity);
    if needed_pages == 0 {
        return Ok((
            previous,
            OverflowChainCache {
                page_ids: cached_page_ids.to_vec(),
            },
            OverflowTailInfo::default(),
            previous_checksum,
        ));
    }
    if cached_page_ids.len() < needed_pages {
        return Err(DbError::internal(
            "overflow chain cache is shorter than payload",
        ));
    }
    if cached_page_ids.first().copied() != Some(previous.head_page_id) {
        return Err(DbError::internal(
            "overflow chain cache head does not match pointer",
        ));
    }

    let mut ranges = patches
        .iter()
        .filter_map(|patch| {
            if patch.bytes.is_empty() {
                None
            } else {
                Some((patch.offset, patch.offset + patch.bytes.len()))
            }
        })
        .collect::<Vec<_>>();
    ranges.sort_unstable_by_key(|range| range.0);
    for window in ranges.windows(2) {
        if window[0].1 > window[1].0 {
            return Err(DbError::constraint("overflow byte patches overlap"));
        }
    }

    #[derive(Clone, Copy)]
    struct PagePatchSegment<'a> {
        page_index: usize,
        logical_offset: usize,
        local_offset: usize,
        bytes: &'a [u8],
    }

    let mut segments = Vec::new();
    for patch in patches {
        if patch.bytes.is_empty() {
            continue;
        }
        let patch_end = patch.offset + patch.bytes.len();
        let mut segment_start = patch.offset;
        while segment_start < patch_end {
            let page_index = segment_start / chunk_capacity;
            let page_payload_offset = page_index.saturating_mul(chunk_capacity);
            let page_payload_end = page_payload_offset.saturating_add(chunk_capacity);
            let segment_end = patch_end.min(page_payload_end).min(logical_len);
            if segment_start >= segment_end {
                return Err(DbError::constraint(
                    "overflow byte patch segment did not advance",
                ));
            }
            let patch_start = segment_start.saturating_sub(patch.offset);
            let segment_len = segment_end.saturating_sub(segment_start);
            let bytes = patch
                .bytes
                .get(patch_start..patch_start.saturating_add(segment_len))
                .ok_or_else(|| {
                    DbError::internal("overflow byte patch slice did not fit in source bytes")
                })?;
            segments.push(PagePatchSegment {
                page_index,
                logical_offset: segment_start,
                local_offset: segment_start.saturating_sub(page_payload_offset),
                bytes,
            });
            segment_start = segment_end;
        }
    }
    segments.sort_unstable_by_key(|segment| (segment.page_index, segment.local_offset));

    let page_ids = cached_page_ids[..needed_pages].to_vec();
    let mut checksum = previous_checksum;
    let mut segment_index = 0usize;
    while segment_index < segments.len() {
        let page_index = segments[segment_index].page_index;
        let page_id = *page_ids
            .get(page_index)
            .ok_or_else(|| DbError::internal("overflow patch page index is out of range"))?;
        let page_payload_offset = page_index.saturating_mul(chunk_capacity);
        let logical_page_len = page_index
            .saturating_add(1)
            .saturating_mul(chunk_capacity)
            .min(logical_len);
        let expected_len = logical_page_len.saturating_sub(page_payload_offset);
        let existing = store.read_page(page_id)?;
        if existing.len() != page_size {
            return Err(DbError::corruption("overflow page size mismatch"));
        }
        let existing_chunk_len =
            u32::from_le_bytes(existing[4..8].try_into().expect("header chunk len")) as usize;
        if existing_chunk_len != expected_len {
            return Err(DbError::corruption(
                "overflow chain payload chunk length does not match logical length",
            ));
        }
        if OVERFLOW_HEADER_SIZE.saturating_add(existing_chunk_len) > existing.len() {
            return Err(DbError::corruption(
                "overflow chunk length exceeds page payload",
            ));
        }

        let mut page_buf = existing.as_ref().to_vec();
        let mut changed = false;
        while segment_index < segments.len() && segments[segment_index].page_index == page_index {
            let segment = segments[segment_index];
            let page_range_start = OVERFLOW_HEADER_SIZE.saturating_add(segment.local_offset);
            let page_range_end = page_range_start.saturating_add(segment.bytes.len());
            if page_range_end > OVERFLOW_HEADER_SIZE + existing_chunk_len {
                return Err(DbError::constraint(
                    "overflow byte patch exceeds page payload length",
                ));
            }
            let old_bytes = page_buf[page_range_start..page_range_end].to_vec();
            if old_bytes != segment.bytes {
                checksum = crc32c_patch_bytes(
                    checksum,
                    logical_len,
                    segment.logical_offset,
                    &old_bytes,
                    segment.bytes,
                )
                .ok_or_else(|| DbError::internal("overflow checksum patch failed"))?;
                page_buf[page_range_start..page_range_end].copy_from_slice(segment.bytes);
                changed = true;
            }
            segment_index += 1;
        }
        if changed {
            store.write_page_owned(page_id, page_buf)?;
        }
    }

    let last_page_id = page_ids[page_ids.len() - 1];
    let last_chunk_len = logical_len.saturating_sub((needed_pages - 1) * chunk_capacity);
    Ok((
        OverflowPointer {
            head_page_id: page_ids[0],
            logical_len: previous.logical_len,
            flags: previous.flags,
        },
        OverflowChainCache { page_ids },
        OverflowTailInfo {
            page_id: last_page_id,
            chunk_len: last_chunk_len,
        },
        checksum,
    ))
}

fn write_cached_overflow_page<S: PageStore>(
    store: &mut S,
    bytes: &[u8],
    page_ids: &[PageId],
    cached_page_ids: &[PageId],
    chunk_capacity: usize,
    page_buf: &mut [u8],
    index: usize,
) -> Result<()> {
    let page_id = page_ids[index];
    let next = page_ids.get(index + 1).copied().unwrap_or(0);
    let offset = index * chunk_capacity;
    let remaining = bytes.len().saturating_sub(offset);
    let chunk_len = remaining.min(chunk_capacity);

    page_buf.fill(0);
    page_buf[0..4].copy_from_slice(&next.to_le_bytes());
    page_buf[4..8].copy_from_slice(
        &u32::try_from(chunk_len)
            .map_err(|_| DbError::constraint("overflow chunk length exceeds u32"))?
            .to_le_bytes(),
    );
    if chunk_len > 0 {
        page_buf[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + chunk_len]
            .copy_from_slice(&bytes[offset..offset + chunk_len]);
    }

    // Lazy comparison: read the existing page from the page cache
    // (vectorized memcmp is ~4x faster than byte-by-byte CRC-32C).
    if index < cached_page_ids.len()
        && let Ok(existing) = store.read_page(page_id)
        && *existing == *page_buf
    {
        return Ok(());
    }

    store.write_page(page_id, page_buf)
}

/// Build an [`OverflowChainCache`] by collecting page IDs and hashing each
/// Collect page IDs for an existing overflow chain to seed an
/// [`OverflowChainCache`].  Only walks the chain to extract IDs — no
/// hashing is performed since [`rewrite_overflow_cached`] uses lazy
/// memcmp for comparison.
pub(crate) fn build_overflow_chain_cache<S: PageStore>(
    store: &S,
    head_page_id: PageId,
) -> Result<OverflowChainCache> {
    if head_page_id == 0 {
        return Ok(OverflowChainCache::default());
    }
    let mut page_id = head_page_id;
    let mut page_ids = Vec::new();
    while page_id != 0 {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        page_ids.push(page_id);
        page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
    }
    Ok(OverflowChainCache { page_ids })
}

pub(crate) fn read_overflow_prefix<S: PageStore>(
    store: &S,
    pointer: OverflowPointer,
    prefix_len: usize,
) -> Result<Option<Vec<u8>>> {
    if pointer.head_page_id == 0 || pointer.is_compressed() || prefix_len == 0 {
        return Ok(None);
    }

    let mut page_id = pointer.head_page_id;
    let mut prefix = Vec::with_capacity(prefix_len.min(pointer.logical_len as usize));
    while page_id != 0 && prefix.len() < prefix_len {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        let next_page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
        let chunk_len = u32::from_le_bytes(page[4..8].try_into().expect("header chunk len"));
        let chunk_end = OVERFLOW_HEADER_SIZE + chunk_len as usize;
        if chunk_end > page.len() {
            return Err(DbError::corruption(
                "overflow chunk length exceeds page payload",
            ));
        }
        let remaining = prefix_len.saturating_sub(prefix.len());
        let take = remaining.min(chunk_len as usize);
        prefix.extend_from_slice(&page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + take]);
        page_id = next_page_id;
    }

    Ok(Some(prefix))
}

pub(crate) fn read_uncompressed_overflow_tail<S: PageStore>(
    store: &S,
    pointer: OverflowPointer,
) -> Result<Option<OverflowTailInfo>> {
    if pointer.head_page_id == 0 || pointer.is_compressed() {
        return Ok(None);
    }

    let mut page_id = pointer.head_page_id;
    let mut logical_len = 0_usize;
    let mut tail = OverflowTailInfo::default();
    while page_id != 0 {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        let next_page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
        let chunk_len = u32::from_le_bytes(page[4..8].try_into().expect("header chunk len"));
        let chunk_end = OVERFLOW_HEADER_SIZE + chunk_len as usize;
        if chunk_end > page.len() {
            return Err(DbError::corruption(
                "overflow chunk length exceeds page payload",
            ));
        }
        logical_len = logical_len.saturating_add(chunk_len as usize);
        tail = OverflowTailInfo {
            page_id,
            chunk_len: chunk_len as usize,
        };
        page_id = next_page_id;
    }

    if logical_len != pointer.logical_len as usize {
        return Err(DbError::corruption(format!(
            "overflow logical length mismatch: expected {}, read {}",
            pointer.logical_len, logical_len
        )));
    }

    Ok(Some(tail))
}

pub(crate) fn append_uncompressed_with_tail<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    previous_tail: OverflowTailInfo,
    appended: &[u8],
) -> Result<(OverflowPointer, OverflowTailInfo)> {
    if previous.head_page_id == 0 {
        return Err(DbError::internal(
            "append_uncompressed_with_tail requires an existing overflow chain",
        ));
    }
    if previous.is_compressed() {
        return Err(DbError::internal(
            "append_uncompressed_with_tail does not support compressed payloads",
        ));
    }
    if previous_tail.page_id == 0 {
        return Err(DbError::corruption(
            "append overflow tail page id is invalid",
        ));
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;

    let mut tail_page = store.read_page(previous_tail.page_id)?.to_vec();
    if tail_page.len() < OVERFLOW_HEADER_SIZE {
        return Err(DbError::corruption("overflow page shorter than header"));
    }
    let tail_chunk_len = u32::from_le_bytes(tail_page[4..8].try_into().expect("header chunk len"));
    if tail_chunk_len as usize != previous_tail.chunk_len {
        return Err(DbError::corruption(
            "append overflow tail chunk length did not match cached state",
        ));
    }
    if tail_chunk_len as usize > chunk_capacity {
        return Err(DbError::corruption(
            "append overflow tail chunk length exceeds capacity",
        ));
    }

    let mut remaining = appended;
    let available = chunk_capacity.saturating_sub(tail_chunk_len as usize);
    let mut updated_tail_len = tail_chunk_len as usize;
    if available > 0 && !remaining.is_empty() {
        let take = available.min(remaining.len());
        let start = OVERFLOW_HEADER_SIZE + tail_chunk_len as usize;
        tail_page[start..start + take].copy_from_slice(&remaining[..take]);
        updated_tail_len += take;
        tail_page[4..8].copy_from_slice(
            &(u32::try_from(updated_tail_len)
                .map_err(|_| DbError::constraint("overflow chunk length exceeds u32"))?)
            .to_le_bytes(),
        );
        remaining = &remaining[take..];
    }

    let mut final_tail = OverflowTailInfo {
        page_id: previous_tail.page_id,
        chunk_len: updated_tail_len,
    };
    if !remaining.is_empty() {
        let mut new_page_ids = Vec::new();
        let mut new_pages = Vec::new();
        let mut source = remaining;
        while !source.is_empty() {
            let new_page_id = store.allocate_page()?;
            let take = source.len().min(chunk_capacity);
            let mut page = vec![0_u8; page_size];
            page[4..8].copy_from_slice(
                &(u32::try_from(take)
                    .map_err(|_| DbError::constraint("overflow chunk length exceeds u32"))?)
                .to_le_bytes(),
            );
            page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + take]
                .copy_from_slice(&source[..take]);
            source = &source[take..];
            new_page_ids.push(new_page_id);
            new_pages.push(page);
            final_tail = OverflowTailInfo {
                page_id: new_page_id,
                chunk_len: take,
            };
        }

        tail_page[0..4].copy_from_slice(&new_page_ids[0].to_le_bytes());
        for index in 0..new_pages.len().saturating_sub(1) {
            new_pages[index][0..4].copy_from_slice(&new_page_ids[index + 1].to_le_bytes());
        }

        store.write_page_owned(previous_tail.page_id, tail_page)?;
        for (new_page_id, new_page) in new_page_ids.into_iter().zip(new_pages) {
            store.write_page_owned(new_page_id, new_page)?;
        }
    } else {
        store.write_page_owned(previous_tail.page_id, tail_page)?;
    }

    Ok((
        OverflowPointer {
            head_page_id: previous.head_page_id,
            logical_len: previous.logical_len.saturating_add(
                u32::try_from(appended.len()).map_err(|_| {
                    DbError::constraint("overflow payload exceeds u32 logical length")
                })?,
            ),
            flags: previous.flags,
        },
        final_tail,
    ))
}

pub(crate) fn append_uncompressed_with_first_page_patch<S: PageStore>(
    store: &mut S,
    previous: OverflowPointer,
    patch_offset: usize,
    patch_bytes: &[u8],
    appended: &[u8],
) -> Result<(OverflowPointer, u32, OverflowChainCache, OverflowTailInfo)> {
    if previous.head_page_id == 0 {
        return Err(DbError::internal(
            "append_uncompressed_with_first_page_patch requires an existing overflow chain",
        ));
    }
    if previous.is_compressed() {
        return Err(DbError::internal(
            "append_uncompressed_with_first_page_patch does not support compressed payloads",
        ));
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;

    let mut page_ids = Vec::new();
    let mut pages = Vec::new();
    let mut chunk_lens = Vec::new();
    let mut page_id = previous.head_page_id;
    let mut logical_len = 0_usize;
    while page_id != 0 {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        let next_page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
        let chunk_len = u32::from_le_bytes(page[4..8].try_into().expect("header chunk len"));
        let chunk_end = OVERFLOW_HEADER_SIZE + chunk_len as usize;
        if chunk_end > page.len() {
            return Err(DbError::corruption(
                "overflow chunk length exceeds page payload",
            ));
        }
        logical_len = logical_len.saturating_add(chunk_len as usize);
        page_ids.push(page_id);
        pages.push(page);
        chunk_lens.push(chunk_len as usize);
        page_id = next_page_id;
    }

    if logical_len != previous.logical_len as usize {
        return Err(DbError::corruption(format!(
            "overflow logical length mismatch: expected {}, read {}",
            previous.logical_len, logical_len
        )));
    }
    if page_ids.is_empty() {
        return Err(DbError::corruption(
            "overflow pointer referenced an empty page chain",
        ));
    }

    let first_chunk_len = chunk_lens[0];
    let patch_end = patch_offset.saturating_add(patch_bytes.len());
    if patch_end > first_chunk_len {
        return Err(DbError::corruption(
            "first-page patch exceeded available overflow payload bytes",
        ));
    }
    let patch_start = OVERFLOW_HEADER_SIZE + patch_offset;
    let mut head_page = pages[0].as_ref().to_vec();
    head_page[patch_start..patch_start + patch_bytes.len()].copy_from_slice(patch_bytes);

    let mut remaining = appended;
    let tail_index = page_ids.len() - 1;
    let mut tail_page = (tail_index != 0).then(|| pages[tail_index].as_ref().to_vec());
    if !remaining.is_empty() {
        let tail_chunk_len = chunk_lens[tail_index];
        let available = chunk_capacity.saturating_sub(tail_chunk_len);
        if available > 0 {
            let take = available.min(remaining.len());
            let start = OVERFLOW_HEADER_SIZE + tail_chunk_len;
            let page = if tail_index == 0 {
                &mut head_page
            } else {
                tail_page
                    .as_mut()
                    .expect("tail page should be cloned when tail_index != 0")
            };
            page[start..start + take].copy_from_slice(&remaining[..take]);
            chunk_lens[tail_index] += take;
            page[4..8].copy_from_slice(
                &(u32::try_from(chunk_lens[tail_index])
                    .map_err(|_| DbError::constraint("overflow chunk length exceeds u32"))?)
                .to_le_bytes(),
            );
            remaining = &remaining[take..];
        }
    }

    let mut new_page_ids = Vec::new();
    let mut new_pages = Vec::new();
    if !remaining.is_empty() {
        let mut source = remaining;
        while !source.is_empty() {
            let new_page_id = store.allocate_page()?;
            let take = source.len().min(chunk_capacity);
            let mut page = vec![0_u8; page_size];
            page[4..8].copy_from_slice(
                &(u32::try_from(take)
                    .map_err(|_| DbError::constraint("overflow chunk length exceeds u32"))?)
                .to_le_bytes(),
            );
            page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + take]
                .copy_from_slice(&source[..take]);
            source = &source[take..];
            new_page_ids.push(new_page_id);
            new_pages.push(page);
        }

        let page = if tail_index == 0 {
            &mut head_page
        } else {
            tail_page
                .as_mut()
                .expect("tail page should be cloned when tail_index != 0")
        };
        page[0..4].copy_from_slice(&new_page_ids[0].to_le_bytes());
        for index in 0..new_pages.len().saturating_sub(1) {
            new_pages[index][0..4].copy_from_slice(&new_page_ids[index + 1].to_le_bytes());
        }
    }

    let tail = if let (Some(&page_id), Some(page)) = (new_page_ids.last(), new_pages.last()) {
        let chunk_len =
            u32::from_le_bytes(page[4..8].try_into().expect("header chunk len")) as usize;
        OverflowTailInfo { page_id, chunk_len }
    } else {
        OverflowTailInfo {
            page_id: page_ids[tail_index],
            chunk_len: chunk_lens[tail_index],
        }
    };

    let mut checksum = 0;
    for (index, chunk_len) in chunk_lens.iter().copied().enumerate() {
        let page = if index == 0 {
            head_page.as_slice()
        } else if index == tail_index {
            tail_page
                .as_deref()
                .expect("tail page should be cloned when tail_index != 0")
        } else {
            pages[index].as_ref()
        };
        checksum = crc32c_extend(
            checksum,
            &[&page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + chunk_len]],
        );
    }
    for page in &new_pages {
        let chunk_len =
            u32::from_le_bytes(page[4..8].try_into().expect("header chunk len")) as usize;
        checksum = crc32c_extend(
            checksum,
            &[&page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + chunk_len]],
        );
    }

    if tail_index == 0 {
        store.write_page_owned(page_ids[0], head_page)?;
    } else {
        store.write_page_owned(page_ids[0], head_page)?;
        store.write_page_owned(
            page_ids[tail_index],
            tail_page.expect("tail page should be cloned when tail_index != 0"),
        )?;
    }
    for (new_page_id, new_page) in new_page_ids.iter().copied().zip(new_pages) {
        store.write_page_owned(new_page_id, new_page)?;
    }
    page_ids.extend(new_page_ids);

    Ok((
        OverflowPointer {
            head_page_id: previous.head_page_id,
            logical_len: previous.logical_len.saturating_add(
                u32::try_from(appended.len()).map_err(|_| {
                    DbError::constraint("overflow payload exceeds u32 logical length")
                })?,
            ),
            flags: previous.flags,
        },
        checksum,
        OverflowChainCache { page_ids },
        tail,
    ))
}

pub(crate) fn read_overflow<S: PageStore>(store: &S, pointer: OverflowPointer) -> Result<Vec<u8>> {
    let mut decoded = Vec::new();
    read_overflow_into(store, pointer, &mut decoded)?;
    Ok(decoded)
}

/// Read an overflow payload into caller-owned scratch storage.
///
/// Reusing the same buffer across similarly-sized table chunks avoids one
/// allocation per chunk while preserving [`read_overflow`]'s decompression and
/// exact logical-length validation.
pub(crate) fn read_overflow_into<S: PageStore>(
    store: &S,
    pointer: OverflowPointer,
    output: &mut Vec<u8>,
) -> Result<()> {
    read_chain_into(
        store,
        pointer.head_page_id,
        pointer.logical_len as usize,
        output,
    )?;
    if pointer.is_compressed() {
        let decoded = decompress(output)?;
        *output = decoded;
    }

    if output.len() != pointer.logical_len as usize {
        return Err(DbError::corruption(format!(
            "overflow payload length mismatch: expected {}, decoded {}",
            pointer.logical_len,
            output.len()
        )));
    }
    Ok(())
}

pub(crate) fn read_chain<S: PageStore>(store: &S, head_page_id: PageId) -> Result<Vec<u8>> {
    read_chain_with_capacity(store, head_page_id, 0)
}

fn read_chain_with_capacity<S: PageStore>(
    store: &S,
    head_page_id: PageId,
    capacity_hint: usize,
) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    read_chain_into(store, head_page_id, capacity_hint, &mut output)?;
    Ok(output)
}

fn read_chain_into<S: PageStore>(
    store: &S,
    head_page_id: PageId,
    capacity_hint: usize,
    output: &mut Vec<u8>,
) -> Result<()> {
    let mut page_id = head_page_id;
    output.clear();
    if output.capacity() < capacity_hint {
        // `Vec::reserve` is relative to the current length, not its capacity.
        // The buffer is empty here, so reserve the complete hint to guarantee
        // that a larger payload does not grow repeatedly while its pages are
        // appended.
        output.try_reserve_exact(capacity_hint).map_err(|error| {
            DbError::internal(format!(
                "failed to reserve {capacity_hint} bytes for overflow payload: {error}"
            ))
        })?;
    }

    while page_id != 0 {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        let next_page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
        let chunk_len = u32::from_le_bytes(page[4..8].try_into().expect("header chunk len"));
        let chunk_end = OVERFLOW_HEADER_SIZE + chunk_len as usize;
        if chunk_end > page.len() {
            return Err(DbError::corruption(
                "overflow chunk length exceeds page payload",
            ));
        }
        if chunk_len == 0 {
            return Err(DbError::corruption(
                "overflow chunk made no progress toward logical payload length",
            ));
        }
        output.extend_from_slice(&page[OVERFLOW_HEADER_SIZE..chunk_end]);
        page_id = next_page_id;
    }

    Ok(())
}

pub(crate) fn free_overflow<S: PageStore>(
    store: &mut S,
    head_page_id: PageId,
) -> Result<Vec<PageId>> {
    let mut page_id = head_page_id;
    let mut freed = Vec::new();

    while page_id != 0 {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        let next_page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
        store.free_page(page_id)?;
        freed.push(page_id);
        page_id = next_page_id;
    }

    Ok(freed)
}

fn write_chain<S: PageStore>(store: &mut S, bytes: &[u8]) -> Result<PageId> {
    if bytes.is_empty() {
        return Ok(0);
    }

    let page_size = store.page_size() as usize;
    if page_size <= OVERFLOW_HEADER_SIZE {
        return Err(DbError::internal("page size too small for overflow pages"));
    }
    let chunk_capacity = page_size - OVERFLOW_HEADER_SIZE;
    let chunk_count = bytes.len().div_ceil(chunk_capacity);

    let mut page_ids = Vec::with_capacity(chunk_count);
    for _ in 0..chunk_count {
        page_ids.push(store.allocate_page()?);
    }
    write_chain_pages(
        store,
        &page_ids,
        bytes,
        page_size,
        chunk_capacity,
        false,
        None,
    )?;

    Ok(page_ids[0])
}

fn collect_chain_pages<S: PageStore>(store: &S, head_page_id: PageId) -> Result<ChainPages> {
    let mut page_id = head_page_id;
    let mut pages = Vec::new();

    while page_id != 0 {
        let page = store.read_page(page_id)?;
        if page.len() < OVERFLOW_HEADER_SIZE {
            return Err(DbError::corruption("overflow page shorter than header"));
        }
        let next_page_id = u32::from_le_bytes(page[0..4].try_into().expect("header next page"));
        pages.push((page_id, page));
        page_id = next_page_id;
    }

    Ok(pages)
}

#[allow(clippy::type_complexity)]
fn write_chain_pages<S: PageStore>(
    store: &mut S,
    page_ids: &[PageId],
    bytes: &[u8],
    page_size: usize,
    chunk_capacity: usize,
    skip_unchanged: bool,
    existing_pages: Option<&[(PageId, Arc<[u8]>)]>,
) -> Result<()> {
    let mut offset = 0_usize;
    for (index, page_id) in page_ids.iter().copied().enumerate() {
        let next = page_ids.get(index + 1).copied().unwrap_or(0);
        let remaining = bytes.len().saturating_sub(offset);
        let chunk_len = remaining.min(chunk_capacity);
        let mut page = vec![0_u8; page_size];
        page[0..4].copy_from_slice(&next.to_le_bytes());
        page[4..8].copy_from_slice(
            &(u32::try_from(chunk_len)
                .map_err(|_| DbError::constraint("overflow chunk length exceeds u32"))?)
            .to_le_bytes(),
        );
        if chunk_len > 0 {
            let end = offset + chunk_len;
            page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + chunk_len]
                .copy_from_slice(&bytes[offset..end]);
            offset = end;
        }
        if skip_unchanged {
            let unchanged = if let Some(existing_pages) = existing_pages {
                if let Some((existing_page_id, existing_page)) = existing_pages.get(index) {
                    if *existing_page_id == page_id {
                        &**existing_page == page.as_slice()
                    } else {
                        *store.read_page(page_id)? == *page
                    }
                } else {
                    false
                }
            } else {
                *store.read_page(page_id)? == *page
            };
            if unchanged {
                continue;
            }
        }
        store.write_page_owned(page_id, page)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::OverflowPointer;

    #[test]
    fn table_page_btree_flag_round_trips_independently() {
        let pointer = OverflowPointer {
            head_page_id: 42,
            logical_len: 0,
            flags: 0,
        }
        .with_table_paged_manifest(true)
        .with_table_page_btree(true);
        assert!(pointer.is_table_paged_manifest());
        assert!(pointer.is_table_page_btree());
        let cleared = pointer.with_table_page_btree(false);
        assert!(cleared.is_table_paged_manifest());
        assert!(!cleared.is_table_page_btree());
        assert_eq!(cleared.head_page_id, 42);
    }

    use crate::record::compression::CompressionMode;
    use crate::storage::checksum::crc32c_parts;
    use crate::storage::page::{InMemoryPageStore, PageStore};

    use super::{
        OverflowBytePatch, append_uncompressed_with_first_page_patch, build_overflow_chain_cache,
        free_overflow, read_overflow, read_overflow_into, read_overflow_prefix, rewrite_overflow,
        rewrite_overflow_cached_with_dirty_byte_range,
        rewrite_overflow_cached_with_sparse_byte_patches, write_overflow,
    };

    #[test]
    fn overflow_roundtrip_and_release_are_deterministic() {
        let mut store = InMemoryPageStore::default();
        let payload = b"large-text".repeat(900);
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Auto).expect("write");
        assert!(store.contains_page(pointer.head_page_id));

        let decoded = read_overflow(&store, pointer).expect("read");
        assert_eq!(decoded, payload);

        let freed = free_overflow(&mut store, pointer.head_page_id).expect("free");
        assert!(!freed.is_empty());
        for page_id in freed {
            assert!(!store.contains_page(page_id));
        }
    }

    #[test]
    fn read_overflow_into_reuses_scratch_and_preserves_compression() {
        let mut store = InMemoryPageStore::new(64);
        let first_payload = (0_u32..4_000_u32)
            .map(|value| (value % 251) as u8)
            .collect::<Vec<_>>();
        let first_pointer = write_overflow(&mut store, &first_payload, CompressionMode::Never)
            .expect("write first");
        let second_payload = b"compressible-payload".repeat(150);
        let second_pointer = write_overflow(
            &mut store,
            &second_payload,
            CompressionMode::AutoMinBytes(1),
        )
        .expect("write compressed second");
        assert!(second_pointer.is_compressed());

        let mut scratch = Vec::with_capacity(first_payload.len());
        let allocation = scratch.as_ptr();
        read_overflow_into(&store, first_pointer, &mut scratch).expect("read first into scratch");
        assert_eq!(scratch, first_payload);
        assert_eq!(
            scratch.as_ptr(),
            allocation,
            "first read should reuse capacity"
        );

        read_overflow_into(&store, second_pointer, &mut scratch)
            .expect("read compressed second into scratch");
        assert_eq!(scratch, second_payload);
    }

    #[test]
    fn rewrite_overflow_reuses_chain_head_when_possible() {
        let mut store = InMemoryPageStore::default();
        let payload = (0_u32..20_000_u32)
            .map(|value| (value % 251) as u8)
            .collect::<Vec<_>>();
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let initial_allocated = store.allocated_page_count();

        let updated = (0_u32..18_000_u32)
            .map(|value| (value % 239) as u8)
            .collect::<Vec<_>>();
        let rewritten = rewrite_overflow(&mut store, pointer, &updated, CompressionMode::Never)
            .expect("rewrite");
        assert_eq!(rewritten.head_page_id, pointer.head_page_id);
        assert_eq!(
            read_overflow(&store, rewritten).expect("read rewrite"),
            updated
        );

        let shrink = vec![42_u8; 1_024];
        let shrunk = rewrite_overflow(&mut store, rewritten, &shrink, CompressionMode::Never)
            .expect("shrink");
        assert_eq!(shrunk.head_page_id, pointer.head_page_id);
        assert_eq!(read_overflow(&store, shrunk).expect("read shrink"), shrink);
        assert!(store.allocated_page_count() < initial_allocated);
    }

    #[test]
    fn append_uncompressed_with_patch_updates_first_page_and_tail() {
        let mut store = InMemoryPageStore::default();
        let mut payload = b"DDBTBL01".to_vec();
        payload.extend_from_slice(&1_u32.to_le_bytes());
        payload.extend_from_slice(b"seed-row");
        let pointer =
            write_overflow(&mut store, &payload, CompressionMode::Never).expect("write payload");

        let prefix = read_overflow_prefix(&store, pointer, 12)
            .expect("read prefix")
            .expect("uncompressed prefix");
        assert_eq!(&prefix[..8], b"DDBTBL01");
        assert_eq!(
            u32::from_le_bytes(prefix[8..12].try_into().expect("count")),
            1
        );

        let (updated, checksum, cache, tail) = append_uncompressed_with_first_page_patch(
            &mut store,
            pointer,
            8,
            &2_u32.to_le_bytes(),
            b"tail-row",
        )
        .expect("append and patch");
        let decoded = read_overflow(&store, updated).expect("read updated payload");
        assert_eq!(&decoded[..8], b"DDBTBL01");
        assert_eq!(
            u32::from_le_bytes(decoded[8..12].try_into().expect("count")),
            2
        );
        assert!(decoded.ends_with(b"tail-row"));
        assert_eq!(
            crate::storage::checksum::crc32c_parts(&[decoded.as_slice()]),
            checksum
        );
        assert_eq!(cache.page_ids.first().copied(), Some(updated.head_page_id));
        assert!(tail.page_id > 0);
        assert!(tail.chunk_len > 0);
    }

    #[test]
    fn cached_dirty_range_growth_rewrites_previous_tail_pointer() {
        let mut store = InMemoryPageStore::new(32);
        let payload = vec![7_u8; 24];
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let cache =
            build_overflow_chain_cache(&store, pointer.head_page_id).expect("build chain cache");

        let mut grown = payload.clone();
        grown.push(9);
        let (rewritten, new_cache, _tail) = rewrite_overflow_cached_with_dirty_byte_range(
            &mut store,
            pointer,
            &grown,
            &cache.page_ids,
            0,
            Some(24..25),
        )
        .expect("rewrite with dirty range");

        assert_eq!(new_cache.page_ids.len(), 2);
        let head_page = store
            .read_page(rewritten.head_page_id)
            .expect("read head page");
        assert_eq!(
            u32::from_le_bytes(head_page[0..4].try_into().expect("head next pointer")),
            new_cache.page_ids[1]
        );
        assert_eq!(
            read_overflow(&store, rewritten).expect("read rewritten"),
            grown
        );
    }

    #[test]
    fn rewrite_overflow_cached_with_sparse_byte_patches_updates_selected_ranges() {
        let mut store = InMemoryPageStore::new(32);
        let payload: Vec<u8> = (0_u8..80_u8).collect();
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let cache = build_overflow_chain_cache(&store, pointer.head_page_id).expect("build cache");

        let mut expected = payload.clone();
        let patches = [
            OverflowBytePatch {
                offset: 2,
                bytes: &[9, 8, 7, 6, 5],
            },
            OverflowBytePatch {
                offset: 21,
                bytes: b"resident-delete",
            },
        ];
        expected[2..7].copy_from_slice(&[9, 8, 7, 6, 5]);
        expected[21..36].copy_from_slice(b"resident-delete");

        let (updated, new_cache, tail, checksum) =
            rewrite_overflow_cached_with_sparse_byte_patches(
                &mut store,
                pointer,
                crc32c_parts(&[payload.as_slice()]),
                &cache.page_ids,
                &patches,
            )
            .expect("patch");

        assert_eq!(updated.head_page_id, pointer.head_page_id);
        assert_eq!(updated.logical_len, pointer.logical_len);
        let decoded = read_overflow(&store, updated).expect("read");
        assert_eq!(decoded, expected);
        assert_eq!(crc32c_parts(&[decoded.as_slice()]), checksum);
        assert_eq!(new_cache.page_ids, cache.page_ids);
        assert_eq!(
            tail.page_id,
            cache.page_ids.last().copied().expect("cache has pages")
        );
        assert_eq!(tail.chunk_len, 8);
    }

    #[test]
    fn rewrite_overflow_cached_with_sparse_byte_patches_no_op_for_empty_patches() {
        let mut store = InMemoryPageStore::new(32);
        let payload = (0_u8..60_u8).collect::<Vec<_>>();
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let cache = build_overflow_chain_cache(&store, pointer.head_page_id).expect("build cache");

        let (updated, new_cache, tail, checksum) =
            rewrite_overflow_cached_with_sparse_byte_patches(
                &mut store,
                pointer,
                crc32c_parts(&[payload.as_slice()]),
                &cache.page_ids,
                &[],
            )
            .expect("patch");

        let decoded = read_overflow(&store, updated).expect("read");
        assert_eq!(decoded, payload);
        assert_eq!(crc32c_parts(&[payload.as_slice()]), checksum);
        assert_eq!(updated.head_page_id, pointer.head_page_id);
        assert_eq!(updated.logical_len, pointer.logical_len);
        assert_eq!(new_cache.page_ids, cache.page_ids);
        assert_eq!(
            tail.page_id,
            cache.page_ids.last().copied().expect("cache has pages")
        );
        assert_eq!(tail.chunk_len, 12);
    }

    #[test]
    fn rewrite_overflow_cached_with_sparse_byte_patches_rejects_oob_offset() {
        let mut store = InMemoryPageStore::new(32);
        let payload = vec![0_u8; 40];
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let cache = build_overflow_chain_cache(&store, pointer.head_page_id).expect("build cache");
        let patch = OverflowBytePatch {
            offset: payload.len(),
            bytes: &[1],
        };
        assert!(
            rewrite_overflow_cached_with_sparse_byte_patches(
                &mut store,
                pointer,
                crc32c_parts(&[payload.as_slice()]),
                &cache.page_ids,
                &[patch]
            )
            .is_err()
        );
    }

    // ── Compression mode tests ──────────────────────────────────────

    #[test]
    fn overflow_never_compression() {
        let mut store = InMemoryPageStore::default();
        let payload = vec![0_u8; 10_000]; // highly compressible
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        assert!(!pointer.is_compressed());
        let decoded = read_overflow(&store, pointer).expect("read");
        assert_eq!(decoded, payload);
    }

    #[test]
    fn overflow_auto_compression_highly_compressible() {
        let mut store = InMemoryPageStore::default();
        let payload = vec![0_u8; 10_000]; // highly compressible
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Auto).expect("write");
        // Auto may or may not compress; just verify roundtrip
        let decoded = read_overflow(&store, pointer).expect("read");
        assert_eq!(decoded, payload);
    }

    #[test]
    fn overflow_auto_compression_large_compressible() {
        let mut store = InMemoryPageStore::default();
        let payload = vec![42_u8; 20_000]; // large and compressible
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Auto).expect("write");
        // Auto should compress this
        let decoded = read_overflow(&store, pointer).expect("read");
        assert_eq!(decoded, payload);
    }

    #[test]
    fn overflow_auto_compression_random_data() {
        let mut store = InMemoryPageStore::default();
        // Random-ish data that doesn't compress well
        let payload: Vec<u8> = (0..10_000_u32)
            .map(|i| ((i * 7 + 13) % 256) as u8)
            .collect();
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Auto).expect("write");
        let decoded = read_overflow(&store, pointer).expect("read");
        assert_eq!(decoded, payload);
    }

    // ── Prefix reading ──────────────────────────────────────────────

    #[test]
    fn read_prefix_zero_page_returns_none() {
        use super::OverflowPointer;
        let store = InMemoryPageStore::default();
        let pointer = OverflowPointer {
            head_page_id: 0,
            logical_len: 100,
            flags: 0,
        };
        assert!(
            read_overflow_prefix(&store, pointer, 10)
                .expect("ok")
                .is_none()
        );
    }

    #[test]
    fn read_prefix_compressed_returns_none() {
        use super::{FLAG_COMPRESSED, OverflowPointer};
        // Simulate a compressed pointer (can't actually write one without Always mode)
        let store = InMemoryPageStore::default();
        let pointer = OverflowPointer {
            head_page_id: 1,
            logical_len: 100,
            flags: FLAG_COMPRESSED,
        };
        assert!(
            read_overflow_prefix(&store, pointer, 10)
                .expect("ok")
                .is_none()
        );
    }

    #[test]
    fn read_prefix_zero_len_returns_none() {
        use super::OverflowPointer;
        let store = InMemoryPageStore::default();
        let pointer = OverflowPointer {
            head_page_id: 1,
            logical_len: 100,
            flags: 0,
        };
        assert!(
            read_overflow_prefix(&store, pointer, 0)
                .expect("ok")
                .is_none()
        );
    }

    // ── Tail reading ────────────────────────────────────────────────

    #[test]
    fn read_tail_of_uncompressed_chain() {
        use super::read_uncompressed_overflow_tail;
        let mut store = InMemoryPageStore::default();
        let payload = b"hello world overflow tail test data".repeat(500);
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let tail = read_uncompressed_overflow_tail(&store, pointer)
            .expect("read tail")
            .expect("should be some");
        assert!(tail.page_id > 0);
        assert!(tail.chunk_len > 0);
    }

    #[test]
    fn read_tail_compressed_returns_none() {
        use super::{FLAG_COMPRESSED, OverflowPointer, read_uncompressed_overflow_tail};
        let store = InMemoryPageStore::default();
        let pointer = OverflowPointer {
            head_page_id: 1,
            logical_len: 100,
            flags: FLAG_COMPRESSED,
        };
        assert!(
            read_uncompressed_overflow_tail(&store, pointer)
                .expect("ok")
                .is_none()
        );
    }

    #[test]
    fn read_tail_zero_head_returns_none() {
        use super::{OverflowPointer, read_uncompressed_overflow_tail};
        let store = InMemoryPageStore::default();
        let pointer = OverflowPointer {
            head_page_id: 0,
            logical_len: 0,
            flags: 0,
        };
        assert!(
            read_uncompressed_overflow_tail(&store, pointer)
                .expect("ok")
                .is_none()
        );
    }

    // ── Append with tail ────────────────────────────────────────────

    #[test]
    fn append_uncompressed_with_tail_extends_chain() {
        use super::{append_uncompressed_with_tail, read_uncompressed_overflow_tail};
        let mut store = InMemoryPageStore::default();
        let payload = b"initial data".to_vec();
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let tail = read_uncompressed_overflow_tail(&store, pointer)
            .expect("read tail")
            .expect("some");
        let (updated, new_tail) =
            append_uncompressed_with_tail(&mut store, pointer, tail, b"appended").expect("append");
        let decoded = read_overflow(&store, updated).expect("read");
        assert!(decoded.starts_with(b"initial data"));
        assert!(decoded.ends_with(b"appended"));
        assert!(new_tail.page_id > 0);
    }

    // ── Rewrite with growth ─────────────────────────────────────────

    #[test]
    fn rewrite_overflow_with_growth() {
        let mut store = InMemoryPageStore::default();
        let small = vec![1_u8; 100];
        let pointer =
            write_overflow(&mut store, &small, CompressionMode::Never).expect("write small");
        let big = vec![2_u8; 50_000];
        let rewritten =
            rewrite_overflow(&mut store, pointer, &big, CompressionMode::Never).expect("rewrite");
        assert_eq!(rewritten.head_page_id, pointer.head_page_id);
        let decoded = read_overflow(&store, rewritten).expect("read");
        assert_eq!(decoded, big);
    }

    // ── Free overflow ───────────────────────────────────────────────

    #[test]
    fn free_overflow_multi_page_chain() {
        let mut store = InMemoryPageStore::default();
        let payload = vec![42_u8; 50_000];
        let pointer = write_overflow(&mut store, &payload, CompressionMode::Never).expect("write");
        let pages_before = store.allocated_page_count();
        assert!(pages_before > 1);
        let freed = free_overflow(&mut store, pointer.head_page_id).expect("free");
        assert_eq!(freed.len(), pages_before);
        assert_eq!(store.allocated_page_count(), 0);
    }

    // ── OverflowPointer tests ───────────────────────────────────────

    #[test]
    fn overflow_pointer_is_compressed_flag() {
        use super::{FLAG_COMPRESSED, OverflowPointer};
        let uncompressed = OverflowPointer {
            head_page_id: 1,
            logical_len: 100,
            flags: 0,
        };
        assert!(!uncompressed.is_compressed());
        let compressed = OverflowPointer {
            head_page_id: 1,
            logical_len: 100,
            flags: FLAG_COMPRESSED,
        };
        assert!(compressed.is_compressed());
    }
}
