//! Native, incrementally updatable secondary B+Tree pages (ADR 0236).
//!
//! Each entry key is `encoded_index_key || row_id_be_u64`, so one tree serves
//! unique, non-unique, composite, partial, and expression indexes: index-key
//! order is byte order, and the trailing big-endian row id makes entries
//! unique while preserving that order.
//!
//! The tree is page-local and incremental: inserts split only the pages on the
//! descent path, deletes remove one cell, and bulk build packs leaves and
//! interior nodes bottom-up. Deletes never merge pages (a reader at an older
//! snapshot may still reference them); a later rebuild compacts the tree.

use std::sync::Arc;

use crate::error::{DbError, Result};
use crate::storage::page::{PageId, PageStore};

pub(crate) const SECONDARY_BTREE_MAGIC: &[u8; 8] = b"DDBXB001";
pub(crate) const SECONDARY_BTREE_VERSION: u8 = 1;
const PAGE_TYPE_LEAF: u8 = 1;
const PAGE_TYPE_INTERIOR: u8 = 2;
const HEADER_SIZE: usize = 32;
const SLOT_SIZE: usize = 2;
const BULK_INTERIOR_FILL_PERCENT: usize = 85;
const MAX_CELL_COUNT: usize = u16::MAX as usize;

#[derive(Clone, Debug, Eq, PartialEq)]
struct LeafPage {
    next_sibling: PageId,
    previous_sibling: PageId,
    keys: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct InteriorPage {
    level: u16,
    leftmost_child: PageId,
    cells: Vec<(Vec<u8>, PageId)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SecondaryNode {
    Leaf(LeafPage),
    Interior(InteriorPage),
}

impl SecondaryNode {
    fn level(&self) -> u16 {
        match self {
            Self::Leaf(_) => 0,
            Self::Interior(page) => page.level,
        }
    }

    fn is_leaf(&self) -> bool {
        matches!(self, Self::Leaf(_))
    }
}

/// Number of trailing big-endian bytes used for the row id. 40 bits covers
/// one trillion rows and keeps entries compact.
pub(crate) const SECONDARY_ROW_ID_BYTES: usize = 5;
const SECONDARY_ROW_ID_LIMIT: u64 = 1 << 40;

/// Encodes `encoded_index_key || row_id_be`.
pub(crate) fn secondary_entry_key(index_key: &[u8], row_id: i64) -> Vec<u8> {
    debug_assert!(row_id >= 0 && (row_id as u64) < SECONDARY_ROW_ID_LIMIT);
    let mut key = Vec::with_capacity(index_key.len() + SECONDARY_ROW_ID_BYTES);
    key.extend_from_slice(index_key);
    let row_id = (row_id as u64).to_be_bytes();
    key.extend_from_slice(&row_id[3..]);
    key
}

/// Appends the row-id suffix to an owned encoded index key in place. This
/// avoids a second allocation/copy when the caller already owns a key buffer
/// with spare capacity (the external index builder passes one).
pub(crate) fn secondary_entry_key_from_vec(mut index_key: Vec<u8>, row_id: i64) -> Vec<u8> {
    debug_assert!(row_id >= 0 && (row_id as u64) < SECONDARY_ROW_ID_LIMIT);
    let row_id = (row_id as u64).to_be_bytes();
    index_key.extend_from_slice(&row_id[3..]);
    index_key
}

#[must_use]
pub(crate) fn secondary_entry_row_id(entry_key: &[u8]) -> Option<i64> {
    if entry_key.len() < SECONDARY_ROW_ID_BYTES {
        return None;
    }
    let mut bytes = [0u8; 8];
    bytes[3..].copy_from_slice(&entry_key[entry_key.len() - SECONDARY_ROW_ID_BYTES..]);
    Some(u64::from_be_bytes(bytes) as i64)
}

#[must_use]
pub(crate) fn secondary_index_key(entry_key: &[u8]) -> &[u8] {
    entry_key
        .get(..entry_key.len().saturating_sub(SECONDARY_ROW_ID_BYTES))
        .unwrap_or_default()
}

/// Returns whether the row id fits the native entry-key encoding.
#[must_use]
pub(crate) fn secondary_row_id_supported(row_id: i64) -> bool {
    row_id >= 0 && (row_id as u64) < SECONDARY_ROW_ID_LIMIT
}

/// Lower bound of `key` in a sorted key slice.
fn lower_bound(keys: &[Vec<u8>], key: &[u8]) -> usize {
    keys.partition_point(|candidate| candidate.as_slice() < key)
}

fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right.iter())
        .take_while(|(left, right)| left == right)
        .count()
}

fn keys_serialized_size<'a, I>(
    keys: I,
    count: usize,
    trailer_len: usize,
    page_size: usize,
) -> Result<Option<usize>>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    if page_size > u16::MAX as usize + 1 {
        return Err(DbError::constraint(
            "secondary index pages require a page size of at most 65536 bytes",
        ));
    }
    if count > MAX_CELL_COUNT {
        return Err(DbError::constraint(
            "secondary index page has too many cells",
        ));
    }
    let mut total = HEADER_SIZE + count * SLOT_SIZE;
    let mut previous_key: &[u8] = &[];
    for key in keys {
        if key.len() > page_size / 2 {
            return Err(DbError::constraint(
                "secondary index key exceeds the maximum inline key length",
            ));
        }
        let common = common_prefix_len(previous_key, key);
        total += varint_len(common as u64) + (key.len() - common) + trailer_len;
        previous_key = key;
    }
    Ok((total <= page_size).then_some(total))
}

fn serialized_page_size(node: &SecondaryNode, page_size: usize) -> Result<Option<usize>> {
    match node {
        SecondaryNode::Leaf(leaf) => keys_serialized_size(
            leaf.keys.iter().map(Vec::as_slice),
            leaf.keys.len(),
            0,
            page_size,
        ),
        SecondaryNode::Interior(interior) => keys_serialized_size(
            interior.cells.iter().map(|(key, _)| key.as_slice()),
            interior.cells.len(),
            4,
            page_size,
        ),
    }
}

fn encode_page(node: &SecondaryNode, page_size: usize) -> Result<Vec<u8>> {
    if serialized_page_size(node, page_size)?.is_none() {
        return Err(DbError::constraint("secondary index page overflows"));
    }
    encode_page_without_size_check(node, page_size)
}

/// Encodes a page whose caller has already validated that it fits. The bulk
/// builder budgets each leaf/interior page from the same cell-size formula, so
/// re-serializing every key just to measure it before encoding is redundant.
fn encode_page_without_size_check(node: &SecondaryNode, page_size: usize) -> Result<Vec<u8>> {
    if page_size > u16::MAX as usize + 1 {
        return Err(DbError::constraint(
            "secondary index pages require a page size of at most 65536 bytes",
        ));
    }
    let cell_count = match node {
        SecondaryNode::Leaf(leaf) => leaf.keys.len(),
        SecondaryNode::Interior(interior) => interior.cells.len(),
    };
    if cell_count > MAX_CELL_COUNT {
        return Err(DbError::constraint(
            "secondary index page has too many cells",
        ));
    }
    let mut bytes = vec![0u8; page_size];
    bytes[..8].copy_from_slice(SECONDARY_BTREE_MAGIC);
    bytes[8] = SECONDARY_BTREE_VERSION;
    bytes[9] = match node {
        SecondaryNode::Leaf(_) => PAGE_TYPE_LEAF,
        SecondaryNode::Interior(_) => PAGE_TYPE_INTERIOR,
    };
    let count = u16::try_from(cell_count)
        .map_err(|_| DbError::constraint("secondary index page has too many cells"))?;
    bytes[10..12].copy_from_slice(&count.to_le_bytes());
    match node {
        SecondaryNode::Leaf(leaf) => {
            bytes[12..14].copy_from_slice(&0u16.to_le_bytes());
            bytes[14..18].copy_from_slice(&leaf.next_sibling.to_le_bytes());
            bytes[18..22].copy_from_slice(&leaf.previous_sibling.to_le_bytes());
        }
        SecondaryNode::Interior(interior) => {
            bytes[12..14].copy_from_slice(&interior.level.to_le_bytes());
            bytes[14..18].copy_from_slice(&0u32.to_le_bytes());
            bytes[18..22].copy_from_slice(&interior.leftmost_child.to_le_bytes());
        }
    }
    let mut data_end = page_size;
    let mut previous_key: &[u8] = &[];
    let mut varint_buf = [0u8; 10];
    match node {
        SecondaryNode::Leaf(leaf) => {
            for (index, key) in leaf.keys.iter().enumerate() {
                write_encoded_cell(
                    &mut bytes,
                    index,
                    previous_key,
                    key,
                    None,
                    &mut data_end,
                    &mut varint_buf,
                )?;
                previous_key = key;
            }
        }
        SecondaryNode::Interior(interior) => {
            for (index, (key, child)) in interior.cells.iter().enumerate() {
                write_encoded_cell(
                    &mut bytes,
                    index,
                    previous_key,
                    key,
                    Some(*child),
                    &mut data_end,
                    &mut varint_buf,
                )?;
                previous_key = key;
            }
        }
    }
    Ok(bytes)
}

fn write_encoded_cell(
    bytes: &mut [u8],
    index: usize,
    previous_key: &[u8],
    key: &[u8],
    child: Option<PageId>,
    data_end: &mut usize,
    varint_buf: &mut [u8; 10],
) -> Result<()> {
    let common = common_prefix_len(previous_key, key);
    let suffix = &key[common..];
    let mut vlen = 0usize;
    let mut v = common as u64;
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            varint_buf[vlen] = byte;
            vlen += 1;
            break;
        }
        varint_buf[vlen] = byte | 0x80;
        vlen += 1;
    }
    let trailer = child.map_or(0, |_| 4);
    let cell_len = vlen + suffix.len() + trailer;
    *data_end = data_end
        .checked_sub(cell_len)
        .ok_or_else(|| DbError::constraint("secondary index page overflows"))?;
    bytes[*data_end..*data_end + vlen].copy_from_slice(&varint_buf[..vlen]);
    bytes[*data_end + vlen..*data_end + vlen + suffix.len()].copy_from_slice(suffix);
    if let Some(child) = child {
        bytes[*data_end + vlen + suffix.len()..*data_end + cell_len]
            .copy_from_slice(&child.to_le_bytes());
    }
    let slot = HEADER_SIZE + index * SLOT_SIZE;
    let offset = u16::try_from(*data_end)
        .map_err(|_| DbError::constraint("secondary index page offset exceeds u16"))?;
    bytes[slot..slot + SLOT_SIZE].copy_from_slice(&offset.to_le_bytes());
    Ok(())
}

fn validate_raw_page_header(
    page_id: PageId,
    bytes: &[u8],
) -> Result<(u8, usize, u16, PageId, PageId)> {
    if bytes.get(..8) != Some(SECONDARY_BTREE_MAGIC) {
        return Err(DbError::corruption(format!(
            "page {page_id} is not a secondary index B+Tree page"
        )));
    }
    if bytes.get(8).copied() != Some(SECONDARY_BTREE_VERSION) {
        return Err(DbError::corruption(format!(
            "page {page_id} has an unsupported secondary index B+Tree version"
        )));
    }
    let page_type = bytes
        .get(9)
        .copied()
        .ok_or_else(|| DbError::corruption("truncated secondary index page"))?;
    let count = u16::from_le_bytes(
        bytes
            .get(10..12)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    ) as usize;
    let level = u16::from_le_bytes(
        bytes
            .get(12..14)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    );
    let next_sibling = u32::from_le_bytes(
        bytes
            .get(14..18)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    );
    let left_or_previous = u32::from_le_bytes(
        bytes
            .get(18..22)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    );
    if count > (bytes.len().saturating_sub(HEADER_SIZE)) / SLOT_SIZE {
        return Err(DbError::corruption(
            "secondary index page cell count is invalid",
        ));
    }
    match page_type {
        PAGE_TYPE_LEAF => {
            if level != 0 {
                return Err(DbError::corruption(
                    "secondary index leaf has a non-zero level",
                ));
            }
        }
        PAGE_TYPE_INTERIOR => {
            if count == 0 {
                return Err(DbError::corruption(
                    "secondary index interior page has no cells",
                ));
            }
        }
        _ => return Err(DbError::corruption("unknown secondary index page type")),
    }
    Ok((page_type, count, level, next_sibling, left_or_previous))
}

#[inline]
fn raw_slot_offset(bytes: &[u8], index: usize, header_end: usize, upper: usize) -> Result<usize> {
    let slot = HEADER_SIZE + index * SLOT_SIZE;
    let offset = u16::from_le_bytes(
        bytes
            .get(slot..slot + SLOT_SIZE)
            .ok_or_else(|| DbError::corruption("truncated secondary index page slot"))?
            .try_into()
            .unwrap_or_default(),
    ) as usize;
    if offset < header_end || offset >= upper {
        return Err(DbError::corruption(
            "secondary index page cell offset is invalid",
        ));
    }
    Ok(offset)
}

#[inline]
fn reconstruct_raw_cell<'a>(
    bytes: &'a [u8],
    offset: usize,
    upper: usize,
    trailer_len: usize,
    key_buf: &mut Vec<u8>,
) -> Result<&'a [u8]> {
    let cell = bytes
        .get(offset..upper)
        .ok_or_else(|| DbError::corruption("secondary index page cell is truncated"))?;
    let (common, consumed) = crate::record::decode_varint_u64(cell)?;
    let common = usize::try_from(common)
        .map_err(|_| DbError::corruption("secondary index prefix length exceeds usize"))?;
    if common > key_buf.len() {
        return Err(DbError::corruption(
            "secondary index cell prefix exceeds the previous key",
        ));
    }
    let suffix_end = cell
        .len()
        .checked_sub(trailer_len)
        .ok_or_else(|| DbError::corruption("truncated secondary index cell"))?;
    let suffix = cell
        .get(consumed..suffix_end)
        .ok_or_else(|| DbError::corruption("truncated secondary index cell key"))?;
    key_buf.truncate(common);
    key_buf.extend_from_slice(suffix);
    Ok(&cell[suffix_end..])
}

fn decode_page(page_id: PageId, bytes: &[u8]) -> Result<SecondaryNode> {
    if bytes.get(..8) != Some(SECONDARY_BTREE_MAGIC) {
        return Err(DbError::corruption(format!(
            "page {page_id} is not a secondary index B+Tree page"
        )));
    }
    if bytes.get(8).copied() != Some(SECONDARY_BTREE_VERSION) {
        return Err(DbError::corruption(format!(
            "page {page_id} has an unsupported secondary index B+Tree version"
        )));
    }
    let page_type = bytes
        .get(9)
        .copied()
        .ok_or_else(|| DbError::corruption("truncated secondary index page"))?;
    let count = u16::from_le_bytes(
        bytes
            .get(10..12)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    ) as usize;
    let level = u16::from_le_bytes(
        bytes
            .get(12..14)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    );
    let next_sibling = u32::from_le_bytes(
        bytes
            .get(14..18)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    );
    let left_or_previous = u32::from_le_bytes(
        bytes
            .get(18..22)
            .ok_or_else(|| DbError::corruption("truncated secondary index page"))?
            .try_into()
            .unwrap_or_default(),
    );
    if count > (bytes.len().saturating_sub(HEADER_SIZE)) / SLOT_SIZE {
        return Err(DbError::corruption(
            "secondary index page cell count is invalid",
        ));
    }
    let mut offsets = Vec::with_capacity(count);
    for index in 0..count {
        let slot = HEADER_SIZE + index * SLOT_SIZE;
        let offset = u16::from_le_bytes(
            bytes
                .get(slot..slot + SLOT_SIZE)
                .ok_or_else(|| DbError::corruption("truncated secondary index page slot"))?
                .try_into()
                .unwrap_or_default(),
        ) as usize;
        if offset < HEADER_SIZE + count * SLOT_SIZE || offset >= bytes.len() {
            return Err(DbError::corruption(
                "secondary index page cell offset is invalid",
            ));
        }
        offsets.push(offset);
    }
    if page_type == PAGE_TYPE_LEAF {
        if level != 0 {
            return Err(DbError::corruption(
                "secondary index leaf has a non-zero level",
            ));
        }
        let mut keys = Vec::with_capacity(count);
        let mut previous_key = Vec::with_capacity(64);
        for (index, offset) in offsets.iter().copied().enumerate() {
            let upper = if index == 0 {
                bytes.len()
            } else {
                offsets[index - 1]
            };
            let cell = bytes
                .get(offset..upper)
                .ok_or_else(|| DbError::corruption("secondary index page cell is truncated"))?;
            let (common, consumed) = crate::record::decode_varint_u64(cell)?;
            let common = usize::try_from(common)
                .map_err(|_| DbError::corruption("secondary index prefix length exceeds usize"))?;
            if common > previous_key.len() {
                return Err(DbError::corruption(
                    "secondary index cell prefix exceeds the previous key",
                ));
            }
            let suffix = cell
                .get(consumed..)
                .ok_or_else(|| DbError::corruption("truncated secondary index cell key"))?;
            previous_key.truncate(common);
            previous_key.extend_from_slice(suffix);
            keys.push(previous_key.clone());
        }
        return Ok(SecondaryNode::Leaf(LeafPage {
            next_sibling,
            previous_sibling: left_or_previous,
            keys,
        }));
    }
    let mut cells = Vec::with_capacity(count);
    let mut previous_key: Vec<u8> = Vec::new();
    for (index, offset) in offsets.iter().copied().enumerate() {
        // Cells are written downwards in slot order, so cell `index` ends
        // where the previous cell begins (or at the page end for cell 0).
        let upper = if index == 0 {
            bytes.len()
        } else {
            offsets[index - 1]
        };
        let cell = bytes
            .get(offset..upper)
            .ok_or_else(|| DbError::corruption("secondary index page cell is truncated"))?;
        let (common, consumed) = crate::record::decode_varint_u64(cell)?;
        let common = usize::try_from(common)
            .map_err(|_| DbError::corruption("secondary index prefix length exceeds usize"))?;
        if common > previous_key.len() {
            return Err(DbError::corruption(
                "secondary index cell prefix exceeds the previous key",
            ));
        }
        let trailer_len = if page_type == PAGE_TYPE_INTERIOR {
            4
        } else {
            0
        };
        let suffix_end = cell
            .len()
            .checked_sub(trailer_len)
            .ok_or_else(|| DbError::corruption("truncated secondary index cell"))?;
        let suffix = cell
            .get(consumed..suffix_end)
            .ok_or_else(|| DbError::corruption("truncated secondary index cell key"))?;
        let mut key = Vec::with_capacity(common + suffix.len());
        key.extend_from_slice(&previous_key[..common]);
        key.extend_from_slice(suffix);
        previous_key = key.clone();
        cells.push((key, cell.get(suffix_end..).unwrap_or_default().to_vec()));
    }
    match page_type {
        PAGE_TYPE_INTERIOR => {
            if cells.is_empty() {
                return Err(DbError::corruption(
                    "secondary index interior page has no cells",
                ));
            }
            let mut children = Vec::with_capacity(cells.len());
            for (key, extra) in cells {
                let child = u32::from_le_bytes(
                    extra
                        .get(..4)
                        .ok_or_else(|| DbError::corruption("truncated interior cell child"))?
                        .try_into()
                        .unwrap_or_default(),
                );
                children.push((key, child));
            }
            Ok(SecondaryNode::Interior(InteriorPage {
                level,
                leftmost_child: left_or_previous,
                cells: children,
            }))
        }
        _ => Err(DbError::corruption("unknown secondary index page type")),
    }
}

fn varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

fn encode_varint(value: usize, output: &mut Vec<u8>) {
    crate::record::encode_varint_u64_into(value as u64, output);
}

/// Owns a mutable page-store handle and performs incremental B+Tree changes.
#[derive(Debug)]
pub(crate) struct SecondaryBtree<S: PageStore> {
    store: S,
    root_page_id: Option<PageId>,
}

/// Read-only view for point lookups, scans, and cursors.
#[derive(Debug)]
pub(crate) struct SecondaryBtreeView<'a, S: PageStore> {
    store: &'a S,
    root_page_id: Option<PageId>,
}

impl<S: PageStore> SecondaryBtree<S> {
    pub(crate) fn new(store: S) -> Self {
        Self {
            store,
            root_page_id: None,
        }
    }

    pub(crate) fn with_root(store: S, root_page_id: Option<PageId>) -> Self {
        Self {
            store,
            root_page_id,
        }
    }

    #[must_use]
    pub(crate) fn root_page_id(&self) -> Option<PageId> {
        self.root_page_id
    }

    #[must_use]
    pub(crate) fn store(&self) -> &S {
        &self.store
    }

    pub(crate) fn into_store(self) -> S {
        self.store
    }

    fn read_node(&self, page_id: PageId) -> Result<SecondaryNode> {
        let bytes = self.store.read_page(page_id)?;
        decode_page(page_id, &bytes)
    }

    fn write_node(&mut self, page_id: PageId, node: &SecondaryNode) -> Result<()> {
        let bytes = encode_page(node, self.store.page_size() as usize)?;
        self.store.write_page_owned(page_id, bytes)
    }

    fn allocate_node(&mut self, node: &SecondaryNode) -> Result<PageId> {
        let bytes = encode_page(node, self.store.page_size() as usize)?;
        let page_id = self.store.allocate_page()?;
        self.store.write_page_owned(page_id, bytes)?;
        Ok(page_id)
    }

    /// Inserts one entry key. Returns `false` (without changing the tree) when
    /// the key already exists.
    pub(crate) fn insert_entry(&mut self, entry_key: Vec<u8>) -> Result<bool> {
        let Some(root_page_id) = self.root_page_id else {
            let leaf = LeafPage {
                next_sibling: 0,
                previous_sibling: 0,
                keys: vec![entry_key],
            };
            let page_id = self.allocate_node(&SecondaryNode::Leaf(leaf))?;
            self.root_page_id = Some(page_id);
            return Ok(true);
        };
        let page_size = self.store.page_size() as usize;
        let root = self.read_node(root_page_id)?;
        let mut path = Vec::new();
        let mut page_id = root_page_id;
        let mut node = root;
        loop {
            match node {
                SecondaryNode::Leaf(mut leaf) => {
                    let position = lower_bound(&leaf.keys, &entry_key);
                    if leaf.keys.get(position) == Some(&entry_key) {
                        return Ok(false);
                    }
                    leaf.keys.insert(position, entry_key);
                    let updated = SecondaryNode::Leaf(leaf);
                    if serialized_page_size(&updated, page_size)?.is_some() {
                        self.write_node(page_id, &updated)?;
                        return Ok(true);
                    }
                    let SecondaryNode::Leaf(mut leaf) = updated else {
                        unreachable!();
                    };
                    // Split: keep the left page id, allocate the right page.
                    let middle = leaf.keys.len() / 2;
                    let right_keys = leaf.keys.split_off(middle);
                    let separator = right_keys
                        .first()
                        .cloned()
                        .ok_or_else(|| DbError::internal("secondary leaf split produced no key"))?;
                    let old_next = leaf.next_sibling;
                    let right = LeafPage {
                        next_sibling: old_next,
                        previous_sibling: page_id,
                        keys: right_keys,
                    };
                    let right_page_id = self.allocate_node(&SecondaryNode::Leaf(right))?;
                    leaf.next_sibling = right_page_id;
                    if old_next != 0
                        && let SecondaryNode::Leaf(mut next) = self.read_node(old_next)?
                    {
                        next.previous_sibling = right_page_id;
                        self.write_node(old_next, &SecondaryNode::Leaf(next))?;
                    }
                    self.write_node(page_id, &SecondaryNode::Leaf(leaf))?;
                    self.propagate_split(&mut path, page_id, separator, right_page_id)?;
                    return Ok(true);
                }
                SecondaryNode::Interior(interior) => {
                    let child_position = interior
                        .cells
                        .partition_point(|(key, _)| key.as_slice() <= entry_key.as_slice());
                    let next_page_id = if child_position == 0 {
                        interior.leftmost_child
                    } else {
                        interior.cells[child_position - 1].1
                    };
                    path.push((page_id, child_position));
                    page_id = next_page_id;
                    node = self.read_node(page_id)?;
                }
            }
        }
    }

    fn propagate_split(
        &mut self,
        path: &mut Vec<(PageId, usize)>,
        left_page_id: PageId,
        separator: Vec<u8>,
        right_page_id: PageId,
    ) -> Result<()> {
        let mut separator = separator;
        let mut right_page_id = right_page_id;
        let mut left_page_id = left_page_id;
        let page_size = self.store.page_size() as usize;
        while let Some((parent_page_id, child_position)) = path.pop() {
            let SecondaryNode::Interior(mut parent) = self.read_node(parent_page_id)? else {
                return Err(DbError::internal("secondary index parent is not interior"));
            };
            // `child_position` indexes the child that was split: 0 is the
            // leftmost child, i >= 1 is cells[i - 1].child. The new right
            // child follows it, so its separator cell goes at `child_position`.
            parent
                .cells
                .insert(child_position, (separator, right_page_id));
            let _ = left_page_id;
            let updated = SecondaryNode::Interior(parent);
            if serialized_page_size(&updated, page_size)?.is_some() {
                self.write_node(parent_page_id, &updated)?;
                return Ok(());
            }
            let SecondaryNode::Interior(mut parent) = updated else {
                unreachable!();
            };
            let middle = parent.cells.len() / 2;
            let promoted = parent.cells[middle].clone();
            let right_cells = parent.cells.split_off(middle + 1);
            let right_leftmost = promoted.1;
            parent.cells.truncate(middle);
            let left_cells = std::mem::take(&mut parent.cells);
            let left_page = InteriorPage {
                level: parent.level,
                leftmost_child: parent.leftmost_child,
                cells: left_cells,
            };
            let right_page = InteriorPage {
                level: parent.level,
                leftmost_child: right_leftmost,
                cells: right_cells,
            };
            let right_id = self.allocate_node(&SecondaryNode::Interior(right_page))?;
            self.write_node(parent_page_id, &SecondaryNode::Interior(left_page))?;
            separator = promoted.0;
            right_page_id = right_id;
            left_page_id = parent_page_id;
        }
        // Root split.
        let old_root = self
            .root_page_id
            .ok_or_else(|| DbError::internal("secondary index root is missing"))?;
        let new_root = InteriorPage {
            level: self.read_node(old_root)?.level() + 1,
            leftmost_child: old_root,
            cells: vec![(separator, right_page_id)],
        };
        let new_root_id = self.allocate_node(&SecondaryNode::Interior(new_root))?;
        self.root_page_id = Some(new_root_id);
        Ok(())
    }

    /// Deletes one entry key, returning whether it existed.
    pub(crate) fn delete_entry(&mut self, entry_key: &[u8]) -> Result<bool> {
        let Some(mut page_id) = self.root_page_id else {
            return Ok(false);
        };
        loop {
            match self.read_node(page_id)? {
                SecondaryNode::Leaf(mut leaf) => {
                    let position = lower_bound(&leaf.keys, entry_key);
                    if leaf.keys.get(position).map(Vec::as_slice) != Some(entry_key) {
                        return Ok(false);
                    }
                    leaf.keys.remove(position);
                    self.write_node(page_id, &SecondaryNode::Leaf(leaf))?;
                    return Ok(true);
                }
                SecondaryNode::Interior(interior) => {
                    let child_position = interior
                        .cells
                        .partition_point(|(key, _)| key.as_slice() <= entry_key);
                    page_id = if child_position == 0 {
                        interior.leftmost_child
                    } else {
                        interior.cells[child_position - 1].1
                    };
                }
            }
        }
    }

    /// Bulk-loads a sorted stream of entry keys, sharing one leaf/interior
    /// packing pass. `entries` must be strictly increasing.
    pub(crate) fn bulk_build<I>(&mut self, entries: I) -> Result<()>
    where
        I: IntoIterator<Item = Result<Vec<u8>>>,
    {
        let page_size = self.store.page_size() as usize;
        let leaf_budget = page_size.saturating_mul(95) / 100;
        let interior_budget = page_size.saturating_mul(BULK_INTERIOR_FILL_PERCENT) / 100;
        let mut current_keys: Vec<Vec<u8>> = Vec::new();
        let mut current_bytes = HEADER_SIZE;
        let mut leaf_children: Vec<(Vec<u8>, PageId)> = Vec::new();
        // Keep the previous leaf in memory until the next leaf's page id is
        // known, so each leaf is written exactly once. The previous
        // implementation wrote a leaf, then read/decode/re-encoded and wrote
        // it again to patch `next_sibling`. That doubled leaf page writes and
        // added a read for every leaf in every bulk index build.
        let mut pending_leaf: Option<(PageId, LeafPage)> = None;
        let mut current_previous_sibling: PageId = 0;
        let write_leaf = |page_id: PageId, leaf: LeafPage, store: &mut S| -> Result<Vec<u8>> {
            // The leaf already holds its first key; do not decode the page we
            // just encoded just to read it back for the parent separator.
            let first_key = leaf
                .keys
                .first()
                .cloned()
                .ok_or_else(|| DbError::internal("bulk-built leaf has no key"))?;
            let bytes = encode_page_without_size_check(&SecondaryNode::Leaf(leaf), page_size)?;
            store.write_page(page_id, &bytes)?;
            Ok(first_key)
        };

        for entry in entries {
            let entry = entry?;
            if entry.len() > page_size / 2 {
                return Err(DbError::constraint(
                    "secondary index key exceeds the maximum inline key length",
                ));
            }
            if let Some(previous) = current_keys.last()
                && previous >= &entry
            {
                return Err(DbError::constraint(
                    "secondary index bulk build input is not strictly increasing",
                ));
            }
            let previous = current_keys.last();
            let common = previous.map_or(0, |previous| common_prefix_len(previous, &entry));
            let cell_len = varint_len(common as u64) + entry.len() - common + SLOT_SIZE;
            let projected = current_bytes + cell_len;
            if !current_keys.is_empty()
                && (projected > leaf_budget || current_keys.len() >= MAX_CELL_COUNT)
            {
                let leaf_id = self.store.allocate_page()?;
                if let Some((pending_id, mut pending)) = pending_leaf.take() {
                    pending.next_sibling = leaf_id;
                    let first_key = write_leaf(pending_id, pending, &mut self.store)?;
                    leaf_children.push((first_key, pending_id));
                }
                let leaf = LeafPage {
                    next_sibling: 0,
                    previous_sibling: current_previous_sibling,
                    keys: std::mem::take(&mut current_keys),
                };
                pending_leaf = Some((leaf_id, leaf));
                current_previous_sibling = leaf_id;
                current_bytes = HEADER_SIZE + varint_len(0) + entry.len() + SLOT_SIZE;
            } else {
                current_bytes = projected;
            }
            current_keys.push(entry);
        }
        if !current_keys.is_empty() {
            let leaf_id = self.store.allocate_page()?;
            if let Some((pending_id, mut pending)) = pending_leaf.take() {
                pending.next_sibling = leaf_id;
                let first_key = write_leaf(pending_id, pending, &mut self.store)?;
                leaf_children.push((first_key, pending_id));
            }
            let leaf = LeafPage {
                next_sibling: 0,
                previous_sibling: current_previous_sibling,
                keys: current_keys,
            };
            let first_key = write_leaf(leaf_id, leaf, &mut self.store)?;
            leaf_children.push((first_key, leaf_id));
        }
        if leaf_children.is_empty() {
            self.root_page_id = None;
            return Ok(());
        }
        let mut level: u16 = 0;
        let mut children = leaf_children;
        while children.len() > 1 {
            level += 1;
            // Decide group ranges first so the final group can be merged into
            // its predecessor instead of becoming a single-child interior page.
            let mut groups: Vec<(usize, usize)> = Vec::new();
            let mut index = 0usize;
            while index < children.len() {
                let start = index;
                index += 1;
                let mut size = HEADER_SIZE;
                let mut previous_key: Option<&[u8]> = None;
                while index < children.len() {
                    let key = children[index].0.as_slice();
                    let common =
                        previous_key.map_or(0, |previous| common_prefix_len(previous, key));
                    let cell_size = varint_len(common as u64) + key.len() - common + 4 + SLOT_SIZE;
                    if size + cell_size > interior_budget || index - start > MAX_CELL_COUNT {
                        break;
                    }
                    size += cell_size;
                    previous_key = Some(key);
                    index += 1;
                }
                groups.push((start, index));
            }
            if let Some(last) = groups.last().copied()
                && last.1 == last.0 + 1
                && groups.len() > 1
            {
                groups.pop();
                if let Some(previous) = groups.last_mut() {
                    previous.1 = last.1;
                }
            }
            let mut parents: Vec<(Vec<u8>, PageId)> = Vec::new();
            for (start, end) in groups {
                let leftmost = children[start].1;
                let first_key = children[start].0.clone();
                let cells = children[start + 1..end]
                    .iter()
                    .map(|(key, child)| (key.clone(), *child))
                    .collect::<Vec<_>>();
                let page = InteriorPage {
                    level,
                    leftmost_child: leftmost,
                    cells,
                };
                let page_id = self.store.allocate_page()?;
                let bytes = encode_page_without_size_check(
                    &SecondaryNode::Interior(page),
                    self.store.page_size() as usize,
                )?;
                self.store.write_page(page_id, &bytes)?;
                parents.push((first_key, page_id));
            }
            children = parents;
        }
        self.root_page_id = Some(children[0].1);
        Ok(())
    }

    pub(crate) fn view(&self) -> SecondaryBtreeView<'_, S> {
        SecondaryBtreeView {
            store: &self.store,
            root_page_id: self.root_page_id,
        }
    }

    /// Applies a sorted batch of pure deletes. Callers must order mutations by
    /// full entry key (index key, then row id). Walking leaves through
    /// `next_sibling` and merging each leaf's sorted keys with the sorted
    /// deletion keys avoids one root-to-leaf descent and leaf search per
    /// deleted entry.
    fn try_apply_sorted_nonunique_mutations_raw(
        &mut self,
        ops: &[(Vec<u8>, bool)],
    ) -> Result<bool> {
        let Some(root_page_id) = self.root_page_id else {
            return Ok(false);
        };
        if ops.is_empty() {
            return Ok(true);
        }
        let page_size = self.store.page_size() as usize;
        if page_size > u16::MAX as usize + 1 {
            return Ok(false);
        }
        let mut interior_cache: std::collections::BTreeMap<PageId, Arc<[u8]>> =
            std::collections::BTreeMap::new();
        let mut dirty_leaves: Vec<(PageId, Vec<u8>)> = Vec::new();
        let mut key_buf: Vec<u8> = Vec::with_capacity(64);
        let mut old_key_buf: Vec<u8> = Vec::with_capacity(64);
        let mut prev_written_key: Vec<u8> = Vec::with_capacity(64);
        let mut varint_buf = [0u8; 10];

        let mut i = 0_usize;
        while i < ops.len() {
            let leaf_page_id = raw_descend_to_leaf(
                &self.store,
                root_page_id,
                &mut interior_cache,
                &ops[i].0,
                &mut key_buf,
            )?;
            let start = i;
            i += 1;
            while i < ops.len() {
                let next_leaf = raw_descend_to_leaf(
                    &self.store,
                    root_page_id,
                    &mut interior_cache,
                    &ops[i].0,
                    &mut key_buf,
                )?;
                if next_leaf == leaf_page_id {
                    i += 1;
                } else {
                    break;
                }
            }
            let leaf_ops = &ops[start..i];
            let leaf_bytes = self.store.read_page(leaf_page_id)?;
            let (page_type, old_count, level, next_sibling, previous_sibling) =
                validate_raw_page_header(leaf_page_id, &leaf_bytes)?;
            if page_type != PAGE_TYPE_LEAF || level != 0 {
                return Err(DbError::corruption(
                    "secondary index leaf expected during raw mutation",
                ));
            }
            let header_end = HEADER_SIZE + old_count * SLOT_SIZE;
            let mut old_idx = 0_usize;
            let mut old_upper = leaf_bytes.len();
            let mut has_old = false;
            old_key_buf.clear();
            if old_idx < old_count {
                let offset = raw_slot_offset(&leaf_bytes, old_idx, header_end, old_upper)?;
                let extra =
                    reconstruct_raw_cell(&leaf_bytes, offset, old_upper, 0, &mut old_key_buf)?;
                if !extra.is_empty() {
                    return Err(DbError::corruption(
                        "secondary index leaf cell has extra bytes",
                    ));
                }
                old_upper = offset;
                old_idx += 1;
                has_old = true;
            }

            let mut out_page = vec![0u8; page_size];
            out_page[..8].copy_from_slice(SECONDARY_BTREE_MAGIC);
            out_page[8] = SECONDARY_BTREE_VERSION;
            out_page[9] = PAGE_TYPE_LEAF;
            out_page[12..14].copy_from_slice(&0u16.to_le_bytes());
            out_page[14..18].copy_from_slice(&next_sibling.to_le_bytes());
            out_page[18..22].copy_from_slice(&previous_sibling.to_le_bytes());

            let mut data_end = page_size;
            let mut new_count = 0_usize;
            let mut op_idx = 0_usize;
            let mut changed = false;
            prev_written_key.clear();

            let mut emit = |key: &[u8]| -> bool {
                if new_count >= MAX_CELL_COUNT {
                    return false;
                }
                let common = common_prefix_len(&prev_written_key, key);
                let cell_len = varint_len(common as u64) + (key.len() - common);
                let slot_end = HEADER_SIZE + (new_count + 1) * SLOT_SIZE;
                if data_end < slot_end.saturating_add(cell_len) {
                    return false;
                }
                if write_encoded_cell(
                    &mut out_page,
                    new_count,
                    &prev_written_key,
                    key,
                    None,
                    &mut data_end,
                    &mut varint_buf,
                )
                .is_err()
                {
                    return false;
                }
                prev_written_key.clear();
                prev_written_key.extend_from_slice(key);
                new_count += 1;
                true
            };

            while has_old || op_idx < leaf_ops.len() {
                let ord = match (has_old, op_idx < leaf_ops.len()) {
                    (true, true) => old_key_buf.as_slice().cmp(leaf_ops[op_idx].0.as_slice()),
                    (true, false) => std::cmp::Ordering::Less,
                    (false, true) => std::cmp::Ordering::Greater,
                    (false, false) => break,
                };
                match ord {
                    std::cmp::Ordering::Less => {
                        if !emit(&old_key_buf) {
                            return Ok(false);
                        }
                        if old_idx < old_count {
                            let offset =
                                raw_slot_offset(&leaf_bytes, old_idx, header_end, old_upper)?;
                            let extra = reconstruct_raw_cell(
                                &leaf_bytes,
                                offset,
                                old_upper,
                                0,
                                &mut old_key_buf,
                            )?;
                            if !extra.is_empty() {
                                return Err(DbError::corruption(
                                    "secondary index leaf cell has extra bytes",
                                ));
                            }
                            old_upper = offset;
                            old_idx += 1;
                        } else {
                            has_old = false;
                        }
                    }
                    std::cmp::Ordering::Equal => {
                        if leaf_ops[op_idx].1 {
                            if !emit(&old_key_buf) {
                                return Ok(false);
                            }
                        } else {
                            changed = true;
                        }
                        op_idx += 1;
                        if old_idx < old_count {
                            let offset =
                                raw_slot_offset(&leaf_bytes, old_idx, header_end, old_upper)?;
                            let extra = reconstruct_raw_cell(
                                &leaf_bytes,
                                offset,
                                old_upper,
                                0,
                                &mut old_key_buf,
                            )?;
                            if !extra.is_empty() {
                                return Err(DbError::corruption(
                                    "secondary index leaf cell has extra bytes",
                                ));
                            }
                            old_upper = offset;
                            old_idx += 1;
                        } else {
                            has_old = false;
                        }
                    }
                    std::cmp::Ordering::Greater => {
                        if leaf_ops[op_idx].1 {
                            changed = true;
                            if !emit(&leaf_ops[op_idx].0) {
                                return Ok(false);
                            }
                        }
                        op_idx += 1;
                    }
                }
            }
            if changed {
                let count_u16 = u16::try_from(new_count)
                    .map_err(|_| DbError::constraint("secondary index page has too many cells"))?;
                out_page[10..12].copy_from_slice(&count_u16.to_le_bytes());
                dirty_leaves.push((leaf_page_id, out_page));
            }
        }

        for (page_id, bytes) in dirty_leaves {
            self.store.write_page_owned(page_id, bytes)?;
        }
        Ok(true)
    }

    pub(crate) fn apply_delete_mutations_sorted<'a, I>(&mut self, mutations: I) -> Result<()>
    where
        I: IntoIterator<Item = (&'a [u8], i64)>,
    {
        if self.root_page_id.is_none() {
            return Ok(());
        }
        let mut ops: Vec<(Vec<u8>, bool)> = mutations
            .into_iter()
            .map(|(index_key, row_id)| (secondary_entry_key(index_key, row_id), false))
            .collect();
        if ops.is_empty() {
            return Ok(());
        }
        ops.dedup_by(|right, left| left.0 == right.0);
        if !ops.windows(2).all(|w| w[0].0 < w[1].0) {
            ops.sort_by(|a, b| a.0.cmp(&b.0));
            ops.dedup_by(|right, left| left.0 == right.0);
        }
        if self.try_apply_sorted_nonunique_mutations_raw(&ops)? {
            return Ok(());
        }
        let page_size = self.store.page_size() as usize;
        let mut cache: std::collections::BTreeMap<PageId, (SecondaryNode, bool)> =
            std::collections::BTreeMap::new();
        for (entry_key, _) in ops {
            cached_delete_entry(&self.store, self.root_page_id, &mut cache, &entry_key)?;
        }
        for (page_id, (node, dirty)) in cache {
            if dirty {
                let bytes = encode_page(&node, page_size)?;
                self.store.write_page_owned(page_id, bytes)?;
            }
        }
        Ok(())
    }

    /// Applies a batch of index mutations while caching decoded pages in memory,
    /// decoding each touched page at most once and writing each dirty page once.
    pub(crate) fn apply_mutations<'a, I>(
        &mut self,
        unique: bool,
        index_name: &str,
        table_name: &str,
        mutations: I,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (&'a [u8], i64, bool)>,
    {
        let page_size = self.store.page_size() as usize;
        if !unique && self.root_page_id.is_some() {
            let mut ops: Vec<(Vec<u8>, bool)> = mutations
                .into_iter()
                .map(|(index_key, row_id, insert)| (secondary_entry_key(index_key, row_id), insert))
                .collect();
            if ops.is_empty() {
                return Ok(());
            }
            ops.sort_by(|a, b| a.0.cmp(&b.0));
            let mut write = 0_usize;
            for read in 0..ops.len() {
                if write > 0 && ops[write - 1].0 == ops[read].0 {
                    ops[write - 1].1 = ops[read].1;
                } else {
                    if write != read {
                        ops.swap(write, read);
                    }
                    write += 1;
                }
            }
            ops.truncate(write);
            if self.try_apply_sorted_nonunique_mutations_raw(&ops)? {
                return Ok(());
            }
            let mut cache: std::collections::BTreeMap<PageId, (SecondaryNode, bool)> =
                std::collections::BTreeMap::new();
            let mut path_buf: Vec<(PageId, usize)> = Vec::with_capacity(8);
            for (entry_key, insert) in ops {
                if insert {
                    cached_insert_entry(
                        &mut self.store,
                        &mut self.root_page_id,
                        &mut cache,
                        &mut path_buf,
                        page_size,
                        entry_key,
                    )?;
                } else {
                    cached_delete_entry(&self.store, self.root_page_id, &mut cache, &entry_key)?;
                }
            }
            for (page_id, (node, dirty)) in cache {
                if dirty {
                    let bytes = encode_page(&node, page_size)?;
                    self.store.write_page_owned(page_id, bytes)?;
                }
            }
            return Ok(());
        }
        let mut cache: std::collections::BTreeMap<PageId, (SecondaryNode, bool)> =
            std::collections::BTreeMap::new();
        let mut path_buf: Vec<(PageId, usize)> = Vec::with_capacity(8);

        for (index_key, row_id, insert) in mutations {
            let entry_key = secondary_entry_key(index_key, row_id);
            if insert {
                if unique
                    && cached_has_other_row_id_for_exact_key(
                        &self.store,
                        self.root_page_id,
                        &mut cache,
                        index_key,
                        row_id,
                    )?
                {
                    return Err(DbError::constraint(format!(
                        "unique constraint {index_name} on {table_name} was violated"
                    )));
                }
                cached_insert_entry(
                    &mut self.store,
                    &mut self.root_page_id,
                    &mut cache,
                    &mut path_buf,
                    page_size,
                    entry_key,
                )?;
            } else {
                cached_delete_entry(&self.store, self.root_page_id, &mut cache, &entry_key)?;
            }
        }

        for (page_id, (node, dirty)) in cache {
            if dirty {
                let bytes = encode_page(&node, page_size)?;
                self.store.write_page_owned(page_id, bytes)?;
            }
        }
        Ok(())
    }
}

fn raw_descend_to_leaf<S: PageStore>(
    store: &S,
    root_page_id: PageId,
    interior_cache: &mut std::collections::BTreeMap<PageId, Arc<[u8]>>,
    target_key: &[u8],
    key_buf: &mut Vec<u8>,
) -> Result<PageId> {
    let mut page_id = root_page_id;
    loop {
        let page_bytes = if let Some(cached) = interior_cache.get(&page_id) {
            Arc::clone(cached)
        } else {
            let fetched = store.read_page(page_id)?;
            let (page_type, _, _, _, _) = validate_raw_page_header(page_id, &fetched)?;
            if page_type == PAGE_TYPE_LEAF {
                return Ok(page_id);
            }
            interior_cache.insert(page_id, Arc::clone(&fetched));
            fetched
        };
        let (page_type, count, _level, _next_sibling, left_or_previous) =
            validate_raw_page_header(page_id, &page_bytes)?;
        if page_type == PAGE_TYPE_LEAF {
            return Ok(page_id);
        }
        let header_end = HEADER_SIZE + count * SLOT_SIZE;
        let mut upper = page_bytes.len();
        let mut selected_child = left_or_previous;
        key_buf.clear();
        for index in 0..count {
            let offset = raw_slot_offset(&page_bytes, index, header_end, upper)?;
            let extra = reconstruct_raw_cell(&page_bytes, offset, upper, 4, key_buf)?;
            let child = PageId::from_le_bytes(
                extra
                    .get(..4)
                    .ok_or_else(|| DbError::corruption("truncated interior cell child"))?
                    .try_into()
                    .unwrap_or_default(),
            );
            if key_buf.as_slice() <= target_key {
                selected_child = child;
                upper = offset;
            } else {
                break;
            }
        }
        page_id = selected_child;
    }
}

fn cached_read_node<'c, S: PageStore>(
    store: &S,
    cache: &'c mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    page_id: PageId,
) -> Result<&'c SecondaryNode> {
    if let std::collections::btree_map::Entry::Vacant(entry) = cache.entry(page_id) {
        let bytes = store.read_page(page_id)?;
        let node = decode_page(page_id, &bytes)?;
        entry.insert((node, false));
    }
    Ok(&cache.get(&page_id).expect("node inserted in cache").0)
}

fn cached_read_node_mut<'c, S: PageStore>(
    store: &S,
    cache: &'c mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    page_id: PageId,
) -> Result<&'c mut SecondaryNode> {
    if let std::collections::btree_map::Entry::Vacant(entry) = cache.entry(page_id) {
        let bytes = store.read_page(page_id)?;
        let node = decode_page(page_id, &bytes)?;
        entry.insert((node, false));
    }
    let entry = cache.get_mut(&page_id).expect("node inserted in cache");
    entry.1 = true;
    Ok(&mut entry.0)
}

fn cached_descend_to_leaf<S: PageStore>(
    store: &S,
    root_page_id: Option<PageId>,
    cache: &mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    target_key: &[u8],
    path: Option<&mut Vec<(PageId, usize)>>,
) -> Result<Option<PageId>> {
    let Some(mut page_id) = root_page_id else {
        return Ok(None);
    };
    let mut path = path;
    if let Some(path) = path.as_deref_mut() {
        path.clear();
    }
    loop {
        match cached_read_node(store, cache, page_id)? {
            SecondaryNode::Leaf(_) => return Ok(Some(page_id)),
            SecondaryNode::Interior(interior) => {
                let child_position = interior
                    .cells
                    .partition_point(|(key, _)| key.as_slice() <= target_key);
                let next_page_id = if child_position == 0 {
                    interior.leftmost_child
                } else {
                    interior.cells[child_position - 1].1
                };
                if let Some(path) = path.as_deref_mut() {
                    path.push((page_id, child_position));
                }
                page_id = next_page_id;
            }
        }
    }
}

fn cached_has_other_row_id_for_exact_key<S: PageStore>(
    store: &S,
    root_page_id: Option<PageId>,
    cache: &mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    index_key: &[u8],
    row_id: i64,
) -> Result<bool> {
    let Some(mut page_id) = cached_descend_to_leaf(store, root_page_id, cache, index_key, None)?
    else {
        return Ok(false);
    };
    let mut first_leaf = true;
    while page_id != 0 {
        let (next_sibling, matched_other, stop) = {
            let SecondaryNode::Leaf(leaf) = cached_read_node(store, cache, page_id)? else {
                return Err(DbError::internal("secondary index leaf expected"));
            };
            let start = if first_leaf {
                lower_bound(&leaf.keys, index_key)
            } else {
                0
            };
            first_leaf = false;
            let mut matched_other = false;
            let mut stop = false;
            for entry in &leaf.keys[start..] {
                if !entry.starts_with(index_key) {
                    stop = true;
                    break;
                }
                if entry.len() != index_key.len() + SECONDARY_ROW_ID_BYTES {
                    continue;
                }
                if let Some(existing_row_id) = secondary_entry_row_id(entry)
                    && existing_row_id != row_id
                {
                    matched_other = true;
                    stop = true;
                    break;
                }
            }
            (leaf.next_sibling, matched_other, stop)
        };
        if matched_other {
            return Ok(true);
        }
        if stop {
            break;
        }
        page_id = next_sibling;
    }
    Ok(false)
}

fn cached_insert_entry<S: PageStore>(
    store: &mut S,
    root_page_id: &mut Option<PageId>,
    cache: &mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    path: &mut Vec<(PageId, usize)>,
    page_size: usize,
    entry_key: Vec<u8>,
) -> Result<()> {
    let Some(page_id) =
        cached_descend_to_leaf(store, *root_page_id, cache, &entry_key, Some(path))?
    else {
        let leaf = SecondaryNode::Leaf(LeafPage {
            next_sibling: 0,
            previous_sibling: 0,
            keys: vec![entry_key],
        });
        if serialized_page_size(&leaf, page_size)?.is_none() {
            return Err(DbError::constraint("secondary index page overflows"));
        }
        let new_root = store.allocate_page()?;
        cache.insert(new_root, (leaf, true));
        *root_page_id = Some(new_root);
        return Ok(());
    };

    let split_result = {
        let SecondaryNode::Leaf(leaf) = cached_read_node_mut(store, cache, page_id)? else {
            return Err(DbError::internal("secondary index leaf expected"));
        };
        let position = lower_bound(&leaf.keys, &entry_key);
        if leaf.keys.get(position) == Some(&entry_key) {
            return Ok(());
        }
        leaf.keys.insert(position, entry_key);
        if keys_serialized_size(
            leaf.keys.iter().map(Vec::as_slice),
            leaf.keys.len(),
            0,
            page_size,
        )?
        .is_some()
        {
            None
        } else {
            let middle = leaf.keys.len() / 2;
            let right_keys = leaf.keys.split_off(middle);
            let separator = right_keys
                .first()
                .cloned()
                .ok_or_else(|| DbError::internal("secondary leaf split produced no key"))?;
            let old_next = leaf.next_sibling;
            let right = LeafPage {
                next_sibling: old_next,
                previous_sibling: page_id,
                keys: right_keys,
            };
            let right_page_id = store.allocate_page()?;
            leaf.next_sibling = right_page_id;
            Some((separator, old_next, right_page_id, right))
        }
    };

    let Some((separator, old_next, right_page_id, right)) = split_result else {
        return Ok(());
    };
    cache.insert(right_page_id, (SecondaryNode::Leaf(right), true));
    if old_next != 0
        && let SecondaryNode::Leaf(next) = cached_read_node_mut(store, cache, old_next)?
    {
        next.previous_sibling = right_page_id;
    }
    cached_propagate_split(
        store,
        root_page_id,
        cache,
        path,
        page_size,
        separator,
        right_page_id,
    )
}

fn cached_propagate_split<S: PageStore>(
    store: &mut S,
    root_page_id: &mut Option<PageId>,
    cache: &mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    path: &mut Vec<(PageId, usize)>,
    page_size: usize,
    mut separator: Vec<u8>,
    mut right_page_id: PageId,
) -> Result<()> {
    while let Some((parent_page_id, child_position)) = path.pop() {
        let split_result = {
            let SecondaryNode::Interior(parent) =
                cached_read_node_mut(store, cache, parent_page_id)?
            else {
                return Err(DbError::internal("secondary index parent is not interior"));
            };
            parent
                .cells
                .insert(child_position, (separator, right_page_id));
            if keys_serialized_size(
                parent.cells.iter().map(|(key, _)| key.as_slice()),
                parent.cells.len(),
                4,
                page_size,
            )?
            .is_some()
            {
                return Ok(());
            }
            let middle = parent.cells.len() / 2;
            let promoted = parent.cells[middle].clone();
            let right_cells = parent.cells.split_off(middle + 1);
            let right_leftmost = promoted.1;
            parent.cells.truncate(middle);
            let right_page = InteriorPage {
                level: parent.level,
                leftmost_child: right_leftmost,
                cells: right_cells,
            };
            (promoted.0, right_page)
        };
        let new_right_id = store.allocate_page()?;
        cache.insert(
            new_right_id,
            (SecondaryNode::Interior(split_result.1), true),
        );
        separator = split_result.0;
        right_page_id = new_right_id;
    }
    let old_root =
        root_page_id.ok_or_else(|| DbError::internal("secondary index root is missing"))?;
    let level = cached_read_node(store, cache, old_root)?.level() + 1;
    let new_root = SecondaryNode::Interior(InteriorPage {
        level,
        leftmost_child: old_root,
        cells: vec![(separator, right_page_id)],
    });
    let new_root_id = store.allocate_page()?;
    cache.insert(new_root_id, (new_root, true));
    *root_page_id = Some(new_root_id);
    Ok(())
}

fn cached_delete_entry<S: PageStore>(
    store: &S,
    root_page_id: Option<PageId>,
    cache: &mut std::collections::BTreeMap<PageId, (SecondaryNode, bool)>,
    entry_key: &[u8],
) -> Result<()> {
    let Some(page_id) = cached_descend_to_leaf(store, root_page_id, cache, entry_key, None)? else {
        return Ok(());
    };
    let SecondaryNode::Leaf(leaf) = cached_read_node_mut(store, cache, page_id)? else {
        return Err(DbError::internal("secondary index leaf expected"));
    };
    let position = lower_bound(&leaf.keys, entry_key);
    if leaf.keys.get(position).map(Vec::as_slice) == Some(entry_key) {
        leaf.keys.remove(position);
    }
    Ok(())
}

impl<'a, S: PageStore> SecondaryBtreeView<'a, S> {
    pub(crate) fn new(store: &'a S, root_page_id: Option<PageId>) -> Self {
        Self {
            store,
            root_page_id,
        }
    }

    fn read_node(&self, page_id: PageId) -> Result<SecondaryNode> {
        let bytes = self.store.read_page(page_id)?;
        decode_page(page_id, &bytes)
    }

    pub(crate) fn first_key(&self) -> Result<Option<Vec<u8>>> {
        let Some(root) = self.root_page_id else {
            return Ok(None);
        };
        let mut page_id = root;
        loop {
            match self.read_node(page_id)? {
                SecondaryNode::Leaf(leaf) => return Ok(leaf.keys.first().cloned()),
                SecondaryNode::Interior(interior) => page_id = interior.leftmost_child,
            }
        }
    }

    pub(crate) fn get_entry(&self, entry_key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut found = None;
        raw_leaf_stream_from(
            self.store,
            self.root_page_id,
            Some(entry_key),
            |key| match key.cmp(entry_key) {
                std::cmp::Ordering::Less => Ok(std::ops::ControlFlow::Continue(())),
                std::cmp::Ordering::Equal => {
                    found = Some(key.to_vec());
                    Ok(std::ops::ControlFlow::Break(()))
                }
                std::cmp::Ordering::Greater => Ok(std::ops::ControlFlow::Break(())),
            },
        )?;
        Ok(found)
    }

    /// Finds any entry whose key starts with `prefix`. Used for prefix `LIKE`,
    /// composite leading-key lookups, and unique-key probes.
    pub(crate) fn find_prefix(&self, prefix: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut found = None;
        raw_leaf_stream_from(self.store, self.root_page_id, Some(prefix), |key| {
            if key < prefix {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            if key.starts_with(prefix) {
                found = Some(key.to_vec());
            }
            Ok(std::ops::ControlFlow::Break(()))
        })?;
        Ok(found)
    }

    pub(crate) fn cursor_from_start(&self) -> Result<SecondaryCursor<'a, S>> {
        SecondaryCursor::from_start(self.store, self.root_page_id)
    }

    pub(crate) fn cursor_from_end(&self) -> Result<SecondaryCursor<'a, S>> {
        SecondaryCursor::from_end(self.store, self.root_page_id)
    }

    pub(crate) fn cursor_seek_forward(&self, key: &[u8]) -> Result<SecondaryCursor<'a, S>> {
        SecondaryCursor::seek_forward(self.store, self.root_page_id, key)
    }

    pub(crate) fn cursor_seek_backward(&self, key: &[u8]) -> Result<SecondaryCursor<'a, S>> {
        SecondaryCursor::seek_backward(self.store, self.root_page_id, key)
    }

    /// Returns the row ids of every entry whose index key equals `index_key`.
    pub(crate) fn row_ids_for_exact_key(&self, index_key: &[u8]) -> Result<Vec<i64>> {
        let mut row_ids = Vec::new();
        raw_leaf_stream_from(self.store, self.root_page_id, Some(index_key), |entry| {
            if entry < index_key {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            if !entry.starts_with(index_key) {
                return Ok(std::ops::ControlFlow::Break(()));
            }
            if entry.len() == index_key.len() + SECONDARY_ROW_ID_BYTES
                && let Some(row_id) = secondary_entry_row_id(entry)
            {
                row_ids.push(row_id);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(row_ids)
    }

    /// Returns the row ids of entries whose index key falls inside the given
    /// bounds, in index-key/row-id order.
    pub(crate) fn row_ids_for_range(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Result<Vec<i64>> {
        let start_key = lower.map(|(key, _)| key);
        let mut row_ids = Vec::new();
        raw_leaf_stream_from(self.store, self.root_page_id, start_key, |entry| {
            let index_key = secondary_index_key(entry);
            if let Some((bound, inclusive)) = lower
                && (index_key < bound || (!inclusive && index_key == bound))
            {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            let stop = match upper {
                Some((bound, inclusive)) => index_key > bound || (!inclusive && index_key == bound),
                None => false,
            };
            if stop {
                return Ok(std::ops::ControlFlow::Break(()));
            }
            if let Some(row_id) = secondary_entry_row_id(entry) {
                row_ids.push(row_id);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(row_ids)
    }

    /// Returns `(index_key, row_id)` pairs for entries whose index key falls
    /// inside the given bounds, in index-key/row-id order. Unlike
    /// `row_ids_for_range` this retains the encoded index key so callers can
    /// project covering columns directly from the B+Tree leaf entries.
    pub(crate) fn entries_for_range(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Result<Vec<(Vec<u8>, i64)>> {
        let start_key = lower.map(|(key, _)| key);
        let mut entries = Vec::new();
        raw_leaf_stream_from(self.store, self.root_page_id, start_key, |entry| {
            let index_key = secondary_index_key(entry);
            if let Some((bound, inclusive)) = lower
                && (index_key < bound || (!inclusive && index_key == bound))
            {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            let stop = match upper {
                Some((bound, inclusive)) => index_key > bound || (!inclusive && index_key == bound),
                None => false,
            };
            if stop {
                return Ok(std::ops::ControlFlow::Break(()));
            }
            if let Some(row_id) = secondary_entry_row_id(entry) {
                entries.push((index_key.to_vec(), row_id));
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(entries)
    }

    /// Returns the row ids of every entry whose index key starts with
    /// `prefix`, in index-key/row-id order.
    pub(crate) fn row_ids_for_prefix(&self, prefix: &[u8]) -> Result<Vec<i64>> {
        let mut row_ids = Vec::new();
        raw_leaf_stream_from(self.store, self.root_page_id, Some(prefix), |entry| {
            if entry < prefix {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            if !entry.starts_with(prefix) {
                return Ok(std::ops::ControlFlow::Break(()));
            }
            if let Some(row_id) = secondary_entry_row_id(entry) {
                row_ids.push(row_id);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(row_ids)
    }

    pub(crate) fn collect_all(&self) -> Result<Vec<Vec<u8>>> {
        let mut cursor = self.cursor_from_start()?;
        let mut keys = Vec::new();
        while let Some(key) = cursor.next_entry()? {
            keys.push(key);
        }
        Ok(keys)
    }

    /// Streams the tree once and returns `(entry_count, distinct_key_count)`.
    ///
    /// `entry_count` counts every `(index key, row id)` entry; the distinct
    /// count collapses entries that share an index key. `ANALYZE` uses this to
    /// refresh catalog statistics from a persisted native secondary tree
    /// without rebuilding it or materializing the base table (DDB-123).
    pub(crate) fn entry_and_distinct_key_counts(&self) -> Result<(u64, u64)> {
        let mut entry_count = 0_u64;
        let mut distinct_key_count = 0_u64;
        let mut has_previous = false;
        let mut previous_index_key: Vec<u8> = Vec::new();
        raw_leaf_stream_from(self.store, self.root_page_id, None, |entry| {
            entry_count = entry_count.saturating_add(1);
            let index_key = secondary_index_key(entry);
            if !has_previous || previous_index_key.as_slice() != index_key {
                distinct_key_count = distinct_key_count.saturating_add(1);
                previous_index_key.clear();
                previous_index_key.extend_from_slice(index_key);
                has_previous = true;
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok((entry_count, distinct_key_count))
    }
}

fn raw_leaf_stream_from<S: PageStore, F>(
    store: &S,
    root_page_id: Option<PageId>,
    start_key: Option<&[u8]>,
    mut visitor: F,
) -> Result<()>
where
    F: FnMut(&[u8]) -> Result<std::ops::ControlFlow<()>>,
{
    let Some(mut page_id) = root_page_id else {
        return Ok(());
    };
    let mut key_buf: Vec<u8> = Vec::with_capacity(64);
    let mut bytes = loop {
        let page_bytes = store.read_page(page_id)?;
        let (page_type, count, _level, _next_sibling, left_or_previous) =
            validate_raw_page_header(page_id, &page_bytes)?;
        if page_type == PAGE_TYPE_LEAF {
            break page_bytes;
        }
        let Some(target) = start_key else {
            page_id = left_or_previous;
            continue;
        };
        let header_end = HEADER_SIZE + count * SLOT_SIZE;
        let mut upper = page_bytes.len();
        let mut selected_child = left_or_previous;
        key_buf.clear();
        for index in 0..count {
            let offset = raw_slot_offset(&page_bytes, index, header_end, upper)?;
            let extra = reconstruct_raw_cell(&page_bytes, offset, upper, 4, &mut key_buf)?;
            let child = PageId::from_le_bytes(
                extra
                    .get(..4)
                    .ok_or_else(|| DbError::corruption("truncated interior cell child"))?
                    .try_into()
                    .unwrap_or_default(),
            );
            if key_buf.as_slice() <= target {
                selected_child = child;
                upper = offset;
            } else {
                break;
            }
        }
        page_id = selected_child;
    };

    store.advise_sequential()?;
    loop {
        let (page_type, count, _level, next_sibling, _left_or_previous) =
            validate_raw_page_header(page_id, &bytes)?;
        if page_type != PAGE_TYPE_LEAF {
            return Err(DbError::corruption("secondary index leaf page expected"));
        }
        let header_end = HEADER_SIZE + count * SLOT_SIZE;
        let mut upper = bytes.len();
        key_buf.clear();
        for index in 0..count {
            let offset = raw_slot_offset(&bytes, index, header_end, upper)?;
            let extra = reconstruct_raw_cell(&bytes, offset, upper, 0, &mut key_buf)?;
            if !extra.is_empty() {
                return Err(DbError::corruption(
                    "secondary index leaf cell has extra bytes",
                ));
            }
            if matches!(
                visitor(key_buf.as_slice())?,
                std::ops::ControlFlow::Break(())
            ) {
                return Ok(());
            }
            upper = offset;
        }
        if next_sibling == 0 {
            break;
        }
        page_id = next_sibling;
        bytes = store.read_page(page_id)?;
    }
    Ok(())
}

/// Forward/backward leaf cursor over a native secondary B+Tree.
#[derive(Debug)]
pub(crate) struct SecondaryCursor<'a, S: PageStore> {
    store: &'a S,
    leaf: Option<LeafPage>,
    /// Index of the next forward entry, or of the current backward entry.
    /// `keys.len()` means past the end; negative is never stored.
    position: isize,
}

impl<'a, S: PageStore> SecondaryCursor<'a, S> {
    fn from_start(store: &'a S, root_page_id: Option<PageId>) -> Result<Self> {
        let Some(root) = root_page_id else {
            return Ok(Self {
                store,
                leaf: None,
                position: 0,
            });
        };
        store.advise_sequential()?;
        let mut page_id = root;
        let leaf = loop {
            match Self::read_node(store, page_id)? {
                SecondaryNode::Leaf(leaf) => break leaf,
                SecondaryNode::Interior(interior) => page_id = interior.leftmost_child,
            }
        };
        let mut cursor = Self {
            store,
            leaf: Some(leaf),
            position: 0,
        };
        cursor.skip_empty_forward()?;
        Ok(cursor)
    }

    fn from_end(store: &'a S, root_page_id: Option<PageId>) -> Result<Self> {
        let Some(root) = root_page_id else {
            return Ok(Self {
                store,
                leaf: None,
                position: 0,
            });
        };
        let mut page_id = root;
        let leaf = loop {
            match Self::read_node(store, page_id)? {
                SecondaryNode::Leaf(leaf) => break leaf,
                SecondaryNode::Interior(interior) => {
                    page_id = interior
                        .cells
                        .last()
                        .map_or(interior.leftmost_child, |(_, child)| *child);
                }
            }
        };
        let mut cursor = Self {
            store,
            leaf: Some(leaf),
            position: 0,
        };
        cursor.skip_empty_backward_from_end()?;
        Ok(cursor)
    }

    fn skip_empty_backward_from_end(&mut self) -> Result<()> {
        while self.leaf.is_some() {
            let len = self.leaf_len();
            if len > 0 {
                self.position = len as isize - 1;
                return Ok(());
            }
            self.retreat_leaf()?;
        }
        Ok(())
    }

    fn seek_forward(store: &'a S, root_page_id: Option<PageId>, key: &[u8]) -> Result<Self> {
        let Some((leaf, position)) = Self::descend(store, root_page_id, key, true)? else {
            return Ok(Self {
                store,
                leaf: None,
                position: 0,
            });
        };
        store.advise_sequential()?;
        let mut cursor = Self {
            store,
            leaf: Some(leaf),
            position: position as isize,
        };
        if cursor.forward_position() >= cursor.leaf_len() {
            cursor.position = 0;
            cursor.advance_leaf()?;
            cursor.skip_empty_forward()?;
        }
        Ok(cursor)
    }

    fn seek_backward(store: &'a S, root_page_id: Option<PageId>, key: &[u8]) -> Result<Self> {
        let Some((leaf, upper)) = Self::descend(store, root_page_id, key, false)? else {
            return Ok(Self {
                store,
                leaf: None,
                position: 0,
            });
        };
        let mut cursor = Self {
            store,
            leaf: Some(leaf),
            position: upper as isize - 1,
        };
        if cursor.position < 0 {
            cursor.retreat_leaf()?;
            cursor.skip_empty_backward()?;
        }
        Ok(cursor)
    }

    fn descend(
        store: &S,
        root_page_id: Option<PageId>,
        key: &[u8],
        forward: bool,
    ) -> Result<Option<(LeafPage, usize)>> {
        let Some(root) = root_page_id else {
            return Ok(None);
        };
        let mut page_id = root;
        loop {
            match Self::read_node(store, page_id)? {
                SecondaryNode::Leaf(leaf) => {
                    let position = if forward {
                        lower_bound(&leaf.keys, key)
                    } else {
                        leaf.keys
                            .partition_point(|candidate| candidate.as_slice() <= key)
                    };
                    return Ok(Some((leaf, position)));
                }
                SecondaryNode::Interior(interior) => {
                    let child_position = interior
                        .cells
                        .partition_point(|(cell_key, _)| cell_key.as_slice() <= key);
                    page_id = if child_position == 0 {
                        interior.leftmost_child
                    } else {
                        interior.cells[child_position - 1].1
                    };
                }
            }
        }
    }

    fn read_node(store: &S, page_id: PageId) -> Result<SecondaryNode> {
        let bytes = store.read_page(page_id)?;
        decode_page(page_id, &bytes)
    }

    fn leaf_len(&self) -> usize {
        self.leaf.as_ref().map_or(0, |leaf| leaf.keys.len())
    }

    fn forward_position(&self) -> usize {
        usize::try_from(self.position.max(0)).unwrap_or(usize::MAX)
    }

    fn advance_leaf(&mut self) -> Result<()> {
        let Some(leaf) = self.leaf.take() else {
            return Ok(());
        };
        if leaf.next_sibling == 0 {
            return Ok(());
        }
        let next = Self::read_node(self.store, leaf.next_sibling)?;
        let SecondaryNode::Leaf(next_leaf) = next else {
            return Err(DbError::corruption(
                "secondary index leaf sibling is not a leaf",
            ));
        };
        self.leaf = Some(next_leaf);
        self.position = 0;
        Ok(())
    }

    fn retreat_leaf(&mut self) -> Result<()> {
        let Some(leaf) = self.leaf.take() else {
            return Ok(());
        };
        if leaf.previous_sibling == 0 {
            return Ok(());
        }
        let previous = Self::read_node(self.store, leaf.previous_sibling)?;
        let SecondaryNode::Leaf(previous_leaf) = previous else {
            return Err(DbError::corruption(
                "secondary index leaf sibling is not a leaf",
            ));
        };
        self.position = previous_leaf.keys.len() as isize - 1;
        self.leaf = Some(previous_leaf);
        Ok(())
    }

    fn skip_empty_forward(&mut self) -> Result<()> {
        while self.leaf.is_some() && self.forward_position() >= self.leaf_len() {
            self.advance_leaf()?;
            self.position = 0;
        }
        Ok(())
    }

    fn skip_empty_backward(&mut self) -> Result<()> {
        while self.leaf.is_some() && self.position < 0 {
            self.retreat_leaf()?;
        }
        Ok(())
    }

    pub(crate) fn next_entry(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(leaf) = self.leaf.as_ref() else {
            return Ok(None);
        };
        let position = self.forward_position();
        if let Some(key) = leaf.keys.get(position).cloned() {
            self.position += 1;
            return Ok(Some(key));
        }
        self.position = 0;
        self.advance_leaf()?;
        self.skip_empty_forward()?;
        let Some(leaf) = self.leaf.as_ref() else {
            return Ok(None);
        };
        let Some(key) = leaf.keys.first().cloned() else {
            return Ok(None);
        };
        self.position = 1;
        Ok(Some(key))
    }

    pub(crate) fn previous_entry(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(leaf) = self.leaf.as_ref() else {
            return Ok(None);
        };
        if self.position >= 0
            && let Some(key) = leaf
                .keys
                .get(usize::try_from(self.position).unwrap_or(usize::MAX))
                .cloned()
        {
            self.position -= 1;
            return Ok(Some(key));
        }
        self.retreat_leaf()?;
        self.skip_empty_backward()?;
        let Some(leaf) = self.leaf.as_ref() else {
            return Ok(None);
        };
        let Some(key) = leaf.keys.last().cloned() else {
            return Ok(None);
        };
        self.position = leaf.keys.len() as isize - 2;
        Ok(Some(key))
    }
}

/// Summary returned by structural validation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct SecondaryTreeStats {
    pub(crate) entry_count: u64,
    pub(crate) page_count: u64,
    pub(crate) height: u16,
}

impl<'a, S: PageStore> SecondaryBtreeView<'a, S> {
    /// Walks the whole tree and checks page magic, key order, sibling links,
    /// parent separators, and level consistency. Used by `verify_index` and
    /// `doctor`.
    pub(crate) fn validate(&self) -> Result<SecondaryTreeStats> {
        let Some(root_page_id) = self.root_page_id else {
            return Ok(SecondaryTreeStats::default());
        };
        let root = self.read_node(root_page_id)?;
        let mut stats = self.validate_node(root_page_id, &root)?;
        // Walk the leaf chain independently and confirm it visits every leaf
        // in globally sorted order with consistent back links.
        let mut leaf_count = 0u64;
        let mut previous_leaf: Option<(PageId, Vec<u8>)> = None;
        let mut page_id = leftmost_leaf(self.store, root_page_id)?;
        let mut last_key: Option<Vec<u8>> = None;
        let mut leaf_entries = 0u64;
        loop {
            let node = self.read_node(page_id)?;
            let SecondaryNode::Leaf(leaf) = node else {
                return Err(DbError::corruption(
                    "secondary index leaf chain reached an interior page",
                ));
            };
            if let Some((previous_page, previous_last_key)) = &previous_leaf {
                if leaf.previous_sibling != *previous_page {
                    return Err(DbError::corruption(
                        "secondary index leaf back link is inconsistent",
                    ));
                }
                if previous_last_key.as_slice()
                    >= leaf.keys.first().map(Vec::as_slice).unwrap_or(&[])
                    && !leaf.keys.is_empty()
                {
                    return Err(DbError::corruption(
                        "secondary index leaf keys are not globally sorted",
                    ));
                }
            }
            for key in &leaf.keys {
                if let Some(previous) = &last_key
                    && previous >= key
                {
                    return Err(DbError::corruption(
                        "secondary index leaf keys are not strictly increasing",
                    ));
                }
                last_key = Some(key.clone());
                leaf_entries += 1;
            }
            leaf_count += 1;
            previous_leaf = Some((page_id, leaf.keys.last().cloned().unwrap_or_default()));
            if leaf.next_sibling == 0 {
                break;
            }
            page_id = leaf.next_sibling;
        }
        if leaf_entries != stats.entry_count {
            return Err(DbError::corruption(
                "secondary index leaf chain entry count disagrees with the tree",
            ));
        }
        stats.page_count = stats.page_count.max(leaf_count);
        Ok(stats)
    }

    fn subtree_first_key(&self, node: &SecondaryNode) -> Result<Option<Vec<u8>>> {
        match node {
            SecondaryNode::Leaf(leaf) => Ok(leaf.keys.first().cloned()),
            SecondaryNode::Interior(interior) => {
                let mut page_id = interior.leftmost_child;
                loop {
                    match self.read_node(page_id)? {
                        SecondaryNode::Leaf(leaf) => return Ok(leaf.keys.first().cloned()),
                        SecondaryNode::Interior(interior) => page_id = interior.leftmost_child,
                    }
                }
            }
        }
    }

    fn subtree_last_key(&self, node: &SecondaryNode) -> Result<Option<Vec<u8>>> {
        match node {
            SecondaryNode::Leaf(leaf) => Ok(leaf.keys.last().cloned()),
            SecondaryNode::Interior(interior) => {
                let mut page_id = interior
                    .cells
                    .last()
                    .map_or(interior.leftmost_child, |(_, child)| *child);
                loop {
                    match self.read_node(page_id)? {
                        SecondaryNode::Leaf(leaf) => return Ok(leaf.keys.last().cloned()),
                        SecondaryNode::Interior(interior) => {
                            page_id = interior
                                .cells
                                .last()
                                .map_or(interior.leftmost_child, |(_, child)| *child);
                        }
                    }
                }
            }
        }
    }

    fn validate_node(&self, _page_id: PageId, node: &SecondaryNode) -> Result<SecondaryTreeStats> {
        match node {
            SecondaryNode::Leaf(leaf) => {
                for window in leaf.keys.windows(2) {
                    if window[0] >= window[1] {
                        return Err(DbError::corruption(
                            "secondary index leaf keys are not strictly increasing",
                        ));
                    }
                }
                Ok(SecondaryTreeStats {
                    entry_count: leaf.keys.len() as u64,
                    page_count: 1,
                    height: 0,
                })
            }
            SecondaryNode::Interior(interior) => {
                if interior.level == 0 {
                    return Err(DbError::corruption(
                        "secondary index interior page has level zero",
                    ));
                }
                let mut entry_count = 0u64;
                let mut page_count = 1u64;
                let mut previous_last_key: Option<Vec<u8>> = None;
                let mut children = Vec::with_capacity(interior.cells.len() + 1);
                children.push(interior.leftmost_child);
                children.extend(interior.cells.iter().map(|(_, child)| *child));
                for (child_index, child_page_id) in children.iter().copied().enumerate() {
                    let child = self.read_node(child_page_id)?;
                    if child.level() + 1 != interior.level {
                        return Err(DbError::corruption(
                            "secondary index child level is inconsistent",
                        ));
                    }
                    let child_stats = self.validate_node(child_page_id, &child)?;
                    if child_index > 0 {
                        let (separator, _) = &interior.cells[child_index - 1];
                        if let Some(previous) = &previous_last_key
                            && separator.as_slice() <= previous.as_slice()
                        {
                            return Err(DbError::corruption(
                                "secondary index separator is not greater than the previous subtree",
                            ));
                        }
                        let first_key = self.subtree_first_key(&child)?;
                        if let Some(first_key) = first_key
                            && separator.as_slice() > first_key.as_slice()
                        {
                            return Err(DbError::corruption(
                                "secondary index separator is greater than its subtree's first key",
                            ));
                        }
                    }
                    previous_last_key = self.subtree_last_key(&child)?;
                    entry_count = entry_count.saturating_add(child_stats.entry_count);
                    page_count = page_count.saturating_add(child_stats.page_count);
                }
                for window in interior.cells.windows(2) {
                    if window[0].0 >= window[1].0 {
                        return Err(DbError::corruption(
                            "secondary index separators are not strictly increasing",
                        ));
                    }
                }
                Ok(SecondaryTreeStats {
                    entry_count,
                    page_count,
                    height: interior.level,
                })
            }
        }
    }
}

/// Frees every page of a native secondary tree.
pub(crate) fn free_secondary_tree<S: PageStore>(store: &mut S, root_page_id: PageId) -> Result<()> {
    let mut pages = Vec::new();
    collect_tree_pages(store, root_page_id, &mut pages)?;
    for page_id in pages {
        store.free_page(page_id)?;
    }
    Ok(())
}

fn collect_tree_pages<S: PageStore>(
    store: &S,
    page_id: PageId,
    pages: &mut Vec<PageId>,
) -> Result<()> {
    pages.push(page_id);
    let bytes = store.read_page(page_id)?;
    match decode_page(page_id, &bytes)? {
        SecondaryNode::Leaf(_) => {}
        SecondaryNode::Interior(interior) => {
            collect_tree_pages(store, interior.leftmost_child, pages)?;
            for (_, child) in interior.cells {
                collect_tree_pages(store, child, pages)?;
            }
        }
    }
    Ok(())
}

fn leftmost_leaf<S: PageStore>(store: &S, root_page_id: PageId) -> Result<PageId> {
    let mut page_id = root_page_id;
    loop {
        let bytes = store.read_page(page_id)?;
        match decode_page(page_id, &bytes)? {
            SecondaryNode::Leaf(_) => return Ok(page_id),
            SecondaryNode::Interior(interior) => page_id = interior.leftmost_child,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page::InMemoryPageStore;

    fn tree(page_size: u32) -> SecondaryBtree<InMemoryPageStore> {
        SecondaryBtree::new(InMemoryPageStore::new(page_size))
    }

    fn key(value: u64) -> Vec<u8> {
        // 8-byte big-endian index key plus row id 0.
        secondary_entry_key(&value.to_be_bytes(), 0)
    }

    #[test]
    fn incremental_inserts_split_and_seek_across_pages() -> Result<()> {
        let mut tree = tree(512);
        let mut inserted = std::collections::BTreeSet::new();
        for step in 0..5_000_u64 {
            let value = (step * 7_919) % 5_000;
            assert!(tree.insert_entry(key(value))?);
            inserted.insert(value);
        }
        let view = tree.view();
        for value in 0..5_000_u64 {
            assert_eq!(
                view.get_entry(&key(value))?,
                Some(key(value)),
                "value {value}"
            );
        }
        assert_eq!(view.get_entry(&key(9_999))?, None);
        assert_eq!(view.collect_all()?.len(), inserted.len());
        Ok(())
    }

    #[test]
    fn deletes_remove_only_the_target_entry() -> Result<()> {
        let mut tree = tree(512);
        for value in 0..1_000_u64 {
            assert!(tree.insert_entry(key(value))?);
        }
        for value in (0..1_000_u64).step_by(3) {
            assert!(tree.delete_entry(&key(value))?);
            assert!(!tree.delete_entry(&key(value))?);
        }
        let view = tree.view();
        for value in 0..1_000_u64 {
            assert_eq!(
                view.get_entry(&key(value))?.is_some(),
                value % 3 != 0,
                "value {value}"
            );
        }
        Ok(())
    }

    #[test]
    fn bulk_build_is_searchable_and_ordered() -> Result<()> {
        let mut tree = tree(1_024);
        let entries = (0..20_000_u64).map(key).collect::<Vec<_>>();
        tree.bulk_build(entries.clone().into_iter().map(Ok))?;
        let view = tree.view();
        assert_eq!(view.collect_all()?, entries);
        for value in (0..20_000_u64).step_by(97) {
            assert_eq!(view.get_entry(&key(value))?, Some(key(value)));
        }
        assert_eq!(view.get_entry(&key(20_001))?, None);
        Ok(())
    }

    #[test]
    fn cursor_scans_forward_and_backward_across_leaves() -> Result<()> {
        let mut tree = tree(256);
        for value in 0..2_000_u64 {
            tree.insert_entry(key(value))?;
        }
        let view = tree.view();
        let mut forward = view.cursor_seek_forward(&key(1_500))?;
        let mut values = Vec::new();
        while let Some(entry) = forward.next_entry()? {
            let raw = u64::from_be_bytes(entry[..8].try_into().expect("first eight key bytes"));
            assert!(raw >= 1_500);
            values.push(raw);
            if values.len() == 100 {
                break;
            }
        }
        assert_eq!(values.len(), 100);
        assert_eq!(values[0], 1_500);

        let mut backward = view.cursor_seek_backward(&key(1_500))?;
        let mut count = 0usize;
        while let Some(entry) = backward.previous_entry()? {
            let raw = u64::from_be_bytes(entry[..8].try_into().expect("first eight key bytes"));
            assert!(raw <= 1_500);
            count += 1;
            if count == 100 {
                break;
            }
        }
        assert_eq!(count, 100);
        Ok(())
    }

    #[test]
    fn randomized_insert_delete_matches_btreemap_oracle() -> Result<()> {
        let mut tree = tree(256);
        let mut oracle = std::collections::BTreeSet::new();
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for _ in 0..30_000 {
            let value = next(40_000);
            if next(3) == 0 {
                assert_eq!(tree.delete_entry(&key(value))?, oracle.remove(&value));
            } else {
                assert_eq!(tree.insert_entry(key(value))?, oracle.insert(value));
            }
        }
        let view = tree.view();
        let stats = view.validate()?;
        assert_eq!(stats.entry_count, oracle.len() as u64);
        assert!(stats.height >= 2, "expected a multi-level tree");
        let expected = oracle.iter().map(|value| key(*value)).collect::<Vec<_>>();
        assert_eq!(view.collect_all()?, expected);
        for value in 0..40_000_u64 {
            assert_eq!(
                view.get_entry(&key(value))?.is_some(),
                oracle.contains(&value),
                "value {value}"
            );
        }
        Ok(())
    }

    #[test]
    fn bulk_build_multi_level_scan_and_validation() -> Result<()> {
        let mut tree = tree(256);
        let entries = (0..100_000_u64)
            .map(|value| secondary_entry_key(&value.to_be_bytes(), value as i64))
            .collect::<Vec<_>>();
        tree.bulk_build(entries.clone().into_iter().map(Ok))?;
        let view = tree.view();
        let stats = view.validate()?;
        assert_eq!(stats.entry_count, 100_000);
        assert!(stats.height >= 2);
        assert_eq!(view.collect_all()?, entries);
        let mut backward = view.cursor_seek_backward(&entries[50_000])?;
        let mut count = 0usize;
        while let Some(entry) = backward.previous_entry()? {
            assert_eq!(entry, entries[50_000 - count]);
            count += 1;
            if count == 1_000 {
                break;
            }
        }
        assert_eq!(count, 1_000);
        Ok(())
    }

    #[test]
    fn duplicate_entry_keys_are_reported() -> Result<()> {
        let mut tree = tree(512);
        assert!(tree.insert_entry(key(7))?);
        assert!(!tree.insert_entry(key(7))?);
        assert_eq!(tree.view().collect_all()?.len(), 1);
        Ok(())
    }

    #[test]
    fn prefix_probe_finds_entries_sharing_the_index_key() -> Result<()> {
        let mut tree = tree(512);
        let prefix = b"alpha".to_vec();
        tree.insert_entry(secondary_entry_key(&prefix, 1))?;
        tree.insert_entry(secondary_entry_key(&prefix, 9))?;
        tree.insert_entry(secondary_entry_key(b"alphabet", 2))?;
        let view = tree.view();
        assert_eq!(
            view.find_prefix(&prefix)?,
            Some(secondary_entry_key(&prefix, 1))
        );
        assert_eq!(view.find_prefix(b"missing")?, None);
        Ok(())
    }

    #[test]
    fn apply_mutations_batches_mixed_ops_and_matches_zero_alloc_view() -> Result<()> {
        let mut btree = tree(512);
        let initial_keys: Vec<(Vec<u8>, i64, bool)> = (1..=350_u64)
            .map(|i| (i.to_be_bytes().to_vec(), i64::try_from(i).unwrap(), true))
            .collect();
        btree.apply_mutations(
            false,
            "idx_test",
            "t",
            initial_keys
                .iter()
                .map(|(k, r, ins)| (k.as_slice(), *r, *ins)),
        )?;

        let mixed = [
            (10_u64.to_be_bytes().to_vec(), 10_i64, false),
            (10_u64.to_be_bytes().to_vec(), 910_i64, true),
            (20_u64.to_be_bytes().to_vec(), 20_i64, false),
            (200_u64.to_be_bytes().to_vec(), 2000_i64, true),
            (400_u64.to_be_bytes().to_vec(), 400_i64, true),
        ];
        btree.apply_mutations(
            false,
            "idx_test",
            "t",
            mixed.iter().map(|(k, r, ins)| (k.as_slice(), *r, *ins)),
        )?;

        let view = btree.view();
        assert_eq!(
            view.row_ids_for_exact_key(&10_u64.to_be_bytes())?,
            vec![910]
        );
        assert!(
            view.row_ids_for_exact_key(&20_u64.to_be_bytes())?
                .is_empty()
        );
        assert_eq!(
            view.row_ids_for_exact_key(&200_u64.to_be_bytes())?,
            vec![200, 2000]
        );
        assert_eq!(
            view.row_ids_for_range(
                Some((&199_u64.to_be_bytes(), true)),
                Some((&201_u64.to_be_bytes(), true)),
            )?,
            vec![199, 200, 2000, 201]
        );
        assert_eq!(
            view.row_ids_for_prefix(&200_u64.to_be_bytes())?,
            vec![200, 2000]
        );
        assert_eq!(
            view.find_prefix(&200_u64.to_be_bytes())?,
            Some(secondary_entry_key(&200_u64.to_be_bytes(), 200))
        );
        assert_eq!(
            view.get_entry(&secondary_entry_key(&10_u64.to_be_bytes(), 910))?,
            Some(secondary_entry_key(&10_u64.to_be_bytes(), 910))
        );
        assert_eq!(view.entry_and_distinct_key_counts()?, (351, 350));

        // Unique check enforces uniqueness on batch insert.
        let mut unique_tree = tree(512);
        let unique_init = [
            (b"k1".as_slice(), 1_i64, true),
            (b"k2".as_slice(), 2_i64, true),
        ];
        unique_tree.apply_mutations(true, "idx_u", "t", unique_init)?;
        let dup = [(b"k1".as_slice(), 99_i64, true)];
        assert!(
            unique_tree
                .apply_mutations(true, "idx_u", "t", dup)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn sorted_delete_mutations_walk_leaves_and_remove_exact_entries() -> Result<()> {
        let mut tree = tree(512);
        let mut entries = Vec::new();
        for value in 0..1_000_u64 {
            for row_id in [1_i64, 2, 3] {
                entries.push(secondary_entry_key(&value.to_be_bytes(), row_id));
            }
        }
        tree.bulk_build(entries.into_iter().map(Ok))?;

        let mut mutations = Vec::new();
        for value in (0..1_000_u64).step_by(3) {
            let index_key = value.to_be_bytes().to_vec();
            for row_id in [1_i64, 2, 3] {
                mutations.push((index_key.clone(), row_id));
            }
            if value == 9 {
                // In-leaf miss.
                mutations.push((index_key.clone(), 4));
            }
        }
        // Beyond the tree maximum: exercises the end-of-leaves path.
        mutations.push((1_001_u64.to_be_bytes().to_vec(), 1));

        tree.apply_delete_mutations_sorted(
            mutations
                .iter()
                .map(|(index_key, row_id)| (index_key.as_slice(), *row_id)),
        )?;

        let view = tree.view();
        assert_eq!(view.collect_all()?.len(), 1_998);
        for value in 0..1_000_u64 {
            let expected = value % 3 != 0;
            for row_id in [1_i64, 2, 3] {
                let entry = secondary_entry_key(&value.to_be_bytes(), row_id);
                assert_eq!(
                    view.get_entry(&entry)?.is_some(),
                    expected,
                    "value {value} row {row_id}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn raw_nonunique_mutations_stream_across_leaves_and_fallback_on_split() -> Result<()> {
        let mut store = InMemoryPageStore::new(512);
        let mut tree = SecondaryBtree::new(&mut store);
        let mut initial = Vec::new();
        for value in 0..200_u64 {
            initial.push(secondary_entry_key(&value.to_be_bytes(), 1));
        }
        tree.bulk_build(initial.into_iter().map(Ok))?;

        // Mixed deletes + inserts across multiple leaves (raw streaming path).
        let mut ops: Vec<(Vec<u8>, i64, bool)> = Vec::new();
        for value in (0..200_u64).step_by(5) {
            ops.push((value.to_be_bytes().to_vec(), 1, false));
            ops.push(((value + 1_000).to_be_bytes().to_vec(), 2, true));
        }
        // Duplicate key override (delete then re-insert keeps insert=true).
        ops.push((5_u64.to_be_bytes().to_vec(), 1, true));
        tree.apply_mutations(
            false,
            "idx_test",
            "tbl",
            ops.iter().map(|(k, id, ins)| (k.as_slice(), *id, *ins)),
        )?;

        let stats = tree.view().validate()?;
        assert_eq!(stats.entry_count, 201);
        assert!(
            tree.view()
                .get_entry(&secondary_entry_key(&5_u64.to_be_bytes(), 1))?
                .is_some()
        );
        assert!(
            tree.view()
                .get_entry(&secondary_entry_key(&10_u64.to_be_bytes(), 1))?
                .is_none()
        );
        assert!(
            tree.view()
                .get_entry(&secondary_entry_key(&1_010_u64.to_be_bytes(), 2))?
                .is_some()
        );

        // Large insert batch forces leaf split fallback cleanly.
        let mut split_ops: Vec<(Vec<u8>, i64, bool)> = Vec::new();
        for value in 200..450_u64 {
            split_ops.push((value.to_be_bytes().to_vec(), 3, true));
        }
        tree.apply_mutations(
            false,
            "idx_test",
            "tbl",
            split_ops
                .iter()
                .map(|(k, id, ins)| (k.as_slice(), *id, *ins)),
        )?;
        let stats_after = tree.view().validate()?;
        assert_eq!(stats_after.entry_count, 451);
        assert!(
            tree.view()
                .get_entry(&secondary_entry_key(&400_u64.to_be_bytes(), 3))?
                .is_some()
        );
        Ok(())
    }
}
