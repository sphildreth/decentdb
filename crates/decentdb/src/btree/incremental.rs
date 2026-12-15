//! Incremental key/value B+Tree mutation helpers.
//!
//! The existing [`super::write::Btree`] is a deterministic bulk builder: every
//! mutation rebuilds all pages. This module adds the other half of a
//! page-native storage design: split-on-insert, in-place leaf replacement and
//! root growth while preserving the existing page format. Readers stay on the
//! shared [`super::read`] and cursor implementations.
//!
//! Deletion is intentionally not implemented yet. The first consumer is a
//! row-id-to-locator map where deleted rows are already hidden by the table's
//! tombstone state; leaving a stale locator is safe until periodic compaction.
//! Values above the inline budget use the shared overflow-page chain so the
//! same tree can hold encoded table rows.

use super::page::{BtreePage, InternalCell, InternalPage, LeafCell, LeafPage, decode_page};
use super::read::find_exact;
use crate::error::{DbError, Result};
use crate::record::compression::CompressionMode;
use crate::record::overflow::{free_overflow, write_overflow};
use crate::storage::page::{PageId, PageStore};

#[derive(Debug)]
pub(crate) struct IncrementalBtree<S: PageStore> {
    store: S,
    root_page_id: Option<PageId>,
    inline_value_limit: usize,
}

#[derive(Debug)]
struct Split {
    separator: u64,
    left_page: PageId,
    right_page: PageId,
}

impl<S: PageStore> IncrementalBtree<S> {
    pub(crate) fn new(store: S) -> Self {
        let inline_value_limit = usize::min(512, store.page_size() as usize / 4);
        Self {
            store,
            root_page_id: None,
            inline_value_limit,
        }
    }

    pub(crate) fn with_root(store: S, root_page_id: Option<PageId>) -> Self {
        let mut tree = Self::new(store);
        tree.root_page_id = root_page_id;
        tree
    }

    #[must_use]
    pub(crate) fn root_page_id(&self) -> Option<PageId> {
        self.root_page_id
    }

    #[must_use]
    pub(crate) fn page_size(&self) -> u32 {
        self.store.page_size()
    }

    pub(crate) fn store(&self) -> &S {
        &self.store
    }

    pub(crate) fn into_parts(self) -> (S, Option<PageId>) {
        (self.store, self.root_page_id)
    }

    pub(crate) fn get(&self, key: u64) -> Result<Option<Vec<u8>>> {
        find_exact(&self.store, self.root_page_id, key)
    }

    /// Inserts or replaces `key` and returns the previous value.
    ///
    /// Small values stay inline; bulky values use the existing overflow chain.
    /// Replacing an overflow-backed value frees its old chain.
    pub(crate) fn insert(&mut self, key: u64, value: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let new_cell = if value.len() > self.inline_value_limit {
            let pointer = write_overflow(&mut self.store, &value, CompressionMode::Never)?;
            LeafCell::overflow(key, pointer.head_page_id)
        } else {
            LeafCell::inline(key, value)
        };
        let Some(root) = self.root_page_id else {
            let leaf = LeafPage {
                next_leaf: 0,
                delta_keys: false,
                cells: vec![new_cell],
            };
            let page_id = self.allocate_leaf(&leaf)?;
            self.root_page_id = Some(page_id);
            return Ok(None);
        };

        let mut path = Vec::new();
        let (leaf_page_id, mut leaf) = self.descend(root, key, &mut path)?;
        let position = leaf.cells.partition_point(|cell| cell.key < key);
        let previous = if leaf.cells.get(position).is_some_and(|cell| cell.key == key) {
            let existing = &mut leaf.cells[position];
            let old_overflow = existing.overflow_page_id;
            let previous = if old_overflow.is_some() {
                find_exact(&self.store, self.root_page_id, key)?
            } else {
                Some(std::mem::take(&mut existing.value))
            };
            if let Some(head) = old_overflow {
                free_overflow(&mut self.store, head)?;
            }
            *existing = new_cell;
            previous
        } else {
            leaf.cells.insert(position, new_cell);
            None
        };

        if leaf.encoded_len() <= self.store.page_size() as usize {
            self.write_leaf(leaf_page_id, &leaf)?;
            return Ok(previous);
        }

        let mut split = self.split_leaf(leaf_page_id, leaf)?;
        while let Some((parent_page_id, child_index)) = path.pop() {
            match self.insert_child(
                parent_page_id,
                child_index,
                split.separator,
                split.right_page,
            )? {
                Some(parent_split) => split = parent_split,
                None => return Ok(previous),
            }
        }
        self.install_new_root(split)?;
        Ok(previous)
    }

    fn descend(
        &self,
        mut page_id: PageId,
        key: u64,
        path: &mut Vec<(PageId, usize)>,
    ) -> Result<(PageId, LeafPage)> {
        loop {
            match self.read_page(page_id)? {
                BtreePage::Leaf(leaf) => return Ok((page_id, leaf)),
                BtreePage::Internal(internal) => {
                    let child_index = internal.cells.partition_point(|cell| cell.key <= key);
                    let next = if child_index < internal.cells.len() {
                        internal.cells[child_index].child
                    } else {
                        internal.right_child
                    };
                    path.push((page_id, child_index));
                    page_id = next;
                }
            }
        }
    }

    fn insert_child(
        &mut self,
        page_id: PageId,
        child_index: usize,
        separator: u64,
        right_page: PageId,
    ) -> Result<Option<Split>> {
        let BtreePage::Internal(mut internal) = self.read_page(page_id)? else {
            return Err(DbError::corruption(format!(
                "expected internal B-tree page at {page_id} during split propagation"
            )));
        };
        let left_child = if child_index < internal.cells.len() {
            internal.cells[child_index].child
        } else {
            internal.right_child
        };
        if child_index < internal.cells.len() {
            internal.cells.insert(
                child_index,
                InternalCell {
                    key: separator,
                    child: left_child,
                },
            );
            internal.cells[child_index + 1].child = right_page;
        } else {
            internal.cells.push(InternalCell {
                key: separator,
                child: left_child,
            });
            internal.right_child = right_page;
        }
        if internal.encoded_len() <= self.store.page_size() as usize {
            self.write_internal(page_id, &internal)?;
            return Ok(None);
        }
        self.split_internal(page_id, internal).map(Some)
    }

    fn split_leaf(&mut self, page_id: PageId, mut leaf: LeafPage) -> Result<Split> {
        let old_next = leaf.next_leaf;
        let cells = std::mem::take(&mut leaf.cells);
        let page_size = self.store.page_size() as usize;
        let mut chosen = None;
        for split_at in 1..cells.len() {
            let left = LeafPage {
                next_leaf: 0,
                delta_keys: false,
                cells: cells[..split_at].to_vec(),
            };
            let right = LeafPage {
                next_leaf: 0,
                delta_keys: false,
                cells: cells[split_at..].to_vec(),
            };
            if left.encoded_len() <= page_size && right.encoded_len() <= page_size {
                chosen = Some(split_at);
                if split_at >= cells.len() / 2 {
                    break;
                }
            }
        }
        let split_at = chosen.ok_or_else(|| {
            DbError::constraint("incremental B-tree leaf cannot be split within the page size")
        })?;
        let separator = cells[split_at].key;
        let right_cells = cells[split_at..].to_vec();
        leaf.cells = cells[..split_at].to_vec();
        leaf.next_leaf = 0;
        let right_id = self.store.allocate_page()?;
        let mut right = LeafPage {
            next_leaf: old_next,
            delta_keys: false,
            cells: right_cells,
        };
        leaf.next_leaf = right_id;
        self.write_leaf(page_id, &leaf)?;
        right.next_leaf = old_next;
        self.write_leaf(right_id, &right)?;
        Ok(Split {
            separator,
            left_page: page_id,
            right_page: right_id,
        })
    }

    fn split_internal(&mut self, page_id: PageId, mut internal: InternalPage) -> Result<Split> {
        let old_right = internal.right_child;
        let cells = std::mem::take(&mut internal.cells);
        let page_size = self.store.page_size() as usize;
        let child_count = cells.len() + 1;
        let mut chosen = None;
        for left_children in 1..child_count {
            let separator = cells[left_children - 1].key;
            let left = InternalPage {
                right_child: cells[left_children - 1].child,
                delta_keys: false,
                cells: cells[..left_children - 1].to_vec(),
            };
            let right = InternalPage {
                right_child: old_right,
                delta_keys: false,
                cells: cells[left_children..].to_vec(),
            };
            if left.encoded_len() <= page_size && right.encoded_len() <= page_size {
                chosen = Some((separator, left, right));
                break;
            }
        }
        let (separator, left, right) = chosen.ok_or_else(|| {
            DbError::constraint("incremental B-tree internal page cannot be split")
        })?;
        let right_id = self.store.allocate_page()?;
        self.write_internal(page_id, &left)?;
        self.write_internal(right_id, &right)?;
        Ok(Split {
            separator,
            left_page: page_id,
            right_page: right_id,
        })
    }

    fn install_new_root(&mut self, split: Split) -> Result<()> {
        let root = InternalPage {
            right_child: split.right_page,
            delta_keys: false,
            cells: vec![InternalCell {
                key: split.separator,
                child: split.left_page,
            }],
        };
        let page_id = self.store.allocate_page()?;
        self.write_internal(page_id, &root)?;
        self.root_page_id = Some(page_id);
        Ok(())
    }

    fn read_page(&self, page_id: PageId) -> Result<BtreePage> {
        let bytes = self.store.read_page(page_id)?;
        decode_page(&bytes).map_err(|error| {
            DbError::corruption(format!(
                "B+Tree page {page_id} could not be decoded: {error}"
            ))
        })
    }

    fn allocate_leaf(&mut self, leaf: &LeafPage) -> Result<PageId> {
        let bytes = leaf.encode(self.store.page_size() as usize)?;
        let page_id = self.store.allocate_page()?;
        self.store.write_page_owned(page_id, bytes)?;
        Ok(page_id)
    }

    fn write_leaf(&mut self, page_id: PageId, leaf: &LeafPage) -> Result<()> {
        let bytes = leaf.encode(self.store.page_size() as usize)?;
        self.store.write_page_owned(page_id, bytes)
    }

    fn write_internal(&mut self, page_id: PageId, internal: &InternalPage) -> Result<()> {
        let bytes = internal.encode(self.store.page_size() as usize)?;
        self.store.write_page_owned(page_id, bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::IncrementalBtree;
    use crate::btree::cursor::BtreeCursor;
    use crate::storage::page::InMemoryPageStore;

    fn all_entries(tree: &IncrementalBtree<InMemoryPageStore>) -> Vec<(u64, Vec<u8>)> {
        let root = tree.root_page_id();
        let mut cursor = BtreeCursor::from_start(tree.store(), root).expect("cursor");
        let mut entries = Vec::new();
        while let Some(entry) = cursor.next().expect("cursor step") {
            entries.push(entry);
        }
        entries
    }

    #[test]
    fn inserts_split_grow_the_root_and_replace_values() -> crate::error::Result<()> {
        let mut tree = IncrementalBtree::new(InMemoryPageStore::new(256));
        let mut expected = BTreeMap::new();
        for key in 0..2_000_u64 {
            let value = format!("value-{key}").into_bytes();
            assert_eq!(tree.insert(key, value.clone())?, None);
            expected.insert(key, value);
        }
        for (key, value) in &expected {
            assert_eq!(tree.get(*key)?.as_deref(), Some(value.as_slice()));
        }
        assert_eq!(tree.get(99_999)?, None);
        assert_eq!(all_entries(&tree), expected.into_iter().collect::<Vec<_>>());

        let replacement = b"replacement".to_vec();
        assert_eq!(
            tree.insert(1_000, replacement.clone())?,
            Some(b"value-1000".to_vec())
        );
        assert_eq!(tree.get(1_000)?.as_deref(), Some(replacement.as_slice()));
        Ok(())
    }

    #[test]
    fn random_insertion_order_preserves_order_and_values() -> crate::error::Result<()> {
        let mut tree = IncrementalBtree::new(InMemoryPageStore::new(256));
        let mut expected = BTreeMap::new();
        let mut state = 0x1234_5678_9abc_def0_u64;
        for index in 0..2_000_u64 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = state % 100_000;
            let value = format!("mixed-{index}").into_bytes();
            let previous = tree.insert(key, value.clone())?;
            assert_eq!(previous, expected.insert(key, value));
        }
        assert_eq!(all_entries(&tree), expected.into_iter().collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn overflow_values_round_trip_replace_and_reopen() -> crate::error::Result<()> {
        let mut tree = IncrementalBtree::new(InMemoryPageStore::new(256));
        let large = vec![b'x'; 200];
        assert_eq!(tree.insert(1, large.clone())?, None);
        assert_eq!(tree.get(1)?.as_deref(), Some(large.as_slice()));

        let larger = vec![b'y'; 300];
        assert_eq!(tree.insert(1, larger.clone())?, Some(large));
        assert_eq!(tree.get(1)?, Some(larger.clone()));

        let small = b"small".to_vec();
        assert_eq!(tree.insert(1, small.clone())?, Some(larger));
        assert_eq!(tree.get(1)?, Some(small));

        let mut bulk = super::super::write::Btree::new(InMemoryPageStore::new(256));
        let big = vec![b'z'; 400];
        bulk.insert(7, big.clone())?;
        let (store, root) = bulk.into_parts();
        let mut reopened = IncrementalBtree::with_root(store, root);
        assert_eq!(reopened.get(7)?, Some(big.clone()));
        let replacement = vec![b'q'; 500];
        assert_eq!(reopened.insert(7, replacement.clone())?, Some(big));
        assert_eq!(reopened.get(7)?, Some(replacement.clone()));
        assert_eq!(all_entries(&reopened), vec![(7, replacement)]);
        Ok(())
    }

    #[test]
    fn bulk_built_pages_can_be_reopened_for_incremental_inserts() -> crate::error::Result<()> {
        let mut bulk = super::super::write::Btree::new(InMemoryPageStore::new(256));
        let mut expected = BTreeMap::new();
        for key in 0..500_u64 {
            let value = format!("bulk-{key}").into_bytes();
            bulk.insert(key, value.clone())?;
            expected.insert(key, value);
        }
        let (store, root) = bulk.into_parts();
        let mut tree = IncrementalBtree::with_root(store, root);
        for key in 500..700_u64 {
            let value = format!("bulk-{key}").into_bytes();
            tree.insert(key, value.clone())?;
            expected.insert(key, value);
        }
        for (key, value) in &expected {
            assert_eq!(tree.get(*key)?.as_deref(), Some(value.as_slice()));
        }
        assert_eq!(all_entries(&tree), expected.into_iter().collect::<Vec<_>>());
        Ok(())
    }
}
