//! Bounded-memory external merge-sort builder for persisted secondary indexes.
//!
//! `CREATE INDEX` on a large paged table used to materialize every
//! `(key, row_id)` pair for the whole table in memory (and keep the resulting
//! runtime index resident afterwards). This module streams the persisted
//! paged rows, evaluates the index key and partial predicate through a
//! pre-parsed [`PreparedIndexKeyEval`], sorts bounded in-memory runs, spills
//! them to temporary files, and k-way merges the sorted runs directly into a
//! persisted index snapshot. Peak memory is bounded by the run budget instead
//! of the table size (DDB-114).

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use super::*;

/// In-memory run budget. Entries are `(encoded key, row id)` pairs plus the
/// owning `Vec` header, so the budget bounds the total spilled run buffer.
pub(crate) const INDEX_BUILD_RUN_BUDGET_BYTES: usize = 64 * 1024 * 1024;
const INDEX_BUILD_ENTRY_OVERHEAD_BYTES: usize = 32;

/// Appends one encoded index key to the bounded build buffer, spilling a
/// sorted run when the budget is reached.
fn push_build_entry(
    buffer: &mut Vec<(Vec<u8>, i64)>,
    buffer_bytes: &mut usize,
    runs: &mut RunFiles,
    encoded: Vec<u8>,
    row_id: i64,
    run_budget_bytes: usize,
) -> Result<()> {
    *buffer_bytes = buffer_bytes
        .saturating_add(encoded.len())
        .saturating_add(INDEX_BUILD_ENTRY_OVERHEAD_BYTES);
    buffer.push((encoded, row_id));
    if *buffer_bytes >= run_budget_bytes {
        runs.spill(buffer)?;
        *buffer_bytes = 0;
    }
    Ok(())
}

/// Evaluates one row through the generic prepared key evaluator.
#[allow(clippy::too_many_arguments)]
fn encode_evaluator_row(
    evaluator: &PreparedIndexKeyEval<'_>,
    runtime: &EngineRuntime,
    row_id: i64,
    values: &[Value],
    buffer: &mut Vec<(Vec<u8>, i64)>,
    buffer_bytes: &mut usize,
    runs: &mut RunFiles,
    run_budget_bytes: usize,
) -> Result<()> {
    if !evaluator.row_satisfies(runtime, values)? {
        return Ok(());
    }
    let Some(key) = evaluator.key(runtime, values)? else {
        return Ok(());
    };
    let encoded = snapshot_key_bytes(key)?;
    push_build_entry(
        buffer,
        buffer_bytes,
        runs,
        encoded,
        row_id,
        run_budget_bytes,
    )
}

/// Builds a native page-level secondary B+Tree (ADR 0236) from a table's
/// persisted paged state using the same bounded run/spill/merge machinery as
/// the chunk-snapshot builder.
pub(crate) fn build_native_secondary_btree_from_persisted_state<S: PageStore>(
    store: &mut S,
    runtime: &EngineRuntime,
    index: &IndexSchema,
    temp_dir: &Path,
    run_budget_bytes: usize,
) -> Result<(Option<PageId>, IndexStats)> {
    let table = runtime.catalog.table(&index.table_name).ok_or_else(|| {
        DbError::corruption(format!(
            "index {} references missing table {}",
            index.name, index.table_name
        ))
    })?;
    let Some(evaluator) = PreparedIndexKeyEval::new(index, table)? else {
        return Ok((
            None,
            IndexStats {
                entry_count: 0,
                distinct_key_count: 0,
            },
        ));
    };
    let projection = evaluator.needed_columns().to_vec();
    let mut runs = RunFiles::new(temp_dir, &index.name);
    let mut buffer: Vec<(Vec<u8>, i64)> = Vec::new();
    let mut buffer_bytes = 0usize;
    // Simple plain-column indexes without a predicate can encode their key
    // directly from stored row bytes, avoiding Value/string allocations on the
    // hot CREATE INDEX scan. Unsupported rows fall back per row.
    let key_span_indices: Option<Vec<usize>> = evaluator
        .plain_positions()
        .filter(|positions| {
            !evaluator.has_predicate() && (positions.len() == 1 || index.composite_key_v2)
        })
        .map(|positions| {
            positions
                .iter()
                .map(|position| projection.binary_search(position).unwrap_or(usize::MAX))
                .collect::<Vec<_>>()
        })
        .filter(|indices| indices.iter().all(|index| *index != usize::MAX));
    if let Some(source) = runtime.table_row_source(&index.table_name) {
        source.visit_projected_rows(&projection, |row_id, values| {
            let mut full = vec![Value::Null; table.columns.len()];
            for (&column_index, value) in projection.iter().zip(values) {
                if let Some(slot) = full.get_mut(column_index) {
                    *slot = value;
                }
            }
            encode_evaluator_row(
                &evaluator,
                runtime,
                row_id,
                &full,
                &mut buffer,
                &mut buffer_bytes,
                &mut runs,
                run_budget_bytes,
            )?;
            Ok(true)
        })?;
    } else {
        let state = runtime
            .persisted_table_state(&index.table_name)
            .ok_or_else(|| {
                DbError::internal(format!(
                    "index {} cannot be built externally: table {} has no persisted state",
                    index.name, index.table_name
                ))
            })?;
        if let Some(key_span_indices) = key_span_indices
            && state.pointer.is_table_paged_manifest()
        {
            let mut field_scratch = Vec::with_capacity(64);
            let mut fallback_values = Vec::with_capacity(table.columns.len());
            super::visit_paged_table_row_bytes(&*store, state, |row_id, row_bytes| {
                let mut encoded_key = Vec::with_capacity(48);
                let outcome = Row::encode_index_key_from_row_into(
                    row_bytes,
                    &projection,
                    &key_span_indices,
                    index.unique,
                    index.composite_key_v2,
                    &mut field_scratch,
                    &mut encoded_key,
                )?;
                match outcome {
                    crate::record::row::RowIndexKeyOutcome::Encoded => push_build_entry(
                        &mut buffer,
                        &mut buffer_bytes,
                        &mut runs,
                        encoded_key,
                        row_id,
                        run_budget_bytes,
                    ),
                    crate::record::row::RowIndexKeyOutcome::Skipped => Ok(()),
                    crate::record::row::RowIndexKeyOutcome::Fallback => {
                        drop(encoded_key);
                        Row::decode_projection_scatter_into::<
                            crate::storage::page::InMemoryPageStore,
                        >(
                            row_bytes,
                            None,
                            &projection,
                            table.columns.len(),
                            &mut fallback_values,
                        )?;
                        encode_evaluator_row(
                            &evaluator,
                            runtime,
                            row_id,
                            &fallback_values,
                            &mut buffer,
                            &mut buffer_bytes,
                            &mut runs,
                            run_budget_bytes,
                        )
                    }
                }
            })?;
        } else {
            visit_persisted_table_rows_projected(
                &*store,
                state,
                table.columns.len(),
                &projection,
                |row_id, values| {
                    encode_evaluator_row(
                        &evaluator,
                        runtime,
                        row_id,
                        values,
                        &mut buffer,
                        &mut buffer_bytes,
                        &mut runs,
                        run_budget_bytes,
                    )
                },
            )?;
        }
    }
    let mut tree = crate::btree::secondary::SecondaryBtree::new(store);
    let mut entry_count = 0_i64;
    let mut distinct_key_count = 0_i64;
    if runs.is_empty() {
        let mut entries = Vec::with_capacity(buffer.len());
        for (key, row_id) in buffer {
            if !crate::btree::secondary::secondary_row_id_supported(row_id) {
                return Err(DbError::constraint(
                    "row id exceeds the native secondary B+Tree row-id range",
                ));
            }
            entry_count = entry_count.saturating_add(1);
            entries.push(crate::btree::secondary::secondary_entry_key_from_vec(
                key, row_id,
            ));
        }
        // Sorting completed entry keys compares the row-id suffix in the same
        // memcmp as the index key, avoiding a tuple comparator and row-id
        // branch on every comparison.
        entries.sort_unstable();
        let mut previous_index_key = Vec::new();
        let mut have_previous_index_key = false;
        for entry in &entries {
            let index_key = crate::btree::secondary::secondary_index_key(entry);
            let new_distinct =
                !have_previous_index_key || previous_index_key.as_slice() != index_key;
            if new_distinct {
                distinct_key_count = distinct_key_count.saturating_add(1);
                previous_index_key.clear();
                previous_index_key.extend_from_slice(index_key);
                have_previous_index_key = true;
            }
            if index.unique && !new_distinct {
                return Err(DbError::corruption(format!(
                    "unique index {} contains duplicate keys",
                    index.name
                )));
            }
        }
        tree.bulk_build(entries.into_iter().map(Ok))?;
    } else {
        let mut previous_key = Vec::new();
        let mut have_previous_key = false;
        let mut checked = |index: &IndexSchema, entry: Result<(Vec<u8>, i64)>| -> Result<Vec<u8>> {
            let (key, row_id) = entry?;
            entry_count = entry_count.saturating_add(1);
            let new_distinct = !have_previous_key || previous_key.as_slice() != key.as_slice();
            if new_distinct {
                distinct_key_count = distinct_key_count.saturating_add(1);
                previous_key.clear();
                previous_key.extend_from_slice(&key);
                have_previous_key = true;
            }
            if index.unique && !new_distinct {
                return Err(DbError::corruption(format!(
                    "unique index {} contains duplicate keys",
                    index.name
                )));
            }
            if !crate::btree::secondary::secondary_row_id_supported(row_id) {
                return Err(DbError::constraint(
                    "row id exceeds the native secondary B+Tree row-id range",
                ));
            }
            // The raw-row fast path already allocates each key with spare
            // capacity, so appending the row-id suffix in place avoids an extra
            // allocation and copy per entry.
            let entry_key = crate::btree::secondary::secondary_entry_key_from_vec(key, row_id);
            Ok(entry_key)
        };
        runs.spill(&mut buffer)?;
        let merged = MergeIterator::new(runs.open()?)?;
        tree.bulk_build(merged.map(|entry| checked(index, entry)))?;
    }
    Ok((
        tree.root_page_id(),
        IndexStats {
            entry_count,
            distinct_key_count,
        },
    ))
}

/// Encodes a runtime key into the byte form stored in snapshot chunks.
/// Consumes the key so an encoded key can reuse its inline buffer.
fn snapshot_key_bytes(key: RuntimeBtreeKey) -> Result<Vec<u8>> {
    match key {
        RuntimeBtreeKey::Int64(value) => {
            Ok(encode_runtime_index_key(&Value::Int64(value))?.into_vec())
        }
        RuntimeBtreeKey::Uuid(value) => {
            Ok(encode_runtime_index_key(&Value::Uuid(value))?.into_vec())
        }
        RuntimeBtreeKey::Encoded(key) => Ok(key.into_vec()),
    }
}

/// Temporary sorted runs for one index build. Files are removed on drop in all
/// normal and error paths; a process crash can leave them behind in the
/// configured temp directory, where they are inert.
struct RunFiles {
    base: PathBuf,
    paths: Vec<PathBuf>,
    next: usize,
}

impl RunFiles {
    fn new(temp_dir: &Path, index_name: &str) -> Self {
        let safe_name: String = index_name
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() || character == '_' {
                    character
                } else {
                    '_'
                }
            })
            .collect();
        let base = temp_dir.join(format!(
            "ddb-index-build-{}-{safe_name}",
            std::process::id()
        ));
        Self {
            base,
            paths: Vec::new(),
            next: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    fn spill(&mut self, entries: &mut Vec<(Vec<u8>, i64)>) -> Result<()> {
        entries.sort_unstable_by(|left, right| {
            left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1))
        });
        let path = self.base.with_extension(format!("run{}", self.next));
        self.next += 1;
        let open = || OpenOptions::new().write(true).create_new(true).open(&path);
        let file = match open() {
            Ok(file) => file,
            // A crashed build can leave a same-named file behind after PID
            // reuse; it is never a live build's file, so replace it.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let _ = std::fs::remove_file(&path);
                open().map_err(|error| {
                    DbError::internal(format!(
                        "failed to create index build spill file {}: {error}",
                        path.display()
                    ))
                })?
            }
            Err(error) => {
                return Err(DbError::internal(format!(
                    "failed to create index build spill file {}: {error}",
                    path.display()
                )));
            }
        };
        let mut writer = BufWriter::new(file);
        for (key, row_id) in entries.iter() {
            write_run_record(&mut writer, key, *row_id).map_err(|error| {
                DbError::internal(format!(
                    "failed to write index build spill file {}: {error}",
                    path.display()
                ))
            })?;
        }
        writer.flush().map_err(|error| {
            DbError::internal(format!(
                "failed to flush index build spill file {}: {error}",
                path.display()
            ))
        })?;
        self.paths.push(path);
        entries.clear();
        Ok(())
    }

    fn open(&mut self) -> Result<Vec<BufReader<File>>> {
        let mut readers = Vec::with_capacity(self.paths.len());
        for path in &self.paths {
            let file = File::open(path).map_err(|error| {
                DbError::internal(format!(
                    "failed to open index build spill file {}: {error}",
                    path.display()
                ))
            })?;
            readers.push(BufReader::new(file));
        }
        Ok(readers)
    }
}

impl Drop for RunFiles {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn write_run_record(writer: &mut impl Write, key: &[u8], row_id: i64) -> std::io::Result<()> {
    let key_len = u32::try_from(key.len()).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "index key too large")
    })?;
    writer.write_all(&key_len.to_le_bytes())?;
    writer.write_all(key)?;
    writer.write_all(&row_id.to_le_bytes())
}

fn read_run_record(reader: &mut impl Read) -> Result<Option<(Vec<u8>, i64)>> {
    let mut len_bytes = [0_u8; 4];
    let mut read = 0usize;
    while read < len_bytes.len() {
        match reader.read(&mut len_bytes[read..]) {
            Ok(0) if read == 0 => return Ok(None),
            Ok(0) => {
                return Err(DbError::corruption(
                    "truncated index build spill record length",
                ));
            }
            Ok(count) => read += count,
            Err(error) => {
                return Err(DbError::internal(format!(
                    "failed to read index build spill record: {error}"
                )));
            }
        }
    }
    let key_len = usize::try_from(u32::from_le_bytes(len_bytes))
        .map_err(|_| DbError::corruption("index build spill key length exceeds usize"))?;
    let mut key = vec![0_u8; key_len];
    reader.read_exact(&mut key).map_err(|error| {
        DbError::internal(format!("failed to read index build spill key: {error}"))
    })?;
    let mut row_bytes = [0_u8; 8];
    reader.read_exact(&mut row_bytes).map_err(|error| {
        DbError::internal(format!("failed to read index build spill row id: {error}"))
    })?;
    Ok(Some((key, i64::from_le_bytes(row_bytes))))
}

/// One head entry of a spilled run inside the k-way merge heap.
struct RunHead {
    key: Vec<u8>,
    row_id: i64,
    run: usize,
}

impl PartialEq for RunHead {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.row_id == other.row_id && self.run == other.run
    }
}

impl Eq for RunHead {}

impl PartialOrd for RunHead {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RunHead {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.row_id.cmp(&other.row_id))
            .then_with(|| self.run.cmp(&other.run))
    }
}

/// K-way merge over sorted spilled runs, yielding `(encoded key, row id)` in
/// ascending `(key, row id)` order.
struct MergeIterator {
    readers: Vec<BufReader<File>>,
    heap: BinaryHeap<Reverse<RunHead>>,
}

impl MergeIterator {
    fn new(mut readers: Vec<BufReader<File>>) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(readers.len());
        for (run, reader) in readers.iter_mut().enumerate() {
            if let Some((key, row_id)) = read_run_record(reader)? {
                heap.push(Reverse(RunHead { key, row_id, run }));
            }
        }
        Ok(Self { readers, heap })
    }
}

impl Iterator for MergeIterator {
    type Item = Result<(Vec<u8>, i64)>;

    fn next(&mut self) -> Option<Self::Item> {
        let Reverse(head) = self.heap.pop()?;
        let Some(reader) = self.readers.get_mut(head.run) else {
            return Some(Err(DbError::internal(
                "index build merge run index is invalid",
            )));
        };
        match read_run_record(reader) {
            Ok(Some((key, row_id))) => {
                self.heap.push(Reverse(RunHead {
                    key,
                    row_id,
                    run: head.run,
                }));
            }
            Ok(None) => {}
            Err(error) => return Some(Err(error)),
        }
        Some(Ok((head.key, head.row_id)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page::InMemoryPageStore;
    use tempfile::TempDir;

    #[test]
    fn spilled_runs_merge_in_key_and_row_order() {
        let dir = TempDir::new().expect("temp dir");
        let mut runs = RunFiles::new(dir.path(), "idx_test");
        let mut first = vec![(vec![3_u8], 10_i64), (vec![1], 30)];
        let mut second = vec![(vec![2_u8], 20_i64), (vec![1], 40)];
        let mut third = vec![(vec![1_u8], 5_i64), (vec![9], 1)];
        runs.spill(&mut first).expect("spill first");
        runs.spill(&mut second).expect("spill second");
        runs.spill(&mut third).expect("spill third");
        let merged = MergeIterator::new(runs.open().expect("open runs"))
            .expect("merge")
            .collect::<Result<Vec<_>>>()
            .expect("merge entries");
        assert_eq!(
            merged,
            vec![
                (vec![1_u8], 5_i64),
                (vec![1], 30),
                (vec![1], 40),
                (vec![2], 20),
                (vec![3], 10),
                (vec![9], 1),
            ]
        );
    }

    #[test]
    fn chunk_snapshot_writer_builds_a_searchable_snapshot() {
        let mut store = InMemoryPageStore::new(4096);
        let key = |value: i64| {
            encode_runtime_index_key(&Value::Int64(value))
                .expect("key")
                .to_vec()
        };
        let root = {
            let mut writer = persisted_indexes::IndexSnapshotWriter::new(&mut store);
            writer.append(key(1), vec![1, 4]).expect("append key one");
            writer.append(key(2), vec![2]).expect("append key two");
            writer.finish("t", "idx_test", 3, 0, 7).expect("finish")
        };
        let key_one = key(1);
        assert_eq!(
            persisted_indexes::lookup_index_row_ids(&store, root, key_one.as_slice())
                .expect("lookup key one"),
            vec![1, 4]
        );
        let key_two = key(2);
        assert_eq!(
            persisted_indexes::lookup_index_row_ids(&store, root, key_two.as_slice())
                .expect("lookup key two"),
            vec![2]
        );
        assert!(
            persisted_indexes::lookup_index_row_ids(&store, root, &key(3))
                .expect("missing lookup")
                .is_empty()
        );
    }
}
