//! Streaming result cursor for bounded-memory query iteration.

use std::collections::BTreeSet;
use std::sync::Arc;

use smallvec::SmallVec;

use crate::error::{DbError, Result};
use crate::exec::{
    QueryResult, QueryRow, SnapshotPageStore, StoredRow, TableData, TablePageManifest,
    TableRowSource, decode_table_payload_rows, read_table_page_manifest_from_state,
};
use crate::record::overflow::read_overflow;
use crate::record::value::Value;
use crate::sql::ast::{Expr, FromItem, Query, QueryBody, Select, SelectItem, Statement};
use crate::storage::PagerHandle;
use crate::wal::WalHandle;
use crate::wal::reader_registry::ReaderGuard;

use super::{Db, PreparedStatement};

/// A forward-only query result cursor supporting bounded row fetching.
///
/// For plain single-table scans (with optional column projections, `LIMIT`,
/// and `OFFSET`), `QueryCursor` holds a WAL snapshot reader and streams rows
/// lazily—one on-disk chunk at a time for paged tables, or directly from the
/// resident table slice without materializing a full [`QueryResult`].
///
/// Queries that inherently require full materialization (such as joins,
/// `GROUP BY`, `ORDER BY`, CTEs, or writes) transparently fall back to a
/// materialized cursor over the [`QueryResult`] so callers use one API.
///
/// Dropping the cursor early immediately releases its snapshot reader,
/// allowing checkpoints and WAL truncation to proceed.
#[derive(Debug)]
pub struct QueryCursor {
    columns: Arc<[String]>,
    affected_rows: u64,
    state: CursorState,
}

#[derive(Debug)]
enum CursorState {
    PagedScan {
        pager: PagerHandle,
        wal: WalHandle,
        snapshot_reader: Option<ReaderGuard>,
        snapshot_lsn: u64,
        manifest: Arc<TablePageManifest>,
        tombstoned_table: Arc<BTreeSet<i64>>,
        chunk_index: usize,
        chunk_rows: Vec<StoredRow>,
        chunk_pos: usize,
        projection: Vec<usize>,
        remaining_offset: u64,
        remaining_limit: Option<u64>,
        done: bool,
    },
    ResidentScan {
        data: Arc<TableData>,
        snapshot_reader: Option<ReaderGuard>,
        row_index: usize,
        projection: Vec<usize>,
        remaining_offset: u64,
        remaining_limit: Option<u64>,
        done: bool,
    },
    Materialized {
        rows: std::vec::IntoIter<QueryRow>,
    },
}

struct PlainScanPlan {
    table_name: String,
    columns: Arc<[String]>,
    projection: Vec<usize>,
    offset: u64,
    limit: Option<u64>,
}

impl QueryCursor {
    /// Wraps a fully materialized [`QueryResult`] as a cursor.
    #[must_use]
    pub fn from_result(result: QueryResult) -> Self {
        let affected_rows = result.affected_rows();
        let (columns, rows) = result.into_columns_and_rows();
        Self {
            columns: Arc::from(columns),
            affected_rows,
            state: CursorState::Materialized {
                rows: rows.into_iter(),
            },
        }
    }

    /// Returns the result column names in projection order.
    #[must_use]
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Returns the affected row count reported for non-streaming/DML results.
    #[must_use]
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

    /// Returns `true` when this cursor streams rows lazily instead of wrapping
    /// a pre-materialized [`QueryResult`].
    #[must_use]
    pub fn is_streaming(&self) -> bool {
        !matches!(self.state, CursorState::Materialized { .. })
    }

    /// Advances the cursor by one row, returning `Ok(None)` when exhausted.
    pub fn next_row(&mut self) -> Result<Option<QueryRow>> {
        match &mut self.state {
            CursorState::Materialized { rows } => Ok(rows.next()),
            CursorState::ResidentScan {
                data,
                snapshot_reader,
                row_index,
                projection,
                remaining_offset,
                remaining_limit,
                done,
            } => {
                if *done {
                    return Ok(None);
                }
                if matches!(remaining_limit, Some(0)) {
                    *done = true;
                    *snapshot_reader = None;
                    return Ok(None);
                }
                let has_tombstones = data.has_tombstoned_rows();
                while let Some(stored) = data.rows.get(*row_index) {
                    *row_index += 1;
                    if has_tombstones && data.is_row_tombstoned(stored.row_id) {
                        continue;
                    }
                    if *remaining_offset > 0 {
                        *remaining_offset -= 1;
                        continue;
                    }
                    if let Some(limit) = remaining_limit.as_mut() {
                        *limit -= 1;
                        if *limit == 0 {
                            *done = true;
                            *snapshot_reader = None;
                        }
                    }
                    return Ok(Some(project_stored_row(stored, projection)?));
                }
                *done = true;
                *snapshot_reader = None;
                Ok(None)
            }
            CursorState::PagedScan {
                pager,
                wal,
                snapshot_reader,
                snapshot_lsn,
                manifest,
                tombstoned_table,
                chunk_index,
                chunk_rows,
                chunk_pos,
                projection,
                remaining_offset,
                remaining_limit,
                done,
            } => {
                if *done {
                    return Ok(None);
                }
                if matches!(remaining_limit, Some(0)) {
                    *done = true;
                    *snapshot_reader = None;
                    chunk_rows.clear();
                    return Ok(None);
                }
                loop {
                    while let Some(stored) = chunk_rows.get(*chunk_pos) {
                        *chunk_pos += 1;
                        let current_chunk_tombstones =
                            &manifest.chunks[*chunk_index - 1].tombstoned_row_ids;
                        if (!tombstoned_table.is_empty()
                            && tombstoned_table.contains(&stored.row_id))
                            || (!current_chunk_tombstones.is_empty()
                                && current_chunk_tombstones.contains(&stored.row_id))
                        {
                            continue;
                        }
                        if *remaining_offset > 0 {
                            *remaining_offset -= 1;
                            continue;
                        }
                        if let Some(limit) = remaining_limit.as_mut() {
                            *limit -= 1;
                            if *limit == 0 {
                                *done = true;
                                *snapshot_reader = None;
                            }
                        }
                        let row = project_stored_row(stored, projection)?;
                        if *done {
                            chunk_rows.clear();
                        }
                        return Ok(Some(row));
                    }

                    chunk_rows.clear();
                    *chunk_pos = 0;

                    if *chunk_index >= manifest.chunks.len() {
                        *done = true;
                        *snapshot_reader = None;
                        return Ok(None);
                    }

                    let chunk = &manifest.chunks[*chunk_index];
                    *chunk_index += 1;
                    if chunk.row_count == 0 || chunk.tombstoned_row_ids.len() >= chunk.row_count {
                        continue;
                    }
                    let decoded = if !chunk.payload.is_empty() {
                        decode_table_payload_rows(chunk.payload.as_slice())?
                    } else if chunk.pointer.head_page_id != 0 && chunk.pointer.logical_len > 0 {
                        let store = SnapshotPageStore {
                            pager,
                            wal,
                            snapshot_lsn: *snapshot_lsn,
                        };
                        let payload = read_overflow(&store, chunk.pointer)?;
                        decode_table_payload_rows(&payload)?
                    } else {
                        continue;
                    };
                    *chunk_rows = decoded;
                }
            }
        }
    }

    /// Fetches up to `max_rows` rows from the cursor in bounded memory.
    pub fn fetch_chunk(&mut self, max_rows: usize) -> Result<Vec<QueryRow>> {
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(max_rows.min(1024));
        for _ in 0..max_rows {
            match self.next_row()? {
                Some(row) => out.push(row),
                None => break,
            }
        }
        Ok(out)
    }
}

impl Iterator for QueryCursor {
    type Item = Result<QueryRow>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_row().transpose()
    }
}

fn project_stored_row(stored: &StoredRow, projection: &[usize]) -> Result<QueryRow> {
    let mut values = SmallVec::with_capacity(projection.len());
    for &col_idx in projection {
        let value = stored.values.get(col_idx).ok_or_else(|| {
            DbError::internal("streaming cursor projection index exceeds row width")
        })?;
        values.push(value.clone());
    }
    Ok(QueryRow::from_small_values(values))
}

fn eval_literal_u64(expr: &Expr) -> Option<u64> {
    match expr {
        Expr::Literal(Value::Int64(v)) if *v >= 0 => Some(*v as u64),
        _ => None,
    }
}

fn extract_plain_scan_plan(
    statement: &Statement,
    catalog: &crate::catalog::CatalogState,
) -> Option<PlainScanPlan> {
    let Statement::Query(Query {
        recursive,
        ctes,
        body:
            QueryBody::Select(Select {
                projection,
                from,
                filter,
                group_by,
                having,
                distinct,
                distinct_on,
            }),
        order_by,
        limit,
        offset,
    }) = statement
    else {
        return None;
    };

    if *recursive
        || !ctes.is_empty()
        || filter.is_some()
        || !group_by.is_empty()
        || having.is_some()
        || *distinct
        || !distinct_on.is_empty()
        || !order_by.is_empty()
        || from.len() != 1
    {
        return None;
    }

    // Fall back to the full executor when RLS or column masking tables exist.
    if catalog.table("__decentdb_policies").is_some() || catalog.table("__decentdb_masks").is_some()
    {
        return None;
    }

    let FromItem::Table { name, alias } = &from[0] else {
        return None;
    };
    let table_schema = catalog.table(name)?;
    if table_schema.temporary {
        return None;
    }
    if catalog.view(name).is_some() {
        return None;
    }
    let table_qualifier = alias.as_deref().unwrap_or(name.as_str());

    let limit_val = match limit {
        Some(expr) => Some(eval_literal_u64(expr)?),
        None => None,
    };
    let offset_val = match offset {
        Some(expr) => eval_literal_u64(expr)?,
        None => 0,
    };

    let mut out_columns = Vec::new();
    let mut out_projection = Vec::new();
    for item in projection {
        match item {
            SelectItem::Wildcard => {
                for (idx, col) in table_schema.columns.iter().enumerate() {
                    out_columns.push(col.name.clone());
                    out_projection.push(idx);
                }
            }
            SelectItem::QualifiedWildcard(qual) => {
                if !qual.eq_ignore_ascii_case(table_qualifier)
                    && !qual.eq_ignore_ascii_case(&table_schema.name)
                {
                    return None;
                }
                for (idx, col) in table_schema.columns.iter().enumerate() {
                    out_columns.push(col.name.clone());
                    out_projection.push(idx);
                }
            }
            SelectItem::Expr {
                expr: Expr::Column { table, column },
                alias: col_alias,
            } => {
                if let Some(qual) = table
                    && !qual.eq_ignore_ascii_case(table_qualifier)
                    && !qual.eq_ignore_ascii_case(&table_schema.name)
                {
                    return None;
                }
                let (idx, col) = table_schema
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, c)| c.name.eq_ignore_ascii_case(column))?;
                out_columns.push(col_alias.clone().unwrap_or_else(|| col.name.clone()));
                out_projection.push(idx);
            }
            SelectItem::Expr { .. } => return None,
        }
    }

    Some(PlainScanPlan {
        table_name: table_schema.name.clone(),
        columns: Arc::from(out_columns),
        projection: out_projection,
        offset: offset_val,
        limit: limit_val,
    })
}

impl Db {
    /// Executes `sql` and returns a forward-only [`QueryCursor`].
    ///
    /// For plain single-table scans, rows are streamed lazily under a WAL
    /// snapshot reader so memory stays bounded to a single chunk rather than
    /// the entire result set. Complex queries fall back to a materialized
    /// cursor over the [`QueryResult`].
    pub fn execute_cursor(&self, sql: &str, params: &[Value]) -> Result<QueryCursor> {
        let prepared = self.prepare(sql)?;
        prepared.execute_cursor(params)
    }

    pub(super) fn try_open_streaming_cursor(
        &self,
        statement: &Statement,
    ) -> Result<Option<QueryCursor>> {
        if self
            .inner
            .sql_txn_active
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(None);
        }
        let snapshot_reader = self.inner.wal.begin_reader_with_pager(&self.inner.pager)?;
        let snapshot_lsn = snapshot_reader.snapshot_lsn();
        self.refresh_engine_from_snapshot(snapshot_lsn)?;

        let (plan, persisted_state, resident_data, resident_manifest) = {
            let runtime = self
                .inner
                .engine
                .read()
                .map_err(|_| DbError::internal("engine runtime lock poisoned"))?;
            let Some(plan) = extract_plain_scan_plan(statement, runtime.catalog.as_ref()) else {
                return Ok(None);
            };
            let persisted = runtime.persisted_table_state(&plan.table_name);
            let (resident, manifest) = match runtime.tables.get(&plan.table_name) {
                Some(TableRowSource::Resident(data)) => (Some(Arc::clone(data)), None),
                Some(TableRowSource::Paged(manifest)) => (None, Some(Arc::clone(manifest))),
                None => (None, None),
            };
            (plan, persisted, resident, manifest)
        };

        if let Some(manifest) = resident_manifest {
            if manifest.chunks.iter().any(|c| c.overlay_pointer.is_some()) {
                return Ok(None);
            }
            let tombstoned_table = Arc::clone(&manifest.tombstoned_row_ids);
            return Ok(Some(QueryCursor {
                columns: plan.columns,
                affected_rows: 0,
                state: CursorState::PagedScan {
                    pager: self.inner.pager.clone(),
                    wal: self.inner.wal.clone(),
                    snapshot_reader: Some(snapshot_reader),
                    snapshot_lsn,
                    manifest,
                    tombstoned_table,
                    chunk_index: 0,
                    chunk_rows: Vec::new(),
                    chunk_pos: 0,
                    projection: plan.projection,
                    remaining_offset: plan.offset,
                    remaining_limit: plan.limit,
                    done: false,
                },
            }));
        }

        if let Some(data) = resident_data {
            return Ok(Some(QueryCursor {
                columns: plan.columns,
                affected_rows: 0,
                state: CursorState::ResidentScan {
                    data,
                    snapshot_reader: Some(snapshot_reader),
                    row_index: 0,
                    projection: plan.projection,
                    remaining_offset: plan.offset,
                    remaining_limit: plan.limit,
                    done: false,
                },
            }));
        }

        if let Some(state) = persisted_state
            && state.pointer.is_table_paged_manifest()
        {
            let store = SnapshotPageStore {
                pager: &self.inner.pager,
                wal: &self.inner.wal,
                snapshot_lsn,
            };
            let manifest = Arc::new(read_table_page_manifest_from_state(&store, state)?);
            if manifest.chunks.iter().any(|c| c.overlay_pointer.is_some()) {
                return Ok(None);
            }
            let tombstoned_table = Arc::clone(&manifest.tombstoned_row_ids);
            return Ok(Some(QueryCursor {
                columns: plan.columns,
                affected_rows: 0,
                state: CursorState::PagedScan {
                    pager: self.inner.pager.clone(),
                    wal: self.inner.wal.clone(),
                    snapshot_reader: Some(snapshot_reader),
                    snapshot_lsn,
                    manifest,
                    tombstoned_table,
                    chunk_index: 0,
                    chunk_rows: Vec::new(),
                    chunk_pos: 0,
                    projection: plan.projection,
                    remaining_offset: plan.offset,
                    remaining_limit: plan.limit,
                    done: false,
                },
            }));
        }

        Ok(None)
    }
}

impl PreparedStatement {
    /// Executes this prepared statement and returns a forward-only [`QueryCursor`].
    ///
    /// Streams rows lazily for eligible single-table scans; falls back to
    /// [`Self::execute`] wrapped as a materialized cursor otherwise.
    pub fn execute_cursor(&self, params: &[Value]) -> Result<QueryCursor> {
        if params.is_empty()
            && let Some(cursor) = self.db.try_open_streaming_cursor(self.statement.as_ref())?
        {
            return Ok(cursor);
        }
        Ok(QueryCursor::from_result(self.execute(params)?))
    }
}
