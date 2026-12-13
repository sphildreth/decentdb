//! Cold full-text search against a persisted search snapshot (ADR 0235).
//!
//! The runtime fast path requires a resident table row source and a
//! materialized inverted index. On a cold, deferred database neither exists;
//! this path executes a postings-resolvable `fulltext_match(...) + bm25(...)`
//! query directly from the persisted snapshot and fetches only the top-k rows.

use std::collections::BTreeMap;

use super::*;
use crate::exec::{
    FulltextProjection, QueryRow, SnapshotPageStore, read_deferred_stored_row_by_id,
    search_snapshots,
};
use crate::sql::ast::Query;

impl Db {
    pub(crate) fn try_execute_persisted_fulltext_top_k(
        &self,
        runtime: &EngineRuntime,
        query: &Query,
        params: &[Value],
        snapshot_lsn: u64,
    ) -> Result<Option<QueryResult>> {
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        let ctes = BTreeMap::new();
        let Some(plan) = runtime.analyze_fulltext_top_k_plan(
            select,
            &query.order_by,
            query.limit.as_ref(),
            query.offset.as_ref(),
            params,
            &ctes,
        )?
        else {
            return Ok(None);
        };
        // Resident tables keep the runtime index fast path.
        if runtime.table_row_source(&plan.table_name).is_some() {
            return Ok(None);
        }
        let Some(state) = runtime.persisted_table_state(&plan.table_name) else {
            return Ok(None);
        };
        let Some(root_page_id) = runtime.catalog.index_roots.get(&plan.index_name).copied() else {
            return Ok(None);
        };
        let store = SnapshotPageStore {
            pager: &self.inner.pager,
            wal: &self.inner.wal,
            snapshot_lsn,
        };
        let Some(hits) = search_snapshots::persisted_fulltext_search(
            &store,
            root_page_id,
            state,
            &plan.table_name,
            &plan.query_text,
            plan.limit,
        )?
        else {
            return Ok(None);
        };
        let Some(table_schema) = runtime.catalog.table(&plan.table_name) else {
            return Ok(None);
        };
        let mut rows = Vec::with_capacity(hits.len());
        for hit in hits {
            let Ok(row_id) = i64::try_from(hit.row_id) else {
                continue;
            };
            let Some(stored) = read_deferred_stored_row_by_id(
                &store,
                state,
                table_schema,
                row_id,
                self.inner.config.persistent_pk_index,
                None,
            )?
            else {
                continue;
            };
            let mut values = Vec::with_capacity(plan.projections.len());
            for projection in &plan.projections {
                match projection {
                    FulltextProjection::Column(index) => {
                        let Some(value) = stored.values.get(*index) else {
                            return Err(DbError::internal(
                                "fulltext persisted path projection index is out of bounds",
                            ));
                        };
                        values.push(value.clone());
                    }
                    FulltextProjection::Score => values.push(Value::Float64(hit.score)),
                }
            }
            rows.push(QueryRow::new(values));
        }
        crate::exec::record_execution_path("fast-path persisted_fulltext_bm25");
        Ok(Some(QueryResult::with_rows(
            plan.column_names.clone(),
            rows,
        )))
    }
}
