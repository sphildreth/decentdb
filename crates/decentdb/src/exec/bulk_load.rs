//! Bulk-load helpers.

use std::collections::BTreeSet;

use crate::catalog::TriggerEvent;
use crate::error::{DbError, Result};
use crate::record::value::Value;

use super::{BulkLoadOptions, EngineRuntime, StoredRow};

impl EngineRuntime {
    /// Stage one bounded batch for `Db::begin_bulk_load`.
    ///
    /// Rows are validated and encoded into paged chunks; no existing table
    /// chunk is read here. The staged chunks are appended to the persisted
    /// manifest during the next commit (see `persist_to_db`).
    pub(crate) fn validate_streaming_bulk_table(&self, table_name: &str) -> Result<()> {
        let table = self
            .catalog
            .tables
            .get(table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        if self.catalog.view(table_name).is_some() {
            return Err(DbError::sql("bulk load targets must be base tables"));
        }
        if self.catalog.indexes.values().any(|index| {
            crate::catalog::identifiers_equal(&index.table_name, table_name)
                && !index.columns.iter().all(|index_column| {
                    index_column.column_name.as_deref().is_some_and(|column| {
                        table
                            .primary_key_columns
                            .iter()
                            .any(|pk| crate::catalog::identifiers_equal(pk, column))
                    })
                })
        }) {
            return Err(DbError::sql(
                "streaming bulk load requires a table without secondary indexes; drop indexes first and recreate them after the load",
            ));
        }
        if !table.foreign_keys.is_empty()
            || !table.checks.is_empty()
            || table
                .columns
                .iter()
                .any(|column| column.generated_sql.is_some())
            || self
                .catalog
                .triggers
                .values()
                .any(|trigger| crate::catalog::identifiers_equal(&trigger.target_name, table_name))
        {
            return Err(DbError::sql(
                "streaming bulk load does not support foreign keys, CHECK constraints, triggers, or generated columns",
            ));
        }
        Ok(())
    }

    pub(crate) fn stage_streaming_bulk_rows(
        &mut self,
        table_name: &str,
        columns: &[String],
        rows: &[Vec<Value>],
        page_size: u32,
    ) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let table = self
            .catalog
            .tables
            .get(table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        if self.catalog.view(table_name).is_some() {
            return Err(DbError::sql("bulk load targets must be base tables"));
        }
        if self.catalog.indexes.values().any(|index| {
            crate::catalog::identifiers_equal(&index.table_name, table_name)
                && !index.columns.iter().all(|index_column| {
                    index_column.column_name.as_deref().is_some_and(|column| {
                        table
                            .primary_key_columns
                            .iter()
                            .any(|pk| crate::catalog::identifiers_equal(pk, column))
                    })
                })
        }) {
            return Err(DbError::sql(
                "streaming bulk load requires a table without secondary indexes; drop indexes first and recreate them after the load",
            ));
        }
        if !table.foreign_keys.is_empty()
            || !table.checks.is_empty()
            || table
                .columns
                .iter()
                .any(|column| column.generated_sql.is_some())
            || self
                .catalog
                .triggers
                .values()
                .any(|trigger| crate::catalog::identifiers_equal(&trigger.target_name, table_name))
        {
            return Err(DbError::sql(
                "streaming bulk load does not support foreign keys, CHECK constraints, triggers, or generated columns",
            ));
        }
        if self
            .tables
            .get(table_name)
            .is_some_and(|source| source.row_count() > 0)
        {
            return Err(DbError::sql(
                "streaming bulk load requires the target table to be empty or deferred",
            ));
        }
        let mut staged_table = table;
        let mut seen_row_ids = BTreeSet::new();
        let mut stored_rows = Vec::with_capacity(rows.len());
        for source_row in rows {
            let candidate = super::dml::build_insert_row_values(
                self,
                &mut staged_table,
                columns,
                source_row,
                &[],
            )?;
            self.validate_row(table_name, &candidate, None, &[])?;
            let row_id = super::dml::primary_row_id(&staged_table, &candidate)
                .unwrap_or(staged_table.next_row_id);
            if super::dml::primary_row_id(&staged_table, &candidate).is_none() {
                staged_table.next_row_id = staged_table.next_row_id.saturating_add(1);
            }
            if !seen_row_ids.insert(row_id) {
                return Err(DbError::constraint(format!(
                    "streaming bulk load received duplicate row id {row_id} for table {table_name}"
                )));
            }
            if row_id < 0 {
                return Err(DbError::constraint(
                    "streaming bulk load row ids must be non-negative",
                ));
            }
            stored_rows.push(StoredRow {
                row_id,
                values: candidate,
            });
        }
        self.catalog_mut()
            .tables
            .get_mut(table_name)
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?
            .next_row_id = staged_table.next_row_id;
        if self.tables.contains_key(table_name) {
            self.tables_mut().remove(table_name);
        }
        self.dirty_tables_mut().remove(table_name);
        self.deferred_tables_mut().insert(table_name.to_string());
        let chunks =
            crate::exec::codec::encode_paged_table_chunks_from_rows(&stored_rows, page_size)?;
        let entry = self
            .pending_bulk_chunks
            .entry(table_name.to_string())
            .or_default();
        entry.chunks.extend(chunks);
        entry.rows += stored_rows.len();
        Ok(stored_rows.len() as u64)
    }
}

impl EngineRuntime {
    pub(crate) fn bulk_load_rows(
        &mut self,
        table_name: &str,
        columns: &[&str],
        rows: &[Vec<Value>],
        _options: BulkLoadOptions,
        page_size: u32,
    ) -> Result<u64> {
        if self.catalog.view(table_name).is_some() {
            return Err(DbError::sql("bulk load targets must be base tables"));
        }

        let column_names = columns
            .iter()
            .map(|column| (*column).to_string())
            .collect::<Vec<_>>();
        let mut staged_table = self
            .catalog
            .tables
            .get(table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        let mut affected_rows = 0_u64;
        for source_row in rows {
            let candidate = super::dml::build_insert_row_values(
                self,
                &mut staged_table,
                &column_names,
                source_row,
                &[],
            )?;
            self.catalog_mut()
                .tables
                .get_mut(table_name)
                .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?
                .next_row_id = staged_table.next_row_id;
            self.validate_row(table_name, &candidate, None, &[])?;
            let row_id = super::dml::primary_row_id(
                self.catalog
                    .tables
                    .get(table_name)
                    .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?,
                &candidate,
            )
            .unwrap_or_else(|| super::dml::next_row_id(self, table_name));
            staged_table.next_row_id = self
                .catalog
                .tables
                .get(table_name)
                .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?
                .next_row_id;
            let stored_row = StoredRow {
                row_id,
                values: candidate,
            };
            let index_updates =
                self.prepare_insert_index_updates(table_name, &stored_row, page_size)?;
            self.append_stored_row_to_table_row_source(table_name, &stored_row, page_size)?;
            self.apply_insert_index_updates(index_updates)?;
            self.mark_table_row_appended(table_name);
            affected_rows += 1;
        }
        self.execute_after_triggers(
            table_name,
            TriggerEvent::Insert,
            affected_rows as usize,
            page_size,
        )?;
        Ok(affected_rows)
    }
}
