//! DML execution helpers.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;

use smallvec::SmallVec;

use crate::catalog::{
    ColumnType, ForeignKeyAction, ForeignKeyConstraint, IndexKind, IndexSchema, TableSchema,
    TriggerEvent, identifiers_equal,
};
use crate::error::{DbError, Result};
use crate::record::key::{RuntimeEncodedKey, encode_index_key, encode_runtime_index_key};
use crate::record::row::{Row, RowFieldSpan, RowIndexKeyOutcome};
use crate::record::value::Value;
use crate::sql::ast::{
    Assignment, BinaryOp, ConflictAction, ConflictTarget, DeleteStatement, Expr, InsertSource,
    InsertStatement, SelectItem, UpdateStatement,
};
use crate::sql::parser::parse_expression_sql;
use crate::sync::{self, SyncOperation};

use super::row::{ColumnBinding, Dataset, QueryResult, QueryRow};
use super::{
    EngineRuntime, PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD, PreparedTablePageAppend,
    RuntimeBtreeKey, RuntimeIndex, RuntimeRowIdSet, StoredRow, TablePageManifest, TableRowRef,
    TableRowSource, compare_values, compute_index_key_with_predicate, compute_index_values,
    covering_payload_values_for_row, encode_composite_index_key_for_index,
    generated_columns_are_stored, infer_expr_name, plain_single_text_index_column_position,
    row_satisfies_index_predicate, row_satisfies_index_predicate_with_expr,
    spatial_index_value_for_row, table_row_dataset,
};

#[cfg(test)]
thread_local! {
    static PREPARED_UNCONDITIONAL_INDEX_FAST_PATH_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_prepared_unconditional_index_fast_path_count() {
    PREPARED_UNCONDITIONAL_INDEX_FAST_PATH_COUNT.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn prepared_unconditional_index_fast_path_count() -> u64 {
    PREPARED_UNCONDITIONAL_INDEX_FAST_PATH_COUNT.with(std::cell::Cell::get)
}

#[cfg(test)]
thread_local! {
    static BUFFERED_PAGED_INSERT_ROW_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_buffered_paged_insert_row_count() {
    BUFFERED_PAGED_INSERT_ROW_COUNT.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn buffered_paged_insert_row_count() -> u64 {
    BUFFERED_PAGED_INSERT_ROW_COUNT.with(std::cell::Cell::get)
}

#[derive(Clone, Debug)]
pub(crate) enum PreparedInsertValueSource {
    Literal(Value),
    Parameter(usize),
    Cast {
        source: Box<PreparedInsertValueSource>,
        target_type: ColumnType,
    },
    DefaultExpr(Expr),
    Null,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedBtreeIndex {
    pub(crate) name: String,
    pub(crate) column_indexes: Vec<usize>,
    pub(crate) int64_key: bool,
    pub(crate) uuid_key: bool,
    pub(crate) has_covering_payload: bool,
    pub(crate) covering_payload_column_indexes: Vec<usize>,
    pub(crate) nullable: bool,
    pub(crate) unique: bool,
    pub(crate) composite_key_v2: bool,
    pub(crate) predicate_expr: Option<Expr>,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedInsertColumn {
    pub(crate) name: String,
    pub(crate) column_type: ColumnType,
    pub(crate) auto_increment: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedRequiredColumn {
    pub(crate) index: usize,
    pub(crate) name: String,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedGeneratedColumn {
    pub(crate) index: usize,
    pub(crate) expr: Expr,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedForeignKey {
    pub(crate) child_column_indexes: Vec<usize>,
    pub(crate) parent_table_name: String,
    pub(crate) parent_index_name: String,
    pub(crate) parent_index_int64_key: bool,
}

#[derive(Clone, Debug)]
pub(crate) enum PreparedSimpleValueSource {
    Literal(Value),
    Parameter(usize),
    Cast {
        source: Box<PreparedSimpleValueSource>,
        target_type: ColumnType,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedSimpleInsert {
    pub(crate) table_name: String,
    pub(crate) catalog_table_name: Option<String>,
    pub(crate) row_source_dependency_tables: Vec<String>,
    pub(crate) columns: Vec<PreparedInsertColumn>,
    pub(crate) primary_auto_row_id_column_index: Option<usize>,
    pub(crate) value_sources: Vec<PreparedInsertValueSource>,
    pub(crate) required_columns: Vec<PreparedRequiredColumn>,
    pub(crate) check_exprs: Vec<Expr>,
    pub(crate) check_dataset: Dataset,
    pub(crate) generated_columns: Vec<PreparedGeneratedColumn>,
    pub(crate) foreign_keys: Vec<PreparedForeignKey>,
    pub(crate) unique_indexes: Vec<PreparedBtreeIndex>,
    pub(crate) insert_indexes: Vec<PreparedBtreeIndex>,
    pub(crate) use_generic_validation: bool,
    pub(crate) use_generic_index_updates: bool,
    pub(crate) direct_positional_param_count: Option<usize>,
    pub(crate) has_auto_increment: bool,
    pub(crate) compiled_index_state_epoch: u64,
}

struct PreparedInsertApplyOptions<'a> {
    preserve_stored_row: bool,
    update_catalog_next_row_id: bool,
    paged_append_scratch: Option<&'a mut Vec<u8>>,
    defer_dirty_mark: bool,
}

impl<'a> PreparedInsertApplyOptions<'a> {
    const fn update_catalog(preserve_stored_row: bool) -> Self {
        Self {
            preserve_stored_row,
            update_catalog_next_row_id: true,
            paged_append_scratch: None,
            defer_dirty_mark: false,
        }
    }

    const fn caller_tracks_next_row_id() -> Self {
        Self {
            preserve_stored_row: false,
            update_catalog_next_row_id: false,
            paged_append_scratch: None,
            defer_dirty_mark: false,
        }
    }

    fn caller_tracks_next_row_id_reusing(
        encoded_values: &'a mut Vec<u8>,
        defer_dirty_mark: bool,
    ) -> Self {
        Self {
            preserve_stored_row: false,
            update_catalog_next_row_id: false,
            paged_append_scratch: Some(encoded_values),
            defer_dirty_mark,
        }
    }
}

struct PreparedInsertApplyOutcome {
    affected_rows: u64,
    preserved_stored_row: Option<StoredRow>,
    next_row_id: i64,
    reusable_candidate: Option<Vec<Value>>,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedSimpleUpdate {
    pub(crate) table_name: String,
    pub(crate) lookup: PreparedSimpleUpdateLookup,
    pub(crate) assignments: Vec<PreparedSimpleUpdateAssignment>,
    pub(crate) indexes: Vec<PreparedBtreeIndex>,
    pub(crate) compiled_schema_cookie: u32,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedSimpleUpdateAssignment {
    pub(crate) column_name: String,
    pub(crate) column_index: usize,
    pub(crate) column_type: ColumnType,
    pub(crate) nullable: bool,
    pub(crate) value_source: PreparedSimpleValueSource,
}

struct RowIdNoopUpsertCandidate {
    row_id: i64,
    candidate: Vec<Value>,
}

#[derive(Clone, Debug)]
pub(crate) enum PreparedSimpleUpdateLookup {
    RowId(PreparedSimpleValueSource),
    UniqueIndex {
        index_name: String,
        value_source: PreparedSimpleValueSource,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum PreparedDeleteLookup {
    RowId(PreparedSimpleValueSource),
    RowIdRange {
        low_source: PreparedSimpleValueSource,
        high_source: PreparedSimpleValueSource,
    },
    Index {
        index_name: String,
        value_source: PreparedSimpleValueSource,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedSimpleDeleteRestrictChild {
    pub(crate) child_table_name: String,
    pub(crate) child_column_indexes: Vec<usize>,
    pub(crate) child_index_name: Option<String>,
    pub(crate) child_index_prefix_len: Option<usize>,
    pub(crate) parent_column_indexes: Vec<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedSimpleDelete {
    pub(crate) table_name: String,
    pub(crate) table: crate::catalog::TableSchema,
    pub(crate) indexes: Vec<crate::catalog::IndexSchema>,
    pub(crate) prepared_btree_indexes: Option<Vec<PreparedBtreeIndex>>,
    pub(crate) lookup: PreparedDeleteLookup,
    pub(crate) restrict_children: Vec<PreparedSimpleDeleteRestrictChild>,
    delete_children_by_table: DeleteChildrenByTable,
    pub(crate) table_indexes_by_table: TableIndexesByTable,
    delete_children: Vec<PreparedDeleteCascadeChild>,
    dependency_table_names: Vec<String>,
    pub(crate) compiled_schema_cookie: u32,
}

impl PreparedSimpleDelete {
    pub(crate) fn affected_table_names(&self) -> smallvec::SmallVec<[&str; 4]> {
        let mut table_names: smallvec::SmallVec<[&str; 4]> = smallvec::SmallVec::new();
        table_names.push(self.table.name.as_str());
        for dependency in &self.dependency_table_names {
            if !table_names
                .iter()
                .any(|name| identifiers_equal(name, dependency))
            {
                table_names.push(dependency.as_str());
            }
        }
        table_names
    }

    pub(crate) fn required_row_source_table_names(&self) -> smallvec::SmallVec<[&str; 4]> {
        let mut table_names: smallvec::SmallVec<[&str; 4]> = smallvec::SmallVec::new();
        table_names.push(self.table.name.as_str());
        if self.delete_children.is_empty() {
            for child in &self.restrict_children {
                if child.child_index_name.is_none()
                    && !table_names
                        .iter()
                        .any(|name| identifiers_equal(name, &child.child_table_name))
                {
                    table_names.push(child.child_table_name.as_str());
                }
            }
            return table_names;
        }
        for dependency in &self.dependency_table_names {
            if !table_names
                .iter()
                .any(|name| identifiers_equal(name, dependency))
            {
                table_names.push(dependency.as_str());
            }
        }
        table_names
    }

    pub(crate) fn child_index_hydration_targets(&self) -> smallvec::SmallVec<[(&str, &str); 4]> {
        let mut targets = smallvec::SmallVec::new();
        for child in &self.restrict_children {
            if let Some(index_name) = child.child_index_name.as_deref() {
                push_unique_child_index_hydration_target(
                    &mut targets,
                    child.child_table_name.as_str(),
                    index_name,
                );
            }
        }
        for child in &self.delete_children {
            if let Some(index_name) = child.child_index_name.as_deref() {
                push_unique_child_index_hydration_target(
                    &mut targets,
                    child.child_table.name.as_str(),
                    index_name,
                );
            }
        }
        for children in self.delete_children_by_table.values() {
            for child in children {
                if let Some(index_name) = child.child_index_name.as_deref() {
                    push_unique_child_index_hydration_target(
                        &mut targets,
                        child.child_table.name.as_str(),
                        index_name,
                    );
                }
            }
        }
        targets
    }
}

#[derive(Clone, Debug)]
struct PreparedDeleteCascadeChild {
    child_table: crate::catalog::TableSchema,
    foreign_key: ForeignKeyConstraint,
    parent_column_indexes: Vec<usize>,
    child_column_indexes: Vec<usize>,
    child_index_name: Option<String>,
    child_index_prefix_len: Option<usize>,
}

type DeleteChildrenByTable = BTreeMap<String, Vec<PreparedDeleteCascadeChild>>;
type TableIndexesByTable = BTreeMap<String, Vec<IndexSchema>>;

fn push_unique_child_index_hydration_target<'a>(
    targets: &mut smallvec::SmallVec<[(&'a str, &'a str); 4]>,
    table_name: &'a str,
    index_name: &'a str,
) {
    if targets.iter().any(|(existing_table, existing_index)| {
        identifiers_equal(existing_table, table_name)
            && identifiers_equal(existing_index, index_name)
    }) {
        return;
    }
    targets.push((table_name, index_name));
}

#[derive(Clone, Debug)]
struct PreparedIntArithmeticUpdate {
    column_index: usize,
    op: BinaryOp,
    delta_source: PreparedSimpleValueSource,
}

#[derive(Clone, Debug)]
struct PreparedBoolUpdate {
    column_index: usize,
    value_source: PreparedSimpleValueSource,
}

impl EngineRuntime {
    fn record_sync_update_for_row(
        &mut self,
        table: &crate::catalog::TableSchema,
        values: &[Value],
    ) {
        if !self.should_record_sync_mutation_for_table(table) {
            return;
        }
        let pk = sync::build_primary_key_json(table, values);
        let after = sync::build_after_json(table, values);
        self.record_sync_mutation(
            &table.name,
            SyncOperation::Update,
            pk,
            Some(after),
            self.catalog.schema_cookie,
        );
    }

    fn record_sync_delete_for_row(
        &mut self,
        table: &crate::catalog::TableSchema,
        values: &[Value],
    ) {
        if !self.should_record_sync_mutation_for_table(table) {
            return;
        }
        let pk = sync::build_primary_key_json(table, values);
        self.record_sync_mutation(
            &table.name,
            SyncOperation::Delete,
            pk,
            None,
            self.catalog.schema_cookie,
        );
    }

    pub(crate) fn can_execute_statement_in_state_without_clone(
        &self,
        statement: &crate::sql::ast::Statement,
    ) -> bool {
        match statement {
            crate::sql::ast::Statement::Insert(insert) => {
                self.can_execute_insert_in_state_without_clone(insert)
            }
            crate::sql::ast::Statement::Update(update) => {
                self.can_execute_update_in_state_without_clone(update)
            }
            crate::sql::ast::Statement::Delete(delete) => {
                self.can_execute_delete_in_state_without_clone(delete)
            }
            _ => false,
        }
    }

    /// Returns true when executing `statement` needs table row sources loaded.
    ///
    /// Catalog-only DDL (views, triggers, and drops that never read rows) can
    /// run directly against a runtime whose row sources are still deferred,
    /// avoiding an O(all rows) materialization before a catalog-only change.
    pub(crate) fn statement_requires_row_sources(statement: &crate::sql::ast::Statement) -> bool {
        match statement {
            // Views created with wildcard projections resolve their output
            // columns by executing the query body, which needs row data.
            crate::sql::ast::Statement::CreateView(view) => {
                super::views::try_resolve_query_column_names_syntactic(&view.query).is_none()
            }
            crate::sql::ast::Statement::DropView { .. }
            | crate::sql::ast::Statement::CreateTrigger(_)
            | crate::sql::ast::Statement::DropTrigger { .. }
            | crate::sql::ast::Statement::AlterViewRename { .. }
            | crate::sql::ast::Statement::DropIndex { .. }
            | crate::sql::ast::Statement::DropTable { .. } => false,
            _ => true,
        }
    }

    pub(crate) fn delete_row_source_dependency_tables(
        &self,
        statement: &DeleteStatement,
    ) -> Option<Vec<String>> {
        if self.visible_table_is_temporary(&statement.table_name) {
            return Some(Vec::new());
        }
        self.table_schema(&statement.table_name)?;
        Some(collect_delete_dependency_tables(
            self,
            &statement.table_name,
        ))
    }

    pub(crate) fn update_row_source_dependency_tables(
        &self,
        statement: &UpdateStatement,
    ) -> Option<Vec<String>> {
        if self.visible_table_is_temporary(&statement.table_name) {
            return Some(Vec::new());
        }
        let table = self.table_schema(&statement.table_name)?;
        let assignment_columns = statement
            .assignments
            .iter()
            .map(|assignment| {
                table
                    .columns
                    .iter()
                    .position(|column| column.name == assignment.column_name)
            })
            .collect::<Option<Vec<_>>>()?;
        let mut dependencies: Vec<String> = Vec::new();
        if assignment_targets_foreign_key_columns(table, &assignment_columns) {
            for parent in collect_updated_foreign_key_parent_tables(table, &assignment_columns) {
                if dependencies
                    .iter()
                    .any(|name| identifiers_equal(name, parent.as_str()))
                {
                    continue;
                }
                dependencies.push(parent);
            }
        }
        if assignment_targets_referenced_parent_key_columns(self, table, &assignment_columns) {
            for child in collect_direct_referencing_tables(self, &table.name) {
                if dependencies
                    .iter()
                    .any(|name| identifiers_equal(name, child.as_str()))
                {
                    continue;
                }
                dependencies.push(child);
            }
        }
        for foreign_key in &table.foreign_keys {
            if dependencies
                .iter()
                .any(|name| identifiers_equal(name, &foreign_key.referenced_table))
            {
                continue;
            }
            dependencies.push(foreign_key.referenced_table.clone());
        }
        Some(dependencies)
    }

    pub(crate) fn insert_row_source_dependency_tables(
        &self,
        statement: &InsertStatement,
    ) -> Option<Vec<String>> {
        if self.visible_table_is_temporary(&statement.table_name) {
            return Some(Vec::new());
        }
        let table = self.table_schema(&statement.table_name)?;
        let mut dependencies: Vec<String> = Vec::new();

        if let Some(ConflictAction::DoUpdate { assignments, .. }) = &statement.on_conflict {
            let assignment_columns = assignments
                .iter()
                .map(|assignment| {
                    table
                        .columns
                        .iter()
                        .position(|column| column.name == assignment.column_name)
                })
                .collect::<Option<Vec<_>>>()?;

            if assignment_targets_foreign_key_columns(table, &assignment_columns) {
                for parent in collect_updated_foreign_key_parent_tables(table, &assignment_columns)
                {
                    if dependencies
                        .iter()
                        .any(|name| identifiers_equal(name, parent.as_str()))
                    {
                        continue;
                    }
                    dependencies.push(parent);
                }
            }
            if assignment_targets_referenced_parent_key_columns(self, table, &assignment_columns) {
                for child in collect_direct_referencing_tables(self, &table.name) {
                    if dependencies
                        .iter()
                        .any(|name| identifiers_equal(name, child.as_str()))
                    {
                        continue;
                    }
                    dependencies.push(child);
                }
            }
        }

        for foreign_key in &table.foreign_keys {
            if dependencies
                .iter()
                .any(|name| identifiers_equal(name, &foreign_key.referenced_table))
            {
                continue;
            }
            dependencies.push(foreign_key.referenced_table.clone());
        }

        Some(dependencies)
    }

    fn can_execute_update_in_state_without_clone(&self, statement: &UpdateStatement) -> bool {
        if super::compat_schema_qualified_name(&statement.table_name)
            .0
            .is_some()
        {
            return false;
        }
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
            || self.visible_table_is_temporary(&statement.table_name)
        {
            return false;
        }
        if self.has_table_trigger(&statement.table_name, TriggerEvent::Update) {
            return false;
        }
        let Some(table) = self.table_schema(&statement.table_name) else {
            return false;
        };
        if !statement.returning.is_empty()
            && try_compile_simple_returning_spec(table, &table.name, &statement.returning).is_none()
        {
            return false;
        }
        if table.checks.iter().any(|_| true)
            || table
                .columns
                .iter()
                .any(|column| column.generated_sql.is_some() || !column.checks.is_empty())
        {
            return false;
        }
        if !statement.assignments.iter().all(|assignment| {
            can_execute_row_local_update_assignment_expr(&assignment.expr, &statement.table_name)
        }) {
            return false;
        }
        let Some(assignment_columns) = statement
            .assignments
            .iter()
            .map(|assignment| {
                table
                    .columns
                    .iter()
                    .position(|column| column.name == assignment.column_name)
            })
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        if statement.assignments.iter().zip(&assignment_columns).any(
            |(assignment, column_index)| {
                table.columns.get(*column_index).is_none_or(|column| {
                    column.generated_sql.is_some() || column.name != assignment.column_name
                })
            },
        ) {
            return false;
        }
        if !statement.returning.is_empty()
            && (assignment_targets_foreign_key_columns(table, &assignment_columns)
                || assignment_targets_referenced_parent_key_columns(
                    self,
                    table,
                    &assignment_columns,
                )
                || unique_indexes_for_table(self, table)
                    .into_iter()
                    .any(|index| {
                        index_might_change_for_assignments(table, index, &assignment_columns)
                    }))
        {
            return false;
        }
        !self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .filter(|index| index_might_change_for_assignments(table, index, &assignment_columns))
            .any(|index| {
                !index.fresh
                    || index.kind != IndexKind::Btree
                    || index.predicate_sql.is_some()
                    || index
                        .columns
                        .iter()
                        .any(|column| column.expression_sql.is_some())
            })
    }

    fn can_execute_delete_in_state_without_clone(&self, statement: &DeleteStatement) -> bool {
        if super::compat_schema_qualified_name(&statement.table_name)
            .0
            .is_some()
        {
            return false;
        }
        if !statement.returning.is_empty() {
            return false;
        }
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
            || self.visible_table_is_temporary(&statement.table_name)
        {
            return false;
        }
        if self.has_table_trigger(&statement.table_name, TriggerEvent::Delete) {
            return false;
        }
        let Some(table) = self.table_schema(&statement.table_name) else {
            return false;
        };
        let table_indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .collect::<Vec<_>>();
        if table_indexes.iter().any(|index| {
            !index.fresh
                || index.kind != IndexKind::Btree
                || index.predicate_sql.is_some()
                || index
                    .columns
                    .iter()
                    .any(|column| column.expression_sql.is_some())
        }) {
            return false;
        }
        !table.temporary
    }

    fn has_table_trigger(&self, table_name: &str, event: TriggerEvent) -> bool {
        let table_name = super::compat_unqualified_name(table_name);
        self.catalog.triggers.values().any(|trigger| {
            !trigger.on_view
                && identifiers_equal(&trigger.target_name, table_name)
                && trigger.event == event
        })
    }

    pub(crate) fn can_execute_insert_in_place(&self, statement: &InsertStatement) -> bool {
        if super::compat_schema_qualified_name(&statement.table_name)
            .0
            .is_some()
        {
            return false;
        }
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
            || self.visible_table_is_temporary(&statement.table_name)
        {
            return false;
        }
        let InsertSource::Values(rows) = &statement.source else {
            return false;
        };
        if rows.len() != 1 {
            return false;
        }
        if self.has_table_trigger(&statement.table_name, TriggerEvent::Insert) {
            return false;
        }
        match &statement.on_conflict {
            None => true,
            Some(ConflictAction::DoNothing { .. }) => !rows[0].iter().any(expr_contains_subquery),
            Some(ConflictAction::DoUpdate {
                assignments,
                filter,
                ..
            }) => {
                if self.has_table_trigger(&statement.table_name, TriggerEvent::Update) {
                    return false;
                }
                let Some(table) = self.table_schema(&statement.table_name) else {
                    return false;
                };
                let Some(assignment_columns) = assignments
                    .iter()
                    .map(|assignment| {
                        table.columns.iter().position(|column| {
                            identifiers_equal(&column.name, &assignment.column_name)
                        })
                    })
                    .collect::<Option<Vec<_>>>()
                else {
                    return false;
                };
                if assignment_targets_referenced_parent_key_columns(
                    self,
                    table,
                    &assignment_columns,
                ) {
                    return false;
                }
                !rows[0].iter().any(expr_contains_subquery)
                    && !assignments
                        .iter()
                        .any(|assignment| expr_contains_subquery(&assignment.expr))
                    && !filter.as_ref().is_some_and(expr_contains_subquery)
            }
        }
    }

    fn can_execute_insert_in_state_without_clone(&self, statement: &InsertStatement) -> bool {
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
            || self.has_table_trigger(&statement.table_name, TriggerEvent::Insert)
        {
            return false;
        }
        let Some(table) = self.table_schema(&statement.table_name) else {
            return false;
        };
        match &statement.on_conflict {
            None | Some(ConflictAction::DoNothing { .. }) => true,
            Some(ConflictAction::DoUpdate { assignments, .. }) => {
                let assignment_columns = assignments
                    .iter()
                    .map(|assignment| {
                        table
                            .columns
                            .iter()
                            .position(|column| column.name == assignment.column_name)
                    })
                    .collect::<Option<Vec<_>>>();
                assignment_columns.is_some()
            }
        }
    }

    pub(crate) fn can_reuse_prepared_simple_insert(&self, prepared: &PreparedSimpleInsert) -> bool {
        if self.visible_table_is_temporary(&prepared.table_name)
            || self.table_schema(&prepared.table_name).is_none()
        {
            return false;
        }
        if prepared.compiled_index_state_epoch == self.index_state_epoch {
            return true;
        }
        prepared
            .unique_indexes
            .iter()
            .all(|index| self.prepared_btree_index_is_fresh(index))
            && prepared
                .foreign_keys
                .iter()
                .all(|foreign_key| self.prepared_foreign_key_parent_index_is_fresh(foreign_key))
            && prepared
                .insert_indexes
                .iter()
                .all(|index| self.prepared_btree_index_is_fresh(index))
    }

    pub(crate) fn prepare_simple_insert(
        &self,
        statement: &InsertStatement,
    ) -> Result<Option<PreparedSimpleInsert>> {
        self.prepare_simple_insert_with_returning(statement, false)
    }

    pub(crate) fn prepare_simple_insert_with_returning(
        &self,
        statement: &InsertStatement,
        allow_returning: bool,
    ) -> Result<Option<PreparedSimpleInsert>> {
        if statement.on_conflict.is_some()
            || !self.can_execute_insert_in_place(statement)
            || (!allow_returning && !statement.returning.is_empty())
        {
            return Ok(None);
        }

        let table = self
            .table_schema(&statement.table_name)
            .ok_or_else(|| DbError::sql(format!("unknown table {}", statement.table_name)))?;
        if table
            .columns
            .iter()
            .any(|column| column.column_type == ColumnType::Enum)
        {
            return Ok(None);
        }
        let InsertSource::Values(rows) = &statement.source else {
            return Ok(None);
        };
        let source_exprs = rows
            .first()
            .ok_or_else(|| DbError::internal("simple insert expected one VALUES row"))?;
        let target_columns = if statement.columns.is_empty() {
            table
                .columns
                .iter()
                .filter(|column| column.generated_sql.is_none())
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
        } else {
            statement.columns.clone()
        };
        if target_columns.len() != source_exprs.len() {
            return Err(DbError::sql(format!(
                "INSERT on {} expected {} values but received {}",
                table.name,
                target_columns.len(),
                source_exprs.len()
            )));
        }

        let mut assigned = vec![None; table.columns.len()];
        for (column_name, expr) in target_columns.iter().zip(source_exprs) {
            let column_index = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, column_name))
                .ok_or_else(|| DbError::sql(format!("unknown column {}", column_name)))?;
            if table.columns[column_index].generated_sql.is_some() {
                return Err(DbError::sql(format!(
                    "cannot INSERT into generated column {}.{}",
                    table.name, column_name
                )));
            }
            if assigned[column_index].is_some() {
                return Err(DbError::sql(format!(
                    "column {} was assigned more than once in INSERT",
                    column_name
                )));
            }
            let source = if matches!(expr, Expr::Default) {
                match table.columns[column_index].default_sql.as_deref() {
                    Some(sql) => PreparedInsertValueSource::DefaultExpr(parse_expression_sql(sql)?),
                    None => PreparedInsertValueSource::Null,
                }
            } else {
                let Some(source) = compile_prepared_insert_value_source(expr) else {
                    return Ok(None);
                };
                source
            };
            assigned[column_index] = Some(source);
        }

        let mut value_sources = Vec::with_capacity(table.columns.len());
        for (index, column) in table.columns.iter().enumerate() {
            if column.generated_sql.is_some() {
                value_sources.push(PreparedInsertValueSource::Null);
                continue;
            }
            if let Some(source) = assigned[index].take() {
                value_sources.push(source);
                continue;
            }
            if let Some(default_sql) = &column.default_sql {
                value_sources.push(PreparedInsertValueSource::DefaultExpr(
                    parse_expression_sql(default_sql)?,
                ));
            } else {
                value_sources.push(PreparedInsertValueSource::Null);
            }
        }
        let columns = table
            .columns
            .iter()
            .map(|column| PreparedInsertColumn {
                name: column.name.clone(),
                column_type: column.column_type,
                auto_increment: column.auto_increment,
            })
            .collect::<Vec<_>>();
        let primary_auto_row_id_column_index = if table.primary_key_columns.len() == 1 {
            table.columns.iter().position(|column| {
                identifiers_equal(&column.name, &table.primary_key_columns[0])
                    && column.auto_increment
            })
        } else {
            None
        };

        let required_columns = table
            .columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| {
                (!column.nullable).then_some(PreparedRequiredColumn {
                    index,
                    name: column.name.clone(),
                })
            })
            .collect::<Vec<_>>();
        let generated_columns = table
            .columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| {
                if !column.generated_stored {
                    return None;
                }
                let generated_sql = column.generated_sql.as_ref()?;
                Some(
                    parse_expression_sql(generated_sql)
                        .map(|expr| PreparedGeneratedColumn { index, expr }),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let direct_positional_param_count =
            if value_sources
                .iter()
                .zip(&columns)
                .enumerate()
                .all(|(index, (source, column))| {
                    prepared_insert_source_direct_positional_param(source, column.column_type)
                        == Some(index + 1)
                })
            {
                Some(value_sources.len())
            } else {
                None
            };
        let has_auto_increment = columns.iter().any(|column| column.auto_increment);
        let mut row_source_dependency_tables: Vec<String> = Vec::new();
        for foreign_key in &table.foreign_keys {
            if !row_source_dependency_tables
                .iter()
                .any(|name| identifiers_equal(name, &foreign_key.referenced_table))
            {
                row_source_dependency_tables.push(foreign_key.referenced_table.clone());
            }
        }
        let has_virtual_generated_columns = table
            .columns
            .iter()
            .any(|column| column.generated_sql.is_some() && !column.generated_stored);
        let mut use_generic_validation = has_virtual_generated_columns;
        let mut check_exprs = Vec::new();
        for column in &table.columns {
            for check in &column.checks {
                check_exprs.push(parse_expression_sql(&check.expression_sql)?);
            }
        }
        for check in &table.checks {
            check_exprs.push(parse_expression_sql(&check.expression_sql)?);
        }
        if check_exprs.iter().any(expr_contains_subquery) {
            use_generic_validation = true;
            check_exprs.clear();
        }
        let check_dataset = if check_exprs.is_empty() {
            Dataset::empty()
        } else {
            Dataset::with_rows(
                table
                    .columns
                    .iter()
                    .map(|column| {
                        ColumnBinding::visible(Some(table.name.clone()), column.name.clone())
                            .with_type(column.column_type)
                    })
                    .collect(),
                Vec::new(),
            )
        };
        let mut foreign_keys = Vec::new();
        for foreign_key in &table.foreign_keys {
            let Some(prepared_foreign_key) = prepare_foreign_key(self, table, foreign_key)? else {
                use_generic_validation = true;
                foreign_keys.clear();
                break;
            };
            foreign_keys.push(prepared_foreign_key);
        }
        let mut unique_indexes = Vec::new();
        for index in self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name) && index.unique)
        {
            let Some(prepared_index) = prepare_btree_insert_index(self, table, index)? else {
                use_generic_validation = true;
                unique_indexes.clear();
                break;
            };
            unique_indexes.push(prepared_index);
        }
        let mut use_generic_index_updates = false;
        let mut insert_indexes = Vec::new();
        for index in self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name) && index.fresh)
        {
            let Some(prepared_index) = prepare_btree_insert_index(self, table, index)? else {
                use_generic_index_updates = true;
                insert_indexes.clear();
                break;
            };
            insert_indexes.push(prepared_index);
        }

        let table_is_temporary = self.visible_table_is_temporary(&statement.table_name);
        let catalog_table_name = (!table_is_temporary).then(|| table.name.clone());
        let prepared_table_name = match super::compat_schema_qualified_name(&statement.table_name).0
        {
            Some(super::CompatSchemaQualifier::Main) => format!("main.{}", table.name),
            _ => table.name.clone(),
        };

        Ok(Some(PreparedSimpleInsert {
            table_name: prepared_table_name,
            catalog_table_name,
            row_source_dependency_tables,
            columns,
            primary_auto_row_id_column_index,
            value_sources,
            required_columns,
            check_exprs,
            check_dataset,
            generated_columns,
            foreign_keys,
            unique_indexes,
            insert_indexes,
            use_generic_validation,
            use_generic_index_updates,
            direct_positional_param_count,
            has_auto_increment,
            compiled_index_state_epoch: self.index_state_epoch,
        }))
    }

    pub(crate) fn prepare_simple_update(
        &self,
        statement: &UpdateStatement,
    ) -> Result<Option<PreparedSimpleUpdate>> {
        if !self.can_execute_update_in_state_without_clone(statement)
            || !statement.returning.is_empty()
        {
            return Ok(None);
        }

        let table = self
            .table_schema(&statement.table_name)
            .ok_or_else(|| DbError::sql(format!("unknown table {}", statement.table_name)))?;
        let Some(filter) = statement.filter.as_ref() else {
            return Ok(None);
        };
        let Some((filter_table, column_name, value_expr)) = simple_btree_lookup_filter(filter)
        else {
            return Ok(None);
        };
        if filter_table.is_some_and(|name| !identifiers_equal(name, &table.name)) {
            return Ok(None);
        }
        if !prepared_timestamp_lookup_matches_schema(table, column_name, value_expr) {
            return Ok(None);
        }

        let lookup = if row_id_alias_column_name(table)
            .is_some_and(|name| identifiers_equal(name, column_name))
        {
            let Some(row_id_source) =
                compile_prepared_lookup_value_source(table, column_name, value_expr)?
            else {
                return Ok(None);
            };
            PreparedSimpleUpdateLookup::RowId(row_id_source)
        } else {
            let Some(index) = self.catalog.indexes.values().find(|index| {
                identifiers_equal(&index.table_name, &table.name)
                    && index.fresh
                    && index.unique
                    && index.kind == IndexKind::Btree
                    && index.predicate_sql.is_none()
                    && index.columns.len() == 1
                    && index.columns[0].expression_sql.is_none()
                    && index.columns[0]
                        .column_name
                        .as_ref()
                        .is_some_and(|entry| identifiers_equal(entry, column_name))
            }) else {
                return Ok(None);
            };
            let Some(value_source) =
                compile_prepared_lookup_value_source(table, column_name, value_expr)?
            else {
                return Ok(None);
            };
            PreparedSimpleUpdateLookup::UniqueIndex {
                index_name: index.name.clone(),
                value_source,
            }
        };

        let mut assignments = Vec::with_capacity(statement.assignments.len());
        let mut assignment_columns = Vec::with_capacity(statement.assignments.len());
        for assignment in &statement.assignments {
            let Some(column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, &assignment.column_name))
            else {
                return Err(DbError::sql(format!(
                    "unknown column {}",
                    assignment.column_name
                )));
            };
            if assignment_columns.contains(&column_index) {
                return Ok(None);
            }
            let column = &table.columns[column_index];
            if column.generated_sql.is_some() || column.column_type == ColumnType::Enum {
                return Ok(None);
            }
            let Some(value_source) = compile_prepared_simple_value_source(&assignment.expr) else {
                return Ok(None);
            };
            assignments.push(PreparedSimpleUpdateAssignment {
                column_name: assignment.column_name.clone(),
                column_index,
                column_type: column.column_type,
                nullable: column.nullable,
                value_source,
            });
            assignment_columns.push(column_index);
        }

        if assignment_targets_referenced_parent_key_columns(self, table, &assignment_columns) {
            return Ok(None);
        }
        if assignment_targets_foreign_key_columns(table, &assignment_columns) {
            return Ok(None);
        }
        let mut indexes = Vec::new();
        for index in self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
        {
            if !index_might_change_for_assignments(table, index, &assignment_columns) {
                continue;
            }
            let Some(prepared_index) = prepare_btree_insert_index(self, table, index)? else {
                return Ok(None);
            };
            indexes.push(prepared_index);
        }

        let prepared_table_name = match super::compat_schema_qualified_name(&statement.table_name).0
        {
            Some(super::CompatSchemaQualifier::Main) => format!("main.{}", table.name),
            _ => table.name.clone(),
        };

        Ok(Some(PreparedSimpleUpdate {
            table_name: prepared_table_name,
            lookup,
            assignments,
            indexes,
            compiled_schema_cookie: self.catalog.schema_cookie,
        }))
    }

    pub(crate) fn can_reuse_prepared_simple_update(&self, prepared: &PreparedSimpleUpdate) -> bool {
        if self.catalog.schema_cookie != prepared.compiled_schema_cookie
            || self.visible_table_is_temporary(&prepared.table_name)
            || self.table_schema(&prepared.table_name).is_none()
        {
            return false;
        }
        if !prepared
            .indexes
            .iter()
            .all(|index| self.prepared_btree_index_is_fresh(index))
        {
            return false;
        }
        if let PreparedSimpleUpdateLookup::UniqueIndex { index_name, .. } = &prepared.lookup
            && !self.runtime_btree_index_is_resident_and_fresh(index_name)
        {
            return false;
        }
        true
    }

    pub(crate) fn execute_prepared_simple_update(
        &mut self,
        prepared: &PreparedSimpleUpdate,
        params: &[Value],
        _page_size: u32,
    ) -> Result<QueryResult> {
        let row_id = resolve_prepared_simple_update_row_id(self, prepared, params)?;
        let Some(row_id) = row_id else {
            return Ok(QueryResult::with_affected_rows(0));
        };
        let mut resolved_assignments: SmallVec<[(usize, Value); 4]> =
            SmallVec::with_capacity(prepared.assignments.len());
        for assignment in &prepared.assignments {
            let next_value = cast_prepared_simple_value(
                resolve_prepared_simple_value(&assignment.value_source, params)?,
                assignment.column_type,
            )?;
            if !assignment.nullable && matches!(next_value, Value::Null) {
                return Err(DbError::constraint(format!(
                    "column {}.{} may not be NULL",
                    prepared.table_name, assignment.column_name
                )));
            }
            resolved_assignments.push((assignment.column_index, next_value));
        }
        if self.table_schema(&prepared.table_name).is_none() {
            return Err(DbError::internal(format!(
                "table schema for {} is missing",
                prepared.table_name
            )));
        }
        let all_indexes_present = prepared
            .indexes
            .iter()
            .all(|index| self.prepared_btree_index_is_fresh(index));

        let row_source_is_paged = match self.table_row_source(&prepared.table_name) {
            Some(TableRowSource::Resident(_)) => false,
            Some(TableRowSource::Paged(_)) => true,
            None => {
                return Err(DbError::internal(format!(
                    "table data for {} is missing",
                    prepared.table_name
                )));
            }
        };

        let mut affected_indexes: SmallVec<[bool; 8]> =
            SmallVec::with_capacity(prepared.indexes.len());
        let mut any_affected_fresh_index = false;
        for index in &prepared.indexes {
            let fresh = self.prepared_btree_index_is_fresh(index);
            let affected = fresh
                && (index.predicate_expr.is_some()
                    || index
                        .column_indexes
                        .iter()
                        .any(|col| resolved_assignments.iter().any(|(c, _)| c == col))
                    || index
                        .covering_payload_column_indexes
                        .iter()
                        .any(|col| resolved_assignments.iter().any(|(c, _)| c == col)));
            any_affected_fresh_index |= affected;
            affected_indexes.push(affected);
        }

        if !row_source_is_paged {
            if !any_affected_fresh_index {
                let (row_index, no_op) = {
                    let Some(table_data) = self.table_data(&prepared.table_name) else {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            prepared.table_name
                        )));
                    };
                    let Some(row_index) = table_data.row_index_by_id(row_id) else {
                        return Ok(QueryResult::with_affected_rows(0));
                    };
                    let Some(row) = table_data.rows.get(row_index) else {
                        return Err(DbError::internal(format!(
                            "row index {} is invalid for {}",
                            row_index, prepared.table_name
                        )));
                    };
                    let no_op = resolved_assignments
                        .iter()
                        .all(|(column_index, next_value)| {
                            row.values
                                .get(*column_index)
                                .is_some_and(|current| current == next_value)
                        });
                    (row_index, no_op)
                };
                if no_op {
                    return Ok(QueryResult::with_affected_rows(1));
                }
                let Some(table_data) = self.table_data_mut(&prepared.table_name) else {
                    return Err(DbError::internal(format!(
                        "table data for {} is missing",
                        prepared.table_name
                    )));
                };
                for (column_index, next_value) in resolved_assignments {
                    table_data
                        .replace_value(row_index, column_index, next_value)
                        .ok_or_else(|| {
                            DbError::internal(format!(
                                "column index {} or row {} is invalid for {}",
                                column_index, row_id, prepared.table_name
                            ))
                        })?;
                }
                self.mark_resident_row_dirty_from_table(&prepared.table_name, row_index, row_id);
                if !all_indexes_present {
                    self.mark_indexes_stale_for_table(&prepared.table_name);
                }
                if self.sync_capture_active() {
                    let sync_info = self
                        .table_schema(prepared.table_name.as_str())
                        .filter(|schema| !schema.temporary)
                        .filter(|schema| self.should_record_sync_mutation_for_table(schema))
                        .and_then(|schema| {
                            let row = self
                                .table_data(&prepared.table_name)
                                .and_then(|td| td.rows.get(row_index))?;
                            Some((
                                schema.name.clone(),
                                sync::build_primary_key_json(schema, &row.values),
                                sync::build_after_json(schema, &row.values),
                            ))
                        });
                    if let Some((table_name, pk, after)) = sync_info {
                        let schema_cookie = self.catalog.schema_cookie;
                        self.record_sync_mutation(
                            &table_name,
                            SyncOperation::Update,
                            pk,
                            Some(after),
                            schema_cookie,
                        );
                    }
                }
                return Ok(QueryResult::with_affected_rows(1));
            }

            {
                let (row_index, no_op, current_values) = {
                    let Some(table_data) = self.table_data(&prepared.table_name) else {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            prepared.table_name
                        )));
                    };
                    let Some(row_index) = table_data.row_index_by_id(row_id) else {
                        return Ok(QueryResult::with_affected_rows(0));
                    };
                    let Some(row) = table_data.rows.get(row_index) else {
                        return Err(DbError::internal(format!(
                            "row index {} is invalid for {}",
                            row_index, prepared.table_name
                        )));
                    };
                    let no_op = resolved_assignments
                        .iter()
                        .all(|(column_index, next_value)| {
                            row.values
                                .get(*column_index)
                                .is_some_and(|current| current == next_value)
                        });
                    let current_values = if no_op {
                        Vec::new()
                    } else {
                        row.values.clone()
                    };
                    (row_index, no_op, current_values)
                };
                if no_op {
                    return Ok(QueryResult::with_affected_rows(1));
                }
                let mut next_values = current_values.clone();
                for (column_index, next_value) in resolved_assignments {
                    let Some(slot) = next_values.get_mut(column_index) else {
                        return Err(DbError::internal(format!(
                            "column index {} is invalid for {}",
                            column_index, prepared.table_name
                        )));
                    };
                    *slot = next_value;
                }

                let mut indexes_remain_fresh = all_indexes_present;
                for (index, affected) in prepared
                    .indexes
                    .iter()
                    .zip(affected_indexes.iter().copied())
                {
                    if !affected {
                        continue;
                    }
                    if !apply_prepared_btree_index_update_for_row_change(
                        self,
                        &prepared.table_name,
                        index,
                        row_id,
                        &current_values,
                        &next_values,
                    )? {
                        indexes_remain_fresh = false;
                        break;
                    }
                }
                let Some(table_data) = self.table_data_mut(&prepared.table_name) else {
                    return Err(DbError::internal(format!(
                        "table data for {} is missing",
                        prepared.table_name
                    )));
                };
                table_data
                    .replace_row_values(row_index, next_values)
                    .ok_or_else(|| {
                        DbError::internal(format!(
                            "table row {} is invalid for {}",
                            row_id, prepared.table_name
                        ))
                    })?;
                self.mark_resident_row_dirty_from_table(&prepared.table_name, row_index, row_id);
                if !indexes_remain_fresh {
                    self.mark_indexes_stale_for_table(&prepared.table_name);
                }
                if self.sync_capture_active() {
                    let sync_info = self
                        .table_schema(prepared.table_name.as_str())
                        .filter(|schema| !schema.temporary)
                        .filter(|schema| self.should_record_sync_mutation_for_table(schema))
                        .and_then(|schema| {
                            let row = self
                                .table_data(&prepared.table_name)
                                .and_then(|td| td.rows.get(row_index))?;
                            Some((
                                schema.name.clone(),
                                sync::build_primary_key_json(schema, &row.values),
                                sync::build_after_json(schema, &row.values),
                            ))
                        });
                    if let Some((table_name, pk, after)) = sync_info {
                        let schema_cookie = self.catalog.schema_cookie;
                        self.record_sync_mutation(
                            &table_name,
                            SyncOperation::Update,
                            pk,
                            Some(after),
                            schema_cookie,
                        );
                    }
                }
                Ok(QueryResult::with_affected_rows(1))
            }
        } else {
            let manifest = match self.table_row_source(&prepared.table_name) {
                Some(TableRowSource::Paged(manifest)) => Arc::clone(manifest),
                Some(TableRowSource::Resident(_)) => {
                    return Err(DbError::internal(format!(
                        "table row source for {} changed during UPDATE",
                        prepared.table_name
                    )));
                }
                None => {
                    return Err(DbError::internal(format!(
                        "table data for {} is missing",
                        prepared.table_name
                    )));
                }
            };
            {
                match manifest.row_matches_resolved_assignments(row_id, &resolved_assignments)? {
                    Some(true) => return Ok(QueryResult::with_affected_rows(1)),
                    None => return Ok(QueryResult::with_affected_rows(0)),
                    Some(false) => {}
                }
                if resolved_assignments.len() == 1
                    && !any_affected_fresh_index
                    && all_indexes_present
                    && !self.sync_capture_active()
                {
                    drop(manifest);
                    let owned_manifest = self.take_owned_paged_manifest(&prepared.table_name)?;
                    let (column_index, next_value) = &resolved_assignments[0];
                    let (updated_manifest, applied) =
                        super::try_apply_single_column_paged_row_update_to_owned_manifest(
                            owned_manifest,
                            row_id,
                            *column_index,
                            next_value,
                        )?;
                    match applied {
                        Some(true) => {
                            self.replace_table_row_source(
                                &prepared.table_name,
                                TableRowSource::Paged(Arc::new(updated_manifest)),
                            )?;
                            self.mark_paged_table_updated_in_place(&prepared.table_name, false);
                            return Ok(QueryResult::with_affected_rows(1));
                        }
                        Some(false) => {
                            self.replace_table_row_source(
                                &prepared.table_name,
                                TableRowSource::Paged(Arc::new(updated_manifest)),
                            )?;
                            return Ok(QueryResult::with_affected_rows(0));
                        }
                        None => {
                            self.replace_table_row_source(
                                &prepared.table_name,
                                TableRowSource::Paged(Arc::new(updated_manifest)),
                            )?;
                        }
                    }
                } else {
                    drop(manifest);
                }
                let manifest = match self.table_row_source(&prepared.table_name) {
                    Some(TableRowSource::Paged(manifest)) => Arc::clone(manifest),
                    _ => {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            prepared.table_name
                        )));
                    }
                };
                let Some(current_row) = manifest.row_by_id(row_id)? else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                let no_op = resolved_assignments
                    .iter()
                    .all(|(column_index, next_value)| {
                        current_row
                            .values()
                            .get(*column_index)
                            .is_some_and(|current| current == next_value)
                    });
                if no_op {
                    return Ok(QueryResult::with_affected_rows(1));
                }
                let mut next_values = current_row.values().to_vec();
                let current_values = if any_affected_fresh_index {
                    next_values.clone()
                } else {
                    Vec::new()
                };
                for (column_index, next_value) in &resolved_assignments {
                    let Some(slot) = next_values.get_mut(*column_index) else {
                        return Err(DbError::internal(format!(
                            "column index {} is invalid for {}",
                            column_index, prepared.table_name
                        )));
                    };
                    *slot = next_value.clone();
                }
                let mut indexes_remain_fresh = all_indexes_present;
                if any_affected_fresh_index {
                    for (index, affected) in prepared
                        .indexes
                        .iter()
                        .zip(affected_indexes.iter().copied())
                    {
                        if !affected || !self.prepared_btree_index_is_fresh(index) {
                            continue;
                        }
                        if !apply_prepared_btree_index_update_for_row_change(
                            self,
                            &prepared.table_name,
                            index,
                            row_id,
                            &current_values,
                            &next_values,
                        )? {
                            indexes_remain_fresh = false;
                            break;
                        }
                    }
                }
                drop(manifest);
                let manifest = self.take_owned_paged_manifest(&prepared.table_name)?;
                let (manifest, applied) =
                    super::try_apply_single_paged_row_update_to_owned_manifest(
                        manifest,
                        row_id,
                        &next_values,
                    )?;
                let updated_manifest = if applied {
                    manifest
                } else {
                    let mut row_changes = BTreeMap::new();
                    row_changes.insert(row_id, Some(next_values.clone()));
                    super::apply_paged_row_changes_to_owned_manifest(manifest, &row_changes)?
                };
                self.replace_table_row_source(
                    &prepared.table_name,
                    TableRowSource::Paged(Arc::new(updated_manifest)),
                )?;
                if !indexes_remain_fresh {
                    self.mark_indexes_stale_for_table(&prepared.table_name);
                }
                self.mark_paged_table_updated_in_place(&prepared.table_name, false);
                if self.sync_capture_active() {
                    let sync_data = self
                        .table_schema(prepared.table_name.as_str())
                        .filter(|schema| !schema.temporary)
                        .filter(|schema| self.should_record_sync_mutation_for_table(schema))
                        .map(|schema| {
                            (
                                schema.name.clone(),
                                sync::build_primary_key_json(schema, &next_values),
                                sync::build_after_json(schema, &next_values),
                            )
                        });
                    if let Some((table_name, pk, after)) = sync_data {
                        let schema_cookie = self.catalog.schema_cookie;
                        self.record_sync_mutation(
                            &table_name,
                            SyncOperation::Update,
                            pk,
                            Some(after),
                            schema_cookie,
                        );
                    }
                }
                Ok(QueryResult::with_affected_rows(1))
            }
        }
    }

    pub(crate) fn prepare_simple_delete(
        &self,
        statement: &DeleteStatement,
    ) -> Result<Option<PreparedSimpleDelete>> {
        if !self.can_execute_delete_in_state_without_clone(statement)
            || !statement.returning.is_empty()
        {
            return Ok(None);
        }

        let table = self
            .table_schema(&statement.table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", statement.table_name)))?;
        let Some(restrict_children) =
            prepare_simple_delete_prepared_restrict_children(self, &table)?
        else {
            return Ok(None);
        };
        let Some(delete_children) = prepare_simple_delete_cascade_children(self, &table)? else {
            return Ok(None);
        };
        let (delete_children_by_table, table_indexes_by_table) =
            prepare_delete_children_and_indexes(self, &table)?;

        let Some(filter) = statement.filter.as_ref() else {
            return Ok(None);
        };
        let dependency_table_names = collect_delete_dependency_tables(self, &table.name);
        let indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .cloned()
            .collect::<Vec<_>>();
        let lookup = if let Some((filter_table, column_name, low_expr, high_expr)) =
            simple_row_id_between_filter(filter)
        {
            if filter_table.is_some_and(|name| !identifiers_equal(name, &table.name)) {
                return Ok(None);
            }
            if !row_id_alias_column_name(&table)
                .is_some_and(|name| identifiers_equal(name, column_name))
            {
                return Ok(None);
            }
            let Some(low_source) = compile_prepared_simple_value_source(low_expr) else {
                return Ok(None);
            };
            let Some(high_source) = compile_prepared_simple_value_source(high_expr) else {
                return Ok(None);
            };
            PreparedDeleteLookup::RowIdRange {
                low_source,
                high_source,
            }
        } else {
            let Some((filter_table, column_name, value_expr)) = simple_btree_lookup_filter(filter)
            else {
                return Ok(None);
            };
            if filter_table.is_some_and(|name| !identifiers_equal(name, &table.name)) {
                return Ok(None);
            }
            if !prepared_timestamp_lookup_matches_schema(&table, column_name, value_expr) {
                return Ok(None);
            }
            let Some(value_source) =
                compile_prepared_lookup_value_source(&table, column_name, value_expr)?
            else {
                return Ok(None);
            };
            if row_id_alias_column_name(&table)
                .is_some_and(|name| identifiers_equal(name, column_name))
            {
                PreparedDeleteLookup::RowId(value_source)
            } else {
                let Some(index) = indexes.iter().find(|index| {
                    index.fresh
                        && index.kind == IndexKind::Btree
                        && index.predicate_sql.is_none()
                        && index.columns.len() == 1
                        && index.columns[0].expression_sql.is_none()
                        && index.columns[0]
                            .column_name
                            .as_ref()
                            .is_some_and(|entry| identifiers_equal(entry, column_name))
                }) else {
                    return Ok(None);
                };
                PreparedDeleteLookup::Index {
                    index_name: index.name.clone(),
                    value_source,
                }
            }
        };

        let prepared_table_name = match super::compat_schema_qualified_name(&statement.table_name).0
        {
            Some(super::CompatSchemaQualifier::Main) => format!("main.{}", table.name),
            _ => table.name.clone(),
        };

        let prepared_btree_indexes = indexes
            .iter()
            .map(|index| prepare_btree_delete_index(self, &table, index))
            .collect::<Result<Option<Vec<_>>>>()?;

        Ok(Some(PreparedSimpleDelete {
            table_name: prepared_table_name,
            table,
            indexes,
            prepared_btree_indexes,
            lookup,
            restrict_children,
            delete_children_by_table,
            table_indexes_by_table,
            delete_children,
            dependency_table_names,
            compiled_schema_cookie: self.catalog.schema_cookie,
        }))
    }

    pub(crate) fn prepare_simple_row_id_range_delete(
        &self,
        table_name: &str,
        column_name: &str,
        low: i64,
        high: i64,
    ) -> Result<Option<PreparedSimpleDelete>> {
        let table = self
            .table_schema(table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {table_name}")))?;
        if !row_id_alias_column_name(&table)
            .is_some_and(|name| identifiers_equal(name, column_name))
        {
            return Ok(None);
        }
        let Some(restrict_children) =
            prepare_simple_delete_prepared_restrict_children(self, &table)?
        else {
            return Ok(None);
        };
        let Some(delete_children) = prepare_simple_delete_cascade_children(self, &table)? else {
            return Ok(None);
        };
        let (delete_children_by_table, table_indexes_by_table) =
            prepare_delete_children_and_indexes(self, &table)?;
        let dependency_table_names = collect_delete_dependency_tables(self, &table.name);
        let indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .cloned()
            .collect::<Vec<_>>();
        let prepared_table_name = match super::compat_schema_qualified_name(table_name).0 {
            Some(super::CompatSchemaQualifier::Main) => format!("main.{}", table.name),
            _ => table.name.clone(),
        };
        let prepared_btree_indexes = indexes
            .iter()
            .map(|index| prepare_btree_delete_index(self, &table, index))
            .collect::<Result<Option<Vec<_>>>>()?;
        Ok(Some(PreparedSimpleDelete {
            table_name: prepared_table_name,
            table,
            indexes,
            prepared_btree_indexes,
            lookup: PreparedDeleteLookup::RowIdRange {
                low_source: PreparedSimpleValueSource::Literal(Value::Int64(low)),
                high_source: PreparedSimpleValueSource::Literal(Value::Int64(high)),
            },
            restrict_children,
            delete_children_by_table,
            table_indexes_by_table,
            delete_children,
            dependency_table_names,
            compiled_schema_cookie: self.catalog.schema_cookie,
        }))
    }

    pub(crate) fn can_reuse_prepared_simple_delete(&self, prepared: &PreparedSimpleDelete) -> bool {
        if self.catalog.schema_cookie != prepared.compiled_schema_cookie
            || self.visible_table_is_temporary(&prepared.table_name)
            || self.table_schema(&prepared.table_name).is_none()
            || !prepared
                .restrict_children
                .iter()
                .all(|child| !self.visible_table_is_temporary(&child.child_table_name))
            || !prepared
                .dependency_table_names
                .iter()
                .all(|table_name| !self.visible_table_is_temporary(table_name))
        {
            return false;
        }
        if let PreparedDeleteLookup::Index { index_name, .. } = &prepared.lookup
            && !self.runtime_btree_index_is_resident_and_fresh(index_name)
        {
            return false;
        }
        let child_indexes_fresh = prepared
            .restrict_children
            .iter()
            .filter_map(|child| child.child_index_name.as_deref())
            .chain(
                prepared
                    .delete_children
                    .iter()
                    .filter_map(|child| child.child_index_name.as_deref()),
            )
            .chain(
                prepared
                    .delete_children_by_table
                    .values()
                    .flatten()
                    .filter_map(|child| child.child_index_name.as_deref()),
            )
            .all(|index_name| self.runtime_btree_index_is_resident_and_fresh(index_name));
        if !child_indexes_fresh {
            return false;
        }
        let table_indexes_fresh = match prepared.prepared_btree_indexes.as_deref() {
            Some(prepared_indexes) => prepared_indexes
                .iter()
                .all(|index| self.prepared_btree_delete_index_is_fresh(index)),
            None => self
                .catalog
                .indexes
                .values()
                .filter(|index| identifiers_equal(&index.table_name, &prepared.table.name))
                .all(|index| index.fresh),
        };
        table_indexes_fresh
            && self
                .catalog
                .indexes
                .values()
                .filter(|index| identifiers_equal(&index.table_name, &prepared.table.name))
                .count()
                == prepared.indexes.len()
    }

    pub(crate) fn execute_prepared_simple_delete(
        &mut self,
        prepared: &PreparedSimpleDelete,
        params: &[Value],
        _page_size: u32,
    ) -> Result<QueryResult> {
        let matching_row_ids: smallvec::SmallVec<[i64; 8]> = match &prepared.lookup {
            PreparedDeleteLookup::RowId(value_source) => {
                let Value::Int64(row_id) = resolve_prepared_simple_value(value_source, params)?
                else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                match self.visible_table_row_source(&prepared.table_name) {
                    Some(row_source) if row_source.contains_live_row_id(row_id)? => {
                        smallvec::smallvec![row_id]
                    }
                    _ => smallvec::SmallVec::new(),
                }
            }
            PreparedDeleteLookup::RowIdRange {
                low_source,
                high_source,
            } => {
                let Value::Int64(low) = resolve_prepared_simple_value(low_source, params)? else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                let Value::Int64(high) = resolve_prepared_simple_value(high_source, params)? else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                if low > high {
                    return Ok(QueryResult::with_affected_rows(0));
                }
                let Some(row_source) = self.visible_table_row_source(&prepared.table_name) else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                smallvec::SmallVec::from_vec(row_source.row_ids_in_range(low, high))
            }
            PreparedDeleteLookup::Index {
                index_name,
                value_source,
            } => {
                let value = resolve_prepared_simple_value(value_source, params)?;
                if matches!(value, Value::Null) {
                    return Ok(QueryResult::with_affected_rows(0));
                }
                let Some(row_source) = self.visible_table_row_source(&prepared.table_name) else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                let Some(RuntimeIndex::Btree { keys, .. }) = self.index(index_name) else {
                    return Ok(QueryResult::with_affected_rows(0));
                };
                let mut live_row_ids = smallvec::SmallVec::<[i64; 8]>::new();
                match keys.row_ids_for_value_set(&value)? {
                    super::RuntimeRowIdSet::Empty => {}
                    super::RuntimeRowIdSet::Single(row_id) => {
                        if row_source.contains_live_row_id(row_id)? {
                            live_row_ids.push(row_id);
                        }
                    }
                    super::RuntimeRowIdSet::Contiguous { start, len } => {
                        for offset in 0..len {
                            let row_id = start + offset as i64;
                            if row_source.contains_live_row_id(row_id)? {
                                live_row_ids.push(row_id);
                            }
                        }
                    }
                    super::RuntimeRowIdSet::Many(ids) => {
                        for &row_id in ids {
                            if row_source.contains_live_row_id(row_id)? {
                                live_row_ids.push(row_id);
                            }
                        }
                    }
                    super::RuntimeRowIdSet::Owned(ids) => {
                        for row_id in ids {
                            if row_source.contains_live_row_id(row_id)? {
                                live_row_ids.push(row_id);
                            }
                        }
                    }
                }
                live_row_ids
            }
        };
        if matching_row_ids.is_empty() {
            return Ok(QueryResult::with_affected_rows(0));
        }

        let can_fast_delete_by_row_id = prepared.delete_children.is_empty()
            && !self.should_record_sync_mutation_for_table(&prepared.table)
            && self.prepared_simple_delete_restrict_children_are_row_id_index_checks(prepared);
        if can_fast_delete_by_row_id {
            let row_id_alias_index = row_id_alias_column_name(&prepared.table).and_then(|name| {
                prepared
                    .table
                    .columns
                    .iter()
                    .position(|column| identifiers_equal(&column.name, name))
            });
            let contiguous_range = contiguous_row_id_range(&matching_row_ids);
            for child in &prepared.restrict_children {
                let Some(index_name) = child.child_index_name.as_deref() else {
                    continue;
                };
                let Some(index_schema) = self.catalog.indexes.get(index_name) else {
                    continue;
                };
                let Some(RuntimeIndex::Btree { keys, .. }) = self.index(index_name) else {
                    continue;
                };
                let use_prefix_scan = child
                    .child_index_prefix_len
                    .is_some_and(|prefix_len| index_schema.columns.len() > prefix_len);
                let child_parent_is_row_id = row_id_alias_index.is_some_and(|row_id_column| {
                    child.parent_column_indexes.len() == 1
                        && child.parent_column_indexes[0] == row_id_column
                });
                if child_parent_is_row_id && let Some((low, high)) = contiguous_range {
                    if use_prefix_scan
                        && child.child_index_prefix_len == Some(1)
                        && index_schema.composite_key_v2
                    {
                        let low_prefix =
                            crate::record::key::composite_index_key_prefix(&[Value::Int64(low)])?;
                        let high_prefix =
                            crate::record::key::composite_index_key_prefix(&[Value::Int64(high)])?;
                        if let Some(high_successor) =
                            crate::record::key::index_prefix_successor(&high_prefix)
                        {
                            let mut found = false;
                            let child_table_name = child.child_table_name.as_str();
                            keys.for_each_encoded_key_range(
                                std::ops::Bound::Included(low_prefix.as_slice()),
                                std::ops::Bound::Excluded(high_successor.as_slice()),
                                false,
                                |_, child_row_id| {
                                    if row_ids_have_live_row(
                                        self,
                                        child_table_name,
                                        [child_row_id],
                                    )? {
                                        found = true;
                                        return Ok(true);
                                    }
                                    Ok(false)
                                },
                            )?;
                            if found {
                                return Err(DbError::constraint(format!(
                                    "DELETE on {} violates a foreign key from {}",
                                    prepared.table.name, child.child_table_name
                                )));
                            }
                            continue;
                        }
                    } else if !use_prefix_scan
                        && keys.int64_key_range_overlaps(low, high) == Some(false)
                    {
                        continue;
                    }
                }
                for &row_id in &matching_row_ids {
                    let has_referencing_child = if use_prefix_scan {
                        row_ids_have_live_row(
                            self,
                            &child.child_table_name,
                            keys.row_ids_for_encoded_key_prefix(
                                &[Value::Int64(row_id)],
                                index_schema.composite_key_v2,
                            )?,
                        )?
                    } else {
                        row_id_set_has_live_row(
                            self,
                            &child.child_table_name,
                            keys.row_ids_for_value_set(&Value::Int64(row_id))?,
                        )?
                    };
                    if has_referencing_child {
                        return Err(DbError::constraint(format!(
                            "DELETE on {} violates a foreign key from {}",
                            prepared.table.name, child.child_table_name
                        )));
                    }
                }
            }

            let affected_rows = matching_row_ids.len();
            let is_resident = match self.table_row_source(&prepared.table_name) {
                Some(TableRowSource::Resident(_)) => true,
                Some(TableRowSource::Paged(_)) => false,
                None => {
                    return Err(DbError::internal(format!(
                        "table data for {} is missing",
                        prepared.table_name
                    )));
                }
            };
            let fast_prepared_indexes = if (is_resident || matching_row_ids.len() <= 8)
                && let Some(prepared_indexes) = prepared.prepared_btree_indexes.as_deref()
            {
                if prepared_indexes.is_empty() {
                    true
                } else if prepared_indexes
                    .iter()
                    .all(|index| self.prepared_btree_delete_index_is_fresh(index))
                {
                    if is_resident {
                        let (rows, row_indexes) = match self.table_row_source(&prepared.table_name)
                        {
                            Some(TableRowSource::Resident(data)) => {
                                let mut row_indexes = smallvec::SmallVec::<[usize; 8]>::new();
                                for &row_id in &matching_row_ids {
                                    if let Some(row_idx) = data.row_index_by_id(row_id) {
                                        row_indexes.push(row_idx);
                                    }
                                }
                                (Arc::clone(&data.rows), row_indexes)
                            }
                            _ => {
                                return Err(DbError::internal(format!(
                                    "table data for {} is missing",
                                    prepared.table_name
                                )));
                            }
                        };
                        for (&row_id, &row_idx) in matching_row_ids.iter().zip(row_indexes.iter()) {
                            let row_values = &rows[row_idx].values;
                            for index in prepared_indexes {
                                let Some(old_key) =
                                    prepared_btree_index_key_if_row_should_be_indexed(
                                        self,
                                        Some(&prepared.table),
                                        &prepared.table_name,
                                        index,
                                        row_values,
                                    )?
                                else {
                                    continue;
                                };
                                if self.has_native_index_root(&index.name) {
                                    self.record_native_index_delta(
                                        &index.name,
                                        &old_key,
                                        row_id,
                                        false,
                                    )?;
                                }
                                if let Some(super::RuntimeIndex::Btree { keys, covering }) =
                                    self.index_mut(&index.name)
                                {
                                    keys.remove_row_id(&old_key, row_id)?;
                                    if let Some(covering) = covering.as_mut() {
                                        covering.remove_row_id(row_id);
                                    }
                                }
                            }
                        }
                        drop(rows);
                    } else {
                        let target_rows = match self.table_row_source(&prepared.table_name) {
                            Some(TableRowSource::Paged(manifest)) => {
                                let mut collected =
                                    smallvec::SmallVec::<[(i64, Vec<Value>); 8]>::new();
                                for &row_id in &matching_row_ids {
                                    if let Some(row) = manifest.row_by_id(row_id)? {
                                        collected.push((row_id, row.values().to_vec()));
                                    }
                                }
                                collected
                            }
                            _ => {
                                return Err(DbError::internal(format!(
                                    "table data for {} is missing",
                                    prepared.table_name
                                )));
                            }
                        };
                        for (row_id, row_values) in &target_rows {
                            for index in prepared_indexes {
                                let Some(old_key) =
                                    prepared_btree_index_key_if_row_should_be_indexed(
                                        self,
                                        Some(&prepared.table),
                                        &prepared.table_name,
                                        index,
                                        row_values,
                                    )?
                                else {
                                    continue;
                                };
                                if self.has_native_index_root(&index.name) {
                                    self.record_native_index_delta(
                                        &index.name,
                                        &old_key,
                                        *row_id,
                                        false,
                                    )?;
                                }
                                if let Some(super::RuntimeIndex::Btree { keys, covering }) =
                                    self.index_mut(&index.name)
                                {
                                    keys.remove_row_id(&old_key, *row_id)?;
                                    if let Some(covering) = covering.as_mut() {
                                        covering.remove_row_id(*row_id);
                                    }
                                }
                            }
                        }
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if is_resident && fast_prepared_indexes {
                let table_data = self.table_data_mut(&prepared.table_name).ok_or_else(|| {
                    DbError::internal(format!("table data for {} is missing", prepared.table_name))
                })?;
                table_data.mark_rows_deleted(matching_row_ids.iter());
                self.mark_table_row_ids_deleted(&prepared.table_name, &matching_row_ids);
            } else if !is_resident && fast_prepared_indexes {
                let manifest = self.take_owned_paged_manifest(&prepared.table_name)?;
                let updated_manifest = super::apply_paged_row_id_slice_deletions_to_owned_manifest(
                    manifest,
                    &matching_row_ids,
                )?;
                self.replace_table_row_source(
                    &prepared.table_name,
                    TableRowSource::Paged(Arc::new(updated_manifest)),
                )?;
                self.mark_table_row_ids_deleted(&prepared.table_name, &matching_row_ids);
            } else {
                let deleted_row_ids = matching_row_ids.iter().copied().collect::<BTreeSet<_>>();
                let mut stale_indexes = Vec::new();
                if !prepared.indexes.is_empty() {
                    // Scope and drop any cloned Arc<TableRowSource> before calling
                    // table_data_mut/take_owned_paged_manifest so Arc::make_mut stays zero-COW.
                    let row_source = self
                        .table_row_source(&prepared.table_name)
                        .cloned()
                        .ok_or_else(|| {
                            DbError::internal(format!(
                                "table data for {} is missing",
                                prepared.table_name
                            ))
                        })?;
                    stale_indexes.extend(incremental_delete_indexes_by_row_id(
                        self,
                        &prepared.table,
                        &prepared.indexes,
                        &deleted_row_ids,
                        &row_source,
                    )?);
                }
                if is_resident {
                    let table_data =
                        self.table_data_mut(&prepared.table_name).ok_or_else(|| {
                            DbError::internal(format!(
                                "table data for {} is missing",
                                prepared.table_name
                            ))
                        })?;
                    table_data.mark_existing_row_set_deleted(&deleted_row_ids);
                    self.mark_table_rows_deleted(&prepared.table_name, &deleted_row_ids);
                } else {
                    let manifest = self.take_owned_paged_manifest(&prepared.table_name)?;
                    let updated_manifest = super::apply_paged_row_deletions_to_owned_manifest(
                        manifest,
                        &deleted_row_ids,
                    )?;
                    self.replace_table_row_source(
                        &prepared.table_name,
                        TableRowSource::Paged(Arc::new(updated_manifest)),
                    )?;
                    self.mark_table_rows_deleted(&prepared.table_name, &deleted_row_ids);
                }
                if !stale_indexes.is_empty() {
                    self.mark_named_indexes_stale(&stale_indexes);
                }
            }
            self.execute_after_triggers(
                &prepared.table_name,
                TriggerEvent::Delete,
                affected_rows,
                _page_size,
            )?;
            return Ok(QueryResult::with_affected_rows(affected_rows as u64));
        }

        let (removed_rows, row_source_was_resident) = {
            let row_source = self.table_row_source(&prepared.table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {} is missing", prepared.table_name))
            })?;
            let mut removed_rows = Vec::with_capacity(matching_row_ids.len());
            for &row_id in &matching_row_ids {
                let row = row_source.row_by_id(row_id)?.ok_or_else(|| {
                    DbError::internal(format!("row {row_id} vanished during DELETE"))
                })?;
                removed_rows.push(StoredRow {
                    row_id,
                    values: row.values().to_vec(),
                });
            }
            (
                removed_rows,
                matches!(row_source, TableRowSource::Resident(_)),
            )
        };

        if !prepared.restrict_children.is_empty() {
            for row in &removed_rows {
                for child in &prepared.restrict_children {
                    if prepared_delete_has_referencing_child(self, child, &row.values)? {
                        return Err(DbError::constraint(format!(
                            "DELETE on {} violates a foreign key from {}",
                            prepared.table.name, child.child_table_name
                        )));
                    }
                }
            }
        }
        if !prepared.delete_children.is_empty() {
            self.apply_parent_delete_actions_rows(
                &prepared.table_name,
                &prepared.table,
                &removed_rows,
                &prepared.delete_children,
                Some(&prepared.delete_children_by_table),
                Some(&prepared.table_indexes_by_table),
                params,
                _page_size,
            )?;
        }

        if row_source_was_resident {
            let table_data = self.table_data_mut(&prepared.table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {} is missing", prepared.table_name))
            })?;
            table_data.mark_rows_deleted(matching_row_ids.iter());
        } else {
            let manifest = self.take_owned_paged_manifest(&prepared.table_name)?;
            let deleted_row_ids = matching_row_ids.iter().copied().collect::<BTreeSet<_>>();
            let updated_manifest =
                super::apply_paged_row_deletions_to_owned_manifest(manifest, &deleted_row_ids)?;
            self.replace_table_row_source(
                &prepared.table_name,
                TableRowSource::Paged(Arc::new(updated_manifest)),
            )?;
        }

        for index in &prepared.indexes {
            apply_runtime_index_delete_for_rows(self, &prepared.table, index, &removed_rows)?;
        }

        if row_source_was_resident {
            for row in &removed_rows {
                self.mark_table_row_deleted(&prepared.table_name, row.row_id);
            }
        } else {
            self.mark_table_dirty(&prepared.table_name);
        }
        if self.should_record_sync_mutation_for_table(&prepared.table) {
            for row in &removed_rows {
                let pk = sync::build_primary_key_json(&prepared.table, &row.values);
                self.record_sync_mutation(
                    &prepared.table.name,
                    SyncOperation::Delete,
                    pk,
                    None,
                    self.catalog.schema_cookie,
                );
            }
        }
        Ok(QueryResult::with_affected_rows(removed_rows.len() as u64))
    }

    fn prepared_simple_delete_restrict_children_are_row_id_index_checks(
        &self,
        prepared: &PreparedSimpleDelete,
    ) -> bool {
        let Some(row_id_column) = row_id_alias_column_name(&prepared.table) else {
            return prepared.restrict_children.is_empty();
        };
        prepared.restrict_children.iter().all(|child| {
            child.parent_column_indexes.len() == 1
                && child.child_index_name.as_deref().is_some_and(|index_name| {
                    matches!(self.index(index_name), Some(RuntimeIndex::Btree { .. }))
                })
                && child
                    .parent_column_indexes
                    .first()
                    .and_then(|index| prepared.table.columns.get(*index))
                    .is_some_and(|column| identifiers_equal(&column.name, row_id_column))
        })
    }

    pub(crate) fn runtime_btree_index_is_resident_and_fresh(&self, index_name: &str) -> bool {
        matches!(
            self.catalog.indexes.get(index_name),
            Some(index) if index.kind == IndexKind::Btree && index.fresh
        ) && matches!(
            self.index(index_name),
            Some(super::RuntimeIndex::Btree { .. })
        )
    }

    pub(crate) fn prepared_btree_index_is_fresh(&self, prepared: &PreparedBtreeIndex) -> bool {
        self.runtime_btree_index_is_resident_and_fresh(&prepared.name)
    }

    pub(crate) fn prepared_btree_delete_index_is_fresh(
        &self,
        prepared: &PreparedBtreeIndex,
    ) -> bool {
        matches!(
            self.catalog.indexes.get(&prepared.name),
            Some(index) if index.kind == IndexKind::Btree && index.fresh
        ) && (matches!(
            self.index(&prepared.name),
            Some(super::RuntimeIndex::Btree { .. })
        ) || self.has_native_index_root(&prepared.name))
    }

    fn prepared_foreign_key_parent_index_is_fresh(&self, prepared: &PreparedForeignKey) -> bool {
        matches!(
            self.catalog.indexes.get(&prepared.parent_index_name),
            Some(index) if index.kind == IndexKind::Btree && index.fresh
        ) && matches!(
            self.index(&prepared.parent_index_name),
            Some(super::RuntimeIndex::Btree { .. })
        )
    }

    pub(crate) fn execute_prepared_simple_insert(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &[Value],
        page_size: u32,
    ) -> Result<QueryResult> {
        let mut next_row_id = prepared_next_row_id(self, prepared)?;
        let mut candidate = if prepared.direct_positional_param_count == Some(params.len()) {
            materialize_direct_positional_insert_candidate(prepared, params, &mut next_row_id)?
        } else {
            materialize_prepared_insert_candidate(self, prepared, params, &mut next_row_id)?
        };
        apply_prepared_generated_columns(self, prepared, &mut candidate, params)?;
        let sync_schema = if self.mutation_capture_active() {
            self.table_schema(prepared.table_name.as_str())
                .filter(|schema| !schema.temporary)
                .filter(|schema| self.should_record_sync_mutation_for_table(schema))
                .cloned()
        } else {
            None
        };
        let needs_stored_row = sync_schema.is_some();
        let (affected, stored_row) = self.apply_prepared_simple_insert_candidate(
            prepared,
            candidate,
            next_row_id,
            params,
            page_size,
            needs_stored_row,
        )?;
        if affected > 0
            && let (Some(schema), Some(stored_row)) = (sync_schema.as_ref(), stored_row.as_ref())
        {
            let pk = sync::build_primary_key_json(schema, &stored_row.values);
            let after = sync::build_after_json(schema, &stored_row.values);
            let schema_cookie = self.catalog.schema_cookie;
            self.record_sync_mutation(
                &schema.name,
                SyncOperation::Insert,
                pk,
                Some(after),
                schema_cookie,
            );
        }
        Ok(QueryResult::with_affected_rows(affected))
    }

    pub(crate) fn execute_prepared_simple_insert_with_returning(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &[Value],
        returning: &[SelectItem],
        page_size: u32,
    ) -> Result<QueryResult> {
        let mut next_row_id = prepared_next_row_id(self, prepared)?;
        let mut candidate = if prepared.direct_positional_param_count == Some(params.len()) {
            materialize_direct_positional_insert_candidate(prepared, params, &mut next_row_id)?
        } else {
            materialize_prepared_insert_candidate(self, prepared, params, &mut next_row_id)?
        };
        apply_prepared_generated_columns(self, prepared, &mut candidate, params)?;
        let sync_schema = if self.mutation_capture_active() {
            self.table_schema(prepared.table_name.as_str())
                .filter(|schema| !schema.temporary)
                .filter(|schema| self.should_record_sync_mutation_for_table(schema))
                .cloned()
        } else {
            None
        };
        let (affected, stored_row) = self.apply_prepared_simple_insert_candidate(
            prepared,
            candidate,
            next_row_id,
            params,
            page_size,
            true,
        )?;
        if affected > 0
            && let (Some(schema), Some(stored_row)) = (sync_schema.as_ref(), stored_row.as_ref())
        {
            let pk = sync::build_primary_key_json(schema, &stored_row.values);
            let after = sync::build_after_json(schema, &stored_row.values);
            let schema_cookie = self.catalog.schema_cookie;
            self.record_sync_mutation(
                &schema.name,
                SyncOperation::Insert,
                pk,
                Some(after),
                schema_cookie,
            );
        }
        if affected == 0 {
            Ok(QueryResult::with_affected_rows(0))
        } else {
            let stored_row = stored_row.ok_or_else(|| {
                DbError::internal("prepared INSERT RETURNING did not preserve inserted row")
            })?;
            self.render_returning(
                &prepared.table_name,
                std::slice::from_ref(&stored_row),
                returning,
                params,
            )
        }
    }

    pub(crate) fn execute_prepared_simple_insert_positional_params_in_place(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        page_size: u32,
    ) -> Result<u64> {
        let mut candidate = Vec::with_capacity(prepared.columns.len());
        self.execute_prepared_simple_insert_positional_params_in_place_with_candidate(
            prepared,
            params,
            &mut candidate,
            page_size,
        )
    }

    pub(crate) fn execute_prepared_simple_insert_positional_params_in_place_with_candidate(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        candidate: &mut Vec<Value>,
        page_size: u32,
    ) -> Result<u64> {
        let table_name = prepared.table_name.as_str();
        let mut next_row_id = prepared_next_row_id(self, prepared)?;
        candidate.clear();

        if params.len() < prepared.columns.len() {
            return Err(DbError::sql(format!(
                "prepared insert expected {} parameters but received {}",
                prepared.columns.len(),
                params.len()
            )));
        }

        if prepared.has_auto_increment {
            for (param, column) in params.iter_mut().zip(&prepared.columns) {
                let mut value = std::mem::replace(param, Value::Null);

                if column.auto_increment {
                    match value {
                        Value::Null => {
                            value = Value::Int64(next_row_id);
                            next_row_id += 1;
                        }
                        Value::Int64(explicit) => {
                            if explicit >= next_row_id {
                                next_row_id = explicit + 1;
                            }
                        }
                        _ => {
                            return Err(DbError::constraint(format!(
                                "auto-increment column {}.{} requires INT64 values",
                                table_name, column.name
                            )));
                        }
                    }
                }

                candidate.push(cast_prepared_owned_value(value, column.column_type)?);
            }
        } else {
            for (param, column) in params.iter_mut().zip(&prepared.columns) {
                let value = std::mem::replace(param, Value::Null);
                candidate.push(cast_prepared_owned_value(value, column.column_type)?);
            }
        }
        apply_prepared_generated_columns(self, prepared, candidate, params)?;

        self.apply_prepared_simple_insert_candidate(
            prepared,
            std::mem::take(candidate),
            next_row_id,
            params,
            page_size,
            false,
        )
        .map(|result| result.0)
    }

    pub(crate) fn execute_prepared_simple_insert_positional_params_in_place_with_cached_next_row_id(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        candidate: &mut Vec<Value>,
        cached_next_row_id: &mut i64,
        page_size: u32,
    ) -> Result<u64> {
        self.execute_prepared_simple_insert_positional_params_in_place_with_cached_next_row_id_mode(
            prepared,
            params,
            candidate,
            cached_next_row_id,
            page_size,
            None,
            false,
        )
    }

    pub(crate) fn can_use_append_only_paged_batch_insert(
        &self,
        prepared: &PreparedSimpleInsert,
    ) -> bool {
        if prepared.use_generic_validation
            || prepared.use_generic_index_updates
            || !prepared.check_exprs.is_empty()
            || !prepared.foreign_keys.is_empty()
            || !prepared.unique_indexes.is_empty()
            || !prepared.insert_indexes.is_empty()
            || !prepared.generated_columns.is_empty()
            || prepared.has_auto_increment
            || prepared.primary_auto_row_id_column_index.is_some()
            || self.sync_capture_active()
        {
            return false;
        }
        let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() else {
            return false;
        };
        matches!(
            self.tables.get(catalog_table_name),
            Some(TableRowSource::Paged(manifest)) if manifest.tombstoned_row_ids.is_empty()
        )
    }

    /// Returns whether a prepared positional insert is eligible for the
    /// buffered paged batch path.
    ///
    /// The path keeps the common primary-key rowid plus secondary-index shape
    /// on a paged table. It requires a single primary-key unique index, at
    /// least one secondary index, and no constraints or features that need
    /// per-row runtime evaluation.
    pub(crate) fn can_use_buffered_prepared_insert_batch(
        &self,
        prepared: &PreparedSimpleInsert,
    ) -> bool {
        if prepared.use_generic_validation
            || prepared.use_generic_index_updates
            || !prepared.check_exprs.is_empty()
            || !prepared.foreign_keys.is_empty()
            || !prepared.generated_columns.is_empty()
            || self.sync_capture_active()
        {
            return false;
        }
        let Some(_pk_col) = prepared.primary_auto_row_id_column_index else {
            return false;
        };
        if prepared.unique_indexes.len() != 1 {
            return false;
        }
        let pk_index = &prepared.unique_indexes[0];
        if !prepared_index_is_primary_row_id_index(prepared, pk_index) {
            return false;
        }
        if !prepared
            .insert_indexes
            .iter()
            .any(|index| index.name == pk_index.name)
        {
            return false;
        }
        let mut has_secondary = false;
        for index in &prepared.insert_indexes {
            if index.has_covering_payload
                || index.predicate_expr.is_some()
                || self.has_native_index_root(&index.name)
            {
                return false;
            }
            if index.unique {
                if index.name != pk_index.name {
                    return false;
                }
            } else {
                has_secondary = true;
            }
        }
        if !has_secondary {
            return false;
        }
        matches!(
            self.index(&pk_index.name),
            Some(RuntimeIndex::Btree {
                keys: super::RuntimeBtreeKeys::UniqueInt64(_, deleted),
                covering: None,
            }) if deleted.is_empty()
        )
    }

    /// Returns whether the prepared insert's target table is a paged row source
    /// without tombstones and is ready for buffered paged appends.
    pub(crate) fn buffered_prepared_insert_table_is_paged(
        &self,
        prepared: &PreparedSimpleInsert,
    ) -> bool {
        let Some(table_name) = prepared.catalog_table_name.as_deref() else {
            return false;
        };
        matches!(
            self.tables.get(table_name),
            Some(TableRowSource::Paged(manifest)) if manifest.tombstoned_row_ids.is_empty()
        )
    }

    /// Builds and validates one row for the buffered paged insert path without
    /// mutating the table row source or runtime indexes.
    pub(crate) fn build_prepared_simple_insert_buffered_candidate(
        &self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        candidate: &mut Vec<Value>,
        cached_next_row_id: &mut i64,
    ) -> Result<()> {
        candidate.clear();
        if params.len() < prepared.columns.len() {
            return Err(DbError::sql(format!(
                "prepared insert expected {} parameters but received {}",
                prepared.columns.len(),
                params.len()
            )));
        }
        if prepared.has_auto_increment {
            for (param, column) in params.iter_mut().zip(&prepared.columns) {
                let mut value = std::mem::replace(param, Value::Null);
                if column.auto_increment {
                    match value {
                        Value::Null => {
                            value = Value::Int64(*cached_next_row_id);
                            *cached_next_row_id = cached_next_row_id
                                .checked_add(1)
                                .ok_or_else(|| DbError::constraint("row id overflow"))?;
                        }
                        Value::Int64(explicit) => {
                            let next = explicit
                                .checked_add(1)
                                .ok_or_else(|| DbError::constraint("row id overflow"))?;
                            if next > *cached_next_row_id {
                                *cached_next_row_id = next;
                            }
                        }
                        _ => {
                            return Err(DbError::constraint(format!(
                                "auto-increment column {}.{} requires INT64 values",
                                prepared.table_name, column.name
                            )));
                        }
                    }
                }
                candidate.push(cast_prepared_owned_value(value, column.column_type)?);
            }
        } else {
            for (param, column) in params.iter_mut().zip(&prepared.columns) {
                let value = std::mem::replace(param, Value::Null);
                candidate.push(cast_prepared_owned_value(value, column.column_type)?);
            }
        }
        apply_prepared_generated_columns(self, prepared, candidate, params)?;
        validate_prepared_insert(self, prepared, candidate)?;
        Ok(())
    }

    /// Appends an already validated sequential batch of rows to a paged table
    /// and applies all prepared B-tree index entries for the batch.
    pub(crate) fn execute_prepared_simple_insert_batch_buffered(
        &mut self,
        prepared: &PreparedSimpleInsert,
        row_count: usize,
        start_row_id: i64,
        values: &[Value],
        page_size: u32,
    ) -> Result<u64> {
        if row_count == 0 {
            return Ok(0);
        }
        let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() else {
            return Err(DbError::internal(
                "buffered prepared insert requires a persistent catalog table",
            ));
        };
        let col_count = prepared.columns.len();
        if values.len() != row_count.saturating_mul(col_count) {
            return Err(DbError::internal(
                "buffered prepared insert row buffer does not match its row count",
            ));
        }
        if !self.can_use_buffered_prepared_insert_batch(prepared)
            || !self.buffered_prepared_insert_table_is_paged(prepared)
        {
            return Err(DbError::internal(
                "buffered prepared insert target is no longer eligible",
            ));
        }
        let next_row_id = {
            let Some(TableRowSource::Paged(manifest)) =
                self.tables_mut().get_mut(catalog_table_name)
            else {
                return Err(DbError::internal(format!(
                    "table row source for {} is not paged",
                    prepared.table_name
                )));
            };
            if !manifest.tombstoned_row_ids.is_empty() {
                return Err(DbError::internal(
                    "buffered prepared insert requires a tombstone-free paged table",
                ));
            }
            Arc::make_mut(manifest).append_batch_encoded_rows(
                row_count,
                start_row_id,
                page_size,
                |row_index, encoded_values| {
                    let start = row_index * col_count;
                    let row = &values[start..start + col_count];
                    Row::encode_values_into(row, encoded_values)
                },
            )?
        };
        {
            let table = self
                .catalog_table_exact_mut(catalog_table_name)
                .ok_or_else(|| DbError::sql(format!("unknown table {}", prepared.table_name)))?;
            table.next_row_id = table.next_row_id.max(next_row_id);
        }
        {
            let indexes = Arc::make_mut(&mut self.indexes);
            for index in &prepared.insert_indexes {
                let Some(index_arc) = indexes.get_mut(&index.name) else {
                    return Err(DbError::internal(format!(
                        "runtime index {} is missing",
                        index.name
                    )));
                };
                let Some(RuntimeIndex::Btree { keys, .. }) = Some(Arc::make_mut(index_arc)) else {
                    return Err(DbError::internal(format!(
                        "runtime index {} is not a B-tree",
                        index.name
                    )));
                };
                let mut entries = Vec::with_capacity(row_count);
                for row_index in 0..row_count {
                    let start = row_index * col_count;
                    let row = &values[start..start + col_count];
                    let row_id = start_row_id
                        .checked_add(i64::try_from(row_index).map_err(|_| {
                            DbError::internal("buffered prepared insert row index overflow")
                        })?)
                        .ok_or_else(|| {
                            DbError::internal("buffered prepared insert row id overflow")
                        })?;
                    entries.push((prepared_btree_index_key(index, row)?, row_id));
                }
                keys.insert_row_ids_batch(entries)?;
            }
        }
        self.mark_catalog_table_rows_appended(catalog_table_name, row_count);
        #[cfg(test)]
        BUFFERED_PAGED_INSERT_ROW_COUNT.with(|count| {
            count.set(count.get().saturating_add(row_count as u64));
        });
        Ok(u64::try_from(row_count).unwrap_or(u64::MAX))
    }

    pub(crate) fn execute_prepared_simple_insert_batch_append_only<F>(
        &mut self,
        prepared: &PreparedSimpleInsert,
        row_count: usize,
        params: &mut [Value],
        build_params: &mut F,
        cached_next_row_id: &mut i64,
        page_size: u32,
    ) -> Result<u64>
    where
        F: FnMut(usize, &mut [Value]) -> Result<()>,
    {
        if row_count == 0 {
            return Ok(0);
        }
        let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() else {
            return Err(DbError::internal(
                "append-only batch insert requires a persistent catalog table",
            ));
        };
        let col_count = prepared.columns.len();
        if params.len() < col_count {
            return Err(DbError::sql(format!(
                "prepared insert expected {} parameters but received {}",
                col_count,
                params.len()
            )));
        }

        let start_row_id = *cached_next_row_id;
        let table_name = prepared.table_name.as_str();
        let next_row_id = {
            let Some(TableRowSource::Paged(manifest)) =
                self.tables_mut().get_mut(catalog_table_name)
            else {
                return Err(DbError::internal(format!(
                    "table row source for {} is not paged",
                    prepared.table_name
                )));
            };
            let manifest = Arc::make_mut(manifest);
            manifest.append_batch_encoded_rows(
                row_count,
                start_row_id,
                page_size,
                |row_index, encoded_values| {
                    build_params(row_index, params)?;
                    for (param, column) in params[..col_count].iter_mut().zip(&prepared.columns) {
                        if !value_matches_column_type(param, column.column_type) {
                            let taken = std::mem::replace(param, Value::Null);
                            *param = super::cast_value(taken, column.column_type)?;
                        }
                    }
                    for required in &prepared.required_columns {
                        if matches!(params.get(required.index), Some(Value::Null)) {
                            return Err(DbError::constraint(format!(
                                "column {}.{} may not be NULL",
                                table_name, required.name
                            )));
                        }
                    }
                    Row::encode_values_into(&params[..col_count], encoded_values)
                },
            )?
        };

        *cached_next_row_id = next_row_id;
        self.mark_catalog_table_rows_appended(catalog_table_name, row_count);
        Ok(u64::try_from(row_count).unwrap_or(u64::MAX))
    }

    pub(crate) fn can_use_resident_pk_only_batch_insert(
        &self,
        prepared: &PreparedSimpleInsert,
        row_count: usize,
    ) -> bool {
        if prepared.use_generic_validation
            || prepared.use_generic_index_updates
            || !prepared.check_exprs.is_empty()
            || !prepared.foreign_keys.is_empty()
            || !prepared.generated_columns.is_empty()
            || !prepared.insert_indexes.is_empty()
            || prepared.has_auto_increment
            || self.sync_capture_active()
            || prepared.unique_indexes.len() != 1
        {
            return false;
        }
        let Some(pk_col) = prepared.primary_auto_row_id_column_index else {
            return false;
        };
        let pk_index = &prepared.unique_indexes[0];
        if pk_index.column_indexes.as_slice() != [pk_col]
            || pk_index.predicate_expr.is_some()
            || pk_index.has_covering_payload
            || self.has_native_index_root(&pk_index.name)
        {
            return false;
        }
        if !self
            .catalog
            .index(&pk_index.name)
            .is_some_and(|index| index.fresh && index.kind == IndexKind::Btree)
        {
            return false;
        }
        let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() else {
            return false;
        };
        if !matches!(
            self.tables.get(catalog_table_name),
            Some(TableRowSource::Resident(data))
                if !data.has_tombstoned_rows()
                    && data.row_count().saturating_add(row_count)
                        < PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD
        ) {
            return false;
        }
        matches!(
            self.index(&pk_index.name),
            Some(RuntimeIndex::Btree {
                keys: super::RuntimeBtreeKeys::UniqueInt64(_, deleted),
                covering: None,
            }) if deleted.is_empty()
        )
    }

    pub(crate) fn execute_prepared_simple_insert_batch_resident_pk_only<F>(
        &mut self,
        prepared: &PreparedSimpleInsert,
        row_count: usize,
        params: &mut [Value],
        build_params: &mut F,
        cached_next_row_id: &mut i64,
    ) -> Result<u64>
    where
        F: FnMut(usize, &mut [Value]) -> Result<()>,
    {
        if row_count == 0 {
            return Ok(0);
        }
        let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() else {
            return Err(DbError::internal(
                "resident PK batch insert requires a persistent catalog table",
            ));
        };
        let Some(pk_col) = prepared.primary_auto_row_id_column_index else {
            return Err(DbError::internal(
                "resident PK batch insert requires a primary-key row-id column",
            ));
        };
        let col_count = prepared.columns.len();
        if params.len() < col_count {
            return Err(DbError::sql(format!(
                "prepared insert expected {} parameters but received {}",
                col_count,
                params.len()
            )));
        }
        let pk_index_name = prepared.unique_indexes[0].name.as_str();
        let table_name = prepared.table_name.as_str();
        let mut next_row_id = *cached_next_row_id;
        let mut appended = 0_usize;
        let mut error_out: Option<DbError> = None;

        {
            let tables_map = Arc::make_mut(&mut self.tables);
            let indexes_map = Arc::make_mut(&mut self.indexes);
            let Some(TableRowSource::Resident(data_arc)) = tables_map.get_mut(catalog_table_name)
            else {
                return Err(DbError::internal(format!(
                    "table row source for {table_name} is not resident"
                )));
            };
            let Some(index_arc) = indexes_map.get_mut(pk_index_name) else {
                return Err(DbError::internal(format!(
                    "primary-key index {pk_index_name} is missing"
                )));
            };
            let data = Arc::make_mut(data_arc);
            let RuntimeIndex::Btree { keys, .. } = Arc::make_mut(index_arc) else {
                return Err(DbError::internal(format!(
                    "primary-key index {pk_index_name} is not a B-tree"
                )));
            };
            let super::RuntimeBtreeKeys::UniqueInt64(unique_arc, _) = keys else {
                return Err(DbError::internal(format!(
                    "primary-key index {pk_index_name} is not UniqueInt64"
                )));
            };
            let unique_keys = Arc::make_mut(unique_arc);
            data.reserve_rows(row_count);

            for row_index in 0..row_count {
                if let Err(err) = build_params(row_index, params) {
                    error_out = Some(err);
                    break;
                }
                let mut cast_err = None;
                for (param, column) in params[..col_count].iter_mut().zip(&prepared.columns) {
                    if !value_matches_column_type(param, column.column_type) {
                        let taken = std::mem::replace(param, Value::Null);
                        match super::cast_value(taken, column.column_type) {
                            Ok(casted) => *param = casted,
                            Err(err) => {
                                cast_err = Some(err);
                                break;
                            }
                        }
                    }
                }
                if let Some(err) = cast_err {
                    error_out = Some(err);
                    break;
                }
                let mut null_err = None;
                for required in &prepared.required_columns {
                    if matches!(params.get(required.index), Some(Value::Null)) {
                        null_err = Some(DbError::constraint(format!(
                            "column {}.{} may not be NULL",
                            table_name, required.name
                        )));
                        break;
                    }
                }
                if let Some(err) = null_err {
                    error_out = Some(err);
                    break;
                }
                let row_id = match params.get(pk_col) {
                    Some(Value::Int64(id)) => *id,
                    _ => {
                        error_out = Some(DbError::constraint(format!(
                            "primary key column {}.{} requires INT64 values",
                            table_name, prepared.columns[pk_col].name
                        )));
                        break;
                    }
                };
                if unique_keys.insert(row_id, row_id).is_some() {
                    error_out = Some(DbError::constraint(format!(
                        "unique constraint {pk_index_name} on {table_name} was violated"
                    )));
                    break;
                }
                let mut values = Vec::with_capacity(col_count);
                for slot in &mut params[..col_count] {
                    values.push(std::mem::replace(slot, Value::Null));
                }
                data.push_row(StoredRow { row_id, values });
                if let Some(next) = row_id.checked_add(1)
                    && next > next_row_id
                {
                    next_row_id = next;
                }
                appended += 1;
            }
        }

        *cached_next_row_id = next_row_id;
        if appended > 0 {
            self.mark_catalog_table_rows_appended(catalog_table_name, appended);
        }
        if let Some(err) = error_out {
            return Err(err);
        }
        Ok(u64::try_from(appended).unwrap_or(u64::MAX))
    }

    pub(crate) fn reserve_resident_table_rows(
        &mut self,
        catalog_table_name: &str,
        additional: usize,
    ) {
        if additional == 0 {
            return;
        }
        if let Some(TableRowSource::Resident(data)) = self.tables_mut().get_mut(catalog_table_name)
        {
            Arc::make_mut(&mut Arc::make_mut(data).rows).reserve(additional);
        }
    }

    pub(crate) fn execute_prepared_simple_insert_positional_params_in_place_with_reusable_buffers(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        candidate: &mut Vec<Value>,
        encoded_values: &mut Vec<u8>,
        cached_next_row_id: &mut i64,
        page_size: u32,
    ) -> Result<u64> {
        self.execute_prepared_simple_insert_positional_params_in_place_with_cached_next_row_id_mode(
            prepared,
            params,
            candidate,
            cached_next_row_id,
            page_size,
            Some(encoded_values),
            false,
        )
    }

    pub(crate) fn execute_prepared_simple_insert_positional_params_in_place_with_reusable_buffers_deferred_dirty(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        candidate: &mut Vec<Value>,
        encoded_values: &mut Vec<u8>,
        cached_next_row_id: &mut i64,
        page_size: u32,
    ) -> Result<u64> {
        self.execute_prepared_simple_insert_positional_params_in_place_with_cached_next_row_id_mode(
            prepared,
            params,
            candidate,
            cached_next_row_id,
            page_size,
            Some(encoded_values),
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_prepared_simple_insert_positional_params_in_place_with_cached_next_row_id_mode(
        &mut self,
        prepared: &PreparedSimpleInsert,
        params: &mut [Value],
        candidate: &mut Vec<Value>,
        cached_next_row_id: &mut i64,
        page_size: u32,
        encoded_values: Option<&mut Vec<u8>>,
        defer_dirty_mark: bool,
    ) -> Result<u64> {
        let table_name = prepared.table_name.as_str();
        let mut next_row_id = *cached_next_row_id;
        candidate.clear();

        if params.len() < prepared.columns.len() {
            return Err(DbError::sql(format!(
                "prepared insert expected {} parameters but received {}",
                prepared.columns.len(),
                params.len()
            )));
        }

        if prepared.has_auto_increment {
            for (param, column) in params.iter_mut().zip(&prepared.columns) {
                let mut value = std::mem::replace(param, Value::Null);

                if column.auto_increment {
                    match value {
                        Value::Null => {
                            value = Value::Int64(next_row_id);
                            next_row_id += 1;
                        }
                        Value::Int64(explicit) => {
                            if explicit >= next_row_id {
                                next_row_id = explicit + 1;
                            }
                        }
                        _ => {
                            return Err(DbError::constraint(format!(
                                "auto-increment column {}.{} requires INT64 values",
                                table_name, column.name
                            )));
                        }
                    }
                }

                candidate.push(cast_prepared_owned_value(value, column.column_type)?);
            }
        } else {
            for (param, column) in params.iter_mut().zip(&prepared.columns) {
                let value = std::mem::replace(param, Value::Null);
                candidate.push(cast_prepared_owned_value(value, column.column_type)?);
            }
        }
        apply_prepared_generated_columns(self, prepared, candidate, params)?;

        let apply_options = encoded_values.map_or_else(
            PreparedInsertApplyOptions::caller_tracks_next_row_id,
            |scratch| {
                PreparedInsertApplyOptions::caller_tracks_next_row_id_reusing(
                    scratch,
                    defer_dirty_mark,
                )
            },
        );
        let outcome = self.apply_prepared_simple_insert_candidate_with_next_row_id_mode(
            prepared,
            std::mem::take(candidate),
            next_row_id,
            params,
            page_size,
            apply_options,
        )?;
        if let Some(reusable_candidate) = outcome.reusable_candidate {
            *candidate = reusable_candidate;
        }
        *cached_next_row_id = outcome.next_row_id;
        Ok(outcome.affected_rows)
    }

    fn apply_prepared_simple_insert_candidate(
        &mut self,
        prepared: &PreparedSimpleInsert,
        candidate: Vec<Value>,
        next_row_id: i64,
        params: &[Value],
        page_size: u32,
        preserve_stored_row: bool,
    ) -> Result<(u64, Option<StoredRow>)> {
        self.apply_prepared_simple_insert_candidate_with_next_row_id_mode(
            prepared,
            candidate,
            next_row_id,
            params,
            page_size,
            PreparedInsertApplyOptions::update_catalog(preserve_stored_row),
        )
        .map(|outcome| (outcome.affected_rows, outcome.preserved_stored_row))
    }

    fn apply_prepared_simple_insert_candidate_with_next_row_id_mode(
        &mut self,
        prepared: &PreparedSimpleInsert,
        candidate: Vec<Value>,
        mut next_row_id: i64,
        params: &[Value],
        page_size: u32,
        apply_options: PreparedInsertApplyOptions<'_>,
    ) -> Result<PreparedInsertApplyOutcome> {
        let table_name = prepared.table_name.as_str();
        let preserve_stored_row = apply_options.preserve_stored_row;
        let update_catalog_next_row_id = apply_options.update_catalog_next_row_id;
        let caller_recycles_paged_values = apply_options.paged_append_scratch.is_some();
        let mut local_paged_append_scratch = Vec::new();
        let paged_append_scratch = apply_options
            .paged_append_scratch
            .unwrap_or(&mut local_paged_append_scratch);

        if prepared.use_generic_validation {
            self.validate_row(table_name, &candidate, None, params)?;
        } else {
            validate_prepared_insert(self, prepared, &candidate)?;
        }
        let row_id = prepared
            .primary_auto_row_id_column_index
            .and_then(|column_index| match candidate.get(column_index) {
                Some(Value::Int64(value)) => Some(*value),
                _ => None,
            })
            .unwrap_or_else(|| {
                let row_id = next_row_id;
                next_row_id += 1;
                row_id
            });
        let stored_row = StoredRow {
            row_id,
            values: candidate,
        };
        let index_updates = if prepared.use_generic_index_updates {
            self.prepare_insert_index_updates(table_name, &stored_row, page_size)?
        } else {
            Vec::new()
        };
        let paged_append_prepared =
            if let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() {
                self.try_prepare_catalog_table_paged_row_append(
                    catalog_table_name,
                    &stored_row,
                    page_size,
                    paged_append_scratch,
                )?
            } else {
                None
            };

        if !prepared.use_generic_index_updates {
            apply_prepared_insert_index_updates(
                self,
                prepared,
                &stored_row,
                !prepared.use_generic_validation,
            )?;
        }
        let preserved_stored_row = preserve_stored_row.then(|| stored_row.clone());
        let reusable_candidate = if let Some(catalog_table_name) =
            prepared.catalog_table_name.as_deref()
        {
            if update_catalog_next_row_id {
                self.catalog_table_exact_mut(catalog_table_name)
                    .ok_or_else(|| DbError::sql(format!("unknown table {table_name}")))?
                    .next_row_id = next_row_id;
            }
            if let Some(paged_append_prepared) = paged_append_prepared {
                self.append_prepared_owned_stored_row_to_catalog_paged_row_source(
                    catalog_table_name,
                    stored_row,
                    page_size,
                    paged_append_scratch,
                    paged_append_prepared,
                    caller_recycles_paged_values && !preserve_stored_row,
                )?
            } else if !preserve_stored_row {
                if caller_recycles_paged_values {
                    self.append_owned_stored_row_to_catalog_table_row_source_recycling_paged(
                        catalog_table_name,
                        stored_row,
                        page_size,
                        paged_append_scratch,
                    )?
                } else {
                    self.append_owned_stored_row_to_catalog_table_row_source(
                        catalog_table_name,
                        stored_row,
                        page_size,
                    )?;
                    None
                }
            } else {
                self.append_owned_stored_row_to_catalog_table_row_source(
                    catalog_table_name,
                    stored_row,
                    page_size,
                )?;
                None
            }
        } else {
            if update_catalog_next_row_id {
                self.catalog_table_mut(table_name)
                    .ok_or_else(|| DbError::sql(format!("unknown table {table_name}")))?
                    .next_row_id = next_row_id;
            }
            self.append_owned_stored_row_to_table_row_source(table_name, stored_row, page_size)?;
            None
        };
        if prepared.use_generic_index_updates {
            self.apply_insert_index_updates(index_updates)?;
        }
        if !apply_options.defer_dirty_mark {
            if let Some(catalog_table_name) = prepared.catalog_table_name.as_deref() {
                self.mark_catalog_table_row_appended(catalog_table_name);
            } else {
                self.mark_table_row_appended(table_name);
            }
        }
        Ok(PreparedInsertApplyOutcome {
            affected_rows: 1,
            preserved_stored_row,
            next_row_id,
            reusable_candidate,
        })
    }

    fn catalog_table_exact_mut(&mut self, table_name: &str) -> Option<&mut TableSchema> {
        self.catalog_mut().tables.get_mut(table_name)
    }

    fn mark_catalog_table_row_appended(&mut self, table_name: &str) {
        self.mark_catalog_table_rows_appended(table_name, 1);
    }

    pub(crate) fn mark_catalog_table_rows_appended(&mut self, table_name: &str, count: usize) {
        // Persisted index snapshots are invalidated like any other row append
        // (ADR 0233/0235). The fast catalog paged-append path used to skip
        // this, so a cold insert could leave a stale snapshot published.
        self.invalidate_index_snapshots_for_table(table_name);
        if let Some(delta) = self.paged_mutations.get_mut(table_name) {
            delta.append_count += count;
            return;
        }
        if self.dirty_tables.contains(table_name) {
            return;
        }
        self.dirty_tables_mut().insert(table_name.to_string());
        self.paged_mutations
            .entry(table_name.to_string())
            .or_default()
            .append_count += count;
    }

    pub(crate) fn append_stored_row_to_table_row_source(
        &mut self,
        table_name: &str,
        stored_row: &StoredRow,
        page_size: u32,
    ) -> Result<()> {
        self.append_owned_stored_row_to_table_row_source_with_mode(
            table_name,
            stored_row.clone(),
            page_size,
            false,
        )
    }

    pub(crate) fn append_owned_stored_row_to_table_row_source(
        &mut self,
        table_name: &str,
        stored_row: StoredRow,
        page_size: u32,
    ) -> Result<()> {
        self.append_owned_stored_row_to_table_row_source_with_mode(
            table_name, stored_row, page_size, false,
        )
    }

    fn append_owned_stored_row_to_catalog_table_row_source(
        &mut self,
        table_name: &str,
        stored_row: StoredRow,
        page_size: u32,
    ) -> Result<()> {
        let use_paged_row_storage = self.paged_row_storage;
        let Some(row_source) = self.tables_mut().get_mut(table_name) else {
            return Err(DbError::internal(format!(
                "table row source for {table_name} is missing"
            )));
        };
        match row_source {
            TableRowSource::Resident(data) => {
                let data = Arc::make_mut(data);
                data.push_row(stored_row);
                if use_paged_row_storage
                    && data.row_count() >= PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD
                {
                    let visible_rows = data.visible_rows().cloned().collect::<Vec<_>>();
                    *row_source = TableRowSource::Paged(Arc::new(TablePageManifest::from_rows(
                        &visible_rows,
                        page_size,
                    )?));
                }
                Ok(())
            }
            TableRowSource::Paged(manifest) => {
                Arc::make_mut(manifest).append_row(&stored_row, page_size)
            }
        }
    }

    fn append_owned_stored_row_to_catalog_table_row_source_recycling_paged(
        &mut self,
        table_name: &str,
        mut stored_row: StoredRow,
        page_size: u32,
        encoded_values: &mut Vec<u8>,
    ) -> Result<Option<Vec<Value>>> {
        if !matches!(self.tables.get(table_name), Some(TableRowSource::Paged(_))) {
            self.append_owned_stored_row_to_catalog_table_row_source(
                table_name, stored_row, page_size,
            )?;
            return Ok(None);
        }

        let Some(row_source) = self.tables_mut().get_mut(table_name) else {
            return Err(DbError::internal(format!(
                "table row source for {table_name} is missing"
            )));
        };
        let TableRowSource::Paged(manifest) = row_source else {
            return Err(DbError::internal(
                "paged prepared insert target changed row-source representation",
            ));
        };
        Arc::make_mut(manifest).append_row_with_scratch(&stored_row, page_size, encoded_values)?;
        stored_row.values.clear();
        Ok(Some(stored_row.values))
    }

    fn try_prepare_catalog_table_paged_row_append(
        &mut self,
        table_name: &str,
        stored_row: &StoredRow,
        page_size: u32,
        encoded_values: &mut Vec<u8>,
    ) -> Result<Option<PreparedTablePageAppend>> {
        let Some(row_source) = self.tables_mut().get_mut(table_name) else {
            return Err(DbError::internal(format!(
                "table row source for {table_name} is missing"
            )));
        };
        let TableRowSource::Paged(manifest) = row_source else {
            return Ok(None);
        };
        Arc::make_mut(manifest)
            .try_prepare_append_row_with_scratch(stored_row, page_size, encoded_values)
            .map(Some)
    }

    fn append_prepared_owned_stored_row_to_catalog_paged_row_source(
        &mut self,
        table_name: &str,
        mut stored_row: StoredRow,
        page_size: u32,
        encoded_values: &[u8],
        prepared_append: PreparedTablePageAppend,
        recycle_values: bool,
    ) -> Result<Option<Vec<Value>>> {
        let Some(TableRowSource::Paged(manifest)) = self.tables_mut().get_mut(table_name) else {
            return Err(DbError::internal(
                "paged prepared insert target changed row-source representation",
            ));
        };
        Arc::make_mut(manifest).append_prepared_row_with_scratch(
            &stored_row,
            page_size,
            encoded_values,
            prepared_append,
        )?;
        if recycle_values {
            stored_row.values.clear();
            Ok(Some(stored_row.values))
        } else {
            Ok(None)
        }
    }

    fn append_stored_row_to_table_row_source_preserving_paged(
        &mut self,
        table_name: &str,
        stored_row: &StoredRow,
        page_size: u32,
    ) -> Result<()> {
        self.append_owned_stored_row_to_table_row_source_with_mode(
            table_name,
            stored_row.clone(),
            page_size,
            true,
        )
    }

    fn append_owned_stored_row_to_table_row_source_with_mode(
        &mut self,
        table_name: &str,
        stored_row: StoredRow,
        page_size: u32,
        _preserve_paged: bool,
    ) -> Result<()> {
        if self.temp_table_schema(table_name).is_some() {
            self.temp_table_data_mut(table_name)
                .ok_or_else(|| {
                    DbError::internal(format!("table data for {table_name} is missing"))
                })?
                .push_row(stored_row);
            return Ok(());
        }
        let Some(canonical_table_name) = self.canonical_catalog_table_name(table_name) else {
            return Err(DbError::internal(format!(
                "table row source for {table_name} is missing"
            )));
        };
        let use_paged_row_storage = self.paged_row_storage;
        let Some(row_source) = self.entry_table_row_source_mut(&canonical_table_name) else {
            return Err(DbError::internal(format!(
                "table row source for {table_name} is missing"
            )));
        };
        match row_source {
            TableRowSource::Resident(data) => {
                let data = Arc::make_mut(data);
                data.push_row(stored_row);
                if use_paged_row_storage
                    && data.row_count() >= PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD
                {
                    let visible_rows = data.visible_rows().cloned().collect::<Vec<_>>();
                    *row_source = TableRowSource::Paged(Arc::new(TablePageManifest::from_rows(
                        &visible_rows,
                        page_size,
                    )?));
                }
                Ok(())
            }
            TableRowSource::Paged(manifest) => {
                Arc::make_mut(manifest).append_row(&stored_row, page_size)
            }
        }
    }

    fn apply_row_changes_to_table_row_source(
        &mut self,
        table_name: &str,
        row_changes: &BTreeMap<i64, Option<Vec<Value>>>,
        _page_size: u32,
    ) -> Result<()> {
        if row_changes.is_empty() {
            return Ok(());
        }
        if self.temp_table_schema(table_name).is_some() {
            let table_data = self.temp_table_data_mut(table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            Self::apply_row_changes_to_resident_table_data(table_data, row_changes);
            return Ok(());
        }
        if matches!(
            self.table_row_source(table_name),
            Some(TableRowSource::Resident(_))
        ) {
            let table_data = self.table_data_mut(table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            Self::apply_row_changes_to_resident_table_data(table_data, row_changes);
            return Ok(());
        }
        let manifest = self.take_owned_paged_manifest(table_name)?;
        let updated_manifest = if row_changes.values().all(|change| change.is_none()) {
            let deleted_row_ids = row_changes.keys().copied().collect::<BTreeSet<_>>();
            super::apply_paged_row_deletions_to_owned_manifest(manifest, &deleted_row_ids)?
        } else {
            super::apply_paged_row_changes_to_owned_manifest(manifest, row_changes)?
        };
        self.replace_table_row_source(
            table_name,
            TableRowSource::Paged(Arc::new(updated_manifest)),
        )
    }

    fn apply_delete_row_ids_to_table_row_source(
        &mut self,
        table_name: &str,
        row_ids: &BTreeSet<i64>,
    ) -> Result<()> {
        if row_ids.is_empty() {
            return Ok(());
        }
        if self.temp_table_schema(table_name).is_some() {
            let table_data = self.temp_table_data_mut(table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            table_data.mark_existing_row_set_deleted(row_ids);
            return Ok(());
        }
        if matches!(
            self.table_row_source(table_name),
            Some(TableRowSource::Resident(_))
        ) {
            let table_data = self.table_data_mut(table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            table_data.mark_existing_row_set_deleted(row_ids);
            return Ok(());
        }
        let manifest = self.take_owned_paged_manifest(table_name)?;
        let updated_manifest =
            super::apply_paged_row_deletions_to_owned_manifest(manifest, row_ids)?;
        self.replace_table_row_source(
            table_name,
            TableRowSource::Paged(Arc::new(updated_manifest)),
        )
    }

    fn apply_row_changes_to_resident_table_data(
        table_data: &mut super::TableData,
        row_changes: &BTreeMap<i64, Option<Vec<Value>>>,
    ) {
        let pure_delete = row_changes.values().all(|change| change.is_none());
        if pure_delete {
            table_data.mark_rows_deleted(row_changes.keys());
            return;
        }

        let mut deleted_row_ids = Vec::new();
        for (row_id, change) in row_changes {
            let Some(row_index) = table_data.row_index_by_id(*row_id) else {
                continue;
            };
            match change {
                Some(next_values) => {
                    table_data.replace_row_values(row_index, next_values.clone());
                }
                None => deleted_row_ids.push(*row_id),
            }
        }

        table_data.mark_rows_deleted(deleted_row_ids.iter());
    }

    pub(super) fn execute_insert(
        &mut self,
        statement: &InsertStatement,
        params: &[Value],
        page_size: u32,
    ) -> Result<QueryResult> {
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
        {
            if !statement.returning.is_empty() {
                return Err(DbError::sql(
                    "INSERT ... RETURNING is not supported for view INSTEAD OF triggers",
                ));
            }
            let source_rows = materialize_insert_statement(self, statement, params)?;
            let affected_rows = self.execute_instead_of_triggers(
                &statement.table_name,
                TriggerEvent::Insert,
                source_rows.len(),
                page_size,
            )?;
            return Ok(QueryResult::with_affected_rows(affected_rows));
        }

        if let Some(result) = self.try_execute_rowid_noop_upsert(statement, params, page_size)? {
            return Ok(result);
        }

        if let Some(result) = self.try_execute_in_place_insert(statement, params, page_size)? {
            return Ok(result);
        }

        let table_name = statement.table_name.clone();
        let temporary = self.visible_table_is_temporary(&table_name);
        let source_rows = materialize_insert_statement(self, statement, params)?;
        let mut affected_rows = 0_u64;
        let mut returning_rows = Vec::new();

        for source_row in source_rows {
            let candidate = {
                let mut staged_table = self
                    .table_schema(&table_name)
                    .cloned()
                    .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
                let candidate = build_insert_row_values(
                    self,
                    &mut staged_table,
                    &statement.columns,
                    &source_row,
                    params,
                )?;
                if temporary {
                    self.temp_table_schema_mut(&table_name)
                        .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?
                        .next_row_id = staged_table.next_row_id;
                } else {
                    self.catalog_table_mut(&table_name)
                        .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?
                        .next_row_id = staged_table.next_row_id;
                }
                candidate
            };

            let conflict = if let Some(action) = &statement.on_conflict {
                let target = conflict_target(action)?;
                self.find_conflicting_row(&table_name, &candidate, &target)?
            } else {
                None
            };

            if let Some(conflict) = conflict {
                match statement
                    .on_conflict
                    .as_ref()
                    .ok_or_else(|| DbError::constraint("duplicate key"))?
                {
                    ConflictAction::DoNothing { .. } => {}
                    ConflictAction::DoUpdate {
                        target,
                        assignments,
                        filter,
                    } => {
                        if matches!(target, ConflictTarget::Any) {
                            return Err(DbError::sql(
                                "targetless ON CONFLICT DO UPDATE is not supported",
                            ));
                        }
                        if let Some(updated_row) = self.apply_conflict_update(
                            &table_name,
                            conflict.row_id,
                            &candidate,
                            assignments,
                            filter.as_ref(),
                            params,
                            page_size,
                        )? {
                            affected_rows += 1;
                            if !statement.returning.is_empty() {
                                returning_rows.push(updated_row);
                            }
                        }
                    }
                }
                continue;
            } else if statement.on_conflict.is_none() {
                self.validate_row(&table_name, &candidate, None, params)?;
            }

            if statement.on_conflict.is_some() {
                self.validate_row(&table_name, &candidate, None, params)?;
            }

            let row_id = {
                let table = self
                    .table_schema(&table_name)
                    .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
                primary_row_id(table, &candidate).unwrap_or_else(|| next_row_id(self, &table_name))
            };
            let stored_row = StoredRow {
                row_id,
                values: candidate,
            };
            let index_updates =
                self.prepare_insert_index_updates(&table_name, &stored_row, page_size)?;
            if statement.returning.is_empty() {
                self.append_stored_row_to_table_row_source(&table_name, &stored_row, page_size)?;
            } else {
                self.append_stored_row_to_table_row_source_preserving_paged(
                    &table_name,
                    &stored_row,
                    page_size,
                )?;
            }
            self.apply_insert_index_updates(index_updates)?;
            if !temporary {
                self.mark_table_row_appended(&table_name);
            }
            affected_rows += 1;
            if !statement.returning.is_empty() {
                returning_rows.push(stored_row.clone());
            }
        }

        self.execute_after_triggers(
            &table_name,
            TriggerEvent::Insert,
            affected_rows as usize,
            page_size,
        )?;

        if statement.returning.is_empty() {
            Ok(QueryResult::with_affected_rows(affected_rows))
        } else {
            self.render_returning(&table_name, &returning_rows, &statement.returning, params)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_execute_paged_generic_update(
        &mut self,
        statement: &UpdateStatement,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        assignment_columns: &[usize],
        assignment_only_validation: bool,
        _updates_foreign_key_columns: bool,
        has_referencing_tables: bool,
        _table_indexes: &[crate::catalog::IndexSchema],
        indexes_to_update: &[crate::catalog::IndexSchema],
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        let Some(TableRowSource::Paged(manifest)) = self.table_row_source(&table.name).cloned()
        else {
            return Ok(None);
        };

        let mut affected_rows = 0_u64;
        let mut changed_rows = 0_u64;
        let mut returning_rows = Vec::new();
        let mut row_changes = BTreeMap::new();
        let mut stale_indexes: Vec<String> = Vec::new();
        let index_predicates = indexes_to_update
            .iter()
            .map(super::prepare_index_predicate_expr)
            .collect::<Result<Vec<_>>>()?;
        let simple_resolved_assignments = resolve_simple_update_assignments(
            table,
            &statement.assignments,
            assignment_columns,
            params,
        )?;
        let has_generated_columns = table
            .columns
            .iter()
            .any(|column| column.generated_sql.is_some());
        let single_col_assignment = if !has_generated_columns
            && assignment_columns.len() == 1
            && statement.assignments.len() == 1
        {
            Some(assignment_columns[0])
        } else {
            None
        };
        let simple_btree_index_cols: Option<smallvec::SmallVec<[usize; 8]>> =
            if single_col_assignment.is_some() && !indexes_to_update.is_empty() {
                let mut cols: smallvec::SmallVec<[usize; 8]> = smallvec::SmallVec::new();
                let mut ok = true;
                for index in indexes_to_update {
                    if index.kind != IndexKind::Btree
                        || index.predicate_sql.is_some()
                        || !index.include_columns.is_empty()
                    {
                        ok = false;
                        break;
                    }
                    for col in &index.columns {
                        if col.expression_sql.is_some() {
                            ok = false;
                            break;
                        }
                        let Some(col_name) = col.column_name.as_deref() else {
                            ok = false;
                            break;
                        };
                        let Some(col_idx) = table
                            .columns
                            .iter()
                            .position(|tc| identifiers_equal(&tc.name, col_name))
                        else {
                            ok = false;
                            break;
                        };
                        if !cols.contains(&col_idx) {
                            cols.push(col_idx);
                        }
                    }
                    if !ok {
                        break;
                    }
                }
                ok.then_some(cols)
            } else {
                None
            };
        let mut scratch_old_values: Vec<Value> =
            if single_col_assignment.is_some() && simple_btree_index_cols.is_some() {
                vec![Value::Null; table.columns.len()]
            } else {
                Vec::new()
            };

        for &row_id in matching_row_ids {
            let mut current_row = manifest
                .row_by_id(row_id)?
                .map(|row| StoredRow {
                    row_id,
                    values: row.values().to_vec(),
                })
                .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during UPDATE")))?;
            if let Some(col_idx) = single_col_assignment {
                let new_val = if let Some(simple_resolved_assignments) =
                    simple_resolved_assignments.as_ref()
                {
                    simple_resolved_assignments[0].1.clone()
                } else {
                    let assignment = &statement.assignments[0];
                    let value = if matches!(assignment.expr, Expr::Default) {
                        self.default_value_for_column(&table.columns[col_idx], params)?
                    } else {
                        let dataset =
                            table_row_dataset(table, current_row.values.as_slice(), &table.name);
                        self.eval_expr(
                            &assignment.expr,
                            &dataset,
                            current_row.values.as_slice(),
                            params,
                            &std::collections::BTreeMap::new(),
                            None,
                        )?
                    };
                    super::constraints::coerce_column_value(&table.columns[col_idx], value)?
                };
                if current_row.values[col_idx] == new_val {
                    affected_rows += 1;
                    if !statement.returning.is_empty() {
                        returning_rows.push(current_row);
                    }
                    continue;
                }
                if assignment_only_validation && !has_referencing_tables {
                    if !table.columns[col_idx].nullable && matches!(new_val, Value::Null) {
                        return Err(DbError::constraint(format!(
                            "column {}.{} may not be NULL",
                            table.name, table.columns[col_idx].name
                        )));
                    }
                    if indexes_to_update.is_empty() {
                        current_row.values[col_idx] = new_val;
                    } else if let Some(idx_cols) = simple_btree_index_cols.as_ref() {
                        for &c in idx_cols {
                            scratch_old_values[c] = current_row.values[c].clone();
                        }
                        current_row.values[col_idx] = new_val;
                        for (index, predicate_expr) in
                            indexes_to_update.iter().zip(&index_predicates)
                        {
                            if !index.fresh {
                                if !stale_indexes.contains(&index.name) {
                                    stale_indexes.push(index.name.clone());
                                }
                                continue;
                            }
                            if !apply_runtime_index_update_for_row_change(
                                self,
                                table,
                                index,
                                row_id,
                                &scratch_old_values,
                                &current_row.values,
                                predicate_expr.as_ref(),
                            )? && !stale_indexes.contains(&index.name)
                            {
                                stale_indexes.push(index.name.clone());
                            }
                        }
                        for &c in idx_cols {
                            scratch_old_values[c] = Value::Null;
                        }
                    } else {
                        let old_values = current_row.values.clone();
                        current_row.values[col_idx] = new_val;
                        for (index, predicate_expr) in
                            indexes_to_update.iter().zip(&index_predicates)
                        {
                            if !index.fresh {
                                if !stale_indexes.contains(&index.name) {
                                    stale_indexes.push(index.name.clone());
                                }
                                continue;
                            }
                            if !apply_runtime_index_update_for_row_change(
                                self,
                                table,
                                index,
                                row_id,
                                &old_values,
                                &current_row.values,
                                predicate_expr.as_ref(),
                            )? && !stale_indexes.contains(&index.name)
                            {
                                stale_indexes.push(index.name.clone());
                            }
                        }
                    }
                    if !statement.returning.is_empty() {
                        returning_rows.push(StoredRow {
                            row_id,
                            values: current_row.values.clone(),
                        });
                    }
                    self.record_sync_update_for_row(table, &current_row.values);
                    row_changes.insert(row_id, Some(current_row.values));
                    affected_rows += 1;
                    changed_rows += 1;
                    continue;
                }
                let mut next_values = current_row.values.clone();
                next_values[col_idx] = new_val;
                if assignment_only_validation {
                    validate_assigned_not_null_columns(
                        table,
                        assignment_columns,
                        &next_values,
                        &table.name,
                    )?;
                } else {
                    self.validate_row(&table.name, &next_values, Some(row_id), params)?;
                }
                if has_referencing_tables {
                    self.apply_parent_update_actions(
                        &table.name,
                        table,
                        &current_row.values,
                        &next_values,
                        params,
                        page_size,
                    )?;
                }
                for (index, predicate_expr) in indexes_to_update.iter().zip(&index_predicates) {
                    if !index.fresh {
                        if !stale_indexes.contains(&index.name) {
                            stale_indexes.push(index.name.clone());
                        }
                        continue;
                    }
                    if !apply_runtime_index_update_for_row_change(
                        self,
                        table,
                        index,
                        row_id,
                        &current_row.values,
                        &next_values,
                        predicate_expr.as_ref(),
                    )? && !stale_indexes.contains(&index.name)
                    {
                        stale_indexes.push(index.name.clone());
                    }
                }
                if !statement.returning.is_empty() {
                    returning_rows.push(StoredRow {
                        row_id,
                        values: next_values.clone(),
                    });
                }
                self.record_sync_update_for_row(table, &next_values);
                row_changes.insert(row_id, Some(next_values));
                affected_rows += 1;
                changed_rows += 1;
                continue;
            }
            let mut next_values = current_row.values.clone();
            if let Some(simple_resolved_assignments) = simple_resolved_assignments.as_ref() {
                for (column_index, value) in simple_resolved_assignments {
                    next_values[*column_index] = value.clone();
                }
            } else {
                let current_eval_values = if has_generated_columns {
                    materialize_row_for_generated(self, table, &current_row.values)?
                } else {
                    Cow::Borrowed(current_row.values.as_slice())
                };
                let dataset = table_row_dataset(table, current_eval_values.as_ref(), &table.name);
                for (assignment, column_index) in
                    statement.assignments.iter().zip(assignment_columns)
                {
                    let value = if matches!(assignment.expr, Expr::Default) {
                        self.default_value_for_column(&table.columns[*column_index], params)?
                    } else {
                        self.eval_expr(
                            &assignment.expr,
                            &dataset,
                            current_eval_values.as_ref(),
                            params,
                            &std::collections::BTreeMap::new(),
                            None,
                        )?
                    };
                    next_values[*column_index] = super::constraints::coerce_column_value(
                        &table.columns[*column_index],
                        value,
                    )?;
                }
            }
            if has_generated_columns {
                apply_generated_columns(self, table, &mut next_values, params)?;
            }
            if next_values == current_row.values {
                affected_rows += 1;
                if !statement.returning.is_empty() {
                    returning_rows.push(current_row);
                }
                continue;
            }
            if assignment_only_validation {
                validate_assigned_not_null_columns(
                    table,
                    assignment_columns,
                    &next_values,
                    &table.name,
                )?;
            } else {
                self.validate_row(&table.name, &next_values, Some(row_id), params)?;
            }
            if has_referencing_tables {
                self.apply_parent_update_actions(
                    &table.name,
                    table,
                    &current_row.values,
                    &next_values,
                    params,
                    page_size,
                )?;
            }
            for (index, predicate_expr) in indexes_to_update.iter().zip(&index_predicates) {
                if !index.fresh {
                    if !stale_indexes.contains(&index.name) {
                        stale_indexes.push(index.name.clone());
                    }
                    continue;
                }
                if !apply_runtime_index_update_for_row_change(
                    self,
                    table,
                    index,
                    row_id,
                    &current_row.values,
                    &next_values,
                    predicate_expr.as_ref(),
                )? && !stale_indexes.contains(&index.name)
                {
                    stale_indexes.push(index.name.clone());
                }
            }
            if !statement.returning.is_empty() {
                returning_rows.push(StoredRow {
                    row_id,
                    values: next_values.clone(),
                });
            }
            self.record_sync_update_for_row(table, &next_values);
            row_changes.insert(row_id, Some(next_values));
            affected_rows += 1;
            changed_rows += 1;
        }

        if changed_rows > 0 {
            drop(manifest);
            let owned_manifest = self.take_owned_paged_manifest(&table.name)?;
            let updated_manifest =
                super::apply_paged_row_changes_to_owned_manifest(owned_manifest, &row_changes)?;
            self.replace_table_row_source(
                &table.name,
                TableRowSource::Paged(Arc::new(updated_manifest)),
            )?;
            for (row_id, next_values) in &row_changes {
                if let Some(values) = next_values {
                    self.mark_table_row_dirty(&table.name, 0, *row_id, values);
                }
            }
            if !stale_indexes.is_empty() {
                self.mark_named_indexes_stale(&stale_indexes);
            }
        }

        self.execute_after_triggers(
            &table.name,
            TriggerEvent::Update,
            affected_rows as usize,
            page_size,
        )?;
        if statement.returning.is_empty() {
            Ok(Some(QueryResult::with_affected_rows(affected_rows)))
        } else {
            self.render_returning(&table.name, &returning_rows, &statement.returning, params)
                .map(Some)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_execute_paged_generic_delete(
        &mut self,
        statement: &DeleteStatement,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        has_referencing_tables: bool,
        restrict_children: &[PreparedSimpleDeleteRestrictChild],
        delete_children: &[PreparedDeleteCascadeChild],
        table_indexes: &[crate::catalog::IndexSchema],
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        let Some(TableRowSource::Paged(manifest)) = self.table_row_source(&table.name).cloned()
        else {
            return Ok(None);
        };
        let mut matching_rows = Vec::with_capacity(matching_row_ids.len());
        for &row_id in matching_row_ids {
            let row = manifest
                .row_by_id(row_id)?
                .map(|row| StoredRow {
                    row_id,
                    values: row.values().to_vec(),
                })
                .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during DELETE")))?;
            matching_rows.push(row);
        }
        if !restrict_children.is_empty() {
            for row in &matching_rows {
                for child in restrict_children {
                    if prepared_delete_has_referencing_child(self, child, &row.values)? {
                        return Err(DbError::constraint(format!(
                            "DELETE on {} violates a foreign key from {}",
                            table.name, child.child_table_name
                        )));
                    }
                }
            }
        }
        let stale_indexes = incremental_delete_indexes(self, table, table_indexes, &matching_rows)?;
        // When `restrict_children` is populated, every referencing FK is Restrict/NoAction
        // and was already checked above; only Cascade/SetNull/SetDefault actions remain.
        let needs_parent_delete_actions = has_referencing_tables && restrict_children.is_empty();
        if needs_parent_delete_actions && !delete_children.is_empty() {
            self.apply_parent_delete_actions_rows(
                &table.name,
                table,
                &matching_rows,
                delete_children,
                None,
                None,
                params,
                page_size,
            )?;
        } else if needs_parent_delete_actions {
            for row in &matching_rows {
                self.apply_parent_delete_actions(
                    &table.name,
                    table,
                    &row.values,
                    params,
                    page_size,
                )?;
            }
        }

        if !matching_rows.is_empty() {
            let deleted_row_ids = matching_rows
                .iter()
                .map(|row| row.row_id)
                .collect::<BTreeSet<_>>();
            drop(manifest);
            let manifest = self.take_owned_paged_manifest(&table.name)?;
            let updated_manifest =
                super::apply_paged_row_deletions_to_owned_manifest(manifest, &deleted_row_ids)?;
            self.replace_table_row_source(
                &table.name,
                TableRowSource::Paged(Arc::new(updated_manifest)),
            )?;
            for row in &matching_rows {
                self.mark_table_row_deleted(&table.name, row.row_id);
                self.record_sync_delete_for_row(table, &row.values);
            }
            if !stale_indexes.is_empty() {
                self.mark_named_indexes_stale(&stale_indexes);
            }
        }
        self.execute_after_triggers(
            &table.name,
            TriggerEvent::Delete,
            matching_rows.len(),
            page_size,
        )?;
        if statement.returning.is_empty() {
            Ok(Some(QueryResult::with_affected_rows(
                matching_rows.len() as u64
            )))
        } else {
            self.render_returning(&table.name, &matching_rows, &statement.returning, params)
                .map(Some)
        }
    }

    fn try_execute_resident_restrict_delete(
        &mut self,
        table_name: &str,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        restrict_children: &[PreparedSimpleDeleteRestrictChild],
        table_indexes: &[crate::catalog::IndexSchema],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        if !matches!(
            self.table_row_source(table_name),
            Some(TableRowSource::Resident(_))
        ) {
            return Ok(None);
        }
        if matching_row_ids.is_empty() {
            self.execute_after_triggers(table_name, TriggerEvent::Delete, 0, page_size)?;
            return Ok(Some(QueryResult::with_affected_rows(0)));
        }

        let mut removed_rows = Vec::with_capacity(matching_row_ids.len());
        {
            let table_data = self.table_data(table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            for &row_id in matching_row_ids {
                let row_index = table_data.row_index_by_id(row_id).ok_or_else(|| {
                    DbError::internal(format!("row {row_id} vanished during DELETE"))
                })?;
                removed_rows.push(table_data.rows[row_index].clone());
            }
        }
        if !restrict_children.is_empty() {
            for row in &removed_rows {
                for child in restrict_children {
                    if prepared_delete_has_referencing_child(self, child, &row.values)? {
                        return Err(DbError::constraint(format!(
                            "DELETE on {} violates a foreign key from {}",
                            table.name, child.child_table_name
                        )));
                    }
                }
            }
        }
        let stale_indexes = incremental_delete_indexes(self, table, table_indexes, &removed_rows)?;
        {
            let table_data = self.table_data_mut(table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            table_data.mark_rows_deleted(matching_row_ids.iter());
        }
        for row in &removed_rows {
            self.mark_table_row_deleted(table_name, row.row_id);
            self.record_sync_delete_for_row(table, &row.values);
        }
        if !stale_indexes.is_empty() {
            self.mark_named_indexes_stale(&stale_indexes);
        }
        self.execute_after_triggers(
            table_name,
            TriggerEvent::Delete,
            removed_rows.len(),
            page_size,
        )?;
        Ok(Some(QueryResult::with_affected_rows(
            removed_rows.len() as u64
        )))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_execute_paged_int_arithmetic_update(
        &mut self,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        prepared_update: &PreparedIntArithmeticUpdate,
        _table_indexes: &[crate::catalog::IndexSchema],
        indexes_to_update: &[crate::catalog::IndexSchema],
        returning: &[crate::sql::ast::SelectItem],
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        let Some(target_col) = table.columns.get(prepared_update.column_index) else {
            return Err(DbError::internal(format!(
                "column index {} is invalid for {}",
                prepared_update.column_index, table.name
            )));
        };
        if !matches!(
            self.table_row_source(&table.name),
            Some(TableRowSource::Paged(_))
        ) {
            return Ok(None);
        }
        let resolved_delta = resolve_prepared_simple_value(&prepared_update.delta_source, params)?;

        let returning_spec = if returning.is_empty() {
            None
        } else {
            try_compile_simple_returning_spec(table, &table.name, returning)
        };
        let simple_single_col_indexes_ok = indexes_to_update.iter().all(|index| {
            !index.fresh
                || (index.kind == IndexKind::Btree
                    && index.predicate_sql.is_none()
                    && index.include_columns.is_empty()
                    && index.columns.len() == 1
                    && index.columns[0].expression_sql.is_none()
                    && index.columns[0]
                        .column_name
                        .as_deref()
                        .is_some_and(|name| identifiers_equal(name, &target_col.name)))
        });
        let raw_fast_eligible = matches!(
            target_col.column_type,
            ColumnType::Int64 | ColumnType::Float64
        ) && matches!(
            prepared_update.op,
            crate::sql::ast::BinaryOp::Add | crate::sql::ast::BinaryOp::Sub
        ) && !self.sync_capture_active()
            && !self.reactive_capture_active
            && simple_single_col_indexes_ok
            && (returning.is_empty() || returning_spec.is_some());

        if raw_fast_eligible {
            let need_index_changes = indexes_to_update.iter().any(|idx| idx.fresh);
            let returning_proj = returning_spec.as_ref().map(|(_, cols)| cols.as_slice());
            let owned_manifest = self.take_owned_paged_manifest(&table.name)?;
            let result = super::apply_raw_paged_numeric_arithmetic_update(
                owned_manifest,
                matching_row_ids,
                super::PagedRawArithmeticUpdateSpec {
                    column_index: prepared_update.column_index,
                    column_type: target_col.column_type,
                    nullable: target_col.nullable,
                    op: prepared_update.op,
                    delta: &resolved_delta,
                    collect_index_changes: need_index_changes,
                    returning_projection_indexes: returning_proj,
                },
            );
            let (updated_manifest, raw_outcome) = match result {
                Ok(pair) => pair,
                Err(error) => {
                    return Err(error);
                }
            };
            self.replace_table_row_source(
                &table.name,
                TableRowSource::Paged(Arc::new(updated_manifest)),
            )?;
            if let Some(outcome) = raw_outcome {
                if outcome.changed_rows > 0 {
                    let mut stale_indexes: Vec<String> = Vec::new();
                    for index in indexes_to_update {
                        if !index.fresh && !stale_indexes.contains(&index.name) {
                            stale_indexes.push(index.name.clone());
                        }
                    }
                    if need_index_changes && !outcome.index_changes.is_empty() {
                        let mut old_row = vec![Value::Null; table.columns.len()];
                        let mut new_row = vec![Value::Null; table.columns.len()];
                        for (row_id, old_val, new_val) in outcome.index_changes {
                            old_row[prepared_update.column_index] = old_val;
                            new_row[prepared_update.column_index] = new_val;
                            for index in indexes_to_update {
                                if !index.fresh {
                                    continue;
                                }
                                if !apply_runtime_index_update_for_row_change(
                                    self, table, index, row_id, &old_row, &new_row, None,
                                )? && !stale_indexes.contains(&index.name)
                                {
                                    stale_indexes.push(index.name.clone());
                                }
                            }
                        }
                    }
                    self.mark_paged_table_updated_in_place(
                        &table.name,
                        outcome.pk_locators_preserved,
                    );
                    if !stale_indexes.is_empty() {
                        self.mark_named_indexes_stale(&stale_indexes);
                    }
                }
                self.execute_after_triggers(
                    &table.name,
                    TriggerEvent::Update,
                    outcome.affected_rows as usize,
                    page_size,
                )?;
                if let Some((column_names, _)) = returning_spec {
                    let rows = outcome
                        .returning_rows
                        .into_iter()
                        .map(|(_, values)| QueryRow::new(values))
                        .collect();
                    return Ok(Some(QueryResult::with_rows(column_names, rows)));
                }
                return Ok(Some(QueryResult::with_affected_rows(outcome.affected_rows)));
            }
        }

        let Some(TableRowSource::Paged(manifest)) = self.table_row_source(&table.name).cloned()
        else {
            return Ok(None);
        };
        let mut affected_rows = 0_u64;
        let mut changed_rows = 0_u64;
        let mut row_changes = BTreeMap::new();
        let mut returning_rows = Vec::new();
        let mut stale_indexes: Vec<String> = Vec::new();

        for &row_id in matching_row_ids {
            let current_row = manifest
                .row_by_id(row_id)?
                .map(|row| StoredRow {
                    row_id,
                    values: row.values().to_vec(),
                })
                .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during UPDATE")))?;

            let Some(current_value) = current_row.values.get(prepared_update.column_index) else {
                return Err(DbError::internal(format!(
                    "column index {} is invalid for {}",
                    prepared_update.column_index, table.name
                )));
            };
            let next_value = super::expressions::arithmetic(
                &prepared_update.op,
                current_value.clone(),
                resolved_delta.clone(),
            )?;
            let next_value = super::constraints::coerce_column_value(
                &table.columns[prepared_update.column_index],
                next_value,
            )?;

            if next_value == *current_value {
                affected_rows += 1;
                if !returning.is_empty() {
                    returning_rows.push(current_row);
                }
                continue;
            }

            let mut next_values = current_row.values.clone();
            next_values[prepared_update.column_index] = next_value;
            validate_assigned_not_null_columns(
                table,
                std::slice::from_ref(&prepared_update.column_index),
                &next_values,
                &table.name,
            )?;
            for index in indexes_to_update {
                if !index.fresh {
                    if !stale_indexes.contains(&index.name) {
                        stale_indexes.push(index.name.clone());
                    }
                    continue;
                }
                if !apply_runtime_index_update_for_row_change(
                    self,
                    table,
                    index,
                    row_id,
                    &current_row.values,
                    &next_values,
                    None,
                )? && !stale_indexes.contains(&index.name)
                {
                    stale_indexes.push(index.name.clone());
                }
            }

            self.record_sync_update_for_row(table, &next_values);
            row_changes.insert(row_id, Some(next_values.clone()));
            if !returning.is_empty() {
                returning_rows.push(StoredRow {
                    row_id,
                    values: next_values,
                });
            }
            changed_rows += 1;
            affected_rows += 1;
        }

        if changed_rows > 0 {
            drop(manifest);
            let owned_manifest = self.take_owned_paged_manifest(&table.name)?;
            let updated_manifest =
                super::apply_paged_row_changes_to_owned_manifest(owned_manifest, &row_changes)?;
            self.replace_table_row_source(
                &table.name,
                TableRowSource::Paged(Arc::new(updated_manifest)),
            )?;
            for (row_id, next_values) in &row_changes {
                if let Some(values) = next_values {
                    self.mark_table_row_dirty(&table.name, 0, *row_id, values);
                }
            }
            if !stale_indexes.is_empty() {
                self.mark_named_indexes_stale(&stale_indexes);
            }
        }

        self.execute_after_triggers(
            &table.name,
            TriggerEvent::Update,
            affected_rows as usize,
            page_size,
        )?;
        if returning.is_empty() {
            Ok(Some(QueryResult::with_affected_rows(affected_rows)))
        } else {
            Ok(Some(self.render_returning(
                &table.name,
                &returning_rows,
                returning,
                params,
            )?))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_execute_paged_bool_update(
        &mut self,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        prepared_update: &PreparedBoolUpdate,
        indexes_to_update: &[crate::catalog::IndexSchema],
        returning: &[crate::sql::ast::SelectItem],
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        let Some(TableRowSource::Paged(manifest)) = self.table_row_source(&table.name).cloned()
        else {
            return Ok(None);
        };

        let resolved_value = resolve_prepared_simple_value(&prepared_update.value_source, params)?;
        let resolved_value = super::constraints::coerce_column_value(
            &table.columns[prepared_update.column_index],
            resolved_value,
        )?;

        let mut prepared_indexes = Vec::new();
        let mut stale_indexes: Vec<String> = Vec::new();
        for index in indexes_to_update {
            if !index.fresh || index.kind != IndexKind::Btree {
                if !stale_indexes.contains(&index.name) {
                    stale_indexes.push(index.name.clone());
                }
                continue;
            }
            match prepare_btree_insert_index(self, table, index)? {
                Some(prepared_index) => prepared_indexes.push(prepared_index),
                None => {
                    if !stale_indexes.contains(&index.name) {
                        stale_indexes.push(index.name.clone());
                    }
                }
            }
        }

        let mut affected_rows = 0_u64;
        let mut changed_rows = 0_u64;
        let mut row_changes = BTreeMap::new();
        let mut returning_rows = Vec::new();

        for &row_id in matching_row_ids {
            let current_row = manifest
                .row_by_id(row_id)?
                .map(|row| StoredRow {
                    row_id,
                    values: row.values().to_vec(),
                })
                .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during UPDATE")))?;

            let Some(current_value) = current_row.values.get(prepared_update.column_index) else {
                return Err(DbError::internal(format!(
                    "column index {} is invalid for {}",
                    prepared_update.column_index, table.name
                )));
            };

            if *current_value == resolved_value {
                affected_rows += 1;
                if !returning.is_empty() {
                    returning_rows.push(current_row);
                }
                continue;
            }

            let mut next_values = current_row.values.clone();
            next_values[prepared_update.column_index] = resolved_value.clone();
            validate_assigned_not_null_columns(
                table,
                std::slice::from_ref(&prepared_update.column_index),
                &next_values,
                &table.name,
            )?;
            for index in &prepared_indexes {
                if !apply_prepared_btree_index_update_for_row_change(
                    self,
                    &table.name,
                    index,
                    row_id,
                    &current_row.values,
                    &next_values,
                )? && !stale_indexes.contains(&index.name)
                {
                    stale_indexes.push(index.name.clone());
                }
            }

            self.record_sync_update_for_row(table, &next_values);
            row_changes.insert(row_id, Some(next_values.clone()));
            if !returning.is_empty() {
                returning_rows.push(StoredRow {
                    row_id,
                    values: next_values,
                });
            }
            changed_rows += 1;
            affected_rows += 1;
        }

        if changed_rows > 0 {
            drop(manifest);
            let owned_manifest = self.take_owned_paged_manifest(&table.name)?;
            let updated_manifest =
                super::apply_paged_row_changes_to_owned_manifest(owned_manifest, &row_changes)?;
            self.replace_table_row_source(
                &table.name,
                TableRowSource::Paged(Arc::new(updated_manifest)),
            )?;
            for (row_id, next_values) in &row_changes {
                if let Some(values) = next_values {
                    self.mark_table_row_dirty(&table.name, 0, *row_id, values);
                }
            }
            if !stale_indexes.is_empty() {
                self.mark_named_indexes_stale(&stale_indexes);
            }
        }

        self.execute_after_triggers(
            &table.name,
            TriggerEvent::Update,
            affected_rows as usize,
            page_size,
        )?;
        if returning.is_empty() {
            Ok(Some(QueryResult::with_affected_rows(affected_rows)))
        } else {
            Ok(Some(self.render_returning(
                &table.name,
                &returning_rows,
                returning,
                params,
            )?))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_execute_resident_int_arithmetic_update(
        &mut self,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        prepared_update: &PreparedIntArithmeticUpdate,
        _table_indexes: &[crate::catalog::IndexSchema],
        indexes_to_update: &[crate::catalog::IndexSchema],
        returning: &[crate::sql::ast::SelectItem],
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        let Some(TableRowSource::Resident(_)) = self.table_row_source(&table.name) else {
            return Ok(None);
        };
        let resolved_delta = resolve_prepared_simple_value(&prepared_update.delta_source, params)?;
        let mut affected_rows = 0_u64;
        let mut changed_rows = 0_u64;
        let mut returning_rows = Vec::new();
        let mut stale_indexes: Vec<String> = Vec::new();

        for &row_id in matching_row_ids {
            let (row_index, current_value, old_values) = {
                let Some(table_data) = self.table_data(&table.name) else {
                    return Err(DbError::internal(format!(
                        "table data for {} is missing",
                        table.name
                    )));
                };
                let row_index = table_data.row_index_by_id(row_id).ok_or_else(|| {
                    DbError::internal(format!("row {row_id} vanished during UPDATE"))
                })?;
                let stored_row = &table_data.rows[row_index];
                let current_value = stored_row.values.get(prepared_update.column_index).cloned();
                // Only clone the full old row when an index update needs it
                // for key comparison. When no indexes are touched, the
                // arithmetic update can read just the single column and write
                // it back without materializing the rest of the row.
                let old_values = if indexes_to_update.is_empty() {
                    None
                } else {
                    Some(stored_row.values.clone())
                };
                (row_index, current_value, old_values)
            };

            let Some(current_value) = current_value else {
                return Err(DbError::internal(format!(
                    "column index {} is invalid for {}",
                    prepared_update.column_index, table.name
                )));
            };
            let next_value = super::expressions::arithmetic(
                &prepared_update.op,
                current_value.clone(),
                resolved_delta.clone(),
            )?;
            let next_value = super::constraints::coerce_column_value(
                &table.columns[prepared_update.column_index],
                next_value,
            )?;

            if next_value == current_value {
                affected_rows += 1;
                if !returning.is_empty() {
                    let values = if let Some(values) = old_values.as_ref() {
                        values.clone()
                    } else {
                        let Some(table_data) = self.table_data(&table.name) else {
                            return Err(DbError::internal(format!(
                                "table data for {} is missing",
                                table.name
                            )));
                        };
                        table_data.rows[row_index].values.clone()
                    };
                    returning_rows.push(StoredRow { row_id, values });
                }
                continue;
            }

            if let Some(old_values) = old_values.as_ref() {
                let mut next_values = old_values.clone();
                next_values[prepared_update.column_index] = next_value.clone();
                validate_assigned_not_null_columns(
                    table,
                    std::slice::from_ref(&prepared_update.column_index),
                    &next_values,
                    &table.name,
                )?;
                if !returning.is_empty() {
                    returning_rows.push(StoredRow {
                        row_id,
                        values: next_values.clone(),
                    });
                }
                for index in indexes_to_update {
                    if !index.fresh {
                        if !stale_indexes.contains(&index.name) {
                            stale_indexes.push(index.name.clone());
                        }
                        continue;
                    }
                    if !apply_runtime_index_update_for_row_change(
                        self,
                        table,
                        index,
                        row_id,
                        old_values,
                        &next_values,
                        None,
                    )? && !stale_indexes.contains(&index.name)
                    {
                        stale_indexes.push(index.name.clone());
                    }
                }

                {
                    let Some(table_data) = self.table_data_mut(&table.name) else {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            table.name
                        )));
                    };
                    table_data
                        .replace_row_values(row_index, next_values.clone())
                        .ok_or_else(|| {
                            DbError::internal(format!("row {row_id} vanished during UPDATE"))
                        })?;
                }
                self.mark_table_row_dirty_with_original_values(
                    &table.name,
                    row_index,
                    row_id,
                    old_values,
                    &next_values,
                );
                self.record_sync_update_for_row(table, &next_values);
            } else {
                // No index touches the updated column: write just the changed
                // value back without cloning the rest of the row.
                let next_values = {
                    let Some(table_data) = self.table_data_mut(&table.name) else {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            table.name
                        )));
                    };
                    let old_values = table_data.rows[row_index].values.clone();
                    table_data
                        .replace_value(row_index, prepared_update.column_index, next_value.clone())
                        .ok_or_else(|| {
                            DbError::internal(format!("row {row_id} vanished during UPDATE"))
                        })?;
                    let next_values = table_data.rows[row_index].values.clone();
                    (next_values, old_values)
                };
                let (next_values, old_values) = next_values;
                validate_assigned_not_null_columns(
                    table,
                    std::slice::from_ref(&prepared_update.column_index),
                    &next_values,
                    &table.name,
                )?;
                if !returning.is_empty() {
                    returning_rows.push(StoredRow {
                        row_id,
                        values: next_values.clone(),
                    });
                }
                self.mark_table_row_dirty_with_original_values(
                    &table.name,
                    row_index,
                    row_id,
                    &old_values,
                    &next_values,
                );
                self.record_sync_update_for_row(table, &next_values);
            }
            changed_rows += 1;
            affected_rows += 1;
        }

        if changed_rows > 0 && !stale_indexes.is_empty() {
            self.mark_named_indexes_stale(&stale_indexes);
        }

        self.execute_after_triggers(
            &table.name,
            TriggerEvent::Update,
            affected_rows as usize,
            page_size,
        )?;
        if returning.is_empty() {
            Ok(Some(QueryResult::with_affected_rows(affected_rows)))
        } else {
            Ok(Some(self.render_returning(
                &table.name,
                &returning_rows,
                returning,
                params,
            )?))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_execute_resident_bool_update(
        &mut self,
        table: &crate::catalog::TableSchema,
        matching_row_ids: &[i64],
        prepared_update: &PreparedBoolUpdate,
        indexes_to_update: &[crate::catalog::IndexSchema],
        returning: &[crate::sql::ast::SelectItem],
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        let Some(TableRowSource::Resident(_)) = self.table_row_source(&table.name) else {
            return Ok(None);
        };

        let resolved_value = resolve_prepared_simple_value(&prepared_update.value_source, params)?;
        let resolved_value = super::constraints::coerce_column_value(
            &table.columns[prepared_update.column_index],
            resolved_value,
        )?;

        let mut prepared_indexes = Vec::new();
        let mut stale_indexes: Vec<String> = Vec::new();
        for index in indexes_to_update {
            if !index.fresh || index.kind != IndexKind::Btree {
                if !stale_indexes.contains(&index.name) {
                    stale_indexes.push(index.name.clone());
                }
                continue;
            }
            match prepare_btree_insert_index(self, table, index)? {
                Some(prepared_index) => prepared_indexes.push(prepared_index),
                None => {
                    if !stale_indexes.contains(&index.name) {
                        stale_indexes.push(index.name.clone());
                    }
                }
            }
        }

        let mut affected_rows = 0_u64;
        let mut changed_rows = 0_u64;
        let mut returning_rows = Vec::new();

        for &row_id in matching_row_ids {
            let (row_index, current_value, old_values) = {
                let Some(table_data) = self.table_data(&table.name) else {
                    return Err(DbError::internal(format!(
                        "table data for {} is missing",
                        table.name
                    )));
                };
                let row_index = table_data.row_index_by_id(row_id).ok_or_else(|| {
                    DbError::internal(format!("row {row_id} vanished during UPDATE"))
                })?;
                let stored_row = &table_data.rows[row_index];
                let current_value = stored_row.values.get(prepared_update.column_index).cloned();
                let old_values = if prepared_indexes.is_empty() {
                    None
                } else {
                    Some(stored_row.values.clone())
                };
                (row_index, current_value, old_values)
            };

            let Some(current_value) = current_value else {
                return Err(DbError::internal(format!(
                    "column index {} is invalid for {}",
                    prepared_update.column_index, table.name
                )));
            };

            if current_value == resolved_value {
                affected_rows += 1;
                if !returning.is_empty() {
                    let values = if let Some(values) = old_values.as_ref() {
                        values.clone()
                    } else {
                        let Some(table_data) = self.table_data(&table.name) else {
                            return Err(DbError::internal(format!(
                                "table data for {} is missing",
                                table.name
                            )));
                        };
                        table_data.rows[row_index].values.clone()
                    };
                    returning_rows.push(StoredRow { row_id, values });
                }
                continue;
            }

            if let Some(old_values) = old_values.as_ref() {
                let mut next_values = old_values.clone();
                next_values[prepared_update.column_index] = resolved_value.clone();
                validate_assigned_not_null_columns(
                    table,
                    std::slice::from_ref(&prepared_update.column_index),
                    &next_values,
                    &table.name,
                )?;
                for index in &prepared_indexes {
                    if !apply_prepared_btree_index_update_for_row_change(
                        self,
                        &table.name,
                        index,
                        row_id,
                        old_values,
                        &next_values,
                    )? && !stale_indexes.contains(&index.name)
                    {
                        stale_indexes.push(index.name.clone());
                    }
                }
                {
                    let Some(table_data) = self.table_data_mut(&table.name) else {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            table.name
                        )));
                    };
                    table_data
                        .replace_row_values(row_index, next_values.clone())
                        .ok_or_else(|| {
                            DbError::internal(format!("row {row_id} vanished during UPDATE"))
                        })?;
                }
                self.mark_table_row_dirty_with_original_values(
                    &table.name,
                    row_index,
                    row_id,
                    old_values,
                    &next_values,
                );
                self.record_sync_update_for_row(table, &next_values);
                if !returning.is_empty() {
                    returning_rows.push(StoredRow {
                        row_id,
                        values: next_values,
                    });
                }
            } else {
                let (next_values, old_values) = {
                    let Some(table_data) = self.table_data_mut(&table.name) else {
                        return Err(DbError::internal(format!(
                            "table data for {} is missing",
                            table.name
                        )));
                    };
                    let old_values = table_data.rows[row_index].values.clone();
                    table_data
                        .replace_value(
                            row_index,
                            prepared_update.column_index,
                            resolved_value.clone(),
                        )
                        .ok_or_else(|| {
                            DbError::internal(format!("row {row_id} vanished during UPDATE"))
                        })?;
                    let next_values = table_data.rows[row_index].values.clone();
                    (next_values, old_values)
                };
                validate_assigned_not_null_columns(
                    table,
                    std::slice::from_ref(&prepared_update.column_index),
                    &next_values,
                    &table.name,
                )?;
                if !returning.is_empty() {
                    returning_rows.push(StoredRow {
                        row_id,
                        values: next_values.clone(),
                    });
                }
                self.mark_table_row_dirty_with_original_values(
                    &table.name,
                    row_index,
                    row_id,
                    &old_values,
                    &next_values,
                );
                self.record_sync_update_for_row(table, &next_values);
            }

            changed_rows += 1;
            affected_rows += 1;
        }

        if changed_rows > 0 && !stale_indexes.is_empty() {
            self.mark_named_indexes_stale(&stale_indexes);
        }

        self.execute_after_triggers(
            &table.name,
            TriggerEvent::Update,
            affected_rows as usize,
            page_size,
        )?;
        if returning.is_empty() {
            Ok(Some(QueryResult::with_affected_rows(affected_rows)))
        } else {
            Ok(Some(self.render_returning(
                &table.name,
                &returning_rows,
                returning,
                params,
            )?))
        }
    }

    pub(super) fn execute_update(
        &mut self,
        statement: &UpdateStatement,
        params: &[Value],
        page_size: u32,
    ) -> Result<QueryResult> {
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
        {
            if !statement.returning.is_empty() {
                return Err(DbError::sql(
                    "UPDATE ... RETURNING is not supported for view INSTEAD OF triggers",
                ));
            }
            let affected = view_match_count(
                self,
                &statement.table_name,
                statement.filter.as_ref(),
                params,
            )?;
            let affected = self.execute_instead_of_triggers(
                &statement.table_name,
                TriggerEvent::Update,
                affected,
                page_size,
            )?;
            return Ok(QueryResult::with_affected_rows(affected));
        }

        let table_name = statement.table_name.clone();
        let table = self
            .table_schema(&table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        let matching_row_ids = matching_row_ids(
            self,
            &table_name,
            &table_name,
            &table,
            statement.filter.as_ref(),
            params,
        )?;
        let table_indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .cloned()
            .collect::<Vec<_>>();
        let mut stale_indexes: Vec<String> = Vec::new();
        let assignment_columns = statement
            .assignments
            .iter()
            .map(|assignment| {
                let column_index = table
                    .columns
                    .iter()
                    .position(|column| column.name == assignment.column_name)
                    .ok_or_else(|| {
                        DbError::sql(format!("unknown column {}", assignment.column_name))
                    })?;
                if table.columns[column_index].generated_sql.is_some() {
                    return Err(DbError::sql(format!(
                        "cannot UPDATE generated column {}.{}",
                        table.name, assignment.column_name
                    )));
                }
                Ok(column_index)
            })
            .collect::<Result<Vec<_>>>()?;
        let updates_foreign_key_columns =
            assignment_targets_foreign_key_columns(&table, &assignment_columns);
        let has_referencing_tables = !table.temporary
            && assignment_targets_referenced_parent_key_columns(self, &table, &assignment_columns);
        let indexes_to_update = table_indexes
            .iter()
            .filter(|index| index_might_change_for_assignments(&table, index, &assignment_columns))
            .cloned()
            .collect::<Vec<_>>();
        let assignment_only_validation = !updates_foreign_key_columns
            && table.checks.is_empty()
            && table
                .columns
                .iter()
                .all(|column| column.generated_sql.is_none() && column.checks.is_empty())
            && !unique_indexes_for_table(self, &table)
                .into_iter()
                .any(|index| {
                    index_might_change_for_assignments(&table, index, &assignment_columns)
                });

        let updates_single_row_fast_path = assignment_only_validation
            && !has_referencing_tables
            && !updates_foreign_key_columns
            && matching_row_ids.len() == 1;
        if !table.temporary
            && assignment_only_validation
            && !has_referencing_tables
            && !updates_foreign_key_columns
        {
            if let Some(prepared_update) =
                compile_prepared_bool_update(statement, &table, &assignment_columns)
                && let Some(result) = self.try_execute_paged_bool_update(
                    &table,
                    &matching_row_ids,
                    &prepared_update,
                    &indexes_to_update,
                    &statement.returning,
                    params,
                    page_size,
                )?
            {
                return Ok(result);
            }
            if let Some(prepared_update) =
                compile_int_arithmetic_update(statement, &table, &assignment_columns)
                && let Some(result) = self.try_execute_paged_int_arithmetic_update(
                    &table,
                    &matching_row_ids,
                    &prepared_update,
                    &table_indexes,
                    &indexes_to_update,
                    &statement.returning,
                    params,
                    page_size,
                )?
            {
                return Ok(result);
            }
        }
        if !table.temporary
            && let Some(result) = self.try_execute_paged_generic_update(
                statement,
                &table,
                &matching_row_ids,
                &assignment_columns,
                assignment_only_validation,
                updates_foreign_key_columns,
                has_referencing_tables,
                &table_indexes,
                &indexes_to_update,
                params,
                page_size,
            )?
        {
            return Ok(result);
        }
        if assignment_only_validation && !has_referencing_tables && !updates_foreign_key_columns {
            if let Some(prepared_update) =
                compile_prepared_bool_update(statement, &table, &assignment_columns)
                && let Some(result) = self.try_execute_resident_bool_update(
                    &table,
                    &matching_row_ids,
                    &prepared_update,
                    &indexes_to_update,
                    &statement.returning,
                    params,
                    page_size,
                )?
            {
                return Ok(result);
            }
            if let Some(prepared_update) =
                compile_int_arithmetic_update(statement, &table, &assignment_columns)
                && let Some(result) = self.try_execute_resident_int_arithmetic_update(
                    &table,
                    &matching_row_ids,
                    &prepared_update,
                    &table_indexes,
                    &indexes_to_update,
                    &statement.returning,
                    params,
                    page_size,
                )?
            {
                return Ok(result);
            }
        }
        if updates_single_row_fast_path && assignment_columns.len() == 1 {
            let Some(single_row_id) = matching_row_ids.first().copied() else {
                return Err(DbError::internal(
                    "single-row UPDATE optimization expected one matching row id",
                ));
            };
            let Some(column_index) = assignment_columns.first().copied() else {
                return Err(DbError::internal(
                    "single-row UPDATE optimization expected one assignment column",
                ));
            };
            if table
                .columns
                .get(column_index)
                .is_some_and(|column| column.name.eq_ignore_ascii_case("email"))
            {
                let Some(Assignment {
                    expr: Expr::Parameter(param_index),
                    ..
                }) = statement.assignments.first()
                else {
                    return Err(DbError::internal(
                        "single-row UPDATE optimization expected parameter assignment",
                    ));
                };
                let Some(new_email) = params.get(param_index.saturating_sub(1)).cloned() else {
                    return Err(DbError::sql(format!(
                        "parameter ${param_index} was not provided"
                    )));
                };
                let next_email = super::constraints::coerce_column_value(
                    &table.columns[column_index],
                    new_email,
                )?;
                if indexes_to_update.is_empty() {
                    if !table.columns[column_index].nullable && matches!(next_email, Value::Null) {
                        return Err(DbError::constraint(format!(
                            "column {}.{} may not be NULL",
                            table_name, table.columns[column_index].name
                        )));
                    }
                    let (row_index, returning_values, updated_values) = {
                        let Some(table_data) = self.table_data_mut(&table_name) else {
                            return Err(DbError::internal(format!(
                                "table data for {table_name} is missing"
                            )));
                        };
                        let Some(row_index) = table_data.row_index_by_id(single_row_id) else {
                            return Err(DbError::internal(format!(
                                "row {single_row_id} vanished during UPDATE"
                            )));
                        };
                        let Some(current_value) =
                            table_data.rows[row_index].values.get(column_index)
                        else {
                            return Err(DbError::internal(format!(
                                "column index {column_index} is invalid for {table_name}"
                            )));
                        };
                        let mut updated_values = None;
                        if current_value != &next_email {
                            table_data
                                .replace_value(row_index, column_index, next_email)
                                .ok_or_else(|| {
                                    DbError::internal(format!(
                                        "column index {column_index} is invalid for {table_name}"
                                    ))
                                })?;
                            updated_values = Some(table_data.rows[row_index].values.clone());
                        }
                        let returning_values = table_data.rows[row_index].values.clone();
                        (row_index, returning_values, updated_values)
                    };
                    if let Some(updated_values) = updated_values {
                        self.mark_table_row_dirty(
                            &table_name,
                            row_index,
                            single_row_id,
                            &updated_values,
                        );
                        self.record_sync_update_for_row(&table, &updated_values);
                    }
                    self.execute_after_triggers(&table_name, TriggerEvent::Update, 1, page_size)?;
                    if statement.returning.is_empty() {
                        return Ok(QueryResult::with_affected_rows(1));
                    }
                    let returning_row = StoredRow {
                        row_id: single_row_id,
                        values: returning_values,
                    };
                    return self.render_returning(
                        &table_name,
                        std::slice::from_ref(&returning_row),
                        &statement.returning,
                        params,
                    );
                };
                let (row_index, current_row) = {
                    let Some(table_data) = self.table_data(&table_name) else {
                        return Err(DbError::internal(format!(
                            "table data for {table_name} is missing"
                        )));
                    };
                    let Some(row_index) = table_data.row_index_by_id(single_row_id) else {
                        return Err(DbError::internal(format!(
                            "row {single_row_id} vanished during UPDATE"
                        )));
                    };
                    (row_index, table_data.rows[row_index].clone())
                };

                let mut next_values = current_row.values.clone();
                let Some(slot) = next_values.get_mut(column_index) else {
                    return Err(DbError::internal(format!(
                        "column index {column_index} is invalid for {table_name}"
                    )));
                };
                *slot = next_email;
                validate_assigned_not_null_columns(
                    &table,
                    &assignment_columns,
                    &next_values,
                    &table_name,
                )?;

                if current_row.values != next_values {
                    for index in &indexes_to_update {
                        if !index.fresh {
                            if !stale_indexes.contains(&index.name) {
                                stale_indexes.push(index.name.clone());
                            }
                            continue;
                        }
                        if !apply_runtime_index_update_for_row_change(
                            self,
                            &table,
                            index,
                            single_row_id,
                            &current_row.values,
                            &next_values,
                            None,
                        )? && !stale_indexes.contains(&index.name)
                        {
                            stale_indexes.push(index.name.clone());
                        }
                    }
                }
                let (target_index, returning_values, updated_values, mark_indexes_stale) = {
                    let Some(table_data) = self.table_data_mut(&table_name) else {
                        return Err(DbError::internal(format!(
                            "table data for {table_name} is missing"
                        )));
                    };
                    let Some(target_index) = table_data.row_index_by_id(single_row_id) else {
                        return Err(DbError::internal(format!(
                            "row {single_row_id} vanished during UPDATE"
                        )));
                    };
                    if target_index != row_index {
                        return Err(DbError::internal(format!(
                            "row {single_row_id} shifted during UPDATE"
                        )));
                    }
                    if current_row.values != next_values {
                        table_data
                            .replace_row_values(target_index, next_values.clone())
                            .ok_or_else(|| {
                                DbError::internal(format!(
                                    "row {single_row_id} vanished during UPDATE"
                                ))
                            })?;
                        let updated_values = table_data.rows[target_index].values.clone();
                        let stale_now = !stale_indexes.is_empty();
                        (
                            target_index,
                            table_data.rows[target_index].values.clone(),
                            Some(updated_values),
                            stale_now,
                        )
                    } else {
                        (
                            target_index,
                            table_data.rows[target_index].values.clone(),
                            None,
                            false,
                        )
                    }
                };
                if let Some(updated_values) = updated_values {
                    if mark_indexes_stale {
                        self.mark_indexes_stale_for_table(&table_name);
                    }
                    self.mark_table_row_dirty(
                        &table_name,
                        target_index,
                        single_row_id,
                        &updated_values,
                    );
                    self.record_sync_update_for_row(&table, &updated_values);
                }
                self.execute_after_triggers(&table_name, TriggerEvent::Update, 1, page_size)?;
                if statement.returning.is_empty() {
                    return Ok(QueryResult::with_affected_rows(1));
                } else {
                    let returning_row = StoredRow {
                        row_id: single_row_id,
                        values: if current_row.values == next_values {
                            current_row.values
                        } else {
                            returning_values
                        },
                    };
                    return self.render_returning(
                        &table_name,
                        std::slice::from_ref(&returning_row),
                        &statement.returning,
                        params,
                    );
                }
            }
        }

        let mut affected_rows = 0_u64;
        let mut changed_rows = 0_u64;
        let mut returning_rows = Vec::new();
        let mut stale_indexes: Vec<String> = Vec::new();
        let simple_resolved_assignments = resolve_simple_update_assignments(
            &table,
            &statement.assignments,
            &assignment_columns,
            params,
        )?;
        let has_generated_columns = table
            .columns
            .iter()
            .any(|column| column.generated_sql.is_some());
        for row_id in matching_row_ids {
            let (row_index, current_row) = {
                let table_data = self.table_data(&table_name).ok_or_else(|| {
                    DbError::internal(format!("table data for {table_name} is missing"))
                })?;
                let row_index = table_data.row_index_by_id(row_id).ok_or_else(|| {
                    DbError::internal(format!("row {row_id} vanished during UPDATE"))
                })?;
                (row_index, table_data.rows[row_index].clone())
            };
            let mut next_values = current_row.values.clone();
            if let Some(simple_resolved_assignments) = simple_resolved_assignments.as_ref() {
                for (column_index, value) in simple_resolved_assignments {
                    next_values[*column_index] = value.clone();
                }
            } else {
                let current_eval_values = if has_generated_columns {
                    materialize_row_for_generated(self, &table, &current_row.values)?
                } else {
                    Cow::Borrowed(current_row.values.as_slice())
                };
                let dataset = table_row_dataset(&table, current_eval_values.as_ref(), &table_name);
                for (assignment, column_index) in
                    statement.assignments.iter().zip(&assignment_columns)
                {
                    let value = if matches!(assignment.expr, Expr::Default) {
                        self.default_value_for_column(&table.columns[*column_index], params)?
                    } else {
                        self.eval_expr(
                            &assignment.expr,
                            &dataset,
                            current_eval_values.as_ref(),
                            params,
                            &std::collections::BTreeMap::new(),
                            None,
                        )?
                    };
                    next_values[*column_index] = super::constraints::coerce_column_value(
                        &table.columns[*column_index],
                        value,
                    )?;
                }
            }
            if has_generated_columns {
                apply_generated_columns(self, &table, &mut next_values, params)?;
            }
            if next_values == current_row.values {
                affected_rows += 1;
                if !statement.returning.is_empty() {
                    returning_rows.push(current_row);
                }
                continue;
            }
            if has_referencing_tables {
                self.apply_parent_update_actions(
                    &table_name,
                    &table,
                    &current_row.values,
                    &next_values,
                    params,
                    page_size,
                )?;
            }
            if assignment_only_validation {
                validate_assigned_not_null_columns(
                    &table,
                    &assignment_columns,
                    &next_values,
                    &table_name,
                )?;
            } else {
                self.validate_row(&table_name, &next_values, Some(row_id), params)?;
            }
            for index in &indexes_to_update {
                if !index.fresh {
                    if !stale_indexes.contains(&index.name) {
                        stale_indexes.push(index.name.clone());
                    }
                    continue;
                }
                if !apply_runtime_index_update_for_row_change(
                    self,
                    &table,
                    index,
                    row_id,
                    &current_row.values,
                    &next_values,
                    None,
                )? && !stale_indexes.contains(&index.name)
                {
                    stale_indexes.push(index.name.clone());
                }
            }
            let returning_values = if statement.returning.is_empty() {
                None
            } else {
                Some(next_values.clone())
            };
            self.table_data_mut(&table_name)
                .ok_or_else(|| {
                    DbError::internal(format!("table data for {table_name} is missing"))
                })?
                .replace_row_values(row_index, next_values.clone())
                .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during UPDATE")))?;
            self.mark_table_row_dirty(&table_name, row_index, row_id, &next_values);
            self.record_sync_update_for_row(&table, &next_values);
            if let Some(values) = returning_values {
                returning_rows.push(StoredRow { row_id, values });
            }
            affected_rows += 1;
            changed_rows += 1;
        }

        if changed_rows > 0 && !stale_indexes.is_empty() {
            self.mark_named_indexes_stale(&stale_indexes);
        }

        self.execute_after_triggers(
            &table_name,
            TriggerEvent::Update,
            affected_rows as usize,
            page_size,
        )?;
        if statement.returning.is_empty() {
            Ok(QueryResult::with_affected_rows(affected_rows))
        } else {
            self.render_returning(&table_name, &returning_rows, &statement.returning, params)
        }
    }

    pub(super) fn execute_delete(
        &mut self,
        statement: &DeleteStatement,
        params: &[Value],
        page_size: u32,
    ) -> Result<QueryResult> {
        if self
            .visible_view(&statement.table_name, super::NameResolutionScope::Session)
            .is_some()
        {
            if !statement.returning.is_empty() {
                return Err(DbError::sql(
                    "DELETE ... RETURNING is not supported for view INSTEAD OF triggers",
                ));
            }
            let affected = view_match_count(
                self,
                &statement.table_name,
                statement.filter.as_ref(),
                params,
            )?;
            let affected = self.execute_instead_of_triggers(
                &statement.table_name,
                TriggerEvent::Delete,
                affected,
                page_size,
            )?;
            return Ok(QueryResult::with_affected_rows(affected));
        }

        let table_name = statement.table_name.clone();
        let table = self
            .table_schema(&table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        let matching_row_ids = matching_row_ids(
            self,
            &table_name,
            &table_name,
            &table,
            statement.filter.as_ref(),
            params,
        )?;
        let restrict_children_prepared = if table.temporary {
            Some(Vec::new())
        } else {
            prepare_simple_delete_restrict_children(self, &table)?
        };
        let restrict_only_delete = restrict_children_prepared.is_some();
        let restrict_children = restrict_children_prepared.unwrap_or_default();
        let table_indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .cloned()
            .collect::<Vec<_>>();
        if statement.returning.is_empty()
            && restrict_only_delete
            && let Some(result) = self.try_execute_resident_restrict_delete(
                &table_name,
                &table,
                &matching_row_ids,
                &restrict_children,
                &table_indexes,
                page_size,
            )?
        {
            return Ok(result);
        };
        let delete_children = if table.temporary {
            Vec::new()
        } else {
            collect_parent_delete_children(self, &table)?
        };
        let has_referencing_tables = !table.temporary && !delete_children.is_empty();
        if !table.temporary
            && let Some(result) = self.try_execute_paged_generic_delete(
                statement,
                &table,
                &matching_row_ids,
                has_referencing_tables,
                &restrict_children,
                &delete_children,
                &table_indexes,
                params,
                page_size,
            )?
        {
            return Ok(result);
        }
        if statement.returning.is_empty() && !has_referencing_tables {
            let mut row_indices = {
                let table_data = self.table_data(&table_name).ok_or_else(|| {
                    DbError::internal(format!("table data for {table_name} is missing"))
                })?;
                let mut indices = Vec::with_capacity(matching_row_ids.len());
                for &row_id in &matching_row_ids {
                    let row_index = table_data.row_index_by_id(row_id).ok_or_else(|| {
                        DbError::internal(format!("row {row_id} vanished during DELETE"))
                    })?;
                    indices.push(row_index);
                }
                indices
            };
            row_indices.sort_unstable_by(|left, right| right.cmp(left));
            let removed_count = row_indices.len();
            if !row_indices.is_empty() {
                let removed_rows = {
                    let table_data = self.table_data_mut(&table_name).ok_or_else(|| {
                        DbError::internal(format!("table data for {table_name} is missing"))
                    })?;
                    let mut removed = Vec::with_capacity(row_indices.len());
                    for &row_index in &row_indices {
                        removed.push(table_data.rows[row_index].clone());
                    }
                    table_data.mark_rows_deleted(matching_row_ids.iter());
                    removed
                };
                let stale_indexes =
                    incremental_delete_indexes(self, &table, &table_indexes, &removed_rows)?;
                for row in &removed_rows {
                    self.mark_table_row_deleted(&table_name, row.row_id);
                    self.record_sync_delete_for_row(&table, &row.values);
                }
                if !stale_indexes.is_empty() {
                    self.mark_named_indexes_stale(&stale_indexes);
                }
            }
            self.execute_after_triggers(
                &table_name,
                TriggerEvent::Delete,
                removed_count,
                page_size,
            )?;
            return Ok(QueryResult::with_affected_rows(removed_count as u64));
        }
        let matching_rows = {
            let table_data = self.table_data(&table_name).ok_or_else(|| {
                DbError::internal(format!("table data for {table_name} is missing"))
            })?;
            let mut rows = Vec::with_capacity(matching_row_ids.len());
            for &row_id in &matching_row_ids {
                let row_index = table_data.row_index_by_id(row_id).ok_or_else(|| {
                    DbError::internal(format!("row {row_id} vanished during DELETE"))
                })?;
                rows.push(table_data.rows[row_index].clone());
            }
            rows
        };
        if has_referencing_tables && !delete_children.is_empty() {
            self.apply_parent_delete_actions_rows(
                &table_name,
                &table,
                &matching_rows,
                &delete_children,
                None,
                None,
                params,
                page_size,
            )?;
        } else if has_referencing_tables {
            for row in &matching_rows {
                self.apply_parent_delete_actions(
                    &table_name,
                    &table,
                    &row.values,
                    params,
                    page_size,
                )?;
            }
        }
        let stale_indexes =
            incremental_delete_indexes(self, &table, &table_indexes, &matching_rows)?;
        let matching_row_id_set = matching_row_ids
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        self.table_data_mut(&table_name)
            .ok_or_else(|| DbError::internal(format!("table data for {table_name} is missing")))?
            .mark_rows_deleted(matching_row_id_set.iter());

        if !matching_row_ids.is_empty() {
            for row in &matching_rows {
                self.mark_table_row_deleted(&table_name, row.row_id);
                self.record_sync_delete_for_row(&table, &row.values);
            }
        }
        if !stale_indexes.is_empty() {
            self.mark_named_indexes_stale(&stale_indexes);
        }

        self.execute_after_triggers(
            &table_name,
            TriggerEvent::Delete,
            matching_rows.len(),
            page_size,
        )?;
        if statement.returning.is_empty() {
            Ok(QueryResult::with_affected_rows(matching_rows.len() as u64))
        } else {
            self.render_returning(&table_name, &matching_rows, &statement.returning, params)
        }
    }

    fn try_execute_rowid_noop_upsert(
        &mut self,
        statement: &InsertStatement,
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        if !statement.returning.is_empty()
            || self.visible_table_is_temporary(&statement.table_name)
            || self.has_table_trigger(&statement.table_name, TriggerEvent::Insert)
            || self.has_table_trigger(&statement.table_name, TriggerEvent::Update)
        {
            return Ok(None);
        }
        let Some(ConflictAction::DoUpdate {
            target,
            assignments,
            filter: None,
        }) = statement.on_conflict.as_ref()
        else {
            return Ok(None);
        };
        let table = self
            .table_schema(&statement.table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", statement.table_name)))?;
        let Some(row_id_column) = row_id_alias_column_name(&table) else {
            return Ok(None);
        };
        match target {
            ConflictTarget::Columns(columns)
                if columns.len() == 1 && identifiers_equal(&columns[0], row_id_column) => {}
            _ => return Ok(None),
        }
        let InsertSource::Values(rows) = &statement.source else {
            return Ok(None);
        };
        if rows.len() != 1 {
            return Ok(None);
        }

        if let Some(noop_candidate) =
            self.try_materialize_rowid_noop_upsert_candidate(&table, statement, params)?
        {
            let Some(row_source) = self.table_row_source(&table.name) else {
                return Ok(None);
            };
            let Some(current_ref) = row_source.row_by_id(noop_candidate.row_id)? else {
                return Ok(None);
            };
            let current_values = current_ref.values();
            let mut noop_update = true;
            for assignment in assignments {
                let Some(target_column_index) = table
                    .columns
                    .iter()
                    .position(|column| identifiers_equal(&column.name, &assignment.column_name))
                else {
                    return Ok(None);
                };
                if table.columns[target_column_index].generated_sql.is_some() {
                    return Ok(None);
                }
                let value = match &assignment.expr {
                    Expr::Column {
                        table: Some(source_table),
                        column: source_column,
                    } if identifiers_equal(source_table, "excluded") => {
                        let Some(source_column_index) = table
                            .columns
                            .iter()
                            .position(|column| identifiers_equal(&column.name, source_column))
                        else {
                            return Ok(None);
                        };
                        noop_candidate.candidate[source_column_index].clone()
                    }
                    _ => {
                        let Some(value_source) =
                            compile_prepared_simple_value_source(&assignment.expr)
                        else {
                            return Ok(None);
                        };
                        resolve_prepared_simple_value(&value_source, params)?
                    }
                };
                let value = super::constraints::coerce_column_value(
                    &table.columns[target_column_index],
                    value,
                )?;
                if current_values.get(target_column_index) != Some(&value) {
                    noop_update = false;
                    break;
                }
            }
            if noop_update {
                return Ok(Some(QueryResult::with_affected_rows(1)));
            }
            if self
                .apply_conflict_update(
                    &table.name,
                    noop_candidate.row_id,
                    &noop_candidate.candidate,
                    assignments,
                    None,
                    params,
                    page_size,
                )?
                .is_some()
            {
                return Ok(Some(QueryResult::with_affected_rows(1)));
            }
            return Ok(None);
        }

        if let Some(result) =
            self.try_execute_rowid_noop_upsert_partial_columns(&table, statement, params)?
        {
            return Ok(Some(result));
        }

        let mut source_rows = materialize_insert_statement(self, statement, params)?;
        let Some(source_row) = source_rows.pop() else {
            return Ok(None);
        };
        if !source_rows.is_empty() {
            return Ok(None);
        }
        let candidate = {
            let mut staged_table = table.clone();
            build_insert_row_values(
                self,
                &mut staged_table,
                &statement.columns,
                &source_row,
                params,
            )?
        };
        let Some(row_id) = primary_row_id(&table, &candidate) else {
            return Ok(None);
        };
        let Some(row_source) = self.table_row_source(&table.name) else {
            return Ok(None);
        };
        let Some(current_ref) = row_source.row_by_id(row_id)? else {
            return Ok(None);
        };
        let current_values = current_ref.values();
        let mut next_values = current_values.to_vec();
        for assignment in assignments {
            let Some(target_column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, &assignment.column_name))
            else {
                return Ok(None);
            };
            if table.columns[target_column_index].generated_sql.is_some() {
                return Ok(None);
            }
            let Expr::Column {
                table: Some(source_table),
                column: source_column,
            } = &assignment.expr
            else {
                return Ok(None);
            };
            if !identifiers_equal(source_table, "excluded") {
                return Ok(None);
            }
            let Some(source_column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, source_column))
            else {
                return Ok(None);
            };
            next_values[target_column_index] = super::constraints::coerce_column_value(
                &table.columns[target_column_index],
                candidate[source_column_index].clone(),
            )?;
        }
        apply_generated_columns(self, &table, &mut next_values, params)?;
        if next_values == current_values {
            return Ok(Some(QueryResult::with_affected_rows(1)));
        }
        Ok(None)
    }

    fn try_execute_rowid_noop_upsert_partial_columns(
        &mut self,
        table: &crate::catalog::TableSchema,
        statement: &InsertStatement,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        if table
            .columns
            .iter()
            .any(|column| column.generated_sql.is_some())
        {
            return Ok(None);
        }

        let InsertSource::Values(rows) = &statement.source else {
            return Ok(None);
        };
        let [source_row] = rows.as_slice() else {
            return Ok(None);
        };

        let Some(row_source) = self.table_row_source(&table.name) else {
            return Ok(None);
        };
        let Some(row_id_column_name) = row_id_alias_column_name(table) else {
            return Ok(None);
        };

        let row_id_column_index = table
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, row_id_column_name))
            .ok_or_else(|| DbError::sql(format!("unknown column {}", row_id_column_name)))?;

        let Some(row_id) = self.try_resolve_rowid_noop_upsert_row_id(
            table,
            statement,
            source_row,
            row_id_column_name,
            row_id_column_index,
            params,
        )?
        else {
            return Ok(None);
        };
        let Some(current_ref) = row_source.row_by_id(row_id)? else {
            return Ok(None);
        };
        let current_values = current_ref.values();
        let mut next_values = current_values.to_vec();

        let ConflictAction::DoUpdate { assignments, .. } = statement
            .on_conflict
            .as_ref()
            .ok_or_else(|| DbError::constraint("duplicate key"))?
        else {
            return Ok(None);
        };

        for assignment in assignments {
            let Some(target_column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, &assignment.column_name))
            else {
                return Ok(None);
            };
            if table.columns[target_column_index].generated_sql.is_some() {
                return Ok(None);
            }

            let Some(value) = self.try_resolve_rowid_noop_upsert_assignment_value(
                table,
                statement,
                source_row,
                &assignment.expr,
                params,
            )?
            else {
                return Ok(None);
            };
            let value = super::constraints::coerce_column_value(
                &table.columns[target_column_index],
                value,
            )?;
            next_values[target_column_index] = value;
        }

        if next_values == current_values {
            return Ok(Some(QueryResult::with_affected_rows(1)));
        }
        Ok(None)
    }

    fn try_resolve_rowid_noop_upsert_row_id(
        &self,
        table: &crate::catalog::TableSchema,
        statement: &InsertStatement,
        source_row: &[Expr],
        row_id_column_name: &str,
        row_id_column_index: usize,
        params: &[Value],
    ) -> Result<Option<i64>> {
        let Some(expr) =
            statement
                .columns
                .iter()
                .zip(source_row)
                .find_map(|(column_name, expr)| {
                    identifiers_equal(column_name, row_id_column_name).then_some(expr)
                })
        else {
            return Ok(None);
        };
        let Some(value_source) = compile_prepared_simple_value_source(expr) else {
            return Ok(None);
        };
        let mut value = resolve_prepared_simple_value(&value_source, params)?;
        let column = &table.columns[row_id_column_index];
        if column.auto_increment {
            match value {
                Value::Null => {
                    value = Value::Int64(table.next_row_id);
                }
                Value::Int64(explicit) => {
                    value = Value::Int64(explicit);
                }
                _ => {
                    return Err(DbError::constraint(format!(
                        "auto-increment column {}.{} requires INT64 values",
                        table.name, column.name
                    )));
                }
            }
        }
        let value = super::constraints::coerce_column_value(column, value)?;
        Ok(match value {
            Value::Int64(row_id) => Some(row_id),
            _ => None,
        })
    }

    fn try_resolve_rowid_noop_upsert_assignment_value(
        &self,
        table: &crate::catalog::TableSchema,
        statement: &InsertStatement,
        source_row: &[Expr],
        expr: &Expr,
        params: &[Value],
    ) -> Result<Option<Value>> {
        match expr {
            Expr::Column {
                table: Some(source_table),
                column: source_column,
            } if identifiers_equal(source_table, "excluded") => {
                let Some((_, (_, source_expr))) =
                    statement.columns.iter().zip(source_row).enumerate().find(
                        |(_, (column_name, _))| identifiers_equal(column_name, source_column),
                    )
                else {
                    return Ok(None);
                };
                let Some(source_column_index) = table
                    .columns
                    .iter()
                    .position(|column| identifiers_equal(&column.name, source_column))
                else {
                    return Ok(None);
                };
                let Some(value_source) = compile_prepared_simple_value_source(source_expr) else {
                    return Ok(None);
                };
                let mut value = resolve_prepared_simple_value(&value_source, params)?;
                let source_column_schema = &table.columns[source_column_index];
                if source_column_schema.auto_increment {
                    match value {
                        Value::Null => {
                            value = Value::Int64(table.next_row_id);
                        }
                        Value::Int64(explicit) => {
                            value = Value::Int64(explicit);
                        }
                        _ => {
                            return Err(DbError::constraint(format!(
                                "auto-increment column {}.{} requires INT64 values",
                                table.name, source_column_schema.name
                            )));
                        }
                    }
                }
                super::constraints::coerce_column_value(source_column_schema, value).map(Some)
            }
            _ => {
                let Some(value_source) = compile_prepared_simple_value_source(expr) else {
                    return Ok(None);
                };
                resolve_prepared_simple_value(&value_source, params).map(Some)
            }
        }
    }

    fn try_materialize_rowid_noop_upsert_candidate(
        &self,
        table: &crate::catalog::TableSchema,
        statement: &InsertStatement,
        params: &[Value],
    ) -> Result<Option<RowIdNoopUpsertCandidate>> {
        let Some(ConflictAction::DoUpdate {
            target,
            filter: None,
            ..
        }) = statement.on_conflict.as_ref()
        else {
            return Ok(None);
        };
        let Some(row_id_column) = row_id_alias_column_name(table) else {
            return Ok(None);
        };
        match target {
            ConflictTarget::Columns(columns)
                if columns.len() == 1 && identifiers_equal(&columns[0], row_id_column) => {}
            _ => return Ok(None),
        }

        let InsertSource::Values(rows) = &statement.source else {
            return Ok(None);
        };
        let [source_row] = rows.as_slice() else {
            return Ok(None);
        };
        if statement.columns.len() != table.columns.len()
            || source_row.len() != statement.columns.len()
            || table
                .columns
                .iter()
                .any(|column| column.generated_sql.is_some())
        {
            return Ok(None);
        }

        let mut candidate = vec![Value::Null; table.columns.len()];
        let mut seen = vec![false; table.columns.len()];
        for (column_name, expr) in statement.columns.iter().zip(source_row) {
            let Some(column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, column_name))
            else {
                return Ok(None);
            };
            if seen[column_index] {
                return Ok(None);
            }
            let Some(value_source) = compile_prepared_simple_value_source(expr) else {
                return Ok(None);
            };
            let mut value = resolve_prepared_simple_value(&value_source, params)?;
            let column = &table.columns[column_index];
            if column.auto_increment {
                match value {
                    Value::Null => {
                        value = Value::Int64(table.next_row_id);
                    }
                    Value::Int64(explicit) => {
                        value = Value::Int64(explicit);
                    }
                    _ => {
                        return Err(DbError::constraint(format!(
                            "auto-increment column {}.{} requires INT64 values",
                            table.name, column.name
                        )));
                    }
                }
            }
            candidate[column_index] = value;
            seen[column_index] = true;
        }
        if seen.iter().any(|seen| !seen) {
            return Ok(None);
        }
        let candidate = self.coerce_row_values(table, candidate)?;

        let Value::Int64(row_id) = candidate
            .get(
                table
                    .columns
                    .iter()
                    .position(|column| identifiers_equal(&column.name, row_id_column))
                    .ok_or_else(|| DbError::sql(format!("unknown column {row_id_column}")))?,
            )
            .cloned()
            .ok_or_else(|| DbError::internal("row-id candidate is missing"))?
        else {
            return Ok(None);
        };

        Ok(Some(RowIdNoopUpsertCandidate { row_id, candidate }))
    }

    fn render_returning(
        &self,
        table_name: &str,
        rows: &[StoredRow],
        items: &[SelectItem],
        params: &[Value],
    ) -> Result<QueryResult> {
        let table = self
            .table_schema(table_name)
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        if let Some(result) = try_render_simple_returning(table, table_name, rows, items) {
            return Ok(result);
        }
        let rendered_rows = if generated_columns_are_stored(table) {
            rows.to_vec()
        } else {
            let mut rendered_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let mut values = row.values.clone();
                self.apply_virtual_generated_columns(table, &mut values)?;
                rendered_rows.push(StoredRow {
                    row_id: row.row_id,
                    values,
                });
            }
            rendered_rows
        };
        let dataset = Dataset::with_rows(
            table
                .columns
                .iter()
                .map(|column| {
                    ColumnBinding::visible(Some(table_name.to_string()), column.name.clone())
                        .with_type(column.column_type)
                })
                .collect(),
            rendered_rows.iter().map(|row| row.values.clone()).collect(),
        );
        let projected = self.project_dataset(
            &dataset,
            items,
            params,
            &std::collections::BTreeMap::new(),
            None,
        )?;
        let Dataset { columns, rows } = projected;
        Ok(QueryResult::with_rows(
            columns.into_iter().map(|column| column.name).collect(),
            Arc::unwrap_or_clone(rows)
                .into_iter()
                .map(QueryRow::new)
                .collect(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_conflict_update(
        &mut self,
        table_name: &str,
        row_id: i64,
        excluded_values: &[Value],
        assignments: &[Assignment],
        filter: Option<&Expr>,
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<StoredRow>> {
        let table = self
            .table_schema(table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        let row_source = self
            .table_row_source(table_name)
            .cloned()
            .ok_or_else(|| DbError::internal(format!("table data for {table_name} is missing")))?;
        let current_row_ref = row_source
            .row_by_id(row_id)?
            .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during UPSERT")))?;
        let current_row = StoredRow {
            row_id: current_row_ref.row_id(),
            values: current_row_ref.values().to_vec(),
        };
        let current_eval_values =
            materialize_row_for_generated(self, &table, &current_row.values)?.into_owned();
        let dataset = table_row_dataset(&table, &current_eval_values, table_name);
        let excluded = Dataset::with_rows(
            table
                .columns
                .iter()
                .map(|column| {
                    ColumnBinding::visible(Some("excluded".to_string()), column.name.clone())
                        .with_type(column.column_type)
                })
                .collect(),
            vec![excluded_values.to_vec()],
        );
        if let Some(filter) = filter
            && !matches!(
                self.eval_expr(
                    filter,
                    &dataset,
                    &current_eval_values,
                    params,
                    &std::collections::BTreeMap::new(),
                    Some(&excluded),
                )?,
                Value::Bool(true)
            )
        {
            return Ok(None);
        }

        let mut next_values = current_row.values.clone();
        for assignment in assignments {
            let column_index = table
                .columns
                .iter()
                .position(|column| column.name == assignment.column_name)
                .ok_or_else(|| {
                    DbError::sql(format!("unknown column {}", assignment.column_name))
                })?;
            if table.columns[column_index].generated_sql.is_some() {
                return Err(DbError::sql(format!(
                    "cannot UPDATE generated column {}.{}",
                    table.name, assignment.column_name
                )));
            }
            let value = if matches!(assignment.expr, Expr::Default) {
                self.default_value_for_column(&table.columns[column_index], params)?
            } else {
                self.eval_expr(
                    &assignment.expr,
                    &dataset,
                    &current_eval_values,
                    params,
                    &std::collections::BTreeMap::new(),
                    Some(&excluded),
                )?
            };
            next_values[column_index] =
                super::constraints::coerce_column_value(&table.columns[column_index], value)?;
        }
        apply_generated_columns(self, &table, &mut next_values, params)?;
        let assignment_columns = assignments
            .iter()
            .map(|assignment| {
                table
                    .columns
                    .iter()
                    .position(|column| column.name == assignment.column_name)
                    .ok_or_else(|| {
                        DbError::sql(format!("unknown column {}", assignment.column_name))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let updates_foreign_key_columns =
            assignment_targets_foreign_key_columns(&table, &assignment_columns);
        let has_referencing_tables = !table.temporary
            && assignment_targets_referenced_parent_key_columns(self, &table, &assignment_columns);
        let table_indexes: Vec<crate::catalog::IndexSchema> = if table.temporary {
            self.temp_indexes
                .values()
                .filter(|index| identifiers_equal(&index.table_name, &table.name))
                .cloned()
                .collect::<Vec<_>>()
        } else {
            self.catalog
                .indexes
                .values()
                .filter(|index| identifiers_equal(&index.table_name, &table.name))
                .cloned()
                .collect::<Vec<_>>()
        };
        let indexes_to_update: Vec<crate::catalog::IndexSchema> = table_indexes
            .iter()
            .filter(|index| index_might_change_for_assignments(&table, index, &assignment_columns))
            .cloned()
            .collect();
        let rows_changed = current_row.values != next_values;
        if rows_changed && (updates_foreign_key_columns || has_referencing_tables) {
            self.apply_parent_update_actions(
                table_name,
                &table,
                &current_row.values,
                &next_values,
                params,
                page_size,
            )?;
        }
        if rows_changed {
            self.validate_row(table_name, &next_values, Some(row_id), params)?;
        }
        match row_source {
            TableRowSource::Resident(_) => {
                if !rows_changed {
                    return Ok(Some(current_row));
                }
                let row_index = self
                    .table_data(table_name)
                    .and_then(|data| data.row_index_by_id(row_id))
                    .ok_or_else(|| {
                        DbError::internal(format!("row {row_id} vanished during UPSERT"))
                    })?;
                self.table_data_mut(table_name)
                    .ok_or_else(|| {
                        DbError::internal(format!("table data for {table_name} is missing"))
                    })?
                    .replace_row_values(row_index, next_values.clone())
                    .ok_or_else(|| {
                        DbError::internal(format!("row {row_id} vanished during UPSERT"))
                    })?;
                if !indexes_to_update.is_empty() {
                    let mut stale_indexes: Vec<String> = Vec::new();
                    for index in &indexes_to_update {
                        if !index.fresh {
                            stale_indexes.push(index.name.clone());
                            continue;
                        }
                        if !apply_runtime_index_update_for_row_change(
                            self,
                            &table,
                            index,
                            row_id,
                            &current_row.values,
                            &next_values,
                            None,
                        )? {
                            stale_indexes.push(index.name.clone());
                        }
                    }
                    if !stale_indexes.is_empty() {
                        self.mark_named_indexes_stale(&stale_indexes);
                    }
                }
                self.mark_table_row_dirty(table_name, row_index, row_id, &next_values);
                Ok(Some(StoredRow {
                    row_id,
                    values: next_values,
                }))
            }
            TableRowSource::Paged(manifest) => {
                if !rows_changed {
                    return Ok(Some(current_row));
                }
                if !indexes_to_update.is_empty() {
                    let mut stale_indexes: Vec<String> = Vec::new();
                    for index in &indexes_to_update {
                        if !index.fresh {
                            stale_indexes.push(index.name.clone());
                            continue;
                        }
                        if !apply_runtime_index_update_for_row_change(
                            self,
                            &table,
                            index,
                            row_id,
                            &current_row.values,
                            &next_values,
                            None,
                        )? {
                            stale_indexes.push(index.name.clone());
                        }
                    }
                    if !stale_indexes.is_empty() {
                        self.mark_named_indexes_stale(&stale_indexes);
                    }
                }
                let mut row_changes = BTreeMap::new();
                row_changes.insert(row_id, Some(next_values.clone()));
                let updated_manifest =
                    super::apply_paged_row_changes_to_manifest(manifest.as_ref(), &row_changes)?;
                self.replace_table_row_source(
                    table_name,
                    TableRowSource::Paged(Arc::new(updated_manifest)),
                )?;
                self.mark_table_dirty(table_name);
                Ok(Some(StoredRow {
                    row_id,
                    values: next_values,
                }))
            }
        }
    }

    fn apply_parent_delete_actions(
        &mut self,
        table_name: &str,
        table: &crate::catalog::TableSchema,
        row: &[Value],
        params: &[Value],
        page_size: u32,
    ) -> Result<()> {
        if table.temporary {
            return Ok(());
        }
        let parent_row = StoredRow {
            row_id: 0,
            values: row.to_vec(),
        };
        let delete_children = collect_parent_delete_children(self, table)?;
        self.apply_parent_delete_actions_rows(
            table_name,
            table,
            std::slice::from_ref(&parent_row),
            &delete_children,
            None,
            None,
            params,
            page_size,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_parent_delete_actions_rows(
        &mut self,
        table_name: &str,
        table: &crate::catalog::TableSchema,
        rows: &[StoredRow],
        delete_children: &[PreparedDeleteCascadeChild],
        delete_children_by_table: Option<&DeleteChildrenByTable>,
        table_indexes_by_table: Option<&TableIndexesByTable>,
        params: &[Value],
        page_size: u32,
    ) -> Result<()> {
        if table.temporary {
            return Ok(());
        }
        if rows.is_empty() {
            return Ok(());
        }
        for child in delete_children {
            match child.foreign_key.on_delete {
                crate::catalog::ForeignKeyAction::Cascade => {
                    let child_delete_children = match delete_children_by_table
                        .and_then(|cache| cache.get(&child.child_table.name))
                    {
                        Some(child_delete_children) => {
                            Cow::Borrowed(child_delete_children.as_slice())
                        }
                        None => {
                            Cow::Owned(collect_parent_delete_children(self, &child.child_table)?)
                        }
                    };
                    let child_table_indexes = match table_indexes_by_table
                        .and_then(|cache| cache.get(&child.child_table.name))
                    {
                        Some(indexes) => Cow::Borrowed(indexes.as_slice()),
                        None => Cow::Owned(
                            self.catalog
                                .indexes
                                .values()
                                .filter(|index| {
                                    identifiers_equal(&index.table_name, &child.child_table.name)
                                })
                                .cloned()
                                .collect::<Vec<_>>(),
                        ),
                    };
                    if can_apply_terminal_cascade_delete_by_row_id(
                        self,
                        child,
                        child_delete_children.as_ref(),
                        child_table_indexes.as_ref(),
                    ) {
                        let deleted_child_row_ids =
                            matching_foreign_key_child_row_ids_for_parent_rows_by_index(
                                self, rows, child,
                            )?;
                        if deleted_child_row_ids.is_empty() {
                            continue;
                        }
                        let row_source = self
                            .table_row_source(&child.child_table.name)
                            .cloned()
                            .ok_or_else(|| {
                                DbError::internal(format!(
                                    "table data for {} is missing",
                                    child.child_table.name
                                ))
                            })?;
                        let stale_indexes = incremental_delete_indexes_by_row_id(
                            self,
                            &child.child_table,
                            child_table_indexes.as_ref(),
                            &deleted_child_row_ids,
                            &row_source,
                        )?;
                        self.apply_delete_row_ids_to_table_row_source(
                            &child.child_table.name,
                            &deleted_child_row_ids,
                        )?;
                        if !stale_indexes.is_empty() {
                            self.mark_named_indexes_stale(&stale_indexes);
                        }
                        self.mark_table_rows_deleted(
                            &child.child_table.name,
                            &deleted_child_row_ids,
                        );
                        continue;
                    }
                    if can_apply_row_id_parent_cascade_delete(
                        self,
                        child,
                        child_delete_children.as_ref(),
                        child_table_indexes.as_ref(),
                    ) {
                        let deleted_child_row_ids =
                            matching_foreign_key_child_row_ids_for_parent_rows_by_index(
                                self, rows, child,
                            )?;
                        if deleted_child_row_ids.is_empty() {
                            continue;
                        }
                        let synthetic_child_rows = synthesize_row_id_parent_rows(
                            &child.child_table,
                            &deleted_child_row_ids,
                        )?;
                        self.apply_parent_delete_actions_rows(
                            &child.child_table.name,
                            &child.child_table,
                            &synthetic_child_rows,
                            child_delete_children.as_ref(),
                            delete_children_by_table,
                            table_indexes_by_table,
                            params,
                            page_size,
                        )?;
                        let row_source = self
                            .table_row_source(&child.child_table.name)
                            .cloned()
                            .ok_or_else(|| {
                                DbError::internal(format!(
                                    "table data for {} is missing",
                                    child.child_table.name
                                ))
                            })?;
                        let stale_indexes = incremental_delete_indexes_by_row_id(
                            self,
                            &child.child_table,
                            child_table_indexes.as_ref(),
                            &deleted_child_row_ids,
                            &row_source,
                        )?;
                        self.apply_delete_row_ids_to_table_row_source(
                            &child.child_table.name,
                            &deleted_child_row_ids,
                        )?;
                        if !stale_indexes.is_empty() {
                            self.mark_named_indexes_stale(&stale_indexes);
                        }
                        self.mark_table_rows_deleted(
                            &child.child_table.name,
                            &deleted_child_row_ids,
                        );
                        continue;
                    }

                    let matching_children =
                        matching_foreign_key_children_for_parent_rows(self, table, rows, child)?;
                    if matching_children.is_empty() {
                        continue;
                    }
                    self.apply_parent_delete_actions_rows(
                        &child.child_table.name,
                        &child.child_table,
                        &matching_children,
                        child_delete_children.as_ref(),
                        delete_children_by_table,
                        table_indexes_by_table,
                        params,
                        page_size,
                    )?;
                    let deleted_child_row_ids = matching_children
                        .iter()
                        .map(|row| row.row_id)
                        .collect::<BTreeSet<_>>();
                    let row_source = self
                        .table_row_source(&child.child_table.name)
                        .cloned()
                        .ok_or_else(|| {
                            DbError::internal(format!(
                                "table data for {} is missing",
                                child.child_table.name
                            ))
                        })?;
                    let stale_indexes = incremental_delete_indexes_by_row_id(
                        self,
                        &child.child_table,
                        child_table_indexes.as_ref(),
                        &deleted_child_row_ids,
                        &row_source,
                    )?;
                    self.apply_delete_row_ids_to_table_row_source(
                        &child.child_table.name,
                        &deleted_child_row_ids,
                    )?;
                    if !stale_indexes.is_empty() {
                        self.mark_named_indexes_stale(&stale_indexes);
                    }
                    self.mark_table_rows_deleted(&child.child_table.name, &deleted_child_row_ids);
                }
                crate::catalog::ForeignKeyAction::NoAction
                | crate::catalog::ForeignKeyAction::Restrict => {
                    let matching_children =
                        matching_foreign_key_children_for_parent_rows(self, table, rows, child)?;
                    if matching_children.is_empty() {
                        continue;
                    }
                    return Err(DbError::constraint(format!(
                        "DELETE on {} violates a foreign key from {}",
                        table_name, child.child_table.name
                    )));
                }
                crate::catalog::ForeignKeyAction::SetNull => {
                    let matching_children =
                        matching_foreign_key_children_for_parent_rows(self, table, rows, child)?;
                    if matching_children.is_empty() {
                        continue;
                    }
                    let mut row_changes = BTreeMap::new();
                    for child_row in matching_children {
                        let mut updated_values = child_row.values.clone();
                        for child_index in &child.child_column_indexes {
                            let column_index = *child_index;
                            updated_values[column_index] = Value::Null;
                        }
                        self.validate_row_skip_fk(
                            &child.child_table.name,
                            &updated_values,
                            Some(child_row.row_id),
                            params,
                        )?;
                        row_changes.insert(child_row.row_id, Some(updated_values));
                    }
                    if !row_changes.is_empty() {
                        self.apply_row_changes_to_table_row_source(
                            &child.child_table.name,
                            &row_changes,
                            page_size,
                        )?;
                        self.mark_indexes_stale_for_table(&child.child_table.name);
                        self.mark_table_dirty(&child.child_table.name);
                    }
                }
            }
        }
        Ok(())
    }

    fn apply_parent_update_actions(
        &mut self,
        table_name: &str,
        table: &crate::catalog::TableSchema,
        old_row: &[Value],
        new_row: &[Value],
        params: &[Value],
        page_size: u32,
    ) -> Result<()> {
        if table.temporary {
            return Ok(());
        }
        let referencing_tables =
            self.catalog
                .tables
                .values()
                .filter(|child| {
                    child.foreign_keys.iter().any(|foreign_key| {
                        identifiers_equal(&foreign_key.referenced_table, table_name)
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
        for child_table in referencing_tables {
            let foreign_keys = child_table
                .foreign_keys
                .iter()
                .filter(|foreign_key| identifiers_equal(&foreign_key.referenced_table, table_name))
                .cloned()
                .collect::<Vec<_>>();
            for foreign_key in foreign_keys {
                let old_parent_key =
                    parent_key_values(table, old_row, &foreign_key.referenced_columns)?;
                let new_parent_key =
                    parent_key_values(table, new_row, &foreign_key.referenced_columns)?;
                if values_equal(&old_parent_key, &new_parent_key)? {
                    continue;
                }
                let matching_children = matching_foreign_key_children(
                    self,
                    table,
                    old_row,
                    &child_table,
                    &foreign_key,
                )?;
                if matching_children.is_empty() {
                    continue;
                }
                match foreign_key.on_update {
                    crate::catalog::ForeignKeyAction::NoAction
                    | crate::catalog::ForeignKeyAction::Restrict => {
                        return Err(DbError::constraint(format!(
                            "UPDATE on {} violates a foreign key from {}",
                            table_name, child_table.name
                        )));
                    }
                    crate::catalog::ForeignKeyAction::Cascade => {
                        let mut row_changes = BTreeMap::new();
                        for child_row in matching_children {
                            let mut updated_values = child_row.values.clone();
                            for (child_column, value) in
                                foreign_key.columns.iter().zip(&new_parent_key)
                            {
                                let column_index = child_table
                                    .columns
                                    .iter()
                                    .position(|column| column.name == *child_column)
                                    .ok_or_else(|| {
                                        DbError::internal(format!(
                                            "unknown child foreign-key column {}",
                                            child_column
                                        ))
                                    })?;
                                updated_values[column_index] = value.clone();
                            }
                            self.validate_row_skip_fk(
                                &child_table.name,
                                &updated_values,
                                Some(child_row.row_id),
                                params,
                            )?;
                            row_changes.insert(child_row.row_id, Some(updated_values));
                        }
                        if !row_changes.is_empty() {
                            self.apply_row_changes_to_table_row_source(
                                &child_table.name,
                                &row_changes,
                                page_size,
                            )?;
                            self.mark_indexes_stale_for_table(&child_table.name);
                            self.mark_table_dirty(&child_table.name);
                        }
                    }
                    crate::catalog::ForeignKeyAction::SetNull => {
                        let mut row_changes = BTreeMap::new();
                        for child_row in matching_children {
                            let mut updated_values = child_row.values.clone();
                            for child_column in &foreign_key.columns {
                                let column_index = child_table
                                    .columns
                                    .iter()
                                    .position(|column| column.name == *child_column)
                                    .ok_or_else(|| {
                                        DbError::internal(format!(
                                            "unknown child foreign-key column {}",
                                            child_column
                                        ))
                                    })?;
                                updated_values[column_index] = Value::Null;
                            }
                            self.validate_row_skip_fk(
                                &child_table.name,
                                &updated_values,
                                Some(child_row.row_id),
                                params,
                            )?;
                            row_changes.insert(child_row.row_id, Some(updated_values));
                        }
                        if !row_changes.is_empty() {
                            self.apply_row_changes_to_table_row_source(
                                &child_table.name,
                                &row_changes,
                                page_size,
                            )?;
                            self.mark_indexes_stale_for_table(&child_table.name);
                            self.mark_table_dirty(&child_table.name);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn try_execute_in_place_insert(
        &mut self,
        statement: &InsertStatement,
        params: &[Value],
        page_size: u32,
    ) -> Result<Option<QueryResult>> {
        if statement.returning.is_empty() {
            if let Some(prepared) = self.prepare_simple_insert(statement)? {
                return self
                    .execute_prepared_simple_insert(&prepared, params, page_size)
                    .map(Some);
            }
        } else if let Some(prepared) = self.prepare_simple_insert_with_returning(statement, true)? {
            return self
                .execute_prepared_simple_insert_with_returning(
                    &prepared,
                    params,
                    &statement.returning,
                    page_size,
                )
                .map(Some);
        }

        if statement.on_conflict.is_some() || !self.can_execute_insert_in_place(statement) {
            return Ok(None);
        }
        let table_name = statement.table_name.clone();
        let mut source_rows = materialize_insert_statement(self, statement, params)?;
        let source_row = source_rows
            .pop()
            .ok_or_else(|| DbError::internal("simple in-place insert expected one source row"))?;

        let mut staged_table = self
            .table_schema(&table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?;
        let candidate = build_insert_row_values(
            self,
            &mut staged_table,
            &statement.columns,
            &source_row,
            params,
        )?;
        self.validate_row(&table_name, &candidate, None, params)?;

        let row_id = primary_row_id(&staged_table, &candidate).unwrap_or_else(|| {
            let row_id = staged_table.next_row_id;
            staged_table.next_row_id += 1;
            row_id
        });
        let stored_row = StoredRow {
            row_id,
            values: candidate,
        };
        let index_updates =
            self.prepare_insert_index_updates(&table_name, &stored_row, page_size)?;

        if statement.returning.is_empty() {
            self.append_stored_row_to_table_row_source(&table_name, &stored_row, page_size)?;
        } else {
            self.append_stored_row_to_table_row_source_preserving_paged(
                &table_name,
                &stored_row,
                page_size,
            )?;
        }
        if let Some(table) = self.temp_table_schema_mut(&table_name) {
            table.next_row_id = staged_table.next_row_id;
        } else {
            self.catalog_table_mut(&table_name)
                .ok_or_else(|| DbError::sql(format!("unknown table {}", table_name)))?
                .next_row_id = staged_table.next_row_id;
        }
        self.apply_insert_index_updates(index_updates)?;
        self.mark_table_row_appended(&table_name);

        let result = if statement.returning.is_empty() {
            QueryResult::with_affected_rows(1)
        } else {
            self.render_returning(
                &table_name,
                std::slice::from_ref(&stored_row),
                &statement.returning,
                params,
            )?
        };
        Ok(Some(result))
    }
}

fn try_compile_simple_returning_spec(
    table_schema: &TableSchema,
    table_name: &str,
    items: &[SelectItem],
) -> Option<(Vec<String>, Vec<usize>)> {
    let mut column_names = Vec::new();
    let mut projection_indexes = Vec::new();

    for (item_index, item) in items.iter().enumerate() {
        match item {
            SelectItem::Expr { expr, alias } => {
                let Expr::Column {
                    table: column_table,
                    column,
                } = expr
                else {
                    return None;
                };
                if column_table
                    .as_deref()
                    .is_some_and(|qualified| !identifiers_equal(qualified, table_name))
                {
                    return None;
                }
                let column_index = table_schema
                    .columns
                    .iter()
                    .position(|schema_column| identifiers_equal(&schema_column.name, column))?;
                let schema_column = &table_schema.columns[column_index];
                if schema_column.generated_sql.is_some() && !schema_column.generated_stored {
                    return None;
                }
                projection_indexes.push(column_index);
                column_names.push(
                    alias
                        .clone()
                        .unwrap_or_else(|| infer_expr_name(expr, item_index + 1)),
                );
            }
            SelectItem::Wildcard => {
                if !generated_columns_are_stored(table_schema) {
                    return None;
                }
                for (column_index, schema_column) in table_schema.columns.iter().enumerate() {
                    projection_indexes.push(column_index);
                    column_names.push(schema_column.name.clone());
                }
            }
            SelectItem::QualifiedWildcard(qualified_name) => {
                if !identifiers_equal(qualified_name, table_name) {
                    return None;
                }
                if !generated_columns_are_stored(table_schema) {
                    return None;
                }
                for (column_index, schema_column) in table_schema.columns.iter().enumerate() {
                    projection_indexes.push(column_index);
                    column_names.push(schema_column.name.clone());
                }
            }
        }
    }
    Some((column_names, projection_indexes))
}

fn try_render_simple_returning(
    table_schema: &TableSchema,
    table_name: &str,
    rows: &[StoredRow],
    items: &[SelectItem],
) -> Option<QueryResult> {
    let (column_names, projection_indexes) =
        try_compile_simple_returning_spec(table_schema, table_name, items)?;

    let rows = rows
        .iter()
        .map(|row| {
            let mut values = Vec::with_capacity(projection_indexes.len());
            for column_index in &projection_indexes {
                values.push(row.values[*column_index].clone());
            }
            QueryRow::new(values)
        })
        .collect();
    Some(QueryResult::with_rows(column_names, rows))
}

fn can_execute_row_local_update_assignment_expr(expr: &Expr, table_name: &str) -> bool {
    match expr {
        Expr::Default => false,
        Expr::Literal(_) | Expr::Parameter(_) => true,
        Expr::Column { table, .. } => table
            .as_deref()
            .is_none_or(|candidate| identifiers_equal(candidate, table_name)),
        Expr::Function { args, .. } => args
            .iter()
            .all(|arg| can_execute_row_local_update_assignment_expr(arg, table_name)),
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Collate { expr, .. } => {
            can_execute_row_local_update_assignment_expr(expr, table_name)
        }
        Expr::Binary { left, right, .. } => {
            can_execute_row_local_update_assignment_expr(left, table_name)
                && can_execute_row_local_update_assignment_expr(right, table_name)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            can_execute_row_local_update_assignment_expr(expr, table_name)
                && can_execute_row_local_update_assignment_expr(low, table_name)
                && can_execute_row_local_update_assignment_expr(high, table_name)
        }
        Expr::InList { expr, items, .. } => {
            can_execute_row_local_update_assignment_expr(expr, table_name)
                && items
                    .iter()
                    .all(|item| can_execute_row_local_update_assignment_expr(item, table_name))
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand
                .as_deref()
                .map(|expr| can_execute_row_local_update_assignment_expr(expr, table_name))
                .unwrap_or(true)
                && branches.iter().all(|(when, then)| {
                    can_execute_row_local_update_assignment_expr(when, table_name)
                        && can_execute_row_local_update_assignment_expr(then, table_name)
                })
                && else_expr
                    .as_deref()
                    .map(|expr| can_execute_row_local_update_assignment_expr(expr, table_name))
                    .unwrap_or(true)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            can_execute_row_local_update_assignment_expr(expr, table_name)
                && can_execute_row_local_update_assignment_expr(pattern, table_name)
                && escape
                    .as_deref()
                    .map(|expr| can_execute_row_local_update_assignment_expr(expr, table_name))
                    .unwrap_or(true)
        }
        Expr::Aggregate { .. }
        | Expr::WindowFunction { .. }
        | Expr::RowNumber { .. }
        | Expr::Row(_)
        | Expr::InSubquery { .. }
        | Expr::CompareSubquery { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Exists(_) => false,
    }
}

fn is_assignment_column_reference(expr: &Expr, table_name: &str, column_name: &str) -> bool {
    match expr {
        Expr::Column { table, column } => {
            identifiers_equal(column, column_name)
                && table
                    .as_deref()
                    .is_none_or(|candidate| identifiers_equal(candidate, table_name))
        }
        _ => false,
    }
}

fn compile_int_arithmetic_update(
    statement: &UpdateStatement,
    table: &crate::catalog::TableSchema,
    assignment_columns: &[usize],
) -> Option<PreparedIntArithmeticUpdate> {
    let ([assignment], [assignment_column]) = (&statement.assignments[..], assignment_columns)
    else {
        return None;
    };

    let column_name = &table.columns.get(*assignment_column)?.name;
    let (delta_source, op) = match &assignment.expr {
        Expr::Binary { left, op, right } if *op == BinaryOp::Add => {
            let delta_source =
                if is_assignment_column_reference(left, &statement.table_name, column_name) {
                    compile_prepared_simple_value_source(right)?
                } else if is_assignment_column_reference(right, &statement.table_name, column_name)
                {
                    compile_prepared_simple_value_source(left)?
                } else {
                    return None;
                };
            (delta_source, *op)
        }
        Expr::Binary { left, op, right }
            if *op == BinaryOp::Sub
                && is_assignment_column_reference(left, &statement.table_name, column_name) =>
        {
            (compile_prepared_simple_value_source(right)?, *op)
        }
        _ => return None,
    };

    match &delta_source {
        PreparedSimpleValueSource::Literal(value)
            if !matches!(value, Value::Int64(_) | Value::Float64(_)) =>
        {
            None
        }
        _ => Some(PreparedIntArithmeticUpdate {
            column_index: *assignment_column,
            op,
            delta_source,
        }),
    }
}

fn compile_prepared_bool_update(
    statement: &UpdateStatement,
    table: &crate::catalog::TableSchema,
    assignment_columns: &[usize],
) -> Option<PreparedBoolUpdate> {
    let ([assignment], [assignment_column]) = (&statement.assignments[..], assignment_columns)
    else {
        return None;
    };

    let column = table.columns.get(*assignment_column)?;
    if column.column_type != ColumnType::Bool {
        return None;
    }

    let value_source = compile_prepared_simple_value_source(&assignment.expr)?;

    Some(PreparedBoolUpdate {
        column_index: *assignment_column,
        value_source,
    })
}

fn resolve_simple_update_assignments(
    table: &crate::catalog::TableSchema,
    assignments: &[Assignment],
    assignment_columns: &[usize],
    params: &[Value],
) -> Result<Option<Vec<(usize, Value)>>> {
    let mut resolved = Vec::with_capacity(assignments.len());
    for (assignment, column_index) in assignments.iter().zip(assignment_columns) {
        let Some(source) = compile_prepared_simple_value_source(&assignment.expr) else {
            return Ok(None);
        };
        let column = table
            .columns
            .get(*column_index)
            .ok_or_else(|| DbError::internal("assignment column index is out of range"))?;
        let value = resolve_prepared_simple_value(&source, params)?;
        let value = super::constraints::coerce_column_value(column, value)?;
        resolved.push((*column_index, value));
    }
    Ok(Some(resolved))
}

pub(super) fn build_insert_row_values(
    runtime: &EngineRuntime,
    table: &mut crate::catalog::TableSchema,
    provided_columns: &[String],
    source_row: &[Value],
    params: &[Value],
) -> Result<Vec<Value>> {
    let target_columns = if provided_columns.is_empty() {
        table
            .columns
            .iter()
            .filter(|column| column.generated_sql.is_none())
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
    } else {
        provided_columns.to_vec()
    };
    if target_columns.len() != source_row.len() {
        return Err(DbError::sql(format!(
            "INSERT on {} expected {} values but received {}",
            table.name,
            target_columns.len(),
            source_row.len()
        )));
    }
    let mut values = vec![None; table.columns.len()];
    for (column_name, value) in target_columns.into_iter().zip(source_row.iter()) {
        let column_index = table
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, &column_name))
            .ok_or_else(|| DbError::sql(format!("unknown column {}", column_name)))?;
        if table.columns[column_index].generated_sql.is_some() {
            return Err(DbError::sql(format!(
                "cannot INSERT into generated column {}.{}",
                table.name, column_name
            )));
        }
        if values[column_index].is_some() {
            return Err(DbError::sql(format!(
                "column {} was assigned more than once in INSERT",
                column_name
            )));
        }
        values[column_index] = Some(value.clone());
    }

    let mut resolved = Vec::with_capacity(table.columns.len());
    for (index, column) in table.columns.iter().enumerate() {
        let mut value = match values[index].take() {
            Some(value) => value,
            None => runtime.default_value_for_column(column, params)?,
        };
        if column.auto_increment {
            match value {
                Value::Null => {
                    value = Value::Int64(table.next_row_id);
                    table.next_row_id += 1;
                }
                Value::Int64(explicit) => {
                    if explicit >= table.next_row_id {
                        table.next_row_id = explicit + 1;
                    }
                }
                _ => {
                    return Err(DbError::constraint(format!(
                        "auto-increment column {}.{} requires INT64 values",
                        table.name, column.name
                    )));
                }
            }
        }
        resolved.push(value);
    }
    let mut resolved = runtime.coerce_row_values(table, resolved)?;
    apply_generated_columns(runtime, table, &mut resolved, params)?;
    Ok(resolved)
}

fn apply_generated_columns(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    row: &mut [Value],
    params: &[Value],
) -> Result<()> {
    for (index, column) in table.columns.iter().enumerate() {
        let Some(generated_sql) = &column.generated_sql else {
            continue;
        };
        if !column.generated_stored {
            row[index] = Value::Null;
            continue;
        }
        let expr = parse_expression_sql(generated_sql)?;
        let dataset = table_row_dataset(table, row, &table.name);
        let value = runtime.eval_expr(
            &expr,
            &dataset,
            row,
            params,
            &std::collections::BTreeMap::new(),
            None,
        )?;
        row[index] = super::constraints::coerce_column_value(column, value)?;
    }
    Ok(())
}

fn materialize_row_for_generated<'a>(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    row: &'a [Value],
) -> Result<Cow<'a, [Value]>> {
    if generated_columns_are_stored(table) {
        return Ok(Cow::Borrowed(row));
    }
    let mut materialized = row.to_vec();
    runtime.apply_virtual_generated_columns(table, &mut materialized)?;
    Ok(Cow::Owned(materialized))
}

fn compile_prepared_insert_value_source(expr: &Expr) -> Option<PreparedInsertValueSource> {
    match expr {
        Expr::Literal(value) => Some(PreparedInsertValueSource::Literal(value.clone())),
        Expr::Parameter(number) => Some(PreparedInsertValueSource::Parameter(*number)),
        Expr::Cast { expr, target_type } => {
            compile_prepared_insert_value_source(expr).map(|source| {
                PreparedInsertValueSource::Cast {
                    source: Box::new(source),
                    target_type: *target_type,
                }
            })
        }
        _ => None,
    }
}

fn prepared_insert_source_direct_positional_param(
    source: &PreparedInsertValueSource,
    column_type: ColumnType,
) -> Option<usize> {
    match source {
        PreparedInsertValueSource::Parameter(position) => Some(*position),
        PreparedInsertValueSource::Cast {
            source,
            target_type,
        } if *target_type == column_type => match source.as_ref() {
            PreparedInsertValueSource::Parameter(position) => Some(*position),
            _ => None,
        },
        _ => None,
    }
}

fn prepare_btree_index_with_resident_check(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
    allow_native_root_only: bool,
) -> Result<Option<PreparedBtreeIndex>> {
    let available = matches!(
        runtime.index(&index.name),
        Some(super::RuntimeIndex::Btree { .. })
    ) || (allow_native_root_only && runtime.has_native_index_root(&index.name));
    if index.kind != IndexKind::Btree || !index.fresh || !available {
        return Ok(None);
    }

    let mut column_indexes = Vec::with_capacity(index.columns.len());
    for column in &index.columns {
        let Some(column_name) = &column.column_name else {
            return Ok(None);
        };
        if column.expression_sql.is_some() {
            return Ok(None);
        }
        let column_index = table
            .columns
            .iter()
            .position(|entry| identifiers_equal(&entry.name, column_name))
            .ok_or_else(|| {
                DbError::constraint(format!("index column {} does not exist", column_name))
            })?;
        column_indexes.push(column_index);
    }

    let int64_key = index.columns.len() == 1
        && table.columns[column_indexes[0]].column_type == ColumnType::Int64
        && !table.columns[column_indexes[0]].nullable;
    let uuid_key = index.columns.len() == 1
        && table.columns[column_indexes[0]].column_type == ColumnType::Uuid
        && !table.columns[column_indexes[0]].nullable;
    let predicate_expr = index
        .predicate_sql
        .as_deref()
        .map(parse_expression_sql)
        .transpose()?;

    Ok(Some(PreparedBtreeIndex {
        name: index.name.clone(),
        column_indexes,
        int64_key,
        uuid_key,
        has_covering_payload: !index.include_columns.is_empty(),
        composite_key_v2: index.composite_key_v2,
        covering_payload_column_indexes: prepare_btree_index_covering_payload_column_indexes(
            table, index,
        ),
        nullable: index.columns.iter().any(|column| {
            column
                .column_name
                .as_ref()
                .and_then(|column_name| {
                    table
                        .columns
                        .iter()
                        .find(|entry| identifiers_equal(&entry.name, column_name))
                })
                .is_some_and(|column| column.nullable)
        }),
        unique: index.unique,
        predicate_expr,
    }))
}

fn prepare_btree_insert_index(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
) -> Result<Option<PreparedBtreeIndex>> {
    prepare_btree_index_with_resident_check(runtime, table, index, false)
}

fn prepare_btree_delete_index(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
) -> Result<Option<PreparedBtreeIndex>> {
    prepare_btree_index_with_resident_check(runtime, table, index, true)
}

fn prepare_btree_index_covering_payload_column_indexes(
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
) -> Vec<usize> {
    super::covering_payload_column_names(index, table)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|column_name| super::schema_column_index(table, column_name.as_str()))
        .collect()
}

fn prepare_foreign_key(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    foreign_key: &ForeignKeyConstraint,
) -> Result<Option<PreparedForeignKey>> {
    if foreign_key.columns.is_empty() {
        return Ok(None);
    }
    let child_column_indexes = foreign_key
        .columns
        .iter()
        .map(|child_column_name| {
            table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, child_column_name))
                .ok_or_else(|| {
                    DbError::constraint(format!(
                        "foreign key column {} does not exist on {}",
                        child_column_name, table.name
                    ))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let parent = runtime
        .catalog
        .table(&foreign_key.referenced_table)
        .ok_or_else(|| {
            DbError::constraint(format!(
                "foreign key references unknown table {}",
                foreign_key.referenced_table
            ))
        })?;
    let referenced_columns = if foreign_key.referenced_columns.is_empty() {
        parent.primary_key_columns.clone()
    } else {
        foreign_key.referenced_columns.clone()
    };
    if referenced_columns.len() != foreign_key.columns.len() {
        return Ok(None);
    }
    let Some(parent_index) = unique_indexes_for_table(runtime, parent)
        .into_iter()
        .find(|index| {
            index.fresh
                && index.kind == IndexKind::Btree
                && index.predicate_sql.is_none()
                && index.columns.len() == referenced_columns.len()
                && index.columns.iter().zip(&referenced_columns).all(
                    |(index_column, referenced_column)| {
                        index_column.expression_sql.is_none()
                            && index_column
                                .column_name
                                .as_ref()
                                .is_some_and(|name| identifiers_equal(name, referenced_column))
                    },
                )
        })
    else {
        return Ok(None);
    };
    let Some(prepared_parent_index) = prepare_btree_insert_index(runtime, parent, parent_index)?
    else {
        return Ok(None);
    };
    if prepared_parent_index.predicate_expr.is_some() {
        return Ok(None);
    }
    Ok(Some(PreparedForeignKey {
        child_column_indexes,
        parent_table_name: foreign_key.referenced_table.clone(),
        parent_index_name: prepared_parent_index.name,
        parent_index_int64_key: prepared_parent_index.int64_key,
    }))
}

fn validate_prepared_insert(
    runtime: &EngineRuntime,
    prepared: &PreparedSimpleInsert,
    row: &[Value],
) -> Result<()> {
    for required in &prepared.required_columns {
        if matches!(row.get(required.index), Some(Value::Null)) {
            return Err(DbError::constraint(format!(
                "column {}.{} may not be NULL",
                prepared.table_name, required.name
            )));
        }
    }
    if !prepared.check_exprs.is_empty() {
        let empty_ctes = std::collections::BTreeMap::new();
        let display_table_name = prepared
            .catalog_table_name
            .as_deref()
            .unwrap_or(&prepared.table_name);
        for check_expr in &prepared.check_exprs {
            if matches!(
                runtime.eval_expr(
                    check_expr,
                    &prepared.check_dataset,
                    row,
                    &[],
                    &empty_ctes,
                    None,
                )?,
                Value::Bool(false)
            ) {
                return Err(DbError::constraint(format!(
                    "CHECK constraint failed on table {display_table_name}"
                )));
            }
        }
    }
    if prepared.use_generic_index_updates {
        let table =
            if prepared
                .unique_indexes
                .iter()
                .any(|index| index.predicate_expr.is_some())
            {
                Some(runtime.table_schema(&prepared.table_name).ok_or_else(|| {
                    DbError::sql(format!("unknown table {}", prepared.table_name))
                })?)
            } else {
                None
            };
        for index in &prepared.unique_indexes {
            let Some(key) = prepared_btree_index_key_if_row_should_be_indexed(
                runtime,
                table,
                &prepared.table_name,
                index,
                row,
            )?
            else {
                continue;
            };
            let Some(super::RuntimeIndex::Btree { keys, .. }) = runtime.index(&index.name) else {
                return Err(DbError::internal(format!(
                    "runtime index {} is missing",
                    index.name
                )));
            };
            let row_ids = keys.row_ids_for_key(&key);
            if row_ids_have_live_row(runtime, &prepared.table_name, row_ids)? {
                return Err(DbError::constraint(format!(
                    "unique constraint {} on {} was violated",
                    index.name, prepared.table_name
                )));
            }
        }
    }
    for foreign_key in &prepared.foreign_keys {
        let Some(super::RuntimeIndex::Btree { keys, .. }) =
            runtime.index(&foreign_key.parent_index_name)
        else {
            return Err(DbError::internal(format!(
                "runtime index {} is missing",
                foreign_key.parent_index_name
            )));
        };
        let parent_row_source = runtime.visible_table_row_source(&foreign_key.parent_table_name);
        let parent_index_is_authoritative = match parent_row_source {
            Some(parent_rows) => {
                !parent_rows.has_tombstoned_rows()
                    && (!runtime
                        .dirty_tables
                        .contains(&foreign_key.parent_table_name)
                        || runtime
                            .paged_mutations
                            .get(&foreign_key.parent_table_name)
                            .is_some_and(|delta| {
                                !delta.has_updates() && delta.deleted_rows.is_empty()
                            }))
            }
            None => !runtime
                .dirty_tables
                .contains(&foreign_key.parent_table_name),
        };
        if let [child_col_idx] = foreign_key.child_column_indexes.as_slice() {
            let child_value = row.get(*child_col_idx).ok_or_else(|| {
                DbError::internal("prepared foreign-key column index exceeded row width")
            })?;
            if matches!(child_value, Value::Null) {
                continue;
            }
            if foreign_key.parent_index_int64_key && !matches!(child_value, Value::Int64(_)) {
                return Err(DbError::constraint(format!(
                    "foreign key on {} references missing parent row in {}",
                    prepared.table_name, foreign_key.parent_table_name
                )));
            }
            let matched_row_ids = keys.row_ids_for_value_set(child_value)?;
            if matched_row_ids.is_empty() {
                return Err(DbError::constraint(format!(
                    "foreign key on {} references missing parent row in {}",
                    prepared.table_name, foreign_key.parent_table_name
                )));
            }
            if parent_index_is_authoritative {
                continue;
            }
            if !row_id_set_has_live_row(runtime, &foreign_key.parent_table_name, matched_row_ids)? {
                return Err(DbError::constraint(format!(
                    "foreign key on {} references missing parent row in {}",
                    prepared.table_name, foreign_key.parent_table_name
                )));
            }
            continue;
        }
        let mut child_values: SmallVec<[&Value; 4]> =
            SmallVec::with_capacity(foreign_key.child_column_indexes.len());
        let mut has_null = false;
        for index in &foreign_key.child_column_indexes {
            let value = row.get(*index).ok_or_else(|| {
                DbError::internal("prepared foreign-key column index exceeded row width")
            })?;
            if matches!(value, Value::Null) {
                has_null = true;
                break;
            }
            child_values.push(value);
        }
        if has_null {
            continue;
        }
        let Some(parent_index_schema) = runtime.catalog.index(&foreign_key.parent_index_name)
        else {
            return Err(DbError::internal(format!(
                "runtime index {} is missing",
                foreign_key.parent_index_name
            )));
        };
        let values = child_values
            .iter()
            .map(|value| (*value).clone())
            .collect::<Vec<_>>();
        let encoded = encode_composite_index_key_for_index(parent_index_schema, &values)?;
        let matched_row_ids = keys.row_ids_for_key(&RuntimeBtreeKey::Encoded(
            RuntimeEncodedKey::from_vec(encoded),
        ));
        if matched_row_ids.is_empty() {
            return Err(DbError::constraint(format!(
                "foreign key on {} references missing parent row in {}",
                prepared.table_name, foreign_key.parent_table_name
            )));
        }
        if parent_index_is_authoritative {
            continue;
        }
        let Some(parent_rows) = parent_row_source else {
            return Err(DbError::constraint(format!(
                "foreign key parent table {} has no row store",
                foreign_key.parent_table_name
            )));
        };
        let mut exists = false;
        for row_id in matched_row_ids {
            if parent_rows.row_by_id(row_id)?.is_some() {
                exists = true;
                break;
            }
        }
        if !exists {
            return Err(DbError::constraint(format!(
                "foreign key on {} references missing parent row in {}",
                prepared.table_name, foreign_key.parent_table_name
            )));
        }
    }
    Ok(())
}

impl EngineRuntime {
    /// Initial row id for a simple positional prepared insert.
    pub(crate) fn prepared_insert_initial_next_row_id(
        &self,
        prepared: &PreparedSimpleInsert,
    ) -> Result<i64> {
        prepared_next_row_id(self, prepared)
    }
}

fn prepared_next_row_id(runtime: &EngineRuntime, prepared: &PreparedSimpleInsert) -> Result<i64> {
    if let Some(table_name) = prepared.catalog_table_name.as_deref() {
        return runtime
            .catalog
            .tables
            .get(table_name)
            .map(|table| table.next_row_id)
            .ok_or_else(|| DbError::sql(format!("unknown table {}", prepared.table_name)));
    }
    runtime
        .table_schema(prepared.table_name.as_str())
        .map(|table| table.next_row_id)
        .ok_or_else(|| DbError::sql(format!("unknown table {}", prepared.table_name)))
}

fn materialize_prepared_insert_candidate(
    runtime: &EngineRuntime,
    prepared: &PreparedSimpleInsert,
    params: &[Value],
    next_row_id: &mut i64,
) -> Result<Vec<Value>> {
    let table_name = prepared.table_name.as_str();
    let mut candidate = Vec::with_capacity(prepared.columns.len());
    for (index, source) in prepared.value_sources.iter().enumerate() {
        let column = prepared.columns.get(index).ok_or_else(|| {
            DbError::internal(format!(
                "prepared insert column index {index} is out of range for {table_name}"
            ))
        })?;
        let mut value = resolve_prepared_insert_value_source(runtime, source, params)?;

        if column.auto_increment {
            match value {
                Value::Null => {
                    value = Value::Int64(*next_row_id);
                    *next_row_id += 1;
                }
                Value::Int64(explicit) => {
                    if explicit >= *next_row_id {
                        *next_row_id = explicit + 1;
                    }
                }
                _ => {
                    return Err(DbError::constraint(format!(
                        "auto-increment column {}.{} requires INT64 values",
                        table_name, column.name
                    )));
                }
            }
        }

        candidate.push(cast_prepared_owned_value(value, column.column_type)?);
    }
    Ok(candidate)
}

fn resolve_prepared_insert_value_source(
    runtime: &EngineRuntime,
    source: &PreparedInsertValueSource,
    params: &[Value],
) -> Result<Value> {
    match source {
        PreparedInsertValueSource::Literal(value) => Ok(value.clone()),
        PreparedInsertValueSource::Parameter(number) => params
            .get(number.saturating_sub(1))
            .cloned()
            .ok_or_else(|| DbError::sql(format!("parameter ${number} was not provided"))),
        PreparedInsertValueSource::Cast {
            source,
            target_type,
        } => cast_prepared_owned_value(
            resolve_prepared_insert_value_source(runtime, source, params)?,
            *target_type,
        ),
        PreparedInsertValueSource::DefaultExpr(expr) => runtime.eval_expr(
            expr,
            &Dataset::empty(),
            &[],
            params,
            &std::collections::BTreeMap::new(),
            None,
        ),
        PreparedInsertValueSource::Null => Ok(Value::Null),
    }
}

fn apply_prepared_generated_columns(
    runtime: &EngineRuntime,
    prepared: &PreparedSimpleInsert,
    row: &mut [Value],
    params: &[Value],
) -> Result<()> {
    if prepared.generated_columns.is_empty() {
        return Ok(());
    }

    let table = runtime
        .table_schema(prepared.table_name.as_str())
        .ok_or_else(|| DbError::sql(format!("unknown table {}", prepared.table_name)))?;
    for generated in &prepared.generated_columns {
        let column = table.columns.get(generated.index).ok_or_else(|| {
            DbError::internal("prepared generated column index exceeded table width")
        })?;
        let dataset = table_row_dataset(table, row, &table.name);
        let value = runtime.eval_expr(
            &generated.expr,
            &dataset,
            row,
            params,
            &std::collections::BTreeMap::new(),
            None,
        )?;
        let slot = row.get_mut(generated.index).ok_or_else(|| {
            DbError::internal("prepared generated column index exceeded row width")
        })?;
        *slot = super::constraints::coerce_column_value(column, value)?;
    }

    Ok(())
}

fn materialize_direct_positional_insert_candidate(
    prepared: &PreparedSimpleInsert,
    params: &[Value],
    next_row_id: &mut i64,
) -> Result<Vec<Value>> {
    if params.len() < prepared.columns.len() {
        return Err(DbError::sql(format!(
            "prepared insert expected {} parameters but received {}",
            prepared.columns.len(),
            params.len()
        )));
    }

    let table_name = prepared.table_name.as_str();
    let mut candidate = Vec::with_capacity(prepared.columns.len());
    for (param, column) in params.iter().zip(&prepared.columns) {
        if column.auto_increment {
            match param {
                Value::Null => {
                    candidate.push(Value::Int64(*next_row_id));
                    *next_row_id += 1;
                }
                Value::Int64(explicit) => {
                    if *explicit >= *next_row_id {
                        *next_row_id = explicit + 1;
                    }
                    candidate.push(Value::Int64(*explicit));
                }
                _ => {
                    return Err(DbError::constraint(format!(
                        "auto-increment column {}.{} requires INT64 values",
                        table_name, column.name
                    )));
                }
            }
            continue;
        }

        candidate.push(cast_prepared_param_value(param, column.column_type)?);
    }
    Ok(candidate)
}

fn cast_prepared_param_value(value: &Value, target_type: ColumnType) -> Result<Value> {
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    match (value, target_type) {
        (Value::Int64(value), ColumnType::Int64) => Ok(Value::Int64(*value)),
        (Value::Float64(value), ColumnType::Float64) => Ok(Value::Float64(*value)),
        (Value::Text(value), ColumnType::Text) => Ok(Value::Text(value.clone())),
        (Value::Bool(value), ColumnType::Bool) => Ok(Value::Bool(*value)),
        (Value::Blob(value), ColumnType::Blob) => Ok(Value::Blob(value.clone())),
        (Value::Decimal { scaled, scale }, ColumnType::Decimal) => Ok(Value::Decimal {
            scaled: *scaled,
            scale: *scale,
        }),
        (Value::Uuid(value), ColumnType::Uuid) => Ok(Value::Uuid(*value)),
        (Value::TimestampMicros(value), ColumnType::Timestamp) => {
            Ok(Value::TimestampMicros(*value))
        }
        (Value::DateDays(value), ColumnType::Date) => Ok(Value::DateDays(*value)),
        (Value::TimeMicros(value), ColumnType::Time) => Ok(Value::TimeMicros(*value)),
        (Value::TimestampTzMicros(value), ColumnType::TimestampTz) => {
            Ok(Value::TimestampTzMicros(*value))
        }
        (
            Value::Interval {
                months,
                days,
                micros,
            },
            ColumnType::Interval,
        ) => Ok(Value::Interval {
            months: *months,
            days: *days,
            micros: *micros,
        }),
        (Value::IpAddr { family, addr }, ColumnType::IpAddr) => Ok(Value::IpAddr {
            family: *family,
            addr: *addr,
        }),
        (
            Value::Cidr {
                family,
                prefix_len,
                network,
            },
            ColumnType::Cidr,
        ) => Ok(Value::Cidr {
            family: *family,
            prefix_len: *prefix_len,
            network: *network,
        }),
        (Value::MacAddr { len, bytes }, ColumnType::MacAddr) => Ok(Value::MacAddr {
            len: *len,
            bytes: *bytes,
        }),
        (Value::Geometry(value), ColumnType::Geometry) => Ok(Value::Geometry(value.clone())),
        (Value::Geography(value), ColumnType::Geography) => Ok(Value::Geography(value.clone())),
        (
            Value::Enum {
                enum_type_id,
                label_id,
            },
            ColumnType::Enum,
        ) => Ok(Value::Enum {
            enum_type_id: *enum_type_id,
            label_id: *label_id,
        }),
        _ => super::cast_value(value.clone(), target_type),
    }
}

fn cast_prepared_owned_value(value: Value, target_type: ColumnType) -> Result<Value> {
    if value_matches_column_type(&value, target_type) {
        Ok(value)
    } else {
        super::cast_value(value, target_type)
    }
}

fn value_matches_column_type(value: &Value, target_type: ColumnType) -> bool {
    matches!(value, Value::Null)
        || matches!(
            (value, target_type),
            (Value::Int64(_), ColumnType::Int64)
                | (Value::Float64(_), ColumnType::Float64)
                | (Value::Text(_), ColumnType::Text)
                | (Value::Bool(_), ColumnType::Bool)
                | (Value::Blob(_), ColumnType::Blob)
                | (Value::Decimal { .. }, ColumnType::Decimal)
                | (Value::Uuid(_), ColumnType::Uuid)
                | (Value::TimestampMicros(_), ColumnType::Timestamp)
                | (Value::DateDays(_), ColumnType::Date)
                | (Value::TimeMicros(_), ColumnType::Time)
                | (Value::TimestampTzMicros(_), ColumnType::TimestampTz)
                | (Value::Interval { .. }, ColumnType::Interval)
                | (Value::IpAddr { .. }, ColumnType::IpAddr)
                | (Value::Cidr { .. }, ColumnType::Cidr)
                | (Value::MacAddr { .. }, ColumnType::MacAddr)
                | (Value::Geometry(_), ColumnType::Geometry)
                | (Value::Geography(_), ColumnType::Geography)
                | (Value::Enum { .. }, ColumnType::Enum)
        )
}

fn apply_prepared_insert_index_updates(
    runtime: &mut EngineRuntime,
    prepared: &PreparedSimpleInsert,
    row: &StoredRow,
    check_unique: bool,
) -> Result<()> {
    let unique_tombstone_cleanup_required =
        prepared.insert_indexes.iter().any(|index| index.unique)
            && prepared
                .catalog_table_name
                .as_deref()
                .and_then(|table_name| runtime.tables.get(table_name))
                .is_none_or(|row_source| row_source.has_tombstoned_rows());
    // Native on-disk B+Trees are updated from the same computed keys, even
    // when the runtime container is also present (ADR 0236).
    for index in &prepared.insert_indexes {
        if runtime.has_native_index_root(&index.name) {
            if index.unique && prepared_index_contains_null(index, &row.values) {
                continue;
            }
            let key = prepared_btree_index_key(index, &row.values)?;
            runtime.record_native_index_delta(&index.name, &key, row.row_id, true)?;
        }
    }
    if !prepared.insert_indexes.is_empty()
        && prepared
            .insert_indexes
            .iter()
            .all(|index| !index.has_covering_payload && index.predicate_expr.is_none())
        && !unique_tombstone_cleanup_required
    {
        #[cfg(test)]
        PREPARED_UNCONDITIONAL_INDEX_FAST_PATH_COUNT
            .with(|count| count.set(count.get().saturating_add(1)));
        // The common bulk-insert shape has unconditional B-tree indexes and
        // no tombstones to reconcile. Detach the outer copy-on-write map once
        // per row, rather than repeating its Arc uniqueness check and map
        // traversal through `EngineRuntime::index_mut` for every index.
        // Covering, partial, and tombstone-bearing indexes retain the fully
        // general path below.
        let indexes = Arc::make_mut(&mut runtime.indexes);
        for index in &prepared.insert_indexes {
            if index.unique && prepared_index_contains_null(index, &row.values) {
                continue;
            }
            let key = prepared_btree_index_key(index, &row.values)?;
            let Some(super::RuntimeIndex::Btree { keys, covering }) =
                indexes.get_mut(&index.name).map(Arc::make_mut)
            else {
                return Err(DbError::internal(format!(
                    "runtime index {} is missing",
                    index.name
                )));
            };
            debug_assert!(covering.is_none());
            if check_unique && index.unique {
                if keys.insert_row_id(key, row.row_id).is_err() {
                    return Err(DbError::constraint(format!(
                        "unique constraint {} on {} was violated",
                        index.name, prepared.table_name
                    )));
                }
            } else {
                keys.insert_row_id(key, row.row_id)?;
            }
        }
        return Ok(());
    }

    let table = if prepared
        .insert_indexes
        .iter()
        .any(|index| index.has_covering_payload || index.predicate_expr.is_some())
    {
        Some(
            runtime
                .table_schema(&prepared.table_name)
                .cloned()
                .ok_or_else(|| DbError::sql(format!("unknown table {}", prepared.table_name)))?,
        )
    } else {
        None
    };
    for index in &prepared.insert_indexes {
        let Some(key) = prepared_btree_index_key_if_row_should_be_indexed(
            runtime,
            table.as_ref(),
            &prepared.table_name,
            index,
            &row.values,
        )?
        else {
            continue;
        };
        if index.int64_key {
            let RuntimeBtreeKey::Int64(key) = key else {
                return Err(DbError::internal(
                    "typed INT64 prepared index produced a non-INT64 key",
                ));
            };
            let covering_values = if let Some(table) = table.as_ref() {
                runtime
                    .catalog
                    .indexes
                    .get(&index.name)
                    .and_then(|index_schema| {
                        covering_payload_values_for_row(index_schema, table, &row.values)
                    })
            } else {
                None
            };
            if index.unique && unique_tombstone_cleanup_required {
                remove_tombstoned_unique_btree_entries_for_key(
                    runtime,
                    &prepared.table_name,
                    &index.name,
                    &RuntimeBtreeKey::Int64(key),
                )?;
            }
            let Some(super::RuntimeIndex::Btree { keys, covering }) =
                runtime.index_mut(&index.name)
            else {
                return Err(DbError::internal(format!(
                    "runtime index {} is missing",
                    index.name
                )));
            };
            let key = RuntimeBtreeKey::Int64(key);
            if check_unique && index.unique {
                if keys.insert_row_id(key, row.row_id).is_err() {
                    return Err(DbError::constraint(format!(
                        "unique constraint {} on {} was violated",
                        index.name, prepared.table_name
                    )));
                }
            } else {
                keys.insert_row_id(key, row.row_id)?;
            }
            if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
                covering.insert_row_values(row.row_id, values);
            }
            continue;
        }
        if index.uuid_key {
            let RuntimeBtreeKey::Uuid(key) = key else {
                return Err(DbError::internal(
                    "typed UUID prepared index produced a non-UUID key",
                ));
            };
            let covering_values = if let Some(table) = table.as_ref() {
                runtime
                    .catalog
                    .indexes
                    .get(&index.name)
                    .and_then(|index_schema| {
                        covering_payload_values_for_row(index_schema, table, &row.values)
                    })
            } else {
                None
            };
            if index.unique && unique_tombstone_cleanup_required {
                remove_tombstoned_unique_btree_entries_for_key(
                    runtime,
                    &prepared.table_name,
                    &index.name,
                    &RuntimeBtreeKey::Uuid(key),
                )?;
            }
            let Some(super::RuntimeIndex::Btree { keys, covering }) =
                runtime.index_mut(&index.name)
            else {
                return Err(DbError::internal(format!(
                    "runtime index {} is missing",
                    index.name
                )));
            };
            let key = RuntimeBtreeKey::Uuid(key);
            if check_unique && index.unique {
                if keys.insert_row_id(key, row.row_id).is_err() {
                    return Err(DbError::constraint(format!(
                        "unique constraint {} on {} was violated",
                        index.name, prepared.table_name
                    )));
                }
            } else {
                keys.insert_row_id(key, row.row_id)?;
            }
            if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
                covering.insert_row_values(row.row_id, values);
            }
            continue;
        }

        let covering_values = if let Some(table) = table.as_ref() {
            runtime
                .catalog
                .indexes
                .get(&index.name)
                .and_then(|index_schema| {
                    covering_payload_values_for_row(index_schema, table, &row.values)
                })
        } else {
            None
        };
        if index.unique && unique_tombstone_cleanup_required {
            remove_tombstoned_unique_btree_entries_for_key(
                runtime,
                &prepared.table_name,
                &index.name,
                &key,
            )?;
        }
        let Some(super::RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(&index.name)
        else {
            return Err(DbError::internal(format!(
                "runtime index {} is missing",
                index.name
            )));
        };
        if check_unique && index.unique {
            if keys.insert_row_id(key, row.row_id).is_err() {
                return Err(DbError::constraint(format!(
                    "unique constraint {} on {} was violated",
                    index.name, prepared.table_name
                )));
            }
            if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
                covering.insert_row_values(row.row_id, values);
            }
            continue;
        }
        keys.insert_row_id(key, row.row_id)?;
        if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
            covering.insert_row_values(row.row_id, values);
        }
    }
    Ok(())
}

fn prepared_index_is_primary_row_id_index(
    prepared: &PreparedSimpleInsert,
    index: &PreparedBtreeIndex,
) -> bool {
    let Some(pk_col) = prepared.primary_auto_row_id_column_index else {
        return false;
    };
    index.unique
        && index.column_indexes.as_slice() == [pk_col]
        && index.predicate_expr.is_none()
        && !index.has_covering_payload
}

fn prepared_btree_index_key(index: &PreparedBtreeIndex, row: &[Value]) -> Result<RuntimeBtreeKey> {
    if index.int64_key {
        let [column_index] = index.column_indexes.as_slice() else {
            return Err(DbError::internal(
                "typed INT64 prepared index expected exactly one indexed column",
            ));
        };
        let Value::Int64(value) = row
            .get(*column_index)
            .ok_or_else(|| DbError::internal("row is shorter than prepared insert plan"))?
        else {
            return Err(DbError::internal(
                "typed INT64 prepared index expected an INT64 value",
            ));
        };
        return Ok(RuntimeBtreeKey::Int64(*value));
    }
    if index.uuid_key {
        let [column_index] = index.column_indexes.as_slice() else {
            return Err(DbError::internal(
                "typed UUID prepared index expected exactly one indexed column",
            ));
        };
        let Value::Uuid(value) = row
            .get(*column_index)
            .ok_or_else(|| DbError::internal("row is shorter than prepared insert plan"))?
        else {
            return Err(DbError::internal(
                "typed UUID prepared index expected a UUID value",
            ));
        };
        return Ok(RuntimeBtreeKey::Uuid(*value));
    }
    if let [column_index] = index.column_indexes.as_slice() {
        let value = row
            .get(*column_index)
            .ok_or_else(|| DbError::internal("row is shorter than prepared insert plan"))?;
        return encode_runtime_index_key(value).map(RuntimeBtreeKey::Encoded);
    }

    let values = index
        .column_indexes
        .iter()
        .map(|&column_index| {
            row.get(column_index)
                .cloned()
                .ok_or_else(|| DbError::internal("row is shorter than prepared insert plan"))
        })
        .collect::<Result<Vec<_>>>()?;
    if values.len() == 1 {
        encode_runtime_index_key(&values[0]).map(RuntimeBtreeKey::Encoded)
    } else if index.composite_key_v2 {
        crate::record::key::encode_composite_index_key(&values)
            .map(RuntimeEncodedKey::from_vec)
            .map(RuntimeBtreeKey::Encoded)
    } else {
        Row::new(values)
            .encode()
            .map(RuntimeEncodedKey::from_vec)
            .map(RuntimeBtreeKey::Encoded)
    }
}

fn prepared_index_contains_null(index: &PreparedBtreeIndex, row: &[Value]) -> bool {
    if !index.nullable {
        return false;
    }
    index
        .column_indexes
        .iter()
        .any(|&column_index| matches!(row.get(column_index), Some(Value::Null)))
}

fn prepared_index_row_satisfies_predicate(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &PreparedBtreeIndex,
    row: &[Value],
) -> Result<bool> {
    let Some(predicate_expr) = index.predicate_expr.as_ref() else {
        return Ok(true);
    };
    let Some(index_schema) = runtime.catalog.indexes.get(&index.name) else {
        return Err(DbError::internal(format!(
            "catalog index {} is missing",
            index.name
        )));
    };
    row_satisfies_index_predicate_with_expr(runtime, index_schema, table, row, Some(predicate_expr))
}

fn prepared_btree_index_key_if_row_should_be_indexed(
    runtime: &EngineRuntime,
    table: Option<&crate::catalog::TableSchema>,
    table_name: &str,
    index: &PreparedBtreeIndex,
    row: &[Value],
) -> Result<Option<RuntimeBtreeKey>> {
    if index.predicate_expr.is_some() {
        let table = table.ok_or_else(|| {
            DbError::internal(format!("table schema for {table_name} is missing"))
        })?;
        if !prepared_index_row_satisfies_predicate(runtime, table, index, row)? {
            return Ok(None);
        }
    }
    if index.unique && prepared_index_contains_null(index, row) {
        return Ok(None);
    }
    prepared_btree_index_key(index, row).map(Some)
}

fn prepared_index_covering_payload_values(
    index: &PreparedBtreeIndex,
    row_values: &[Value],
) -> Result<Option<Vec<Value>>> {
    if index.covering_payload_column_indexes.is_empty() {
        return Ok(None);
    }
    index
        .covering_payload_column_indexes
        .iter()
        .map(|&index| {
            row_values
                .get(index)
                .cloned()
                .ok_or_else(|| DbError::internal("row is shorter than prepared index plan"))
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

fn apply_prepared_btree_index_update_for_row_change(
    runtime: &mut EngineRuntime,
    table_name: &str,
    index: &PreparedBtreeIndex,
    row_id: i64,
    old_row_values: &[Value],
    new_row_values: &[Value],
) -> Result<bool> {
    let table = if index.predicate_expr.is_some() {
        Some(
            runtime
                .table_schema(table_name)
                .ok_or_else(|| DbError::sql(format!("unknown table {table_name}")))?,
        )
    } else {
        None
    };
    let old_key = prepared_btree_index_key_if_row_should_be_indexed(
        runtime,
        table,
        table_name,
        index,
        old_row_values,
    )?;
    let new_key = prepared_btree_index_key_if_row_should_be_indexed(
        runtime,
        table,
        table_name,
        index,
        new_row_values,
    )?;

    if old_key == new_key {
        if old_key.is_some()
            && let Some(super::RuntimeIndex::Btree { covering, .. }) =
                runtime.index_mut(&index.name)
        {
            let covering_values = prepared_index_covering_payload_values(index, new_row_values)?;
            if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
                covering.insert_row_values(row_id, values);
            }
        }
        return Ok(true);
    }

    if runtime.has_native_index_root(&index.name) {
        if let Some(old_key) = old_key.as_ref() {
            runtime.record_native_index_delta(&index.name, old_key, row_id, false)?;
        }
        if let Some(new_key) = new_key.as_ref() {
            runtime.record_native_index_delta(&index.name, new_key, row_id, true)?;
        }
        if runtime.index(&index.name).is_none() {
            return Ok(true);
        }
    }
    let Some(super::RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(&index.name) else {
        return Ok(false);
    };

    if let Some(old_key) = old_key {
        keys.remove_row_id(&old_key, row_id)?;
    }

    let Some(new_key) = new_key else {
        if let Some(covering) = covering.as_mut() {
            covering.remove_row_id(row_id);
        }
        return Ok(true);
    };

    if index.unique {
        if keys.insert_row_id(new_key, row_id).is_err() {
            return Err(DbError::constraint(format!(
                "unique constraint {} on {} was violated",
                index.name, table_name
            )));
        }
    } else {
        keys.insert_row_id(new_key, row_id)?;
    }

    let covering_values = prepared_index_covering_payload_values(index, new_row_values)?;
    if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
        covering.insert_row_values(row_id, values);
    }

    Ok(true)
}

fn materialize_insert_source(
    runtime: &EngineRuntime,
    source: &InsertSource,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    match source {
        InsertSource::Values(rows) => rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|expr| {
                        runtime.eval_expr(
                            expr,
                            &Dataset::empty(),
                            &[],
                            params,
                            &std::collections::BTreeMap::new(),
                            None,
                        )
                    })
                    .collect()
            })
            .collect(),
        InsertSource::Query(query) => runtime
            .evaluate_query(query, params, &std::collections::BTreeMap::new())
            .map(Dataset::into_rows),
    }
}

fn materialize_insert_statement(
    runtime: &EngineRuntime,
    statement: &InsertStatement,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let InsertSource::Values(rows) = &statement.source else {
        return materialize_insert_source(runtime, &statement.source, params);
    };
    if !rows
        .iter()
        .flatten()
        .any(|expr| matches!(expr, Expr::Default))
    {
        return materialize_insert_source(runtime, &statement.source, params);
    }
    let table = runtime
        .table_schema(&statement.table_name)
        .ok_or_else(|| DbError::sql(format!("unknown table {}", statement.table_name)))?;
    let columns = if statement.columns.is_empty() {
        table
            .columns
            .iter()
            .filter(|column| column.generated_sql.is_none())
            .collect::<Vec<_>>()
    } else {
        statement
            .columns
            .iter()
            .map(|name| {
                table
                    .columns
                    .iter()
                    .find(|column| identifiers_equal(&column.name, name))
                    .ok_or_else(|| DbError::sql(format!("unknown column {name}")))
            })
            .collect::<Result<Vec<_>>>()?
    };
    rows.iter()
        .map(|row| {
            if row.len() != columns.len() {
                return Err(DbError::sql("INSERT column/value count mismatch"));
            }
            row.iter()
                .zip(&columns)
                .map(|(expr, column)| {
                    if matches!(expr, Expr::Default) {
                        runtime.default_value_for_column(column, params)
                    } else {
                        runtime.eval_expr(
                            expr,
                            &Dataset::empty(),
                            &[],
                            params,
                            &BTreeMap::new(),
                            None,
                        )
                    }
                })
                .collect()
        })
        .collect()
}

fn conflict_target(action: &ConflictAction) -> Result<ConflictTarget> {
    match action {
        ConflictAction::DoNothing { target } => Ok(target.clone()),
        ConflictAction::DoUpdate { target, .. } => Ok(target.clone()),
    }
}

pub(super) fn next_row_id(runtime: &mut EngineRuntime, table_name: &str) -> i64 {
    let table = if let Some(table) = runtime.temp_table_schema_mut(table_name) {
        table
    } else {
        runtime
            .catalog_table_mut(table_name)
            .expect("table must exist for row-id allocation")
    };
    let row_id = table.next_row_id;
    table.next_row_id += 1;
    row_id
}

pub(super) fn primary_row_id(table: &crate::catalog::TableSchema, row: &[Value]) -> Option<i64> {
    if table.primary_key_columns.len() != 1 {
        return None;
    }
    let column_name = &table.primary_key_columns[0];
    let column = table
        .columns
        .iter()
        .find(|column| column.name == *column_name)?;
    if !column.auto_increment {
        return None;
    }
    let index = table
        .columns
        .iter()
        .position(|entry| entry.name == *column_name)?;
    match row.get(index) {
        Some(Value::Int64(value)) => Some(*value),
        _ => None,
    }
}

pub(super) fn matching_row_ids(
    runtime: &EngineRuntime,
    table_name: &str,
    filter_table_ref: &str,
    table: &crate::catalog::TableSchema,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<Vec<i64>> {
    if let Some(indexed_row_ids) =
        indexed_row_ids_for_filter(runtime, filter_table_ref, table, filter, params)?
    {
        let Some(row_source) = runtime.visible_table_row_source(table_name) else {
            return Ok(Vec::new());
        };
        if indexed_row_ids.fully_covers_filter && !row_source.has_tombstoned_rows() {
            return Ok(indexed_row_ids.row_ids);
        }
        let mut matching = Vec::new();
        for row_id in indexed_row_ids.row_ids {
            let Some(row) = row_source.row_by_id(row_id)? else {
                continue;
            };
            if indexed_row_ids.fully_covers_filter {
                matching.push(row_id);
                continue;
            }
            let candidate = StoredRow {
                row_id,
                values: row.values().to_vec(),
            };
            if row_matches_filter(runtime, filter_table_ref, table, &candidate, filter, params)? {
                matching.push(row_id);
            }
        }
        return Ok(matching);
    }
    let Some(row_source) = runtime.visible_table_row_source(table_name) else {
        return Ok(Vec::new());
    };
    let mut matching = Vec::new();
    for row in row_source.rows() {
        let row = row?;
        let candidate = StoredRow {
            row_id: row.row_id(),
            values: row.values().to_vec(),
        };
        if row_matches_filter(runtime, filter_table_ref, table, &candidate, filter, params)? {
            matching.push(row.row_id());
        }
    }
    Ok(matching)
}

#[derive(Debug)]
struct IndexedFilterRowIds {
    row_ids: Vec<i64>,
    fully_covers_filter: bool,
}

fn indexed_row_ids_for_filter(
    runtime: &EngineRuntime,
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<Option<IndexedFilterRowIds>> {
    if !generated_columns_are_stored(table) {
        return Ok(None);
    }
    let Some(filter) = filter else {
        return Ok(None);
    };
    if let Some(row_ids) =
        row_id_range_row_ids_for_filter(runtime, table_ref, table, filter, params)?
    {
        return Ok(Some(IndexedFilterRowIds {
            row_ids,
            fully_covers_filter: true,
        }));
    }
    if let Some(row_ids) =
        single_btree_range_row_ids_for_filter(runtime, table_ref, table, filter, params)?
    {
        return Ok(Some(row_ids));
    }
    if let Some(row_ids) =
        compound_btree_range_row_ids_for_filter(runtime, table_ref, table, filter, params)?
    {
        return Ok(Some(row_ids));
    }
    let Some((filter_table, column_name, value_expr)) = simple_btree_lookup_filter(filter) else {
        return Ok(None);
    };
    if let Some(filter_table) = filter_table
        && !identifiers_equal(filter_table, &table.name)
        && !identifiers_equal(filter_table, table_ref)
    {
        return Ok(None);
    }
    let value = runtime.eval_expr(
        value_expr,
        &Dataset::empty(),
        &[],
        params,
        &std::collections::BTreeMap::new(),
        None,
    )?;
    if matches!(value, Value::Null) {
        return Ok(Some(IndexedFilterRowIds {
            row_ids: Vec::new(),
            fully_covers_filter: true,
        }));
    }
    if row_id_alias_column_name(table).is_some_and(|entry| identifiers_equal(entry, column_name)) {
        return Ok(Some(IndexedFilterRowIds {
            row_ids: match value {
                Value::Int64(row_id) => match runtime.visible_table_row_source(table_ref) {
                    Some(row_source) if row_source.row_by_id(row_id)?.is_some() => vec![row_id],
                    _ => Vec::new(),
                },
                _ => Vec::new(),
            },
            fully_covers_filter: true,
        }));
    }
    if runtime.visible_table_is_temporary(table_ref) {
        return Ok(None);
    }
    let value = super::coerce_lookup_literal(table, column_name, value_expr, value)?;
    if !super::timestamp_lookup_matches_schema(table, column_name, &value) {
        return Ok(None);
    }

    let Some(index) = runtime.catalog.indexes.values().find(|index| {
        identifiers_equal(&index.table_name, &table.name)
            && index.fresh
            && index.kind == IndexKind::Btree
            && index.predicate_sql.is_none()
            && index.columns.len() == 1
            && index.columns[0].expression_sql.is_none()
            && index.columns[0]
                .column_name
                .as_ref()
                .is_some_and(|entry| identifiers_equal(entry, column_name))
    }) else {
        return Ok(None);
    };
    let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(&index.name) else {
        return Ok(None);
    };
    if matches!(
        keys,
        super::RuntimeBtreeKeys::UniqueInt64(..) | super::RuntimeBtreeKeys::NonUniqueInt64(..)
    ) && !matches!(value, Value::Int64(_))
    {
        return Ok(None);
    }
    Ok(Some(IndexedFilterRowIds {
        row_ids: row_id_set_to_vec(keys.row_ids_for_value_set(&value)?),
        fully_covers_filter: true,
    }))
}

#[derive(Clone, Debug)]
struct DmlRangeBoundValue {
    value: Value,
    inclusive: bool,
}

fn compound_btree_range_row_ids_for_filter(
    runtime: &EngineRuntime,
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    filter: &Expr,
    params: &[Value],
) -> Result<Option<IndexedFilterRowIds>> {
    if runtime.visible_table_is_temporary(table_ref) {
        return Ok(None);
    }
    let predicates = dml_flattened_and_predicates(filter);

    for index in runtime.catalog.indexes.values() {
        if !identifiers_equal(&index.table_name, &table.name)
            || !index.fresh
            || index.kind != IndexKind::Btree
            || index.predicate_sql.is_some()
            || index.columns.len() < 2
            || index
                .columns
                .iter()
                .any(|column| column.expression_sql.is_some() || column.column_name.is_none())
        {
            continue;
        }

        let mut prefix_values = Vec::new();
        for index_column in &index.columns {
            let Some(column_name) = index_column.column_name.as_deref() else {
                break;
            };
            let Some(table_column) = table
                .columns
                .iter()
                .find(|column| identifiers_equal(&column.name, column_name))
            else {
                break;
            };
            let Some(value_expr) =
                dml_equality_expr_for_column(&predicates, table_ref, table, column_name)
            else {
                break;
            };
            let value = runtime.eval_expr(
                value_expr,
                &Dataset::empty(),
                &[],
                params,
                &std::collections::BTreeMap::new(),
                None,
            )?;
            if matches!(value, Value::Null) {
                return Ok(Some(IndexedFilterRowIds {
                    row_ids: Vec::new(),
                    fully_covers_filter: true,
                }));
            }
            prefix_values.push(super::constraints::coerce_column_value(
                table_column,
                value,
            )?);
        }

        if prefix_values.is_empty() || prefix_values.len() >= index.columns.len() {
            continue;
        }

        let range_column_name = index.columns[prefix_values.len()]
            .column_name
            .as_deref()
            .ok_or_else(|| DbError::internal("prepared compound index column missing name"))?;
        let Some(range_column) = table
            .columns
            .iter()
            .find(|column| identifiers_equal(&column.name, range_column_name))
        else {
            continue;
        };
        let Some((lower, upper)) = dml_range_bounds_for_column(
            runtime,
            &predicates,
            table_ref,
            table,
            range_column_name,
            range_column,
            params,
        )?
        else {
            continue;
        };
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(&index.name) else {
            continue;
        };
        let used_predicate_count =
            prefix_values.len() + usize::from(lower.is_some()) + usize::from(upper.is_some());
        return Ok(Some(IndexedFilterRowIds {
            row_ids: compound_btree_range_row_ids(
                keys,
                &prefix_values,
                prefix_values.len(),
                lower.as_ref(),
                upper.as_ref(),
                index.composite_key_v2,
            )?,
            fully_covers_filter: used_predicate_count == predicates.len(),
        }));
    }

    Ok(None)
}

fn dml_flattened_and_predicates(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            let mut predicates = dml_flattened_and_predicates(left);
            predicates.extend(dml_flattened_and_predicates(right));
            predicates
        }
        _ => vec![expr],
    }
}

fn dml_filter_table_matches(
    filter_table: Option<&str>,
    table_ref: &str,
    table: &crate::catalog::TableSchema,
) -> bool {
    filter_table.is_none_or(|name| {
        identifiers_equal(name, &table.name) || identifiers_equal(name, table_ref)
    })
}

fn dml_equality_expr_for_column<'a>(
    predicates: &[&'a Expr],
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    column_name: &str,
) -> Option<&'a Expr> {
    predicates.iter().find_map(|predicate| {
        let (filter_table, candidate_column, value_expr) = simple_btree_lookup_filter(predicate)?;
        (identifiers_equal(candidate_column, column_name)
            && dml_filter_table_matches(filter_table, table_ref, table))
        .then_some(value_expr)
    })
}

fn dml_range_bounds_for_column(
    runtime: &EngineRuntime,
    predicates: &[&Expr],
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    column_name: &str,
    column: &crate::catalog::ColumnSchema,
    params: &[Value],
) -> Result<Option<(Option<DmlRangeBoundValue>, Option<DmlRangeBoundValue>)>> {
    let mut lower = None;
    let mut upper = None;
    for predicate in predicates {
        let Some((filter_table, candidate_column, kind, value_expr)) =
            dml_simple_range_bound(predicate)
        else {
            continue;
        };
        if !identifiers_equal(candidate_column, column_name)
            || !dml_filter_table_matches(filter_table, table_ref, table)
        {
            continue;
        }
        let value = runtime.eval_expr(
            value_expr,
            &Dataset::empty(),
            &[],
            params,
            &std::collections::BTreeMap::new(),
            None,
        )?;
        if matches!(value, Value::Null) {
            return Ok(None);
        }
        let value = super::constraints::coerce_column_value(column, value)?;
        match kind {
            DmlRangeBoundKind::Lower(inclusive) => {
                if lower.is_some() {
                    return Ok(None);
                }
                lower = Some(DmlRangeBoundValue { value, inclusive });
            }
            DmlRangeBoundKind::Upper(inclusive) => {
                if upper.is_some() {
                    return Ok(None);
                }
                upper = Some(DmlRangeBoundValue { value, inclusive });
            }
        }
    }

    if lower.is_none() && upper.is_none() {
        Ok(None)
    } else {
        Ok(Some((lower, upper)))
    }
}

fn dml_filter_covers_index_predicate(
    runtime: &EngineRuntime,
    predicates: &[&Expr],
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    predicate_sql: &str,
    params: &[Value],
) -> Result<Option<usize>> {
    let predicate = parse_expression_sql(predicate_sql)?;
    let Some((predicate_table, predicate_column, predicate_value_expr)) =
        simple_btree_lookup_filter(&predicate)
    else {
        return Ok(None);
    };
    if !dml_filter_table_matches(predicate_table, table_ref, table) {
        return Ok(None);
    }
    let Some(column) = table
        .columns
        .iter()
        .find(|column| identifiers_equal(&column.name, predicate_column))
    else {
        return Ok(None);
    };
    let Some(filter_value_expr) =
        dml_equality_expr_for_column(predicates, table_ref, table, predicate_column)
    else {
        return Ok(None);
    };
    let predicate_value = runtime.eval_expr(
        predicate_value_expr,
        &Dataset::empty(),
        &[],
        params,
        &std::collections::BTreeMap::new(),
        None,
    )?;
    let filter_value = runtime.eval_expr(
        filter_value_expr,
        &Dataset::empty(),
        &[],
        params,
        &std::collections::BTreeMap::new(),
        None,
    )?;
    let predicate_value = super::constraints::coerce_column_value(column, predicate_value)?;
    let filter_value = super::constraints::coerce_column_value(column, filter_value)?;
    Ok(
        (compare_values(&predicate_value, &filter_value)? == std::cmp::Ordering::Equal)
            .then_some(1),
    )
}

fn single_btree_range_row_ids_for_filter(
    runtime: &EngineRuntime,
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    filter: &Expr,
    params: &[Value],
) -> Result<Option<IndexedFilterRowIds>> {
    if runtime.visible_table_is_temporary(table_ref) {
        return Ok(None);
    }
    let predicates = dml_flattened_and_predicates(filter);

    for index in runtime.catalog.indexes.values() {
        if !identifiers_equal(&index.table_name, &table.name)
            || !index.fresh
            || index.kind != IndexKind::Btree
            || index.columns.len() != 1
            || index.columns[0].expression_sql.is_some()
        {
            continue;
        }
        let Some(column_name) = index.columns[0].column_name.as_deref() else {
            continue;
        };
        let Some(column) = table
            .columns
            .iter()
            .find(|column| identifiers_equal(&column.name, column_name))
        else {
            continue;
        };
        let Some((lower, upper)) = dml_range_bounds_for_column(
            runtime,
            &predicates,
            table_ref,
            table,
            column_name,
            column,
            params,
        )?
        else {
            continue;
        };
        let predicate_count = if let Some(predicate_sql) = index.predicate_sql.as_deref() {
            let Some(count) = dml_filter_covers_index_predicate(
                runtime,
                &predicates,
                table_ref,
                table,
                predicate_sql,
                params,
            )?
            else {
                continue;
            };
            count
        } else {
            0
        };
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(&index.name) else {
            continue;
        };
        let used_predicate_count =
            predicate_count + usize::from(lower.is_some()) + usize::from(upper.is_some());
        return Ok(Some(IndexedFilterRowIds {
            row_ids: single_btree_range_row_ids(keys, lower.as_ref(), upper.as_ref())?,
            fully_covers_filter: used_predicate_count == predicates.len(),
        }));
    }

    Ok(None)
}

fn single_btree_range_row_ids(
    keys: &super::RuntimeBtreeKeys,
    lower: Option<&DmlRangeBoundValue>,
    upper: Option<&DmlRangeBoundValue>,
) -> Result<Vec<i64>> {
    use std::ops::Bound;

    let lower_key = lower
        .map(|bound| encode_runtime_index_key(&bound.value))
        .transpose()?;
    let upper_key = upper
        .map(|bound| encode_runtime_index_key(&bound.value))
        .transpose()?;
    let lower_bound: Bound<&[u8]> = match (lower, lower_key.as_ref()) {
        (Some(bound), Some(key)) if bound.inclusive => Bound::Included(key.as_slice()),
        (Some(_), Some(key)) => Bound::Excluded(key.as_slice()),
        _ => Bound::Unbounded,
    };
    let upper_bound: Bound<&[u8]> = match (upper, upper_key.as_ref()) {
        (Some(bound), Some(key)) if bound.inclusive => Bound::Included(key.as_slice()),
        (Some(_), Some(key)) => Bound::Excluded(key.as_slice()),
        _ => Bound::Unbounded,
    };

    let mut row_ids = Vec::new();
    match keys {
        super::RuntimeBtreeKeys::UniqueEncoded(entries, deleted) => {
            for (_, row_id) in entries.range::<[u8], _>((lower_bound, upper_bound)) {
                if !deleted.contains(row_id) {
                    row_ids.push(*row_id);
                }
            }
        }
        super::RuntimeBtreeKeys::NonUniqueEncoded(entries, deleted) => {
            for (_, entry_row_ids) in entries.range::<[u8], _>((lower_bound, upper_bound)) {
                row_ids.extend(
                    entry_row_ids
                        .iter()
                        .copied()
                        .filter(|row_id| !deleted.contains(row_id)),
                );
            }
        }
        super::RuntimeBtreeKeys::UniqueInt64(entries, deleted) => {
            for (key, row_id) in entries.iter() {
                if deleted.contains(&row_id) {
                    continue;
                }
                if dml_value_position_in_range(&Value::Int64(key), lower, upper)?
                    == DmlRangePosition::Match
                {
                    row_ids.push(row_id);
                }
            }
        }
        super::RuntimeBtreeKeys::NonUniqueInt64(entries, deleted) => {
            for (key, entry_row_ids) in entries.iter() {
                if dml_value_position_in_range(&Value::Int64(key), lower, upper)?
                    != DmlRangePosition::Match
                {
                    continue;
                }
                row_ids.extend(
                    entry_row_ids
                        .iter()
                        .filter(|row_id| !deleted.contains(row_id)),
                );
            }
        }
        super::RuntimeBtreeKeys::UniqueUuid(entries, deleted) => {
            for (key, row_id) in entries.iter() {
                if deleted.contains(row_id) {
                    continue;
                }
                if dml_value_position_in_range(&Value::Uuid(*key), lower, upper)?
                    == DmlRangePosition::Match
                {
                    row_ids.push(*row_id);
                }
            }
        }
        super::RuntimeBtreeKeys::NonUniqueUuid(entries, deleted) => {
            for (key, entry_row_ids) in entries.iter() {
                if dml_value_position_in_range(&Value::Uuid(*key), lower, upper)?
                    != DmlRangePosition::Match
                {
                    continue;
                }
                row_ids.extend(
                    entry_row_ids
                        .iter()
                        .copied()
                        .filter(|row_id| !deleted.contains(row_id)),
                );
            }
        }
    }
    row_ids.sort_unstable();
    row_ids.dedup();
    Ok(row_ids)
}

fn compound_btree_range_row_ids(
    keys: &super::RuntimeBtreeKeys,
    prefix_values: &[Value],
    range_value_index: usize,
    lower: Option<&DmlRangeBoundValue>,
    upper: Option<&DmlRangeBoundValue>,
    composite_key_v2: bool,
) -> Result<Vec<i64>> {
    if composite_key_v2 {
        use std::ops::Bound;
        let equality_prefix = crate::record::key::composite_index_key_prefix(prefix_values)?;
        let lower_bound = match lower {
            None => Bound::Included(equality_prefix.clone()),
            Some(bound) => {
                let mut values = prefix_values.to_vec();
                values.push(bound.value.clone());
                let prefix = crate::record::key::composite_index_key_prefix(&values)?;
                if bound.inclusive {
                    Bound::Included(prefix)
                } else {
                    match crate::record::key::index_prefix_successor(&prefix) {
                        Some(successor) => Bound::Included(successor),
                        None => return Ok(Vec::new()),
                    }
                }
            }
        };
        let upper_bound = match upper {
            None => match crate::record::key::index_prefix_successor(&equality_prefix) {
                Some(successor) => Bound::Excluded(successor),
                None => Bound::Unbounded,
            },
            Some(bound) => {
                let mut values = prefix_values.to_vec();
                values.push(bound.value.clone());
                let prefix = crate::record::key::composite_index_key_prefix(&values)?;
                if bound.inclusive {
                    match crate::record::key::index_prefix_successor(&prefix) {
                        Some(successor) => Bound::Excluded(successor),
                        None => Bound::Unbounded,
                    }
                } else {
                    Bound::Excluded(prefix)
                }
            }
        };
        let lower_ref = match &lower_bound {
            Bound::Included(key) => Bound::Included(key.as_slice()),
            Bound::Excluded(key) => Bound::Excluded(key.as_slice()),
            Bound::Unbounded => Bound::Unbounded,
        };
        let upper_ref = match &upper_bound {
            Bound::Included(key) => Bound::Included(key.as_slice()),
            Bound::Excluded(key) => Bound::Excluded(key.as_slice()),
            Bound::Unbounded => Bound::Unbounded,
        };
        let mut row_ids = Vec::new();
        keys.for_each_encoded_key_range(lower_ref, upper_ref, false, |_key, row_id| {
            row_ids.push(row_id);
            Ok(false)
        })?;
        row_ids.sort_unstable();
        row_ids.dedup();
        return Ok(row_ids);
    }
    let _ = range_value_index;
    let mut row_ids = Vec::new();
    let mut collect_matching_row_ids =
        |encoded_key: &[u8], entry_row_ids: &[i64], deleted: &BTreeSet<i64>| -> Result<()> {
            if !Row::encoded_prefix_matches(encoded_key, prefix_values)? {
                return Ok(());
            }
            let row = Row::decode(encoded_key)?;
            let Some(range_value) = row.values().get(range_value_index) else {
                return Ok(());
            };
            if dml_value_position_in_range(range_value, lower, upper)? != DmlRangePosition::Match {
                return Ok(());
            }
            row_ids.extend(
                entry_row_ids
                    .iter()
                    .copied()
                    .filter(|row_id| !deleted.contains(row_id)),
            );
            Ok(())
        };

    match keys {
        super::RuntimeBtreeKeys::UniqueEncoded(entries, deleted) => {
            for (encoded_key, row_id) in entries.iter() {
                collect_matching_row_ids(encoded_key, std::slice::from_ref(row_id), deleted)?;
            }
        }
        super::RuntimeBtreeKeys::NonUniqueEncoded(entries, deleted) => {
            for (encoded_key, entry_row_ids) in entries.iter() {
                collect_matching_row_ids(encoded_key, entry_row_ids, deleted)?;
            }
        }
        super::RuntimeBtreeKeys::UniqueInt64(_, _)
        | super::RuntimeBtreeKeys::NonUniqueInt64(_, _)
        | super::RuntimeBtreeKeys::UniqueUuid(_, _)
        | super::RuntimeBtreeKeys::NonUniqueUuid(_, _) => {}
    }

    row_ids.sort_unstable();
    row_ids.dedup();
    Ok(row_ids)
}

#[derive(Clone, Copy, Debug)]
enum DmlRangeBoundKind {
    Lower(bool),
    Upper(bool),
}

fn dml_simple_range_bound(
    predicate: &Expr,
) -> Option<(Option<&str>, &str, DmlRangeBoundKind, &Expr)> {
    let Expr::Binary { left, op, right } = predicate else {
        return None;
    };
    dml_range_bound_from_column_left(left, *op, right)
        .or_else(|| dml_range_bound_from_column_left(right, reverse_dml_range_op(*op)?, left))
}

fn dml_range_bound_from_column_left<'a>(
    left: &'a Expr,
    op: BinaryOp,
    right: &'a Expr,
) -> Option<(Option<&'a str>, &'a str, DmlRangeBoundKind, &'a Expr)> {
    let Expr::Column { table, column } = left else {
        return None;
    };
    if !simple_constant_bound_expr(right) {
        return None;
    }
    let kind = match op {
        BinaryOp::Gt => DmlRangeBoundKind::Lower(false),
        BinaryOp::GtEq => DmlRangeBoundKind::Lower(true),
        BinaryOp::Lt => DmlRangeBoundKind::Upper(false),
        BinaryOp::LtEq => DmlRangeBoundKind::Upper(true),
        _ => return None,
    };
    Some((table.as_deref(), column.as_str(), kind, right))
}

fn reverse_dml_range_op(op: BinaryOp) -> Option<BinaryOp> {
    match op {
        BinaryOp::Gt => Some(BinaryOp::Lt),
        BinaryOp::GtEq => Some(BinaryOp::LtEq),
        BinaryOp::Lt => Some(BinaryOp::Gt),
        BinaryOp::LtEq => Some(BinaryOp::GtEq),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DmlRangePosition {
    Before,
    Match,
    After,
}

fn dml_value_position_in_range(
    value: &Value,
    lower: Option<&DmlRangeBoundValue>,
    upper: Option<&DmlRangeBoundValue>,
) -> Result<DmlRangePosition> {
    if matches!(value, Value::Null) {
        return Ok(DmlRangePosition::Before);
    }
    if let Some(bound) = lower {
        let ordering = compare_values(value, &bound.value)?;
        if ordering == std::cmp::Ordering::Less
            || (!bound.inclusive && ordering == std::cmp::Ordering::Equal)
        {
            return Ok(DmlRangePosition::Before);
        }
    }
    if let Some(bound) = upper {
        let ordering = compare_values(value, &bound.value)?;
        if ordering == std::cmp::Ordering::Greater
            || (!bound.inclusive && ordering == std::cmp::Ordering::Equal)
        {
            return Ok(DmlRangePosition::After);
        }
    }
    Ok(DmlRangePosition::Match)
}

fn row_id_range_row_ids_for_filter(
    runtime: &EngineRuntime,
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    filter: &Expr,
    params: &[Value],
) -> Result<Option<Vec<i64>>> {
    let Some(row_id_column) = row_id_alias_column_name(table) else {
        return Ok(None);
    };
    let Some((filter_table, column_name, low_expr, high_expr)) =
        simple_row_id_between_filter(filter)
    else {
        return Ok(None);
    };
    if !identifiers_equal(column_name, row_id_column) {
        return Ok(None);
    }
    if let Some(filter_table) = filter_table
        && !identifiers_equal(filter_table, &table.name)
        && !identifiers_equal(filter_table, table_ref)
    {
        return Ok(None);
    }

    let low_value = runtime.eval_expr(
        low_expr,
        &Dataset::empty(),
        &[],
        params,
        &std::collections::BTreeMap::new(),
        None,
    )?;
    let high_value = runtime.eval_expr(
        high_expr,
        &Dataset::empty(),
        &[],
        params,
        &std::collections::BTreeMap::new(),
        None,
    )?;
    let (Value::Int64(low), Value::Int64(high)) = (low_value, high_value) else {
        return Ok(None);
    };
    if high < low {
        return Ok(Some(Vec::new()));
    }
    let Some(width) = high
        .checked_sub(low)
        .and_then(|delta| delta.checked_add(1))
        .and_then(|delta| usize::try_from(delta).ok())
    else {
        return Ok(None);
    };
    let Some(row_source) = runtime.visible_table_row_source(table_ref) else {
        return Ok(Some(Vec::new()));
    };
    let row_count = row_source.row_count();
    let max_enumerated_range = row_count.saturating_mul(4).max(1024);
    if width > max_enumerated_range {
        return Ok(None);
    }

    Ok(Some(row_source.row_ids_in_range(low, high)))
}

pub(crate) fn row_id_alias_column_name(table: &crate::catalog::TableSchema) -> Option<&str> {
    if table.primary_key_columns.len() != 1 {
        return None;
    }
    let primary_key_column = &table.primary_key_columns[0];
    table
        .columns
        .iter()
        .find(|column| identifiers_equal(&column.name, primary_key_column) && column.auto_increment)
        .map(|column| column.name.as_str())
}

fn row_id_alias_column_index(table: &crate::catalog::TableSchema) -> Option<usize> {
    let row_id_alias = row_id_alias_column_name(table)?;
    table
        .columns
        .iter()
        .position(|column| identifiers_equal(&column.name, row_id_alias))
}

fn simple_row_id_between_filter(filter: &Expr) -> Option<(Option<&str>, &str, &Expr, &Expr)> {
    let Expr::Between {
        expr,
        low,
        high,
        negated,
    } = filter
    else {
        return None;
    };
    if *negated {
        return None;
    }
    let Expr::Column { table, column } = expr.as_ref() else {
        return None;
    };
    if !simple_constant_bound_expr(low) || !simple_constant_bound_expr(high) {
        return None;
    }
    Some((
        table.as_deref(),
        column.as_str(),
        low.as_ref(),
        high.as_ref(),
    ))
}

fn simple_constant_bound_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Parameter(_) => true,
        Expr::Cast { expr, .. } => simple_constant_bound_expr(expr),
        _ => false,
    }
}

fn row_id_set_to_vec(row_ids: RuntimeRowIdSet<'_>) -> Vec<i64> {
    let mut values = Vec::with_capacity(row_ids.len());
    row_ids.for_each(|row_id| values.push(row_id));
    values
}

fn row_ids_have_live_row<I>(runtime: &EngineRuntime, table_name: &str, row_ids: I) -> Result<bool>
where
    I: IntoIterator<Item = i64>,
{
    let mut row_ids = row_ids.into_iter();
    let Some(row_source) = runtime.visible_table_row_source(table_name) else {
        return Ok(row_ids.next().is_some());
    };
    for row_id in row_ids {
        if row_source.contains_live_row_id(row_id)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn row_id_set_has_live_row(
    runtime: &EngineRuntime,
    table_name: &str,
    row_ids: RuntimeRowIdSet<'_>,
) -> Result<bool> {
    match row_ids {
        RuntimeRowIdSet::Empty => Ok(false),
        RuntimeRowIdSet::Single(row_id) => row_ids_have_live_row(runtime, table_name, [row_id]),
        RuntimeRowIdSet::Contiguous { start, len } => row_ids_have_live_row(
            runtime,
            table_name,
            (0..len).map(|offset| start + offset as i64),
        ),
        RuntimeRowIdSet::Many(ids) => {
            row_ids_have_live_row(runtime, table_name, ids.iter().copied())
        }
        RuntimeRowIdSet::Owned(ids) => row_ids_have_live_row(runtime, table_name, ids),
    }
}

fn remove_tombstoned_unique_btree_entries_for_key(
    runtime: &mut EngineRuntime,
    table_name: &str,
    index_name: &str,
    key: &RuntimeBtreeKey,
) -> Result<()> {
    let Some(row_source) = runtime.visible_table_row_source(table_name) else {
        return Ok(());
    };
    if !row_source.has_tombstoned_rows() {
        return Ok(());
    }
    let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(index_name) else {
        return Ok(());
    };
    let mut stale_row_ids = Vec::new();
    for row_id in keys.row_ids_for_key(key) {
        if row_source.row_by_id(row_id)?.is_none() {
            stale_row_ids.push(row_id);
        }
    }
    if stale_row_ids.is_empty() {
        return Ok(());
    }
    let Some(RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(index_name) else {
        return Ok(());
    };
    for row_id in stale_row_ids {
        keys.remove_row_id(key, row_id)?;
        if let Some(covering) = covering.as_mut() {
            covering.remove_row_id(row_id);
        }
    }
    Ok(())
}

fn simple_btree_lookup_filter(filter: &Expr) -> Option<(Option<&str>, &str, &Expr)> {
    match filter {
        Expr::Binary { left, op, right } if *op == BinaryOp::Eq => match (&**left, &**right) {
            (Expr::Column { table, column }, value) if simple_btree_lookup_value_expr(value) => {
                Some((table.as_deref(), column.as_str(), value))
            }
            (value, Expr::Column { table, column }) if simple_btree_lookup_value_expr(value) => {
                Some((table.as_deref(), column.as_str(), value))
            }
            _ => None,
        },
        _ => None,
    }
}

fn simple_btree_lookup_value_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Parameter(_) => true,
        Expr::Cast { expr, .. } => simple_btree_lookup_value_expr(expr),
        _ => false,
    }
}

fn compile_prepared_simple_value_source(expr: &Expr) -> Option<PreparedSimpleValueSource> {
    match expr {
        Expr::Literal(value) => Some(PreparedSimpleValueSource::Literal(value.clone())),
        Expr::Parameter(number) => Some(PreparedSimpleValueSource::Parameter(*number)),
        Expr::Cast { expr, target_type } => {
            compile_prepared_simple_value_source(expr).map(|source| {
                PreparedSimpleValueSource::Cast {
                    source: Box::new(source),
                    target_type: *target_type,
                }
            })
        }
        _ => None,
    }
}

pub(crate) fn compile_prepared_lookup_value_source(
    table: &TableSchema,
    column: &str,
    expr: &Expr,
) -> Result<Option<PreparedSimpleValueSource>> {
    if let Expr::Literal(value @ Value::Text(_)) = expr {
        return super::coerce_lookup_literal(table, column, expr, value.clone())
            .map(|value| Some(PreparedSimpleValueSource::Literal(value)));
    }
    Ok(compile_prepared_simple_value_source(expr))
}

fn prepared_timestamp_lookup_matches_schema(
    table: &TableSchema,
    column: &str,
    expr: &Expr,
) -> bool {
    let Some(index) = super::schema_column_index(table, column) else {
        return false;
    };
    let column_type = table.columns[index].column_type;
    // A parameter's timestamp tag is unknown when compiling a prepared plan.
    // Use the generic path unless its type is known to match the persisted key.
    !matches!(column_type, ColumnType::Timestamp | ColumnType::TimestampTz)
        || super::type_of::declared_type(expr, &Dataset::empty(), &[]) == Some(column_type)
}

pub(crate) fn resolve_prepared_simple_value(
    source: &PreparedSimpleValueSource,
    params: &[Value],
) -> Result<Value> {
    match source {
        PreparedSimpleValueSource::Literal(value) => Ok(value.clone()),
        PreparedSimpleValueSource::Parameter(number) => params
            .get(number.saturating_sub(1))
            .cloned()
            .ok_or_else(|| DbError::sql(format!("parameter ${number} was not provided"))),
        PreparedSimpleValueSource::Cast {
            source,
            target_type,
        } => {
            cast_prepared_simple_value(resolve_prepared_simple_value(source, params)?, *target_type)
        }
    }
}

fn resolve_prepared_simple_update_row_id(
    runtime: &EngineRuntime,
    prepared: &PreparedSimpleUpdate,
    params: &[Value],
) -> Result<Option<i64>> {
    match &prepared.lookup {
        PreparedSimpleUpdateLookup::RowId(value_source) => {
            Ok(match resolve_prepared_simple_value(value_source, params)? {
                Value::Int64(value) => Some(value),
                _ => None,
            })
        }
        PreparedSimpleUpdateLookup::UniqueIndex {
            index_name,
            value_source,
        } => {
            let value = resolve_prepared_simple_value(value_source, params)?;
            if matches!(value, Value::Null) {
                return Ok(None);
            }
            let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(index_name) else {
                return Ok(None);
            };
            let row_ids = row_id_set_to_vec(keys.row_ids_for_value_set(&value)?);
            Ok(match row_ids.as_slice() {
                [row_id] => Some(*row_id),
                _ => None,
            })
        }
    }
}

fn cast_prepared_simple_value(value: Value, column_type: ColumnType) -> Result<Value> {
    super::cast_value(value, column_type)
}

fn prepare_simple_delete_restrict_children(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
) -> Result<Option<Vec<PreparedSimpleDeleteRestrictChild>>> {
    if table.temporary {
        return Ok(Some(Vec::new()));
    }

    let mut prepared = Vec::new();
    for child_table in runtime.catalog.tables.values().filter(|child| {
        child
            .foreign_keys
            .iter()
            .any(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
    }) {
        for foreign_key in child_table
            .foreign_keys
            .iter()
            .filter(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
        {
            match foreign_key.on_delete {
                ForeignKeyAction::NoAction | ForeignKeyAction::Restrict => {}
                _ => return Ok(None),
            }
            if foreign_key.columns.is_empty() {
                return Ok(None);
            }
            let referenced_columns = if foreign_key.referenced_columns.is_empty() {
                table.primary_key_columns.clone()
            } else {
                foreign_key.referenced_columns.clone()
            };
            if referenced_columns.len() != foreign_key.columns.len() {
                return Ok(None);
            }
            let parent_column_indexes = referenced_columns
                .iter()
                .map(|referenced_column| {
                    table
                        .columns
                        .iter()
                        .position(|column| identifiers_equal(&column.name, referenced_column))
                        .ok_or(())
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| DbError::internal("parent foreign-key column is missing"))?;
            let child_column_indexes = foreign_key
                .columns
                .iter()
                .map(|child_column| {
                    child_table
                        .columns
                        .iter()
                        .position(|column| identifiers_equal(&column.name, child_column))
                        .ok_or(())
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| DbError::internal("child foreign-key column is missing"))?;
            let child_index = runtime
                .catalog
                .indexes
                .values()
                .filter(|index| {
                    identifiers_equal(&index.table_name, &child_table.name)
                        && index.kind == IndexKind::Btree
                        && index.predicate_sql.is_none()
                        && index.columns.len() >= foreign_key.columns.len()
                        && index
                            .columns
                            .iter()
                            .take(foreign_key.columns.len())
                            .zip(&foreign_key.columns)
                            .all(|(index_column, foreign_key_column)| {
                                index_column.expression_sql.is_none()
                                    && index_column.column_name.as_ref().is_some_and(|entry| {
                                        identifiers_equal(entry, foreign_key_column)
                                    })
                            })
                })
                .min_by_key(|index| index.columns.len())
                .map(|index| (index.name.clone(), foreign_key.columns.len()));
            let child_index_name = child_index.as_ref().map(|(name, _)| name.clone());
            let child_index_prefix_len = child_index.as_ref().map(|(_, prefix_len)| *prefix_len);
            prepared.push(PreparedSimpleDeleteRestrictChild {
                child_table_name: child_table.name.clone(),
                child_column_indexes,
                child_index_name,
                child_index_prefix_len,
                parent_column_indexes,
            });
        }
    }
    Ok(Some(prepared))
}

fn prepare_simple_delete_prepared_restrict_children(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
) -> Result<Option<Vec<PreparedSimpleDeleteRestrictChild>>> {
    if table.temporary {
        return Ok(Some(Vec::new()));
    }

    let mut prepared = Vec::new();
    for child_table in runtime.catalog.tables.values().filter(|child| {
        child
            .foreign_keys
            .iter()
            .any(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
    }) {
        for foreign_key in child_table
            .foreign_keys
            .iter()
            .filter(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
        {
            match foreign_key.on_delete {
                ForeignKeyAction::NoAction | ForeignKeyAction::Restrict => {}
                ForeignKeyAction::Cascade => continue,
                ForeignKeyAction::SetNull => return Ok(None),
            }
            if foreign_key.columns.is_empty() {
                return Ok(None);
            }
            let referenced_columns = if foreign_key.referenced_columns.is_empty() {
                table.primary_key_columns.clone()
            } else {
                foreign_key.referenced_columns.clone()
            };
            if referenced_columns.len() != foreign_key.columns.len() {
                return Ok(None);
            }
            let parent_column_indexes = referenced_columns
                .iter()
                .map(|referenced_column| {
                    table
                        .columns
                        .iter()
                        .position(|column| identifiers_equal(&column.name, referenced_column))
                        .ok_or(())
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| DbError::internal("parent foreign-key column is missing"))?;
            let child_column_indexes = foreign_key
                .columns
                .iter()
                .map(|child_column| {
                    child_table
                        .columns
                        .iter()
                        .position(|column| identifiers_equal(&column.name, child_column))
                        .ok_or(())
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| DbError::internal("child foreign-key column is missing"))?;
            let child_index = runtime
                .catalog
                .indexes
                .values()
                .filter(|index| {
                    identifiers_equal(&index.table_name, &child_table.name)
                        && index.kind == IndexKind::Btree
                        && index.predicate_sql.is_none()
                        && index.columns.len() >= foreign_key.columns.len()
                        && index
                            .columns
                            .iter()
                            .take(foreign_key.columns.len())
                            .zip(&foreign_key.columns)
                            .all(|(index_column, foreign_key_column)| {
                                index_column.expression_sql.is_none()
                                    && index_column.column_name.as_ref().is_some_and(|entry| {
                                        identifiers_equal(entry, foreign_key_column)
                                    })
                            })
                })
                .min_by_key(|index| index.columns.len())
                .map(|index| (index.name.clone(), foreign_key.columns.len()));
            let child_index_name = child_index.as_ref().map(|(name, _)| name.clone());
            let child_index_prefix_len = child_index.as_ref().map(|(_, prefix_len)| *prefix_len);
            prepared.push(PreparedSimpleDeleteRestrictChild {
                child_table_name: child_table.name.clone(),
                child_column_indexes,
                child_index_name,
                child_index_prefix_len,
                parent_column_indexes,
            });
        }
    }
    Ok(Some(prepared))
}

fn prepare_simple_delete_cascade_children(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
) -> Result<Option<Vec<PreparedDeleteCascadeChild>>> {
    if table.temporary {
        return Ok(Some(Vec::new()));
    }

    let children = collect_parent_delete_children(runtime, table)?;
    if children
        .iter()
        .any(|child| matches!(child.foreign_key.on_delete, ForeignKeyAction::SetNull))
    {
        return Ok(None);
    }

    Ok(Some(
        children
            .into_iter()
            .filter(|child| matches!(child.foreign_key.on_delete, ForeignKeyAction::Cascade))
            .collect(),
    ))
}

fn collect_parent_delete_children(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
) -> Result<Vec<PreparedDeleteCascadeChild>> {
    let mut children = Vec::new();
    for child_table in runtime.catalog.tables.values() {
        if !child_table
            .foreign_keys
            .iter()
            .any(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
        {
            continue;
        }
        for foreign_key in child_table
            .foreign_keys
            .iter()
            .filter(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
        {
            let referenced_columns = if foreign_key.referenced_columns.is_empty() {
                table.primary_key_columns.as_slice()
            } else {
                foreign_key.referenced_columns.as_slice()
            };
            let foreign_key_columns_match = referenced_columns.len() == foreign_key.columns.len();
            let parent_column_indexes = referenced_columns
                .iter()
                .map(|referenced_column| {
                    table
                        .columns
                        .iter()
                        .position(|column| identifiers_equal(&column.name, referenced_column))
                        .ok_or_else(|| DbError::internal("parent foreign-key column is missing"))
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let child_column_indexes = foreign_key
                .columns
                .iter()
                .map(|column| {
                    child_table
                        .columns
                        .iter()
                        .position(|entry| identifiers_equal(&entry.name, column))
                        .ok_or_else(|| {
                            DbError::internal(format!(
                                "child foreign-key column {} is missing",
                                column
                            ))
                        })
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let child_index = runtime
                .catalog
                .indexes
                .values()
                .filter(|index| {
                    identifiers_equal(&index.table_name, &child_table.name)
                        && index.kind == IndexKind::Btree
                        && index.predicate_sql.is_none()
                        && !foreign_key.columns.is_empty()
                        && foreign_key_columns_match
                        && foreign_key.columns.len() == child_column_indexes.len()
                        && index.columns.len() >= foreign_key.columns.len()
                        && index
                            .columns
                            .iter()
                            .take(foreign_key.columns.len())
                            .zip(&foreign_key.columns)
                            .all(|(index_column, foreign_key_column)| {
                                index_column.expression_sql.is_none()
                                    && index_column.column_name.as_ref().is_some_and(|entry| {
                                        identifiers_equal(entry, foreign_key_column)
                                    })
                            })
                })
                .min_by_key(|index| index.columns.len())
                .map(|index| (index.name.clone(), foreign_key.columns.len()));
            let child_index_name = child_index.as_ref().map(|(name, _)| name.clone());
            let child_index_prefix_len = child_index.as_ref().map(|(_, prefix_len)| *prefix_len);
            children.push(PreparedDeleteCascadeChild {
                child_table: child_table.clone(),
                foreign_key: foreign_key.clone(),
                parent_column_indexes,
                child_column_indexes,
                child_index_name,
                child_index_prefix_len,
            });
        }
    }
    Ok(children)
}

fn prepare_delete_children_and_indexes(
    runtime: &EngineRuntime,
    root_table: &crate::catalog::TableSchema,
) -> Result<(DeleteChildrenByTable, TableIndexesByTable)> {
    let mut delete_children_by_table = BTreeMap::new();
    let mut table_indexes_by_table = BTreeMap::new();
    let mut queue = VecDeque::from([root_table.name.clone()]);
    let mut visited = HashSet::new();

    while let Some(table_name) = queue.pop_front() {
        if !visited.insert(table_name.clone()) {
            continue;
        }

        let Some(table) = runtime.table_schema(&table_name) else {
            return Err(DbError::internal(format!("table {table_name} is missing")));
        };

        let children = collect_parent_delete_children(runtime, table)?;
        let child_names = children
            .iter()
            .map(|child| child.child_table.name.clone())
            .collect::<Vec<_>>();
        delete_children_by_table.insert(table_name.clone(), children);

        let table_indexes = runtime
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name))
            .cloned()
            .collect::<Vec<_>>();
        table_indexes_by_table.insert(table_name.clone(), table_indexes);

        for child_name in child_names {
            if !visited.contains(&child_name) {
                queue.push_back(child_name);
            }
        }
    }

    Ok((delete_children_by_table, table_indexes_by_table))
}

fn can_apply_terminal_cascade_delete_by_row_id(
    runtime: &EngineRuntime,
    child: &PreparedDeleteCascadeChild,
    child_delete_children: &[PreparedDeleteCascadeChild],
    child_table_indexes: &[IndexSchema],
) -> bool {
    if !child_delete_children.is_empty()
        || runtime.has_table_trigger(&child.child_table.name, TriggerEvent::Delete)
    {
        return false;
    }
    if child.foreign_key.columns.len() != 1
        || child.parent_column_indexes.len() != 1
        || child.child_column_indexes.len() != 1
        || child.child_index_prefix_len != Some(1)
    {
        return false;
    }
    let Some(index_name) = child.child_index_name.as_deref() else {
        return false;
    };
    let Some(index_schema) = runtime.catalog.indexes.get(index_name) else {
        return false;
    };
    if !index_schema.fresh
        || index_schema.kind != IndexKind::Btree
        || index_schema.predicate_sql.is_some()
        || index_schema.columns.len() != 1
        || !index_schema.columns[0]
            .column_name
            .as_ref()
            .is_some_and(|column_name| {
                identifiers_equal(column_name, &child.foreign_key.columns[0])
            })
        || index_schema.columns[0].expression_sql.is_some()
        || !matches!(runtime.index(index_name), Some(RuntimeIndex::Btree { .. }))
    {
        return false;
    }
    child_table_indexes.iter().all(|index| {
        index.fresh
            && index.kind == IndexKind::Btree
            && index.predicate_sql.is_none()
            && index
                .columns
                .iter()
                .all(|column| column.expression_sql.is_none())
            && matches!(runtime.index(&index.name), Some(RuntimeIndex::Btree { .. }))
    })
}

fn can_apply_row_id_parent_cascade_delete(
    runtime: &EngineRuntime,
    child: &PreparedDeleteCascadeChild,
    child_delete_children: &[PreparedDeleteCascadeChild],
    child_table_indexes: &[IndexSchema],
) -> bool {
    if child_delete_children.is_empty()
        || runtime.has_table_trigger(&child.child_table.name, TriggerEvent::Delete)
    {
        return false;
    }
    if child.foreign_key.columns.len() != 1
        || child.parent_column_indexes.len() != 1
        || child.child_column_indexes.len() != 1
        || child.child_index_prefix_len != Some(1)
    {
        return false;
    }
    let Some(index_name) = child.child_index_name.as_deref() else {
        return false;
    };
    let Some(index_schema) = runtime.catalog.indexes.get(index_name) else {
        return false;
    };
    if !index_schema.fresh
        || index_schema.kind != IndexKind::Btree
        || index_schema.predicate_sql.is_some()
        || index_schema.columns.len() != 1
        || !index_schema.columns[0]
            .column_name
            .as_ref()
            .is_some_and(|column_name| {
                identifiers_equal(column_name, &child.foreign_key.columns[0])
            })
        || index_schema.columns[0].expression_sql.is_some()
        || !matches!(runtime.index(index_name), Some(RuntimeIndex::Btree { .. }))
    {
        return false;
    }
    if !child_table_indexes.iter().all(|index| {
        index.fresh
            && index.kind == IndexKind::Btree
            && matches!(runtime.index(&index.name), Some(RuntimeIndex::Btree { .. }))
    }) {
        return false;
    }
    let Some(row_id_alias_index) = row_id_alias_column_index(&child.child_table) else {
        return false;
    };
    child_delete_children.iter().all(|recursive_child| {
        recursive_child.foreign_key.on_delete == ForeignKeyAction::Cascade
            && recursive_child.parent_column_indexes.len() == 1
            && recursive_child.parent_column_indexes[0] == row_id_alias_index
    })
}

fn synthesize_row_id_parent_rows(
    table: &crate::catalog::TableSchema,
    row_ids: &BTreeSet<i64>,
) -> Result<Vec<StoredRow>> {
    let Some(row_id_alias_index) = row_id_alias_column_index(table) else {
        return Err(DbError::internal(format!(
            "table {} has no row-id alias",
            table.name
        )));
    };
    let mut rows = Vec::with_capacity(row_ids.len());
    for row_id in row_ids {
        let mut values = vec![Value::Null; table.columns.len()];
        values[row_id_alias_index] = Value::Int64(*row_id);
        rows.push(StoredRow {
            row_id: *row_id,
            values,
        });
    }
    Ok(rows)
}

fn matching_foreign_key_child_row_ids_for_parent_rows_by_index(
    runtime: &EngineRuntime,
    parent_rows: &[StoredRow],
    child: &PreparedDeleteCascadeChild,
) -> Result<BTreeSet<i64>> {
    let Some(parent_column_index) = child.parent_column_indexes.first().copied() else {
        return Err(DbError::internal("parent foreign-key column is missing"));
    };
    let mut parent_values = Vec::with_capacity(parent_rows.len());
    for row in parent_rows {
        let Some(value) = row.values.get(parent_column_index) else {
            return Err(DbError::internal(format!(
                "parent column index {parent_column_index} is invalid"
            )));
        };
        if !matches!(value, Value::Null) {
            parent_values.push(value.clone());
        }
    }
    if parent_values.is_empty() {
        return Ok(BTreeSet::new());
    }

    let Some(index_name) = child.child_index_name.as_deref() else {
        return Err(DbError::internal("child foreign-key index is missing"));
    };
    let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(index_name) else {
        return Err(DbError::internal(
            "child foreign-key runtime index is missing",
        ));
    };
    let Some(row_source) = runtime.visible_table_row_source(&child.child_table.name) else {
        return Ok(BTreeSet::new());
    };
    let parent_value_refs = parent_values.iter().collect::<Vec<_>>();
    let row_ids = keys.row_ids_for_values(&parent_value_refs)?;
    let mut matching = BTreeSet::new();
    for row_id in row_ids {
        if row_source.row_by_id(row_id)?.is_some() {
            matching.insert(row_id);
        }
    }
    Ok(matching)
}

fn matching_foreign_key_children_for_parent_rows(
    runtime: &EngineRuntime,
    _table: &crate::catalog::TableSchema,
    parent_rows: &[StoredRow],
    child: &PreparedDeleteCascadeChild,
) -> Result<Vec<StoredRow>> {
    let mut parent_keys = Vec::with_capacity(parent_rows.len());
    for row in parent_rows {
        let mut parent_key = Vec::with_capacity(child.parent_column_indexes.len());
        let mut has_null = false;
        for column_index in &child.parent_column_indexes {
            let Some(value) = row.values.get(*column_index) else {
                return Err(DbError::internal(format!(
                    "parent column index {} is invalid",
                    column_index
                )));
            };
            if matches!(value, Value::Null) {
                has_null = true;
                break;
            }
            parent_key.push(value.clone());
        }
        if !has_null {
            parent_keys.push(parent_key);
        }
    }
    if parent_keys.is_empty() {
        return Ok(Vec::new());
    }

    let Some(row_source) = runtime.visible_table_row_source(&child.child_table.name) else {
        return Ok(Vec::new());
    };

    let Some(index_name) = child.child_index_name.as_deref() else {
        return collect_matching_foreign_key_children(
            runtime,
            &row_source,
            &child.child_table,
            &parent_keys,
            &child.child_column_indexes,
        );
    };
    let Some(index_schema) = runtime.catalog.indexes.get(index_name) else {
        return collect_matching_foreign_key_children(
            runtime,
            &row_source,
            &child.child_table,
            &parent_keys,
            &child.child_column_indexes,
        );
    };
    let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(index_name) else {
        return collect_matching_foreign_key_children(
            runtime,
            &row_source,
            &child.child_table,
            &parent_keys,
            &child.child_column_indexes,
        );
    };

    let use_prefix_scan = child
        .child_index_prefix_len
        .is_some_and(|prefix_len| index_schema.columns.len() > prefix_len);
    let mut matching_children = BTreeMap::<i64, StoredRow>::new();
    if use_prefix_scan {
        let parent_key_refs = parent_keys.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let row_ids =
            keys.row_ids_for_encoded_key_prefixes(&parent_key_refs, index_schema.composite_key_v2)?;
        for row_id in row_ids {
            let Some(row) = row_source.row_by_id(row_id)? else {
                continue;
            };
            let stored_row = materialize_foreign_key_child_row(runtime, &child.child_table, row)?;
            for parent_key in &parent_keys {
                if foreign_key_child_matches_parent_key(
                    &stored_row.values,
                    &child.child_column_indexes,
                    parent_key,
                )? {
                    matching_children.insert(stored_row.row_id, stored_row);
                    break;
                }
            }
        }
    } else {
        if child.foreign_key.columns.len() == 1 {
            let parent_values = parent_keys
                .iter()
                .filter_map(|parent_key| parent_key.first())
                .collect::<Vec<_>>();
            let row_ids = keys.row_ids_for_values(&parent_values)?;
            for row_id in row_ids {
                let Some(row) = row_source.row_by_id(row_id)? else {
                    continue;
                };
                let stored_row =
                    materialize_foreign_key_child_row(runtime, &child.child_table, row)?;
                matching_children.insert(stored_row.row_id, stored_row);
            }
        } else {
            for parent_key in &parent_keys {
                let encoded = encode_composite_index_key_for_index(index_schema, parent_key)?;
                keys.row_ids_for_key(&RuntimeBtreeKey::Encoded(RuntimeEncodedKey::from_vec(
                    encoded,
                )))
                .into_iter()
                .try_for_each(|row_id| -> Result<()> {
                    let Some(row) = row_source.row_by_id(row_id)? else {
                        return Ok(());
                    };
                    let stored_row =
                        materialize_foreign_key_child_row(runtime, &child.child_table, row)?;
                    if foreign_key_child_matches_parent_key(
                        &stored_row.values,
                        &child.child_column_indexes,
                        parent_key,
                    )? {
                        matching_children.insert(stored_row.row_id, stored_row);
                    }
                    Ok(())
                })?;
            }
        }
    }
    Ok(matching_children.into_values().collect())
}

fn collect_matching_foreign_key_children(
    runtime: &EngineRuntime,
    row_source: &super::VisibleTableRowSource<'_>,
    child_table: &crate::catalog::TableSchema,
    parent_keys: &[Vec<Value>],
    child_column_indexes: &[usize],
) -> Result<Vec<StoredRow>> {
    let mut parent_key_set = HashSet::with_capacity(parent_keys.len());
    for parent_key in parent_keys {
        parent_key_set.insert(foreign_key_parent_key(parent_key)?);
    }
    if parent_key_set.is_empty() {
        return Ok(Vec::new());
    }

    let mut matching_children = BTreeMap::<i64, StoredRow>::new();
    for row in row_source.rows() {
        let row = row?;
        let stored_row = materialize_foreign_key_child_row(runtime, child_table, row)?;
        let child_key =
            foreign_key_row_key_for_child_columns(&stored_row.values, child_column_indexes)?;
        if let Some(child_key) = child_key
            && parent_key_set.contains(&child_key)
        {
            matching_children.insert(stored_row.row_id, stored_row);
        }
    }
    Ok(matching_children.into_values().collect())
}

fn foreign_key_parent_key(parent_key: &[Value]) -> Result<Vec<u8>> {
    let mut key = Vec::new();
    for value in parent_key {
        let value_key = encode_index_key(value)?;
        let value_key_len = u32::try_from(value_key.len())
            .map_err(|_| DbError::internal("foreign-key index key length exceeds u32"))?;
        key.extend_from_slice(&value_key_len.to_le_bytes());
        key.extend_from_slice(&value_key);
    }
    Ok(key)
}

fn foreign_key_row_key_for_child_columns(
    child_row: &[Value],
    child_column_indexes: &[usize],
) -> Result<Option<Vec<u8>>> {
    if child_column_indexes.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let mut child_key_values = Vec::with_capacity(child_column_indexes.len());
    for child_column_index in child_column_indexes {
        let Some(child_value) = child_row.get(*child_column_index) else {
            return Err(DbError::internal(format!(
                "child foreign-key column index {child_column_index} exceeded row width {}",
                child_row.len()
            )));
        };
        if matches!(child_value, Value::Null) {
            return Ok(None);
        }
        child_key_values.push(child_value.clone());
    }
    if child_key_values.is_empty() {
        return Ok(Some(Vec::new()));
    }
    foreign_key_parent_key(&child_key_values).map(Some)
}

fn prepared_delete_has_referencing_child(
    runtime: &EngineRuntime,
    child: &PreparedSimpleDeleteRestrictChild,
    parent_row: &[Value],
) -> Result<bool> {
    let parent_values = child
        .parent_column_indexes
        .iter()
        .map(|index| {
            parent_row
                .get(*index)
                .ok_or_else(|| DbError::internal(format!("parent column index {index} is invalid")))
        })
        .collect::<Result<Vec<_>>>()?;
    if parent_values
        .iter()
        .any(|value| matches!(value, Value::Null))
    {
        return Ok(false);
    }
    if let Some(index_name) = &child.child_index_name {
        let Some(index_schema) = runtime.catalog.indexes.get(index_name) else {
            return Ok(false);
        };
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(index_name) else {
            return Ok(false);
        };
        let use_prefix_scan = child
            .child_index_prefix_len
            .is_some_and(|prefix_len| index_schema.columns.len() > prefix_len);
        if use_prefix_scan {
            let row_ids = keys.row_ids_for_encoded_key_prefix(
                &parent_values
                    .iter()
                    .map(|value| (*value).clone())
                    .collect::<Vec<_>>(),
                index_schema.composite_key_v2,
            )?;
            return row_ids_have_live_row(runtime, &child.child_table_name, row_ids);
        }
        if parent_values.len() == 1 {
            return row_id_set_has_live_row(
                runtime,
                &child.child_table_name,
                keys.row_ids_for_value_set(parent_values[0])?,
            );
        }
        let parent_values = parent_values
            .iter()
            .map(|value| (*value).clone())
            .collect::<Vec<_>>();
        let encoded = encode_composite_index_key_for_index(index_schema, &parent_values)?;
        let row_ids = keys.row_ids_for_key(&RuntimeBtreeKey::Encoded(RuntimeEncodedKey::from_vec(
            encoded,
        )));
        return row_ids_have_live_row(runtime, &child.child_table_name, row_ids);
    }
    let Some(row_source) = runtime.visible_table_row_source(&child.child_table_name) else {
        return Ok(false);
    };
    for row in row_source.rows() {
        let row = row?;
        let matches = child.child_column_indexes.iter().zip(&parent_values).all(
            |(child_index, parent_value)| {
                row.values().get(*child_index).is_some_and(|child_value| {
                    compare_values(child_value, parent_value)
                        .is_ok_and(|ordering| ordering == std::cmp::Ordering::Equal)
                })
            },
        );
        if matches {
            return Ok(true);
        }
    }
    Ok(false)
}

fn apply_runtime_index_update_for_row_change(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
    row_id: i64,
    old_row_values: &[Value],
    new_row_values: &[Value],
    pre_parsed_predicate: Option<&Expr>,
) -> Result<bool> {
    let kind = index.kind;
    let _table_name = table.name.clone();
    let _index_name = index.name.clone();
    match kind {
        IndexKind::Btree => {
            let old_key = super::compute_index_key_with_predicate(
                runtime,
                index,
                table,
                old_row_values,
                pre_parsed_predicate,
            )?;
            let new_key = super::compute_index_key_with_predicate(
                runtime,
                index,
                table,
                new_row_values,
                pre_parsed_predicate,
            )?;
            if old_key == new_key {
                if old_key.is_some()
                    && let Some(RuntimeIndex::Btree { covering, .. }) =
                        runtime.index_mut(&index.name)
                {
                    let covering_values =
                        covering_payload_values_for_row(index, table, new_row_values);
                    if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
                        covering.insert_row_values(row_id, values);
                    }
                }
                return Ok(true);
            }
            if runtime.has_native_index_root(&index.name) {
                if let Some(old_key) = old_key.as_ref() {
                    runtime.record_native_index_delta(&index.name, old_key, row_id, false)?;
                }
                if let Some(new_key) = new_key.as_ref() {
                    runtime.record_native_index_delta(&index.name, new_key, row_id, true)?;
                }
                if runtime.index(&index.name).is_none() {
                    return Ok(true);
                }
            }
            let Some(RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            let new_key_present = new_key.is_some();
            match (old_key.as_ref(), new_key) {
                (Some(old_key), Some(new_key)) => {
                    if !keys.move_row_id(old_key, new_key.clone(), row_id)? {
                        keys.remove_row_id(old_key, row_id)?;
                        keys.insert_row_id(new_key, row_id)?;
                    }
                }
                (Some(old_key), None) => {
                    keys.remove_row_id(old_key, row_id)?;
                }
                (None, Some(new_key)) => {
                    keys.insert_row_id(new_key, row_id)?;
                }
                (None, None) => {}
            }
            if new_key_present {
                let covering_values = covering_payload_values_for_row(index, table, new_row_values);
                if let (Some(covering), Some(values)) = (covering.as_mut(), covering_values) {
                    covering.insert_row_values(row_id, values);
                }
            } else if let Some(covering) = covering.as_mut() {
                covering.remove_row_id(row_id);
            }
            Ok(true)
        }
        IndexKind::Trigram => {
            let old_text = trigram_index_text_for_row(runtime, index, table, old_row_values)?;
            let new_text = trigram_index_text_for_row(runtime, index, table, new_row_values)?;
            let Some(RuntimeIndex::Trigram { index: trigram }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            let row_id = u64::try_from(row_id)
                .map_err(|_| DbError::internal(format!("row_id {row_id} is invalid")))?;
            match (old_text, new_text) {
                (Some(old_text), Some(new_text)) => {
                    if old_text != new_text {
                        trigram.queue_replace(row_id, &old_text, &new_text);
                    }
                }
                (Some(old_text), None) => trigram.queue_delete(row_id, &old_text),
                (None, Some(new_text)) => trigram.queue_insert(row_id, &new_text),
                (None, None) => {}
            }
            Ok(true)
        }
        IndexKind::Spatial => {
            let old_value = spatial_index_value_for_row(runtime, index, table, old_row_values)?;
            let new_value = spatial_index_value_for_row(runtime, index, table, new_row_values)?;
            let Some(RuntimeIndex::Spatial { index: spatial }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            if old_value.is_some() {
                spatial.remove(row_id);
            }
            if let Some(value) = new_value {
                spatial
                    .insert(row_id, value)
                    .map_err(|error| DbError::constraint(error.to_string()))?;
            }
            Ok(true)
        }
        IndexKind::FullText => {
            let old_fields = full_text_fields_for_row(runtime, index, table, old_row_values)?;
            let new_fields = full_text_fields_for_row(runtime, index, table, new_row_values)?;
            let Some(RuntimeIndex::FullText { index: fulltext }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            let row_id = u64::try_from(row_id)
                .map_err(|_| DbError::internal(format!("row_id {row_id} is invalid")))?;
            if old_fields != new_fields {
                let refs = new_fields.iter().map(Option::as_deref).collect::<Vec<_>>();
                fulltext.replace_document(row_id, &refs);
            }
            Ok(true)
        }
    }
}

fn apply_runtime_index_delete_for_rows(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
    rows: &[StoredRow],
) -> Result<bool> {
    // Parse a partial-index predicate once per index instead of once per
    // deleted row; per-row parsing dominated bulk DELETE on tables with a
    // partial secondary index.
    let predicate = super::prepare_index_predicate_expr(index)?;
    apply_runtime_index_delete_for_rows_with_predicate(
        runtime,
        table,
        index,
        rows,
        predicate.as_ref(),
        None,
    )
}

struct RawBtreeDeletePlan<'a> {
    index: &'a IndexSchema,
    evaluator: Option<super::PreparedIndexKeyEval<'a>>,
    key_span_indices: Vec<usize>,
}

fn incremental_delete_indexes_by_row_id(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    table_indexes: &[crate::catalog::IndexSchema],
    row_ids: &BTreeSet<i64>,
    row_source: &TableRowSource,
) -> Result<Vec<String>> {
    // Simple plain-column B-tree indexes can be maintained directly from the
    // stored row bytes. Partial-index predicates that compile to simple literal
    // comparisons are evaluated from the same extracted field spans. Keep the
    // value-decoded path for expression predicates, expression keys, and row
    // sources that cannot expose raw row bytes.
    let raw_path_capable = matches!(row_source, TableRowSource::Paged(_))
        && generated_columns_are_stored(table)
        && !table_indexes.iter().any(|index| {
            index.fresh && matches!(index.kind, IndexKind::Trigram | IndexKind::Spatial)
        });
    let mut candidates = Vec::new();
    if raw_path_capable {
        for index in table_indexes {
            if !index.fresh
                || index.kind != IndexKind::Btree
                || !runtime.has_native_index_root(&index.name)
            {
                continue;
            }
            if index.predicate_sql.is_none() {
                let Some(positions) = super::plain_index_column_positions(index, table) else {
                    continue;
                };
                if positions.len() > 1 && !index.composite_key_v2 {
                    continue;
                }
                let mut needed = positions.clone();
                needed.sort_unstable();
                needed.dedup();
                candidates.push((index, None, needed, positions));
            } else {
                let Some(evaluator) = super::PreparedIndexKeyEval::new(index, table)? else {
                    continue;
                };
                if !evaluator.raw_predicate_supported() {
                    continue;
                }
                let Some(positions) = evaluator.plain_positions() else {
                    continue;
                };
                if positions.len() > 1 && !index.composite_key_v2 {
                    continue;
                }
                let needed = evaluator.needed_columns().to_vec();
                let positions = positions.to_vec();
                candidates.push((index, Some(evaluator), needed, positions));
            }
        }
    }
    let needed_positions: Vec<usize> = if candidates.is_empty() {
        Vec::new()
    } else {
        let mut needed = BTreeSet::new();
        for (_, _, candidate_needed, _) in &candidates {
            needed.extend(candidate_needed.iter().copied());
        }
        needed.into_iter().collect()
    };
    let raw_plans: Vec<RawBtreeDeletePlan<'_>> = candidates
        .into_iter()
        .filter_map(|(index, evaluator, _, positions)| {
            let key_span_indices = positions
                .iter()
                .map(|position| needed_positions.binary_search(position).ok())
                .collect::<Option<Vec<_>>>()?;
            Some(RawBtreeDeletePlan {
                index,
                evaluator,
                key_span_indices,
            })
        })
        .collect();
    let raw_names: BTreeSet<&str> = raw_plans
        .iter()
        .map(|plan| plan.index.name.as_str())
        .collect();
    let value_needed_indexes: Vec<&IndexSchema> = table_indexes
        .iter()
        .filter(|index| {
            index.fresh
                && match index.kind {
                    IndexKind::Btree => {
                        runtime.has_native_index_root(&index.name)
                            && !raw_names.contains(index.name.as_str())
                    }
                    IndexKind::Trigram | IndexKind::Spatial => true,
                    IndexKind::FullText => false,
                }
        })
        .collect();
    let cached_rows = if value_needed_indexes.is_empty() {
        Vec::new()
    } else if let Some(projection) =
        delete_index_key_projection_columns(table, value_needed_indexes.iter().copied())?
    {
        materialize_rows_for_delete_projected(row_ids, row_source, &projection)?
    } else {
        materialize_rows_for_delete(row_ids, row_source)?
    };

    if !raw_plans.is_empty() {
        apply_raw_btree_delete_plans(
            runtime,
            table,
            row_ids,
            row_source,
            &raw_plans,
            &needed_positions,
        )?;
    }
    let mut stale_indexes = Vec::new();
    for index in table_indexes {
        if !index.fresh {
            stale_indexes.push(index.name.clone());
            continue;
        }
        let native = index.kind == IndexKind::Btree && runtime.has_native_index_root(&index.name);
        let predicate = if native && !raw_names.contains(index.name.as_str()) {
            super::prepare_index_predicate_expr(index)?
        } else {
            None
        };
        let applied = match index.kind {
            IndexKind::Btree => {
                if native && !raw_names.contains(index.name.as_str()) {
                    for row in &cached_rows {
                        if let Some(key) = compute_index_key_with_predicate(
                            runtime,
                            index,
                            table,
                            &row.values,
                            predicate.as_ref(),
                        )? {
                            runtime.record_native_index_delta_owned(
                                &index.name,
                                key,
                                row.row_id,
                                false,
                            )?;
                        }
                    }
                }
                if let Some(RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(&index.name)
                {
                    keys.mark_row_ids_deleted(row_ids.iter().copied());
                    if let Some(covering) = covering.as_mut() {
                        for row_id in row_ids {
                            covering.remove_row_id(*row_id);
                        }
                    }
                    true
                } else {
                    native
                }
            }
            IndexKind::FullText => {
                let row_ids = row_ids
                    .iter()
                    .map(|row_id| {
                        u64::try_from(*row_id)
                            .map_err(|_| DbError::internal(format!("row_id {row_id} is invalid")))
                    })
                    .collect::<Result<Vec<_>>>()?;
                if let Some(RuntimeIndex::FullText { index: fulltext }) =
                    runtime.index_mut(&index.name)
                {
                    fulltext.delete_documents(row_ids);
                    true
                } else {
                    false
                }
            }
            IndexKind::Trigram => {
                apply_trigram_delete_by_row_id(runtime, table, index, row_ids, row_source)?
            }
            IndexKind::Spatial => {
                let rows = if cached_rows.is_empty() {
                    materialize_rows_for_delete(row_ids, row_source)?
                } else {
                    cached_rows.clone()
                };
                apply_runtime_index_delete_for_rows(runtime, table, index, &rows)?
            }
        };
        if !applied {
            stale_indexes.push(index.name.clone());
        }
    }
    Ok(stale_indexes)
}

fn apply_raw_btree_delete_plans(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    row_ids: &BTreeSet<i64>,
    row_source: &TableRowSource,
    plans: &[RawBtreeDeletePlan<'_>],
    needed_positions: &[usize],
) -> Result<()> {
    let mut spans = SmallVec::<[RowFieldSpan; 8]>::new();
    let mut field_scratch = Vec::with_capacity(64);
    let mut encoded_key = Vec::with_capacity(48);
    for &row_id in row_ids {
        let Some(row_bytes) = row_source.raw_row_bytes_by_id(row_id)? else {
            let row = row_source
                .row_by_id(row_id)?
                .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during DELETE")))?;
            for plan in plans {
                if let Some(evaluator) = plan.evaluator.as_ref() {
                    if evaluator.row_satisfies(runtime, row.values())?
                        && let Some(key) = evaluator.key(runtime, row.values())?
                    {
                        runtime.record_native_index_delta_owned(
                            &plan.index.name,
                            key,
                            row_id,
                            false,
                        )?;
                    }
                } else if let Some(key) = compute_index_key_with_predicate(
                    runtime,
                    plan.index,
                    table,
                    row.values(),
                    None,
                )? {
                    runtime.record_native_index_delta_owned(
                        &plan.index.name,
                        key,
                        row_id,
                        false,
                    )?;
                }
            }
            continue;
        };
        Row::row_field_spans(row_bytes, needed_positions, &mut spans)?;
        for plan in plans {
            let predicate = match plan.evaluator.as_ref() {
                Some(evaluator) => {
                    evaluator.row_satisfies_raw_spans(row_bytes, &spans, needed_positions)?
                }
                None => Some(true),
            };
            match predicate {
                Some(false) => continue,
                Some(true) => {}
                None => {
                    let Some(evaluator) = plan.evaluator.as_ref() else {
                        continue;
                    };
                    let row = row_source.row_by_id(row_id)?.ok_or_else(|| {
                        DbError::internal(format!("row {row_id} vanished during DELETE"))
                    })?;
                    if evaluator.row_satisfies(runtime, row.values())?
                        && let Some(key) = evaluator.key(runtime, row.values())?
                    {
                        runtime.record_native_index_delta_owned(
                            &plan.index.name,
                            key,
                            row_id,
                            false,
                        )?;
                    }
                    continue;
                }
            }
            encoded_key.clear();
            let outcome = Row::encode_index_key_from_spans(
                row_bytes,
                &spans,
                &plan.key_span_indices,
                plan.index.unique,
                plan.index.composite_key_v2,
                &mut field_scratch,
                &mut encoded_key,
            )?;
            match outcome {
                RowIndexKeyOutcome::Encoded => {
                    let key = RuntimeEncodedKey::from_slice(&encoded_key);
                    runtime.record_native_index_delta_owned(
                        &plan.index.name,
                        RuntimeBtreeKey::Encoded(key),
                        row_id,
                        false,
                    )?;
                }
                RowIndexKeyOutcome::Skipped => {}
                RowIndexKeyOutcome::Fallback => {
                    let row = row_source.row_by_id(row_id)?.ok_or_else(|| {
                        DbError::internal(format!("row {row_id} vanished during DELETE"))
                    })?;
                    let key = if let Some(evaluator) = plan.evaluator.as_ref() {
                        evaluator.key(runtime, row.values())?
                    } else {
                        compute_index_key_with_predicate(
                            runtime,
                            plan.index,
                            table,
                            row.values(),
                            None,
                        )?
                    };
                    if let Some(key) = key {
                        runtime.record_native_index_delta_owned(
                            &plan.index.name,
                            key,
                            row_id,
                            false,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn apply_trigram_delete_by_row_id(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
    row_ids: &BTreeSet<i64>,
    row_source: &TableRowSource,
) -> Result<bool> {
    let Some(position) = plain_single_text_index_column_position(index, table) else {
        let rows = materialize_rows_for_delete(row_ids, row_source)?;
        return apply_runtime_index_delete_for_rows(runtime, table, index, &rows);
    };
    let mut deletions = Vec::new();
    for row_id in row_ids {
        let row = row_source
            .row_by_id(*row_id)?
            .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during DELETE")))?;
        let Some(Value::Text(text)) = row.values().get(position) else {
            continue;
        };
        let row_id = u64::try_from(*row_id)
            .map_err(|_| DbError::internal(format!("row_id {row_id} is invalid")))?;
        deletions.push((row_id, text.clone()));
    }
    let Some(RuntimeIndex::Trigram { index: trigram }) = runtime.index_mut(&index.name) else {
        return Ok(false);
    };
    trigram.queue_delete_documents(deletions);
    Ok(true)
}

/// Resolves the union of columns needed by plain B-tree indexes (key columns
/// and partial-index predicate columns) for one delete batch. Returns `None`
/// when any participating index needs the full row (expression key, INCLUDE
/// columns, generated columns, trigram/spatial, or an unresolvable predicate).
fn delete_index_key_projection_columns<'a, I>(
    table: &crate::catalog::TableSchema,
    table_indexes: I,
) -> Result<Option<Vec<usize>>>
where
    I: IntoIterator<Item = &'a IndexSchema>,
{
    if !generated_columns_are_stored(table) {
        return Ok(None);
    }
    let mut needed = std::collections::BTreeSet::new();
    for index in table_indexes {
        if !index.fresh {
            continue;
        }
        if !matches!(index.kind, IndexKind::Btree) {
            if matches!(index.kind, IndexKind::Trigram | IndexKind::Spatial) {
                return Ok(None);
            }
            continue;
        }
        let Some(positions) = super::plain_index_column_positions(index, table) else {
            return Ok(None);
        };
        needed.extend(positions);
        if let Some(predicate_sql) = &index.predicate_sql {
            let expression = crate::sql::parser::parse_expression_sql(predicate_sql)?;
            let mut names = Vec::new();
            if !super::collect_expr_column_names(&expression, &mut names) {
                return Ok(None);
            }
            for name in names {
                let Some(position) = super::column_position(table, &name) else {
                    return Ok(None);
                };
                needed.insert(position);
            }
        }
    }
    Ok(Some(needed.into_iter().collect()))
}

fn contiguous_row_id_range(row_ids: &[i64]) -> Option<(i64, i64)> {
    let (&first, rest) = row_ids.split_first()?;
    if rest.is_empty() {
        return None;
    }
    let mut previous = first;
    for &row_id in rest {
        if previous.checked_add(1) != Some(row_id) {
            return None;
        }
        previous = row_id;
    }
    Some((first, previous))
}

fn materialize_rows_for_delete_projected(
    row_ids: &BTreeSet<i64>,
    row_source: &TableRowSource,
    projection: &[usize],
) -> Result<Vec<StoredRow>> {
    let mut rows = Vec::with_capacity(row_ids.len());
    for row_id in row_ids {
        let values = row_source
            .projected_row_values_by_id(*row_id, projection)?
            .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during DELETE")))?;
        rows.push(StoredRow {
            row_id: *row_id,
            values,
        });
    }
    Ok(rows)
}

fn materialize_rows_for_delete(
    row_ids: &BTreeSet<i64>,
    row_source: &TableRowSource,
) -> Result<Vec<StoredRow>> {
    let mut rows = Vec::with_capacity(row_ids.len());
    for row_id in row_ids {
        let row = row_source
            .row_by_id(*row_id)?
            .ok_or_else(|| DbError::internal(format!("row {row_id} vanished during DELETE")))?;
        rows.push(StoredRow {
            row_id: *row_id,
            values: row.values().to_vec(),
        });
    }
    Ok(rows)
}

fn apply_runtime_index_delete_for_rows_with_predicate(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
    rows: &[StoredRow],
    pre_parsed_predicate: Option<&Expr>,
    shared_predicate: Option<&Expr>,
) -> Result<bool> {
    match index.kind {
        IndexKind::FullText => {
            let row_ids = rows
                .iter()
                .map(|row| {
                    u64::try_from(row.row_id)
                        .map_err(|_| DbError::internal(format!("row_id {} is invalid", row.row_id)))
                })
                .collect::<Result<Vec<_>>>()?;
            let Some(RuntimeIndex::FullText { index: fulltext }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            fulltext.delete_documents(row_ids);
            Ok(true)
        }
        IndexKind::Trigram => {
            let predicate_expr = pre_parsed_predicate.or(shared_predicate);
            let mut deletions = Vec::new();
            for row in rows {
                if let Some(text) = trigram_index_text_for_row_with_expr(
                    runtime,
                    index,
                    table,
                    &row.values,
                    predicate_expr,
                )? {
                    let row_id = u64::try_from(row.row_id).map_err(|_| {
                        DbError::internal(format!("row_id {} is invalid", row.row_id))
                    })?;
                    deletions.push((row_id, text));
                }
            }
            let Some(RuntimeIndex::Trigram { index: trigram }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            trigram.queue_delete_documents(deletions);
            Ok(true)
        }
        IndexKind::Btree => {
            if runtime.has_native_index_root(&index.name) {
                let predicate_expr = pre_parsed_predicate.or(shared_predicate);
                for row in rows {
                    if let Some(key) = super::compute_index_key_with_predicate(
                        runtime,
                        index,
                        table,
                        &row.values,
                        predicate_expr,
                    )? {
                        runtime.record_native_index_delta_owned(
                            &index.name,
                            key,
                            row.row_id,
                            false,
                        )?;
                    }
                }
                if runtime.index(&index.name).is_none() {
                    return Ok(true);
                }
            }
            if index.predicate_sql.is_none() && !index.unique {
                let Some(RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(&index.name)
                else {
                    return Ok(false);
                };
                keys.mark_row_ids_deleted(rows.iter().map(|row| row.row_id));
                if let Some(covering) = covering.as_mut() {
                    for row in rows {
                        covering.remove_row_id(row.row_id);
                    }
                }
                return Ok(true);
            }
            let predicate_expr = pre_parsed_predicate.or(shared_predicate);
            let prepared_keys = rows
                .iter()
                .map(|row| {
                    let key = super::compute_index_key_with_predicate(
                        runtime,
                        index,
                        table,
                        &row.values,
                        predicate_expr,
                    )?;
                    Ok((row.row_id, key))
                })
                .collect::<Result<Vec<_>>>()?;
            let Some(RuntimeIndex::Btree { keys, covering }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            for (row_id, key) in prepared_keys {
                if let Some(key) = key {
                    keys.remove_row_id(&key, row_id)?;
                }
                if let Some(covering) = covering.as_mut() {
                    covering.remove_row_id(row_id);
                }
            }
            Ok(true)
        }
        IndexKind::Spatial => {
            let Some(RuntimeIndex::Spatial { index: spatial }) = runtime.index_mut(&index.name)
            else {
                return Ok(false);
            };
            for row in rows {
                spatial.remove(row.row_id);
            }
            Ok(true)
        }
    }
}

/// Apply per-row incremental index updates for a delete. Returns the names of
/// indexes that could not be updated incrementally (and therefore need to be
/// rebuilt on next access) as a deduplicated, catalog-stable-order list.
///
/// Indexes that successfully update incrementally stay in place — discarding
/// them and rebuilding from scratch (the previous behavior) would force an
/// expensive `rebuild_stale_indexes` pass at commit for indexes that are still
/// correct, especially the fulltext and trigram search indexes whose
/// incremental update is O(terms in document).
fn incremental_delete_indexes(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    table_indexes: &[crate::catalog::IndexSchema],
    rows: &[StoredRow],
) -> Result<Vec<String>> {
    incremental_delete_indexes_with_predicate(runtime, table, table_indexes, rows, None)
}

/// Same as [`incremental_delete_indexes`], but optionally accepts a pre-parsed
/// predicate expression shared across all rows in the batch. The expression is
/// parsed once instead of per-row.
fn incremental_delete_indexes_with_predicate(
    runtime: &mut EngineRuntime,
    table: &crate::catalog::TableSchema,
    table_indexes: &[crate::catalog::IndexSchema],
    rows: &[StoredRow],
    shared_predicate_expr: Option<&Expr>,
) -> Result<Vec<String>> {
    let mut stale_indexes: Vec<String> = Vec::new();
    for index in table_indexes {
        if !index.fresh {
            stale_indexes.push(index.name.clone());
            continue;
        }
        // Pre-parse this index's predicate once instead of re-parsing it for
        // every row. `row_satisfies_index_predicate` re-parses via
        // `parse_expression_sql` on every call, which dominated wall time for
        // bulk DML on tables with partial indexes.
        let per_index_predicate = if shared_predicate_expr.is_some() {
            None
        } else {
            super::prepare_index_predicate_expr(index)?
        };
        let predicate_expr = per_index_predicate.as_ref().or(shared_predicate_expr);
        if !apply_runtime_index_delete_for_rows_with_predicate(
            runtime,
            table,
            index,
            rows,
            predicate_expr,
            shared_predicate_expr,
        )? {
            stale_indexes.push(index.name.clone());
        }
    }
    Ok(stale_indexes)
}

fn full_text_fields_for_row(
    runtime: &EngineRuntime,
    index: &crate::catalog::IndexSchema,
    table: &crate::catalog::TableSchema,
    row_values: &[Value],
) -> Result<Vec<Option<String>>> {
    if !row_satisfies_index_predicate(runtime, index, table, row_values)? {
        return Ok(Vec::new());
    }
    compute_index_values(runtime, index, table, row_values)?
        .into_iter()
        .map(|value| match value {
            Value::Text(text) => Ok(Some(text)),
            Value::Null => Ok(None),
            other => Err(DbError::constraint(format!(
                "fulltext index requires TEXT columns, got {other:?}"
            ))),
        })
        .collect()
}

fn trigram_index_text_for_row(
    runtime: &EngineRuntime,
    index: &crate::catalog::IndexSchema,
    table: &crate::catalog::TableSchema,
    row_values: &[Value],
) -> Result<Option<String>> {
    trigram_index_text_for_row_with_expr(runtime, index, table, row_values, None)
}

fn trigram_index_text_for_row_with_expr(
    runtime: &EngineRuntime,
    index: &crate::catalog::IndexSchema,
    table: &crate::catalog::TableSchema,
    row_values: &[Value],
    pre_parsed_predicate: Option<&Expr>,
) -> Result<Option<String>> {
    if !row_satisfies_index_predicate_with_expr(
        runtime,
        index,
        table,
        row_values,
        pre_parsed_predicate,
    )? {
        return Ok(None);
    }
    let Some(value) = compute_index_values(runtime, index, table, row_values)?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    match value {
        Value::Text(text) => Ok(Some(text)),
        Value::Null => Ok(None),
        _ => Err(DbError::constraint(
            "trigram index requires a single text expression",
        )),
    }
}

fn row_matches_filter(
    runtime: &EngineRuntime,
    table_ref: &str,
    table: &crate::catalog::TableSchema,
    row: &StoredRow,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<bool> {
    let Some(filter) = filter else {
        return Ok(true);
    };
    let eval_values = materialize_row_for_generated(runtime, table, &row.values)?;
    let dataset = table_row_dataset(table, eval_values.as_ref(), table_ref);
    Ok(matches!(
        runtime.eval_expr(
            filter,
            &dataset,
            eval_values.as_ref(),
            params,
            &std::collections::BTreeMap::new(),
            None,
        )?,
        Value::Bool(true)
    ))
}

fn view_match_count(
    runtime: &EngineRuntime,
    view_name: &str,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<usize> {
    let dataset = runtime.evaluate_from_item(
        &crate::sql::ast::FromItem::Table {
            name: view_name.to_string(),
            alias: None,
        },
        params,
        &std::collections::BTreeMap::new(),
    )?;
    if let Some(filter) = filter {
        let bindings = dataset.columns.clone();
        Ok(dataset
            .rows
            .iter()
            .filter(|row| {
                runtime
                    .eval_expr(
                        filter,
                        &Dataset::with_rows(bindings.clone(), vec![row.to_vec()]),
                        row,
                        params,
                        &std::collections::BTreeMap::new(),
                        None,
                    )
                    .is_ok_and(|value| matches!(value, Value::Bool(true)))
            })
            .count())
    } else {
        Ok(dataset.rows.len())
    }
}

fn matching_foreign_key_children(
    runtime: &EngineRuntime,
    parent_table: &crate::catalog::TableSchema,
    parent_row: &[Value],
    child_table: &crate::catalog::TableSchema,
    foreign_key: &crate::catalog::ForeignKeyConstraint,
) -> Result<Vec<StoredRow>> {
    let referenced_columns = if foreign_key.referenced_columns.is_empty() {
        parent_table.primary_key_columns.clone()
    } else {
        foreign_key.referenced_columns.clone()
    };
    let parent_key = parent_key_values(parent_table, parent_row, &referenced_columns)?;
    let child_column_indexes = foreign_key
        .columns
        .iter()
        .map(|child_column| {
            child_table
                .columns
                .iter()
                .position(|column| column.name == *child_column)
                .ok_or_else(|| {
                    DbError::internal(format!("unknown child foreign-key column {child_column}"))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(row_source) = runtime.visible_table_row_source(&child_table.name) else {
        return Ok(Vec::new());
    };
    if let Some(indexed_row_ids) =
        fk_matching_row_ids_via_index(runtime, child_table, foreign_key, &parent_key)?
    {
        let mut matches = Vec::with_capacity(indexed_row_ids.len());
        for row_id in indexed_row_ids {
            let Some(row) = row_source.row_by_id(row_id)? else {
                continue;
            };
            let row = materialize_foreign_key_child_row(runtime, child_table, row)?;
            let is_match = foreign_key_child_matches_parent_key(
                &row.values,
                &child_column_indexes,
                &parent_key,
            )?;
            if is_match {
                matches.push(row);
            }
        }
        return Ok(matches);
    }
    let mut matches = Vec::new();
    for row in row_source.rows() {
        let row = materialize_foreign_key_child_row(runtime, child_table, row?)?;
        if foreign_key_child_matches_parent_key(&row.values, &child_column_indexes, &parent_key)? {
            matches.push(row);
        }
    }
    Ok(matches)
}

fn materialize_foreign_key_child_row(
    runtime: &EngineRuntime,
    child_table: &crate::catalog::TableSchema,
    row: TableRowRef<'_>,
) -> Result<StoredRow> {
    let mut values = row.values().to_vec();
    if !generated_columns_are_stored(child_table) {
        runtime.apply_virtual_generated_columns(child_table, &mut values)?;
    }
    Ok(StoredRow {
        row_id: row.row_id(),
        values,
    })
}

fn foreign_key_child_matches_parent_key(
    child_values: &[Value],
    child_column_indexes: &[usize],
    parent_key: &[Value],
) -> Result<bool> {
    for (child_index, parent_value) in child_column_indexes.iter().zip(parent_key) {
        let Some(child_value) = child_values.get(*child_index) else {
            return Err(DbError::internal(format!(
                "child foreign-key column index {} exceeded row width {}",
                child_index,
                child_values.len()
            )));
        };
        if compare_values(child_value, parent_value)? != std::cmp::Ordering::Equal {
            return Ok(false);
        }
    }
    Ok(true)
}

fn collect_direct_referencing_tables(runtime: &EngineRuntime, table_name: &str) -> Vec<String> {
    let mut child_tables: Vec<String> = Vec::new();
    for child in runtime.catalog.tables.values() {
        if !child
            .foreign_keys
            .iter()
            .any(|foreign_key| identifiers_equal(&foreign_key.referenced_table, table_name))
        {
            continue;
        }
        if child_tables
            .iter()
            .any(|name| identifiers_equal(name, &child.name))
        {
            continue;
        }
        child_tables.push(child.name.clone());
    }
    child_tables
}

fn collect_updated_foreign_key_parent_tables(
    table: &crate::catalog::TableSchema,
    assignment_columns: &[usize],
) -> Vec<String> {
    let mut parent_tables: Vec<String> = Vec::new();
    for foreign_key in &table.foreign_keys {
        let updates_foreign_key = foreign_key.columns.iter().any(|column_name| {
            let Some(column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, column_name))
            else {
                return true;
            };
            assignment_columns.contains(&column_index)
        });
        if !updates_foreign_key {
            continue;
        }
        if parent_tables
            .iter()
            .any(|name| identifiers_equal(name, &foreign_key.referenced_table))
        {
            continue;
        }
        parent_tables.push(foreign_key.referenced_table.clone());
    }
    parent_tables
}

fn collect_delete_dependency_tables(runtime: &EngineRuntime, table_name: &str) -> Vec<String> {
    let mut dependencies: Vec<String> = Vec::new();
    let mut visited: Vec<String> = Vec::new();
    let mut queue = VecDeque::from([table_name.to_string()]);
    while let Some(parent_table_name) = queue.pop_front() {
        if visited
            .iter()
            .any(|name| identifiers_equal(name, &parent_table_name))
        {
            continue;
        }
        visited.push(parent_table_name.clone());
        for child in runtime.catalog.tables.values() {
            let mut depends_on_parent = false;
            let mut cascades_delete = false;
            for foreign_key in &child.foreign_keys {
                if !identifiers_equal(&foreign_key.referenced_table, &parent_table_name) {
                    continue;
                }
                depends_on_parent = true;
                if foreign_key.on_delete == ForeignKeyAction::Cascade {
                    cascades_delete = true;
                }
            }
            if !depends_on_parent {
                continue;
            }
            if !dependencies
                .iter()
                .any(|name| identifiers_equal(name, &child.name))
            {
                dependencies.push(child.name.clone());
            }
            if cascades_delete
                && !visited
                    .iter()
                    .any(|name| identifiers_equal(name, &child.name))
                && !queue
                    .iter()
                    .any(|name| identifiers_equal(name, &child.name))
            {
                queue.push_back(child.name.clone());
            }
        }
    }
    dependencies
}

fn fk_matching_row_ids_via_index(
    runtime: &EngineRuntime,
    child_table: &crate::catalog::TableSchema,
    foreign_key: &crate::catalog::ForeignKeyConstraint,
    parent_key: &[Value],
) -> Result<Option<Vec<i64>>> {
    if foreign_key.columns.len() != parent_key.len() || foreign_key.columns.is_empty() {
        return Ok(None);
    }
    let Some(index) =
        runtime.catalog.indexes.values().find(|index| {
            identifiers_equal(&index.table_name, &child_table.name)
                && index.fresh
                && index.kind == IndexKind::Btree
                && index.predicate_sql.is_none()
                && index.columns.len() == foreign_key.columns.len()
                && index.columns.iter().zip(&foreign_key.columns).all(
                    |(index_column, child_column)| {
                        index_column.expression_sql.is_none()
                            && index_column
                                .column_name
                                .as_ref()
                                .is_some_and(|entry| identifiers_equal(entry, child_column))
                    },
                )
        })
    else {
        return Ok(None);
    };
    let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index(&index.name) else {
        return Ok(None);
    };
    if foreign_key.columns.len() == 1 {
        return keys.row_ids_for_value(&parent_key[0]).map(Some);
    }
    let encoded = encode_composite_index_key_for_index(index, parent_key)?;
    let key = RuntimeBtreeKey::Encoded(RuntimeEncodedKey::from_vec(encoded));
    Ok(Some(keys.row_ids_for_key(&key)))
}

fn parent_key_values(
    table: &crate::catalog::TableSchema,
    row: &[Value],
    referenced_columns: &[String],
) -> Result<Vec<Value>> {
    let columns = if referenced_columns.is_empty() {
        &table.primary_key_columns
    } else {
        referenced_columns
    };
    columns
        .iter()
        .map(|column_name| {
            let index = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, column_name))
                .ok_or_else(|| {
                    DbError::internal(format!("unknown parent column {}", column_name))
                })?;
            row.get(index)
                .cloned()
                .ok_or_else(|| DbError::internal("row is shorter than its schema"))
        })
        .collect()
}

fn values_equal(left: &[Value], right: &[Value]) -> Result<bool> {
    if left.len() != right.len() {
        return Ok(false);
    }
    for (left, right) in left.iter().zip(right) {
        if compare_values(left, right)? != std::cmp::Ordering::Equal {
            return Ok(false);
        }
    }
    Ok(true)
}

fn unique_indexes_for_table<'a>(
    runtime: &'a EngineRuntime,
    table: &crate::catalog::TableSchema,
) -> Vec<&'a crate::catalog::IndexSchema> {
    if table.temporary {
        return runtime
            .temp_indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table.name) && index.unique)
            .collect();
    }
    runtime
        .catalog
        .indexes
        .values()
        .filter(|index| identifiers_equal(&index.table_name, &table.name) && index.unique)
        .collect()
}

fn index_might_change_for_assignments(
    table: &crate::catalog::TableSchema,
    index: &crate::catalog::IndexSchema,
    assignment_columns: &[usize],
) -> bool {
    if index.columns.is_empty() {
        return true;
    }
    let assignment_column_names = assignment_columns
        .iter()
        .filter_map(|column_index| table.columns.get(*column_index))
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    if let Some(predicate_sql) = index.predicate_sql.as_deref() {
        let Ok(predicate) = parse_expression_sql(predicate_sql) else {
            return true;
        };
        if expr_references_columns(&predicate, table, &assignment_column_names) {
            return true;
        }
    }
    for column in &index.columns {
        if let Some(expression_sql) = column.expression_sql.as_deref() {
            let Ok(expression) = parse_expression_sql(expression_sql) else {
                return true;
            };
            if expr_references_columns(&expression, table, &assignment_column_names) {
                return true;
            }
            continue;
        }
        let Some(column_name) = column.column_name.as_deref() else {
            return true;
        };
        let Some(column_index) = table
            .columns
            .iter()
            .position(|entry| identifiers_equal(&entry.name, column_name))
        else {
            return true;
        };
        if assignment_columns.contains(&column_index) {
            return true;
        }
    }
    for include_column in &index.include_columns {
        let Some(column_index) = table
            .columns
            .iter()
            .position(|entry| identifiers_equal(&entry.name, include_column))
        else {
            return true;
        };
        if assignment_columns.contains(&column_index) {
            return true;
        }
    }
    false
}

fn expr_references_columns(
    expr: &Expr,
    table: &crate::catalog::TableSchema,
    column_names: &[&str],
) -> bool {
    match expr {
        Expr::Default => false,
        Expr::Literal(_) | Expr::Parameter(_) => false,
        Expr::Column {
            table: expr_table,
            column,
        } => {
            expr_table
                .as_deref()
                .is_none_or(|candidate| identifiers_equal(candidate, &table.name))
                && column_names
                    .iter()
                    .any(|candidate| identifiers_equal(candidate, column))
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            expr_references_columns(expr, table, column_names)
        }
        Expr::Binary { left, right, .. } => {
            expr_references_columns(left, table, column_names)
                || expr_references_columns(right, table, column_names)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_references_columns(expr, table, column_names)
                || expr_references_columns(low, table, column_names)
                || expr_references_columns(high, table, column_names)
        }
        Expr::InList { expr, items, .. } => {
            expr_references_columns(expr, table, column_names)
                || items
                    .iter()
                    .any(|item| expr_references_columns(item, table, column_names))
        }
        Expr::InSubquery { .. } | Expr::CompareSubquery { .. } | Expr::ScalarSubquery(_) => true,
        Expr::Exists(_) => true,
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            expr_references_columns(expr, table, column_names)
                || expr_references_columns(pattern, table, column_names)
                || escape
                    .as_deref()
                    .is_some_and(|escape| expr_references_columns(escape, table, column_names))
        }
        Expr::IsNull { expr, .. } => expr_references_columns(expr, table, column_names),
        Expr::Function { args, .. } => args
            .iter()
            .any(|arg| expr_references_columns(arg, table, column_names)),
        Expr::Aggregate { .. } | Expr::RowNumber { .. } | Expr::WindowFunction { .. } => true,
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|expr| expr_references_columns(expr, table, column_names))
                || branches.iter().any(|(condition, result)| {
                    expr_references_columns(condition, table, column_names)
                        || expr_references_columns(result, table, column_names)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|expr| expr_references_columns(expr, table, column_names))
        }
        Expr::Row(items) => items
            .iter()
            .any(|item| expr_references_columns(item, table, column_names)),
    }
}

fn expr_contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::InSubquery { .. }
        | Expr::CompareSubquery { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Exists(_) => true,
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Collate { expr, .. } => expr_contains_subquery(expr),
        Expr::Binary { left, right, .. } => {
            expr_contains_subquery(left) || expr_contains_subquery(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_subquery(expr)
                || expr_contains_subquery(low)
                || expr_contains_subquery(high)
        }
        Expr::InList { expr, items, .. } => {
            expr_contains_subquery(expr) || items.iter().any(expr_contains_subquery)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            expr_contains_subquery(expr)
                || expr_contains_subquery(pattern)
                || escape.as_deref().is_some_and(expr_contains_subquery)
        }
        Expr::Function { args, .. } | Expr::Aggregate { args, .. } => {
            args.iter().any(expr_contains_subquery)
        }
        Expr::RowNumber {
            partition_by,
            order_by,
            ..
        }
        | Expr::WindowFunction {
            partition_by,
            order_by,
            ..
        } => {
            partition_by.iter().any(expr_contains_subquery)
                || order_by
                    .iter()
                    .any(|order| expr_contains_subquery(&order.expr))
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_contains_subquery)
                || branches.iter().any(|(condition, result)| {
                    expr_contains_subquery(condition) || expr_contains_subquery(result)
                })
                || else_expr.as_deref().is_some_and(expr_contains_subquery)
        }
        Expr::Row(items) => items.iter().any(expr_contains_subquery),
        Expr::Default | Expr::Literal(_) | Expr::Column { .. } | Expr::Parameter(_) => false,
    }
}

fn assignment_targets_foreign_key_columns(
    table: &crate::catalog::TableSchema,
    assignment_columns: &[usize],
) -> bool {
    table.foreign_keys.iter().any(|foreign_key| {
        foreign_key.columns.iter().any(|column_name| {
            let Some(column_index) = table
                .columns
                .iter()
                .position(|column| identifiers_equal(&column.name, column_name))
            else {
                return true;
            };
            assignment_columns.contains(&column_index)
        })
    })
}

fn assignment_targets_referenced_parent_key_columns(
    runtime: &EngineRuntime,
    table: &crate::catalog::TableSchema,
    assignment_columns: &[usize],
) -> bool {
    runtime.catalog.tables.values().any(|child| {
        child
            .foreign_keys
            .iter()
            .filter(|foreign_key| identifiers_equal(&foreign_key.referenced_table, &table.name))
            .any(|foreign_key| {
                let referenced_columns: Cow<'_, [String]> =
                    if foreign_key.referenced_columns.is_empty() {
                        Cow::Borrowed(table.primary_key_columns.as_slice())
                    } else {
                        Cow::Borrowed(foreign_key.referenced_columns.as_slice())
                    };
                if referenced_columns.is_empty() {
                    return true;
                }
                referenced_columns.iter().any(|column_name| {
                    let Some(column_index) = table
                        .columns
                        .iter()
                        .position(|column| identifiers_equal(&column.name, column_name))
                    else {
                        return true;
                    };
                    assignment_columns.contains(&column_index)
                })
            })
    })
}

fn validate_assigned_not_null_columns(
    table: &crate::catalog::TableSchema,
    assignment_columns: &[usize],
    next_values: &[Value],
    table_name: &str,
) -> Result<()> {
    for column_index in assignment_columns {
        let Some(column) = table.columns.get(*column_index) else {
            return Err(DbError::internal(format!(
                "column index {} is invalid for {}",
                column_index, table_name
            )));
        };
        if column.nullable {
            continue;
        }
        if matches!(next_values.get(*column_index), Some(Value::Null)) {
            return Err(DbError::constraint(format!(
                "column {}.{} may not be NULL",
                table_name, column.name
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paged_row_source(rows: Vec<StoredRow>) -> TableRowSource {
        let payload = super::super::encode_table_payload(&crate::exec::TableData::from_rows(rows))
            .expect("encode paged test payload");
        let manifest = super::super::TablePageManifest::from_payload(Arc::new(payload))
            .expect("build paged test manifest");
        TableRowSource::Paged(Arc::new(manifest))
    }

    fn execute_sql(runtime: &mut EngineRuntime, sql: &str) {
        let statement = crate::sql::parser::parse_sql_statement(sql).expect("parse SQL");
        runtime
            .execute_statement(&statement, &[], 4096)
            .expect("execute SQL");
    }

    fn query_sql(runtime: &mut EngineRuntime, sql: &str) -> QueryResult {
        let statement = crate::sql::parser::parse_sql_statement(sql).expect("parse SQL");
        runtime
            .execute_statement(&statement, &[], 4096)
            .expect("execute SQL")
    }

    #[test]
    fn resident_row_changes_pure_multi_delete_retains_survivors() {
        let mut table_data = crate::exec::TableData::from_rows(
            (1_i64..=100_i64)
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        let row_changes = (1_i64..=70_i64)
            .map(|row_id| (row_id, None))
            .collect::<BTreeMap<_, _>>();

        EngineRuntime::apply_row_changes_to_resident_table_data(&mut table_data, &row_changes);

        let remaining = table_data
            .visible_rows()
            .map(|row| row.row_id)
            .collect::<Vec<_>>();
        assert_eq!(remaining, (71_i64..=100_i64).collect::<Vec<_>>());
    }

    #[test]
    fn resident_row_changes_large_pure_multi_delete_retains_survivors() {
        let mut table_data = crate::exec::TableData::from_rows(
            (1_i64..=5000_i64)
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        let row_changes = [(100_i64, None), (4000_i64, None)]
            .into_iter()
            .collect::<BTreeMap<_, _>>();

        EngineRuntime::apply_row_changes_to_resident_table_data(&mut table_data, &row_changes);

        assert_eq!(table_data.row_count(), 4998);
        assert!(table_data.row_by_id(100).is_none());
        assert!(table_data.row_by_id(4000).is_none());
        assert_eq!(
            table_data.row_by_id(99).unwrap().values[0],
            Value::Int64(99)
        );
        assert_eq!(
            table_data.row_by_id(4001).unwrap().values[0],
            Value::Int64(4001)
        );
    }

    #[test]
    fn resident_row_changes_large_small_pure_delete_retains_survivors() {
        let mut table_data = crate::exec::TableData::from_rows(
            (1_i64..=4096_i64)
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        let row_changes = [(2_i64, None), (4096_i64, None)]
            .into_iter()
            .collect::<BTreeMap<_, _>>();

        EngineRuntime::apply_row_changes_to_resident_table_data(&mut table_data, &row_changes);

        assert_eq!(table_data.row_count(), 4094);
        assert!(table_data.row_by_id(2).is_none());
        assert!(table_data.row_by_id(4096).is_none());
        assert_eq!(table_data.row_by_id(1).unwrap().values[0], Value::Int64(1));
        assert_eq!(
            table_data.row_by_id(4095).unwrap().values[0],
            Value::Int64(4095)
        );
    }

    #[test]
    fn resident_row_changes_medium_pure_multi_delete_retains_survivors() {
        let mut table_data = crate::exec::TableData::from_rows(
            (1_i64..=20_i64)
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        let row_changes = (1_i64..=9_i64)
            .map(|row_id| (row_id, None))
            .collect::<BTreeMap<_, _>>();

        EngineRuntime::apply_row_changes_to_resident_table_data(&mut table_data, &row_changes);

        let remaining = table_data
            .visible_rows()
            .map(|row| row.row_id)
            .collect::<Vec<_>>();
        assert_eq!(remaining, (10_i64..=20_i64).collect::<Vec<_>>());
    }

    #[test]
    fn resident_row_changes_unsorted_pure_multi_delete_retains_survivors() {
        let mut table_data = crate::exec::TableData::from_rows(vec![
            StoredRow {
                row_id: 10,
                values: vec![Value::Int64(10)],
            },
            StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1)],
            },
            StoredRow {
                row_id: 7,
                values: vec![Value::Int64(7)],
            },
            StoredRow {
                row_id: 3,
                values: vec![Value::Int64(3)],
            },
        ]);
        let row_changes = [(1_i64, None), (7_i64, None)]
            .into_iter()
            .collect::<BTreeMap<_, _>>();

        EngineRuntime::apply_row_changes_to_resident_table_data(&mut table_data, &row_changes);

        let remaining = table_data
            .visible_rows()
            .map(|row| row.row_id)
            .collect::<Vec<_>>();
        assert_eq!(remaining, vec![10, 3]);
    }

    #[test]
    fn uuid_btree_index_uses_typed_runtime_keys() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies(id INT64 PRIMARY KEY, external_id UUID NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "CREATE UNIQUE INDEX idx_movies_external_id ON movies(external_id)",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies(id, external_id) VALUES \
             (1, UUID_PARSE('550e8400-e29b-41d4-a716-446655440000')), \
             (2, UUID_PARSE('550e8400-e29b-41d4-a716-446655440001'))",
        );

        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index("idx_movies_external_id") else {
            panic!("expected runtime btree index");
        };
        let super::super::RuntimeBtreeKeys::UniqueUuid(entries, _) = keys else {
            panic!("expected typed UUID runtime keys");
        };
        assert_eq!(entries.len(), 2);
        assert!(entries.contains_key(&[
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00,
        ]));
    }

    #[test]
    fn prepared_simple_delete_caches_cascade_children() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies (id UUID PRIMARY KEY, title TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE reviews (id INT64 PRIMARY KEY, movie_id UUID REFERENCES movies(id) ON DELETE CASCADE, body TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies VALUES (UUID_PARSE('550e8400-e29b-41d4-a716-446655440002'), 'Second'), (UUID_PARSE('550e8400-e29b-41d4-a716-446655440003'), 'Third')",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO reviews VALUES (1, UUID_PARSE('550e8400-e29b-41d4-a716-446655440002'), 'child')",
        );

        let statement = crate::sql::parser::parse_sql_statement(
            "DELETE FROM movies WHERE id = CAST($1 AS UUID)",
        )
        .expect("parse delete");
        let crate::sql::ast::Statement::Delete(delete) = statement else {
            panic!("expected delete statement");
        };
        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete")
            .expect("expected prepared delete");
        assert!(prepared.restrict_children.is_empty());
        assert_eq!(prepared.delete_children.len(), 1);
        assert!(runtime.can_reuse_prepared_simple_delete(&prepared));

        runtime
            .execute_prepared_simple_delete(
                &prepared,
                &[Value::Text(
                    "550e8400-e29b-41d4-a716-446655440002".to_string(),
                )],
                4096,
            )
            .expect("execute prepared delete");

        let remaining_movies = query_sql(&mut runtime, "SELECT COUNT(*) FROM movies");
        assert_eq!(remaining_movies.rows()[0].values()[0], Value::Int64(1));
        let remaining_reviews = query_sql(&mut runtime, "SELECT COUNT(*) FROM reviews");
        assert_eq!(remaining_reviews.rows()[0].values()[0], Value::Int64(0));
    }

    #[test]
    fn prepared_simple_delete_reuses_cascade_cache_for_multiple_executes() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE reviews (id INT64 PRIMARY KEY, movie_id INT64 REFERENCES movies(id) ON DELETE CASCADE, body TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE review_votes (id INT64 PRIMARY KEY, review_id INT64 REFERENCES reviews(id) ON DELETE CASCADE, score INT64 NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies VALUES (1, 'A'), (2, 'B'), (3, 'C')",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO reviews VALUES (1, 1, 'm1-r1'), (2, 1, 'm1-r2'), (3, 2, 'm2-r1')",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO review_votes VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3), (4, 3, 4)",
        );

        let statement = crate::sql::parser::parse_sql_statement("DELETE FROM movies WHERE id = $1")
            .expect("parse delete");
        let crate::sql::ast::Statement::Delete(delete) = statement else {
            panic!("expected delete statement");
        };
        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete")
            .expect("expected prepared delete");

        assert!(prepared.delete_children_by_table.contains_key("movies"));
        assert!(prepared.delete_children_by_table.contains_key("reviews"));
        assert!(
            prepared
                .delete_children_by_table
                .contains_key("review_votes")
        );
        assert!(prepared.table_indexes_by_table.contains_key("movies"));
        assert!(prepared.table_indexes_by_table.contains_key("reviews"));
        assert!(prepared.table_indexes_by_table.contains_key("review_votes"));

        for movie_id in 1_i64..=3 {
            let result = runtime
                .execute_prepared_simple_delete(&prepared, &[Value::Int64(movie_id)], 4096)
                .expect("execute prepared delete");
            assert_eq!(result.affected_rows(), 1);
        }

        let remaining_movies = query_sql(&mut runtime, "SELECT COUNT(*) FROM movies");
        assert_eq!(remaining_movies.rows()[0].values()[0], Value::Int64(0));
        let remaining_reviews = query_sql(&mut runtime, "SELECT COUNT(*) FROM reviews");
        assert_eq!(remaining_reviews.rows()[0].values()[0], Value::Int64(0));
        let remaining_votes = query_sql(&mut runtime, "SELECT COUNT(*) FROM review_votes");
        assert_eq!(remaining_votes.rows()[0].values()[0], Value::Int64(0));
    }

    #[test]
    fn prepared_simple_delete_keeps_stale_child_fk_index_name() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies (id UUID PRIMARY KEY, title TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE reviews (id INT64 PRIMARY KEY, movie_id UUID REFERENCES movies(id) ON DELETE CASCADE, body TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies VALUES (UUID_PARSE('550e8400-e29b-41d4-a716-446655440002'), 'Second'), (UUID_PARSE('550e8400-e29b-41d4-a716-446655440003'), 'Third')",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO reviews VALUES (1, UUID_PARSE('550e8400-e29b-41d4-a716-446655440002'), 'child')",
        );

        let fk_index_name = runtime
            .catalog
            .indexes
            .values()
            .find(|index| {
                identifiers_equal(&index.table_name, "reviews")
                    && index.columns.len() == 1
                    && index.columns[0]
                        .column_name
                        .as_ref()
                        .is_some_and(|column| identifiers_equal(column, "movie_id"))
            })
            .expect("reviews movie_id fk index")
            .name
            .clone();
        runtime.indexes_mut().remove(&fk_index_name);
        runtime
            .catalog_mut()
            .indexes
            .get_mut(&fk_index_name)
            .expect("reviews movie_id index schema")
            .fresh = false;

        let statement = crate::sql::parser::parse_sql_statement(
            "DELETE FROM movies WHERE id = CAST($1 AS UUID)",
        )
        .expect("parse delete");
        let crate::sql::ast::Statement::Delete(delete) = statement else {
            panic!("expected delete statement");
        };
        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete")
            .expect("expected prepared delete");
        assert_eq!(prepared.delete_children.len(), 1);
        assert_eq!(
            prepared.delete_children[0].child_index_name.as_deref(),
            Some(fk_index_name.as_str())
        );
        assert_eq!(
            prepared.child_index_hydration_targets().as_slice(),
            &[("reviews", fk_index_name.as_str())]
        );

        runtime
            .rebuild_index(&fk_index_name, 4096)
            .expect("rebuild fk index");
        runtime
            .execute_prepared_simple_delete(
                &prepared,
                &[Value::Text(
                    "550e8400-e29b-41d4-a716-446655440002".to_string(),
                )],
                4096,
            )
            .expect("execute prepared delete");

        let remaining_reviews = query_sql(&mut runtime, "SELECT COUNT(*) FROM reviews");
        assert_eq!(remaining_reviews.rows()[0].values()[0], Value::Int64(0));
    }

    #[test]
    fn prepared_simple_delete_paged_parent_uses_tombstone_manifest() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies VALUES (1, 'First'), (2, 'Second'), (3, 'Third')",
        );

        let rows = runtime
            .table_data("movies")
            .expect("movies table")
            .rows
            .as_ref()
            .clone();
        runtime
            .tables_mut()
            .insert("movies".to_string(), paged_row_source(rows));

        let statement = crate::sql::parser::parse_sql_statement("DELETE FROM movies WHERE id = $1")
            .expect("parse delete");
        let crate::sql::ast::Statement::Delete(delete) = statement else {
            panic!("expected delete statement");
        };
        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete")
            .expect("expected prepared delete");

        let result = runtime
            .execute_prepared_simple_delete(&prepared, &[Value::Int64(2)], 4096)
            .expect("execute prepared delete");
        assert_eq!(result.affected_rows(), 1);

        let Some(TableRowSource::Paged(manifest)) = runtime.table_row_source("movies") else {
            panic!("expected paged movies table");
        };
        assert!(manifest.tombstoned_row_ids.contains(&2));
        assert!(
            manifest
                .chunks
                .iter()
                .all(|chunk| chunk.overlay_payload.is_none())
        );

        let remaining_movies = query_sql(&mut runtime, "SELECT id FROM movies ORDER BY id");
        let ids = remaining_movies
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![Value::Int64(1), Value::Int64(3)]);
    }

    #[test]
    fn paged_int_arithmetic_update_updates_matching_rows_only() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies(\
             id INT64 PRIMARY KEY, \
             status TEXT NOT NULL, \
             vote_count INT64 NOT NULL, \
             collection TEXT NOT NULL DEFAULT '')",
        );
        execute_sql(
            &mut runtime,
            "CREATE INDEX idx_movies_status ON movies(status)",
        );
        execute_sql(
            &mut runtime,
            "CREATE INDEX idx_movies_collection ON movies(collection) WHERE collection <> ''",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE reviews(\
             id INT64 PRIMARY KEY, \
             movie_id INT64 REFERENCES movies(id))",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies(id, status, vote_count, collection) VALUES \
             (1, 'Released', 10, ''), \
             (2, 'Archived', 20, ''), \
             (3, 'Released', 30, 'Series')",
        );

        let rows = runtime
            .table_row_source("movies")
            .unwrap()
            .rows()
            .map(|row| {
                row.map(|row| StoredRow {
                    row_id: row.row_id(),
                    values: row.values().to_vec(),
                })
            })
            .collect::<Result<Vec<_>>>()
            .unwrap();
        runtime
            .tables_mut()
            .insert("movies".to_string(), paged_row_source(rows));

        let update = crate::sql::parser::parse_sql_statement(
            "UPDATE movies SET vote_count = vote_count + 1 WHERE status = 'Released'",
        )
        .expect("parse update");
        let result = runtime.execute_statement(&update, &[], 4096).unwrap();
        assert_eq!(result.affected_rows(), 2);
        assert!(matches!(
            runtime.table_row_source("movies"),
            Some(TableRowSource::Paged(_))
        ));

        let selected = query_sql(
            &mut runtime,
            "SELECT id, vote_count FROM movies WHERE status = 'Released' ORDER BY id",
        );
        let values = selected
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            vec![
                vec![Value::Int64(1), Value::Int64(11)],
                vec![Value::Int64(3), Value::Int64(31)]
            ]
        );
    }

    #[test]
    fn delete_dependency_tables_terminate_for_transitive_self_cascade() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(&mut runtime, "CREATE TABLE requests (id INT64 PRIMARY KEY)");
        execute_sql(
            &mut runtime,
            "CREATE TABLE request_comments (\
             id INT64 PRIMARY KEY, \
             request_id INT64 REFERENCES requests(id) ON DELETE CASCADE, \
             parent_comment_id INT64 REFERENCES request_comments(id) ON DELETE CASCADE)",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE request_participants (\
             request_id INT64 REFERENCES requests(id) ON DELETE CASCADE, \
             user_id INT64, \
             PRIMARY KEY(request_id, user_id))",
        );

        let statement =
            crate::sql::parser::parse_sql_statement("DELETE FROM requests WHERE id = 1")
                .expect("parse delete");
        let crate::sql::ast::Statement::Delete(delete) = statement else {
            panic!("expected delete statement");
        };
        let dependencies = runtime
            .delete_row_source_dependency_tables(&delete)
            .expect("collect delete dependencies");

        assert!(
            dependencies
                .iter()
                .any(|name| identifiers_equal(name, "request_comments"))
        );
        assert!(
            dependencies
                .iter()
                .any(|name| identifiers_equal(name, "request_participants"))
        );
        assert_eq!(
            dependencies
                .iter()
                .filter(|name| identifiers_equal(name, "request_comments"))
                .count(),
            1
        );
    }

    #[test]
    fn values_equal_basic() {
        assert!(values_equal(&[Value::Int64(1)], &[Value::Int64(1)]).unwrap());
        assert!(!values_equal(&[Value::Int64(1)], &[Value::Int64(2)]).unwrap());
        assert!(!values_equal(&[Value::Int64(1)], &[Value::Int64(1), Value::Int64(1)]).unwrap());
    }

    #[test]
    fn primary_row_id_and_next_row_id() {
        let table = crate::catalog::TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: true,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 42,
            pk_index_root: None,
        };
        assert_eq!(primary_row_id(&table, &[Value::Int64(7)]), Some(7));

        let mut runtime = EngineRuntime::empty(0);
        runtime
            .catalog_mut()
            .tables
            .insert("t".to_string(), table.clone());
        assert_eq!(next_row_id(&mut runtime, "t"), 42);
        assert_eq!(runtime.catalog.tables.get("t").unwrap().next_row_id, 43);

        // temp table path
        let mut runtime2 = EngineRuntime::empty(0);
        let mut temp_table = table.clone();
        temp_table.name = "temp_t".to_string();
        runtime2
            .temp_tables_mut()
            .insert(temp_table.name.clone(), temp_table);
        assert_eq!(next_row_id(&mut runtime2, "temp_t"), 42);
    }

    #[test]
    fn prepared_index_contains_null_and_key() {
        let index = PreparedBtreeIndex {
            name: "i".to_string(),
            column_indexes: vec![1],
            int64_key: false,
            uuid_key: false,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: true,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        let row = vec![Value::Text("a".to_string()), Value::Null];
        assert!(prepared_index_contains_null(&index, &row));

        let index2 = PreparedBtreeIndex {
            name: "i2".to_string(),
            column_indexes: vec![0],
            int64_key: true,
            uuid_key: false,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: false,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        let key = prepared_btree_index_key(&index2, &[Value::Int64(99)]).unwrap();
        assert_eq!(key, RuntimeBtreeKey::Int64(99));

        let uuid = [
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00,
        ];
        let index_uuid = PreparedBtreeIndex {
            name: "uuid_idx".to_string(),
            column_indexes: vec![0],
            int64_key: false,
            uuid_key: true,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: false,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        let key = prepared_btree_index_key(&index_uuid, &[Value::Uuid(uuid)]).unwrap();
        assert_eq!(key, RuntimeBtreeKey::Uuid(uuid));

        let index3 = PreparedBtreeIndex {
            name: "i3".to_string(),
            column_indexes: vec![0],
            int64_key: false,
            uuid_key: false,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: false,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        match prepared_btree_index_key(&index3, &[Value::Text("x".to_string())]).unwrap() {
            RuntimeBtreeKey::Encoded(bytes) => {
                let expected = encode_index_key(&Value::Text("x".to_string())).unwrap();
                assert_eq!(bytes.as_slice(), expected.as_slice());
            }
            _ => {
                panic!("expected encoded key");
            }
        }
    }

    #[test]
    fn validate_assigned_not_null_columns_errors() {
        let table = crate::catalog::TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "a".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: false,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec![],
            next_row_id: 1,
            pk_index_root: None,
        };
        assert!(validate_assigned_not_null_columns(&table, &[0], &[Value::Null], "t").is_err());
        assert!(validate_assigned_not_null_columns(&table, &[0], &[Value::Int64(1)], "t").is_ok());
    }

    // New tests covering FK parent actions: CASCADE, SET NULL, and RESTRICT
    #[test]
    fn apply_parent_delete_cascade_removes_child() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::Cascade,
                on_update: crate::catalog::ForeignKeyAction::Cascade,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }])
            .into(),
        );

        runtime
            .apply_parent_delete_actions("parent", &parent, &[Value::Int64(7)], &[], 4096)
            .unwrap();

        assert_eq!(runtime.table_data("child").unwrap().row_count(), 0);
    }

    #[test]
    fn apply_parent_delete_setnull_updates_child() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: true,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::SetNull,
                on_update: crate::catalog::ForeignKeyAction::Cascade,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }])
            .into(),
        );

        runtime
            .apply_parent_delete_actions("parent", &parent, &[Value::Int64(7)], &[], 4096)
            .unwrap();

        let rows = &runtime.table_data("child").unwrap().rows;
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0].values[1], Value::Null));
    }

    #[test]
    fn apply_parent_delete_cascade_deletes_paged_child_without_resident_scan() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::Cascade,
                on_update: crate::catalog::ForeignKeyAction::Cascade,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            paged_row_source(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![Value::Int64(1), Value::Int64(7)],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![Value::Int64(2), Value::Int64(8)],
                },
            ]),
        );

        runtime
            .apply_parent_delete_actions("parent", &parent, &[Value::Int64(7)], &[], 4096)
            .unwrap();

        assert!(matches!(
            runtime.table_row_source("child"),
            Some(TableRowSource::Paged(_))
        ));
        let Some(TableRowSource::Paged(manifest)) = runtime.table_row_source("child") else {
            panic!("expected paged child row source");
        };
        assert!(manifest.tombstoned_row_ids.contains(&1));
        assert!(
            manifest
                .chunks
                .iter()
                .all(|chunk| chunk.overlay_payload.is_none())
        );
        let remaining = runtime
            .table_row_source("child")
            .unwrap()
            .rows()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].row_id(), 2);
        assert_eq!(remaining[0].values(), &[Value::Int64(2), Value::Int64(8)]);
    }

    #[test]
    fn apply_parent_delete_cascade_updates_child_indexes_incrementally() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(&mut runtime, "CREATE TABLE parent (id INT64 PRIMARY KEY)");
        execute_sql(
            &mut runtime,
            "CREATE TABLE child (
                id INT64 PRIMARY KEY,
                parent_id INT64 NOT NULL REFERENCES parent(id) ON DELETE CASCADE,
                tag TEXT NOT NULL
            )",
        );
        execute_sql(
            &mut runtime,
            "CREATE INDEX idx_child_parent ON child(parent_id)",
        );
        execute_sql(&mut runtime, "CREATE INDEX idx_child_tag ON child(tag)");
        execute_sql(&mut runtime, "INSERT INTO parent VALUES (1), (2)");
        execute_sql(
            &mut runtime,
            "INSERT INTO child VALUES
                (10, 1, 'drop'),
                (11, 1, 'drop'),
                (12, 2, 'keep')",
        );

        execute_sql(&mut runtime, "DELETE FROM parent WHERE id = 1");

        let remaining = query_sql(&mut runtime, "SELECT id FROM child ORDER BY id");
        assert_eq!(remaining.rows().len(), 1);
        assert_eq!(remaining.rows()[0].values(), &[Value::Int64(12)]);
        for index_name in ["idx_child_parent", "idx_child_tag"] {
            let index = runtime
                .catalog
                .indexes
                .get(index_name)
                .expect("child index schema");
            assert!(index.fresh, "{index_name} should remain fresh");
            assert!(
                runtime.index(index_name).is_some(),
                "{index_name} should remain resident"
            );
        }
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index("idx_child_parent") else {
            panic!("expected child parent btree index");
        };
        assert!(keys.row_ids_for_value(&Value::Int64(1)).unwrap().is_empty());
        assert_eq!(keys.row_ids_for_value(&Value::Int64(2)).unwrap(), vec![12]);
        let Some(RuntimeIndex::Btree { keys, .. }) = runtime.index("idx_child_tag") else {
            panic!("expected child tag btree index");
        };
        assert!(
            keys.row_ids_for_value(&Value::Text("drop".to_string()))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            keys.row_ids_for_value(&Value::Text("keep".to_string()))
                .unwrap(),
            vec![12]
        );
    }

    #[test]
    fn apply_parent_delete_cascade_batches_child_deleted_row_tracking() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(&mut runtime, "CREATE TABLE parent (id INT64 PRIMARY KEY)");
        execute_sql(
            &mut runtime,
            "CREATE TABLE child (
                id INT64 PRIMARY KEY,
                parent_id INT64 NOT NULL REFERENCES parent(id) ON DELETE CASCADE,
                label TEXT NOT NULL
            )",
        );
        execute_sql(
            &mut runtime,
            "CREATE INDEX idx_child_parent ON child(parent_id)",
        );
        execute_sql(&mut runtime, "INSERT INTO parent VALUES (1), (2)");
        execute_sql(
            &mut runtime,
            "INSERT INTO child VALUES
                (10, 1, 'drop-a'),
                (11, 1, 'drop-b'),
                (12, 1, 'drop-c'),
                (20, 2, 'keep')",
        );

        execute_sql(&mut runtime, "DELETE FROM parent WHERE id = 1");

        let remaining = query_sql(&mut runtime, "SELECT id FROM child ORDER BY id");
        assert_eq!(remaining.rows().len(), 1);
        assert_eq!(remaining.rows()[0].values(), &[Value::Int64(20)]);
        let deleted_rows = runtime
            .paged_mutations
            .get("child")
            .expect("child mutation delta")
            .deleted_rows
            .clone();
        assert_eq!(
            deleted_rows,
            [10_i64, 11, 12].into_iter().collect::<BTreeSet<_>>()
        );
    }

    #[test]
    fn fk_matching_row_ids_via_index_supports_composite_keys() {
        let mut runtime = EngineRuntime::empty(1);
        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_a".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_b".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 3,
            pk_index_root: None,
        };
        let foreign_key = crate::catalog::ForeignKeyConstraint {
            name: None,
            columns: vec!["parent_a".to_string(), "parent_b".to_string()],
            referenced_table: "parent".to_string(),
            referenced_columns: vec!["a".to_string(), "b".to_string()],
            on_delete: crate::catalog::ForeignKeyAction::Cascade,
            on_update: crate::catalog::ForeignKeyAction::Cascade,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());
        runtime.catalog_mut().indexes.insert(
            "child_parent_fk_idx".to_string(),
            crate::catalog::IndexSchema {
                name: "child_parent_fk_idx".to_string(),
                table_name: child.name.clone(),
                kind: IndexKind::Btree,
                unique: false,
                columns: vec![
                    crate::catalog::IndexColumn {
                        column_name: Some("parent_a".to_string()),
                        expression_sql: None,
                    },
                    crate::catalog::IndexColumn {
                        column_name: Some("parent_b".to_string()),
                        expression_sql: None,
                    },
                ],
                include_columns: vec![],
                predicate_sql: None,
                full_text: None,
                composite_key_v2: false,
                fresh: true,
            },
        );
        let mut entries = BTreeMap::new();
        entries.insert(
            Row::new(vec![Value::Int64(7), Value::Int64(9)])
                .encode()
                .expect("encode first composite key"),
            super::super::RuntimeEncodedRowIds::one(1),
        );
        entries.insert(
            Row::new(vec![Value::Int64(8), Value::Int64(10)])
                .encode()
                .expect("encode second composite key"),
            super::super::RuntimeEncodedRowIds::one(2),
        );
        runtime.indexes_mut().insert(
            "child_parent_fk_idx".to_string(),
            Arc::new(RuntimeIndex::Btree {
                keys: super::super::RuntimeBtreeKeys::NonUniqueEncoded(
                    Arc::new(super::super::RuntimeEncodedPostings::new(
                        entries
                            .into_iter()
                            .map(|(key, row_ids)| (RuntimeEncodedKey::from_vec(key), row_ids))
                            .collect(),
                    )),
                    BTreeSet::new(),
                ),
                covering: None,
            }),
        );

        let row_ids = fk_matching_row_ids_via_index(
            &runtime,
            &child,
            &foreign_key,
            &[Value::Int64(7), Value::Int64(9)],
        )
        .expect("lookup composite foreign-key child rows")
        .expect("composite foreign-key index should match");

        assert_eq!(row_ids, vec![1]);
    }

    #[test]
    fn apply_parent_delete_cascade_deletes_paged_child_with_composite_fk_index_without_resident_scan()
     {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "a".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "b".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["a".to_string(), "b".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_a".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_b".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_a".to_string(), "parent_b".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec!["a".to_string(), "b".to_string()],
                on_delete: crate::catalog::ForeignKeyAction::Cascade,
                on_update: crate::catalog::ForeignKeyAction::Cascade,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 3,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());
        runtime.catalog_mut().indexes.insert(
            "child_parent_fk_idx".to_string(),
            crate::catalog::IndexSchema {
                name: "child_parent_fk_idx".to_string(),
                table_name: child.name.clone(),
                kind: IndexKind::Btree,
                unique: false,
                columns: vec![
                    crate::catalog::IndexColumn {
                        column_name: Some("parent_a".to_string()),
                        expression_sql: None,
                    },
                    crate::catalog::IndexColumn {
                        column_name: Some("parent_b".to_string()),
                        expression_sql: None,
                    },
                ],
                include_columns: vec![],
                predicate_sql: None,
                full_text: None,
                composite_key_v2: false,
                fresh: true,
            },
        );
        let mut entries = BTreeMap::new();
        entries.insert(
            Row::new(vec![Value::Int64(7), Value::Int64(9)])
                .encode()
                .expect("encode matching composite key"),
            super::super::RuntimeEncodedRowIds::one(1),
        );
        entries.insert(
            Row::new(vec![Value::Int64(8), Value::Int64(10)])
                .encode()
                .expect("encode non-matching composite key"),
            super::super::RuntimeEncodedRowIds::one(2),
        );
        runtime.indexes_mut().insert(
            "child_parent_fk_idx".to_string(),
            Arc::new(RuntimeIndex::Btree {
                keys: super::super::RuntimeBtreeKeys::NonUniqueEncoded(
                    Arc::new(super::super::RuntimeEncodedPostings::new(
                        entries
                            .into_iter()
                            .map(|(key, row_ids)| (RuntimeEncodedKey::from_vec(key), row_ids))
                            .collect(),
                    )),
                    BTreeSet::new(),
                ),
                covering: None,
            }),
        );

        runtime.tables_mut().insert(
            "child".to_string(),
            paged_row_source(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![Value::Int64(1), Value::Int64(7), Value::Int64(9)],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![Value::Int64(2), Value::Int64(8), Value::Int64(10)],
                },
            ]),
        );

        runtime
            .apply_parent_delete_actions(
                "parent",
                &parent,
                &[Value::Int64(7), Value::Int64(9)],
                &[],
                4096,
            )
            .unwrap();

        assert!(matches!(
            runtime.table_row_source("child"),
            Some(TableRowSource::Paged(_))
        ));
        let remaining = runtime
            .table_row_source("child")
            .unwrap()
            .rows()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].row_id(), 2);
        assert_eq!(
            remaining[0].values(),
            &[Value::Int64(2), Value::Int64(8), Value::Int64(10)]
        );
    }

    #[test]
    fn apply_parent_delete_cascade_uses_composite_child_index_prefix() {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "CREATE TABLE movie_tags (\
             movie_id INT64 NOT NULL REFERENCES movies(id) ON DELETE CASCADE, \
             tag_id INT64 NOT NULL, \
             PRIMARY KEY (movie_id, tag_id))",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movies VALUES (1, 'First'), (2, 'Second')",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO movie_tags VALUES (1, 11), (1, 12), (2, 21)",
        );

        let exact_fk_index_name = runtime
            .catalog
            .indexes
            .values()
            .find(|index| {
                identifiers_equal(&index.table_name, "movie_tags")
                    && index.kind == IndexKind::Btree
                    && index.predicate_sql.is_none()
                    && index.columns.len() == 1
                    && index.columns[0]
                        .column_name
                        .as_deref()
                        .is_some_and(|name| identifiers_equal(name, "movie_id"))
            })
            .expect("movie_tags fk index")
            .name
            .clone();
        runtime.indexes_mut().remove(&exact_fk_index_name);
        runtime.catalog_mut().indexes.remove(&exact_fk_index_name);

        let statement = crate::sql::parser::parse_sql_statement("DELETE FROM movies WHERE id = 1")
            .expect("parse delete");
        let crate::sql::ast::Statement::Delete(delete) = statement else {
            panic!("expected delete statement");
        };
        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete")
            .expect("expected prepared delete");

        assert_eq!(prepared.delete_children.len(), 1);
        let child = &prepared.delete_children[0];
        assert_eq!(child.child_index_prefix_len, Some(1));
        let child_index_name = child
            .child_index_name
            .as_deref()
            .expect("child composite index should be selected");
        let child_index_schema = runtime
            .catalog
            .indexes
            .get(child_index_name)
            .expect("child index schema");
        assert_eq!(child_index_schema.columns.len(), 2);
        assert!(
            child_index_schema.columns[0]
                .column_name
                .as_deref()
                .is_some_and(|name| identifiers_equal(name, "movie_id"))
        );

        runtime
            .execute_prepared_simple_delete(&prepared, &[Value::Int64(1)], 4096)
            .expect("execute prepared delete");

        let remaining = query_sql(&mut runtime, "SELECT COUNT(*) FROM movie_tags");
        assert_eq!(remaining.rows()[0].values()[0], Value::Int64(1));
    }

    #[test]
    fn apply_parent_delete_restrict_errors() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::Restrict,
                on_update: crate::catalog::ForeignKeyAction::Cascade,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }])
            .into(),
        );

        assert!(
            runtime
                .apply_parent_delete_actions("parent", &parent, &[Value::Int64(7)], &[], 4096)
                .is_err()
        );
    }

    #[test]
    fn apply_parent_update_cascade_updates_child() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::Cascade,
                on_update: crate::catalog::ForeignKeyAction::Cascade,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }])
            .into(),
        );

        runtime
            .apply_parent_update_actions(
                "parent",
                &parent,
                &[Value::Int64(7)],
                &[Value::Int64(42)],
                &[],
                4096,
            )
            .unwrap();

        let rows = &runtime.table_data("child").unwrap().rows;
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0].values[1], Value::Int64(42)));
    }

    #[test]
    fn apply_parent_update_setnull_updates_child() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: true,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::SetNull,
                on_update: crate::catalog::ForeignKeyAction::SetNull,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }])
            .into(),
        );

        runtime
            .apply_parent_update_actions(
                "parent",
                &parent,
                &[Value::Int64(7)],
                &[Value::Int64(99)],
                &[],
                4096,
            )
            .unwrap();

        let rows = &runtime.table_data("child").unwrap().rows;
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0].values[1], Value::Null));
    }

    #[test]
    fn apply_parent_update_setnull_updates_paged_child() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: true,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::SetNull,
                on_update: crate::catalog::ForeignKeyAction::SetNull,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            paged_row_source(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }]),
        );

        runtime
            .apply_parent_update_actions(
                "parent",
                &parent,
                &[Value::Int64(7)],
                &[Value::Int64(99)],
                &[],
                4096,
            )
            .unwrap();

        let Some(TableRowSource::Paged(manifest)) = runtime.table_row_source("child") else {
            panic!("expected child table to remain paged");
        };
        let row = manifest
            .row_by_id(1)
            .expect("lookup paged child")
            .expect("paged child row");
        assert!(matches!(row.values()[1], Value::Null));
    }

    #[test]
    fn apply_parent_update_restrict_errors() {
        let mut runtime = EngineRuntime::empty(1);

        let parent = crate::catalog::TableSchema {
            name: "parent".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: false,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        let child = crate::catalog::TableSchema {
            name: "child".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "parent_id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![crate::catalog::ForeignKeyConstraint {
                name: None,
                columns: vec!["parent_id".to_string()],
                referenced_table: "parent".to_string(),
                referenced_columns: vec![],
                on_delete: crate::catalog::ForeignKeyAction::Restrict,
                on_update: crate::catalog::ForeignKeyAction::Restrict,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };

        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child.clone());

        runtime.tables_mut().insert(
            "child".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(7)],
            }])
            .into(),
        );

        assert!(
            runtime
                .apply_parent_update_actions(
                    "parent",
                    &parent,
                    &[Value::Int64(7)],
                    &[Value::Int64(8)],
                    &[],
                    4096,
                )
                .is_err()
        );
    }
}

#[cfg(test)]
mod apply_conflict_tests {
    use super::*;
    use crate::record::value::Value;
    use crate::sql::parser::parse_expression_sql;

    #[test]
    fn apply_conflict_update_filter_blocks_update() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: true,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "val".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table.clone());
        runtime.tables_mut().insert(
            "t".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(10)],
            }])
            .into(),
        );

        let assignments = vec![crate::sql::ast::Assignment {
            column_name: "val".to_string(),
            expr: crate::sql::ast::Expr::Literal(Value::Int64(20)),
        }];
        let filter = parse_expression_sql("excluded.val = 12").unwrap();
        let res = runtime
            .apply_conflict_update(
                "t",
                1,
                &[Value::Int64(1), Value::Int64(20)],
                &assignments,
                Some(&filter),
                &[],
                4096,
            )
            .unwrap();
        assert!(res.is_none());
    }

    #[test]
    fn apply_conflict_update_generated_column_error() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t2".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: true,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "g".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: Some("1".to_string()),
                    generated_stored: true,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "val".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table.clone());
        runtime.tables_mut().insert(
            "t2".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(0), Value::Int64(10)],
            }])
            .into(),
        );

        let assignments = vec![crate::sql::ast::Assignment {
            column_name: "g".to_string(),
            expr: crate::sql::ast::Expr::Literal(Value::Int64(5)),
        }];
        let res = runtime.apply_conflict_update(
            "t2",
            1,
            &[Value::Int64(1), Value::Int64(0), Value::Int64(20)],
            &assignments,
            None,
            &[],
            4096,
        );
        assert!(res.is_err());
    }

    #[test]
    fn apply_conflict_update_successful_update() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t3".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: true,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "val".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table.clone());
        runtime.tables_mut().insert(
            "t3".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(10)],
            }])
            .into(),
        );

        let assignments = vec![crate::sql::ast::Assignment {
            column_name: "val".to_string(),
            expr: crate::sql::ast::Expr::Literal(Value::Int64(20)),
        }];
        let filter = parse_expression_sql("excluded.val = 20").unwrap();
        let res = runtime
            .apply_conflict_update(
                "t3",
                1,
                &[Value::Int64(1), Value::Int64(20)],
                &assignments,
                Some(&filter),
                &[],
                4096,
            )
            .unwrap()
            .expect("expected updated row");
        assert_eq!(res.row_id, 1);
        assert_eq!(res.values[1], Value::Int64(20));
        // also ensure runtime state updated
        assert_eq!(
            runtime.table_data("t3").unwrap().rows[0].values[1],
            Value::Int64(20)
        );
    }

    #[test]
    fn apply_conflict_update_noop_does_not_mark_dirty() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t4".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "val".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table.clone());
        runtime.tables_mut().insert(
            "t4".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(10)],
            }])
            .into(),
        );

        let assignments = vec![crate::sql::ast::Assignment {
            column_name: "val".to_string(),
            expr: parse_expression_sql("t4.val").unwrap(),
        }];
        let res = runtime
            .apply_conflict_update(
                "t4",
                1,
                &[Value::Int64(1), Value::Int64(99)],
                &assignments,
                None,
                &[],
                4096,
            )
            .unwrap()
            .expect("expected update result");
        assert_eq!(res.values, vec![Value::Int64(1), Value::Int64(10)]);
        assert_eq!(
            runtime.table_data("t4").unwrap().rows[0].values,
            vec![Value::Int64(1), Value::Int64(10)]
        );
        assert!(!runtime.dirty_tables.contains("t4"));
    }

    #[test]
    fn apply_conflict_update_unknown_column_error() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t4".to_string(),
            temporary: false,
            columns: vec![
                crate::catalog::ColumnSchema {
                    name: "id".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: true,
                    unique: false,
                    auto_increment: true,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "val".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
            ],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 2,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table.clone());
        runtime.tables_mut().insert(
            "t4".to_string(),
            crate::exec::TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Int64(10)],
            }])
            .into(),
        );

        let assignments = vec![crate::sql::ast::Assignment {
            column_name: "unknown".to_string(),
            expr: crate::sql::ast::Expr::Literal(Value::Int64(5)),
        }];
        let res = runtime.apply_conflict_update(
            "t4",
            1,
            &[Value::Int64(1), Value::Int64(5)],
            &assignments,
            None,
            &[],
            4096,
        );
        assert!(res.is_err());
    }
}

#[cfg(test)]
mod dml_private_tests {
    use super::*;
    use crate::catalog::ColumnType;
    use crate::record::value::Value;
    use crate::sql::ast::{Expr, InsertSource};

    #[test]
    fn materialize_insert_source_values_literals_and_params() {
        let runtime = EngineRuntime::empty(1);
        let source = InsertSource::Values(vec![vec![
            Expr::Literal(Value::Int64(42)),
            Expr::Parameter(1),
        ]]);
        let rows = materialize_insert_source(&runtime, &source, &[Value::Int64(99)]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(42));
        assert_eq!(rows[0][1], Value::Int64(99));
    }

    #[test]
    fn compile_and_resolve_prepared_simple_value() {
        let lit = Expr::Literal(Value::Text("x".to_string()));
        let param = Expr::Parameter(1);
        assert!(compile_prepared_simple_value_source(&lit).is_some());
        assert!(compile_prepared_simple_value_source(&param).is_some());
        let src = compile_prepared_simple_value_source(&param).unwrap();
        let v = resolve_prepared_simple_value(&src, &[Value::Text("y".to_string())]).unwrap();
        assert_eq!(v, Value::Text("y".to_string()));
    }

    #[test]
    fn compile_and_resolve_prepared_simple_value_casted_uuid_parameter() {
        let expr = Expr::Cast {
            expr: Box::new(Expr::Parameter(1)),
            target_type: ColumnType::Uuid,
        };
        let src = compile_prepared_simple_value_source(&expr).unwrap();
        let v = resolve_prepared_simple_value(
            &src,
            &[Value::Blob(vec![
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ])],
        )
        .unwrap();
        assert_eq!(
            v,
            Value::Uuid([
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ])
        );
    }

    #[test]
    fn resolve_prepared_simple_value_missing_param_error() {
        let src = PreparedSimpleValueSource::Parameter(2);
        let res = resolve_prepared_simple_value(&src, &[]);
        assert!(res.is_err());
    }

    #[test]
    fn cast_prepared_simple_value_roundtrip() {
        let v = cast_prepared_simple_value(Value::Int64(7), ColumnType::Int64).unwrap();
        assert_eq!(v, Value::Int64(7));
    }

    #[test]
    fn simple_btree_lookup_filter_matches() {
        let expr = Expr::Binary {
            left: Box::new(Expr::Column {
                table: Some("t".to_string()),
                column: "id".to_string(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(Value::Int64(1))),
        };
        let res = simple_btree_lookup_filter(&expr).unwrap();
        assert_eq!(res.0, Some("t"));
        assert_eq!(res.1, "id");
        match res.2 {
            Expr::Literal(Value::Int64(1)) => (),
            _ => panic!("expected literal 1"),
        }
    }

    #[test]
    fn simple_btree_lookup_filter_matches_casted_parameter() {
        let expr = Expr::Binary {
            left: Box::new(Expr::Column {
                table: Some("movies".to_string()),
                column: "id".to_string(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Cast {
                expr: Box::new(Expr::Parameter(1)),
                target_type: ColumnType::Uuid,
            }),
        };
        let res = simple_btree_lookup_filter(&expr).unwrap();
        assert_eq!(res.0, Some("movies"));
        assert_eq!(res.1, "id");
        match res.2 {
            Expr::Cast { expr, target_type } => {
                assert_eq!(*target_type, ColumnType::Uuid);
                assert!(matches!(&**expr, Expr::Parameter(1)));
            }
            _ => panic!("expected UUID cast parameter"),
        }
    }

    #[test]
    fn row_id_set_to_vec_many() {
        let arr: [i64; 3] = [7, 8, 9];
        let set = RuntimeRowIdSet::Many(&arr);
        let vec = row_id_set_to_vec(set);
        assert_eq!(vec, vec![7, 8, 9]);
    }

    #[test]
    fn next_and_primary_row_id_behavior() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![crate::catalog::ColumnSchema {
                name: "id".to_string(),
                column_type: crate::catalog::ColumnType::Int64,
                spatial_type: None,
                enum_type: None,
                nullable: false,
                default_sql: None,
                generated_sql: None,
                generated_stored: false,
                primary_key: true,
                unique: false,
                auto_increment: true,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 10,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert("t".to_string(), table.clone());
        let id = next_row_id(&mut runtime, "t");
        assert_eq!(id, 10);
        assert_eq!(runtime.catalog.tables.get("t").unwrap().next_row_id, 11);

        let row = vec![Value::Int64(123)];
        assert_eq!(primary_row_id(&table, &row), Some(123));
        let bad_row = vec![Value::Text("x".to_string())];
        assert_eq!(primary_row_id(&table, &bad_row), None);
    }

    #[test]
    fn prepared_index_contains_null_and_btree_key_variants() {
        let index = PreparedBtreeIndex {
            name: "i".to_string(),
            column_indexes: vec![0],
            int64_key: true,
            uuid_key: false,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: true,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        let row = vec![Value::Null];
        assert!(prepared_index_contains_null(&index, &row));
        let row2 = vec![Value::Int64(5)];
        assert!(!prepared_index_contains_null(&index, &row2));
        // int64 key
        let key = prepared_btree_index_key(&index, &row2).unwrap();
        assert_eq!(key, RuntimeBtreeKey::Int64(5));
        // encoded key single column
        let idx2 = PreparedBtreeIndex {
            name: "e".to_string(),
            column_indexes: vec![0],
            int64_key: false,
            uuid_key: false,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: false,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        let row3 = vec![Value::Text("x".to_string())];
        let key2 = prepared_btree_index_key(&idx2, &row3).unwrap();
        match key2 {
            RuntimeBtreeKey::Encoded(bytes) => assert!(!bytes.is_empty()),
            _ => panic!("expected encoded"),
        }
        // multi column encoded
        let idx3 = PreparedBtreeIndex {
            name: "m".to_string(),
            column_indexes: vec![0, 1],
            int64_key: false,
            uuid_key: false,
            has_covering_payload: false,
            covering_payload_column_indexes: vec![],
            nullable: false,
            unique: false,
            composite_key_v2: false,
            predicate_expr: None,
        };
        let row4 = vec![Value::Text("a".to_string()), Value::Int64(2)];
        let key3 = prepared_btree_index_key(&idx3, &row4).unwrap();
        match key3 {
            RuntimeBtreeKey::Encoded(bytes) => assert!(!bytes.is_empty()),
            _ => panic!("expected encoded"),
        }
    }
}
