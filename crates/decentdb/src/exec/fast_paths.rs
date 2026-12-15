//! Schema-agnostic executor fast paths.

use super::*;
use std::collections::HashMap;
impl EngineRuntime {
    pub(crate) fn try_execute_left_join_status_aggregate_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        let Some(plan) = self.analyze_left_join_status_aggregate_query(query, params)? else {
            return Ok(None);
        };
        let Some(parent_source) = self.visible_table_row_source(plan.parent_table_name) else {
            return Ok(None);
        };
        let Some(child_source) = self.visible_table_row_source(plan.child_table_name) else {
            return Ok(None);
        };

        let bounded_order = plan
            .order_by
            .as_deref()
            .zip(plan.limit)
            .filter(|(_, _)| plan.offset == 0);
        let child_index_keys =
            plan.child_index_name
                .as_deref()
                .and_then(|index_name| match self.index(index_name) {
                    Some(RuntimeIndex::Btree { keys, .. }) => Some(keys),
                    _ => None,
                });

        if let Some(keys) = child_index_keys {
            let mut rows = Vec::new();
            for parent_row in parent_source.rows() {
                let parent_row = parent_row?;
                let parent_values = parent_row.values();
                let Some(join_value) = parent_values.get(plan.parent_join_index) else {
                    return Err(DbError::internal("parent join row is shorter than schema"));
                };

                let mut counts = LeftJoinStatusCounts::default();
                if !matches!(join_value, Value::Null) {
                    let child_row_ids = keys.row_ids_for_value_set(join_value)?;
                    match child_row_ids {
                        RuntimeRowIdSet::Empty => {}
                        RuntimeRowIdSet::Single(child_row_id) => {
                            let Some(child_row) = child_source.row_by_id(child_row_id)? else {
                                return Err(DbError::internal(
                                    "child index referenced missing row id",
                                ));
                            };
                            add_status_aggregate_child_row(&mut counts, child_row.values(), &plan)?;
                        }
                        RuntimeRowIdSet::Contiguous { start, len } => {
                            for child_row_id in contiguous_row_ids(start, len) {
                                let Some(child_row) = child_source.row_by_id(child_row_id)? else {
                                    return Err(DbError::internal(
                                        "child index referenced missing row id",
                                    ));
                                };
                                add_status_aggregate_child_row(
                                    &mut counts,
                                    child_row.values(),
                                    &plan,
                                )?;
                            }
                        }
                        RuntimeRowIdSet::Many(row_ids) => {
                            for child_row_id in row_ids {
                                let Some(child_row) = child_source.row_by_id(*child_row_id)? else {
                                    return Err(DbError::internal(
                                        "child index referenced missing row id",
                                    ));
                                };
                                add_status_aggregate_child_row(
                                    &mut counts,
                                    child_row.values(),
                                    &plan,
                                )?;
                            }
                        }
                        RuntimeRowIdSet::Owned(row_ids) => {
                            for child_row_id in row_ids {
                                let Some(child_row) = child_source.row_by_id(child_row_id)? else {
                                    return Err(DbError::internal(
                                        "child index referenced missing row id",
                                    ));
                                };
                                add_status_aggregate_child_row(
                                    &mut counts,
                                    child_row.values(),
                                    &plan,
                                )?;
                            }
                        }
                    }
                }

                let mut output = Vec::with_capacity(plan.group_column_indexes.len() + 5);
                for index in &plan.group_column_indexes {
                    output.push(parent_values[*index].clone());
                }
                output.push(Value::Int64(counts.open_count));
                output.push(Value::Int64(counts.in_progress_count));
                output.push(Value::Int64(counts.resolved_count));
                output.push(Value::Int64(counts.closed_count));
                output.push(Value::Int64(counts.total_count));
                let row = QueryRow::new(output);

                if let Some((order_by, limit)) = bounded_order {
                    push_bounded_projection_ordered_query_row(
                        Some(self),
                        &mut rows,
                        row,
                        order_by,
                        limit,
                    )?;
                } else {
                    rows.push(row);
                }
            }

            if let Some((order_by, _)) = bounded_order {
                sort_query_rows_by_projection_order(Some(self), &mut rows, order_by)?;
                return Ok(Some(QueryResult::with_rows(plan.column_names, rows)));
            }

            return Ok(Some(apply_simple_projection_postprocessing_with_order(
                Some(self),
                rows,
                plan.column_names,
                plan.order_by.as_deref(),
                plan.limit,
                plan.offset,
            )?));
        }

        let mut counts_by_join_key = HashMap::<Vec<u8>, LeftJoinStatusCounts>::new();
        for child_row in child_source.rows() {
            let child_row = child_row?;
            let child_values = child_row.values();
            let Some(child_join_value) = child_values.get(plan.child_join_index) else {
                return Err(DbError::internal("child join row is shorter than schema"));
            };
            if matches!(child_join_value, Value::Null) {
                continue;
            }
            let Some(child_status) = child_values.get(plan.child_status_index) else {
                return Err(DbError::internal("child join row is shorter than schema"));
            };
            let Some(child_id) = child_values.get(plan.child_id_index) else {
                return Err(DbError::internal("child join row is shorter than schema"));
            };
            counts_by_join_key
                .entry(row_identity(std::slice::from_ref(child_join_value))?)
                .or_default()
                .add_child(child_status, child_id)?;
        }

        let mut rows = Vec::new();
        for parent_row in parent_source.rows() {
            let parent_row = parent_row?;
            let parent_values = parent_row.values();
            let Some(join_value) = parent_values.get(plan.parent_join_index) else {
                return Err(DbError::internal("parent join row is shorter than schema"));
            };

            let counts = if matches!(join_value, Value::Null) {
                LeftJoinStatusCounts::default()
            } else {
                counts_by_join_key
                    .get(&row_identity(std::slice::from_ref(join_value))?)
                    .copied()
                    .unwrap_or_default()
            };

            let mut output = Vec::with_capacity(plan.group_column_indexes.len() + 5);
            for index in &plan.group_column_indexes {
                output.push(parent_values[*index].clone());
            }
            output.push(Value::Int64(counts.open_count));
            output.push(Value::Int64(counts.in_progress_count));
            output.push(Value::Int64(counts.resolved_count));
            output.push(Value::Int64(counts.closed_count));
            output.push(Value::Int64(counts.total_count));
            let row = QueryRow::new(output);

            if let Some((order_by, limit)) = bounded_order {
                push_bounded_projection_ordered_query_row(
                    Some(self),
                    &mut rows,
                    row,
                    order_by,
                    limit,
                )?;
            } else {
                rows.push(row);
            }
        }

        if let Some((order_by, _)) = bounded_order {
            sort_query_rows_by_projection_order(Some(self), &mut rows, order_by)?;
            return Ok(Some(QueryResult::with_rows(plan.column_names, rows)));
        }

        Ok(Some(apply_simple_projection_postprocessing_with_order(
            Some(self),
            rows,
            plan.column_names,
            plan.order_by.as_deref(),
            plan.limit,
            plan.offset,
        )?))
    }
    pub(crate) fn analyze_left_join_aggregate_query<'a>(
        &'a self,
        query: &'a Query,
        params: &[Value],
    ) -> Result<Option<LeftJoinAggregatePlan<'a>>> {
        if !query.ctes.is_empty() || query.recursive {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.distinct
            || !select.distinct_on.is_empty()
            || select.filter.is_some()
            || select.having.is_some()
            || select.group_by.is_empty()
            || select.from.len() != 1
        {
            return Ok(None);
        }
        let FromItem::Join {
            left,
            right,
            kind,
            constraint,
        } = &select.from[0]
        else {
            return Ok(None);
        };
        let include_empty_parent = match kind {
            JoinKind::Left => true,
            JoinKind::Inner => false,
            _ => return Ok(None),
        };
        let (left_name, left_alias) = match &**left {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        let (right_name, right_alias) = match &**right {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        if self
            .visible_view(left_name, NameResolutionScope::Session)
            .is_some()
            || self
                .visible_view(right_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(left_name)
            || self.visible_table_is_temporary(right_name)
        {
            return Ok(None);
        }
        let Some(left_schema) = self.table_schema(left_name) else {
            return Ok(None);
        };
        let Some(right_schema) = self.table_schema(right_name) else {
            return Ok(None);
        };
        if !generated_columns_are_stored(left_schema) || !generated_columns_are_stored(right_schema)
        {
            return Ok(None);
        }
        let left_binding = TableBindingRef {
            name: left_name,
            alias: left_alias,
        };
        let right_binding = TableBindingRef {
            name: right_name,
            alias: right_alias,
        };
        let left_group_indexes =
            indexed_join_group_column_indexes(&select.group_by, left_binding, left_schema);
        let right_group_indexes =
            indexed_join_group_column_indexes(&select.group_by, right_binding, right_schema);
        let (parent_name, parent_binding, parent_schema, child_name, child_binding, child_schema) =
            match (left_group_indexes, right_group_indexes) {
                (Some(_group_column_indexes), None) => (
                    left_name,
                    left_binding,
                    left_schema,
                    right_name,
                    right_binding,
                    right_schema,
                ),
                (None, Some(_group_column_indexes)) if !include_empty_parent => (
                    right_name,
                    right_binding,
                    right_schema,
                    left_name,
                    left_binding,
                    left_schema,
                ),
                _ => return Ok(None),
            };

        let group_column_indexes =
            indexed_join_group_column_indexes(&select.group_by, parent_binding, parent_schema)
                .ok_or_else(|| DbError::internal("group column indexes mismatch"))?;
        if !group_by_determines_parent_row(
            &group_column_indexes,
            parent_schema,
            self.catalog.as_ref(),
        ) {
            return Ok(None);
        }

        let num_group_cols = select.group_by.len();
        if select.projection.len() <= num_group_cols {
            return Ok(None);
        }

        for projection_item in select
            .projection
            .iter()
            .take(num_group_cols)
            .zip(&select.group_by)
        {
            let (projection_item, group_expr) = projection_item;
            let SelectItem::Expr {
                expr: projection_expr,
                ..
            } = projection_item
            else {
                return Ok(None);
            };
            if !grouped_projection_expr_matches_group_expr(
                projection_expr,
                group_expr,
                parent_binding,
            ) {
                return Ok(None);
            }
        }

        let mut aggregate_kinds = Vec::with_capacity(select.projection.len() - num_group_cols);
        for projection_item in select.projection.iter().skip(num_group_cols) {
            let SelectItem::Expr { expr, .. } = projection_item else {
                return Ok(None);
            };
            let Some(kind) = classify_indexed_join_aggregate(expr, child_binding, child_schema)
            else {
                return Ok(None);
            };
            aggregate_kinds.push(kind);
        }

        let mut column_names = Vec::with_capacity(select.projection.len());
        for (index, projection_item) in select.projection.iter().enumerate() {
            let SelectItem::Expr { expr, alias } = projection_item else {
                return Ok(None);
            };
            column_names.push(
                alias
                    .clone()
                    .unwrap_or_else(|| infer_expr_name(expr, index + 1)),
            );
        }

        let Some(join_equalities) = simple_indexed_join_constraint_equalities(
            constraint,
            left_binding,
            right_binding,
            left_schema,
            right_schema,
        ) else {
            return Ok(None);
        };
        let Some((left_join_columns, right_join_columns)) =
            orient_join_equalities(&join_equalities, left_binding, right_binding)
        else {
            return Ok(None);
        };
        if left_join_columns.len() != 1 || right_join_columns.len() != 1 {
            return Ok(None);
        }

        let (parent_join_column, child_join_column) = if identifiers_equal(parent_name, left_name) {
            (left_join_columns[0], right_join_columns[0])
        } else {
            (right_join_columns[0], left_join_columns[0])
        };

        let parent_join_index = parent_schema
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, parent_join_column))
            .ok_or_else(|| {
                DbError::internal(format!(
                    "join column {}.{} not found",
                    parent_name, parent_join_column
                ))
            })?;
        let child_join_index = child_schema
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, child_join_column))
            .ok_or_else(|| {
                DbError::internal(format!(
                    "join column {}.{} not found",
                    child_name, child_join_column
                ))
            })?;

        let child_index_name = self
            .single_column_btree_index(child_name, child_join_column)
            .map(|index| index.name.clone());

        let order_by = projection_order_by_plan(&query.order_by, &select.projection);
        if !query.order_by.is_empty() && order_by.is_none() {
            return Ok(None);
        }

        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX));
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);

        Ok(Some(LeftJoinAggregatePlan {
            parent_table_name: parent_name,
            parent_join_index,
            child_table_name: child_name,
            child_join_index,
            child_index_name,
            group_column_indexes,
            aggregate_kinds,
            column_names,
            order_by,
            limit,
            offset,
            include_empty_parent,
        }))
    }
    fn analyze_left_join_status_aggregate_query<'a>(
        &'a self,
        query: &'a Query,
        params: &[Value],
    ) -> Result<Option<LeftJoinStatusAggregatePlan<'a>>> {
        if !query.ctes.is_empty() || query.recursive {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.distinct
            || !select.distinct_on.is_empty()
            || query.order_by.len() > 2
            || select.filter.is_some()
            || select.having.is_some()
            || select.group_by.len() != 2
            || select.projection.len() != 7
            || select.from.len() != 1
        {
            return Ok(None);
        }

        let FromItem::Join {
            left,
            right,
            kind,
            constraint,
        } = &select.from[0]
        else {
            return Ok(None);
        };
        if !matches!(kind, JoinKind::Left) {
            return Ok(None);
        }

        let (left_name, left_alias) = match &**left {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        let (right_name, right_alias) = match &**right {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        if self
            .visible_view(left_name, NameResolutionScope::Session)
            .is_some()
            || self
                .visible_view(right_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(left_name)
            || self.visible_table_is_temporary(right_name)
        {
            return Ok(None);
        }
        let Some(left_schema) = self.table_schema(left_name) else {
            return Ok(None);
        };
        let Some(right_schema) = self.table_schema(right_name) else {
            return Ok(None);
        };
        if !generated_columns_are_stored(left_schema) || !generated_columns_are_stored(right_schema)
        {
            return Ok(None);
        }

        let left_binding = TableBindingRef {
            name: left_name,
            alias: left_alias,
        };
        let right_binding = TableBindingRef {
            name: right_name,
            alias: right_alias,
        };
        let left_group_indexes =
            indexed_join_group_column_indexes(&select.group_by, left_binding, left_schema);
        let right_group_indexes =
            indexed_join_group_column_indexes(&select.group_by, right_binding, right_schema);
        let (
            parent_name,
            parent_alias,
            parent_schema,
            child_name,
            child_alias,
            child_schema,
            group_column_indexes,
        ) = match (left_group_indexes, right_group_indexes) {
            (Some(group_column_indexes), None) => (
                left_name,
                left_alias,
                left_schema,
                right_name,
                right_alias,
                right_schema,
                group_column_indexes,
            ),
            _ => return Ok(None),
        };
        if !group_by_determines_parent_row(
            &group_column_indexes,
            parent_schema,
            self.catalog.as_ref(),
        ) {
            return Ok(None);
        }

        let parent_binding = TableBindingRef {
            name: parent_name,
            alias: parent_alias,
        };
        let child_binding = TableBindingRef {
            name: child_name,
            alias: child_alias,
        };

        for (projection_item, group_expr) in select
            .projection
            .iter()
            .take(select.group_by.len())
            .zip(&select.group_by)
        {
            let SelectItem::Expr {
                expr: projection_expr,
                ..
            } = projection_item
            else {
                return Ok(None);
            };
            if !grouped_projection_expr_matches_group_expr(
                projection_expr,
                group_expr,
                parent_binding,
            ) {
                return Ok(None);
            }
        }

        let SelectItem::Expr {
            expr: open_expr, ..
        } = &select.projection[2]
        else {
            return Ok(None);
        };
        let SelectItem::Expr {
            expr: in_progress_expr,
            ..
        } = &select.projection[3]
        else {
            return Ok(None);
        };
        let SelectItem::Expr {
            expr: resolved_expr,
            ..
        } = &select.projection[4]
        else {
            return Ok(None);
        };
        let SelectItem::Expr {
            expr: closed_expr, ..
        } = &select.projection[5]
        else {
            return Ok(None);
        };
        let SelectItem::Expr {
            expr: count_expr, ..
        } = &select.projection[6]
        else {
            return Ok(None);
        };

        if !aggregate_matches_status_case_sum(open_expr, "sum", child_binding, "status", "open")
            || !aggregate_matches_status_case_sum(
                in_progress_expr,
                "sum",
                child_binding,
                "status",
                "in_progress",
            )
            || !aggregate_matches_status_case_sum(
                resolved_expr,
                "sum",
                child_binding,
                "status",
                "resolved",
            )
            || !aggregate_matches_status_case_sum(
                closed_expr,
                "sum",
                child_binding,
                "status",
                "closed",
            )
            || !aggregate_matches_single_binding_column(count_expr, "count", child_binding, "id")
        {
            return Ok(None);
        }

        let mut column_names = Vec::with_capacity(select.projection.len());
        for (index, projection_item) in select.projection.iter().enumerate() {
            let SelectItem::Expr { expr, alias } = projection_item else {
                return Ok(None);
            };
            column_names.push(
                alias
                    .clone()
                    .unwrap_or_else(|| infer_expr_name(expr, index + 1)),
            );
        }

        let Some(join_equalities) = simple_indexed_join_constraint_equalities(
            constraint,
            left_binding,
            right_binding,
            left_schema,
            right_schema,
        ) else {
            return Ok(None);
        };
        let Some((left_join_columns, right_join_columns)) =
            orient_join_equalities(&join_equalities, left_binding, right_binding)
        else {
            return Ok(None);
        };
        if left_join_columns.len() != 1 || right_join_columns.len() != 1 {
            return Ok(None);
        }

        let (parent_join_column, child_join_column) = if identifiers_equal(parent_name, left_name) {
            (left_join_columns[0], right_join_columns[0])
        } else {
            (right_join_columns[0], left_join_columns[0])
        };

        let parent_join_index = parent_schema
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, parent_join_column))
            .ok_or_else(|| {
                DbError::internal(format!(
                    "join column {}.{} not found",
                    parent_name, parent_join_column
                ))
            })?;
        let child_join_index = child_schema
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, child_join_column))
            .ok_or_else(|| {
                DbError::internal(format!(
                    "join column {}.{} not found",
                    child_name, child_join_column
                ))
            })?;

        let child_status_index = schema_column_index(child_schema, "status").ok_or_else(|| {
            DbError::internal(format!(
                "column status not found in child table {}",
                child_name
            ))
        })?;
        let child_id_index = schema_column_index(child_schema, "id").ok_or_else(|| {
            DbError::internal(format!("column id not found in child table {}", child_name))
        })?;
        let child_index_name = self
            .single_column_btree_index(child_name, child_join_column)
            .map(|index| index.name.clone());

        let order_by = projection_order_by_plan(&query.order_by, &select.projection);
        if !query.order_by.is_empty() {
            let Some(order_by) = order_by.as_ref() else {
                return Ok(None);
            };
            if order_by.len() != 2
                || order_by[0].projection_index != 6
                || !order_by[0].descending
                || order_by[0].nulls_first.is_some()
                || order_by[1].projection_index != 0
                || order_by[1].descending
                || order_by[1].nulls_first.is_some()
            {
                return Ok(None);
            }
        }

        if child_schema.columns[child_status_index].column_type != crate::catalog::ColumnType::Text
        {
            return Ok(None);
        }

        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX));
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);

        Ok(Some(LeftJoinStatusAggregatePlan {
            parent_table_name: parent_name,
            parent_join_index,
            child_table_name: child_name,
            child_join_index,
            child_status_index,
            child_id_index,
            child_index_name,
            group_column_indexes,
            column_names,
            order_by,
            limit,
            offset,
        }))
    }
    pub(crate) fn try_execute_indexed_join_grouped_count_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        let Some(plan) = self.analyze_indexed_join_grouped_count_query(query, params)? else {
            return Ok(None);
        };
        let Some(parent_source) = self.visible_table_row_source(plan.parent_table_name) else {
            return Ok(None);
        };
        let Some(RuntimeIndex::Btree { keys, .. }) = self.index(&plan.child_index_name) else {
            return Ok(None);
        };
        let child_source = self
            .catalog
            .index(&plan.child_index_name)
            .and_then(|index| self.visible_table_row_source(&index.table_name));
        let parent_table = self.table_schema(plan.parent_table_name).ok_or_else(|| {
            DbError::internal(format!(
                "table {} not found for indexed grouped join count",
                plan.parent_table_name
            ))
        })?;
        let parent_join_index = parent_table
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, plan.parent_join_column))
            .ok_or_else(|| {
                DbError::internal(format!(
                    "join column {}.{} not found",
                    plan.parent_table_name, plan.parent_join_column
                ))
            })?;

        let bounded_order = plan
            .order_by
            .as_deref()
            .zip(plan.limit)
            .filter(|(_, _)| plan.offset == 0);
        let scalar_count_top_n_limit = plan.scalar_count_top_n_limit();
        let mut scalar_count_top_n_rows: Vec<(i64, QueryRow)> = Vec::new();
        let mut rows = Vec::new();
        for parent_row in parent_source.rows() {
            let parent_row = parent_row?;
            let parent_values = parent_row.values();
            let Some(join_value) = parent_values.get(parent_join_index) else {
                return Err(DbError::internal("parent join row is shorter than schema"));
            };
            if matches!(join_value, Value::Null) {
                continue;
            }
            let child_row_ids = keys.row_ids_for_value_set(join_value)?;
            let child_count = if let Some(child_source) = child_source {
                visible_row_id_set_count(child_source, child_row_ids)?
            } else {
                child_row_ids.len()
            };
            if child_count == 0 {
                continue;
            }
            let child_count = i64::try_from(child_count).map_err(|_| {
                DbError::sql(format!(
                    "join count for table {} exceeds INT64 limits",
                    plan.parent_table_name
                ))
            })?;

            let scalar_count_top_n_slot = if let Some(limit) = scalar_count_top_n_limit {
                if limit == 0 {
                    continue;
                }
                if scalar_count_top_n_rows.len() < limit {
                    Some(scalar_count_top_n_rows.len())
                } else {
                    let mut worst_index = 0;
                    for index in 1..scalar_count_top_n_rows.len() {
                        if scalar_count_top_n_rows[index].0 < scalar_count_top_n_rows[worst_index].0
                        {
                            worst_index = index;
                        }
                    }
                    if child_count <= scalar_count_top_n_rows[worst_index].0 {
                        continue;
                    }
                    Some(worst_index)
                }
            } else {
                None
            };

            let mut output = Vec::with_capacity(plan.group_column_indexes.len() + 1);
            for index in &plan.group_column_indexes {
                output.push(parent_values[*index].clone());
            }
            output.push(Value::Int64(child_count));
            let row = QueryRow::new(output);
            if let Some(slot) = scalar_count_top_n_slot {
                if slot == scalar_count_top_n_rows.len() {
                    scalar_count_top_n_rows.push((child_count, row));
                } else {
                    scalar_count_top_n_rows[slot] = (child_count, row);
                }
            } else if let Some((order_by, limit)) = bounded_order {
                push_bounded_projection_ordered_query_row(
                    Some(self),
                    &mut rows,
                    row,
                    order_by,
                    limit,
                )?;
            } else {
                rows.push(row);
            }
        }

        if scalar_count_top_n_limit.is_some() {
            scalar_count_top_n_rows.sort_by_key(|row| std::cmp::Reverse(row.0));
            let rows = scalar_count_top_n_rows
                .into_iter()
                .map(|(_, row)| row)
                .collect();
            return Ok(Some(QueryResult::with_rows(plan.column_names, rows)));
        }

        if let Some((order_by, _)) = bounded_order {
            sort_query_rows_by_projection_order(Some(self), &mut rows, order_by)?;
            return Ok(Some(QueryResult::with_rows(plan.column_names, rows)));
        }

        Ok(Some(apply_simple_projection_postprocessing_with_order(
            Some(self),
            rows,
            plan.column_names,
            plan.order_by.as_deref(),
            plan.limit,
            plan.offset,
        )?))
    }
    pub(crate) fn indexed_join_grouped_count_parent_table_name<'a>(
        &'a self,
        query: &'a Query,
        params: &[Value],
    ) -> Result<Option<&'a str>> {
        Ok(self
            .analyze_indexed_join_grouped_count_query(query, params)?
            .map(|plan| plan.parent_table_name))
    }
    pub(crate) fn analyze_indexed_join_grouped_count_query<'a>(
        &'a self,
        query: &'a Query,
        params: &[Value],
    ) -> Result<Option<IndexedJoinGroupedCountPlan<'a>>> {
        if !query.ctes.is_empty() || query.recursive {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.distinct
            || !select.distinct_on.is_empty()
            || select.filter.is_some()
            || select.having.is_some()
            || select.group_by.is_empty()
            || select.from.len() != 1
            || select.projection.len() != select.group_by.len() + 1
        {
            return Ok(None);
        }
        let FromItem::Join {
            left,
            right,
            kind,
            constraint,
        } = &select.from[0]
        else {
            return Ok(None);
        };
        if !matches!(kind, JoinKind::Inner) {
            return Ok(None);
        }
        let (left_name, left_alias) = match &**left {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        let (right_name, right_alias) = match &**right {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        if self
            .visible_view(left_name, NameResolutionScope::Session)
            .is_some()
            || self
                .visible_view(right_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(left_name)
            || self.visible_table_is_temporary(right_name)
        {
            return Ok(None);
        }
        let Some(left_schema) = self.table_schema(left_name) else {
            return Ok(None);
        };
        let Some(right_schema) = self.table_schema(right_name) else {
            return Ok(None);
        };
        if !generated_columns_are_stored(left_schema) || !generated_columns_are_stored(right_schema)
        {
            return Ok(None);
        }

        let left_binding = TableBindingRef {
            name: left_name,
            alias: left_alias,
        };
        let right_binding = TableBindingRef {
            name: right_name,
            alias: right_alias,
        };
        let left_group_indexes =
            indexed_join_group_column_indexes(&select.group_by, left_binding, left_schema);
        let right_group_indexes =
            indexed_join_group_column_indexes(&select.group_by, right_binding, right_schema);
        let (
            parent_name,
            parent_binding,
            parent_schema,
            child_name,
            child_binding,
            child_schema,
            group_column_indexes,
        ) = match (left_group_indexes, right_group_indexes) {
            (Some(group_column_indexes), None) => (
                left_name,
                left_binding,
                left_schema,
                right_name,
                right_binding,
                right_schema,
                group_column_indexes,
            ),
            (None, Some(group_column_indexes)) => (
                right_name,
                right_binding,
                right_schema,
                left_name,
                left_binding,
                left_schema,
                group_column_indexes,
            ),
            _ => return Ok(None),
        };
        if !group_by_determines_parent_row(
            &group_column_indexes,
            parent_schema,
            self.catalog.as_ref(),
        ) {
            return Ok(None);
        }

        let SelectItem::Expr {
            expr: count_expr,
            alias: count_alias,
        } = &select.projection[select.group_by.len()]
        else {
            return Ok(None);
        };
        if !indexed_join_grouped_count_is_safe(count_expr, child_binding, child_schema) {
            return Ok(None);
        }

        let mut column_names = Vec::with_capacity(select.projection.len());
        for (projection_item, group_expr) in select
            .projection
            .iter()
            .take(select.group_by.len())
            .zip(&select.group_by)
        {
            let SelectItem::Expr {
                expr: projection_expr,
                alias,
            } = projection_item
            else {
                return Ok(None);
            };
            if !grouped_projection_expr_matches_group_expr(
                projection_expr,
                group_expr,
                parent_binding,
            ) {
                return Ok(None);
            }
            column_names.push(
                alias
                    .clone()
                    .unwrap_or_else(|| infer_expr_name(projection_expr, column_names.len() + 1)),
            );
        }
        column_names.push(
            count_alias
                .clone()
                .unwrap_or_else(|| infer_expr_name(count_expr, select.group_by.len() + 1)),
        );

        let Some(join_equalities) = simple_indexed_join_constraint_equalities(
            constraint,
            left_binding,
            right_binding,
            left_schema,
            right_schema,
        ) else {
            return Ok(None);
        };
        let Some((parent_join_columns, child_join_columns)) =
            orient_join_equalities(&join_equalities, parent_binding, child_binding)
        else {
            return Ok(None);
        };
        if parent_join_columns.len() != 1 || child_join_columns.len() != 1 {
            return Ok(None);
        }
        let parent_join_column = parent_join_columns[0];
        let child_join_column = child_join_columns[0];
        if parent_schema
            .columns
            .iter()
            .all(|column| !identifiers_equal(&column.name, parent_join_column))
        {
            return Ok(None);
        }
        let Some(child_index_name) = self
            .catalog
            .indexes
            .values()
            .find(|index| {
                identifiers_equal(&index.table_name, child_name)
                    && index.fresh
                    && index.kind == IndexKind::Btree
                    && index.predicate_sql.is_none()
                    && index.columns.len() == 1
                    && index.columns[0].expression_sql.is_none()
                    && index.columns[0]
                        .column_name
                        .as_deref()
                        .is_some_and(|column| identifiers_equal(column, child_join_column))
            })
            .map(|index| index.name.clone())
        else {
            return Ok(None);
        };

        let order_by = projection_order_by_plan(&query.order_by, &select.projection);
        if !query.order_by.is_empty() && order_by.is_none() {
            return Ok(None);
        }
        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX));
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);

        Ok(Some(IndexedJoinGroupedCountPlan {
            parent_table_name: parent_name,
            parent_join_column,
            child_index_name,
            group_column_indexes,
            column_names,
            order_by,
            limit,
            offset,
        }))
    }
    pub(crate) fn try_execute_indexed_join_limit_projection_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        if query.recursive || !query.ctes.is_empty() || !query.order_by.is_empty() {
            return Ok(None);
        }
        let Some(limit_expr) = query.limit.as_ref() else {
            return Ok(None);
        };
        let ctes = BTreeMap::new();
        let limit_value = match simple_int64_constant_expr_value(limit_expr, params)? {
            Some(value) => value,
            None => self.eval_constant_i64(limit_expr, params, &ctes)?,
        };
        let limit = usize::try_from(limit_value.max(0)).unwrap_or(usize::MAX);
        let offset = query
            .offset
            .as_ref()
            .map(|expr| {
                simple_int64_constant_expr_value(expr, params)?
                    .map(Ok)
                    .unwrap_or_else(|| self.eval_constant_i64(expr, params, &ctes))
            })
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        self.try_execute_indexed_join_limit_projection_select(
            select,
            &select.projection,
            limit,
            offset,
        )
    }
    /// Executes `... FROM <join tree> ORDER BY <root indexed column> LIMIT n`
    /// by walking the root table's B-tree in order and probing the join, so
    /// only the rows needed for the limit are materialized.
    pub(crate) fn try_execute_ordered_join_limit_projection_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        if query_select_contains_fulltext_function(query) {
            return Ok(None);
        }
        if query.recursive || !query.ctes.is_empty() || query.order_by.len() != 1 {
            return Ok(None);
        }
        let Some(order_by) = query.order_by.first() else {
            return Ok(None);
        };
        if order_by.collation.is_some() {
            return Ok(None);
        }
        let Some(limit_expr) = query.limit.as_ref() else {
            return Ok(None);
        };
        let ctes = BTreeMap::new();
        let limit = usize::try_from(self.eval_constant_i64(limit_expr, params, &ctes)?.max(0))
            .unwrap_or(usize::MAX);
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &ctes))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.distinct
            || !select.distinct_on.is_empty()
            || !select.group_by.is_empty()
            || select.having.is_some()
            || projection_has_aggregate_items(&select.projection)
            || select.from.len() != 1
        {
            return Ok(None);
        }

        let Expr::Column {
            table: order_table,
            column: order_column,
        } = &order_by.expr
        else {
            return Ok(None);
        };

        let mut join_select = select.clone();
        join_select.filter = None;
        let Some(plan) = self.analyze_indexed_join_limit_projection_select(
            &join_select,
            &select.projection,
            limit,
            offset,
        )?
        else {
            return Ok(None);
        };
        let Some(root_table) = plan.tables.first() else {
            return Ok(None);
        };
        let root_binding = root_table.alias.as_deref().unwrap_or(root_table.name);
        if order_table.as_deref().is_some_and(|qualifier| {
            !identifiers_equal(qualifier, root_table.name)
                && !identifiers_equal(qualifier, root_binding)
        }) {
            return Ok(None);
        }
        let Some(root_schema) = self.table_schema(root_table.name) else {
            return Ok(None);
        };
        let Some(order_column_schema) = root_schema
            .columns
            .iter()
            .find(|column| identifiers_equal(&column.name, order_column))
        else {
            return Ok(None);
        };
        if !index_order_satisfies_nulls(
            order_by.descending,
            order_by.nulls_first,
            order_column_schema.nullable,
        ) {
            return Ok(None);
        }

        let root_binding_ref = TableBindingRef {
            name: root_table.name,
            alias: root_table.alias,
        };
        let root_filter_columns = if let Some(filter) = select.filter.as_ref() {
            if !expr_references_only_binding(filter, root_binding_ref) {
                return Ok(None);
            }
            let Some(root_columns) = indexed_join_table_eval_columns(&plan.tables[..1], self)
            else {
                return Ok(None);
            };
            Some(root_columns)
        } else {
            None
        };

        let Some(index) = self.ordered_view_root_btree_index(
            root_table.name,
            &order_column_schema.name,
            select.filter.as_ref(),
            root_binding,
        )?
        else {
            return Ok(None);
        };

        self.execute_ordered_indexed_join_limit_projection_plan(
            &plan,
            select.filter.as_ref(),
            root_filter_columns,
            &index.name,
            order_by.descending,
            params,
        )
        .map(Some)
    }
    pub(crate) fn try_execute_indexed_join_limit_projection_select(
        &self,
        select: &Select,
        projection: &[SelectItem],
        limit: usize,
        offset: usize,
    ) -> Result<Option<QueryResult>> {
        if limit == 0 {
            let column_names = projection
                .iter()
                .enumerate()
                .map(|(index, item)| match item {
                    SelectItem::Expr { expr, alias } => alias
                        .clone()
                        .unwrap_or_else(|| infer_expr_name(expr, index + 1)),
                    _ => format!("col{}", index + 1),
                })
                .collect();
            return Ok(Some(QueryResult::with_rows(column_names, Vec::new())));
        }
        // This path only handles unconditional join chains; filtered queries
        // are dispatched to the simple-indexed-join path, which applies the
        // filter while probing the driving table.
        if select.filter.is_some() {
            return Ok(None);
        }
        let Some(plan) =
            self.analyze_indexed_join_limit_projection_select(select, projection, limit, offset)?
        else {
            return Ok(None);
        };
        self.execute_indexed_join_limit_projection_plan(&plan)
            .map(Some)
    }
    pub(crate) fn analyze_indexed_join_limit_projection_select<'a>(
        &'a self,
        select: &'a Select,
        projection: &'a [SelectItem],
        limit: usize,
        offset: usize,
    ) -> Result<Option<IndexedJoinLimitPlan<'a>>> {
        if select.distinct
            || !select.distinct_on.is_empty()
            || !select.group_by.is_empty()
            || select.having.is_some()
            || projection_has_aggregate_items(projection)
            || select.from.len() != 1
        {
            return Ok(None);
        }
        let mut tables = Vec::new();
        let mut constraints = Vec::new();
        if !flatten_left_deep_inner_join_tables(&select.from[0], &mut tables, &mut constraints) {
            return Ok(None);
        }
        if !(2..=9).contains(&tables.len()) || constraints.len() + 1 != tables.len() {
            return Ok(None);
        }
        let driving_filter = match select.filter.as_ref() {
            None => None,
            Some(filter) => {
                let mut conjuncts = Vec::new();
                crate::planner::flatten_conjuncts_for_driving_filter(filter, &mut conjuncts);
                if conjuncts.len() != 1 {
                    return Ok(None);
                }
                let conjunct = conjuncts[0];
                let Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } = conjunct
                else {
                    return Ok(None);
                };
                let (column_expr, value_expr) = match (left.as_ref(), right.as_ref()) {
                    (Expr::Column { .. }, value)
                        if crate::planner::is_constant_lookup_expr(value) =>
                    {
                        (left.as_ref(), value)
                    }
                    (value, Expr::Column { .. })
                        if crate::planner::is_constant_lookup_expr(value) =>
                    {
                        (right.as_ref(), value)
                    }
                    _ => return Ok(None),
                };
                let Expr::Column {
                    table: column_table,
                    column,
                } = column_expr
                else {
                    return Ok(None);
                };
                let root = &tables[0];
                let root_binding = root.alias.as_deref().unwrap_or(root.name);
                if column_table.as_deref().is_some_and(|qualifier| {
                    !identifiers_equal(qualifier, root.name)
                        && !identifiers_equal(qualifier, root_binding)
                }) {
                    return Ok(None);
                }
                let Some(schema) = self.table_schema(root.name) else {
                    return Ok(None);
                };
                let Some(column_index) = schema_column_index(schema, column) else {
                    return Ok(None);
                };
                let has_index = self.catalog.indexes.values().any(|index| {
                    identifiers_equal(&index.table_name, root.name)
                        && index.fresh
                        && index.kind == IndexKind::Btree
                        && index.predicate_sql.is_none()
                        && index.columns.len() == 1
                        && index.columns[0].expression_sql.is_none()
                        && index.columns[0]
                            .column_name
                            .as_deref()
                            .is_some_and(|indexed| identifiers_equal(indexed, column))
                });
                if !has_index {
                    return Ok(None);
                }
                Some(IndexedJoinDrivingFilter {
                    column_index,
                    value_expr: value_expr.clone(),
                })
            }
        };
        for table in &tables {
            if self
                .visible_view(table.name, NameResolutionScope::Session)
                .is_some()
                || self.visible_table_is_temporary(table.name)
            {
                return Ok(None);
            }
            let Some(schema) = self.table_schema(table.name) else {
                return Ok(None);
            };
            if !generated_columns_are_stored(schema)
                || self.visible_table_row_source(table.name).is_none()
            {
                return Ok(None);
            }
        }

        let mut steps = Vec::with_capacity(constraints.len());
        for (right_table_index, constraint) in
            constraints.iter().enumerate().map(|(i, c)| (i + 1, c))
        {
            let Some(step) = self.indexed_join_limit_step_for_constraint(
                &tables,
                right_table_index,
                constraint,
            )?
            else {
                return Ok(None);
            };
            steps.push(step);
        }

        let mut projections = Vec::with_capacity(projection.len());
        for (index, item) in projection.iter().enumerate() {
            let SelectItem::Expr { expr, alias } = item else {
                return Ok(None);
            };
            let Some((table_index, column_index)) =
                indexed_join_limit_projection_column(expr, &tables, self)
            else {
                return Ok(None);
            };
            projections.push(IndexedJoinLimitProjection {
                table_index,
                column_index,
                column_name: alias
                    .clone()
                    .unwrap_or_else(|| infer_expr_name(expr, index + 1)),
            });
        }

        Ok(Some(IndexedJoinLimitPlan {
            tables,
            steps,
            projections,
            limit,
            offset,
            driving_filter,
        }))
    }
    fn indexed_join_limit_step_for_constraint(
        &self,
        tables: &[IndexedJoinLimitTablePlan<'_>],
        right_table_index: usize,
        constraint: &JoinConstraint,
    ) -> Result<Option<IndexedJoinLimitStep>> {
        let JoinConstraint::On(on) = constraint else {
            return Ok(None);
        };
        let Some(equalities) = simple_join_equalities(on) else {
            return Ok(None);
        };
        if equalities.len() != 1 {
            return Ok(None);
        }
        let right_table = tables[right_table_index];
        let right_binding = TableBindingRef {
            name: right_table.name,
            alias: right_table.alias,
        };
        let (left_ref, right_ref) = equalities[0];
        let (previous_ref, right_ref) = if matches_table_binding(right_binding, right_ref.table) {
            (left_ref, right_ref)
        } else if matches_table_binding(right_binding, left_ref.table) {
            (right_ref, left_ref)
        } else {
            return Ok(None);
        };

        let Some(previous_table_index) = (0..right_table_index).find(|index| {
            let table = tables[*index];
            matches_table_binding(
                TableBindingRef {
                    name: table.name,
                    alias: table.alias,
                },
                previous_ref.table,
            )
        }) else {
            return Ok(None);
        };
        let previous_schema = self
            .table_schema(tables[previous_table_index].name)
            .ok_or_else(|| DbError::internal("indexed join previous table missing"))?;
        let right_schema = self
            .table_schema(right_table.name)
            .ok_or_else(|| DbError::internal("indexed join right table missing"))?;
        let Some(previous_column_index) = schema_column_index(previous_schema, previous_ref.column)
        else {
            return Ok(None);
        };
        let Some(right_column_index) = schema_column_index(right_schema, right_ref.column) else {
            return Ok(None);
        };
        if !timestamp_key_types_match(
            previous_schema.columns[previous_column_index].column_type,
            right_schema.columns[right_column_index].column_type,
        ) {
            return Ok(None);
        }
        if crate::exec::dml::row_id_alias_column_name(right_schema)
            .is_some_and(|column| identifiers_equal(column, right_ref.column))
        {
            let _ = right_column_index;
            return Ok(Some(IndexedJoinLimitStep {
                previous_table_index,
                previous_column_index,
                right_index_name: None,
            }));
        }
        let Some(index) = self.catalog.indexes.values().find(|index| {
            identifiers_equal(&index.table_name, right_table.name)
                && index.fresh
                && index.kind == IndexKind::Btree
                && index.predicate_sql.is_none()
                && index.columns.len() == 1
                && index.columns[0].expression_sql.is_none()
                && index.columns[0]
                    .column_name
                    .as_deref()
                    .is_some_and(|column| identifiers_equal(column, right_ref.column))
        }) else {
            let _ = right_column_index;
            return Ok(None);
        };
        let _ = right_column_index;
        Ok(Some(IndexedJoinLimitStep {
            previous_table_index,
            previous_column_index,
            right_index_name: Some(index.name.clone()),
        }))
    }
    pub(crate) fn ordered_view_root_btree_index(
        &self,
        table_name: &str,
        column_name: &str,
        root_filter: Option<&Expr>,
        root_binding: &str,
    ) -> Result<Option<&IndexSchema>> {
        let mut full_index = None;
        for index in self.catalog.indexes.values() {
            if !single_plain_btree_index_matches_column(index, table_name, column_name) {
                continue;
            }
            let Some(predicate_sql) = index.predicate_sql.as_deref() else {
                if full_index.is_none() {
                    full_index = Some(index);
                }
                continue;
            };
            let Some(root_filter) = root_filter else {
                continue;
            };
            let predicate = crate::sql::parser::parse_expression_sql(predicate_sql)?;
            if filter_contains_partial_index_predicate(root_filter, &predicate, root_binding) {
                return Ok(Some(index));
            }
        }
        Ok(full_index)
    }
    pub(crate) fn try_execute_three_table_indexed_join_projection_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        if query.recursive || !query.ctes.is_empty() {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.from.len() != 1 {
            return Ok(None);
        }
        let mut tables = Vec::new();
        let mut constraints = Vec::new();
        if !flatten_left_deep_inner_join_tables(&select.from[0], &mut tables, &mut constraints)
            || !(3..=9).contains(&tables.len())
            || constraints.len() + 1 != tables.len()
        {
            return Ok(None);
        }
        let natural_order = if query.order_by.is_empty() || tables.len() != 3 {
            None
        } else {
            self.three_table_join_natural_order(query, &tables)
        };
        let order_by = if query.order_by.is_empty() || natural_order.is_some() {
            None
        } else {
            let Some(order_by) = projection_order_by_plan(&query.order_by, &select.projection)
            else {
                return Ok(None);
            };
            Some(order_by)
        };
        let Some(plan) = self.analyze_indexed_join_limit_projection_select(
            select,
            &select.projection,
            usize::MAX,
            0,
        )?
        else {
            return Ok(None);
        };
        if plan.tables.len() != tables.len() {
            return Ok(None);
        }

        let mut rows = self.execute_indexed_join_projection_rows(
            &plan,
            natural_order.is_some(),
            natural_order.flatten(),
            params,
        )?;
        if let Some(order_by) = order_by.as_deref() {
            sort_query_rows_by_projection_order(Some(self), &mut rows, order_by)?;
        }

        let ctes = BTreeMap::new();
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &ctes))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);
        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &ctes))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX));
        if offset > 0 || limit.is_some() {
            rows = rows
                .into_iter()
                .skip(offset)
                .take(limit.unwrap_or(usize::MAX))
                .collect();
        }
        Ok(Some(QueryResult::with_rows(
            plan.projections
                .iter()
                .map(|projection| projection.column_name.clone())
                .collect(),
            rows,
        )))
    }
    fn three_table_join_natural_order(
        &self,
        query: &Query,
        tables: &[IndexedJoinLimitTablePlan<'_>],
    ) -> Option<Option<usize>> {
        if !(1..=2).contains(&query.order_by.len()) {
            return None;
        }
        if query.order_by.iter().any(|order| {
            order.descending || order.nulls_first.is_some() || order.collation.is_some()
        }) {
            return None;
        }
        let first_schema = self.table_schema(tables[0].name)?;
        let first_rowid_column = crate::exec::dml::row_id_alias_column_name(first_schema)?;
        let Expr::Column {
            table: first_table,
            column: first_column,
        } = &query.order_by[0].expr
        else {
            return None;
        };
        if !matches_table_binding(
            TableBindingRef {
                name: tables[0].name,
                alias: tables[0].alias,
            },
            first_table.as_deref(),
        ) || !identifiers_equal(first_column, first_rowid_column)
        {
            return None;
        }
        if query.order_by.len() == 1 {
            return Some(None);
        }

        let second_schema = self.table_schema(tables[1].name)?;
        let Expr::Column {
            table: second_table,
            column: second_column,
        } = &query.order_by[1].expr
        else {
            return None;
        };
        if !matches_table_binding(
            TableBindingRef {
                name: tables[1].name,
                alias: tables[1].alias,
            },
            second_table.as_deref(),
        ) {
            return None;
        }
        schema_column_index(second_schema, second_column).map(Some)
    }
    pub(crate) fn try_execute_base_table_join(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        let Some(plan) = self.analyze_base_table_join_query(query) else {
            return Ok(None);
        };
        let Some(left_source) = self.visible_table_row_source(plan.left_name) else {
            return Ok(None);
        };
        let Some(right_source) = self.visible_table_row_source(plan.right_name) else {
            return Ok(None);
        };
        Ok(Some(self.execute_base_table_join_from_sources(
            left_source,
            right_source,
            &plan,
            params,
        )?))
    }
    fn analyze_base_table_join_query<'a>(
        &'a self,
        query: &'a Query,
    ) -> Option<BaseTableJoinPlan<'a>> {
        if !query.ctes.is_empty() || query.recursive {
            return None;
        }
        let QueryBody::Select(select) = &query.body else {
            return None;
        };
        if !select.group_by.is_empty()
            || select.having.is_some()
            || projection_has_aggregate_items(&select.projection)
        {
            return None;
        }
        if select.from.len() != 1 {
            return None;
        }
        let FromItem::Join {
            left,
            right,
            kind,
            constraint,
        } = &select.from[0]
        else {
            return None;
        };
        if !matches!(
            kind,
            JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full
        ) {
            return None;
        }
        let (left_name, left_alias_opt, left_alias) = match &**left {
            FromItem::Table { name, alias } => (name, alias, alias.as_deref()),
            _ => return None,
        };
        let (right_name, right_alias_opt, right_alias) = match &**right {
            FromItem::Table { name, alias } => (name, alias, alias.as_deref()),
            _ => return None,
        };
        if self
            .visible_view(left_name, NameResolutionScope::Session)
            .is_some()
            || self
                .visible_view(right_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(left_name)
            || self.visible_table_is_temporary(right_name)
        {
            return None;
        }
        let (Some(left_schema), Some(right_schema)) =
            (self.table_schema(left_name), self.table_schema(right_name))
        else {
            return None;
        };
        let left_binding = TableBindingRef {
            name: left_name,
            alias: left_alias_opt,
        };
        let right_binding = TableBindingRef {
            name: right_name,
            alias: right_alias_opt,
        };
        if simple_indexed_join_constraint_equalities(
            constraint,
            left_binding,
            right_binding,
            left_schema,
            right_schema,
        )
        .is_some()
        {
            return None;
        }
        if select.projection.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard | SelectItem::QualifiedWildcard(_)
            )
        }) {
            return None;
        }
        for item in &select.projection {
            if let SelectItem::Expr { expr, .. } = item
                && expr_contains_window(expr)
            {
                return None;
            }
        }
        for order in &query.order_by {
            if expr_contains_window(&order.expr) {
                return None;
            }
        }
        if select.filter.as_ref().is_some_and(expr_contains_window) {
            return None;
        }
        Some(BaseTableJoinPlan {
            left_name,
            left_alias,
            right_name,
            right_alias,
            kind: *kind,
            constraint,
            filter: select.filter.as_ref(),
            projection: &select.projection,
            order_by: &query.order_by,
            distinct: select.distinct,
            limit: query.limit.as_ref(),
            offset: query.offset.as_ref(),
        })
    }
    pub(crate) fn try_execute_order_payment_history_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        if !query.ctes.is_empty()
            || query.limit.is_some()
            || query.offset.is_some()
            || query.order_by.len() != 1
        {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if !select.group_by.is_empty()
            || select.having.is_some()
            || select.distinct
            || !select.distinct_on.is_empty()
            || select.from.len() != 1
            || select.projection.len() != 6
        {
            return Ok(None);
        }

        let Some(filter) = select.filter.as_ref() else {
            return Ok(None);
        };
        let Some((filter_table, filter_column, value_expr)) = simple_btree_lookup(filter) else {
            return Ok(None);
        };

        let FromItem::Join {
            left: order_payment_items,
            right: item_item,
            kind: JoinKind::Inner,
            constraint: JoinConstraint::On(item_join_on),
        } = &select.from[0]
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: item_name,
            alias: item_alias,
        } = &**item_item
        else {
            return Ok(None);
        };
        let FromItem::Join {
            left: order_payment,
            right: order_item_item,
            kind: JoinKind::Inner,
            constraint: JoinConstraint::On(order_item_join_on),
        } = &**order_payment_items
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: order_item_name,
            alias: order_item_alias,
        } = &**order_item_item
        else {
            return Ok(None);
        };
        let FromItem::Join {
            left: order_item,
            right: payment_item,
            kind: JoinKind::Inner,
            constraint: JoinConstraint::On(payment_join_on),
        } = &**order_payment
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: order_name,
            alias: order_alias,
        } = &**order_item
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: payment_name,
            alias: payment_alias,
        } = &**payment_item
        else {
            return Ok(None);
        };

        let order_binding = TableBindingRef {
            name: order_name,
            alias: order_alias,
        };
        let payment_binding = TableBindingRef {
            name: payment_name,
            alias: payment_alias,
        };
        let order_item_binding = TableBindingRef {
            name: order_item_name,
            alias: order_item_alias,
        };
        let item_binding = TableBindingRef {
            name: item_name,
            alias: item_alias,
        };

        if self
            .visible_view(order_name, NameResolutionScope::Session)
            .is_some()
            || self
                .visible_view(payment_name, NameResolutionScope::Session)
                .is_some()
            || self
                .visible_view(order_item_name, NameResolutionScope::Session)
                .is_some()
            || self
                .visible_view(item_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(order_name)
            || self.visible_table_is_temporary(payment_name)
            || self.visible_table_is_temporary(order_item_name)
            || self.visible_table_is_temporary(item_name)
        {
            return Ok(None);
        }

        if !matches_filter_binding(order_name, order_alias, filter_table)
            || !identifiers_equal(filter_column, "user_id")
        {
            return Ok(None);
        }
        if !join_constraint_matches_columns(
            payment_join_on,
            order_binding,
            "id",
            payment_binding,
            "order_id",
        ) || !join_constraint_matches_columns(
            order_item_join_on,
            order_binding,
            "id",
            order_item_binding,
            "order_id",
        ) || !join_constraint_matches_columns(
            item_join_on,
            order_item_binding,
            "item_id",
            item_binding,
            "id",
        ) {
            return Ok(None);
        }

        if !query.order_by[0].descending
            || query.order_by[0].nulls_first.is_some()
            || !expr_matches_binding_column(&query.order_by[0].expr, order_binding, "id")
        {
            return Ok(None);
        }

        let projection = [
            (0, order_binding, "id"),
            (1, order_binding, "total_amount"),
            (2, payment_binding, "status"),
            (3, item_binding, "name"),
            (4, order_item_binding, "quantity"),
            (5, order_item_binding, "price"),
        ];
        for (index, binding, column) in projection {
            let SelectItem::Expr { expr, .. } = &select.projection[index] else {
                return Ok(None);
            };
            if !expr_matches_binding_column(expr, binding, column) {
                return Ok(None);
            }
        }

        let order_schema = match self.table_schema(order_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        let payment_schema = match self.table_schema(payment_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        let order_item_schema = match self.table_schema(order_item_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        let item_schema = match self.table_schema(item_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        if !generated_columns_are_stored(order_schema)
            || !generated_columns_are_stored(payment_schema)
            || !generated_columns_are_stored(order_item_schema)
            || !generated_columns_are_stored(item_schema)
        {
            return Ok(None);
        }

        let Some(order_source) = self.visible_table_row_source(order_name) else {
            return Ok(None);
        };
        let Some(payment_source) = self.visible_table_row_source(payment_name) else {
            return Ok(None);
        };
        let Some(order_item_source) = self.visible_table_row_source(order_item_name) else {
            return Ok(None);
        };
        let Some(item_source) = self.visible_table_row_source(item_name) else {
            return Ok(None);
        };

        let Some(order_user_keys) = self.single_column_btree_keys(order_name, "user_id") else {
            return Ok(None);
        };
        let Some(payment_order_keys) = self.single_column_btree_keys(payment_name, "order_id")
        else {
            return Ok(None);
        };
        let Some(order_item_order_keys) =
            self.single_column_btree_keys(order_item_name, "order_id")
        else {
            return Ok(None);
        };
        let Some(item_id_keys) = self.single_column_btree_keys(item_name, "id") else {
            return Ok(None);
        };

        let Some(order_id_index) = schema_column_index(order_schema, "id") else {
            return Ok(None);
        };
        let Some(order_total_amount_index) = schema_column_index(order_schema, "total_amount")
        else {
            return Ok(None);
        };
        let Some(payment_status_index) = schema_column_index(payment_schema, "status") else {
            return Ok(None);
        };
        let Some(order_item_item_id_index) = schema_column_index(order_item_schema, "item_id")
        else {
            return Ok(None);
        };
        let Some(order_item_quantity_index) = schema_column_index(order_item_schema, "quantity")
        else {
            return Ok(None);
        };
        let Some(order_item_price_index) = schema_column_index(order_item_schema, "price") else {
            return Ok(None);
        };
        let Some(item_name_index) = schema_column_index(item_schema, "name") else {
            return Ok(None);
        };

        if order_schema.columns[order_id_index].column_type != crate::catalog::ColumnType::Int64
            || order_item_schema.columns[order_item_item_id_index].column_type
                != crate::catalog::ColumnType::Int64
            || order_item_schema.columns[order_item_quantity_index].column_type
                != crate::catalog::ColumnType::Int64
            || payment_schema.columns[payment_status_index].column_type
                != crate::catalog::ColumnType::Text
            || item_schema.columns[item_name_index].column_type != crate::catalog::ColumnType::Text
        {
            return Ok(None);
        }

        let filter_value = self.eval_expr(
            value_expr,
            &Dataset::empty(),
            &[],
            params,
            &BTreeMap::new(),
            None,
        )?;
        let mut matching_orders = Vec::new();
        for order_row_id in order_user_keys.row_ids_for_value(&filter_value)? {
            let Some(order_row) = order_source.row_by_id(order_row_id)? else {
                continue;
            };
            let Some(order_id) = order_row
                .values()
                .get(order_id_index)
                .and_then(value_as_int64)
            else {
                return Ok(None);
            };
            matching_orders.push((
                order_row_id,
                order_id,
                order_row.values()[order_total_amount_index].clone(),
            ));
        }
        matching_orders.sort_by(|(_, left_id, _), (_, right_id, _)| right_id.cmp(left_id));

        let mut column_names = Vec::with_capacity(select.projection.len());
        for (index, item) in select.projection.iter().enumerate() {
            match item {
                SelectItem::Expr { expr, alias } => {
                    column_names.push(
                        alias
                            .clone()
                            .unwrap_or_else(|| infer_expr_name(expr, index + 1)),
                    );
                }
                SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => {
                    return Err(DbError::internal(
                        "internal: history fast path expects explicit projection expressions",
                    ));
                }
            }
        }

        let mut rows = Vec::new();
        for (_order_row_id, order_id, order_total_amount) in matching_orders {
            let order_id_value = Value::Int64(order_id);
            let payment_row_ids = payment_order_keys.row_ids_for_value(&order_id_value)?;
            if payment_row_ids.is_empty() {
                continue;
            }
            let order_item_row_ids = order_item_order_keys.row_ids_for_value(&order_id_value)?;
            if order_item_row_ids.is_empty() {
                continue;
            }

            for payment_row_id in payment_row_ids {
                let Some(payment_row) = payment_source.row_by_id(payment_row_id)? else {
                    continue;
                };
                let Some(payment_status) = payment_row.values().get(payment_status_index) else {
                    return Ok(None);
                };

                for order_item_row_id in &order_item_row_ids {
                    let Some(order_item_row) = order_item_source.row_by_id(*order_item_row_id)?
                    else {
                        continue;
                    };
                    let Some(item_id_value) = order_item_row.values().get(order_item_item_id_index)
                    else {
                        return Ok(None);
                    };
                    let item_row_ids = item_id_keys.row_ids_for_value(item_id_value)?;
                    if item_row_ids.is_empty() {
                        continue;
                    }
                    for item_row_id in item_row_ids {
                        let Some(item_row) = item_source.row_by_id(item_row_id)? else {
                            continue;
                        };
                        let Some(item_name_value) = item_row.values().get(item_name_index) else {
                            return Ok(None);
                        };
                        let Some(quantity_value) =
                            order_item_row.values().get(order_item_quantity_index)
                        else {
                            return Ok(None);
                        };
                        let Some(price_value) = order_item_row.values().get(order_item_price_index)
                        else {
                            return Ok(None);
                        };

                        rows.push(QueryRow::new(vec![
                            Value::Int64(order_id),
                            order_total_amount.clone(),
                            payment_status.clone(),
                            item_name_value.clone(),
                            quantity_value.clone(),
                            price_value.clone(),
                        ]));
                    }
                }
            }
        }

        Ok(Some(QueryResult::with_rows(column_names, rows)))
    }
    pub(crate) fn try_execute_order_item_report_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        if !query.ctes.is_empty()
            || query.offset.is_some()
            || query.order_by.len() != 1
            || query.limit.is_none()
        {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.from.len() != 1
            || select.filter.is_none()
            || select.having.is_some()
            || select.distinct
            || !select.distinct_on.is_empty()
            || select.group_by.len() != 2
            || select.projection.len() != 3
        {
            return Ok(None);
        }

        let Some(filter) = select.filter.as_ref() else {
            return Ok(None);
        };
        let Some((filter_table, filter_column, value_expr)) = simple_btree_lookup(filter) else {
            return Ok(None);
        };

        let FromItem::Join {
            left: item_order_items,
            right: order_item,
            kind: JoinKind::Inner,
            constraint: JoinConstraint::On(order_join_on),
        } = &select.from[0]
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: order_name,
            alias: order_alias,
        } = &**order_item
        else {
            return Ok(None);
        };
        let FromItem::Join {
            left: item_item,
            right: order_item_item,
            kind: JoinKind::Inner,
            constraint: JoinConstraint::On(order_item_join_on),
        } = &**item_order_items
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: item_name,
            alias: item_alias,
        } = &**item_item
        else {
            return Ok(None);
        };
        let FromItem::Table {
            name: order_item_name,
            alias: order_item_alias,
        } = &**order_item_item
        else {
            return Ok(None);
        };

        let item_binding = TableBindingRef {
            name: item_name,
            alias: item_alias,
        };
        let order_item_binding = TableBindingRef {
            name: order_item_name,
            alias: order_item_alias,
        };
        let order_binding = TableBindingRef {
            name: order_name,
            alias: order_alias,
        };

        if self
            .visible_view(item_name, NameResolutionScope::Session)
            .is_some()
            || self
                .visible_view(order_item_name, NameResolutionScope::Session)
                .is_some()
            || self
                .visible_view(order_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(item_name)
            || self.visible_table_is_temporary(order_item_name)
            || self.visible_table_is_temporary(order_name)
        {
            return Ok(None);
        }

        if !matches_filter_binding(order_name, order_alias, filter_table)
            || !identifiers_equal(filter_column, "status")
            || !join_constraint_matches_columns(
                order_item_join_on,
                item_binding,
                "id",
                order_item_binding,
                "item_id",
            )
            || !join_constraint_matches_columns(
                order_join_on,
                order_item_binding,
                "order_id",
                order_binding,
                "id",
            )
        {
            return Ok(None);
        }

        let SelectItem::Expr {
            expr: item_name_expr,
            alias: item_name_alias,
        } = &select.projection[0]
        else {
            return Ok(None);
        };
        if !expr_matches_binding_column(item_name_expr, item_binding, "name") {
            return Ok(None);
        }

        let SelectItem::Expr {
            expr: quantity_sum_expr,
            alias: quantity_sum_alias,
        } = &select.projection[1]
        else {
            return Ok(None);
        };
        if !aggregate_matches_single_binding_column(
            quantity_sum_expr,
            "sum",
            order_item_binding,
            "quantity",
        ) {
            return Ok(None);
        }

        let SelectItem::Expr {
            expr: revenue_expr,
            alias: revenue_alias,
        } = &select.projection[2]
        else {
            return Ok(None);
        };
        if !aggregate_matches_binding_product(
            revenue_expr,
            "sum",
            order_item_binding,
            "quantity",
            order_item_binding,
            "price",
        ) {
            return Ok(None);
        }
        if !order_by_matches_alias_or_projection(
            &query.order_by[0],
            revenue_alias.as_deref(),
            revenue_expr,
            true,
        ) {
            return Ok(None);
        }

        if select.group_by.len() != 2
            || !expr_matches_binding_column(&select.group_by[0], item_binding, "id")
            || !expr_matches_binding_column(&select.group_by[1], item_binding, "name")
        {
            return Ok(None);
        }

        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(usize::MAX);

        let item_schema = match self.table_schema(item_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        let order_item_schema = match self.table_schema(order_item_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        let order_schema = match self.table_schema(order_name) {
            Some(table) => table,
            None => return Ok(None),
        };
        if !generated_columns_are_stored(item_schema)
            || !generated_columns_are_stored(order_item_schema)
            || !generated_columns_are_stored(order_schema)
        {
            return Ok(None);
        }

        let Some(item_source) = self.visible_table_row_source(item_name) else {
            return Ok(None);
        };
        let Some(order_item_source) = self.visible_table_row_source(order_item_name) else {
            return Ok(None);
        };
        let Some(order_source) = self.visible_table_row_source(order_name) else {
            return Ok(None);
        };

        let Some(order_status_keys) = self.single_column_btree_keys(order_name, "status") else {
            return Ok(None);
        };
        let Some(order_item_order_keys) =
            self.single_column_btree_keys(order_item_name, "order_id")
        else {
            return Ok(None);
        };
        let Some(item_id_keys) = self.single_column_btree_keys(item_name, "id") else {
            return Ok(None);
        };

        let Some(order_id_index) = schema_column_index(order_schema, "id") else {
            return Ok(None);
        };
        let Some(order_item_item_id_index) = schema_column_index(order_item_schema, "item_id")
        else {
            return Ok(None);
        };
        let Some(order_item_quantity_index) = schema_column_index(order_item_schema, "quantity")
        else {
            return Ok(None);
        };
        let Some(order_item_price_index) = schema_column_index(order_item_schema, "price") else {
            return Ok(None);
        };
        let Some(item_name_index) = schema_column_index(item_schema, "name") else {
            return Ok(None);
        };

        if order_schema.columns[order_id_index].column_type != crate::catalog::ColumnType::Int64
            || order_item_schema.columns[order_item_item_id_index].column_type
                != crate::catalog::ColumnType::Int64
            || order_item_schema.columns[order_item_quantity_index].column_type
                != crate::catalog::ColumnType::Int64
            || item_schema.columns[item_name_index].column_type != crate::catalog::ColumnType::Text
        {
            return Ok(None);
        }

        let filter_value = self.eval_expr(
            value_expr,
            &Dataset::empty(),
            &[],
            params,
            &BTreeMap::new(),
            None,
        )?;
        let matching_order_row_ids = order_status_keys.row_ids_for_value(&filter_value)?;
        let mut aggregates = BTreeMap::<i64, OrderItemReportAggregate>::new();
        for order_row_id in matching_order_row_ids {
            let Some(order_row) = order_source.row_by_id(order_row_id)? else {
                continue;
            };
            let Some(order_id) = order_row
                .values()
                .get(order_id_index)
                .and_then(value_as_int64)
            else {
                return Ok(None);
            };
            let order_id_value = Value::Int64(order_id);
            let order_item_row_ids = order_item_order_keys.row_ids_for_value(&order_id_value)?;
            for order_item_row_id in order_item_row_ids {
                let Some(order_item_row) = order_item_source.row_by_id(order_item_row_id)? else {
                    continue;
                };
                let Some(item_id) = order_item_row
                    .values()
                    .get(order_item_item_id_index)
                    .and_then(value_as_int64)
                else {
                    return Ok(None);
                };
                let Some(quantity) = order_item_row
                    .values()
                    .get(order_item_quantity_index)
                    .and_then(value_as_int64)
                else {
                    return Ok(None);
                };
                let Some(price) = order_item_row
                    .values()
                    .get(order_item_price_index)
                    .and_then(value_as_f64)
                else {
                    return Ok(None);
                };

                let item_row_ids = item_id_keys.row_ids_for_value(&Value::Int64(item_id))?;
                if item_row_ids.is_empty() {
                    continue;
                }
                for item_row_id in item_row_ids {
                    let Some(item_row) = item_source.row_by_id(item_row_id)? else {
                        continue;
                    };
                    let Some(item_name_value) = item_row.values().get(item_name_index) else {
                        return Ok(None);
                    };
                    let Some(item_name_text) = value_as_text(item_name_value) else {
                        return Ok(None);
                    };
                    let aggregate = aggregates.entry(item_id).or_insert_with(|| {
                        OrderItemReportAggregate::new(item_name_text.to_string())
                    });
                    aggregate.quantity_total += quantity;
                    aggregate.revenue_total += quantity as f64 * price;
                }
            }
        }

        let column_names = vec![
            item_name_alias
                .clone()
                .unwrap_or_else(|| infer_expr_name(item_name_expr, 1)),
            quantity_sum_alias
                .clone()
                .unwrap_or_else(|| infer_expr_name(quantity_sum_expr, 2)),
            revenue_alias
                .clone()
                .unwrap_or_else(|| infer_expr_name(revenue_expr, 3)),
        ];

        let mut rows = aggregates
            .into_values()
            .map(|aggregate| {
                QueryRow::new(vec![
                    Value::Text(aggregate.item_name),
                    Value::Int64(aggregate.quantity_total),
                    Value::Float64(aggregate.revenue_total),
                ])
            })
            .collect::<Vec<_>>();
        rows.sort_by(|left, right| {
            let revenue_ordering = compare_values(&left.values()[2], &right.values()[2])
                .unwrap_or(std::cmp::Ordering::Equal)
                .reverse();
            if revenue_ordering != std::cmp::Ordering::Equal {
                return revenue_ordering;
            }
            compare_values(&left.values()[0], &right.values()[0])
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        if rows.len() > limit {
            rows.truncate(limit);
        }
        Ok(Some(QueryResult::with_rows(column_names, rows)))
    }
    pub(crate) fn try_indexed_join(
        &self,
        select: &Select,
        params: &[Value],
        ctes: &BTreeMap<String, Dataset>,
    ) -> Result<Option<Dataset>> {
        let Some(filter) = &select.filter else {
            return Ok(None);
        };
        if select.from.len() != 1 {
            return Ok(None);
        }
        let FromItem::Join {
            left,
            right,
            kind: JoinKind::Inner,
            constraint: JoinConstraint::On(on),
        } = &select.from[0]
        else {
            return Ok(None);
        };
        let (left_name, left_alias) = match &**left {
            FromItem::Table { name, alias } => (name, alias),
            _ => return Ok(None),
        };
        let (right_name, right_alias) = match &**right {
            FromItem::Table { name, alias } => (name, alias),
            _ => return Ok(None),
        };
        if ctes.contains_key(left_name)
            || ctes.contains_key(right_name)
            || self
                .visible_view(left_name, NameResolutionScope::Session)
                .is_some()
            || self
                .visible_view(right_name, NameResolutionScope::Session)
                .is_some()
            || self.visible_table_is_temporary(left_name)
            || self.visible_table_is_temporary(right_name)
        {
            return Ok(None);
        }

        let Some((filter_table, filter_column, value_expr)) = simple_btree_lookup(filter) else {
            return Ok(None);
        };
        let Some(join_equalities) = simple_join_equalities(on) else {
            return Ok(None);
        };

        let left_binding = TableBindingRef {
            name: left_name,
            alias: left_alias,
        };
        let right_binding = TableBindingRef {
            name: right_name,
            alias: right_alias,
        };

        if matches_table_binding(left_binding, filter_table) {
            let Some((filtered_join_columns, probe_join_columns)) =
                orient_join_equalities(&join_equalities, left_binding, right_binding)
            else {
                return Ok(None);
            };
            let Some(left_dataset) = self.indexed_table_lookup(
                left_name,
                left_alias,
                filter_column,
                value_expr,
                params,
                ctes,
            )?
            else {
                return Ok(None);
            };
            return self.indexed_inner_join_filtered(IndexedJoinPlan {
                filtered_table: left_binding,
                filtered_dataset: &left_dataset,
                filtered_join_columns,
                probe_table: right_binding,
                probe_join_columns,
                filtered_on_left: true,
            });
        }

        if matches_table_binding(right_binding, filter_table) {
            let Some((filtered_join_columns, probe_join_columns)) =
                orient_join_equalities(&join_equalities, right_binding, left_binding)
            else {
                return Ok(None);
            };
            let Some(right_dataset) = self.indexed_table_lookup(
                right_name,
                right_alias,
                filter_column,
                value_expr,
                params,
                ctes,
            )?
            else {
                return Ok(None);
            };
            return self.indexed_inner_join_filtered(IndexedJoinPlan {
                filtered_table: right_binding,
                filtered_dataset: &right_dataset,
                filtered_join_columns,
                probe_table: left_binding,
                probe_join_columns,
                filtered_on_left: false,
            });
        }

        Ok(None)
    }
}

#[derive(Clone, Copy, Debug)]
enum HashGroupedAggregateKind {
    CountRows,
    Sum { value_position: usize },
}

struct HashJoinGroupedAggregatePlan<'a> {
    group_table: &'a str,
    parent_projection: Vec<usize>,
    parent_join_position: usize,
    parent_group_position: usize,
    child_table: &'a str,
    child_projection: Vec<usize>,
    child_join_position: usize,
    aggregates: Vec<HashGroupedAggregateKind>,
    column_names: Vec<String>,
    order_by: Option<Vec<SimpleOrderByPlan>>,
    limit: Option<usize>,
    offset: usize,
}

enum HashGroupedAccumulator {
    CountRows(i64),
    Sum(crate::exec::expressions::NumericAggregateState),
}

struct HashGroupedState {
    group_value: Value,
    matched_rows: usize,
    accumulators: Vec<HashGroupedAccumulator>,
}

impl HashGroupedState {
    fn new(group_value: Value, kinds: &[HashGroupedAggregateKind]) -> Self {
        let accumulators = kinds
            .iter()
            .map(|kind| match kind {
                HashGroupedAggregateKind::CountRows => HashGroupedAccumulator::CountRows(0),
                HashGroupedAggregateKind::Sum { .. } => HashGroupedAccumulator::Sum(
                    crate::exec::expressions::NumericAggregateState::default(),
                ),
            })
            .collect();
        Self {
            group_value,
            matched_rows: 0,
            accumulators,
        }
    }
}

/// Projection slot for the three-table grouped aggregate fast path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ThreeTableGroupedProjection {
    Group,
    Count,
    Average,
}

struct ThreeTableGroupedAggregatePlan<'a> {
    group_table: &'a str,
    group_column_index: usize,
    group_join_column_index: usize,
    mid_table: &'a str,
    mid_second_join_column_index: usize,
    mid_index_name: String,
    fact_table: &'a str,
    average_column_index: Option<usize>,
    projection: Vec<ThreeTableGroupedProjection>,
    column_names: Vec<String>,
    order_by: Option<Vec<SimpleOrderByPlan>>,
    limit: Option<usize>,
    offset: usize,
}

struct ThreeTableGroupedState {
    group_value: Value,
    count: i64,
    average_sum: f64,
    average_count: i64,
}

impl ThreeTableGroupedState {
    fn new(group_value: Value) -> Self {
        Self {
            group_value,
            count: 0,
            average_sum: 0.0,
            average_count: 0,
        }
    }
}

fn three_table_grouped_column_index(
    expr: &Expr,
    binding: TableBindingRef<'_>,
    schema: &TableSchema,
) -> Option<usize> {
    let Expr::Column { table, column } = expr else {
        return None;
    };
    if !matches_table_binding(binding, table.as_deref()) {
        return None;
    }
    schema_column_index(schema, column)
}

impl EngineRuntime {
    pub(crate) fn try_execute_hash_join_grouped_aggregate_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        let Some(plan) = self.analyze_hash_join_grouped_aggregate_query(query, params)? else {
            return Ok(None);
        };
        let Some(group_source) = self.visible_table_row_source(plan.group_table) else {
            return Ok(None);
        };
        let Some(child_source) = self.visible_table_row_source(plan.child_table) else {
            return Ok(None);
        };

        let mut group_map: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut join_map: HashMap<i64, usize> = HashMap::new();
        let mut groups: Vec<HashGroupedState> = Vec::new();
        group_source.visit_projected_rows(&plan.parent_projection, |_row_id, values| {
            let Some(Value::Int64(join_key)) = values.get(plan.parent_join_position) else {
                return Ok(true);
            };
            let Some(group_value) = values.get(plan.parent_group_position) else {
                return Ok(true);
            };
            let key = super::expressions::row_identity(std::slice::from_ref(group_value))?;
            let group_index = if let Some(index) = group_map.get(&key) {
                *index
            } else {
                let index = groups.len();
                groups.push(HashGroupedState::new(group_value.clone(), &plan.aggregates));
                group_map.insert(key, index);
                index
            };
            join_map.insert(*join_key, group_index);
            Ok(true)
        })?;

        child_source.visit_projected_rows(&plan.child_projection, |_row_id, values| {
            let Some(Value::Int64(join_key)) = values.get(plan.child_join_position) else {
                return Ok(true);
            };
            let Some(group_index) = join_map.get(join_key) else {
                return Ok(true);
            };
            let state = &mut groups[*group_index];
            state.matched_rows = state.matched_rows.saturating_add(1);
            for (accumulator, kind) in state.accumulators.iter_mut().zip(&plan.aggregates) {
                match accumulator {
                    HashGroupedAccumulator::CountRows(count) => {
                        *count = count.saturating_add(1);
                    }
                    HashGroupedAccumulator::Sum(sum) => {
                        if let HashGroupedAggregateKind::Sum { value_position } = kind
                            && let Some(value) = values.get(*value_position)
                        {
                            sum.add(value)?;
                        }
                    }
                }
            }
            Ok(true)
        })?;

        let mut rows = Vec::with_capacity(groups.len());
        for state in groups {
            if state.matched_rows == 0 {
                continue;
            }
            let mut output = Vec::with_capacity(plan.column_names.len());
            output.push(state.group_value);
            for accumulator in state.accumulators {
                match accumulator {
                    HashGroupedAccumulator::CountRows(count) => {
                        output.push(Value::Int64(count));
                    }
                    HashGroupedAccumulator::Sum(sum) => {
                        output.push(sum.value(crate::exec::expressions::NumericAgg::Sum)?);
                    }
                }
            }
            rows.push(QueryRow::new(output));
        }

        Ok(Some(apply_simple_projection_postprocessing_with_order(
            Some(self),
            rows,
            plan.column_names,
            plan.order_by.as_deref(),
            plan.limit,
            plan.offset,
        )?))
    }

    fn analyze_hash_join_grouped_aggregate_query<'a>(
        &'a self,
        query: &'a Query,
        params: &[Value],
    ) -> Result<Option<HashJoinGroupedAggregatePlan<'a>>> {
        if !query.ctes.is_empty() || query.recursive {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.distinct
            || !select.distinct_on.is_empty()
            || select.filter.is_some()
            || select.having.is_some()
            || select.group_by.len() != 1
            || select.from.len() != 1
            || select.projection.len() < 2
        {
            return Ok(None);
        }
        let FromItem::Join {
            left,
            right,
            kind: JoinKind::Inner,
            constraint,
        } = &select.from[0]
        else {
            return Ok(None);
        };
        let (left_name, left_alias) = match &**left {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        let (right_name, right_alias) = match &**right {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        for table in [left_name, right_name] {
            if self
                .visible_view(table, NameResolutionScope::Session)
                .is_some()
                || self.visible_table_is_temporary(table)
            {
                return Ok(None);
            }
        }
        let Some(left_schema) = self.table_schema(left_name) else {
            return Ok(None);
        };
        let Some(right_schema) = self.table_schema(right_name) else {
            return Ok(None);
        };
        if !generated_columns_are_stored(left_schema) || !generated_columns_are_stored(right_schema)
        {
            return Ok(None);
        }
        let left_binding = TableBindingRef {
            name: left_name,
            alias: left_alias,
        };
        let right_binding = TableBindingRef {
            name: right_name,
            alias: right_alias,
        };

        let Expr::Column {
            table: group_qualifier,
            column: group_column,
        } = &select.group_by[0]
        else {
            return Ok(None);
        };
        let left_has_group = schema_column_index(left_schema, group_column).is_some();
        let right_has_group = schema_column_index(right_schema, group_column).is_some();
        let group_is_left = if let Some(qualifier) = group_qualifier {
            let matches_left = matches_table_binding(left_binding, Some(qualifier));
            let matches_right = matches_table_binding(right_binding, Some(qualifier));
            if matches_left && !matches_right && left_has_group {
                true
            } else if matches_right && !matches_left && right_has_group {
                false
            } else {
                return Ok(None);
            }
        } else {
            match (left_has_group, right_has_group) {
                (true, false) => true,
                (false, true) => false,
                _ => return Ok(None),
            }
        };
        let (
            group_name,
            _group_alias,
            group_binding,
            group_schema,
            child_name,
            _child_alias,
            child_binding,
            child_schema,
        ) = if group_is_left {
            (
                left_name,
                left_alias,
                left_binding,
                left_schema,
                right_name,
                right_alias,
                right_binding,
                right_schema,
            )
        } else {
            (
                right_name,
                right_alias,
                right_binding,
                right_schema,
                left_name,
                left_alias,
                left_binding,
                left_schema,
            )
        };

        let Some(group_column_index) = schema_column_index(group_schema, group_column) else {
            return Ok(None);
        };
        let Some(group_join_columns) = simple_indexed_join_constraint_equalities(
            constraint,
            left_binding,
            right_binding,
            left_schema,
            right_schema,
        ) else {
            return Ok(None);
        };
        let Some((group_join_columns, child_join_columns)) =
            orient_join_equalities(&group_join_columns, group_binding, child_binding)
        else {
            return Ok(None);
        };
        let ([group_join_column], [child_join_column]) =
            (group_join_columns.as_slice(), child_join_columns.as_slice())
        else {
            return Ok(None);
        };
        let Some(group_join_index) = schema_column_index(group_schema, group_join_column) else {
            return Ok(None);
        };
        let Some(child_join_index) = schema_column_index(child_schema, child_join_column) else {
            return Ok(None);
        };
        if group_schema.primary_key_columns.len() != 1
            || !identifiers_equal(&group_schema.primary_key_columns[0], group_join_column)
        {
            return Ok(None);
        }
        if group_schema
            .columns
            .get(group_join_index)
            .is_none_or(|column| column.column_type != ColumnType::Int64)
            || child_schema
                .columns
                .get(child_join_index)
                .is_none_or(|column| column.column_type != ColumnType::Int64)
        {
            return Ok(None);
        }

        let SelectItem::Expr {
            expr: group_projection,
            alias: group_projection_alias,
        } = &select.projection[0]
        else {
            return Ok(None);
        };
        if !grouped_projection_expr_matches_group_expr(
            group_projection,
            &select.group_by[0],
            group_binding,
        ) {
            return Ok(None);
        }

        let mut column_names = Vec::with_capacity(select.projection.len());
        column_names.push(
            group_projection_alias
                .clone()
                .unwrap_or_else(|| infer_expr_name(group_projection, 1)),
        );
        let mut aggregate_specs: Vec<Option<usize>> = Vec::new();
        let mut sum_columns = Vec::new();
        for (index, item) in select.projection.iter().enumerate().skip(1) {
            let SelectItem::Expr { expr, alias } = item else {
                return Ok(None);
            };
            let Expr::Aggregate {
                name,
                args,
                distinct,
                star,
                order_by: aggregate_order_by,
                within_group,
            } = expr
            else {
                return Ok(None);
            };
            if *distinct || !aggregate_order_by.is_empty() || *within_group {
                return Ok(None);
            }
            if name.eq_ignore_ascii_case("count") && *star && args.is_empty() {
                aggregate_specs.push(None);
            } else if name.eq_ignore_ascii_case("sum") && !*star && args.len() == 1 {
                let Expr::Column {
                    table: sum_qualifier,
                    column: sum_column,
                } = &args[0]
                else {
                    return Ok(None);
                };
                if let Some(qualifier) = sum_qualifier {
                    if !matches_table_binding(child_binding, Some(qualifier)) {
                        return Ok(None);
                    }
                } else if schema_column_index(group_schema, sum_column).is_some() {
                    return Ok(None);
                }
                let Some(sum_column_index) = schema_column_index(child_schema, sum_column) else {
                    return Ok(None);
                };
                let numeric = child_schema
                    .columns
                    .get(sum_column_index)
                    .is_some_and(|column| {
                        matches!(
                            column.column_type,
                            ColumnType::Int64 | ColumnType::Float64 | ColumnType::Decimal
                        )
                    });
                if !numeric {
                    return Ok(None);
                }
                sum_columns.push(sum_column_index);
                aggregate_specs.push(Some(sum_column_index));
            } else {
                return Ok(None);
            }
            column_names.push(
                alias
                    .clone()
                    .unwrap_or_else(|| infer_expr_name(expr, index + 1)),
            );
        }

        let mut parent_projection = vec![group_join_index, group_column_index];
        parent_projection.sort_unstable();
        parent_projection.dedup();
        let Some(parent_join_position) = parent_projection
            .iter()
            .position(|index| *index == group_join_index)
        else {
            return Ok(None);
        };
        let Some(parent_group_position) = parent_projection
            .iter()
            .position(|index| *index == group_column_index)
        else {
            return Ok(None);
        };

        let mut child_projection = vec![child_join_index];
        child_projection.extend(sum_columns);
        child_projection.sort_unstable();
        child_projection.dedup();
        let Some(child_join_position) = child_projection
            .iter()
            .position(|index| *index == child_join_index)
        else {
            return Ok(None);
        };
        let mut aggregates = Vec::with_capacity(aggregate_specs.len());
        for sum_column in aggregate_specs {
            match sum_column {
                None => aggregates.push(HashGroupedAggregateKind::CountRows),
                Some(column_index) => {
                    let Some(value_position) = child_projection
                        .iter()
                        .position(|index| *index == column_index)
                    else {
                        return Ok(None);
                    };
                    aggregates.push(HashGroupedAggregateKind::Sum { value_position });
                }
            }
        }

        let order_by = if query.order_by.is_empty() {
            None
        } else {
            let Some(order_by) = projection_order_by_plan(&query.order_by, &select.projection)
            else {
                return Ok(None);
            };
            Some(order_by)
        };
        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX));
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);

        Ok(Some(HashJoinGroupedAggregatePlan {
            group_table: group_name,
            parent_projection,
            parent_join_position,
            parent_group_position,
            child_table: child_name,
            child_projection,
            child_join_position,
            aggregates,
            column_names,
            order_by,
            limit,
            offset,
        }))
    }

    /// Executes `a JOIN b ON b.fk = a.key JOIN c ON c.key = b.key2
    /// GROUP BY a.<column>` with `COUNT(*)`/`AVG(c.<column>)` aggregates.
    ///
    /// Rows stream from `a` through the `b` join index and the `c` row-id
    /// lookup, accumulating aggregates per group without materializing or
    /// projecting any unused wide column (DDB-125).
    pub(crate) fn try_execute_three_table_join_grouped_aggregate_query(
        &self,
        query: &Query,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        let Some(plan) = self.analyze_three_table_join_grouped_aggregate_query(query, params)?
        else {
            return Ok(None);
        };
        let Some(group_source) = self.visible_table_row_source(plan.group_table) else {
            return Ok(None);
        };
        let Some(mid_source) = self.visible_table_row_source(plan.mid_table) else {
            return Ok(None);
        };
        let Some(fact_source) = self.visible_table_row_source(plan.fact_table) else {
            return Ok(None);
        };
        let Some(RuntimeIndex::Btree { keys, .. }) = self.index(&plan.mid_index_name) else {
            return Ok(None);
        };

        let mut groups: BTreeMap<Vec<u8>, ThreeTableGroupedState> = BTreeMap::new();
        for group_row in group_source.rows() {
            let group_row = group_row?;
            let group_values = group_row.values();
            let Some(group_value) = group_values.get(plan.group_column_index) else {
                return Err(DbError::internal("grouped join row is shorter than schema"));
            };
            let Some(join_value) = group_values.get(plan.group_join_column_index) else {
                return Err(DbError::internal("grouped join row is shorter than schema"));
            };
            if matches!(join_value, Value::Null) {
                continue;
            }
            let key = super::expressions::row_identity(std::slice::from_ref(group_value))?;
            let mut row_ids = Vec::new();
            keys.row_ids_for_value_set(join_value)?
                .for_each(|row_id| row_ids.push(row_id));
            if row_ids.is_empty() {
                continue;
            }
            let state = groups
                .entry(key)
                .or_insert_with(|| ThreeTableGroupedState::new(group_value.clone()));
            for mid_row_id in row_ids {
                let Some(mid_row) = mid_source.row_by_id(mid_row_id)? else {
                    continue;
                };
                let mid_values = mid_row.values();
                let Some(Value::Int64(fact_row_id)) =
                    mid_values.get(plan.mid_second_join_column_index)
                else {
                    return Err(DbError::internal(
                        "grouped join key column is not an INT64 row id",
                    ));
                };
                let Some(fact_row) = fact_source.row_by_id(*fact_row_id)? else {
                    continue;
                };
                state.count = state.count.saturating_add(1);
                if let Some(average_column_index) = plan.average_column_index {
                    let fact_values = fact_row.values();
                    let Some(value) = fact_values.get(average_column_index) else {
                        continue;
                    };
                    if let Some(value) = value_as_f64(value) {
                        state.average_sum += value;
                        state.average_count = state.average_count.saturating_add(1);
                    }
                }
            }
        }

        let mut rows = Vec::with_capacity(groups.len());
        for state in groups.values() {
            let mut values = Vec::with_capacity(plan.projection.len());
            for projection in &plan.projection {
                match projection {
                    ThreeTableGroupedProjection::Group => {
                        values.push(state.group_value.clone());
                    }
                    ThreeTableGroupedProjection::Count => {
                        values.push(Value::Int64(state.count));
                    }
                    ThreeTableGroupedProjection::Average => {
                        if state.average_count == 0 {
                            values.push(Value::Null);
                        } else {
                            values.push(Value::Float64(
                                state.average_sum / state.average_count as f64,
                            ));
                        }
                    }
                }
            }
            rows.push(QueryRow::new(values));
        }

        Ok(Some(apply_simple_projection_postprocessing_with_order(
            Some(self),
            rows,
            plan.column_names,
            plan.order_by.as_deref(),
            plan.limit,
            plan.offset,
        )?))
    }

    fn analyze_three_table_join_grouped_aggregate_query<'a>(
        &'a self,
        query: &'a Query,
        params: &[Value],
    ) -> Result<Option<ThreeTableGroupedAggregatePlan<'a>>> {
        if !query.ctes.is_empty() || query.recursive {
            return Ok(None);
        }
        let QueryBody::Select(select) = &query.body else {
            return Ok(None);
        };
        if select.distinct
            || !select.distinct_on.is_empty()
            || select.filter.is_some()
            || select.having.is_some()
            || select.group_by.len() != 1
            || select.from.len() != 1
            || select.projection.len() != 3
        {
            return Ok(None);
        }
        let FromItem::Join {
            left,
            right: fact_item,
            kind: outer_kind,
            constraint: outer_constraint,
        } = &select.from[0]
        else {
            return Ok(None);
        };
        let FromItem::Join {
            left: group_item,
            right: mid_item,
            kind: inner_kind,
            constraint: inner_constraint,
        } = &**left
        else {
            return Ok(None);
        };
        if !matches!(outer_kind, JoinKind::Inner) || !matches!(inner_kind, JoinKind::Inner) {
            return Ok(None);
        }
        let (group_name, group_alias) = match &**group_item {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        let (mid_name, mid_alias) = match &**mid_item {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        let (fact_name, fact_alias) = match &**fact_item {
            FromItem::Table { name, alias } => (name.as_str(), alias),
            _ => return Ok(None),
        };
        for table in [group_name, mid_name, fact_name] {
            if self
                .visible_view(table, NameResolutionScope::Session)
                .is_some()
                || self.visible_table_is_temporary(table)
            {
                return Ok(None);
            }
        }
        let Some(group_schema) = self.table_schema(group_name) else {
            return Ok(None);
        };
        let Some(mid_schema) = self.table_schema(mid_name) else {
            return Ok(None);
        };
        let Some(fact_schema) = self.table_schema(fact_name) else {
            return Ok(None);
        };
        if !generated_columns_are_stored(group_schema)
            || !generated_columns_are_stored(mid_schema)
            || !generated_columns_are_stored(fact_schema)
        {
            return Ok(None);
        }
        let group_binding = TableBindingRef {
            name: group_name,
            alias: group_alias,
        };
        let mid_binding = TableBindingRef {
            name: mid_name,
            alias: mid_alias,
        };
        let fact_binding = TableBindingRef {
            name: fact_name,
            alias: fact_alias,
        };

        let inner_equalities = simple_indexed_join_constraint_equalities(
            inner_constraint,
            group_binding,
            mid_binding,
            group_schema,
            mid_schema,
        );
        let Some(inner_equalities) = inner_equalities else {
            return Ok(None);
        };
        let [inner_equality] = inner_equalities.as_slice() else {
            return Ok(None);
        };
        let (group_join_ref, mid_join_ref) =
            if matches_table_binding(group_binding, inner_equality.0.table)
                && matches_table_binding(mid_binding, inner_equality.1.table)
            {
                (inner_equality.0, inner_equality.1)
            } else if matches_table_binding(group_binding, inner_equality.1.table)
                && matches_table_binding(mid_binding, inner_equality.0.table)
            {
                (inner_equality.1, inner_equality.0)
            } else {
                return Ok(None);
            };
        let Some(group_join_column_index) =
            schema_column_index(group_schema, group_join_ref.column)
        else {
            return Ok(None);
        };
        let Some(mid_join_column_index) = schema_column_index(mid_schema, mid_join_ref.column)
        else {
            return Ok(None);
        };

        let outer_equalities = simple_indexed_join_constraint_equalities(
            outer_constraint,
            mid_binding,
            fact_binding,
            mid_schema,
            fact_schema,
        );
        let Some(outer_equalities) = outer_equalities else {
            return Ok(None);
        };
        let [outer_equality] = outer_equalities.as_slice() else {
            return Ok(None);
        };
        let (mid_second_ref, fact_join_ref) =
            if matches_table_binding(mid_binding, outer_equality.0.table)
                && matches_table_binding(fact_binding, outer_equality.1.table)
            {
                (outer_equality.0, outer_equality.1)
            } else if matches_table_binding(mid_binding, outer_equality.1.table)
                && matches_table_binding(fact_binding, outer_equality.0.table)
            {
                (outer_equality.1, outer_equality.0)
            } else {
                return Ok(None);
            };
        let Some(mid_second_join_column_index) =
            schema_column_index(mid_schema, mid_second_ref.column)
        else {
            return Ok(None);
        };
        let Some(fact_join_column_index) = schema_column_index(fact_schema, fact_join_ref.column)
        else {
            return Ok(None);
        };
        let Some(row_id_column) = row_id_alias_column_name(fact_schema) else {
            return Ok(None);
        };
        if fact_schema
            .columns
            .get(fact_join_column_index)
            .is_none_or(|column| !identifiers_equal(&column.name, row_id_column))
        {
            return Ok(None);
        }

        let Some(group_column_index) =
            three_table_grouped_column_index(&select.group_by[0], group_binding, group_schema)
        else {
            return Ok(None);
        };

        let mut projection = Vec::with_capacity(3);
        let mut column_names = Vec::with_capacity(3);
        let mut average_column_index = None;
        for (index, item) in select.projection.iter().enumerate() {
            let SelectItem::Expr { expr, alias } = item else {
                return Ok(None);
            };
            let column_name = alias
                .clone()
                .unwrap_or_else(|| infer_expr_name(expr, index + 1));
            let projection_kind = if grouped_projection_expr_matches_group_expr(
                expr,
                &select.group_by[0],
                group_binding,
            ) {
                ThreeTableGroupedProjection::Group
            } else {
                let Expr::Aggregate {
                    name,
                    args,
                    distinct,
                    star,
                    order_by: aggregate_order_by,
                    within_group,
                } = expr
                else {
                    return Ok(None);
                };
                if *distinct || !aggregate_order_by.is_empty() || *within_group {
                    return Ok(None);
                }
                if name.eq_ignore_ascii_case("count") && *star && args.is_empty() {
                    ThreeTableGroupedProjection::Count
                } else if name.eq_ignore_ascii_case("avg") && !*star && args.len() == 1 {
                    let Some(column_index) =
                        three_table_grouped_column_index(&args[0], fact_binding, fact_schema)
                    else {
                        return Ok(None);
                    };
                    let numeric = fact_schema.columns.get(column_index).is_some_and(|column| {
                        matches!(
                            column.column_type,
                            ColumnType::Int64 | ColumnType::Float64 | ColumnType::Decimal
                        )
                    });
                    if !numeric || average_column_index.replace(column_index).is_some() {
                        return Ok(None);
                    }
                    ThreeTableGroupedProjection::Average
                } else {
                    return Ok(None);
                }
            };
            projection.push(projection_kind);
            column_names.push(column_name);
        }
        if projection
            .iter()
            .filter(|kind| matches!(kind, ThreeTableGroupedProjection::Group))
            .count()
            != 1
            || projection
                .iter()
                .filter(|kind| matches!(kind, ThreeTableGroupedProjection::Count))
                .count()
                != 1
        {
            return Ok(None);
        }

        let mid_index_name = self
            .catalog
            .indexes
            .values()
            .find(|index| {
                identifiers_equal(&index.table_name, mid_name)
                    && index.fresh
                    && index.kind == IndexKind::Btree
                    && index.predicate_sql.is_none()
                    && index.columns.len() == 1
                    && index.columns[0].expression_sql.is_none()
                    && index.columns[0]
                        .column_name
                        .as_deref()
                        .is_some_and(|column| {
                            schema_column_index(mid_schema, column) == Some(mid_join_column_index)
                        })
            })
            .map(|index| index.name.clone());
        let Some(mid_index_name) = mid_index_name else {
            return Ok(None);
        };

        let order_by = if query.order_by.is_empty() {
            None
        } else {
            let Some(order_by) = projection_order_by_plan(&query.order_by, &select.projection)
            else {
                return Ok(None);
            };
            Some(order_by)
        };
        let limit = query
            .limit
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX));
        let offset = query
            .offset
            .as_ref()
            .map(|expr| self.eval_constant_i64(expr, params, &BTreeMap::new()))
            .transpose()?
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(0);

        Ok(Some(ThreeTableGroupedAggregatePlan {
            group_table: group_name,
            group_column_index,
            group_join_column_index,
            mid_table: mid_name,
            mid_second_join_column_index,
            mid_index_name,
            fact_table: fact_name,
            average_column_index,
            projection,
            column_names,
            order_by,
            limit,
            offset,
        }))
    }
}

/// Returns whether grouping by the supplied parent columns can emit at most one
/// row per group. A nullable unique key cannot satisfy this because SQL treats
/// NULLs as distinct for uniqueness but groups all NULLs together.
pub(crate) fn group_by_determines_parent_row(
    group_column_indexes: &[usize],
    parent_schema: &TableSchema,
    catalog: &CatalogState,
) -> bool {
    let groups_column = |name: &str| {
        parent_schema
            .columns
            .iter()
            .position(|column| identifiers_equal(&column.name, name))
            .is_some_and(|index| group_column_indexes.contains(&index))
    };

    if !parent_schema.primary_key_columns.is_empty()
        && parent_schema
            .primary_key_columns
            .iter()
            .all(|name| groups_column(name))
    {
        return true;
    }

    catalog.indexes.values().any(|index| {
        identifiers_equal(&index.table_name, &parent_schema.name)
            && index.kind == IndexKind::Btree
            && index.unique
            && index.predicate_sql.is_none()
            && !index.columns.is_empty()
            && index.columns.iter().all(|key| {
                key.expression_sql.is_none()
                    && key.column_name.as_deref().is_some_and(|name| {
                        parent_schema.columns.iter().any(|column| {
                            identifiers_equal(&column.name, name)
                                && !column.nullable
                                && groups_column(name)
                        })
                    })
            })
    })
}
