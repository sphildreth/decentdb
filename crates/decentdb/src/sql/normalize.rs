//! libpg_query tree normalization for the supported DecentDB SQL subset.

use super::pg_query_support::NodeEnum;
use super::pg_query_support::protobuf;

use crate::catalog::{
    ColumnType, EnumLabel, EnumTypeInfo, SpatialDimensions, SpatialSubtype, SpatialTypeInfo,
};
use crate::error::{DbError, Result};
use crate::record::value::Value;

use super::ast::{
    AlterTableAction, Assignment, BinaryOp, Collation, ColumnDefinition, CommonTableExpr,
    ConflictAction, ConflictTarget, CreateIndexStatement, CreateTableAsStatement,
    CreateTableStatement, CreateTriggerStatement, CreateViewStatement, DeleteStatement,
    ExplainStatement, Expr, ForeignKeyActionSpec, ForeignKeyDefinition, FromItem, IndexExpression,
    IndexOption, InsertSource, InsertStatement, JoinConstraint, JoinKind, OrderBy, Query,
    QueryBody, Select, SelectItem, SetOperation, Statement, SubqueryQuantifier, TableConstraint,
    TriggerEventSpec, TriggerKindSpec, TruncateIdentityMode, UnaryOp, UpdateStatement, WindowFrame,
    WindowFrameBound, WindowFrameUnit,
};

// Thread-local flag set by `detect_and_rewrite_create_view_if_not_exists` and
// consumed by `normalize_create_view` to propagate the IF NOT EXISTS signal
// across the pg_query split → normalize boundary.
thread_local! {
    static PENDING_VIEW_IF_NOT_EXISTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Detects `CREATE VIEW IF NOT EXISTS` and rewrites it to `CREATE VIEW` so pg_query can parse it.
/// Sets a thread-local flag that `normalize_create_view` reads to populate the AST field.
/// Only sets the flag to true when the pattern is found; never resets it to false.
pub(crate) fn create_view_if_not_exists_needs_rewrite(sql: &str) -> bool {
    const PAT: &str = "CREATE VIEW IF NOT EXISTS";
    sql.trim_start().to_ascii_uppercase().starts_with(PAT)
}

pub(crate) fn detect_and_rewrite_create_view_if_not_exists(sql: &str) -> String {
    const PAT: &str = "CREATE VIEW IF NOT EXISTS";
    let trimmed = sql.trim_start();
    if create_view_if_not_exists_needs_rewrite(sql) {
        PENDING_VIEW_IF_NOT_EXISTS.with(|c| c.set(true));
        let rest = &trimmed[PAT.len()..].trim_start();
        format!("CREATE VIEW {}", rest)
    } else {
        sql.to_string()
    }
}

/// Consumes the thread-local IF NOT EXISTS flag set by `detect_and_rewrite_create_view_if_not_exists`.
pub(crate) fn take_pending_view_if_not_exists() -> bool {
    PENDING_VIEW_IF_NOT_EXISTS.with(|c| c.replace(false))
}

pub(crate) fn normalize_statement_text(sql: &str) -> Result<Statement> {
    normalize_statement_text_with_generated_modes(sql, &[])
}

pub(crate) fn normalize_statement_text_with_generated_modes(
    sql: &str,
    generated_column_modes: &[bool],
) -> Result<Statement> {
    // Pre-rewrite: make CREATE VIEW IF NOT EXISTS parsable by pg_query.
    let rewritten = detect_and_rewrite_create_view_if_not_exists(sql);
    let parsed = super::pg_query_support::parse_statement(&rewritten)
        .map_err(|error| DbError::sql(error.message().to_string()))?;
    let raw = parsed
        .stmts
        .first()
        .and_then(|stmt| stmt.stmt.as_ref())
        .and_then(|stmt| stmt.node.as_ref())
        .ok_or_else(|| DbError::sql("parser returned an empty statement"))?;
    normalize_statement_with_generated_modes(raw, sql, generated_column_modes)
}

pub(crate) fn normalize_statement(node: &NodeEnum, original_sql: &str) -> Result<Statement> {
    normalize_statement_with_generated_modes(node, original_sql, &[])
}

fn normalize_statement_with_generated_modes(
    node: &NodeEnum,
    original_sql: &str,
    generated_column_modes: &[bool],
) -> Result<Statement> {
    match node {
        NodeEnum::SelectStmt(statement) => Ok(Statement::Query(normalize_query(statement)?)),
        NodeEnum::InsertStmt(statement) => Ok(Statement::Insert(normalize_insert(statement)?)),
        NodeEnum::UpdateStmt(statement) => Ok(Statement::Update(normalize_update(statement)?)),
        NodeEnum::DeleteStmt(statement) => Ok(Statement::Delete(normalize_delete(statement)?)),
        NodeEnum::CreateStmt(statement) => Ok(Statement::CreateTable(normalize_create_table(
            statement,
            generated_column_modes,
        )?)),
        NodeEnum::CreateTableAsStmt(statement) => Ok(Statement::CreateTableAs(
            normalize_create_table_as(statement)?,
        )),
        NodeEnum::IndexStmt(statement) => {
            Ok(Statement::CreateIndex(normalize_create_index(statement)?))
        }
        NodeEnum::ViewStmt(statement) => Ok(Statement::CreateView(normalize_create_view(
            statement,
            original_sql,
        )?)),
        NodeEnum::ExplainStmt(statement) => Ok(Statement::Explain(normalize_explain(
            statement,
            original_sql,
        )?)),
        NodeEnum::CreateSchemaStmt(statement) => normalize_create_schema(statement),
        NodeEnum::VacuumStmt(statement) => normalize_vacuum(statement),
        NodeEnum::DropStmt(statement) => normalize_drop(statement),
        NodeEnum::RenameStmt(statement) => normalize_rename(statement),
        NodeEnum::AlterTableStmt(statement) => {
            normalize_alter_table(statement).map(|(table_name, actions)| Statement::AlterTable {
                table_name,
                actions,
            })
        }
        NodeEnum::TruncateStmt(statement) => normalize_truncate(statement),
        NodeEnum::CreateTrigStmt(statement) => Ok(Statement::CreateTrigger(
            normalize_create_trigger(statement, original_sql)?,
        )),
        other => Err(unsupported(format!(
            "statement kind {} is not supported in DecentDB 1.0",
            describe_node(other)
        ))),
    }
}

fn normalize_truncate(statement: &protobuf::TruncateStmt) -> Result<Statement> {
    if statement.relations.len() != 1 {
        return Err(unsupported(
            "TRUNCATE TABLE supports exactly one target table in DecentDB 1.0",
        ));
    }
    let relation = statement
        .relations
        .first()
        .ok_or_else(|| unsupported("TRUNCATE TABLE is missing its target relation"))?;
    let table_name = match node_kind(relation)? {
        NodeEnum::RangeVar(range) => normalize_range_var(range)?,
        other => {
            return Err(unsupported(format!(
                "TRUNCATE target {} is not supported",
                describe_node(other)
            )));
        }
    };
    let behavior = protobuf::DropBehavior::try_from(statement.behavior)
        .unwrap_or(protobuf::DropBehavior::DropRestrict);
    Ok(Statement::TruncateTable {
        table_name,
        identity: if statement.restart_seqs {
            TruncateIdentityMode::Restart
        } else {
            TruncateIdentityMode::Continue
        },
        cascade: matches!(behavior, protobuf::DropBehavior::DropCascade),
    })
}

fn normalize_query(statement: &protobuf::SelectStmt) -> Result<Query> {
    let recursive = statement
        .with_clause
        .as_ref()
        .is_some_and(|clause| clause.recursive);
    let ctes = normalize_with_clause(statement.with_clause.as_ref())?;
    let body = normalize_query_body(statement)?;
    let order_by = statement
        .sort_clause
        .iter()
        .map(normalize_order_by_node)
        .collect::<Result<Vec<_>>>()?;
    let limit_option = protobuf::LimitOption::try_from(statement.limit_option)
        .unwrap_or(protobuf::LimitOption::Undefined);
    let limit = match statement.limit_count.as_deref() {
        Some(node)
            if limit_option == protobuf::LimitOption::Count
                && matches!(node_kind(node)?, NodeEnum::AConst(value) if value.isnull) =>
        {
            None
        }
        Some(node) => Some(normalize_expr_node(node)?),
        None => None,
    };
    let offset = statement
        .limit_offset
        .as_deref()
        .map(normalize_expr_node)
        .transpose()?;
    let mut body = body;
    let mut order_by = order_by;
    resolve_select_ordinals(&mut body, &mut order_by)?;
    Ok(Query {
        recursive,
        ctes,
        body,
        order_by,
        limit,
        offset,
    })
}

/// Resolves integer ordinals in `GROUP BY`, `DISTINCT ON`, and `ORDER BY` to
/// the corresponding select-list expression.
///
/// PostgreSQL (and therefore application/ORM-generated SQL) treats a bare
/// integer in these clauses as a 1-based reference to the select list:
/// `GROUP BY 1` groups by the first output expression. DecentDB previously
/// left the integer as a literal expression, which silently collapsed a
/// `GROUP BY 1` query to a single global group. Resolve the reference during
/// normalization so every downstream planning/execution path sees the same
/// expression it would see for the equivalent column or alias reference.
fn resolve_select_ordinals(body: &mut QueryBody, order_by: &mut [OrderBy]) -> Result<()> {
    let QueryBody::Select(select) = body else {
        // Set operations expose positional ordering over the combined output;
        // resolving those requires output-column construction, which happens
        // later. Leave them untouched rather than guessing.
        return Ok(());
    };
    let projection = select.projection.clone();
    resolve_ordinal_exprs(&mut select.group_by, &projection, "GROUP BY")?;
    for entry in order_by.iter_mut() {
        resolve_ordinal_expr(&mut entry.expr, &projection, "ORDER BY")?;
    }
    Ok(())
}

fn resolve_ordinal_exprs(
    exprs: &mut [Expr],
    projection: &[SelectItem],
    clause: &str,
) -> Result<()> {
    for expr in exprs.iter_mut() {
        resolve_ordinal_expr(expr, projection, clause)?;
    }
    Ok(())
}

fn resolve_ordinal_expr(expr: &mut Expr, projection: &[SelectItem], clause: &str) -> Result<()> {
    let Expr::Literal(Value::Int64(position)) = expr else {
        return Ok(());
    };
    let position = *position;
    let Some(item) = usize::try_from(position)
        .ok()
        .and_then(|position| position.checked_sub(1))
        .and_then(|index| projection.get(index))
    else {
        return Err(DbError::sql(format!(
            "{clause} position {position} is not in select list"
        )));
    };
    match item {
        SelectItem::Expr { expr: resolved, .. } => {
            *expr = resolved.clone();
            Ok(())
        }
        SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => Err(DbError::sql(format!(
            "{clause} position {position} refers to a wildcard select item; \
             name the column explicitly"
        ))),
    }
}

fn normalize_query_body(statement: &protobuf::SelectStmt) -> Result<QueryBody> {
    if !statement.values_lists.is_empty() {
        return Ok(QueryBody::Values(normalize_values_lists(
            &statement.values_lists,
        )?));
    }

    let op =
        protobuf::SetOperation::try_from(statement.op).unwrap_or(protobuf::SetOperation::SetopNone);
    if op != protobuf::SetOperation::SetopNone {
        let left = statement
            .larg
            .as_deref()
            .ok_or_else(|| unsupported("set operation is missing its left query"))?;
        let right = statement
            .rarg
            .as_deref()
            .ok_or_else(|| unsupported("set operation is missing its right query"))?;
        return Ok(QueryBody::SetOperation {
            op: match op {
                protobuf::SetOperation::SetopUnion => SetOperation::Union,
                protobuf::SetOperation::SetopIntersect => SetOperation::Intersect,
                protobuf::SetOperation::SetopExcept => SetOperation::Except,
                _ => {
                    return Err(unsupported(format!(
                        "set operation {} is not supported",
                        op.as_str_name()
                    )));
                }
            },
            all: statement.all,
            left: Box::new(normalize_query_body(left)?),
            right: Box::new(normalize_query_body(right)?),
        });
    }

    let projection = statement
        .target_list
        .iter()
        .map(normalize_select_item)
        .collect::<Result<Vec<_>>>()?;
    let from = statement
        .from_clause
        .iter()
        .map(normalize_from_item)
        .collect::<Result<Vec<_>>>()?;
    let filter = statement
        .where_clause
        .as_deref()
        .map(normalize_expr_node)
        .transpose()?;
    let group_by = statement
        .group_clause
        .iter()
        .map(normalize_expr_container)
        .collect::<Result<Vec<_>>>()?;
    let having = statement
        .having_clause
        .as_deref()
        .map(normalize_expr_node)
        .transpose()?;
    let (distinct, distinct_on) = normalize_distinct_clause(&statement.distinct_clause)?;
    Ok(QueryBody::Select(Select {
        projection,
        from,
        filter,
        group_by,
        having,
        distinct,
        distinct_on,
    }))
}

fn normalize_distinct_clause(distinct_clause: &[protobuf::Node]) -> Result<(bool, Vec<Expr>)> {
    if distinct_clause.is_empty() {
        return Ok((false, Vec::new()));
    }

    let distinct_on = distinct_clause
        .iter()
        .filter(|node| node.node.is_some())
        .map(normalize_expr_node)
        .collect::<Result<Vec<_>>>()?;
    Ok((true, distinct_on))
}

fn normalize_insert(statement: &protobuf::InsertStmt) -> Result<InsertStatement> {
    let table_name = normalize_range_var(
        statement
            .relation
            .as_ref()
            .ok_or_else(|| unsupported("INSERT is missing a target table"))?,
    )?;
    let columns = statement
        .cols
        .iter()
        .map(normalize_target_column)
        .collect::<Result<Vec<_>>>()?;
    let source_node = statement
        .select_stmt
        .as_deref()
        .ok_or_else(|| unsupported("INSERT is missing its source rows"))?;
    let source = normalize_insert_source(source_node)?;
    let mut on_conflict = statement
        .on_conflict_clause
        .as_deref()
        .map(normalize_on_conflict)
        .transpose()?;
    let mut returning = statement
        .returning_clause
        .as_ref()
        .map(|clause| {
            clause
                .exprs
                .iter()
                .map(normalize_select_item)
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    if let Some(alias) = statement
        .relation
        .as_ref()
        .and_then(|relation| relation.alias.as_ref())
    {
        let binding = super::dml_aliases::TargetAlias {
            alias: &alias.aliasname,
            table: &table_name,
        };
        binding.projection(&mut returning);
        if let Some(ConflictAction::DoUpdate {
            assignments,
            filter,
            ..
        }) = &mut on_conflict
        {
            for assignment in assignments {
                binding.expr(&mut assignment.expr);
            }
            if let Some(filter) = filter {
                binding.expr(filter);
            }
        }
    }
    Ok(InsertStatement {
        table_name,
        columns,
        source,
        on_conflict,
        returning,
    })
}

fn normalize_insert_source(node: &protobuf::Node) -> Result<InsertSource> {
    let kind = node_kind(node)?;
    match kind {
        NodeEnum::SelectStmt(select) if !select.values_lists.is_empty() => {
            Ok(InsertSource::Values(
                select
                    .values_lists
                    .iter()
                    .map(|row| match node_kind(row)? {
                        NodeEnum::List(list) => list
                            .items
                            .iter()
                            .map(normalize_expr_container)
                            .collect::<Result<Vec<_>>>(),
                        other => Err(unsupported(format!(
                            "VALUES row kind {} is not supported",
                            describe_node(other)
                        ))),
                    })
                    .collect::<Result<Vec<_>>>()?,
            ))
        }
        NodeEnum::SelectStmt(select) => Ok(InsertSource::Query(Box::new(normalize_query(select)?))),
        other => Err(unsupported(format!(
            "INSERT source kind {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_values_lists(rows: &[protobuf::Node]) -> Result<Vec<Vec<Expr>>> {
    rows.iter()
        .map(|row| match node_kind(row)? {
            NodeEnum::List(list) => list
                .items
                .iter()
                .map(normalize_expr_container)
                .collect::<Result<Vec<_>>>(),
            other => Err(unsupported(format!(
                "VALUES row kind {} is not supported",
                describe_node(other)
            ))),
        })
        .collect()
}

fn normalize_on_conflict(clause: &protobuf::OnConflictClause) -> Result<ConflictAction> {
    let action = protobuf::OnConflictAction::try_from(clause.action)
        .unwrap_or(protobuf::OnConflictAction::Undefined);
    let target = normalize_conflict_target(clause.infer.as_deref())?;
    match action {
        protobuf::OnConflictAction::OnconflictNothing => Ok(ConflictAction::DoNothing { target }),
        protobuf::OnConflictAction::OnconflictUpdate => Ok(ConflictAction::DoUpdate {
            target,
            assignments: clause
                .target_list
                .iter()
                .map(normalize_assignment)
                .collect::<Result<Vec<_>>>()?,
            filter: clause
                .where_clause
                .as_deref()
                .map(normalize_expr_node)
                .transpose()?,
        }),
        _ => Err(unsupported("unsupported ON CONFLICT action")),
    }
}

fn normalize_conflict_target(target: Option<&protobuf::InferClause>) -> Result<ConflictTarget> {
    let Some(target) = target else {
        return Ok(ConflictTarget::Any);
    };
    if !target.conname.is_empty() {
        return Ok(ConflictTarget::Constraint(target.conname.clone()));
    }
    if target.where_clause.is_some() {
        return Err(unsupported(
            "partial conflict-target predicates are not supported",
        ));
    }
    let columns = target
        .index_elems
        .iter()
        .map(|node| match node_kind(node)? {
            NodeEnum::IndexElem(index) if !index.name.is_empty() => Ok(index.name.clone()),
            _ => Err(unsupported("unsupported ON CONFLICT target expression")),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ConflictTarget::Columns(columns))
}

fn normalize_update(statement: &protobuf::UpdateStmt) -> Result<UpdateStatement> {
    if !statement.from_clause.is_empty() {
        return Err(unsupported(
            "UPDATE ... FROM is not supported in DecentDB 1.0",
        ));
    }
    let mut normalized = UpdateStatement {
        table_name: normalize_range_var(
            statement
                .relation
                .as_ref()
                .ok_or_else(|| unsupported("UPDATE is missing a target table"))?,
        )?,
        assignments: statement
            .target_list
            .iter()
            .map(normalize_assignment)
            .collect::<Result<Vec<_>>>()?,
        filter: statement
            .where_clause
            .as_deref()
            .map(normalize_expr_node)
            .transpose()?,
        returning: statement
            .returning_clause
            .as_ref()
            .map(|clause| {
                clause
                    .exprs
                    .iter()
                    .map(normalize_select_item)
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default(),
    };
    if let Some(alias) = statement
        .relation
        .as_ref()
        .and_then(|relation| relation.alias.as_ref())
    {
        let binding = super::dml_aliases::TargetAlias {
            alias: &alias.aliasname,
            table: &normalized.table_name,
        };
        for assignment in &mut normalized.assignments {
            binding.expr(&mut assignment.expr);
        }
        if let Some(filter) = &mut normalized.filter {
            binding.expr(filter);
        }
        binding.projection(&mut normalized.returning);
    }
    Ok(normalized)
}

fn normalize_delete(statement: &protobuf::DeleteStmt) -> Result<DeleteStatement> {
    if !statement.using_clause.is_empty() {
        return Err(unsupported(
            "DELETE ... USING is not supported in DecentDB 1.0",
        ));
    }
    let mut normalized = DeleteStatement {
        table_name: normalize_range_var(
            statement
                .relation
                .as_ref()
                .ok_or_else(|| unsupported("DELETE is missing a target table"))?,
        )?,
        filter: statement
            .where_clause
            .as_deref()
            .map(normalize_expr_node)
            .transpose()?,
        returning: statement
            .returning_clause
            .as_ref()
            .map(|clause| {
                clause
                    .exprs
                    .iter()
                    .map(normalize_select_item)
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default(),
    };
    if let Some(alias) = statement
        .relation
        .as_ref()
        .and_then(|relation| relation.alias.as_ref())
    {
        let binding = super::dml_aliases::TargetAlias {
            alias: &alias.aliasname,
            table: &normalized.table_name,
        };
        if let Some(filter) = &mut normalized.filter {
            binding.expr(filter);
        }
        binding.projection(&mut normalized.returning);
    }
    Ok(normalized)
}

fn normalize_create_table(
    statement: &protobuf::CreateStmt,
    generated_column_modes: &[bool],
) -> Result<CreateTableStatement> {
    let relation = statement
        .relation
        .as_ref()
        .ok_or_else(|| unsupported("CREATE TABLE is missing a relation name"))?;
    let table_name = normalize_range_var(relation)?;
    let mut columns = Vec::new();
    let mut constraints = Vec::new();
    let mut generated_mode_index = 0_usize;
    for element in &statement.table_elts {
        match node_kind(element)? {
            NodeEnum::ColumnDef(column) => {
                let generated_stored = generated_column_modes
                    .get(generated_mode_index)
                    .copied()
                    .unwrap_or(true);
                columns.push(normalize_column_definition(column, generated_stored)?);
                if column.constraints.iter().any(|constraint| {
                    matches!(
                        node_kind(constraint),
                        Ok(NodeEnum::Constraint(constraint))
                            if protobuf::ConstrType::try_from(constraint.contype)
                                .unwrap_or(protobuf::ConstrType::Undefined)
                                == protobuf::ConstrType::ConstrGenerated
                    )
                }) {
                    generated_mode_index += 1;
                }
            }
            NodeEnum::Constraint(constraint) => {
                constraints.push(normalize_table_constraint(constraint)?)
            }
            other => {
                return Err(unsupported(format!(
                    "CREATE TABLE element {} is not supported",
                    describe_node(other)
                )));
            }
        }
    }
    let primary_keys = columns
        .iter()
        .filter(|column| column.primary_key)
        .map(|column| column.name.as_str())
        .chain(
            constraints
                .iter()
                .filter_map(|constraint| match constraint {
                    TableConstraint::PrimaryKey { columns, .. } => {
                        Some(columns.iter().map(String::as_str))
                    }
                    _ => None,
                })
                .flatten(),
        )
        .collect::<Vec<_>>();
    for element in &statement.table_elts {
        if let NodeEnum::ColumnDef(column) = node_kind(element)?
            && is_serial_type(column.type_name.as_ref())?
            && (primary_keys.len() != 1
                || !crate::catalog::identifiers_equal(primary_keys[0], &column.colname))
        {
            return Err(unsupported(
                "SERIAL requires a single integer PRIMARY KEY in DecentDB",
            ));
        }
    }
    Ok(CreateTableStatement {
        table_name,
        temporary: relation.relpersistence == "t",
        if_not_exists: statement.if_not_exists,
        columns,
        constraints,
    })
}

fn normalize_create_table_as(
    statement: &protobuf::CreateTableAsStmt,
) -> Result<CreateTableAsStatement> {
    let objtype = protobuf::ObjectType::try_from(statement.objtype)
        .unwrap_or(protobuf::ObjectType::Undefined);
    if objtype != protobuf::ObjectType::ObjectTable {
        return Err(unsupported("CREATE MATERIALIZED VIEW is not supported"));
    }

    let into = statement
        .into
        .as_deref()
        .ok_or_else(|| unsupported("CREATE TABLE AS is missing target table"))?;
    if !into.options.is_empty() {
        return Err(unsupported(
            "CREATE TABLE AS WITH (...) options are not supported",
        ));
    }
    if !into.access_method.is_empty() {
        return Err(unsupported(
            "CREATE TABLE AS access methods are not supported",
        ));
    }
    if !into.table_space_name.is_empty() {
        return Err(unsupported("CREATE TABLE AS TABLESPACE is not supported"));
    }
    let on_commit = protobuf::OnCommitAction::try_from(into.on_commit)
        .unwrap_or(protobuf::OnCommitAction::Undefined);
    if on_commit != protobuf::OnCommitAction::OncommitNoop {
        return Err(unsupported(
            "CREATE TABLE AS ON COMMIT options are not supported",
        ));
    }

    let relation = into
        .rel
        .as_ref()
        .ok_or_else(|| unsupported("CREATE TABLE AS is missing target relation"))?;
    let table_name = normalize_range_var(relation)?;
    let temporary = relation.relpersistence == "t";
    let column_names = into
        .col_names
        .iter()
        .map(normalize_string_node)
        .collect::<Result<Vec<_>>>()?;
    let query =
        normalize_query(as_select_stmt(statement.query.as_deref().ok_or_else(
            || unsupported("CREATE TABLE AS is missing source query"),
        )?)?)?;
    Ok(CreateTableAsStatement {
        table_name,
        temporary,
        if_not_exists: statement.if_not_exists,
        column_names,
        query,
        with_data: !into.skip_data,
    })
}

fn normalize_column_definition(
    column: &protobuf::ColumnDef,
    generated_stored: bool,
) -> Result<ColumnDefinition> {
    if let Some(collation) = &column.coll_clause {
        let collation = normalize_collation_name(&collation.collname)?;
        if collation != Collation::Binary {
            return Err(unsupported(
                "persistent column collations other than BINARY are not supported in this compatibility slice",
            ));
        }
    }

    let mut primary_key = false;
    let mut unique = false;
    let mut not_null = column.is_not_null;
    let mut default = column
        .raw_default
        .as_deref()
        .map(normalize_expr_node)
        .transpose()?;
    let mut generated = None;
    let mut checks = Vec::new();
    let mut references = None;
    for constraint in &column.constraints {
        match node_kind(constraint)? {
            NodeEnum::Constraint(constraint) => {
                match protobuf::ConstrType::try_from(constraint.contype)
                    .unwrap_or(protobuf::ConstrType::Undefined)
                {
                    protobuf::ConstrType::ConstrPrimary => primary_key = true,
                    protobuf::ConstrType::ConstrUnique => unique = true,
                    protobuf::ConstrType::ConstrDefault => {
                        default = constraint
                            .raw_expr
                            .as_deref()
                            .map(normalize_expr_node)
                            .transpose()?;
                    }
                    protobuf::ConstrType::ConstrGenerated => {
                        if constraint.generated_when != "a" {
                            return Err(unsupported("only GENERATED ALWAYS columns are supported"));
                        }
                        generated = Some(normalize_expr_node(
                            constraint.raw_expr.as_deref().ok_or_else(|| {
                                unsupported("GENERATED ALWAYS column is missing its expression")
                            })?,
                        )?);
                    }
                    protobuf::ConstrType::ConstrCheck => checks.push(normalize_expr_node(
                        constraint.raw_expr.as_deref().ok_or_else(|| {
                            unsupported("CHECK constraint is missing its expression")
                        })?,
                    )?),
                    protobuf::ConstrType::ConstrForeign => {
                        references = Some(normalize_foreign_key_constraint(
                            constraint,
                            vec![column.colname.clone()],
                        )?)
                    }
                    protobuf::ConstrType::ConstrNull => {}
                    protobuf::ConstrType::ConstrNotnull => not_null = true,
                    other => {
                        return Err(unsupported(format!(
                            "column constraint {} is not supported",
                            other.as_str_name()
                        )));
                    }
                }
            }
            other => {
                return Err(unsupported(format!(
                    "column constraint element {} is not supported",
                    describe_node(other)
                )));
            }
        }
    }

    let type_name = column
        .type_name
        .as_ref()
        .ok_or_else(|| unsupported("column definition is missing a type"))?;
    let serial = is_serial_type(Some(type_name))?;
    let (column_type, spatial_type, enum_type) = if serial {
        not_null = true;
        (ColumnType::Int64, None, None)
    } else {
        normalize_column_type_name(type_name)?
    };
    if is_json_type(type_name)? {
        checks.push(Expr::Function {
            name: if column_type == ColumnType::Jsonb {
                "jsonb_valid".to_string()
            } else {
                "json_valid".to_string()
            },
            args: vec![Expr::Column {
                table: None,
                column: column.colname.clone(),
            }],
        });
    }
    Ok(ColumnDefinition {
        name: column.colname.clone(),
        column_type,
        spatial_type,
        enum_type,
        nullable: !not_null && !primary_key,
        default,
        generated,
        generated_stored,
        primary_key,
        unique,
        checks,
        references,
    })
}

fn normalize_table_constraint(constraint: &protobuf::Constraint) -> Result<TableConstraint> {
    let name = (!constraint.conname.is_empty()).then(|| constraint.conname.clone());
    match protobuf::ConstrType::try_from(constraint.contype)
        .unwrap_or(protobuf::ConstrType::Undefined)
    {
        protobuf::ConstrType::ConstrPrimary => Ok(TableConstraint::PrimaryKey {
            name,
            columns: normalize_constraint_keys(&constraint.keys)?,
        }),
        protobuf::ConstrType::ConstrUnique => Ok(TableConstraint::Unique {
            name,
            columns: normalize_constraint_keys(&constraint.keys)?,
        }),
        protobuf::ConstrType::ConstrCheck => Ok(TableConstraint::Check {
            name,
            expr: normalize_expr_node(
                constraint
                    .raw_expr
                    .as_deref()
                    .ok_or_else(|| unsupported("CHECK constraint is missing its expression"))?,
            )?,
        }),
        protobuf::ConstrType::ConstrForeign => Ok(TableConstraint::ForeignKey(
            normalize_foreign_key_constraint(
                constraint,
                normalize_constraint_keys(&constraint.fk_attrs)?,
            )?,
        )),
        other => Err(unsupported(format!(
            "table constraint {} is not supported",
            other.as_str_name()
        ))),
    }
}

fn normalize_foreign_key_constraint(
    constraint: &protobuf::Constraint,
    columns: Vec<String>,
) -> Result<ForeignKeyDefinition> {
    let referenced_table = normalize_range_var(
        constraint
            .pktable
            .as_ref()
            .ok_or_else(|| unsupported("foreign keys require an explicit parent table"))?,
    )?;
    Ok(ForeignKeyDefinition {
        name: (!constraint.conname.is_empty()).then(|| constraint.conname.clone()),
        columns,
        referenced_table,
        referenced_columns: normalize_constraint_keys(&constraint.pk_attrs)?,
        on_delete: normalize_fk_action(constraint.fk_del_action.as_str()),
        on_update: normalize_fk_action(constraint.fk_upd_action.as_str()),
    })
}

fn normalize_fk_action(action: &str) -> ForeignKeyActionSpec {
    match action {
        "a" | "" => ForeignKeyActionSpec::NoAction,
        "r" => ForeignKeyActionSpec::Restrict,
        "c" => ForeignKeyActionSpec::Cascade,
        "n" => ForeignKeyActionSpec::SetNull,
        _ => ForeignKeyActionSpec::NoAction,
    }
}

fn normalize_constraint_keys(nodes: &[protobuf::Node]) -> Result<Vec<String>> {
    nodes.iter().map(normalize_string_node).collect()
}

fn normalize_create_index(statement: &protobuf::IndexStmt) -> Result<CreateIndexStatement> {
    let access_method = if statement.access_method.is_empty() {
        "btree".to_string()
    } else {
        statement.access_method.clone()
    };
    if statement.concurrent {
        return Err(unsupported("CREATE INDEX CONCURRENTLY is not supported"));
    }
    Ok(CreateIndexStatement {
        index_name: statement.idxname.clone(),
        table_name: normalize_range_var(
            statement
                .relation
                .as_ref()
                .ok_or_else(|| unsupported("CREATE INDEX is missing a relation"))?,
        )?,
        unique: statement.unique,
        if_not_exists: statement.if_not_exists,
        access_method,
        columns: statement
            .index_params
            .iter()
            .map(|node| match node_kind(node)? {
                NodeEnum::IndexElem(index) if !index.name.is_empty() => {
                    normalize_index_collation(index)?;
                    Ok(IndexExpression::Column(index.name.clone()))
                }
                NodeEnum::IndexElem(index) if index.expr.is_some() => {
                    normalize_index_collation(index)?;
                    Ok(IndexExpression::Expr(normalize_expr_node(
                        index
                            .expr
                            .as_deref()
                            .ok_or_else(|| unsupported("index expression is missing its AST"))?,
                    )?))
                }
                _ => Err(unsupported("unsupported index key expression")),
            })
            .collect::<Result<Vec<_>>>()?,
        include_columns: statement
            .index_including_params
            .iter()
            .map(|node| match node_kind(node)? {
                NodeEnum::IndexElem(index) if !index.name.is_empty() => Ok(index.name.clone()),
                _ => Err(unsupported("unsupported index INCLUDE column")),
            })
            .collect::<Result<Vec<_>>>()?,
        predicate: statement
            .where_clause
            .as_deref()
            .map(normalize_expr_node)
            .transpose()?,
        options: normalize_index_options(&statement.options)?,
    })
}

fn normalize_index_options(nodes: &[protobuf::Node]) -> Result<Vec<IndexOption>> {
    nodes
        .iter()
        .map(|node| match node_kind(node)? {
            NodeEnum::DefElem(def) => {
                let value = def
                    .arg
                    .as_deref()
                    .map(normalize_index_option_value)
                    .transpose()?
                    .unwrap_or(Value::Bool(true));
                Ok(IndexOption {
                    name: def.defname.clone(),
                    value,
                })
            }
            other => Err(unsupported(format!(
                "unsupported CREATE INDEX option node {}",
                describe_node(other)
            ))),
        })
        .collect()
}

fn normalize_index_option_value(node: &protobuf::Node) -> Result<Value> {
    match node_kind(node)? {
        NodeEnum::AConst(value) => {
            let Expr::Literal(value) = normalize_const(value)? else {
                return Err(unsupported("CREATE INDEX option must be a literal"));
            };
            Ok(value)
        }
        NodeEnum::String(value) => Ok(Value::Text(value.sval.clone())),
        NodeEnum::Integer(value) => Ok(Value::Int64(i64::from(value.ival))),
        NodeEnum::Float(value) => Ok(Value::Text(value.fval.clone())),
        NodeEnum::Boolean(value) => Ok(Value::Bool(value.boolval)),
        other => Err(unsupported(format!(
            "unsupported CREATE INDEX option value {}",
            describe_node(other)
        ))),
    }
}

fn normalize_index_collation(index: &protobuf::IndexElem) -> Result<()> {
    if index.collation.is_empty() {
        return Ok(());
    }
    let collation = normalize_collation_name(&index.collation)?;
    if collation == Collation::Binary {
        Ok(())
    } else {
        Err(unsupported(
            "persistent index collations other than BINARY are not supported in this compatibility slice",
        ))
    }
}

fn normalize_create_view(
    statement: &protobuf::ViewStmt,
    _original_sql: &str,
) -> Result<CreateViewStatement> {
    let column_names = statement
        .aliases
        .iter()
        .map(normalize_string_node)
        .collect::<Result<Vec<_>>>()?;
    let view = statement
        .view
        .as_ref()
        .ok_or_else(|| unsupported("CREATE VIEW is missing a view name"))?;

    // Consume the IF NOT EXISTS flag that was set during the pre-rewrite step.
    let if_not_exists = take_pending_view_if_not_exists();

    Ok(CreateViewStatement {
        view_name: normalize_range_var(view)?,
        temporary: view.relpersistence == "t",
        replace: statement.replace,
        if_not_exists,
        column_names,
        query: normalize_query(as_select_stmt(
            statement
                .query
                .as_deref()
                .ok_or_else(|| unsupported("CREATE VIEW is missing its SELECT"))?,
        )?)?,
    })
}

fn normalize_explain(
    statement: &protobuf::ExplainStmt,
    original_sql: &str,
) -> Result<ExplainStatement> {
    let analyze = original_sql
        .to_ascii_uppercase()
        .contains("EXPLAIN ANALYZE");
    let query = statement
        .query
        .as_deref()
        .ok_or_else(|| unsupported("EXPLAIN is missing its inner statement"))?;
    Ok(ExplainStatement {
        analyze,
        statement: Box::new(normalize_statement(node_kind(query)?, original_sql)?),
    })
}

fn normalize_vacuum(statement: &protobuf::VacuumStmt) -> Result<Statement> {
    if statement.is_vacuumcmd {
        return Err(unsupported("VACUUM is not supported in DecentDB 1.0"));
    }
    if !statement.options.is_empty() {
        return Err(unsupported(
            "ANALYZE options are not supported in DecentDB 1.0",
        ));
    }
    if statement.rels.len() > 1 {
        return Err(unsupported(
            "ANALYZE only supports zero or one target table in DecentDB 1.0",
        ));
    }
    let table_name = statement
        .rels
        .first()
        .map(|relation| match node_kind(relation)? {
            NodeEnum::VacuumRelation(relation) => {
                if !relation.va_cols.is_empty() {
                    return Err(unsupported(
                        "ANALYZE column lists are not supported in DecentDB 1.0",
                    ));
                }
                normalize_range_var(
                    relation
                        .relation
                        .as_ref()
                        .ok_or_else(|| unsupported("ANALYZE is missing its target relation"))?,
                )
            }
            other => Err(unsupported(format!(
                "unexpected ANALYZE target {}",
                describe_node(other)
            ))),
        })
        .transpose()?;
    Ok(Statement::Analyze { table_name })
}

fn normalize_drop(statement: &protobuf::DropStmt) -> Result<Statement> {
    if statement.objects.len() != 1 {
        return Err(unsupported(
            "DROP statements must target exactly one object",
        ));
    }
    let name_parts = normalize_object_name_list(&statement.objects[0])?;
    let object_type = protobuf::ObjectType::try_from(statement.remove_type)
        .unwrap_or(protobuf::ObjectType::Undefined);
    match object_type {
        protobuf::ObjectType::ObjectTable => Ok(Statement::DropTable {
            name: join_name_parts(&name_parts),
            if_exists: statement.missing_ok,
        }),
        protobuf::ObjectType::ObjectIndex => Ok(Statement::DropIndex {
            name: join_name_parts(&name_parts),
            if_exists: statement.missing_ok,
        }),
        protobuf::ObjectType::ObjectView => Ok(Statement::DropView {
            name: join_name_parts(&name_parts),
            if_exists: statement.missing_ok,
        }),
        protobuf::ObjectType::ObjectTrigger => {
            if name_parts.len() < 2 {
                return Err(unsupported(
                    "DROP TRIGGER must include the target table name",
                ));
            }
            Ok(Statement::DropTrigger {
                name: name_parts
                    .last()
                    .cloned()
                    .ok_or_else(|| unsupported("DROP TRIGGER is missing the trigger name"))?,
                table_name: join_name_parts(&name_parts[..name_parts.len() - 1]),
                if_exists: statement.missing_ok,
            })
        }
        other => Err(unsupported(format!(
            "DROP {} is not supported in DecentDB 1.0",
            other.as_str_name()
        ))),
    }
}

fn normalize_create_schema(statement: &protobuf::CreateSchemaStmt) -> Result<Statement> {
    if statement.schemaname.is_empty() {
        return Err(unsupported("CREATE SCHEMA is missing schema name"));
    }
    if statement.authrole.is_some() {
        return Err(unsupported("CREATE SCHEMA AUTHORIZATION is not supported"));
    }
    if !statement.schema_elts.is_empty() {
        return Err(unsupported(
            "CREATE SCHEMA with nested schema elements is not supported",
        ));
    }
    Ok(Statement::CreateSchema {
        name: statement.schemaname.clone(),
        if_not_exists: statement.if_not_exists,
    })
}

fn normalize_rename(statement: &protobuf::RenameStmt) -> Result<Statement> {
    let rename_type = protobuf::ObjectType::try_from(statement.rename_type)
        .unwrap_or(protobuf::ObjectType::Undefined);
    match rename_type {
        protobuf::ObjectType::ObjectTable => Ok(Statement::AlterTable {
            table_name: normalize_range_var(
                statement
                    .relation
                    .as_ref()
                    .ok_or_else(|| unsupported("ALTER TABLE RENAME is missing the table"))?,
            )?,
            actions: vec![AlterTableAction::RenameTable {
                new_name: statement.newname.clone(),
            }],
        }),
        protobuf::ObjectType::ObjectView => Ok(Statement::AlterViewRename {
            view_name: normalize_range_var(
                statement
                    .relation
                    .as_ref()
                    .ok_or_else(|| unsupported("ALTER VIEW RENAME is missing the view name"))?,
            )?,
            new_name: statement.newname.clone(),
        }),
        protobuf::ObjectType::ObjectColumn => {
            Ok(Statement::AlterTable {
                table_name: normalize_range_var(statement.relation.as_ref().ok_or_else(|| {
                    unsupported("ALTER TABLE RENAME COLUMN is missing the table")
                })?)?,
                actions: vec![AlterTableAction::RenameColumn {
                    old_name: statement.subname.clone(),
                    new_name: statement.newname.clone(),
                }],
            })
        }
        other => Err(unsupported(format!(
            "RENAME on object type {} is not supported",
            other.as_str_name()
        ))),
    }
}

fn normalize_alter_table(
    statement: &protobuf::AlterTableStmt,
) -> Result<(String, Vec<AlterTableAction>)> {
    let table_name = normalize_range_var(
        statement
            .relation
            .as_ref()
            .ok_or_else(|| unsupported("ALTER TABLE is missing a target table"))?,
    )?;
    let actions = statement
        .cmds
        .iter()
        .map(|node| match node_kind(node)? {
            NodeEnum::AlterTableCmd(command) => normalize_alter_table_command(command),
            _ => Err(unsupported("unsupported ALTER TABLE action")),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((table_name, actions))
}

fn normalize_alter_table_command(command: &protobuf::AlterTableCmd) -> Result<AlterTableAction> {
    let subtype = protobuf::AlterTableType::try_from(command.subtype)
        .unwrap_or(protobuf::AlterTableType::Undefined);
    match subtype {
        protobuf::AlterTableType::AtAddColumn => {
            let definition = command
                .def
                .as_deref()
                .ok_or_else(|| unsupported("ALTER TABLE ADD COLUMN is missing a definition"))?;
            match node_kind(definition)? {
                NodeEnum::ColumnDef(column) => {
                    if is_serial_type(column.type_name.as_ref())? {
                        return Err(unsupported(
                            "SERIAL is not supported by ALTER TABLE ADD COLUMN",
                        ));
                    }
                    Ok(AlterTableAction::AddColumn(normalize_column_definition(
                        column, true,
                    )?))
                }
                _ => Err(unsupported("unsupported ALTER TABLE ADD COLUMN definition")),
            }
        }
        protobuf::AlterTableType::AtDropColumn => Ok(AlterTableAction::DropColumn {
            column_name: command.name.clone(),
        }),
        protobuf::AlterTableType::AtAlterColumnType => {
            let type_node = command
                .def
                .as_deref()
                .ok_or_else(|| unsupported("ALTER TABLE ALTER COLUMN TYPE is missing a type"))?;
            match node_kind(type_node)? {
                NodeEnum::TypeName(type_name) => {
                    if is_json_type(type_name)? {
                        return Err(unsupported(
                            "ALTER COLUMN TYPE to JSON/JSONB is not supported",
                        ));
                    }
                    Ok(AlterTableAction::AlterColumnType {
                        column_name: command.name.clone(),
                        new_type: normalize_type_name(type_name)?,
                    })
                }
                NodeEnum::ColumnDef(column) => {
                    let type_name = column
                        .type_name
                        .as_ref()
                        .ok_or_else(|| unsupported("ALTER COLUMN TYPE is missing its type"))?;
                    if is_json_type(type_name)? {
                        return Err(unsupported(
                            "ALTER COLUMN TYPE to JSON/JSONB is not supported",
                        ));
                    }
                    Ok(AlterTableAction::AlterColumnType {
                        column_name: command.name.clone(),
                        new_type: normalize_type_name(type_name)?,
                    })
                }
                _ => Err(unsupported("unsupported ALTER TABLE type specification")),
            }
        }
        protobuf::AlterTableType::AtAddConstraint => {
            let definition = command
                .def
                .as_deref()
                .ok_or_else(|| unsupported("ALTER TABLE ADD CONSTRAINT is missing a definition"))?;
            match node_kind(definition)? {
                NodeEnum::Constraint(constraint) => Ok(AlterTableAction::AddConstraint(
                    normalize_table_constraint(constraint)?,
                )),
                _ => Err(unsupported(
                    "unsupported ALTER TABLE ADD CONSTRAINT definition",
                )),
            }
        }
        protobuf::AlterTableType::AtDropConstraint => Ok(AlterTableAction::DropConstraint {
            constraint_name: command.name.clone(),
        }),
        other => Err(unsupported(format!(
            "ALTER TABLE action {} is not supported",
            other.as_str_name()
        ))),
    }
}

fn normalize_create_trigger(
    statement: &protobuf::CreateTrigStmt,
    original_sql: &str,
) -> Result<CreateTriggerStatement> {
    if statement.replace || statement.isconstraint || !statement.row {
        return Err(unsupported(
            "only CREATE TRIGGER ... FOR EACH ROW is supported in DecentDB 1.0",
        ));
    }
    let function_name = normalize_qualified_name(&statement.funcname)?;
    if function_name != "decentdb_exec_sql" {
        return Err(unsupported(
            "trigger action must call decentdb_exec_sql('<single DML SQL>')",
        ));
    }
    let action_sql = statement
        .args
        .first()
        .and_then(|node| match node_kind(node).ok()? {
            NodeEnum::String(value) => Some(value.sval.clone()),
            _ => None,
        })
        .ok_or_else(|| unsupported("trigger action SQL must be a single string literal"))?;
    let upper_sql = original_sql.to_ascii_uppercase();
    let kind = if upper_sql.contains("INSTEAD OF") {
        TriggerKindSpec::InsteadOf
    } else if upper_sql.contains("AFTER") {
        TriggerKindSpec::After
    } else {
        return Err(unsupported("unsupported trigger timing"));
    };
    let event = if upper_sql.contains(" INSERT ") {
        TriggerEventSpec::Insert
    } else if upper_sql.contains(" UPDATE ") {
        TriggerEventSpec::Update
    } else if upper_sql.contains(" DELETE ") {
        TriggerEventSpec::Delete
    } else {
        return Err(unsupported("unsupported trigger event"));
    };
    Ok(CreateTriggerStatement {
        trigger_name: statement.trigname.clone(),
        target_name: normalize_range_var(
            statement
                .relation
                .as_ref()
                .ok_or_else(|| unsupported("CREATE TRIGGER is missing its target relation"))?,
        )?,
        kind,
        event,
        action_sql,
    })
}

fn normalize_select_item(node: &protobuf::Node) -> Result<SelectItem> {
    match node_kind(node)? {
        NodeEnum::ResTarget(target) => {
            if let Some(value) = target.val.as_deref() {
                match node_kind(value)? {
                    NodeEnum::ColumnRef(column) if column.fields.len() == 1 => {
                        if matches!(node_kind(&column.fields[0])?, NodeEnum::AStar(_)) {
                            return Ok(SelectItem::Wildcard);
                        }
                    }
                    NodeEnum::ColumnRef(column) if column.fields.len() == 2 => {
                        if matches!(node_kind(&column.fields[1])?, NodeEnum::AStar(_)) {
                            return Ok(SelectItem::QualifiedWildcard(normalize_string_node(
                                &column.fields[0],
                            )?));
                        }
                    }
                    _ => {}
                }
            }
            Ok(SelectItem::Expr {
                expr: normalize_expr_node(
                    target
                        .val
                        .as_deref()
                        .ok_or_else(|| unsupported("SELECT target is missing its value"))?,
                )?,
                alias: (!target.name.is_empty()).then(|| target.name.clone()),
            })
        }
        other => Err(unsupported(format!(
            "select item {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_from_item(node: &protobuf::Node) -> Result<FromItem> {
    match node_kind(node)? {
        NodeEnum::RangeVar(range) => Ok(FromItem::Table {
            name: normalize_range_var(range)?,
            alias: range.alias.as_ref().map(|alias| alias.aliasname.clone()),
        }),
        NodeEnum::RangeSubselect(range) => Ok(FromItem::Subquery {
            query: Box::new(normalize_query(as_select_stmt(
                range
                    .subquery
                    .as_deref()
                    .ok_or_else(|| unsupported("subquery is missing its SELECT"))?,
            )?)?),
            alias: range
                .alias
                .as_ref()
                .map(|alias| alias.aliasname.clone())
                .ok_or_else(|| {
                    unsupported("subqueries in FROM require an alias (e.g. `SELECT ... FROM (SELECT ...) AS alias`)")
                })?,
            column_names: normalize_alias_column_names(range.alias.as_ref())?,
            lateral: range.lateral,
        }),
        NodeEnum::RangeFunction(range) => normalize_range_function(range),
        NodeEnum::JoinExpr(join) => Ok(FromItem::Join {
            left: Box::new(normalize_from_item(
                join.larg
                    .as_deref()
                    .ok_or_else(|| unsupported("JOIN is missing its left input"))?,
            )?),
            right: Box::new(normalize_from_item(
                join.rarg
                    .as_deref()
                    .ok_or_else(|| unsupported("JOIN is missing its right input"))?,
            )?),
            kind: match protobuf::JoinType::try_from(join.jointype)
                .unwrap_or(protobuf::JoinType::Undefined)
            {
                protobuf::JoinType::JoinInner
                    if join.quals.is_none() && !join.is_natural && join.using_clause.is_empty() =>
                {
                    JoinKind::Cross
                }
                protobuf::JoinType::JoinInner => JoinKind::Inner,
                protobuf::JoinType::JoinLeft => JoinKind::Left,
                protobuf::JoinType::JoinRight => JoinKind::Right,
                protobuf::JoinType::JoinFull => JoinKind::Full,
                other => {
                    return Err(unsupported(format!(
                        "join type {} is not supported",
                        other.as_str_name()
                    )))
                }
            },
            constraint: if join.is_natural {
                JoinConstraint::Natural
            } else if !join.using_clause.is_empty() {
                JoinConstraint::Using(
                    join.using_clause
                        .iter()
                        .map(normalize_string_node)
                        .collect::<Result<Vec<_>>>()?,
                )
            } else {
                JoinConstraint::On(match join.quals.as_deref() {
                    Some(quals) => normalize_expr_node(quals)?,
                    None => Expr::Literal(Value::Bool(true)),
                })
            },
        }),
        other => Err(unsupported(format!(
            "FROM source {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_range_function(range: &protobuf::RangeFunction) -> Result<FromItem> {
    if range.ordinality {
        return Err(unsupported("WITH ORDINALITY is not supported"));
    }
    if range.is_rowsfrom {
        return Err(unsupported("ROWS FROM (...) is not supported"));
    }
    if !range.coldeflist.is_empty() {
        return Err(unsupported(
            "table-function column definitions are not supported",
        ));
    }
    if range.functions.len() != 1 {
        return Err(unsupported(
            "FROM only supports one table function at a time in DecentDB v0",
        ));
    }
    let function = range
        .functions
        .first()
        .ok_or_else(|| unsupported("table function is missing its call"))?;
    let NodeEnum::List(list) = node_kind(function)? else {
        return Err(unsupported("table function entry is malformed"));
    };
    let call = list
        .items
        .first()
        .ok_or_else(|| unsupported("table function is missing its call"))?;
    let NodeEnum::FuncCall(call) = node_kind(call)? else {
        return Err(unsupported("table function entry is malformed"));
    };
    let name = normalize_qualified_name(&call.funcname)?;
    let args = call
        .args
        .iter()
        .map(normalize_expr_container)
        .collect::<Result<Vec<_>>>()?;
    Ok(FromItem::Function {
        name,
        args,
        alias: range.alias.as_ref().map(|alias| alias.aliasname.clone()),
        lateral: range.lateral,
    })
}

fn normalize_assignment(node: &protobuf::Node) -> Result<Assignment> {
    match node_kind(node)? {
        NodeEnum::ResTarget(target) => Ok(Assignment {
            column_name: if target.name.is_empty() {
                return Err(unsupported("assignment target is missing its column name"));
            } else {
                target.name.clone()
            },
            expr: normalize_expr_node(
                target
                    .val
                    .as_deref()
                    .ok_or_else(|| unsupported("assignment target is missing its value"))?,
            )?,
        }),
        other => Err(unsupported(format!(
            "assignment node {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_order_by_node(node: &protobuf::Node) -> Result<OrderBy> {
    match node_kind(node)? {
        NodeEnum::SortBy(sort) => {
            let expr = normalize_expr_node(
                sort.node
                    .as_deref()
                    .ok_or_else(|| unsupported("ORDER BY term is missing its expression"))?,
            )?;
            let (expr, collation) = split_collation_expr(expr);
            let nulls_first = match protobuf::SortByNulls::try_from(sort.sortby_nulls)
                .unwrap_or(protobuf::SortByNulls::SortbyNullsDefault)
            {
                protobuf::SortByNulls::SortbyNullsFirst => Some(true),
                protobuf::SortByNulls::SortbyNullsLast => Some(false),
                protobuf::SortByNulls::SortbyNullsDefault | protobuf::SortByNulls::Undefined => {
                    None
                }
            };
            Ok(OrderBy {
                expr,
                descending: matches!(
                    protobuf::SortByDir::try_from(sort.sortby_dir)
                        .unwrap_or(protobuf::SortByDir::SortbyDefault),
                    protobuf::SortByDir::SortbyDesc
                ),
                nulls_first,
                collation,
            })
        }
        other => Err(unsupported(format!(
            "ORDER BY node {} is not supported",
            describe_node(other)
        ))),
    }
}

fn split_collation_expr(expr: Expr) -> (Expr, Option<Collation>) {
    match expr {
        Expr::Collate { expr, collation } => (*expr, Some(collation)),
        other => (other, None),
    }
}

fn normalize_expr_container(node: &protobuf::Node) -> Result<Expr> {
    normalize_expr_node(node)
}

fn normalize_expr_node(node: &protobuf::Node) -> Result<Expr> {
    match node_kind(node)? {
        NodeEnum::SetToDefault(_) => Ok(Expr::Default),
        NodeEnum::AConst(value) => normalize_const(value),
        NodeEnum::ColumnRef(column) => normalize_column_ref(column),
        NodeEnum::ParamRef(parameter) => {
            let number = usize::try_from(parameter.number)
                .map_err(|_| unsupported("parameter number is out of range"))?;
            if number == 0 {
                return Err(unsupported("parameter numbers start at $1"));
            }
            Ok(Expr::Parameter(number))
        }
        NodeEnum::AExpr(expr) => normalize_aexpr(expr),
        NodeEnum::BoolExpr(expr) => normalize_bool_expr(expr),
        NodeEnum::FuncCall(call) => normalize_function_call(call),
        NodeEnum::TypeCast(cast) => normalize_type_cast(cast),
        NodeEnum::CaseExpr(case) => normalize_case_expr(case),
        NodeEnum::RowExpr(row) => Ok(Expr::Row(
            row.args
                .iter()
                .map(normalize_expr_container)
                .collect::<Result<Vec<_>>>()?,
        )),
        NodeEnum::NullTest(test) => Ok(Expr::IsNull {
            expr: Box::new(normalize_expr_node(
                test.arg
                    .as_deref()
                    .ok_or_else(|| unsupported("NULL test is missing its expression"))?,
            )?),
            negated: matches!(
                protobuf::NullTestType::try_from(test.nulltesttype)
                    .unwrap_or(protobuf::NullTestType::IsNull),
                protobuf::NullTestType::IsNotNull
            ),
        }),
        NodeEnum::SqlvalueFunction(value) => normalize_sql_value_function(value),
        NodeEnum::CoalesceExpr(expr) => Ok(Expr::Function {
            name: "coalesce".to_string(),
            args: expr
                .args
                .iter()
                .map(normalize_expr_container)
                .collect::<Result<Vec<_>>>()?,
        }),
        NodeEnum::NullIfExpr(expr) => Ok(Expr::Function {
            name: "nullif".to_string(),
            args: expr
                .args
                .iter()
                .map(normalize_expr_container)
                .collect::<Result<Vec<_>>>()?,
        }),
        NodeEnum::SubLink(link) => normalize_sublink(link),
        NodeEnum::MinMaxExpr(expr) => Ok(Expr::Function {
            name: match protobuf::MinMaxOp::try_from(expr.op)
                .unwrap_or(protobuf::MinMaxOp::Undefined)
            {
                protobuf::MinMaxOp::IsGreatest => "greatest",
                protobuf::MinMaxOp::IsLeast => "least",
                _ => return Err(unsupported("MIN/MAX expression operator is not supported")),
            }
            .to_string(),
            args: expr
                .args
                .iter()
                .map(normalize_expr_container)
                .collect::<Result<Vec<_>>>()?,
        }),
        NodeEnum::AArrayExpr(array) => Ok(Expr::Function {
            name: "array".to_string(),
            args: array
                .elements
                .iter()
                .map(normalize_expr_container)
                .collect::<Result<Vec<_>>>()?,
        }),
        NodeEnum::JsonArrayConstructor(array) => normalize_json_array_constructor(array),
        NodeEnum::JsonValueExpr(expr) => normalize_json_value_expr(expr),
        NodeEnum::CollateClause(collate) => {
            let collation = normalize_collation_name(&collate.collname)?;
            Ok(Expr::Collate {
                expr: Box::new(normalize_expr_node(collate.arg.as_deref().ok_or_else(
                    || unsupported("COLLATE clause is missing its expression"),
                )?)?),
                collation,
            })
        }
        NodeEnum::CollateExpr(collate) => Ok(Expr::Collate {
            expr: Box::new(normalize_expr_node(collate.arg.as_deref().ok_or_else(
                || unsupported("COLLATE expression is missing its expression"),
            )?)?),
            collation: Collation::Binary,
        }),
        other => Err(unsupported(format!(
            "expression node {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_collation_name(nodes: &[protobuf::Node]) -> Result<Collation> {
    let name = normalize_qualified_name(nodes)?.to_ascii_lowercase();
    match name.as_str() {
        "binary" | "pg_catalog.binary" => Ok(Collation::Binary),
        "nocase" | "no_case" => Ok(Collation::NoCase),
        "rtrim" => Ok(Collation::RTrim),
        other => Ok(Collation::Extension(other.to_string())),
    }
}

fn normalize_json_array_constructor(array: &protobuf::JsonArrayConstructor) -> Result<Expr> {
    if array.output.is_some() {
        return Err(unsupported("JSON_ARRAY output clauses are not supported"));
    }
    Ok(Expr::Function {
        name: "json_array".to_string(),
        args: array
            .exprs
            .iter()
            .map(normalize_expr_container)
            .collect::<Result<Vec<_>>>()?,
    })
}

fn normalize_json_value_expr(expr: &protobuf::JsonValueExpr) -> Result<Expr> {
    let node = expr
        .raw_expr
        .as_deref()
        .or(expr.formatted_expr.as_deref())
        .ok_or_else(|| unsupported("JSON value expression is missing its input"))?;
    normalize_expr_node(node)
}

fn normalize_sql_value_function(value: &protobuf::SqlValueFunction) -> Result<Expr> {
    let name = match protobuf::SqlValueFunctionOp::try_from(value.op)
        .unwrap_or(protobuf::SqlValueFunctionOp::SqlvalueFunctionOpUndefined)
    {
        protobuf::SqlValueFunctionOp::SvfopCurrentDate => "current_date",
        protobuf::SqlValueFunctionOp::SvfopCurrentTime => "current_time",
        protobuf::SqlValueFunctionOp::SvfopCurrentTimestamp => "current_timestamp",
        protobuf::SqlValueFunctionOp::SvfopLocaltime => "localtime",
        protobuf::SqlValueFunctionOp::SvfopLocaltimestamp => "localtimestamp",
        protobuf::SqlValueFunctionOp::SvfopCurrentTimeN
        | protobuf::SqlValueFunctionOp::SvfopCurrentTimestampN
        | protobuf::SqlValueFunctionOp::SvfopLocaltimeN
        | protobuf::SqlValueFunctionOp::SvfopLocaltimestampN => {
            return Err(unsupported(
                "CURRENT_TIME/LOCALTIME/CURRENT_TIMESTAMP/LOCALTIMESTAMP precision modifiers are not supported yet",
            ));
        }
        other => {
            return Err(unsupported(format!(
                "SQL value function {} is not supported",
                other.as_str_name()
            )));
        }
    };
    Ok(Expr::Function {
        name: name.to_string(),
        args: Vec::new(),
    })
}

fn normalize_const(value: &protobuf::AConst) -> Result<Expr> {
    if value.isnull {
        return Ok(Expr::Literal(Value::Null));
    }
    Ok(Expr::Literal(match value.val.as_ref() {
        Some(protobuf::a_const::Val::Ival(value)) => Value::Int64(i64::from(value.ival)),
        Some(protobuf::a_const::Val::Fval(value)) => Value::Float64(
            value
                .fval
                .parse::<f64>()
                .map_err(|_| unsupported("invalid floating-point literal"))?,
        ),
        Some(protobuf::a_const::Val::Boolval(value)) => Value::Bool(value.boolval),
        Some(protobuf::a_const::Val::Sval(value)) => Value::Text(value.sval.clone()),
        Some(protobuf::a_const::Val::Bsval(value)) => {
            normalize_binary_string_literal(&value.bsval)?
        }
        None => Value::Null,
    }))
}

fn normalize_binary_string_literal(raw: &str) -> Result<Value> {
    let Some(hex) = raw.strip_prefix('x').or_else(|| raw.strip_prefix('X')) else {
        return Ok(Value::Text(raw.to_string()));
    };
    Ok(Value::Blob(crate::record::value::parse_hex_blob(hex)?))
}

fn normalize_type_cast(cast: &protobuf::TypeCast) -> Result<Expr> {
    let expr = normalize_expr_node(
        cast.arg
            .as_deref()
            .ok_or_else(|| unsupported("CAST is missing its expression"))?,
    )?;
    let type_name = cast
        .type_name
        .as_ref()
        .ok_or_else(|| unsupported("CAST is missing its target type"))?;
    let raw = normalize_qualified_name(&type_name.names)?.to_ascii_lowercase();
    if is_json_type(type_name)? {
        return Ok(Expr::Function {
            name: "json".to_string(),
            args: vec![expr],
        });
    }
    if raw == "interval" || raw == "pg_catalog.interval" {
        return Ok(Expr::Function {
            name: "interval".to_string(),
            args: vec![expr],
        });
    }
    Ok(Expr::Cast {
        expr: Box::new(expr),
        target_type: normalize_type_name(type_name)?,
    })
}

fn normalize_column_ref(column: &protobuf::ColumnRef) -> Result<Expr> {
    let parts = column
        .fields
        .iter()
        .filter_map(|field| match node_kind(field).ok()? {
            NodeEnum::String(value) => Some(value.sval.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    match parts.as_slice() {
        [column] => Ok(Expr::Column {
            table: None,
            column: column.clone(),
        }),
        [table, column] => Ok(Expr::Column {
            table: Some(table.clone()),
            column: column.clone(),
        }),
        _ => Err(unsupported("unsupported column reference shape")),
    }
}

fn normalize_aexpr(expr: &protobuf::AExpr) -> Result<Expr> {
    let kind = protobuf::AExprKind::try_from(expr.kind).unwrap_or(protobuf::AExprKind::Undefined);
    match kind {
        protobuf::AExprKind::AexprOp
        | protobuf::AExprKind::AexprOpAny
        | protobuf::AExprKind::AexprOpAll
        | protobuf::AExprKind::AexprDistinct
        | protobuf::AExprKind::AexprNotDistinct => {
            let operator = normalize_operator_name(&expr.name)?;
            if kind == protobuf::AExprKind::AexprOp && operator == "-" && expr.lexpr.is_none() {
                return Ok(Expr::Unary {
                    op: UnaryOp::Negate,
                    expr: Box::new(normalize_expr_node(
                        expr.rexpr
                            .as_deref()
                            .ok_or_else(|| unsupported("unary - is missing its operand"))?,
                    )?),
                });
            }
            if matches!(
                kind,
                protobuf::AExprKind::AexprOpAny | protobuf::AExprKind::AexprOpAll
            ) {
                let left = normalize_expr_node(expr.lexpr.as_deref().ok_or_else(|| {
                    unsupported("subquery comparison is missing its left operand")
                })?)?;
                let right = expr
                    .rexpr
                    .as_deref()
                    .ok_or_else(|| unsupported("subquery comparison is missing its subquery"))?;
                return normalize_compare_subquery(kind, &operator, left, right);
            }
            Ok(Expr::Binary {
                left: Box::new(normalize_expr_node(expr.lexpr.as_deref().ok_or_else(
                    || unsupported("binary operator is missing its left operand"),
                )?)?),
                op: match (kind, operator.as_str()) {
                    (protobuf::AExprKind::AexprDistinct, _) => BinaryOp::IsDistinctFrom,
                    (protobuf::AExprKind::AexprNotDistinct, _) => BinaryOp::IsNotDistinctFrom,
                    (_, "=") => BinaryOp::Eq,
                    (_, "<>") | (_, "!=") => BinaryOp::NotEq,
                    (_, "<") => BinaryOp::Lt,
                    (_, "<=") => BinaryOp::LtEq,
                    (_, ">") => BinaryOp::Gt,
                    (_, ">=") => BinaryOp::GtEq,
                    (_, "~") => BinaryOp::RegexMatch,
                    (_, "~*") => BinaryOp::RegexMatchCaseInsensitive,
                    (_, "!~") => BinaryOp::RegexNotMatch,
                    (_, "!~*") => BinaryOp::RegexNotMatchCaseInsensitive,
                    (_, "+") => BinaryOp::Add,
                    (_, "-") => BinaryOp::Sub,
                    (_, "*") => BinaryOp::Mul,
                    (_, "/") => BinaryOp::Div,
                    (_, "%") => BinaryOp::Mod,
                    (_, "||") => BinaryOp::Concat,
                    (_, "->") => BinaryOp::JsonExtract,
                    (_, "->>") => BinaryOp::JsonExtractText,
                    (_, "<->") => BinaryOp::Distance,
                    _ => return Err(unsupported(format!("operator {operator} is not supported"))),
                },
                right: Box::new(normalize_expr_node(expr.rexpr.as_deref().ok_or_else(
                    || unsupported("binary operator is missing its right operand"),
                )?)?),
            })
        }
        protobuf::AExprKind::AexprIn => {
            let row = expr
                .rexpr
                .as_deref()
                .ok_or_else(|| unsupported("IN is missing its right-hand values"))?;
            let negated = match expr.name.first().and_then(|node| node_kind(node).ok()) {
                Some(NodeEnum::String(s)) => s.sval == "<>",
                _ => false,
            };
            let left = Box::new(normalize_expr_node(
                expr.lexpr
                    .as_deref()
                    .ok_or_else(|| unsupported("IN is missing its left operand"))?,
            )?);
            match node_kind(row)? {
                NodeEnum::List(list) => Ok(Expr::InList {
                    expr: left,
                    items: list
                        .items
                        .iter()
                        .map(normalize_expr_container)
                        .collect::<Result<Vec<_>>>()?,
                    negated,
                }),
                NodeEnum::SelectStmt(select) => Ok(Expr::InSubquery {
                    expr: left,
                    query: Box::new(normalize_query(select)?),
                    negated,
                }),
                _ => Err(unsupported(
                    "IN only supports explicit value lists or subquery expressions",
                )),
            }
        }
        protobuf::AExprKind::AexprLike | protobuf::AExprKind::AexprIlike => {
            let operator = normalize_operator_name(&expr.name)?;
            let (pattern, escape) = normalize_like_pattern(
                expr.rexpr
                    .as_deref()
                    .ok_or_else(|| unsupported("LIKE is missing its pattern"))?,
            )?;
            let negated = matches!(operator.as_str(), "!~~" | "!~~*");
            Ok(Expr::Like {
                expr: Box::new(normalize_expr_node(
                    expr.lexpr
                        .as_deref()
                        .ok_or_else(|| unsupported("LIKE is missing its left operand"))?,
                )?),
                pattern: Box::new(pattern),
                escape: escape.map(Box::new),
                case_insensitive: kind == protobuf::AExprKind::AexprIlike
                    || matches!(operator.as_str(), "~~*" | "!~~*"),
                negated,
            })
        }
        protobuf::AExprKind::AexprBetween | protobuf::AExprKind::AexprNotBetween => {
            let bounds = match node_kind(
                expr.rexpr
                    .as_deref()
                    .ok_or_else(|| unsupported("BETWEEN is missing its bounds"))?,
            )? {
                NodeEnum::List(list) if list.items.len() == 2 => list.items.as_slice(),
                _ => return Err(unsupported("BETWEEN requires exactly two bounds")),
            };
            Ok(Expr::Between {
                expr: Box::new(normalize_expr_node(
                    expr.lexpr
                        .as_deref()
                        .ok_or_else(|| unsupported("BETWEEN is missing its left operand"))?,
                )?),
                low: Box::new(normalize_expr_container(&bounds[0])?),
                high: Box::new(normalize_expr_container(&bounds[1])?),
                negated: kind == protobuf::AExprKind::AexprNotBetween,
            })
        }
        protobuf::AExprKind::AexprNullif => {
            let left = normalize_expr_node(
                expr.lexpr
                    .as_deref()
                    .ok_or_else(|| unsupported("NULLIF is missing its left operand"))?,
            )?;
            let right = normalize_expr_node(
                expr.rexpr
                    .as_deref()
                    .ok_or_else(|| unsupported("NULLIF is missing its right operand"))?,
            )?;
            Ok(Expr::Case {
                operand: None,
                branches: vec![(
                    Expr::Binary {
                        left: Box::new(left.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(right),
                    },
                    Expr::Literal(Value::Null),
                )],
                else_expr: Some(Box::new(left)),
            })
        }
        other => Err(unsupported(format!(
            "expression kind {} is not supported",
            other.as_str_name()
        ))),
    }
}

fn normalize_compare_subquery(
    kind: protobuf::AExprKind,
    operator: &str,
    left: Expr,
    right: &protobuf::Node,
) -> Result<Expr> {
    let op = match operator {
        "=" => BinaryOp::Eq,
        "<>" | "!=" => BinaryOp::NotEq,
        "<" => BinaryOp::Lt,
        "<=" => BinaryOp::LtEq,
        ">" => BinaryOp::Gt,
        ">=" => BinaryOp::GtEq,
        _ => {
            return Err(unsupported(format!(
                "subquery comparison operator {operator} is not supported"
            )));
        }
    };
    let NodeEnum::SubLink(link) = node_kind(right)? else {
        return Err(unsupported(
            "subquery comparison requires a subquery right-hand side",
        ));
    };
    let quantifier = match kind {
        protobuf::AExprKind::AexprOpAny => SubqueryQuantifier::Any,
        protobuf::AExprKind::AexprOpAll => SubqueryQuantifier::All,
        _ => {
            return Err(unsupported(format!(
                "subquery comparison kind {} is not supported",
                kind.as_str_name()
            )));
        }
    };
    let expected_sub_link = match quantifier {
        SubqueryQuantifier::Any => protobuf::SubLinkType::AnySublink,
        SubqueryQuantifier::All => protobuf::SubLinkType::AllSublink,
    };
    let actual_sub_link = protobuf::SubLinkType::try_from(link.sub_link_type)
        .unwrap_or(protobuf::SubLinkType::Undefined);
    if actual_sub_link != expected_sub_link {
        return Err(unsupported(format!(
            "subquery comparison expected {}, got {}",
            expected_sub_link.as_str_name(),
            actual_sub_link.as_str_name()
        )));
    }
    let query =
        normalize_query(as_select_stmt(link.subselect.as_deref().ok_or_else(
            || unsupported("subquery comparison is missing its SELECT"),
        )?)?)?;
    Ok(Expr::CompareSubquery {
        expr: Box::new(left),
        op,
        quantifier,
        query: Box::new(query),
    })
}

fn normalize_bool_expr(expr: &protobuf::BoolExpr) -> Result<Expr> {
    let args = expr
        .args
        .iter()
        .map(normalize_expr_container)
        .collect::<Result<Vec<_>>>()?;
    match protobuf::BoolExprType::try_from(expr.boolop).unwrap_or(protobuf::BoolExprType::AndExpr) {
        protobuf::BoolExprType::NotExpr => Ok(Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(
                args.into_iter()
                    .next()
                    .ok_or_else(|| unsupported("NOT is missing its operand"))?,
            ),
        }),
        protobuf::BoolExprType::AndExpr => fold_binary(BinaryOp::And, args),
        protobuf::BoolExprType::OrExpr => fold_binary(BinaryOp::Or, args),
        protobuf::BoolExprType::Undefined => Err(unsupported("unsupported boolean expression")),
    }
}

fn normalize_function_call(call: &protobuf::FuncCall) -> Result<Expr> {
    let name = normalize_qualified_name(&call.funcname)?;
    let args = call
        .args
        .iter()
        .map(normalize_expr_container)
        .collect::<Result<Vec<_>>>()?;
    if call.over.is_some() {
        let supports_window = matches!(
            name.as_str(),
            "row_number"
                | "rank"
                | "dense_rank"
                | "lag"
                | "lead"
                | "first_value"
                | "last_value"
                | "nth_value"
                | "ntile"
                | "percent_rank"
                | "cume_dist"
                | "count"
                | "sum"
                | "avg"
                | "min"
                | "max"
                | "total"
                | "stddev"
                | "stddev_samp"
                | "stddev_pop"
                | "variance"
                | "var_samp"
                | "var_pop"
                | "bool_and"
                | "bool_or"
        );
        if !supports_window {
            return Err(unsupported(format!(
                "unsupported window function {} in OVER (...) clause",
                name.to_ascii_uppercase()
            )));
        }
        let window = call
            .over
            .as_deref()
            .ok_or_else(|| unsupported("window function is missing its OVER clause"))?;
        let requires_order = matches!(
            name.as_str(),
            "row_number"
                | "rank"
                | "dense_rank"
                | "lag"
                | "lead"
                | "first_value"
                | "last_value"
                | "nth_value"
                | "ntile"
                | "percent_rank"
                | "cume_dist"
        );
        if requires_order && window.order_clause.is_empty() {
            return Err(unsupported(
                "window functions require ORDER BY in OVER (...)",
            ));
        }
        let partition_by = window
            .partition_clause
            .iter()
            .map(normalize_expr_container)
            .collect::<Result<Vec<_>>>()?;
        let order_by = window
            .order_clause
            .iter()
            .map(normalize_order_by_node)
            .collect::<Result<Vec<_>>>()?;
        let frame = normalize_window_frame(window)?;
        if frame.is_some() && order_by.is_empty() {
            return Err(unsupported(
                "window frame clauses require ORDER BY in OVER (...)",
            ));
        }
        return if name == "row_number" {
            Ok(Expr::RowNumber {
                partition_by,
                order_by,
                frame,
            })
        } else {
            Ok(Expr::WindowFunction {
                name,
                args,
                partition_by,
                order_by,
                frame,
                distinct: call.agg_distinct,
                star: call.agg_star,
            })
        };
    }
    if matches!(
        name.as_str(),
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "group_concat"
            | "string_agg"
            | "total"
            | "stddev"
            | "stddev_samp"
            | "stddev_pop"
            | "variance"
            | "var_samp"
            | "var_pop"
            | "bool_and"
            | "bool_or"
            | "array_agg"
            | "median"
            | "percentile_cont"
            | "percentile_disc"
            | "mode"
            | "corr"
            | "covar_samp"
            | "covar_pop"
            | "regr_count"
            | "regr_slope"
            | "regr_intercept"
            | "regr_r2"
            | "regr_avgx"
            | "regr_avgy"
            | "regr_sxx"
            | "regr_syy"
            | "regr_sxy"
    ) {
        if call.agg_filter.is_some() {
            return Err(unsupported("aggregate FILTER clauses are not supported"));
        }
        let order_by = call
            .agg_order
            .iter()
            .map(normalize_order_by_node)
            .collect::<Result<Vec<_>>>()?;
        if call.agg_within_group && order_by.is_empty() {
            return Err(unsupported(
                "ordered-set aggregate requires WITHIN GROUP (ORDER BY ...)",
            ));
        }
        return Ok(Expr::Aggregate {
            name,
            args,
            star: call.agg_star,
            distinct: call.agg_distinct,
            order_by,
            within_group: call.agg_within_group,
        });
    }

    Ok(Expr::Function { name, args })
}

const FRAMEOPTION_NONDEFAULT: i32 = 0x00001;
const FRAMEOPTION_RANGE: i32 = 0x00002;
const FRAMEOPTION_ROWS: i32 = 0x00004;
const FRAMEOPTION_GROUPS: i32 = 0x00008;
const FRAMEOPTION_BETWEEN: i32 = 0x00010;
const FRAMEOPTION_START_UNBOUNDED_PRECEDING: i32 = 0x00020;
const FRAMEOPTION_END_UNBOUNDED_PRECEDING: i32 = 0x00040;
const FRAMEOPTION_START_UNBOUNDED_FOLLOWING: i32 = 0x00080;
const FRAMEOPTION_END_UNBOUNDED_FOLLOWING: i32 = 0x00100;
const FRAMEOPTION_START_CURRENT_ROW: i32 = 0x00200;
const FRAMEOPTION_END_CURRENT_ROW: i32 = 0x00400;
const FRAMEOPTION_START_OFFSET_PRECEDING: i32 = 0x00800;
const FRAMEOPTION_END_OFFSET_PRECEDING: i32 = 0x01000;
const FRAMEOPTION_START_OFFSET_FOLLOWING: i32 = 0x02000;
const FRAMEOPTION_END_OFFSET_FOLLOWING: i32 = 0x04000;
const FRAMEOPTION_EXCLUDE_CURRENT_ROW: i32 = 0x08000;
const FRAMEOPTION_EXCLUDE_GROUP: i32 = 0x10000;
const FRAMEOPTION_EXCLUDE_TIES: i32 = 0x20000;
const FRAMEOPTION_DEFAULTS: i32 =
    FRAMEOPTION_RANGE | FRAMEOPTION_START_UNBOUNDED_PRECEDING | FRAMEOPTION_END_CURRENT_ROW;

fn normalize_window_frame(window: &protobuf::WindowDef) -> Result<Option<WindowFrame>> {
    let options = window.frame_options;
    let has_explicit_frame =
        (options & FRAMEOPTION_NONDEFAULT) != 0 || (options & !FRAMEOPTION_DEFAULTS) != 0;
    if !has_explicit_frame {
        return Ok(None);
    }

    if (options & FRAMEOPTION_GROUPS) != 0 {
        return Err(unsupported("window GROUPS frames are not supported"));
    }
    if (options
        & (FRAMEOPTION_EXCLUDE_CURRENT_ROW | FRAMEOPTION_EXCLUDE_GROUP | FRAMEOPTION_EXCLUDE_TIES))
        != 0
    {
        return Err(unsupported(
            "window EXCLUDE frame clauses are not supported",
        ));
    }

    let unit = if (options & FRAMEOPTION_ROWS) != 0 {
        WindowFrameUnit::Rows
    } else if (options & FRAMEOPTION_RANGE) != 0 {
        WindowFrameUnit::Range
    } else {
        return Err(unsupported("window frame unit is not supported"));
    };

    let start = normalize_window_frame_bound(options, true, window.start_offset.as_deref())?;
    let end = if (options & FRAMEOPTION_BETWEEN) != 0 {
        Some(normalize_window_frame_bound(
            options,
            false,
            window.end_offset.as_deref(),
        )?)
    } else {
        None
    };

    Ok(Some(WindowFrame { unit, start, end }))
}

fn normalize_window_frame_bound(
    options: i32,
    start: bool,
    offset: Option<&protobuf::Node>,
) -> Result<WindowFrameBound> {
    if start {
        if (options & FRAMEOPTION_START_UNBOUNDED_PRECEDING) != 0 {
            return Ok(WindowFrameBound::UnboundedPreceding);
        }
        if (options & FRAMEOPTION_START_UNBOUNDED_FOLLOWING) != 0 {
            return Ok(WindowFrameBound::UnboundedFollowing);
        }
        if (options & FRAMEOPTION_START_CURRENT_ROW) != 0 {
            return Ok(WindowFrameBound::CurrentRow);
        }
        if (options & FRAMEOPTION_START_OFFSET_PRECEDING) != 0 {
            let offset = normalize_expr_node(
                offset.ok_or_else(|| unsupported("window frame start is missing its offset"))?,
            )?;
            return Ok(WindowFrameBound::Preceding(Box::new(offset)));
        }
        if (options & FRAMEOPTION_START_OFFSET_FOLLOWING) != 0 {
            let offset = normalize_expr_node(
                offset.ok_or_else(|| unsupported("window frame start is missing its offset"))?,
            )?;
            return Ok(WindowFrameBound::Following(Box::new(offset)));
        }
        return Err(unsupported("window frame start bound is not supported"));
    }

    if (options & FRAMEOPTION_END_UNBOUNDED_PRECEDING) != 0 {
        return Ok(WindowFrameBound::UnboundedPreceding);
    }
    if (options & FRAMEOPTION_END_UNBOUNDED_FOLLOWING) != 0 {
        return Ok(WindowFrameBound::UnboundedFollowing);
    }
    if (options & FRAMEOPTION_END_CURRENT_ROW) != 0 {
        return Ok(WindowFrameBound::CurrentRow);
    }
    if (options & FRAMEOPTION_END_OFFSET_PRECEDING) != 0 {
        let offset = normalize_expr_node(
            offset.ok_or_else(|| unsupported("window frame end is missing its offset"))?,
        )?;
        return Ok(WindowFrameBound::Preceding(Box::new(offset)));
    }
    if (options & FRAMEOPTION_END_OFFSET_FOLLOWING) != 0 {
        let offset = normalize_expr_node(
            offset.ok_or_else(|| unsupported("window frame end is missing its offset"))?,
        )?;
        return Ok(WindowFrameBound::Following(Box::new(offset)));
    }
    Err(unsupported("window frame end bound is not supported"))
}

fn normalize_like_pattern(node: &protobuf::Node) -> Result<(Expr, Option<Expr>)> {
    match node_kind(node)? {
        NodeEnum::FuncCall(call)
            if normalize_qualified_name(&call.funcname)? == "pg_catalog.like_escape" =>
        {
            if call.args.len() != 2 {
                return Err(unsupported(
                    "pg_catalog.like_escape requires a pattern and escape expression",
                ));
            }
            Ok((
                normalize_expr_container(&call.args[0])?,
                Some(normalize_expr_container(&call.args[1])?),
            ))
        }
        _ => Ok((normalize_expr_node(node)?, None)),
    }
}

fn normalize_case_expr(case: &protobuf::CaseExpr) -> Result<Expr> {
    let operand = case
        .arg
        .as_deref()
        .map(normalize_expr_node)
        .transpose()?
        .map(Box::new);
    let branches = case
        .args
        .iter()
        .map(|node| match node_kind(node)? {
            NodeEnum::CaseWhen(branch) => Ok((
                normalize_expr_node(
                    branch
                        .expr
                        .as_deref()
                        .ok_or_else(|| unsupported("CASE branch is missing its condition"))?,
                )?,
                normalize_expr_node(
                    branch
                        .result
                        .as_deref()
                        .ok_or_else(|| unsupported("CASE branch is missing its result"))?,
                )?,
            )),
            _ => Err(unsupported("CASE contains an unsupported branch")),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Expr::Case {
        operand,
        branches,
        else_expr: case
            .defresult
            .as_deref()
            .map(normalize_expr_node)
            .transpose()?
            .map(Box::new),
    })
}

fn normalize_sublink(link: &protobuf::SubLink) -> Result<Expr> {
    let sub_link = protobuf::SubLinkType::try_from(link.sub_link_type)
        .unwrap_or(protobuf::SubLinkType::ExistsSublink);
    match sub_link {
        protobuf::SubLinkType::AnySublink if link.oper_name.is_empty() => {
            let testexpr = link
                .testexpr
                .as_deref()
                .ok_or_else(|| unsupported("IN subquery is missing its test expression"))?;
            Ok(Expr::InSubquery {
                expr: Box::new(normalize_expr_node(testexpr)?),
                query: Box::new(normalize_query(as_select_stmt(
                    link.subselect
                        .as_deref()
                        .ok_or_else(|| unsupported("IN is missing its subquery"))?,
                )?)?),
                negated: false,
            })
        }
        protobuf::SubLinkType::AnySublink | protobuf::SubLinkType::AllSublink => {
            let testexpr =
                normalize_expr_node(link.testexpr.as_deref().ok_or_else(|| {
                    unsupported("subquery comparison is missing its expression")
                })?)?;
            let operator = normalize_operator_name(&link.oper_name)?;
            let op = match operator.as_str() {
                "=" => BinaryOp::Eq,
                "<>" | "!=" => BinaryOp::NotEq,
                "<" => BinaryOp::Lt,
                "<=" => BinaryOp::LtEq,
                ">" => BinaryOp::Gt,
                ">=" => BinaryOp::GtEq,
                _ => {
                    return Err(unsupported(format!(
                        "subquery comparison operator {operator} is not supported"
                    )));
                }
            };
            let quantifier = match sub_link {
                protobuf::SubLinkType::AnySublink => SubqueryQuantifier::Any,
                protobuf::SubLinkType::AllSublink => SubqueryQuantifier::All,
                _ => unreachable!(),
            };
            Ok(Expr::CompareSubquery {
                expr: Box::new(testexpr),
                op,
                quantifier,
                query: Box::new(normalize_query(as_select_stmt(
                    link.subselect
                        .as_deref()
                        .ok_or_else(|| unsupported("subquery comparison is missing its SELECT"))?,
                )?)?),
            })
        }
        protobuf::SubLinkType::ExistsSublink => {
            Ok(Expr::Exists(Box::new(normalize_query(as_select_stmt(
                link.subselect
                    .as_deref()
                    .ok_or_else(|| unsupported("EXISTS is missing its subquery"))?,
            )?)?)))
        }
        protobuf::SubLinkType::ExprSublink => Ok(Expr::ScalarSubquery(Box::new(normalize_query(
            as_select_stmt(
                link.subselect
                    .as_deref()
                    .ok_or_else(|| unsupported("scalar subquery is missing its SELECT"))?,
            )?,
        )?))),
        other => Err(unsupported(format!(
            "subquery type {} is not supported",
            other.as_str_name()
        ))),
    }
}

fn normalize_target_column(node: &protobuf::Node) -> Result<String> {
    match node_kind(node)? {
        NodeEnum::ResTarget(target) if !target.name.is_empty() => Ok(target.name.clone()),
        _ => Err(unsupported("unsupported INSERT target column")),
    }
}

fn normalize_range_var(range: &protobuf::RangeVar) -> Result<String> {
    if !range.catalogname.is_empty() {
        return Err(unsupported("catalog-qualified names are not supported"));
    }
    if range.relname.is_empty() {
        return Err(unsupported("relation name must not be empty"));
    }
    if !range.schemaname.is_empty() {
        let schema = range.schemaname.to_ascii_lowercase();
        return match schema.as_str() {
            "main" => Ok(format!("main.{}", range.relname)),
            "temp" | "information_schema" => Ok(format!("{schema}.{}", range.relname)),
            "sys" => Ok(format!("sys.{}", range.relname)),
            other => Err(unsupported(format!(
                "schema-qualified objects outside main/temp are not supported yet; schema '{other}' is registered but object ownership by schema is advanced compatibility work"
            ))),
        };
    }
    Ok(range.relname.clone())
}

fn normalize_type_name(type_name: &protobuf::TypeName) -> Result<ColumnType> {
    normalize_column_type_name(type_name).map(|(column_type, _, _)| column_type)
}

fn is_serial_type(type_name: Option<&protobuf::TypeName>) -> Result<bool> {
    let Some(type_name) = type_name else {
        return Ok(false);
    };
    Ok(matches!(
        normalize_qualified_name(&type_name.names)?
            .to_ascii_lowercase()
            .as_str(),
        "serial" | "serial4" | "bigserial" | "serial8" | "smallserial" | "serial2"
    ))
}

fn is_json_type(type_name: &protobuf::TypeName) -> Result<bool> {
    Ok(matches!(
        normalize_qualified_name(&type_name.names)?
            .to_ascii_lowercase()
            .as_str(),
        "json" | "jsonb" | "pg_catalog.json" | "pg_catalog.jsonb"
    ))
}

fn normalize_column_type_name(
    type_name: &protobuf::TypeName,
) -> Result<(ColumnType, Option<SpatialTypeInfo>, Option<EnumTypeInfo>)> {
    let raw = normalize_qualified_name(&type_name.names)?.to_ascii_lowercase();
    match raw.as_str() {
        "int" | "int8" | "integer" | "bigint" | "int64" | "smallint" | "pg_catalog.int2"
        | "pg_catalog.int4" | "pg_catalog.int8" => Ok((ColumnType::Int64, None, None)),
        "real" | "double precision" | "float4" | "float8" | "float64" | "pg_catalog.float4"
        | "pg_catalog.float8" => Ok((ColumnType::Float64, None, None)),
        "text" | "varchar" | "character varying" | "char" | "character" | "pg_catalog.text"
        | "pg_catalog.varchar" | "pg_catalog.bpchar" => Ok((ColumnType::Text, None, None)),
        "json" | "pg_catalog.json" => Ok((ColumnType::Text, None, None)),
        "jsonb" | "pg_catalog.jsonb" => Ok((ColumnType::Jsonb, None, None)),
        "bool" | "boolean" | "pg_catalog.bool" => Ok((ColumnType::Bool, None, None)),
        "bytea" | "blob" | "pg_catalog.bytea" => Ok((ColumnType::Blob, None, None)),
        "decimal" | "numeric" | "pg_catalog.numeric" => Ok((ColumnType::Decimal, None, None)),
        "uuid" | "pg_catalog.uuid" => Ok((ColumnType::Uuid, None, None)),
        "timestamp" | "timestamp without time zone" | "pg_catalog.timestamp" | "datetime" => {
            Ok((ColumnType::Timestamp, None, None))
        }
        "timestamp with time zone" | "pg_catalog.timestamptz" | "timestamptz" => {
            Ok((ColumnType::TimestampTz, None, None))
        }
        "date" | "pg_catalog.date" => Ok((ColumnType::Date, None, None)),
        "time" | "time without time zone" | "pg_catalog.time" => Ok((ColumnType::Time, None, None)),
        "interval" | "pg_catalog.interval" => Ok((ColumnType::Interval, None, None)),
        "ipaddr" | "inet" => Ok((ColumnType::IpAddr, None, None)),
        "cidr" => Ok((ColumnType::Cidr, None, None)),
        "macaddr" | "macaddr8" | "pg_catalog.macaddr" | "pg_catalog.macaddr8" => {
            Ok((ColumnType::MacAddr, None, None))
        }
        "enum" => Ok((
            ColumnType::Enum,
            None,
            Some(normalize_enum_type_modifier(&type_name.typmods)?),
        )),
        "vector" => Ok((
            ColumnType::Vector(normalize_vector_dim(&type_name.typmods)?),
            None,
            None,
        )),
        "geometry" | "pg_catalog.geometry" => Ok((
            ColumnType::Geometry,
            Some(normalize_spatial_type_modifier(
                ColumnType::Geometry,
                &type_name.typmods,
            )?),
            None,
        )),
        "geography" | "pg_catalog.geography" => Ok((
            ColumnType::Geography,
            Some(normalize_spatial_type_modifier(
                ColumnType::Geography,
                &type_name.typmods,
            )?),
            None,
        )),
        _ => Err(unsupported(format!("type {raw} is not supported"))),
    }
}

fn normalize_enum_type_modifier(typmods: &[protobuf::Node]) -> Result<EnumTypeInfo> {
    if typmods.is_empty() {
        return Err(unsupported("ENUM columns require inline labels"));
    }
    let mut labels = Vec::with_capacity(typmods.len());
    for node in typmods {
        let label = normalize_enum_label(node)?;
        if labels.iter().any(|entry: &EnumLabel| entry.label == label) {
            return Err(unsupported(format!("duplicate ENUM label {label}")));
        }
        labels.push(EnumLabel {
            label,
            id: labels.len() as u64,
        });
    }
    Ok(EnumTypeInfo { type_id: 0, labels })
}

fn normalize_enum_label(node: &protobuf::Node) -> Result<String> {
    match node_kind(node)? {
        NodeEnum::AConst(value) => match value.val.as_ref() {
            Some(protobuf::a_const::Val::Sval(value)) => Ok(value.sval.clone()),
            _ => Err(unsupported("ENUM labels must be string literals")),
        },
        other => Err(unsupported(format!(
            "ENUM label {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_vector_dim(typmods: &[protobuf::Node]) -> Result<u32> {
    let Some(node) = typmods.first() else {
        return Ok(0);
    };
    let dim = match node_kind(node)? {
        NodeEnum::AConst(value) => match value.val.as_ref() {
            Some(protobuf::a_const::Val::Ival(value)) => value.ival,
            Some(protobuf::a_const::Val::Fval(value)) => value
                .fval
                .parse::<i32>()
                .map_err(|_| unsupported("VECTOR dimension must be an integer"))?,
            _ => return Err(unsupported("VECTOR dimension must be an integer")),
        },
        _ => return Err(unsupported("VECTOR dimension must be an integer")),
    };
    if !(1..=4096).contains(&dim) {
        return Err(unsupported("VECTOR dimension must be between 1 and 4096"));
    }
    Ok(dim as u32)
}

fn normalize_spatial_type_modifier(
    column_type: ColumnType,
    typmods: &[protobuf::Node],
) -> Result<SpatialTypeInfo> {
    let default_srid = if column_type == ColumnType::Geography {
        4326
    } else {
        0
    };
    let mut subtype = SpatialSubtype::Any;
    let mut dimensions = SpatialDimensions::Any;
    let mut srid = default_srid;

    if let Some(first) = typmods.first() {
        let token = normalize_spatial_typmod_token(first)?.to_ascii_uppercase();
        let (parsed_subtype, parsed_dimensions) = parse_spatial_subtype_token(&token)?;
        subtype = parsed_subtype;
        dimensions = parsed_dimensions;
    }
    if let Some(second) = typmods.get(1) {
        srid = normalize_spatial_typmod_srid(second)?;
    }
    if typmods.len() > 2 {
        return Err(unsupported(
            "spatial types accept at most subtype and SRID modifiers",
        ));
    }

    if column_type == ColumnType::Geography {
        if srid != 4326 {
            return Err(unsupported(
                "GEOGRAPHY supports only SRID 4326 in DecentDB 1.0",
            ));
        }
        match subtype {
            SpatialSubtype::Any
            | SpatialSubtype::Point
            | SpatialSubtype::Polygon
            | SpatialSubtype::MultiPolygon => {}
            SpatialSubtype::LineString
            | SpatialSubtype::MultiPoint
            | SpatialSubtype::MultiLineString => {
                return Err(unsupported(
                    "GEOGRAPHY supports POINT, POLYGON, and MULTIPOLYGON in DecentDB 1.0",
                ));
            }
        }
    }

    Ok(SpatialTypeInfo {
        subtype,
        dimensions,
        srid,
    })
}

fn normalize_spatial_typmod_token(node: &protobuf::Node) -> Result<String> {
    match node_kind(node)? {
        NodeEnum::AConst(value) => match value.val.as_ref() {
            Some(protobuf::a_const::Val::Sval(value)) => Ok(value.sval.clone()),
            Some(protobuf::a_const::Val::Ival(value)) => Ok(value.ival.to_string()),
            _ => Err(unsupported(
                "spatial subtype modifier must be an identifier",
            )),
        },
        NodeEnum::ColumnRef(column) => {
            let parts = column
                .fields
                .iter()
                .map(normalize_string_node)
                .collect::<Result<Vec<_>>>()?;
            if parts.len() == 1 {
                Ok(parts[0].clone())
            } else {
                Err(unsupported("spatial subtype modifier must be unqualified"))
            }
        }
        NodeEnum::String(value) => Ok(value.sval.clone()),
        other => Err(unsupported(format!(
            "spatial subtype modifier {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_spatial_typmod_srid(node: &protobuf::Node) -> Result<i32> {
    match node_kind(node)? {
        NodeEnum::AConst(value) => match value.val.as_ref() {
            Some(protobuf::a_const::Val::Ival(value)) if value.ival >= 0 => Ok(value.ival),
            Some(protobuf::a_const::Val::Fval(value)) => {
                let parsed = value.fval.parse::<i32>().map_err(|_| {
                    unsupported("spatial SRID modifier must be a non-negative integer")
                })?;
                if parsed < 0 {
                    Err(unsupported(
                        "spatial SRID modifier must be a non-negative integer",
                    ))
                } else {
                    Ok(parsed)
                }
            }
            _ => Err(unsupported(
                "spatial SRID modifier must be a non-negative integer",
            )),
        },
        other => Err(unsupported(format!(
            "spatial SRID modifier {} is not supported",
            describe_node(other)
        ))),
    }
}

fn parse_spatial_subtype_token(token: &str) -> Result<(SpatialSubtype, SpatialDimensions)> {
    let (base, dimensions) = if let Some(base) = token.strip_suffix("ZM") {
        (base, SpatialDimensions::Xyzm)
    } else if let Some(base) = token.strip_suffix('Z') {
        (base, SpatialDimensions::Xyz)
    } else if let Some(base) = token.strip_suffix('M') {
        (base, SpatialDimensions::Xym)
    } else {
        (token, SpatialDimensions::Xy)
    };
    let subtype = match base {
        "POINT" => SpatialSubtype::Point,
        "LINESTRING" => SpatialSubtype::LineString,
        "POLYGON" => SpatialSubtype::Polygon,
        "MULTIPOINT" => SpatialSubtype::MultiPoint,
        "MULTILINESTRING" => SpatialSubtype::MultiLineString,
        "MULTIPOLYGON" => SpatialSubtype::MultiPolygon,
        "ANY" => SpatialSubtype::Any,
        _ => {
            return Err(unsupported(format!(
                "spatial subtype {token} is not supported"
            )));
        }
    };
    Ok((subtype, dimensions))
}

fn normalize_string_node(node: &protobuf::Node) -> Result<String> {
    match node_kind(node)? {
        NodeEnum::String(value) => Ok(value.sval.clone()),
        other => Err(unsupported(format!(
            "expected a string node, got {}",
            describe_node(other)
        ))),
    }
}

fn normalize_qualified_name(nodes: &[protobuf::Node]) -> Result<String> {
    let parts = nodes
        .iter()
        .map(normalize_string_node)
        .collect::<Result<Vec<_>>>()?;
    Ok(join_name_parts(&parts))
}

fn normalize_object_name_list(node: &protobuf::Node) -> Result<Vec<String>> {
    match node_kind(node)? {
        NodeEnum::List(list) => list.items.iter().map(normalize_string_node).collect(),
        other => Err(unsupported(format!(
            "object name node {} is not supported",
            describe_node(other)
        ))),
    }
}

fn normalize_operator_name(nodes: &[protobuf::Node]) -> Result<String> {
    normalize_qualified_name(nodes)
}

fn normalize_alias_column_names(alias: Option<&protobuf::Alias>) -> Result<Vec<String>> {
    alias
        .map(|alias| {
            alias
                .colnames
                .iter()
                .map(normalize_string_node)
                .collect::<Result<Vec<_>>>()
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

fn normalize_with_clause(clause: Option<&protobuf::WithClause>) -> Result<Vec<CommonTableExpr>> {
    let Some(clause) = clause else {
        return Ok(Vec::new());
    };
    clause
        .ctes
        .iter()
        .map(|cte| match node_kind(cte)? {
            NodeEnum::CommonTableExpr(cte) => Ok(CommonTableExpr {
                name: cte.ctename.clone(),
                column_names: cte
                    .aliascolnames
                    .iter()
                    .map(normalize_string_node)
                    .collect::<Result<Vec<_>>>()?,
                query: normalize_query(as_select_stmt(
                    cte.ctequery
                        .as_deref()
                        .ok_or_else(|| unsupported("CTE is missing its SELECT"))?,
                )?)?,
            }),
            _ => Err(unsupported("WITH contains an unsupported CTE entry")),
        })
        .collect()
}

fn as_select_stmt(node: &protobuf::Node) -> Result<&protobuf::SelectStmt> {
    match node_kind(node)? {
        NodeEnum::SelectStmt(select) => Ok(select),
        other => Err(unsupported(format!(
            "expected SELECT AST, got {}",
            describe_node(other)
        ))),
    }
}

fn node_kind(node: &protobuf::Node) -> Result<&NodeEnum> {
    node.node
        .as_ref()
        .ok_or_else(|| unsupported("parser emitted an empty AST node"))
}

fn join_name_parts(parts: &[String]) -> String {
    parts.join(".")
}

fn fold_binary(op: BinaryOp, mut args: Vec<Expr>) -> Result<Expr> {
    let first = args
        .drain(..1)
        .next()
        .ok_or_else(|| unsupported("boolean expression is missing operands"))?;
    Ok(args.into_iter().fold(first, |left, right| Expr::Binary {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }))
}

fn describe_node(node: &NodeEnum) -> &'static str {
    match node {
        NodeEnum::SelectStmt(_) => "SelectStmt",
        NodeEnum::InsertStmt(_) => "InsertStmt",
        NodeEnum::UpdateStmt(_) => "UpdateStmt",
        NodeEnum::DeleteStmt(_) => "DeleteStmt",
        NodeEnum::CreateStmt(_) => "CreateStmt",
        NodeEnum::CreateTableAsStmt(_) => "CreateTableAsStmt",
        NodeEnum::IndexStmt(_) => "IndexStmt",
        NodeEnum::ViewStmt(_) => "ViewStmt",
        NodeEnum::DropStmt(_) => "DropStmt",
        NodeEnum::RenameStmt(_) => "RenameStmt",
        NodeEnum::AlterTableStmt(_) => "AlterTableStmt",
        NodeEnum::CreateTrigStmt(_) => "CreateTrigStmt",
        NodeEnum::CreateSchemaStmt(_) => "CreateSchemaStmt",
        NodeEnum::ExplainStmt(_) => "ExplainStmt",
        NodeEnum::AExpr(_) => "AExpr",
        NodeEnum::BoolExpr(_) => "BoolExpr",
        NodeEnum::FuncCall(_) => "FuncCall",
        NodeEnum::ColumnRef(_) => "ColumnRef",
        NodeEnum::AConst(_) => "AConst",
        NodeEnum::RangeVar(_) => "RangeVar",
        NodeEnum::JoinExpr(_) => "JoinExpr",
        NodeEnum::SortBy(_) => "SortBy",
        NodeEnum::ResTarget(_) => "ResTarget",
        NodeEnum::Constraint(_) => "Constraint",
        NodeEnum::ColumnDef(_) => "ColumnDef",
        NodeEnum::IndexElem(_) => "IndexElem",
        NodeEnum::CommonTableExpr(_) => "CommonTableExpr",
        NodeEnum::RangeSubselect(_) => "RangeSubselect",
        NodeEnum::TypeName(_) => "TypeName",
        NodeEnum::TypeCast(_) => "TypeCast",
        NodeEnum::CaseExpr(_) => "CaseExpr",
        NodeEnum::NullTest(_) => "NullTest",
        NodeEnum::SubLink(_) => "SubLink",
        NodeEnum::MinMaxExpr(_) => "MinMaxExpr",
        NodeEnum::CollateClause(_) => "CollateClause",
        NodeEnum::CollateExpr(_) => "CollateExpr",
        NodeEnum::String(_) => "String",
        NodeEnum::List(_) => "List",
        _ => "Node",
    }
}

fn unsupported(message: impl Into<String>) -> DbError {
    DbError::sql(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn norm(sql: &str) -> Statement {
        normalize_statement_text(sql).unwrap()
    }

    fn norm_err(sql: &str) -> String {
        normalize_statement_text(sql).unwrap_err().to_string()
    }

    // ── normalize_type_name paths ──────────────────────────────────

    #[test]
    fn type_smallint() {
        let stmt = norm("CREATE TABLE t (a SMALLINT PRIMARY KEY)");
        if let Statement::CreateTable(ct) = stmt {
            assert_eq!(ct.columns[0].column_type, ColumnType::Int64);
        } else {
            panic!("expected CreateTable");
        }
    }

    #[test]
    fn type_real() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a REAL)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Float64);
        }
    }

    #[test]
    fn type_double_precision() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, a DOUBLE PRECISION)")
        {
            assert_eq!(ct.columns[1].column_type, ColumnType::Float64);
        }
    }

    #[test]
    fn type_character_varying() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, a CHARACTER VARYING)")
        {
            assert_eq!(ct.columns[1].column_type, ColumnType::Text);
        }
    }

    #[test]
    fn type_char() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a CHAR)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Text);
        }
    }

    #[test]
    fn type_bytea() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a BYTEA)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Blob);
        }
    }

    #[test]
    fn type_blob() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a BLOB)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Blob);
        }
    }

    #[test]
    fn type_numeric() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a NUMERIC)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Decimal);
        }
    }

    #[test]
    fn type_decimal() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a DECIMAL)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Decimal);
        }
    }

    #[test]
    fn type_uuid() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a UUID)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Uuid);
        }
    }

    #[test]
    fn type_timestamp_with_tz() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, a TIMESTAMP WITH TIME ZONE)")
        {
            assert_eq!(ct.columns[1].column_type, ColumnType::TimestampTz);
        }
    }

    #[test]
    fn type_date() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a DATE)") {
            assert_eq!(ct.columns[1].column_type, ColumnType::Date);
        }
    }

    #[test]
    fn type_datetime() {
        if let Statement::CreateTable(ct) = norm("CREATE TABLE t (id INT PRIMARY KEY, a DATETIME)")
        {
            assert_eq!(ct.columns[1].column_type, ColumnType::Timestamp);
        }
    }

    #[test]
    fn type_unknown_errors() {
        let err = norm_err("CREATE TABLE t (id INT PRIMARY KEY, a XML)");
        assert!(err.contains("not supported"), "got: {err}");
    }

    // ── normalize_const paths ──────────────────────────────────────

    #[test]
    fn const_boolean_true() {
        if let Statement::Query(q) = norm("SELECT true")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Literal(Value::Bool(true)),
                    ..
                }
            ));
        }
    }

    #[test]
    fn const_boolean_false() {
        if let Statement::Query(q) = norm("SELECT false")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Literal(Value::Bool(false)),
                    ..
                }
            ));
        }
    }

    // ── normalize_aexpr paths ──────────────────────────────────────

    #[test]
    fn aexpr_ilike() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE name ILIKE 'alice'")
            && let QueryBody::Select(s) = q.body
        {
            if let Some(Expr::Like {
                case_insensitive, ..
            }) = &s.filter
            {
                assert!(case_insensitive);
            } else {
                panic!("expected LIKE expr");
            }
        }
    }

    #[test]
    fn aexpr_not_like_marks_like_negated() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE name NOT LIKE 'alice'")
            && let QueryBody::Select(s) = q.body
        {
            if let Some(Expr::Like { negated, .. }) = &s.filter {
                assert!(*negated);
            } else {
                panic!("expected LIKE expr");
            }
        }
    }

    #[test]
    fn aexpr_not_between() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE x NOT BETWEEN 1 AND 10")
            && let QueryBody::Select(s) = q.body
        {
            // NOT BETWEEN normalizes to Unary Not wrapping Between, or Between{negated:true}
            assert!(s.filter.is_some());
        }
    }

    #[test]
    fn aexpr_nullif() {
        if let Statement::Query(q) = norm("SELECT NULLIF(1, 2)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Case { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn aexpr_concat_operator() {
        if let Statement::Query(q) = norm("SELECT 'a' || 'b'")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Binary {
                        op: BinaryOp::Concat,
                        ..
                    },
                    ..
                }
            ));
        }
    }

    #[test]
    fn aexpr_regex_operators() {
        if let Statement::Query(q) = norm(
            "SELECT * FROM t WHERE name ~ '^a' OR name ~* '^A' OR name !~ 'z$' OR name !~* 'Z$'",
        ) && let QueryBody::Select(s) = q.body
        {
            let filter = s.filter.expect("expected filter");
            let sql = filter.to_sql();
            assert!(sql.contains("~ '^a'"));
            assert!(sql.contains("~* '^A'"));
            assert!(sql.contains("!~ 'z$'"));
            assert!(sql.contains("!~* 'Z$'"));
        }
    }

    #[test]
    fn aexpr_modulo_operator() {
        if let Statement::Query(q) = norm("SELECT 10 % 3")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Binary {
                        op: BinaryOp::Mod,
                        ..
                    },
                    ..
                }
            ));
        }
    }

    #[test]
    fn aexpr_not_equal() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE a != b")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.filter,
                Some(Expr::Binary {
                    op: BinaryOp::NotEq,
                    ..
                })
            ));
        }
    }

    #[test]
    fn aexpr_unary_negate() {
        if let Statement::Query(q) = norm("SELECT -x FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Unary {
                        op: UnaryOp::Negate,
                        ..
                    },
                    ..
                }
            ));
        }
    }

    // ── normalize_bool_expr paths ──────────────────────────────────

    #[test]
    fn bool_not_expr() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE NOT (a = 1)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.filter,
                Some(Expr::Unary {
                    op: UnaryOp::Not,
                    ..
                })
            ));
        }
    }

    #[test]
    fn bool_or_expr() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE a = 1 OR b = 2")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.filter,
                Some(Expr::Binary {
                    op: BinaryOp::Or,
                    ..
                })
            ));
        }
    }

    #[test]
    fn bool_multi_or() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE a = 1 OR b = 2 OR c = 3")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.filter,
                Some(Expr::Binary {
                    op: BinaryOp::Or,
                    ..
                })
            ));
        }
    }

    // ── normalize_function_call paths ──────────────────────────────

    #[test]
    fn func_count_distinct() {
        if let Statement::Query(q) = norm("SELECT COUNT(DISTINCT a) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            if let SelectItem::Expr {
                expr: Expr::Aggregate { distinct, .. },
                ..
            } = &s.projection[0]
            {
                assert!(distinct);
            } else {
                panic!("expected aggregate");
            }
        }
    }

    #[test]
    fn func_count_star() {
        if let Statement::Query(q) = norm("SELECT COUNT(*) FROM t")
            && let QueryBody::Select(s) = q.body
            && let SelectItem::Expr {
                expr: Expr::Aggregate { star, .. },
                ..
            } = &s.projection[0]
        {
            assert!(star);
        }
    }

    #[test]
    fn type_cast_interval_normalizes_to_interval_function() {
        if let Statement::Query(q) = norm("SELECT INTERVAL '2 days'")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Function { name, .. },
                    ..
                } if name == "interval"
            ));
        }
    }

    #[test]
    fn func_string_agg_order_by_normalizes() {
        if let Statement::Query(q) = norm("SELECT STRING_AGG(name, ',' ORDER BY id DESC) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            if let SelectItem::Expr {
                expr: Expr::Aggregate { order_by, .. },
                ..
            } = &s.projection[0]
            {
                assert_eq!(order_by.len(), 1);
                assert!(order_by[0].descending);
            } else {
                panic!("expected aggregate");
            }
        }
    }

    #[test]
    fn func_percentile_within_group_normalizes() {
        if let Statement::Query(q) =
            norm("SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY salary) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            if let SelectItem::Expr {
                expr:
                    Expr::Aggregate {
                        name,
                        within_group,
                        order_by,
                        ..
                    },
                ..
            } = &s.projection[0]
            {
                assert_eq!(name, "percentile_cont");
                assert!(*within_group);
                assert_eq!(order_by.len(), 1);
            } else {
                panic!("expected ordered-set aggregate");
            }
        }
    }

    #[test]
    fn func_window_row_number() {
        if let Statement::Query(q) = norm("SELECT ROW_NUMBER() OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::RowNumber { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_rank() {
        if let Statement::Query(q) = norm("SELECT RANK() OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_lag() {
        if let Statement::Query(q) = norm("SELECT LAG(val, 1) OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_lead() {
        if let Statement::Query(q) = norm("SELECT LEAD(val, 1) OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_first_value() {
        if let Statement::Query(q) = norm("SELECT FIRST_VALUE(val) OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_last_value() {
        if let Statement::Query(q) = norm("SELECT LAST_VALUE(val) OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_nth_value() {
        if let Statement::Query(q) = norm("SELECT NTH_VALUE(val, 2) OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_dense_rank() {
        if let Statement::Query(q) = norm("SELECT DENSE_RANK() OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::WindowFunction { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn func_window_with_partition() {
        if let Statement::Query(q) =
            norm("SELECT ROW_NUMBER() OVER (PARTITION BY cat ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
            && let SelectItem::Expr {
                expr: Expr::RowNumber { partition_by, .. },
                ..
            } = &s.projection[0]
        {
            assert!(!partition_by.is_empty());
        }
    }

    #[test]
    fn func_window_ntile() {
        if let Statement::Query(q) = norm("SELECT NTILE(4) OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            if let SelectItem::Expr {
                expr: Expr::WindowFunction { name, args, .. },
                ..
            } = &s.projection[0]
            {
                assert_eq!(name, "ntile");
                assert_eq!(args.len(), 1);
            } else {
                panic!("expected NTILE window function");
            }
        }
    }

    #[test]
    fn func_window_percent_rank_and_cume_dist() {
        if let Statement::Query(q) =
            norm("SELECT PERCENT_RANK() OVER (ORDER BY id), CUME_DIST() OVER (ORDER BY id) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            if let SelectItem::Expr {
                expr: Expr::WindowFunction { name, args, .. },
                ..
            } = &s.projection[0]
            {
                assert_eq!(name, "percent_rank");
                assert!(args.is_empty());
            } else {
                panic!("expected PERCENT_RANK window function");
            }
            if let SelectItem::Expr {
                expr: Expr::WindowFunction { name, args, .. },
                ..
            } = &s.projection[1]
            {
                assert_eq!(name, "cume_dist");
                assert!(args.is_empty());
            } else {
                panic!("expected CUME_DIST window function");
            }
        }
    }

    #[test]
    fn func_window_aggregate_with_frame() {
        if let Statement::Query(q) = norm(
            "SELECT SUM(val) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        ) && let QueryBody::Select(s) = q.body
        {
            if let SelectItem::Expr {
                expr:
                    Expr::WindowFunction {
                        name,
                        frame: Some(frame),
                        ..
                    },
                ..
            } = &s.projection[0]
            {
                assert_eq!(name, "sum");
                assert!(matches!(frame.unit, WindowFrameUnit::Rows));
            } else {
                panic!("expected aggregate window function with frame");
            }
        }
    }

    // ── normalize_sublink paths ────────────────────────────────────

    #[test]
    fn sublink_exists() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(&s.filter, Some(Expr::Exists(_))));
        }
    }

    #[test]
    fn sublink_in_subquery() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE id IN (SELECT id FROM u)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(&s.filter, Some(Expr::InSubquery { .. })));
        }
    }

    #[test]
    fn sublink_scalar() {
        if let Statement::Query(q) = norm("SELECT (SELECT MAX(val) FROM u) FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::ScalarSubquery(_),
                    ..
                }
            ));
        }
    }

    #[test]
    fn sublink_any_comparison() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE x > ANY (SELECT y FROM u)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.filter,
                Some(Expr::CompareSubquery {
                    op: BinaryOp::Gt,
                    quantifier: SubqueryQuantifier::Any,
                    ..
                })
            ));
        }
    }

    #[test]
    fn sublink_all_comparison() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE x <= ALL (SELECT y FROM u)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.filter,
                Some(Expr::CompareSubquery {
                    op: BinaryOp::LtEq,
                    quantifier: SubqueryQuantifier::All,
                    ..
                })
            ));
        }
    }

    // ── normalize_case_expr paths ──────────────────────────────────

    #[test]
    fn case_with_operand() {
        if let Statement::Query(q) =
            norm("SELECT CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END FROM t")
            && let QueryBody::Select(s) = q.body
            && let SelectItem::Expr {
                expr: Expr::Case {
                    operand, else_expr, ..
                },
                ..
            } = &s.projection[0]
        {
            assert!(operand.is_some());
            assert!(else_expr.is_some());
        }
    }

    #[test]
    fn case_without_operand() {
        if let Statement::Query(q) = norm("SELECT CASE WHEN x > 1 THEN 'hi' END FROM t")
            && let QueryBody::Select(s) = q.body
            && let SelectItem::Expr {
                expr: Expr::Case {
                    operand, else_expr, ..
                },
                ..
            } = &s.projection[0]
        {
            assert!(operand.is_none());
            assert!(else_expr.is_none());
        }
    }

    // ── normalize_expr_node paths ──────────────────────────────────

    #[test]
    fn expr_type_cast() {
        if let Statement::Query(q) = norm("SELECT CAST(1 AS TEXT)")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Cast { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn expr_is_null() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE x IS NULL")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(&s.filter, Some(Expr::IsNull { .. })));
        }
    }

    #[test]
    fn expr_is_not_null() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE x IS NOT NULL")
            && let QueryBody::Select(s) = q.body
        {
            // IS NOT NULL normalizes to IsNull{negated:true} or Unary Not
            assert!(s.filter.is_some());
        }
    }

    // ── normalize_sql_value_function paths ─────────────────────────

    #[test]
    fn current_timestamp() {
        if let Statement::Query(q) = norm("SELECT CURRENT_TIMESTAMP")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Function { .. },
                    ..
                }
            ));
        }
    }

    #[test]
    fn current_date_fn() {
        if let Statement::Query(q) = norm("SELECT CURRENT_DATE")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.projection[0],
                SelectItem::Expr {
                    expr: Expr::Function { .. },
                    ..
                }
            ));
        }
    }

    // ── normalize_from_item paths ──────────────────────────────────

    #[test]
    fn from_join_left() {
        if let Statement::Query(q) = norm("SELECT * FROM t LEFT JOIN u ON t.id = u.id")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.from[0],
                FromItem::Join {
                    kind: JoinKind::Left,
                    ..
                }
            ));
        }
    }

    #[test]
    fn from_join_right() {
        if let Statement::Query(q) = norm("SELECT * FROM t RIGHT JOIN u ON t.id = u.id")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.from[0],
                FromItem::Join {
                    kind: JoinKind::Right,
                    ..
                }
            ));
        }
    }

    #[test]
    fn from_join_full() {
        if let Statement::Query(q) = norm("SELECT * FROM t FULL OUTER JOIN u ON t.id = u.id")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.from[0],
                FromItem::Join {
                    kind: JoinKind::Full,
                    ..
                }
            ));
        }
    }

    #[test]
    fn from_join_cross() {
        if let Statement::Query(q) = norm("SELECT * FROM t CROSS JOIN u")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(
                &s.from[0],
                FromItem::Join {
                    kind: JoinKind::Cross,
                    ..
                }
            ));
        }
    }

    #[test]
    fn from_subquery() {
        if let Statement::Query(q) = norm("SELECT * FROM (SELECT 1 AS x) AS sub")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(&s.from[0], FromItem::Subquery { .. }));
        }
    }

    #[test]
    fn from_join_using() {
        if let Statement::Query(q) = norm("SELECT * FROM t JOIN u USING (id)")
            && let QueryBody::Select(s) = q.body
            && let FromItem::Join {
                constraint: JoinConstraint::Using(cols),
                ..
            } = &s.from[0]
        {
            assert_eq!(cols, &["id"]);
        }
    }

    #[test]
    fn from_function_call() {
        if let Statement::Query(q) = norm("SELECT * FROM generate_series(1, 5)") {
            if let QueryBody::Select(s) = q.body {
                assert!(matches!(
                    &s.from[0],
                    FromItem::Function { name, .. } if name == "generate_series"
                ));
            }
        } else {
            panic!("expected Query");
        }
    }

    // ── normalize_select_item paths ────────────────────────────────

    #[test]
    fn select_qualified_wildcard() {
        if let Statement::Query(q) = norm("SELECT t.* FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(matches!(&s.projection[0], SelectItem::QualifiedWildcard(_)));
        }
    }

    #[test]
    fn select_alias() {
        if let Statement::Query(q) = norm("SELECT 1 AS my_alias")
            && let QueryBody::Select(s) = q.body
            && let SelectItem::Expr { alias, .. } = &s.projection[0]
        {
            assert_eq!(alias.as_deref(), Some("my_alias"));
        }
    }

    // ── set operations ─────────────────────────────────────────────

    #[test]
    fn set_union_all() {
        if let Statement::Query(q) = norm("SELECT 1 UNION ALL SELECT 2") {
            assert!(matches!(
                q.body,
                QueryBody::SetOperation {
                    op: SetOperation::Union,
                    all: true,
                    ..
                }
            ));
        }
    }

    #[test]
    fn set_union() {
        if let Statement::Query(q) = norm("SELECT 1 UNION SELECT 2") {
            assert!(matches!(
                q.body,
                QueryBody::SetOperation {
                    op: SetOperation::Union,
                    all: false,
                    ..
                }
            ));
        }
    }

    #[test]
    fn set_intersect() {
        if let Statement::Query(q) = norm("SELECT 1 INTERSECT SELECT 2") {
            assert!(matches!(
                q.body,
                QueryBody::SetOperation {
                    op: SetOperation::Intersect,
                    all: false,
                    ..
                }
            ));
        }
    }

    #[test]
    fn set_intersect_all() {
        if let Statement::Query(q) = norm("SELECT 1 INTERSECT ALL SELECT 2") {
            assert!(matches!(
                q.body,
                QueryBody::SetOperation {
                    op: SetOperation::Intersect,
                    all: true,
                    ..
                }
            ));
        }
    }

    #[test]
    fn set_except() {
        if let Statement::Query(q) = norm("SELECT 1 EXCEPT SELECT 2") {
            assert!(matches!(
                q.body,
                QueryBody::SetOperation {
                    op: SetOperation::Except,
                    all: false,
                    ..
                }
            ));
        }
    }

    #[test]
    fn set_except_all() {
        if let Statement::Query(q) = norm("SELECT 1 EXCEPT ALL SELECT 2") {
            assert!(matches!(
                q.body,
                QueryBody::SetOperation {
                    op: SetOperation::Except,
                    all: true,
                    ..
                }
            ));
        }
    }

    // ── normalize_order_by paths ───────────────────────────────────

    #[test]
    fn order_by_desc() {
        if let Statement::Query(q) = norm("SELECT * FROM t ORDER BY x DESC") {
            assert!(q.order_by[0].descending);
        }
    }

    #[test]
    fn order_by_nulls_first_normalizes() {
        if let Statement::Query(q) = norm("SELECT * FROM t ORDER BY x ASC NULLS FIRST") {
            assert!(!q.order_by[0].descending);
            assert_eq!(q.order_by[0].nulls_first, Some(true));
            assert!(q.order_by[0].to_sql().contains("NULLS FIRST"));
        } else {
            panic!("expected query");
        }
    }

    #[test]
    fn order_by_nulls_last_normalizes() {
        if let Statement::Query(q) = norm("SELECT * FROM t ORDER BY x DESC NULLS LAST") {
            assert!(q.order_by[0].descending);
            assert_eq!(q.order_by[0].nulls_first, Some(false));
            assert!(q.order_by[0].to_sql().contains("NULLS LAST"));
        } else {
            panic!("expected query");
        }
    }

    #[test]
    fn order_by_nulls_default_stays_unspecified() {
        if let Statement::Query(q) = norm("SELECT * FROM t ORDER BY x DESC") {
            assert_eq!(q.order_by[0].nulls_first, None);
            assert_eq!(q.order_by[0].to_sql(), "x DESC");
        } else {
            panic!("expected query");
        }
    }

    #[test]
    fn order_by_asc() {
        if let Statement::Query(q) = norm("SELECT * FROM t ORDER BY x ASC") {
            assert!(!q.order_by[0].descending);
            assert_eq!(q.order_by[0].nulls_first, None);
        }
    }

    // ── normalize_query paths ──────────────────────────────────────

    #[test]
    fn query_limit_offset() {
        if let Statement::Query(q) = norm("SELECT * FROM t LIMIT 10 OFFSET 5") {
            assert!(q.limit.is_some());
            assert!(q.offset.is_some());
        }
    }

    // ── normalize_insert paths ─────────────────────────────────────

    #[test]
    fn insert_on_conflict_nothing() {
        if let Statement::Insert(ins) = norm("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING") {
            assert!(matches!(
                ins.on_conflict,
                Some(ConflictAction::DoNothing { .. })
            ));
        }
    }

    #[test]
    fn insert_on_conflict_update() {
        if let Statement::Insert(ins) =
            norm("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val")
        {
            assert!(matches!(
                ins.on_conflict,
                Some(ConflictAction::DoUpdate { .. })
            ));
        }
    }

    #[test]
    fn insert_on_conflict_constraint() {
        if let Statement::Insert(ins) =
            norm("INSERT INTO t VALUES (1) ON CONFLICT ON CONSTRAINT pk_t DO NOTHING")
            && let Some(ConflictAction::DoNothing { target }) = ins.on_conflict
        {
            assert!(matches!(target, ConflictTarget::Constraint(_)));
        }
    }

    #[test]
    fn insert_returning() {
        if let Statement::Insert(ins) = norm("INSERT INTO t VALUES (1) RETURNING id") {
            assert!(!ins.returning.is_empty());
        }
    }

    #[test]
    fn insert_from_query() {
        if let Statement::Insert(ins) = norm("INSERT INTO t SELECT * FROM u") {
            assert!(matches!(ins.source, InsertSource::Query(_)));
        }
    }

    #[test]
    fn insert_hex_blob_literal() {
        if let Statement::Insert(ins) = norm("INSERT INTO t VALUES (X'0102ff')") {
            let InsertSource::Values(rows) = ins.source else {
                panic!("expected VALUES source");
            };
            assert_eq!(
                rows[0][0],
                Expr::Literal(Value::Blob(vec![0x01, 0x02, 0xff]))
            );
        } else {
            panic!("expected Insert statement");
        }
    }

    #[test]
    fn update_returning() {
        if let Statement::Update(update) = norm("UPDATE t SET a = 1 RETURNING id, a") {
            assert_eq!(update.returning.len(), 2);
        } else {
            panic!("expected Update statement");
        }
    }

    #[test]
    fn delete_returning() {
        if let Statement::Delete(delete) = norm("DELETE FROM t WHERE id = 1 RETURNING id") {
            assert_eq!(delete.returning.len(), 1);
        } else {
            panic!("expected Delete statement");
        }
    }

    // ── normalize_create_table paths ───────────────────────────────

    #[test]
    fn create_table_temp() {
        if let Statement::CreateTable(ct) = norm("CREATE TEMP TABLE t (id INT PRIMARY KEY)") {
            assert!(ct.temporary);
        }
    }

    #[test]
    fn create_table_if_not_exists() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)")
        {
            assert!(ct.if_not_exists);
        }
    }

    // ── normalize_column_definition paths ──────────────────────────

    #[test]
    fn column_not_null() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL)")
        {
            assert!(!ct.columns[1].nullable);
        }
    }

    #[test]
    fn column_default_value() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, val INT DEFAULT 42)")
        {
            assert!(ct.columns[1].default.is_some());
        }
    }

    #[test]
    fn column_unique() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, email TEXT UNIQUE)")
        {
            assert!(ct.columns[1].unique);
        }
    }

    #[test]
    fn column_generated() {
        if let Statement::CreateTable(ct) = norm(
            "CREATE TABLE t (id INT PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x * 2) STORED)",
        ) {
            assert!(ct.columns[2].generated.is_some());
            assert!(ct.columns[2].generated_stored);
        }
    }

    #[test]
    fn column_generated_virtual_mode() {
        if let Statement::CreateTable(ct) = normalize_statement_text_with_generated_modes(
            "CREATE TABLE t (id INT PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x * 2) STORED)",
            &[false],
        )
        .unwrap()
        {
            assert!(ct.columns[2].generated.is_some());
            assert!(!ct.columns[2].generated_stored);
        }
    }

    #[test]
    fn column_check() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, val INT CHECK (val > 0))")
        {
            assert!(!ct.columns[1].checks.is_empty());
        }
    }

    // ── normalize_table_constraint paths ───────────────────────────

    #[test]
    fn table_constraint_unique() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b))")
        {
            assert!(
                ct.constraints
                    .iter()
                    .any(|c| matches!(c, TableConstraint::Unique { .. }))
            );
        }
    }

    #[test]
    fn table_constraint_check() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, a INT, CHECK (a > 0))")
        {
            assert!(
                ct.constraints
                    .iter()
                    .any(|c| matches!(c, TableConstraint::Check { .. }))
            );
        }
    }

    #[test]
    fn table_constraint_fk() {
        if let Statement::CreateTable(ct) = norm(
            "CREATE TABLE t (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES parent(id))",
        ) {
            assert!(
                ct.constraints
                    .iter()
                    .any(|c| matches!(c, TableConstraint::ForeignKey { .. }))
            );
        }
    }

    // ── normalize_fk_action paths ──────────────────────────────────

    #[test]
    fn fk_cascade_actions() {
        if let Statement::CreateTable(ct) = norm(
            "CREATE TABLE t (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE)",
        ) && let Some(fk) = &ct.columns[1].references
        {
            assert_eq!(fk.on_delete, ForeignKeyActionSpec::Cascade);
            assert_eq!(fk.on_update, ForeignKeyActionSpec::Cascade);
        }
    }

    #[test]
    fn fk_set_null_actions() {
        if let Statement::CreateTable(ct) = norm(
            "CREATE TABLE t (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE SET NULL ON UPDATE SET NULL)",
        ) && let Some(fk) = &ct.columns[1].references
        {
            assert_eq!(fk.on_delete, ForeignKeyActionSpec::SetNull);
            assert_eq!(fk.on_update, ForeignKeyActionSpec::SetNull);
        }
    }

    #[test]
    fn fk_restrict_action() {
        if let Statement::CreateTable(ct) =
            norm("CREATE TABLE t (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE RESTRICT)")
            && let Some(fk) = &ct.columns[1].references
        {
            assert_eq!(fk.on_delete, ForeignKeyActionSpec::Restrict);
        }
    }

    // ── normalize_create_index paths ───────────────────────────────

    #[test]
    fn create_index_unique() {
        if let Statement::CreateIndex(ci) = norm("CREATE UNIQUE INDEX idx ON t (col)") {
            assert!(ci.unique);
        }
    }

    #[test]
    fn create_index_if_not_exists() {
        if let Statement::CreateIndex(ci) = norm("CREATE INDEX IF NOT EXISTS idx ON t (col)") {
            assert!(ci.if_not_exists);
        }
    }

    #[test]
    fn create_index_gin() {
        if let Statement::CreateIndex(ci) = norm("CREATE INDEX idx ON t USING gin (col)") {
            assert_eq!(ci.access_method, "gin");
        }
    }

    #[test]
    fn create_index_partial() {
        if let Statement::CreateIndex(ci) = norm("CREATE INDEX idx ON t (col) WHERE active = true")
        {
            assert!(ci.predicate.is_some());
        }
    }

    #[test]
    fn create_index_include_columns() {
        if let Statement::CreateIndex(ci) = norm("CREATE INDEX idx ON t (col) INCLUDE (a, b)") {
            assert_eq!(ci.include_columns, vec!["a".to_string(), "b".to_string()]);
        }
    }

    #[test]
    fn create_index_expression() {
        if let Statement::CreateIndex(ci) = norm("CREATE INDEX idx ON t ((col + 1))") {
            assert!(
                ci.columns
                    .iter()
                    .any(|c| matches!(c, IndexExpression::Expr(_)))
            );
        }
    }

    #[test]
    fn create_schema_basic() {
        if let Statement::CreateSchema {
            name,
            if_not_exists,
        } = norm("CREATE SCHEMA app")
        {
            assert_eq!(name, "app");
            assert!(!if_not_exists);
        } else {
            panic!("expected create schema");
        }
    }

    #[test]
    fn create_schema_if_not_exists() {
        if let Statement::CreateSchema {
            name,
            if_not_exists,
        } = norm("CREATE SCHEMA IF NOT EXISTS app")
        {
            assert_eq!(name, "app");
            assert!(if_not_exists);
        } else {
            panic!("expected create schema");
        }
    }

    #[test]
    fn create_schema_with_authorization_is_rejected() {
        let err = norm_err("CREATE SCHEMA app AUTHORIZATION bob");
        assert!(err.contains("AUTHORIZATION"));
    }

    // ── normalize_create_view ──────────────────────────────────────

    #[test]
    fn create_view_normal() {
        if let Statement::CreateView(cv) = norm("CREATE VIEW v AS SELECT * FROM t") {
            assert_eq!(cv.view_name, "v");
            assert!(!cv.temporary);
        }
    }

    #[test]
    fn create_view_temp() {
        if let Statement::CreateView(cv) = norm("CREATE TEMP VIEW v AS SELECT 1") {
            assert!(cv.temporary);
        }
    }

    // ── normalize_explain ──────────────────────────────────────────

    #[test]
    fn explain_simple() {
        assert!(matches!(norm("EXPLAIN SELECT 1"), Statement::Explain(_)));
    }

    #[test]
    fn explain_analyze() {
        if let Statement::Explain(ex) = norm("EXPLAIN ANALYZE SELECT 1") {
            assert!(ex.analyze);
        }
    }

    // ── normalize_drop paths ───────────────────────────────────────

    #[test]
    fn drop_table_if_exists() {
        if let Statement::DropTable { if_exists, .. } = norm("DROP TABLE IF EXISTS t") {
            assert!(if_exists);
        }
    }

    #[test]
    fn drop_index() {
        assert!(matches!(
            norm("DROP INDEX idx"),
            Statement::DropIndex { .. }
        ));
    }

    #[test]
    fn drop_view() {
        assert!(matches!(norm("DROP VIEW v"), Statement::DropView { .. }));
    }

    #[test]
    fn drop_trigger() {
        assert!(matches!(
            norm("DROP TRIGGER trig ON t"),
            Statement::DropTrigger { .. }
        ));
    }

    // ── normalize_rename paths ─────────────────────────────────────

    #[test]
    fn rename_table() {
        if let Statement::AlterTable {
            table_name,
            actions,
        } = norm("ALTER TABLE t RENAME TO u")
        {
            assert_eq!(table_name, "t");
            assert!(
                matches!(&actions[0], AlterTableAction::RenameTable { new_name } if new_name == "u")
            );
        } else {
            panic!("expected AlterTable");
        }
    }

    #[test]
    fn rename_column() {
        if let Statement::AlterTable { actions, .. } = norm("ALTER TABLE t RENAME COLUMN x TO y") {
            assert!(
                matches!(&actions[0], AlterTableAction::RenameColumn { old_name, new_name } if old_name == "x" && new_name == "y")
            );
        } else {
            panic!("expected AlterTable");
        }
    }

    #[test]
    fn rename_view() {
        if let Statement::AlterViewRename {
            view_name,
            new_name,
        } = norm("ALTER VIEW v RENAME TO w")
        {
            assert_eq!(view_name, "v");
            assert_eq!(new_name, "w");
        } else {
            panic!("expected AlterViewRename");
        }
    }

    // ── normalize_alter_table paths ────────────────────────────────

    #[test]
    fn alter_table_add_column() {
        if let Statement::AlterTable { actions, .. } = norm("ALTER TABLE t ADD COLUMN x INT") {
            assert!(matches!(&actions[0], AlterTableAction::AddColumn(_)));
        }
    }

    #[test]
    fn alter_table_drop_column() {
        if let Statement::AlterTable { actions, .. } = norm("ALTER TABLE t DROP COLUMN x") {
            assert!(matches!(&actions[0], AlterTableAction::DropColumn { .. }));
        }
    }

    #[test]
    fn alter_table_alter_column_type() {
        if let Statement::AlterTable { actions, .. } =
            norm("ALTER TABLE t ALTER COLUMN x TYPE TEXT")
        {
            assert!(matches!(
                &actions[0],
                AlterTableAction::AlterColumnType { .. }
            ));
        }
    }

    #[test]
    fn alter_table_add_column_rejects_serial() {
        assert!(norm_err("ALTER TABLE t ADD COLUMN seq SERIAL").contains("SERIAL"));
    }

    #[test]
    fn alter_table_alter_column_type_rejects_json() {
        assert!(norm_err("ALTER TABLE t ALTER COLUMN body TYPE JSONB").contains("JSON/JSONB"));
    }

    #[test]
    fn alter_table_add_constraint() {
        if let Statement::AlterTable { actions, .. } =
            norm("ALTER TABLE t ADD CONSTRAINT c CHECK (x > 0)")
        {
            assert!(matches!(
                &actions[0],
                AlterTableAction::AddConstraint(TableConstraint::Check { name, .. })
                    if name.as_deref() == Some("c")
            ));
        } else {
            panic!("expected AlterTable");
        }
    }

    #[test]
    fn alter_table_drop_constraint() {
        if let Statement::AlterTable { actions, .. } = norm("ALTER TABLE t DROP CONSTRAINT c") {
            assert!(matches!(
                &actions[0],
                AlterTableAction::DropConstraint { constraint_name } if constraint_name == "c"
            ));
        } else {
            panic!("expected AlterTable");
        }
    }

    // ── normalize_create_trigger paths ─────────────────────────────

    #[test]
    fn create_trigger_after_insert() {
        if let Statement::CreateTrigger(ct) = norm(
            "CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('SELECT 1')",
        ) {
            assert_eq!(ct.kind, TriggerKindSpec::After);
            assert_eq!(ct.event, TriggerEventSpec::Insert);
        }
    }

    #[test]
    fn create_trigger_instead_of() {
        if let Statement::CreateTrigger(ct) = norm(
            "CREATE TRIGGER trg INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('SELECT 1')",
        ) {
            assert_eq!(ct.kind, TriggerKindSpec::InsteadOf);
        }
    }

    // ── normalize_with_clause paths ────────────────────────────────

    #[test]
    fn with_recursive() {
        if let Statement::Query(q) = norm(
            "WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 5) SELECT * FROM cte",
        ) {
            assert!(q.recursive);
        }
    }

    #[test]
    fn with_non_recursive() {
        if let Statement::Query(q) = norm("WITH cte AS (SELECT 1 AS n) SELECT * FROM cte") {
            assert!(!q.recursive);
        }
    }

    #[test]
    fn values_query_body_normalizes() {
        if let Statement::Query(query) = norm("VALUES (1, 'a'), (2, 'b')") {
            match query.body {
                QueryBody::Values(rows) => {
                    assert_eq!(rows.len(), 2);
                    assert_eq!(rows[0].len(), 2);
                }
                other => panic!("expected VALUES query body, got {other:?}"),
            }
        } else {
            panic!("expected Query");
        }
    }

    #[test]
    fn create_table_as_normalizes() {
        if let Statement::CreateTableAs(statement) =
            norm("CREATE TABLE t_copy AS SELECT 1 AS id, 'x' AS name")
        {
            assert_eq!(statement.table_name, "t_copy");
            assert!(!statement.temporary);
            assert!(statement.with_data);
            assert!(statement.column_names.is_empty());
        } else {
            panic!("expected CreateTableAs");
        }
    }

    #[test]
    fn create_table_as_with_no_data_normalizes() {
        if let Statement::CreateTableAs(statement) =
            norm("CREATE TABLE t_copy AS SELECT 1 AS id WITH NO DATA")
        {
            assert!(!statement.with_data);
        } else {
            panic!("expected CreateTableAs");
        }
    }

    #[test]
    fn create_table_as_column_list_normalizes() {
        if let Statement::CreateTableAs(statement) =
            norm("CREATE TABLE t_copy (a, b) AS SELECT 1, 'x'")
        {
            assert_eq!(
                statement.column_names,
                vec!["a".to_string(), "b".to_string()]
            );
        } else {
            panic!("expected CreateTableAs");
        }
    }

    #[test]
    fn lateral_subquery_normalizes() {
        if let Statement::Query(query) = norm("SELECT * FROM t, LATERAL (SELECT t.id) AS x") {
            match &query.body {
                QueryBody::Select(select) => {
                    assert!(matches!(
                        &select.from[1],
                        FromItem::Subquery { lateral: true, .. }
                    ));
                }
                other => panic!("expected SELECT body, got {other:?}"),
            }
        } else {
            panic!("expected Query");
        }
    }

    // ── normalize_distinct_clause ──────────────────────────────────

    #[test]
    fn select_distinct() {
        if let Statement::Query(q) = norm("SELECT DISTINCT a FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(s.distinct);
        }
    }

    #[test]
    fn select_distinct_on() {
        if let Statement::Query(q) = norm("SELECT DISTINCT ON (a) a, b FROM t")
            && let QueryBody::Select(s) = q.body
        {
            assert!(s.distinct);
            assert!(!s.distinct_on.is_empty());
        }
    }

    // ── normalize_like_pattern paths ───────────────────────────────

    #[test]
    fn like_with_escape() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE name LIKE 'a%' ESCAPE '\\'")
            && let QueryBody::Select(s) = q.body
            && let Some(Expr::Like { escape, .. }) = &s.filter
        {
            assert!(escape.is_some());
        }
    }

    // ── normalize_vacuum / analyze paths ───────────────────────────

    #[test]
    fn analyze_statement() {
        assert!(matches!(norm("ANALYZE t"), Statement::Analyze { .. }));
    }

    // ── parameter expressions ──────────────────────────────────────

    #[test]
    fn parameter_reference() {
        if let Statement::Query(q) = norm("SELECT * FROM t WHERE id = $1")
            && let QueryBody::Select(s) = q.body
            && let Some(Expr::Binary { right, .. }) = &s.filter
        {
            assert!(matches!(right.as_ref(), Expr::Parameter(1)));
        }
    }

    // ── error paths ────────────────────────────────────────────────

    #[test]
    fn unsupported_statement_produces_error() {
        let err = norm_err("DO $$ BEGIN END $$");
        assert!(!err.is_empty());
    }

    #[test]
    fn empty_sql_errors() {
        let err = norm_err("");
        assert!(!err.is_empty());
    }
}
