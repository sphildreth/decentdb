//! Public result rows and internal row-set buffers.

use std::sync::Arc;

use crate::catalog::ColumnType;
use crate::record::value::Value;
use smallvec::SmallVec;

#[derive(Clone, Debug, PartialEq)]
pub struct QueryRow {
    values: SmallVec<[Value; 4]>,
}

impl QueryRow {
    #[must_use]
    pub fn new(values: Vec<Value>) -> Self {
        Self {
            values: SmallVec::from_vec(values),
        }
    }

    #[must_use]
    pub(crate) fn from_small_values(values: SmallVec<[Value; 4]>) -> Self {
        Self { values }
    }

    #[must_use]
    pub fn values(&self) -> &[Value] {
        self.values.as_slice()
    }

    pub(crate) fn into_values(self) -> Vec<Value> {
        self.values.into_vec()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    columns: Option<Arc<[String]>>,
    rows: Vec<QueryRow>,
    affected_rows: u64,
    explain_lines: Vec<String>,
}

impl QueryResult {
    #[must_use]
    pub fn empty() -> Self {
        Self {
            columns: None,
            rows: Vec::new(),
            affected_rows: 0,
            explain_lines: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_rows(columns: Vec<String>, rows: Vec<QueryRow>) -> Self {
        let affected_rows = rows.len() as u64;
        Self {
            columns: Some(Arc::from(columns)),
            rows,
            affected_rows,
            explain_lines: Vec::new(),
        }
    }

    #[must_use]
    pub(crate) fn with_shared_columns(columns: Arc<[String]>, rows: Vec<QueryRow>) -> Self {
        let affected_rows = rows.len() as u64;
        Self {
            columns: Some(columns),
            rows,
            affected_rows,
            explain_lines: Vec::new(),
        }
    }

    #[must_use]
    #[inline(always)]
    pub fn with_affected_rows(affected_rows: u64) -> Self {
        Self {
            columns: None,
            rows: Vec::new(),
            affected_rows,
            explain_lines: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_explain(lines: Vec<String>) -> Self {
        Self {
            columns: Some(Arc::from(["plan".to_string()])),
            rows: lines
                .iter()
                .cloned()
                .map(|line| QueryRow::new(vec![Value::Text(line)]))
                .collect(),
            affected_rows: 0,
            explain_lines: lines,
        }
    }

    #[must_use]
    pub fn columns(&self) -> &[String] {
        self.columns.as_deref().unwrap_or(&[])
    }

    #[must_use]
    pub fn rows(&self) -> &[QueryRow] {
        &self.rows
    }

    pub(crate) fn into_columns_and_rows(self) -> (Vec<String>, Vec<QueryRow>) {
        let columns = self
            .columns
            .map(|cols| cols.iter().cloned().collect())
            .unwrap_or_default();
        (columns, self.rows)
    }

    #[must_use]
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

    #[must_use]
    pub fn explain_lines(&self) -> &[String] {
        &self.explain_lines
    }
}

/// Borrowed or owned row values used by projection and join helpers.
///
/// The borrowed variant never outlives the source `Dataset` row. Callers must
/// not retain it after the source dataset is dropped or mutated; this mirrors
/// the C ABI row-view lifetime rule in ADR 0224.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RowView<'a> {
    Borrowed(&'a [Value]),
}

impl<'a> RowView<'a> {
    #[must_use]
    pub(crate) fn borrow(row: &'a [Value]) -> Self {
        Self::Borrowed(row)
    }

    #[must_use]
    pub(crate) fn as_slice(&self) -> &'a [Value] {
        match self {
            Self::Borrowed(row) => row,
        }
    }

    #[must_use]
    pub(crate) fn get(&self, index: usize) -> Option<&'a Value> {
        self.as_slice().get(index)
    }

    pub(crate) fn project(&self, plan: &[usize]) -> crate::error::Result<Vec<Value>> {
        let mut output = Vec::with_capacity(plan.len());
        for index in plan {
            output.push(
                self.get(*index)
                    .ok_or_else(|| {
                        crate::DbError::internal("projection source index exceeds row width")
                    })?
                    .clone(),
            );
        }
        Ok(output)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ColumnBinding {
    pub(crate) table: Option<String>,
    pub(crate) source_table: Option<String>,
    /// The resolved source type, retained even when the row value is NULL.
    pub(crate) column_type: Option<ColumnType>,
    pub(crate) name: String,
    pub(crate) hidden: bool,
    /// Hidden from unqualified `*` but still visible through `table.*`.
    /// JOIN USING/NATURAL marks the merged key columns this way so that
    /// `left.*` and `right.*` keep every physical column.
    pub(crate) wildcard_hidden: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Dataset {
    pub(crate) columns: Vec<ColumnBinding>,
    pub(crate) rows: Arc<Vec<Vec<Value>>>,
}

impl Dataset {
    #[must_use]
    pub(crate) fn empty() -> Self {
        Self {
            columns: Vec::new(),
            rows: Arc::new(Vec::new()),
        }
    }

    #[must_use]
    pub(crate) fn with_rows(columns: Vec<ColumnBinding>, rows: Vec<Vec<Value>>) -> Self {
        Self {
            columns,
            rows: Arc::new(rows),
        }
    }

    #[must_use]
    pub(crate) fn share_rows(&self, columns: Vec<ColumnBinding>) -> Self {
        Self {
            columns,
            rows: Arc::clone(&self.rows),
        }
    }

    /// Borrows each row as a scan-friendly `RowView` without cloning values.
    pub(crate) fn row_views(&self) -> impl Iterator<Item = RowView<'_>> {
        self.rows.iter().map(|row| RowView::borrow(row.as_slice()))
    }

    pub(crate) fn rows_mut(&mut self) -> &mut Vec<Vec<Value>> {
        Arc::make_mut(&mut self.rows)
    }

    #[must_use]
    pub(crate) fn into_rows(self) -> Vec<Vec<Value>> {
        Arc::unwrap_or_clone(self.rows)
    }

    pub(crate) fn set_rows(&mut self, rows: Vec<Vec<Value>>) {
        self.rows = Arc::new(rows);
    }

    pub(crate) fn take_rows(&mut self) -> Vec<Vec<Value>> {
        Arc::unwrap_or_clone(std::mem::take(&mut self.rows))
    }
}

impl ColumnBinding {
    #[must_use]
    pub(crate) fn visible(table: Option<String>, name: String) -> Self {
        Self {
            source_table: table.clone(),
            column_type: None,
            table,
            name,
            hidden: false,
            wildcard_hidden: false,
        }
    }

    #[must_use]
    pub(crate) fn visible_source(
        table: Option<String>,
        source_table: Option<String>,
        name: String,
    ) -> Self {
        Self {
            table,
            source_table,
            column_type: None,
            name,
            hidden: false,
            wildcard_hidden: false,
        }
    }

    #[must_use]
    pub(crate) fn hidden_source(
        table: Option<String>,
        source_table: Option<String>,
        name: String,
    ) -> Self {
        Self {
            table,
            source_table,
            column_type: None,
            name,
            hidden: true,
            wildcard_hidden: false,
        }
    }

    #[must_use]
    pub(crate) fn with_type(mut self, column_type: ColumnType) -> Self {
        self.column_type = Some(column_type);
        self
    }

    /// Returns whether this binding belongs to `table.*`.
    ///
    /// USING/NATURAL key columns are hidden from unqualified `*` but must
    /// remain visible through a qualified wildcard.
    #[must_use]
    pub(crate) fn visible_in_qualified_wildcard(&self, table: &str) -> bool {
        self.table.as_deref() == Some(table) && (!self.hidden || self.wildcard_hidden)
    }

    #[must_use]
    pub(crate) fn as_output(&self) -> Self {
        Self {
            table: self.table.clone(),
            source_table: self.source_table.clone(),
            column_type: self.column_type,
            name: self.name.clone(),
            hidden: false,
            wildcard_hidden: false,
        }
    }
}
