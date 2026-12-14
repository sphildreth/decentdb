//! Test-only deterministic execution and snapshot helpers.
//!
//! This module is compiled only with the `test-internals` feature. It is not a
//! production API and does not alter WAL, recovery, or crash semantics: it only
//! substitutes deterministic values for wall-clock time and `random()` while a
//! [`DeterministicMode`] guard is active.

use std::cell::RefCell;
use std::collections::BTreeMap;

use crate::metadata::{SchemaIndexInfo, SchemaSnapshot, SchemaTableInfo};
use crate::{QueryResult, Value};

const DETERMINISTIC_EPOCH_MICROS: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z
const DETERMINISTIC_STEP_MICROS: i64 = 1_000;

struct DeterministicState {
    now_micros: i64,
    random: u64,
    sequence: i64,
}

thread_local! {
    static STATE: RefCell<Option<DeterministicState>> = const { RefCell::new(None) };
}

/// Scoped deterministic mode for timestamps, `random()`, and sequence values.
///
/// The guard restores the previous thread-local state on drop. Tests using it
/// must run on the thread that executes the database calls.
pub struct DeterministicMode {
    previous: Option<DeterministicState>,
}

impl DeterministicMode {
    /// Enables deterministic values with the given seed.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        let state = DeterministicState {
            now_micros: DETERMINISTIC_EPOCH_MICROS,
            random: seed ^ 0x9E37_79B9_7F4A_7C15,
            sequence: 0,
        };
        let previous = STATE.with(|slot| slot.replace(Some(state)));
        Self { previous }
    }
}

impl Drop for DeterministicMode {
    fn drop(&mut self) {
        STATE.with(|slot| {
            slot.replace(self.previous.take());
        });
    }
}

/// Runs `f` with deterministic values enabled, restoring the prior state after.
pub fn with_deterministic_mode<T>(seed: u64, f: impl FnOnce() -> T) -> T {
    let _guard = DeterministicMode::new(seed);
    f()
}

/// Returns the next deterministic timestamp in microseconds, if enabled.
pub fn deterministic_now_micros() -> Option<i64> {
    STATE.with(|slot| {
        let mut slot = slot.borrow_mut();
        let state = slot.as_mut()?;
        let value = state.now_micros;
        state.now_micros = state.now_micros.saturating_add(DETERMINISTIC_STEP_MICROS);
        Some(value)
    })
}

/// Returns the next deterministic pseudo-random `u64`, if enabled.
pub fn deterministic_u64() -> Option<u64> {
    STATE.with(|slot| {
        let mut slot = slot.borrow_mut();
        let state = slot.as_mut()?;
        state.random = splitmix64(state.random);
        Some(state.random)
    })
}

/// Returns the next deterministic sequence value, if enabled.
pub fn deterministic_sequence() -> Option<i64> {
    STATE.with(|slot| {
        let mut slot = slot.borrow_mut();
        let state = slot.as_mut()?;
        let value = state.sequence;
        state.sequence = state.sequence.saturating_add(1);
        Some(value)
    })
}

fn splitmix64(state: u64) -> u64 {
    let mut value = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

/// Stable text representation used by binding snapshot conventions.
#[must_use]
pub fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int64(value) => format!("I:{value}"),
        Value::Float64(value) => format!("F:{value:.6}"),
        Value::Bool(value) => format!("B:{value}"),
        Value::Text(value) => format!("T:{value}"),
        Value::Blob(value) => format!(
            "X:{}",
            value
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ),
        other => format!("OTHER:{other:?}"),
    }
}

/// Stable row snapshot: rows of typed text cells, in result order.
#[must_use]
pub fn rows_snapshot(result: &QueryResult) -> Vec<Vec<String>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().iter().map(format_value).collect())
        .collect()
}

/// Asserts a stable row snapshot. `expected` uses the `format_value` strings.
#[track_caller]
pub fn assert_rows_snapshot(result: &QueryResult, expected: &[&[&str]]) {
    let actual = rows_snapshot(result);
    let expected = expected
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| (*cell).to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected, "row snapshot mismatch");
}

/// Schema changes between two snapshots.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SchemaDiff {
    /// Tables present only in the new snapshot.
    pub added_tables: Vec<String>,
    /// Tables present only in the old snapshot.
    pub removed_tables: Vec<String>,
    /// Changed tables and their human-readable differences.
    pub changed_tables: BTreeMap<String, Vec<String>>,
    /// Indexes present only in the new snapshot.
    pub added_indexes: Vec<String>,
    /// Indexes present only in the old snapshot.
    pub removed_indexes: Vec<String>,
    /// Changed indexes and their human-readable differences.
    pub changed_indexes: BTreeMap<String, Vec<String>>,
}

impl SchemaDiff {
    /// Returns true when the snapshots have no table or index differences.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.added_tables.is_empty()
            && self.removed_tables.is_empty()
            && self.changed_tables.is_empty()
            && self.added_indexes.is_empty()
            && self.removed_indexes.is_empty()
            && self.changed_indexes.is_empty()
    }
}

/// Compares schema snapshots, including tables, columns, checks/foreign keys,
/// and indexes. Views/triggers are reported as changed tables when their table
/// metadata changes; dedicated view/trigger lists remain available on the
/// snapshots themselves.
#[must_use]
pub fn diff_schema_snapshots(before: &SchemaSnapshot, after: &SchemaSnapshot) -> SchemaDiff {
    let before_tables = before
        .tables
        .iter()
        .map(|table| (table.name.clone(), table))
        .collect::<BTreeMap<_, _>>();
    let after_tables = after
        .tables
        .iter()
        .map(|table| (table.name.clone(), table))
        .collect::<BTreeMap<_, _>>();
    let mut diff = SchemaDiff::default();
    for name in before_tables.keys() {
        if !after_tables.contains_key(name) {
            diff.removed_tables.push(name.clone());
        }
    }
    for (name, after_table) in &after_tables {
        let Some(before_table) = before_tables.get(name) else {
            diff.added_tables.push(name.clone());
            continue;
        };
        let changes = table_changes(before_table, after_table);
        if !changes.is_empty() {
            diff.changed_tables.insert(name.clone(), changes);
        }
    }

    let before_indexes = before
        .indexes
        .iter()
        .map(|index| (index.name.clone(), index))
        .collect::<BTreeMap<_, _>>();
    let after_indexes = after
        .indexes
        .iter()
        .map(|index| (index.name.clone(), index))
        .collect::<BTreeMap<_, _>>();
    for name in before_indexes.keys() {
        if !after_indexes.contains_key(name) {
            diff.removed_indexes.push(name.clone());
        }
    }
    for (name, after_index) in &after_indexes {
        let Some(before_index) = before_indexes.get(name) else {
            diff.added_indexes.push(name.clone());
            continue;
        };
        let changes = index_changes(before_index, after_index);
        if !changes.is_empty() {
            diff.changed_indexes.insert(name.clone(), changes);
        }
    }
    diff
}

fn table_changes(before: &SchemaTableInfo, after: &SchemaTableInfo) -> Vec<String> {
    let mut changes = Vec::new();
    if before.primary_key_columns != after.primary_key_columns {
        changes.push(format!(
            "primary key {:?} -> {:?}",
            before.primary_key_columns, after.primary_key_columns
        ));
    }
    if before.checks != after.checks {
        changes.push("check constraints changed".to_string());
    }
    if before.foreign_keys != after.foreign_keys {
        changes.push("foreign keys changed".to_string());
    }
    let before_columns = before
        .columns
        .iter()
        .map(|column| (column.name.clone(), column))
        .collect::<BTreeMap<_, _>>();
    let after_columns = after
        .columns
        .iter()
        .map(|column| (column.name.clone(), column))
        .collect::<BTreeMap<_, _>>();
    for name in before_columns.keys() {
        if !after_columns.contains_key(name) {
            changes.push(format!("column {name} removed"));
        }
    }
    for (name, after_column) in &after_columns {
        match before_columns.get(name) {
            None => changes.push(format!("column {name} added")),
            Some(before_column) => {
                if *before_column != *after_column {
                    changes.push(format!("column {name} changed"));
                }
            }
        }
    }
    changes
}

fn index_changes(before: &SchemaIndexInfo, after: &SchemaIndexInfo) -> Vec<String> {
    let mut changes = Vec::new();
    if before.table_name != after.table_name {
        changes.push(format!(
            "table {} -> {}",
            before.table_name, after.table_name
        ));
    }
    if before.kind != after.kind {
        changes.push(format!("kind {} -> {}", before.kind, after.kind));
    }
    if before.unique != after.unique {
        changes.push(format!("unique {} -> {}", before.unique, after.unique));
    }
    if before.columns != after.columns {
        changes.push(format!(
            "columns {:?} -> {:?}",
            before.columns, after.columns
        ));
    }
    if before.include_columns != after.include_columns {
        changes.push(format!(
            "include columns {:?} -> {:?}",
            before.include_columns, after.include_columns
        ));
    }
    if before.predicate_sql != after.predicate_sql {
        changes.push("predicate changed".to_string());
    }
    changes
}

/// Canonical benchmark-shaped schema for reproducible fixtures.
#[must_use]
pub fn benchmark_schema_sql() -> &'static str {
    "CREATE TABLE bench_users (id INT64 PRIMARY KEY, name TEXT, score FLOAT64);\
     CREATE TABLE bench_events (id INT64 PRIMARY KEY, user_id INT64, amount FLOAT64, status TEXT);\
     CREATE INDEX idx_bench_events_user ON bench_events(user_id);"
}

/// Returns a stable schema snapshot fixture (three tables, one index).
#[must_use]
pub fn benchmark_schema_fixture() -> &'static [&'static str] {
    &["bench_events", "bench_users", "idx_bench_events_user"]
}
