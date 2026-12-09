# SQL Capability Matrix

This page is generated from `crates/decentdb/tests/fixtures/sql_capabilities.json`
by `scripts/generate_sql_capabilities.py`. Do not edit it by hand.

Engine version: `3.0.0`

The same manifest is executed by
`cargo test -p decentdb --test sql_capability_matrix_tests`, so every
`supported` example must actually run and every `unsupported` entry
must fail with the documented error.

| Category | Capability | Status | Documentation |
|----------|------------|--------|---------------|
| window | `window.row_number_partition` | ✅ supported | [sql-reference.md#window-functions](sql-reference.md#window-functions) |
| window | `window.lag_lead` | ✅ supported | [sql-reference.md#window-functions](sql-reference.md#window-functions) |
| window | `window.first_last_nth` | ✅ supported | [sql-reference.md#window-functions](sql-reference.md#window-functions) |
| window | `window.rows_frame` | ✅ supported | [sql-reference.md#window-functions](sql-reference.md#window-functions) |
| window | `window.unsupported_name` | ❌ unsupported | [sql-reference.md#window-functions](sql-reference.md#window-functions) |
| cte | `cte.non_recursive` | ✅ supported | [sql-reference.md#common-table-expressions-cte](sql-reference.md#common-table-expressions-cte) |
| cte | `cte.recursive` | ✅ supported | [sql-reference.md#common-table-expressions-cte](sql-reference.md#common-table-expressions-cte) |
| set_operation | `set_ops.union_intersect_except` | ✅ supported | [sql-reference.md](sql-reference.md) |
| scalar_function | `scalar.string_functions` | ✅ supported | [sql-reference.md#scalar-functions](sql-reference.md#scalar-functions) |
| scalar_function | `scalar.conditional_functions` | ✅ supported | [sql-reference.md#scalar-functions](sql-reference.md#scalar-functions) |
| scalar_function | `scalar.printf` | ❌ unsupported | [sql-reference.md#scalar-functions](sql-reference.md#scalar-functions) |
| index_type | `index.btree_order_limit` | ✅ supported | [sql-reference.md#query-features](sql-reference.md#query-features) |
| index_type | `index.fulltext` | ✅ supported | [indexes.md#full-text-indexes](indexes.md#full-text-indexes) |
| index_type | `index.trigram` | ✅ supported | [indexes.md#trigram-indexes](indexes.md#trigram-indexes) |
| statement | `generated.stored_and_virtual` | ✅ supported | [sql-reference.md#generated-columns](sql-reference.md#generated-columns) |
| statement | `statement.group_by_ordinal` | ✅ supported | [sql-reference.md#aggregate-functions](sql-reference.md#aggregate-functions) |
| statement | `statement.insert_returning` | ✅ supported | [sql-reference.md](sql-reference.md) |
| statement | `statement.delete_returning` | ✅ supported | [sql-reference.md](sql-reference.md) |
| statement | `predicate.in_subquery` | ✅ supported | [sql-reference.md](sql-reference.md) |
| statement | `predicate.explain_index_range` | ✅ supported | [sql-reference.md#query-features](sql-reference.md#query-features) |
