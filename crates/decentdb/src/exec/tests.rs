use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::catalog::ColumnType;
use crate::record::compression::CompressionMode;
use crate::search::TrigramQueryResult;
use crate::sql::ast::{Expr, FromItem};
use crate::sql::parser::parse_sql_statement;
use crate::storage::checksum::crc32c_parts;
use crate::storage::page::{InMemoryPageStore, PageStore};
use crate::{Db, DbConfig, QueryResult, Value};
use tempfile::TempDir;

use super::{
    ColumnBinding, DEFERRED_VIEW_LIMIT_MIN_PERSISTED_ROWS, Dataset, DbTxnPageStore, EngineRuntime,
    OverflowPointer, PersistedTableState, QueryRow, RuntimeBtreeKeys, RuntimeIndex,
    SimpleOrderByPlan, StoredRow, TABLE_PAYLOAD_MAGIC, TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG, TableData,
    TablePageManifest, TablePageManifestChunk, TableRowSource, append_paged_table_chunks,
    apply_paged_row_changes_to_manifest, apply_paged_row_deletions_to_manifest,
    apply_simple_projection_postprocessing_with_order, decode_manifest_payload,
    decode_paged_table_manifest_payload, decode_runtime_payload,
    drop_index_include_columns_section, encode_legacy_table_payload_from_manifest,
    encode_manifest_payload, encode_paged_table_chunks, encode_paged_table_chunks_from_rows,
    encode_runtime_payload, encode_table_payload, like_match, persist_paged_table,
    read_deferred_row_by_id_from_table_payload, read_table_page_manifest_from_state,
    rewrite_paged_table_from_manifest, rewrite_paged_table_from_resident, simple_trigram_lookup,
    try_append_only_paged_table_from_manifest, visit_persisted_table_int64_column,
    visit_table_payload_int64_column_from_bytes, visit_table_payload_int64_column_from_pointer,
};

const PAGE_SIZE: u32 = 4096;

fn redefer_runtime_table_with_verified_payload_for_test(
    runtime: &mut EngineRuntime,
    table_name: &str,
    manifest_page_id: u32,
    first_chunk_page_id: u32,
) {
    let rows = runtime
        .tables
        .get(table_name)
        .expect("resident test table")
        .resident_data()
        .rows
        .as_ref()
        .clone();
    let mut manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build test manifest");
    for (chunk_index, chunk) in Arc::make_mut(&mut manifest.chunks).iter_mut().enumerate() {
        chunk.pointer = OverflowPointer {
            head_page_id: first_chunk_page_id
                + u32::try_from(chunk_index).expect("test chunk index"),
            logical_len: u32::try_from(chunk.payload.len()).expect("test chunk length"),
            flags: 0,
        };
    }
    let state = PersistedTableState {
        pointer: OverflowPointer {
            head_page_id: manifest_page_id,
            logical_len: 1,
            flags: 0,
        }
        .with_table_paged_manifest(true),
        checksum: manifest_page_id,
        row_count: rows.len(),
        ..PersistedTableState::default()
    };
    runtime
        .cache_deferred_paged_row_locators(table_name, state, manifest.chunks.as_ref())
        .expect("cache verified paged rows");
    runtime
        .persisted_tables_mut()
        .insert(table_name.to_string(), state);
    runtime.dirty_tables_mut().remove(table_name);
    Arc::make_mut(&mut runtime.tables).remove(table_name);
    runtime.deferred_tables_mut().insert(table_name.to_string());
}

fn runtime_with_redeferable_test_tables() -> EngineRuntime {
    let mut runtime = EngineRuntime::empty(1);
    for (table_name, body_len) in [("paged_a", 257), ("paged_b", 769), ("plain", 129)] {
        execute_sql(
            &mut runtime,
            &format!("CREATE TABLE {table_name} (id INT64 PRIMARY KEY, body TEXT)"),
        );
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO {table_name} (id, body) VALUES (1, '{}')",
                "x".repeat(body_len)
            ),
        );
        runtime.dirty_tables_mut().insert(table_name.to_string());
        runtime
            .paged_mutations
            .insert(table_name.to_string(), Default::default());
    }
    for table_name in ["paged_a", "paged_b"] {
        runtime.persisted_tables_mut().insert(
            table_name.to_string(),
            PersistedTableState {
                pointer: OverflowPointer {
                    head_page_id: 1,
                    logical_len: 1,
                    flags: 0,
                }
                .with_table_paged_manifest(true),
                ..PersistedTableState::default()
            },
        );
    }
    runtime
        .persisted_tables_mut()
        .insert("plain".to_string(), PersistedTableState::default());
    runtime
}

#[test]
fn redefer_persisted_tables_returns_exact_removed_heap_bytes_and_updates_state() {
    let mut runtime = runtime_with_redeferable_test_tables();
    let expected_freed_bytes = ["paged_a", "paged_b"]
        .iter()
        .map(|name| {
            runtime
                .tables
                .get(*name)
                .expect("resident test table")
                .approximate_heap_bytes()
        })
        .sum::<usize>();

    let freed_bytes =
        runtime.redefer_persisted_tables(&["paged_a", "missing", "plain", "paged_b", "paged_a"]);

    assert_eq!(freed_bytes, expected_freed_bytes);
    for table_name in ["paged_a", "paged_b"] {
        assert!(!runtime.tables.contains_key(table_name));
        assert!(runtime.deferred_tables.contains(table_name));
        assert!(!runtime.dirty_tables.contains(table_name));
        assert!(!runtime.paged_mutations.contains_key(table_name));
    }
    assert!(runtime.tables.contains_key("plain"));
    assert!(!runtime.deferred_tables.contains("plain"));
    assert!(runtime.dirty_tables.contains("plain"));
    assert!(runtime.paged_mutations.contains_key("plain"));
}

#[test]
fn redefer_all_persisted_paged_tables_counts_only_resident_sources() {
    let mut runtime = runtime_with_redeferable_test_tables();
    execute_sql(
        &mut runtime,
        "CREATE TABLE already_deferred (id INT64 PRIMARY KEY, body TEXT)",
    );
    runtime.persisted_tables_mut().insert(
        "already_deferred".to_string(),
        PersistedTableState {
            pointer: OverflowPointer {
                head_page_id: 2,
                logical_len: 1,
                flags: 0,
            }
            .with_table_paged_manifest(true),
            ..PersistedTableState::default()
        },
    );
    runtime.tables_mut().remove("already_deferred");
    runtime
        .deferred_tables_mut()
        .insert("already_deferred".to_string());
    let expected_freed_bytes = ["paged_a", "paged_b"]
        .iter()
        .map(|name| {
            runtime
                .tables
                .get(*name)
                .expect("resident test table")
                .approximate_heap_bytes()
        })
        .sum::<usize>();

    let freed_bytes = runtime.redefer_all_persisted_paged_tables();

    assert_eq!(freed_bytes, expected_freed_bytes);
    assert!(!runtime.tables.contains_key("paged_a"));
    assert!(!runtime.tables.contains_key("paged_b"));
    assert!(runtime.tables.contains_key("plain"));
    assert!(runtime.deferred_tables.contains("already_deferred"));
}

#[test]
fn like_match_fast_patterns_match_recursive_semantics() {
    assert!(like_match("Motley Crue", "%Motley%", false, None));
    assert!(like_match("Motley Crue", "Motley%", false, None));
    assert!(like_match("The Motley", "%Motley", false, None));
    assert!(like_match("Motley", "Motley", false, None));
    assert!(!like_match("motley", "%Motley%", false, None));
    assert!(like_match("motley", "%Motley%", true, None));
    assert!(like_match("M_tley", "M$_tley", false, Some('$')));
    assert!(like_match("", "", false, None));
    assert!(!like_match("x", "", false, None));
}

#[test]
fn simple_expression_projection_fast_path_handles_wildcard_like_order_limit() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (1, 'Motley B')");
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (2, 'Other')");
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (3, 'Motley A')");

    let statement = parse_sql_statement(
        "SELECT * FROM artists WHERE name LIKE '%Motley%' ORDER BY name LIMIT 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_simple_expression_projection_query(query, &[])
        .expect("execute")
        .expect("wildcard LIKE query should use streaming expression projection path");

    assert_eq!(result.columns(), &["id".to_string(), "name".to_string()]);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(3), Value::Text("Motley A".to_string())]
    );
}

#[test]
fn simple_projection_postprocessing_with_order_uses_bounded_top_n() {
    let rows = vec![
        QueryRow::new(vec![Value::Int64(1)]),
        QueryRow::new(vec![Value::Int64(4)]),
        QueryRow::new(vec![Value::Int64(2)]),
        QueryRow::new(vec![Value::Int64(5)]),
        QueryRow::new(vec![Value::Int64(3)]),
    ];

    let result = apply_simple_projection_postprocessing_with_order(
        None,
        rows,
        vec!["n".to_string()],
        Some(&[SimpleOrderByPlan {
            projection_index: 0,
            descending: true,
            nulls_first: None,
            collation: None,
        }]),
        Some(2),
        1,
    )
    .expect("postprocessing");

    assert_eq!(result.columns(), &["n".to_string()]);
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(4), Value::Int64(3)]
    );
}

#[test]
fn simple_filtered_projection_fast_path_handles_literal_contains_like() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO movies VALUES (1, 'Shadow One')");
    execute_sql(&mut runtime, "INSERT INTO movies VALUES (2, 'Other')");
    execute_sql(&mut runtime, "INSERT INTO movies VALUES (3, 'Long Shadow')");

    let statement = parse_sql_statement("SELECT id, title FROM movies WHERE title LIKE '%Shadow%'")
        .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_simple_filtered_projection_query(query, &[])
        .expect("execute")
        .expect("literal contains LIKE should use filtered projection fast path");

    assert_eq!(result.columns(), &["id".to_string(), "title".to_string()]);
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(1), Value::Int64(3)]
    );
}

#[test]
fn crm_revenue_raw_fast_path_matches_generic_executor() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE companies (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, company_id INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE invoices (id INT64 PRIMARY KEY, company_id INT64, user_id INT64, total FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_invoices_company_revenue ON invoices(company_id) INCLUDE (total)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO companies VALUES (1, 'Acme'), (2, 'Globex'), (3, 'EmptyCo')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO users VALUES (10, 1), (11, 1), (20, 2)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO invoices VALUES (100, 1, 10, 100.0), (101, 1, 11, 25.0), (200, 2, 20, 80.0)",
    );

    let statement = parse_sql_statement(
        "SELECT c.name, COUNT(DISTINCT u.id) AS user_count, \
         COALESCE(SUM(i.total), 0) AS revenue \
         FROM companies c \
         LEFT JOIN users u ON u.company_id = c.id \
         LEFT JOIN invoices i ON i.user_id = u.id \
         GROUP BY c.id, c.name \
         ORDER BY revenue DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let generic = super::dataset_to_result(
        runtime
            .evaluate_query(query, &[], &BTreeMap::new())
            .expect("generic executor"),
    );
    let fast = runtime
        .try_execute_crm_revenue_raw_aggregate_query(query)
        .expect("fast path execution")
        .expect("benchmark CRM revenue query should use fast path");

    assert_eq!(fast.columns(), generic.columns());
    assert_eq!(
        fast.rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        generic
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>()
    );
}

#[test]
fn trigram_candidate_lookup_handles_like_wildcards() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO docs VALUES (1, 'Motley Crue')");
    execute_sql(&mut runtime, "INSERT INTO docs VALUES (2, 'Other Motley')");
    execute_sql(&mut runtime, "INSERT INTO docs VALUES (3, 'Unrelated')");
    execute_sql(
        &mut runtime,
        "CREATE INDEX docs_body_trgm ON docs USING gin (body)",
    );

    let statement =
        parse_sql_statement("SELECT * FROM docs WHERE body LIKE '%Motley%' ORDER BY body LIMIT 10")
            .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select");
    };
    let row_ids = runtime
        .trigram_candidate_row_ids_for_filter(
            "docs",
            &None,
            select.filter.as_ref().expect("filter"),
            &[],
            &BTreeMap::new(),
        )
        .expect("lookup")
        .expect("trigram index should produce candidates");
    assert_eq!(row_ids, vec![1, 2]);

    let result = runtime
        .try_execute_simple_expression_projection_query(query, &[])
        .expect("execute")
        .expect("wildcard LIKE query should use fast projection path");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(1), Value::Int64(2)]
    );
}

#[test]
fn simple_trigram_lookup_rejects_non_candidate_safe_filters() {
    fn lookup_has_additional_filter(sql: &str) -> Option<bool> {
        let statement = parse_sql_statement(sql).expect("parse");
        let crate::sql::ast::Statement::Query(query) = &statement else {
            panic!("expected query");
        };
        let crate::sql::ast::QueryBody::Select(select) = &query.body else {
            panic!("expected select");
        };
        simple_trigram_lookup(select.filter.as_ref().expect("filter"))
            .map(|lookup| lookup.has_additional_filter)
    }

    assert!(
        lookup_has_additional_filter("SELECT * FROM docs WHERE body NOT LIKE '%Motley%'").is_none()
    );
    assert!(
        lookup_has_additional_filter("SELECT * FROM docs WHERE body LIKE '%Motley%' OR id = 1")
            .is_none()
    );
    assert_eq!(
        lookup_has_additional_filter("SELECT * FROM docs WHERE body LIKE '%Motley%' AND id > 0"),
        Some(true)
    );
}

#[test]
fn runtime_clone_preserves_btree_and_trigram_indexes() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT, body TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "CREATE INDEX docs_body_trgm_idx ON docs USING gin (body)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email, body) VALUES (1, 'a@example.com', 'alphabet soup')",
    );

    let cloned = runtime.clone();

    let RuntimeIndex::Btree { keys, .. } = cloned
        .index("docs_email_idx")
        .expect("email index should be cloned")
    else {
        panic!("expected BTREE runtime index");
    };
    assert!(!keys.is_empty(), "btree entries should be preserved");

    let RuntimeIndex::Trigram { index } = cloned
        .index("docs_body_trgm_idx")
        .expect("trigram index should be cloned")
    else {
        panic!("expected trigram runtime index");
    };
    assert_eq!(
        index
            .query_candidates("alpha", false)
            .expect("query cloned index"),
        TrigramQueryResult::Candidates(vec![1])
    );
}

#[test]
fn non_nullable_int64_btree_indexes_use_typed_runtime_keys() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (7, 'a@example.com')",
    );

    let index_name = runtime
        .catalog
        .indexes
        .keys()
        .next()
        .cloned()
        .expect("primary-key index should exist");

    let RuntimeIndex::Btree { keys, .. } = runtime
        .index(&index_name)
        .expect("INT64 index should exist")
    else {
        panic!("expected BTREE runtime index");
    };

    let RuntimeBtreeKeys::UniqueInt64(entries, _) = keys else {
        panic!("expected typed INT64 runtime keys");
    };
    assert_eq!(entries.get(&7), Some(7));
    assert_eq!(
        keys.row_ids_for_value(&Value::Int64(7))
            .expect("INT64 lookup should succeed"),
        vec![7]
    );
    assert!(
        keys.row_ids_for_value(&Value::Text("7".into()))
            .expect("mismatched lookup should not fail")
            .is_empty()
    );
}

#[test]
fn simple_grouped_wrapped_having_uses_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, word TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO seeded (id, grp, word) VALUES (0, 0, 'beta')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO seeded (id, grp, word) VALUES (1, 0, 'alpha')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO seeded (id, grp, word) VALUES (2, 1, 'gamma')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO seeded (id, grp, word) VALUES (3, 1, 'delta')",
    );

    let statement = parse_sql_statement(
        "SELECT grp, UPPER(MIN(word)) AS upper_min FROM seeded \
             GROUP BY grp HAVING UPPER(MIN(word)) >= 'DELTA' \
             ORDER BY upper_min DESC",
    )
    .expect("parse grouped wrapped having");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped wrapped having")
        .expect("wrapped grouped query should stay on fast path");

    assert_eq!(
        result.columns(),
        &["grp".to_string(), "upper_min".to_string()]
    );
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("DELTA".to_string())]
    );
}

#[test]
fn simple_grouped_wrapped_count_having_uses_count_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64)",
    );
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (0, 0)");
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (1, 0)");
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (2, 1)");

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) + 1 AS cnt FROM seeded \
             GROUP BY grp HAVING COUNT(*) + 1 >= 3 \
             ORDER BY cnt DESC",
    )
    .expect("parse grouped wrapped count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute grouped wrapped count")
        .expect("wrapped grouped count should stay on fast path");

    assert_eq!(result.columns(), &["grp".to_string(), "cnt".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(3)]
    );
}

#[test]
fn simple_grouped_numeric_multi_order_by_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64)",
    );
    for (id, grp, n) in [(0, 0, 1), (1, 0, 4), (2, 1, 2), (3, 1, 3)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(n) AS total, AVG(n) AS avg FROM seeded \
             GROUP BY grp HAVING SUM(n) >= 3 \
             ORDER BY total DESC, grp ASC",
    )
    .expect("parse grouped numeric");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped numeric")
        .expect("grouped numeric query should stay on fast path");

    assert_eq!(
        result.columns(),
        &["grp".to_string(), "total".to_string(), "avg".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(5), Value::Float64(2.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(5), Value::Float64(2.5)]
    );
}

#[test]
fn simple_grouped_numeric_distinct_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64)",
    );
    for (id, grp, n) in [
        (0, 0, 1),
        (1, 0, 1),
        (2, 0, 2),
        (3, 1, 2),
        (4, 1, 3),
        (5, 1, 3),
    ] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(DISTINCT n) AS total, AVG(DISTINCT n + 1) AS shifted_avg \
             FROM seeded GROUP BY grp HAVING SUM(DISTINCT n) >= 3 \
             ORDER BY total DESC, grp ASC",
    )
    .expect("parse grouped numeric distinct");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped numeric distinct")
        .expect("grouped numeric distinct should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "grp".to_string(),
            "total".to_string(),
            "shifted_avg".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(5), Value::Float64(3.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(3), Value::Float64(2.5)]
    );
}

#[test]
fn distinct_numeric_aggregates_promote_from_all_input_types() {
    for sql in [
        "WITH v(n) AS (VALUES (CAST('1' AS NUMERIC)), (CAST(1 AS FLOAT64))) \
         SELECT SUM(DISTINCT n), AVG(DISTINCT n) FROM v",
        "WITH v(n) AS (VALUES (CAST(1 AS FLOAT64)), (CAST('1' AS NUMERIC))) \
         SELECT SUM(DISTINCT n), AVG(DISTINCT n) FROM v",
    ] {
        let mut runtime = EngineRuntime::empty(1);
        let result = execute_query(&mut runtime, sql, &[]);
        assert_eq!(
            result.rows()[0].values(),
            &[Value::Float64(1.0), Value::Float64(1.0)]
        );
    }
}

#[test]
fn rolling_decimal_window_average_preserves_precision_and_type() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, rating NUMERIC NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, rating) VALUES \
             (1, 9007199254.740993), (2, 9007199254.740995)",
    );

    let result = execute_query(
        &mut runtime,
        "SELECT id, rating, \
                 AVG(rating) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS rolling \
             FROM movies ORDER BY id",
        &[],
    );

    assert_eq!(
        result.rows()[0].values()[2],
        Value::Decimal {
            scaled: 9_007_199_254_740_993,
            scale: 6
        }
    );
    assert_eq!(
        result.rows()[1].values()[2],
        Value::Decimal {
            scaled: 9_007_199_254_740_994,
            scale: 6
        }
    );
}

#[test]
fn decimal_indexed_left_join_aggregates_match_unindexed_results() {
    fn run(indexed: bool) -> Vec<Vec<Value>> {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(&mut runtime, "CREATE TABLE p (id INT64 PRIMARY KEY)");
        execute_sql(
            &mut runtime,
            "CREATE TABLE c (id INT64 PRIMARY KEY, parent_id INT64, amount NUMERIC)",
        );
        if indexed {
            execute_sql(&mut runtime, "CREATE INDEX c_parent_idx ON c (parent_id)");
        }
        execute_sql(&mut runtime, "INSERT INTO p (id) VALUES (1), (2)");
        execute_sql(
            &mut runtime,
            "INSERT INTO c (id, parent_id, amount) VALUES \
                 (1, 1, 9007199254.740993), (2, 1, 9007199254.740995)",
        );

        let result = execute_query(
            &mut runtime,
            "SELECT p.id, SUM(c.amount) AS total, AVG(c.amount) AS average \
                 FROM p LEFT JOIN c ON c.parent_id = p.id \
                 GROUP BY p.id ORDER BY p.id",
            &[],
        );
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect()
    }

    let unindexed = run(false);
    let indexed = run(true);
    assert_eq!(indexed, unindexed);
    assert!(matches!(indexed[0][1], Value::Decimal { .. }));
    assert!(matches!(indexed[0][2], Value::Decimal { .. }));
}

#[test]
fn indexed_decimal_probes_coerce_text_values_and_casts() {
    for indexed in [false, true] {
        let mut runtime = EngineRuntime::empty(1);
        execute_sql(
            &mut runtime,
            "CREATE TABLE amounts (id INT64 PRIMARY KEY, amount NUMERIC NOT NULL)",
        );
        execute_sql(
            &mut runtime,
            "INSERT INTO amounts (id, amount) VALUES (1, 0.01), (2, 0.02)",
        );
        if indexed {
            execute_sql(
                &mut runtime,
                "CREATE INDEX amounts_amount_idx ON amounts (amount)",
            );
        }

        let casted = execute_query(
            &mut runtime,
            "SELECT id FROM amounts WHERE amount = CAST('0.01' AS TEXT)",
            &[],
        );
        assert_eq!(casted.rows()[0].values(), &[Value::Int64(1)]);

        let parameter = execute_query(
            &mut runtime,
            "SELECT id FROM amounts WHERE amount = $1",
            &[Value::Text("0.01".to_string())],
        );
        assert_eq!(parameter.rows()[0].values(), &[Value::Int64(1)]);
    }
}

#[test]
fn upsert_conflict_update_resolves_default_from_target_column() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE t (id INT64 PRIMARY KEY, n INT64 DEFAULT 42)",
    );
    execute_sql(&mut runtime, "INSERT INTO t (id, n) VALUES (1, 7)");
    execute_sql(
        &mut runtime,
        "INSERT INTO t (id, n) VALUES (1, 99) \
             ON CONFLICT (id) DO UPDATE SET n = DEFAULT",
    );

    let result = execute_query(&mut runtime, "SELECT n FROM t WHERE id = 1", &[]);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(42)]);
}

#[test]
fn update_target_alias_remains_visible_inside_from_source_subquery() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE balances (id INT64 PRIMARY KEY, n INT64)",
    );
    execute_sql(&mut runtime, "INSERT INTO balances (id, n) VALUES (1, 1)");
    execute_sql(
        &mut runtime,
        "UPDATE balances AS target SET n = \
             (SELECT target.n FROM (SELECT target.n + 1 AS n) AS target)",
    );

    let result = execute_query(&mut runtime, "SELECT n FROM balances WHERE id = 1", &[]);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
}

#[test]
fn simple_grouped_wrapped_count_multi_order_by_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64)",
    );
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (0, 1)");
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (1, 1)");
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (2, 0)");
    execute_sql(&mut runtime, "INSERT INTO seeded (id, grp) VALUES (3, 0)");

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) + 1 AS cnt FROM seeded \
             GROUP BY grp HAVING COUNT(*) + 1 >= 3 \
             ORDER BY cnt DESC, grp ASC",
    )
    .expect("parse grouped wrapped count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute grouped wrapped count")
        .expect("wrapped grouped count should stay on fast path");

    assert_eq!(result.columns(), &["grp".to_string(), "cnt".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(3)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(3)]
    );
}

#[test]
fn simple_grouped_count_uses_runtime_btree_index_cardinality() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (id INT64 PRIMARY KEY, status TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_status ON issues (status)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (1, 'open')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (2, 'closed')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (3, 'open')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (4, 'resolved')",
    );

    let statement =
        parse_sql_statement("SELECT status, COUNT(*) FROM issues GROUP BY status ORDER BY status")
            .expect("parse grouped count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute grouped count")
        .expect("grouped count should stay on fast path");

    assert_eq!(
        result.columns(),
        &["status".to_string(), "col2".to_string()]
    );
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![
            vec![Value::Text("closed".to_string()), Value::Int64(1)],
            vec![Value::Text("open".to_string()), Value::Int64(2)],
            vec![Value::Text("resolved".to_string()), Value::Int64(1)],
        ]
    );
}

#[test]
fn simple_grouped_count_uses_runtime_btree_index_cardinality_without_row_source() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (id INT64 PRIMARY KEY, status TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_status ON issues (status)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (1, 'open')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (2, 'closed')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (3, 'open')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (4, 'resolved')",
    );

    let statement =
        parse_sql_statement("SELECT status, COUNT(*) FROM issues GROUP BY status ORDER BY status")
            .expect("parse grouped count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let Some(plan) = runtime
        .analyze_simple_grouped_count_query(query, &[])
        .expect("analyze grouped count")
    else {
        panic!("expected grouped count plan");
    };

    let result = runtime
        .try_simple_grouped_count_result_from_runtime_index(None, &plan, &[])
        .expect("execute grouped count via runtime index")
        .expect("grouped count should stay on runtime-index path without row source");

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![
            vec![Value::Text("closed".to_string()), Value::Int64(1)],
            vec![Value::Text("open".to_string()), Value::Int64(2)],
            vec![Value::Text("resolved".to_string()), Value::Int64(1)],
        ]
    );
}

#[test]
fn simple_grouped_count_uses_runtime_btree_unique_index_cardinality() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (id INT64 PRIMARY KEY, status TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE UNIQUE INDEX idx_issues_status ON issues (status)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (1, 'open')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (2, 'closed')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, status) VALUES (3, 'resolved')",
    );

    let statement =
        parse_sql_statement("SELECT status, COUNT(*) FROM issues GROUP BY status ORDER BY status")
            .expect("parse grouped count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute grouped count")
        .expect("grouped count should stay on fast path");

    assert_eq!(
        result.columns(),
        &["status".to_string(), "col2".to_string()]
    );
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![
            vec![Value::Text("closed".to_string()), Value::Int64(1)],
            vec![Value::Text("open".to_string()), Value::Int64(1)],
            vec![Value::Text("resolved".to_string()), Value::Int64(1)],
        ]
    );
}

#[test]
fn left_join_status_aggregate_uses_index_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE projects (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (id INT64 PRIMARY KEY, project_id INT64, status TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_project ON issues (project_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO projects (id, name) VALUES (1, 'Alpha')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO projects (id, name) VALUES (2, 'Beta')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO projects (id, name) VALUES (3, 'Empty')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status) VALUES (10, 1, 'open')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status) VALUES (11, 1, 'in_progress')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status) VALUES (20, 2, 'resolved')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status) VALUES (21, 2, 'closed')",
    );

    let statement = parse_sql_statement(
        "SELECT p.id, p.name,
                SUM(CASE WHEN i.status = 'open' THEN 1 ELSE 0 END),
                SUM(CASE WHEN i.status = 'in_progress' THEN 1 ELSE 0 END),
                SUM(CASE WHEN i.status = 'resolved' THEN 1 ELSE 0 END),
                SUM(CASE WHEN i.status = 'closed' THEN 1 ELSE 0 END),
                COUNT(i.id)
         FROM projects p
         LEFT JOIN issues i ON i.project_id = p.id
         GROUP BY p.id, p.name
         ORDER BY COUNT(i.id) DESC, p.id",
    )
    .expect("parse project status report");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_left_join_status_aggregate_query(query, &[])
        .expect("execute project status report")
        .expect("project status report should stay on fast path");

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![
            vec![
                Value::Int64(1),
                Value::Text("Alpha".to_string()),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(2),
            ],
            vec![
                Value::Int64(2),
                Value::Text("Beta".to_string()),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(2),
            ],
            vec![
                Value::Int64(3),
                Value::Text("Empty".to_string()),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(0),
            ],
        ]
    );
}

#[test]
fn simple_grouped_wrapped_group_projection_uses_count_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, n INT64)",
    );
    for id in 0..6 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, n) VALUES ({id}, {id})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT n / 2 + 1 AS bucket, COUNT(*) AS c FROM seeded \
             GROUP BY n / 2 ORDER BY bucket DESC",
    )
    .expect("parse grouped wrapped group count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute grouped wrapped group count")
        .expect("wrapped grouped count should stay on fast path");

    assert_eq!(result.columns(), &["bucket".to_string(), "c".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(3), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(1), Value::Int64(2)]
    );
}

#[test]
fn simple_grouped_multiple_count_rows_use_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64)",
    );
    for (id, grp) in [(0, 0), (1, 0), (2, 1)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp) VALUES ({id}, {grp})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) AS c, COUNT(*) + 1 AS c_plus_one \
             FROM seeded GROUP BY grp ORDER BY grp ASC",
    )
    .expect("parse grouped repeated count");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped repeated count")
        .expect("grouped repeated count should stay on numeric fast path");

    assert_eq!(
        result.columns(),
        &["grp".to_string(), "c".to_string(), "c_plus_one".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2), Value::Int64(3)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(1), Value::Int64(2)]
    );
}

#[test]
fn simple_grouped_numeric_multi_column_aggregates_use_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64, m INT64)",
    );
    for (id, grp, n, m) in [(0, 0, 2, 10), (1, 0, 4, 20), (2, 1, 6, 30), (3, 1, 8, 50)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(n) AS total_n, AVG(m) AS avg_m \
             FROM seeded GROUP BY grp ORDER BY grp ASC",
    )
    .expect("parse grouped multi-column numeric aggregate");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped multi-column numeric aggregate")
        .expect("grouped multi-column numeric aggregate should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "grp".to_string(),
            "total_n".to_string(),
            "avg_m".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(6), Value::Float64(15.0)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(14), Value::Float64(40.0)]
    );
}

#[test]
fn simple_grouped_wrapped_group_projection_uses_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64)",
    );
    for (id, grp, n) in [(0, 0, 1), (1, 0, 4), (2, 1, 2), (3, 1, 3)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp + 1 AS next_grp, SUM(n) AS total FROM seeded \
             GROUP BY grp ORDER BY next_grp DESC",
    )
    .expect("parse grouped wrapped group numeric");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped wrapped group numeric")
        .expect("wrapped grouped numeric query should stay on fast path");

    assert_eq!(
        result.columns(),
        &["next_grp".to_string(), "total".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(5)]
    );
}

#[test]
fn simple_grouped_numeric_expression_aggregates_use_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64, m INT64)",
    );
    for (id, grp, n, m) in [(0, 0, 2, 10), (1, 0, 4, 20), (2, 1, 6, 30), (3, 1, 8, 50)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(n + m) AS total, AVG(m - n) AS avg_delta \
             FROM seeded GROUP BY grp HAVING SUM(n + m) >= 30 \
             ORDER BY total DESC, grp ASC",
    )
    .expect("parse grouped numeric expression aggregate");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped numeric expression aggregate")
        .expect("grouped numeric expression aggregate should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "grp".to_string(),
            "total".to_string(),
            "avg_delta".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(94), Value::Float64(33.0)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(36), Value::Float64(12.0)]
    );
}

#[test]
fn simple_grouped_count_expr_uses_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64)",
    );
    for (id, grp, n) in [(0, 0, "1"), (1, 0, "NULL"), (2, 1, "5"), (3, 1, "7")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(n) AS present, COUNT(n + 1) AS shifted \
             FROM seeded GROUP BY grp HAVING COUNT(n) >= 1 \
             ORDER BY present DESC, grp ASC",
    )
    .expect("parse grouped count expr");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped count expr")
        .expect("grouped count expr should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "grp".to_string(),
            "present".to_string(),
            "shifted".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(1), Value::Int64(1)]
    );
}

#[test]
fn simple_grouped_count_distinct_uses_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64)",
    );
    for (id, grp, n) in [
        (0, 0, "1"),
        (1, 0, "1"),
        (2, 0, "NULL"),
        (3, 1, "2"),
        (4, 1, "3"),
        (5, 1, "3"),
    ] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(DISTINCT n) AS uniq, COUNT(DISTINCT n + 1) AS shifted \
             FROM seeded GROUP BY grp HAVING COUNT(DISTINCT n) >= 1 \
             ORDER BY uniq DESC, grp ASC",
    )
    .expect("parse grouped count distinct");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped count distinct")
        .expect("grouped count distinct should stay on fast path");

    assert_eq!(
        result.columns(),
        &["grp".to_string(), "uniq".to_string(), "shifted".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(0), Value::Int64(1), Value::Int64(1)]
    );
}

#[test]
fn simple_grouped_total_variance_bool_use_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64, flag BOOLEAN)",
    );
    for (id, grp, n, flag) in [
        (0, 0, 1, true),
        (1, 0, 1, true),
        (2, 0, 3, false),
        (3, 1, 2, true),
        (4, 1, 4, true),
    ] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n, flag) VALUES ({id}, {grp}, {n}, {flag})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, TOTAL(DISTINCT n) AS total_n, VAR_SAMP(DISTINCT n) AS spread, \
             BOOL_AND(DISTINCT flag) AS all_true \
             FROM seeded GROUP BY grp HAVING TOTAL(DISTINCT n) >= 4 ORDER BY grp ASC",
    )
    .expect("parse grouped total variance bool");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped total variance bool")
        .expect("grouped total variance bool should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "grp".to_string(),
            "total_n".to_string(),
            "spread".to_string(),
            "all_true".to_string(),
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Float64(4.0),
            Value::Float64(2.0),
            Value::Bool(false),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Float64(6.0),
            Value::Float64(2.0),
            Value::Bool(true),
        ]
    );
}

#[test]
fn simple_grouped_having_only_aggregate_uses_numeric_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64)",
    );
    for (id, grp, n) in [(0, 0, 1), (1, 0, 4), (2, 1, 1)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n) VALUES ({id}, {grp}, {n})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) AS c FROM seeded \
             GROUP BY grp HAVING SUM(n) >= 3 ORDER BY grp ASC",
    )
    .expect("parse grouped having-only aggregate");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped having-only aggregate")
        .expect("grouped having-only aggregate should stay on fast path");

    assert_eq!(result.columns(), &["grp".to_string(), "c".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2)]
    );
}

#[test]
fn simple_grouped_count_with_expression_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64, m INT64)",
    );
    for (id, grp, n, m) in [(0, 0, 1, 1), (1, 0, 2, 4), (2, 1, 3, 1), (3, 1, 1, 0)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) AS c FROM seeded \
             WHERE n + m >= 5 GROUP BY grp ORDER BY grp ASC",
    )
    .expect("parse grouped count with expression filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute grouped count with expression filter")
        .expect("grouped count with expression filter should stay on fast path");

    assert_eq!(result.columns(), &["grp".to_string(), "c".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(1)]
    );
}

#[test]
fn simple_grouped_numeric_with_expression_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64, m INT64)",
    );
    for (id, grp, n, m) in [(0, 0, 1, 1), (1, 0, 2, 4), (2, 1, 3, 1), (3, 1, 1, 0)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(n) AS total FROM seeded \
             WHERE n + m >= 4 GROUP BY grp ORDER BY grp ASC",
    )
    .expect("parse grouped numeric with expression filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute grouped numeric with expression filter")
        .expect("grouped numeric with expression filter should stay on fast path");

    assert_eq!(result.columns(), &["grp".to_string(), "total".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(0), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(1), Value::Int64(3)]
    );
}

#[test]
fn simple_column_projection_with_expression_filter_uses_expression_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, n INT64, m INT64)",
    );
    for (id, n, m) in [(0, 1, 1), (1, 2, 4), (2, 3, 1), (3, 1, 0)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, n, m) VALUES ({id}, {n}, {m})"),
        );
    }

    let statement = parse_sql_statement("SELECT n FROM seeded WHERE n + m >= 5 ORDER BY n ASC")
        .expect("parse filtered column projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_expression_projection_query(query, &[])
        .expect("execute filtered column projection")
        .expect("filtered column projection should stay on expression fast path");

    assert_eq!(result.columns(), &["n".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
}

#[test]
fn distinct_column_projection_with_expression_filter_uses_expression_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE seeded (id INT64 PRIMARY KEY, grp INT64, n INT64, m INT64)",
    );
    for (id, grp, n, m) in [(0, 0, 1, 1), (1, 0, 2, 4), (2, 1, 3, 1), (3, 1, 2, 3)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO seeded (id, grp, n, m) VALUES ({id}, {grp}, {n}, {m})"),
        );
    }

    let statement = parse_sql_statement("SELECT DISTINCT grp FROM seeded WHERE n + m >= 5")
        .expect("parse distinct filtered column projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_expression_projection_query(query, &[])
        .expect("execute distinct filtered column projection")
        .expect("distinct filtered column projection should stay on expression fast path");

    assert_eq!(result.columns(), &["grp".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(0)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(1)]);
}

#[test]
fn simple_indexed_projection_order_by_limit_offset_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name_normalized TEXT, raw_id TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX artists_name_normalized_idx ON artists (name_normalized)",
    );
    execute_sql(
        &mut runtime,
        "CREATE UNIQUE INDEX artists_raw_id_idx ON artists (raw_id)",
    );
    for (id, normalized, raw_id) in [
        (10, "shared", "mbid-010"),
        (20, "shared", "mbid-020"),
        (30, "shared", "mbid-030"),
        (40, "other", "mbid-040"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO artists (id, name_normalized, raw_id) VALUES ({id}, '{normalized}', '{raw_id}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT id, raw_id FROM artists \
             WHERE name_normalized = 'shared' ORDER BY id DESC LIMIT 1 OFFSET 1",
    )
    .expect("parse ordered indexed projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_projection_query(query, &[])
        .expect("execute ordered indexed projection")
        .expect("ordered indexed projection should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "raw_id".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(20), Value::Text("mbid-020".to_string())]
    );

    let statement =
        parse_sql_statement("SELECT id FROM artists WHERE raw_id = $1 ORDER BY id ASC LIMIT 1")
            .expect("parse parameterized indexed projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_projection_query(query, &[Value::Text("mbid-030".to_string())])
        .expect("execute parameterized indexed projection")
        .expect("parameterized indexed projection should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(30)]);
}

#[test]
fn simple_indexed_projection_accepts_casted_uuid_parameter_lookup() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id UUID PRIMARY KEY, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES (UUID_PARSE('550e8400-e29b-41d4-a716-446655440000'), 'target')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES (UUID_PARSE('550e8400-e29b-41d4-a716-446655440001'), 'other')",
    );

    let statement = parse_sql_statement("SELECT title FROM movies WHERE id = CAST($1 AS UUID)")
        .expect("parse casted UUID lookup");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_projection_query(
            query,
            &[Value::Blob(vec![
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ])],
        )
        .expect("execute casted UUID indexed projection")
        .expect("casted UUID lookup should stay on indexed projection fast path");

    assert_eq!(result.columns(), &["title".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("target".to_string())]
    );
}

#[test]
fn simple_filtered_projection_accepts_casted_uuid_parameter_lookup() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id UUID PRIMARY KEY, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES (UUID_PARSE('550e8400-e29b-41d4-a716-446655440000'), 'target')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES (UUID_PARSE('550e8400-e29b-41d4-a716-446655440001'), 'other')",
    );

    let statement = parse_sql_statement("SELECT title FROM movies WHERE id = CAST($1 AS UUID)")
        .expect("parse casted UUID lookup");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_filtered_projection_query(
            query,
            &[Value::Blob(vec![
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ])],
        )
        .expect("execute casted UUID filtered projection")
        .expect("casted UUID lookup should stay on filtered projection fast path");

    assert_eq!(result.columns(), &["title".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("target".to_string())]
    );
}

#[test]
fn movie_tag_search_uses_index_driven_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE Movies (
            Id UUID PRIMARY KEY,
            Title TEXT NOT NULL,
            ReleaseYear INT64 NOT NULL,
            Synopsis TEXT,
            BudgetUsd FLOAT64,
            BoxOfficeUsd FLOAT64,
            MpaaRating TEXT,
            RuntimeMinutes INT64,
            AddedAt TEXT
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE Tags (Id UUID PRIMARY KEY, Name TEXT NOT NULL UNIQUE)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE MovieTags (
            MovieId UUID NOT NULL,
            TagId UUID NOT NULL,
            PRIMARY KEY (MovieId, TagId)
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_movietags_tag ON MovieTags(TagId)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Tags VALUES
            (UUID_PARSE('00000000-0000-0000-0000-0000000000aa'), 'featured'),
            (UUID_PARSE('00000000-0000-0000-0000-0000000000bb'), 'other')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Movies (Id, Title, ReleaseYear, Synopsis, BudgetUsd, BoxOfficeUsd, MpaaRating, RuntimeMinutes, AddedAt) VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000003'), 'newer', 2021, '', 1.0, 2.0, 'PG', 90, '2021-01-01'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'older-a', 2020, '', 1.0, 2.0, 'PG', 90, '2020-01-01'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000002'), 'older-b', 2020, '', 1.0, 2.0, 'PG', 90, '2020-01-02')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO MovieTags VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000003'), UUID_PARSE('00000000-0000-0000-0000-0000000000aa')),
            (UUID_PARSE('00000000-0000-0000-0000-000000000002'), UUID_PARSE('00000000-0000-0000-0000-0000000000aa')),
            (UUID_PARSE('00000000-0000-0000-0000-000000000001'), UUID_PARSE('00000000-0000-0000-0000-0000000000aa'))",
    );

    let statement = parse_sql_statement(
        "SELECT m.Id, m.Title, m.ReleaseYear
         FROM Movies m
         JOIN MovieTags mt ON mt.MovieId = m.Id
         JOIN Tags t ON t.Id = mt.TagId
         WHERE t.Name = $1
         ORDER BY m.ReleaseYear DESC, m.Id ASC
         LIMIT $2",
    )
    .expect("parse movie tag search");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_movie_tag_search_query(
            query,
            &[Value::Text("featured".to_string()), Value::Int64(3)],
        )
        .expect("execute movie tag search")
        .expect("movie tag search should use index-driven join path");

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[1].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::Text("newer".to_string()),
            Value::Text("older-a".to_string()),
            Value::Text("older-b".to_string())
        ]
    );
}

#[test]
fn movie_watchlist_query_uses_index_driven_left_join_aggregate_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE Movies (
            Id UUID PRIMARY KEY,
            Title TEXT NOT NULL
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE Reviews (
            Id UUID PRIMARY KEY,
            MovieId UUID NOT NULL,
            Score INT64 NOT NULL
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_reviews_movie ON Reviews(MovieId)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE Watchlist (
            Id UUID PRIMARY KEY,
            UserHandle TEXT NOT NULL,
            MovieId UUID NOT NULL,
            Priority INT64 NOT NULL
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_watchlist_user ON Watchlist(UserHandle)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Movies VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'alpha'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000002'), 'beta'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000003'), 'gamma')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Reviews VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000101'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 8),
            (UUID_PARSE('00000000-0000-0000-0000-000000000102'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 10),
            (UUID_PARSE('00000000-0000-0000-0000-000000000103'), UUID_PARSE('00000000-0000-0000-0000-000000000002'), 5)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Watchlist VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000201'), 'user-a', UUID_PARSE('00000000-0000-0000-0000-000000000001'), 2),
            (UUID_PARSE('00000000-0000-0000-0000-000000000202'), 'user-a', UUID_PARSE('00000000-0000-0000-0000-000000000002'), 5),
            (UUID_PARSE('00000000-0000-0000-0000-000000000203'), 'user-b', UUID_PARSE('00000000-0000-0000-0000-000000000003'), 5)",
    );

    let statement = parse_sql_statement(
        "SELECT m.Id, m.Title, w.Priority, AVG(r.Score) as Avg
         FROM Watchlist w
         JOIN Movies m ON m.Id = w.MovieId
         LEFT JOIN Reviews r ON r.MovieId = m.Id
         WHERE w.UserHandle = $1
         GROUP BY m.Id
         ORDER BY w.Priority DESC, Avg DESC
         LIMIT $2",
    )
    .expect("parse movie watchlist query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_movie_watchlist_query(
            query,
            &[Value::Text("user-a".to_string()), Value::Int64(20)],
        )
        .expect("execute movie watchlist query")
        .expect("watchlist query should use index-driven left join aggregate path");

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| (
                row.values()[1].clone(),
                row.values()[2].clone(),
                row.values()[3].clone()
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                Value::Text("beta".to_string()),
                Value::Int64(5),
                Value::Float64(5.0)
            ),
            (
                Value::Text("alpha".to_string()),
                Value::Int64(2),
                Value::Float64(9.0)
            )
        ]
    );
}

#[test]
fn movie_top_rated_by_year_uses_indexed_review_aggregate_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE Movies (
            Id UUID PRIMARY KEY,
            Title TEXT NOT NULL,
            ReleaseYear INT64 NOT NULL,
            Synopsis TEXT,
            BudgetUsd FLOAT64,
            BoxOfficeUsd FLOAT64,
            MpaaRating TEXT,
            RuntimeMinutes INT64,
            AddedAt TEXT
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE Reviews (
            Id UUID PRIMARY KEY,
            MovieId UUID NOT NULL,
            Score INT64 NOT NULL
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_reviews_movie ON Reviews(MovieId)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Movies (Id, Title, ReleaseYear, Synopsis, BudgetUsd, BoxOfficeUsd, MpaaRating, RuntimeMinutes, AddedAt) VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'alpha', 2020, '', 1.0, 2.0, 'PG', 90, '2020-01-01'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000002'), 'beta', 2020, '', 1.0, 2.0, 'PG', 90, '2020-01-02'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000003'), 'gamma', 2021, '', 1.0, 2.0, 'PG', 90, '2021-01-01')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Reviews VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000101'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 8),
            (UUID_PARSE('00000000-0000-0000-0000-000000000102'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 10),
            (UUID_PARSE('00000000-0000-0000-0000-000000000103'), UUID_PARSE('00000000-0000-0000-0000-000000000002'), 10),
            (UUID_PARSE('00000000-0000-0000-0000-000000000104'), UUID_PARSE('00000000-0000-0000-0000-000000000003'), 10),
            (UUID_PARSE('00000000-0000-0000-0000-000000000105'), UUID_PARSE('00000000-0000-0000-0000-000000000003'), 10)",
    );

    let statement = parse_sql_statement(
        "SELECT m.Id, m.Title, m.ReleaseYear, m.Synopsis, m.BudgetUsd,
                m.BoxOfficeUsd, m.MpaaRating, m.RuntimeMinutes, m.AddedAt,
                AVG(r.Score) as AvgScore, COUNT(r.Id) as ReviewCount
         FROM Movies m
         JOIN Reviews r ON r.MovieId = m.Id
         WHERE m.ReleaseYear = $1
         GROUP BY m.Id
         HAVING COUNT(r.Id) >= $2
         ORDER BY AvgScore DESC, m.Title
         LIMIT $3",
    )
    .expect("parse top-rated movie query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_movie_top_rated_by_year_query(
            query,
            &[Value::Int64(2020), Value::Int64(2), Value::Int64(25)],
        )
        .expect("execute top-rated movie query")
        .expect("top-rated movie query should use indexed review aggregate path");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values()[1],
        Value::Text("alpha".to_string())
    );
    assert_eq!(result.rows()[0].values()[9], Value::Float64(9.0));
    assert_eq!(result.rows()[0].values()[10], Value::Int64(2));
}

#[test]
fn movie_busiest_people_query_uses_role_count_top_n_before_people_fetch() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE People (
            Id UUID PRIMARY KEY,
            FullName TEXT NOT NULL,
            BirthDate TEXT,
            Biography TEXT
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE Roles (
            Id UUID PRIMARY KEY,
            MovieId UUID NOT NULL,
            PersonId UUID NOT NULL REFERENCES People(Id),
            CharacterName TEXT,
            BillingOrder INT64,
            IsLead INT64 NOT NULL
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_roles_person ON Roles(PersonId)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO People VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'Ada Actor', '1970-01-01', 'long biography a'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000002'), 'Bea Actor', '1980-01-01', 'long biography b'),
            (UUID_PARSE('00000000-0000-0000-0000-000000000003'), 'Cal Actor', '1990-01-01', 'long biography c')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO Roles VALUES
            (UUID_PARSE('00000000-0000-0000-0000-000000000101'), UUID_PARSE('00000000-0000-0000-0000-000000000201'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'a1', 1, 1),
            (UUID_PARSE('00000000-0000-0000-0000-000000000102'), UUID_PARSE('00000000-0000-0000-0000-000000000202'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'a2', 2, 0),
            (UUID_PARSE('00000000-0000-0000-0000-000000000103'), UUID_PARSE('00000000-0000-0000-0000-000000000203'), UUID_PARSE('00000000-0000-0000-0000-000000000001'), 'a3', 3, 0),
            (UUID_PARSE('00000000-0000-0000-0000-000000000104'), UUID_PARSE('00000000-0000-0000-0000-000000000204'), UUID_PARSE('00000000-0000-0000-0000-000000000002'), 'b1', 1, 1),
            (UUID_PARSE('00000000-0000-0000-0000-000000000105'), UUID_PARSE('00000000-0000-0000-0000-000000000205'), UUID_PARSE('00000000-0000-0000-0000-000000000003'), 'c1', 1, 1),
            (UUID_PARSE('00000000-0000-0000-0000-000000000106'), UUID_PARSE('00000000-0000-0000-0000-000000000206'), UUID_PARSE('00000000-0000-0000-0000-000000000003'), 'c2', 2, 0)",
    );

    let statement = parse_sql_statement(
        "SELECT p.Id, p.FullName, p.BirthDate, p.Biography, COUNT(r.Id) as RoleCount
         FROM People p
         JOIN Roles r ON r.PersonId = p.Id
         GROUP BY p.Id
         ORDER BY RoleCount DESC
         LIMIT $1",
    )
    .expect("parse busiest people query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_movie_busiest_people_query(query, &[Value::Int64(2)])
        .expect("execute busiest people query")
        .expect("busiest people query should use role-count top-n path");

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| (row.values()[1].clone(), row.values()[4].clone()))
            .collect::<Vec<_>>(),
        vec![
            (Value::Text("Ada Actor".to_string()), Value::Int64(3)),
            (Value::Text("Cal Actor".to_string()), Value::Int64(2))
        ]
    );
}

#[test]
fn simple_indexed_projection_order_by_id_uses_row_id_order_with_limit_offset() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (id INT64 PRIMARY KEY, project_id INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_project ON issues (project_id)",
    );
    for (id, project_id) in [(30, 3), (10, 3), (20, 3), (40, 2)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO issues (id, project_id) VALUES ({id}, {project_id})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT id, project_id FROM issues \
         WHERE project_id = 3 ORDER BY id ASC LIMIT 2 OFFSET 1",
    )
    .expect("parse pagination indexed projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_projection_query(query, &[])
        .expect("execute pagination indexed projection")
        .expect("pagination indexed projection should stay on fast path");

    assert_eq!(
        result.columns(),
        &["id".to_string(), "project_id".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(20), Value::Int64(3)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(30), Value::Int64(3)]
    );
}

#[test]
fn simple_indexed_projection_uses_compound_prefix_equality_lookup() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (
            id INT64 PRIMARY KEY,
            project_id INT64,
            status TEXT,
            title TEXT,
            created_at INT64
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_project_status ON issues (project_id, status)",
    );
    for (id, project_id, status, created_at) in [
        (1, 10, "open", 100),
        (2, 10, "closed", 200),
        (3, 10, "open", 300),
        (4, 20, "open", 400),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO issues (id, project_id, status, title, created_at) \
                 VALUES ({id}, {project_id}, '{status}', 'issue-{id}', {created_at})"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT id, title, created_at FROM issues \
         WHERE project_id = $1 AND status = $2 \
         ORDER BY created_at DESC",
    )
    .expect("parse compound indexed projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let result = runtime
        .try_execute_simple_indexed_projection_query(
            query,
            &[Value::Int64(10), Value::Text("open".to_string())],
        )
        .expect("execute compound indexed projection")
        .expect("compound indexed projection should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "id".to_string(),
            "title".to_string(),
            "created_at".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(3),
            Value::Text("issue-3".to_string()),
            Value::Int64(300)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("issue-1".to_string()),
            Value::Int64(100)
        ]
    );

    let statement = parse_sql_statement(
        "SELECT id, created_at FROM issues \
         WHERE status = $2 AND project_id = $1 \
         ORDER BY created_at DESC",
    )
    .expect("parse reordered compound indexed projection");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let reordered = runtime
        .try_execute_simple_indexed_projection_query(
            query,
            &[Value::Int64(10), Value::Text("open".to_string())],
        )
        .expect("execute reordered compound indexed projection")
        .expect("reordered compound indexed projection should stay on fast path");
    assert_eq!(
        reordered
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(3), Value::Int64(1)]
    );
}

#[test]
fn simple_projection_no_order_by_offset_limit_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, title TEXT)",
    );
    for id in 1..=5 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO songs (id, title) VALUES ({id}, 't{id}')"),
        );
    }

    let statement =
        parse_sql_statement("SELECT id FROM songs LIMIT 3 OFFSET 2").expect("parse query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_simple_table_projection_query(query, &[])
        .expect("execute")
        .expect("simple table projection should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(4)]);
    assert_eq!(result.rows()[2].values(), &[Value::Int64(5)]);
}

#[test]
fn simple_filtered_projection_no_order_by_offset_limit_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, age INT64)",
    );
    for (id, age) in [(1, 21), (2, 22), (3, 23), (4, 24), (5, 25)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO users (id, age) VALUES ({id}, {age})"),
        );
    }

    let statement =
        parse_sql_statement("SELECT id FROM users WHERE age >= 22 AND age <= 25 LIMIT 2 OFFSET 1")
            .expect("parse filtered query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_filtered_projection_query(query, &[])
        .expect("execute")
        .expect("filtered projection should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
    assert_eq!(result.rows()[1].values(), &[Value::Int64(4)]);
}

#[test]
fn simple_filtered_projection_range_index_with_residual_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT, rating FLOAT64, runtime_minutes INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_movies_rating ON movies(rating)",
    );
    for (id, title, rating, runtime_minutes) in [
        (1, "short_good", 8.0, 100),
        (2, "long_good", 7.6, 130),
        (3, "too_high", 9.5, 150),
        (4, "also_good", 8.5, 140),
        (5, "edge_good", 7.8, 121),
        (6, "too_low", 6.0, 150),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO movies (id, title, rating, runtime_minutes) VALUES ({id}, '{title}', {rating}, {runtime_minutes})"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT id, title, rating FROM movies WHERE rating >= 7.5 AND rating <= 9.0 AND runtime_minutes > 120",
    )
    .expect("parse filtered range query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_filtered_projection_query(query, &[])
        .expect("execute")
        .expect("filtered range projection should stay on fast path");

    assert_eq!(
        result.columns(),
        &["id".to_string(), "title".to_string(), "rating".to_string()]
    );
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(2),
            Value::Text("long_good".to_string()),
            Value::Float64(7.6),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(4),
            Value::Text("also_good".to_string()),
            Value::Float64(8.5),
        ]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[
            Value::Int64(5),
            Value::Text("edge_good".to_string()),
            Value::Float64(7.8),
        ]
    );
}

#[test]
fn encoded_key_indexes_preserve_short_and_long_queries_across_checkpoint_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("encoded-key-inline-spill-reopen.ddb");
    let config = DbConfig {
        background_checkpoint_worker: false,
        wal_checkpoint_threshold_pages: 0,
        wal_checkpoint_threshold_bytes: 0,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).expect("create db");
    db.execute(
        "CREATE TABLE encoded_keys (\
             id INT64 PRIMARY KEY, unique_key TEXT NOT NULL, group_key TEXT NOT NULL\
         )",
    )
    .expect("create table");
    db.execute("CREATE UNIQUE INDEX encoded_keys_unique_idx ON encoded_keys(unique_key)")
        .expect("create unique index");
    db.execute("CREATE INDEX encoded_keys_group_idx ON encoded_keys(group_key)")
        .expect("create nonunique index");
    for (id, unique_key, group_key) in [
        (1, "a", "g"),
        (
            2,
            "a unique key that is definitely heap backed",
            "a nonunique key that is definitely heap backed",
        ),
        (3, "middle", "g"),
        (
            4,
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            "a nonunique key that is definitely heap backed",
        ),
    ] {
        db.execute_with_params(
            "INSERT INTO encoded_keys (id, unique_key, group_key) VALUES ($1, $2, $3)",
            &[
                Value::Int64(id),
                Value::Text(unique_key.into()),
                Value::Text(group_key.into()),
            ],
        )
        .expect("insert key row");
    }

    let assert_ids = |db: &Db, sql: &str, params: &[Value], expected: &[i64]| {
        let result = db
            .execute_with_params(sql, params)
            .expect("execute indexed query");
        let ids = result
            .rows()
            .iter()
            .map(|row| match row.values() {
                [Value::Int64(id)] => *id,
                values => panic!("expected one INT64 id, got {values:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, expected, "query: {sql}");
    };
    let assert_all_index_queries = |db: &Db| {
        assert_ids(
            db,
            "SELECT id FROM encoded_keys WHERE unique_key = $1 ORDER BY id",
            &[Value::Text("a".into())],
            &[1],
        );
        assert_ids(
            db,
            "SELECT id FROM encoded_keys WHERE unique_key = $1 ORDER BY id",
            &[Value::Text(
                "a unique key that is definitely heap backed".into(),
            )],
            &[2],
        );
        assert_ids(
            db,
            "SELECT id FROM encoded_keys WHERE group_key = $1 ORDER BY id",
            &[Value::Text("g".into())],
            &[1, 3],
        );
        assert_ids(
            db,
            "SELECT id FROM encoded_keys WHERE group_key = $1 ORDER BY id",
            &[Value::Text(
                "a nonunique key that is definitely heap backed".into(),
            )],
            &[2, 4],
        );
        assert_ids(
            db,
            "SELECT id FROM encoded_keys \
             WHERE unique_key >= $1 AND unique_key <= $2 ORDER BY id",
            &[
                Value::Text("a".into()),
                Value::Text("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz".into()),
            ],
            &[1, 2, 3, 4],
        );
        assert_ids(
            db,
            "SELECT id FROM encoded_keys \
             WHERE group_key >= $1 AND group_key <= $2 ORDER BY id",
            &[
                Value::Text("a".into()),
                Value::Text("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz".into()),
            ],
            &[1, 2, 3, 4],
        );
    };

    assert_all_index_queries(&db);
    db.checkpoint().expect("checkpoint");
    drop(db);

    let reopened = Db::open_or_create(&path, config).expect("reopen db");
    assert_all_index_queries(&reopened);
}

#[test]
fn simple_filtered_projection_order_by_limit_offset_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, released INT64, rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_movies_rating ON movies(rating)",
    );
    for (id, released, rating) in [
        (1, 2010, 9.5),
        (2, 2011, 8.1),
        (3, 2009, 10.0),
        (4, 2015, 9.0),
        (5, 2020, 7.0),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO movies (id, released, rating) VALUES ({id}, {released}, {rating})"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT id, rating FROM movies WHERE released >= 2010 ORDER BY rating DESC LIMIT 2 OFFSET 1",
    )
    .expect("parse filtered ordered query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_filtered_projection_query(query, &[])
        .expect("execute")
        .expect("filtered ordered projection should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "rating".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(4), Value::Float64(9.0)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Float64(8.1)]
    );
}

#[test]
fn simple_indexed_join_multi_order_by_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    for (id, note) in [(1000, "note-z"), (1001, "note-z"), (1002, "note-a")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, 8, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.id AS archive_id, archive.note \
             FROM docs JOIN archive ON docs.id = archive.doc_id \
             WHERE docs.id = 8 \
             ORDER BY archive.note DESC, archive_id ASC",
    )
    .expect("parse indexed join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join")
        .expect("indexed join query should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "id".to_string(),
            "archive_id".to_string(),
            "note".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Int64(1000),
            Value::Text("note-z".to_string())
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(8),
            Value::Int64(1001),
            Value::Text("note-z".to_string())
        ]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[
            Value::Int64(8),
            Value::Int64(1002),
            Value::Text("note-a".to_string())
        ]
    );
}

#[test]
fn simple_indexed_join_filters_source_rowid_alias_without_secondary_index() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE join_users (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE join_profiles (id INT64 PRIMARY KEY, bio TEXT)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO join_users (id, name) VALUES ({id}, 'u{id}')"),
        );
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO join_profiles (id, bio) VALUES ({id}, 'b{id}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT u.name, p.bio \
             FROM join_users AS u \
             JOIN join_profiles AS p ON u.id = p.id \
             WHERE u.id = $1",
    )
    .expect("parse indexed join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[Value::Int64(2)])
        .expect("execute indexed join")
        .expect("rowid-filtered join query should stay on fast path");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("u2".to_string()), Value::Text("b2".to_string())]
    );
}

#[test]
fn indexed_table_lookup_filters_rowid_alias_without_secondary_index() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE lookup_users (id INT64 PRIMARY KEY, name TEXT)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO lookup_users (id, name) VALUES ({id}, 'u{id}')"),
        );
    }

    let lookup = runtime
        .indexed_table_lookup(
            "lookup_users",
            &Some("u".to_string()),
            "id",
            &Expr::Parameter(1),
            &[Value::Int64(2)],
            &BTreeMap::new(),
        )
        .expect("lookup should execute")
        .expect("rowid alias lookup should be handled without a secondary index");
    assert_eq!(lookup.rows.len(), 1);
    assert_eq!(
        lookup.rows[0],
        vec![Value::Int64(2), Value::Text("u2".to_string())]
    );
    assert!(
        lookup
            .columns
            .iter()
            .all(|column| column.table.as_deref().is_some_and(|table| table == "u"))
    );

    let missing = runtime
        .indexed_table_lookup(
            "lookup_users",
            &None,
            "id",
            &Expr::Parameter(1),
            &[Value::Int64(99)],
            &BTreeMap::new(),
        )
        .expect("missing lookup should execute")
        .expect("rowid alias lookup should still claim the fast path");
    assert!(missing.rows.is_empty());

    let wrong_type = runtime
        .indexed_table_lookup(
            "lookup_users",
            &None,
            "id",
            &Expr::Parameter(1),
            &[Value::Text("2".to_string())],
            &BTreeMap::new(),
        )
        .expect("typed miss should execute")
        .expect("rowid alias lookup should return an empty fast-path result");
    assert!(wrong_type.rows.is_empty());
}

#[test]
fn indexed_right_join_with_right_table_probe_preserves_unmatched_right_rows() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1000, 8, 'match')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1001, 99, 'orphan')",
    );

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.id \
             FROM docs RIGHT JOIN archive ON docs.id = archive.doc_id",
    )
    .expect("parse indexed right join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };
    let FromItem::Join {
        left,
        right,
        kind,
        constraint,
    } = &select.from[0]
    else {
        panic!("expected join");
    };

    let left_dataset = runtime
        .evaluate_from_item(left.as_ref(), &[], &BTreeMap::new())
        .expect("evaluate left dataset");
    let result = runtime
        .try_indexed_equi_join_with_right_table(
            &left_dataset,
            right.as_ref(),
            *kind,
            constraint,
            &BTreeMap::new(),
        )
        .expect("execute indexed right join")
        .expect("indexed right join should stay on probe path");

    assert_eq!(result.columns.len(), 5);
    assert_eq!(result.columns[0].name, "id");
    assert_eq!(result.columns[1].name, "body");
    assert_eq!(result.columns[2].name, "id");
    assert_eq!(result.columns[3].name, "doc_id");
    assert_eq!(result.columns[4].name, "note");
    assert_eq!(result.rows.len(), 2);
    assert_eq!(
        result.rows[0].as_slice(),
        &[
            Value::Int64(8),
            Value::Text("doc-8".to_string()),
            Value::Int64(1000),
            Value::Int64(8),
            Value::Text("match".to_string()),
        ]
    );
    assert_eq!(
        result.rows[1].as_slice(),
        &[
            Value::Null,
            Value::Null,
            Value::Int64(1001),
            Value::Int64(99),
            Value::Text("orphan".to_string()),
        ]
    );
}

#[test]
fn indexed_full_join_with_right_table_probe_preserves_both_unmatched_sides() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (9, 'doc-9')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1000, 8, 'match')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1001, 99, 'orphan')",
    );

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.id \
             FROM docs FULL JOIN archive ON docs.id = archive.doc_id",
    )
    .expect("parse indexed full join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };
    let FromItem::Join {
        left,
        right,
        kind,
        constraint,
    } = &select.from[0]
    else {
        panic!("expected join");
    };

    let left_dataset = runtime
        .evaluate_from_item(left.as_ref(), &[], &BTreeMap::new())
        .expect("evaluate left dataset");
    let result = runtime
        .try_indexed_equi_join_with_right_table(
            &left_dataset,
            right.as_ref(),
            *kind,
            constraint,
            &BTreeMap::new(),
        )
        .expect("execute indexed full join")
        .expect("indexed full join should stay on probe path");

    assert_eq!(result.columns.len(), 5);
    assert_eq!(result.columns[0].name, "id");
    assert_eq!(result.columns[1].name, "body");
    assert_eq!(result.columns[2].name, "id");
    assert_eq!(result.columns[3].name, "doc_id");
    assert_eq!(result.columns[4].name, "note");
    assert_eq!(result.rows.len(), 3);
    assert_eq!(
        result.rows[0].as_slice(),
        &[
            Value::Int64(8),
            Value::Text("doc-8".to_string()),
            Value::Int64(1000),
            Value::Int64(8),
            Value::Text("match".to_string()),
        ]
    );
    assert_eq!(
        result.rows[1].as_slice(),
        &[
            Value::Int64(9),
            Value::Text("doc-9".to_string()),
            Value::Null,
            Value::Null,
            Value::Null
        ]
    );
    assert_eq!(
        result.rows[2].as_slice(),
        &[
            Value::Null,
            Value::Null,
            Value::Int64(1001),
            Value::Int64(99),
            Value::Text("orphan".to_string()),
        ]
    );
}

#[test]
fn hashed_full_join_with_right_table_probe_preserves_both_unmatched_sides() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (9, 'doc-9')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1000, 8, 'match')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1001, 99, 'orphan')",
    );

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.id \
             FROM docs FULL JOIN archive ON docs.id = archive.doc_id",
    )
    .expect("parse hashed full join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };
    let FromItem::Join {
        left,
        right,
        kind,
        constraint,
    } = &select.from[0]
    else {
        panic!("expected join");
    };

    let left_dataset = runtime
        .evaluate_from_item(left.as_ref(), &[], &BTreeMap::new())
        .expect("evaluate left dataset");
    let result = runtime
        .try_indexed_equi_join_with_right_table(
            &left_dataset,
            right.as_ref(),
            *kind,
            constraint,
            &BTreeMap::new(),
        )
        .expect("execute hashed full join")
        .expect("hashed full join should stay on probe path");

    assert_eq!(result.columns.len(), 5);
    assert_eq!(result.rows.len(), 3);
    assert_eq!(
        result.rows[0].as_slice(),
        &[
            Value::Int64(8),
            Value::Text("doc-8".to_string()),
            Value::Int64(1000),
            Value::Int64(8),
            Value::Text("match".to_string()),
        ]
    );
    assert_eq!(
        result.rows[1].as_slice(),
        &[
            Value::Int64(9),
            Value::Text("doc-9".to_string()),
            Value::Null,
            Value::Null,
            Value::Null
        ]
    );
    assert_eq!(
        result.rows[2].as_slice(),
        &[
            Value::Null,
            Value::Null,
            Value::Int64(1001),
            Value::Int64(99),
            Value::Text("orphan".to_string()),
        ]
    );
}

#[test]
fn simple_indexed_join_distinct_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    for (id, note) in [(1000, "note-z"), (1001, "note-z"), (1002, "note-a")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, 8, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT DISTINCT docs.id, archive.note \
             FROM docs JOIN archive ON docs.id = archive.doc_id \
             WHERE docs.id = 8 \
             ORDER BY note DESC",
    )
    .expect("parse indexed join distinct");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join distinct")
        .expect("indexed join distinct should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Text("note-z".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(8), Value::Text("note-a".to_string())]
    );
}

#[test]
fn simple_indexed_join_using_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, note TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX archive_id_idx ON archive (id)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, note) VALUES (8, 'note-z')",
    );

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs JOIN archive USING (id) \
             WHERE docs.id = 8 \
             ORDER BY archive.note DESC",
    )
    .expect("parse indexed join using");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join using")
        .expect("indexed join using should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Text("note-z".to_string())]
    );
}

#[test]
fn simple_indexed_join_using_wildcard_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, note TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX archive_id_idx ON archive (id)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, note) VALUES (8, 'note-z')",
    );

    let statement = parse_sql_statement(
        "SELECT * \
             FROM docs JOIN archive USING (id) \
             WHERE docs.id = 8 \
             ORDER BY note DESC",
    )
    .expect("parse indexed join using wildcard");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join using wildcard")
        .expect("indexed join using wildcard should stay on fast path");

    assert_eq!(
        result.columns(),
        &["id".to_string(), "body".to_string(), "note".to_string()]
    );
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(8),
            Value::Text("doc-8".to_string()),
            Value::Text("note-z".to_string()),
        ]
    );
}

#[test]
fn simple_indexed_join_multi_column_using_wildcard_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (pk INT64 PRIMARY KEY, org_id INT64, id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (pk INT64 PRIMARY KEY, org_id INT64, id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_org_id_id_idx ON archive (org_id, id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (pk, org_id, id, body) VALUES (1, 7, 8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (pk, org_id, id, note) VALUES (1, 7, 8, 'note-z')",
    );

    let statement = parse_sql_statement(
        "SELECT * \
             FROM docs JOIN archive USING (org_id, id) \
             ORDER BY note DESC",
    )
    .expect("parse indexed join multi-column using wildcard");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join multi-column using wildcard")
        .expect("indexed join multi-column using wildcard should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "org_id".to_string(),
            "id".to_string(),
            "pk".to_string(),
            "body".to_string(),
            "pk".to_string(),
            "note".to_string(),
        ]
    );
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(7),
            Value::Int64(8),
            Value::Int64(1),
            Value::Text("doc-8".to_string()),
            Value::Int64(1),
            Value::Text("note-z".to_string()),
        ]
    );
}

#[test]
fn simple_indexed_natural_join_wildcard_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (pk INT64 PRIMARY KEY, org_id INT64, id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (archive_pk INT64 PRIMARY KEY, org_id INT64, id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_org_id_id_idx ON archive (org_id, id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (pk, org_id, id, body) VALUES (1, 7, 8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (archive_pk, org_id, id, note) VALUES (1, 7, 8, 'note-z')",
    );

    let statement = parse_sql_statement(
        "SELECT docs.pk, org_id, id, archive.note \
             FROM docs NATURAL JOIN archive \
             ORDER BY archive.note DESC",
    )
    .expect("parse indexed natural join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed natural join")
        .expect("indexed natural join should stay on fast path");

    assert_eq!(
        result.columns(),
        &[
            "pk".to_string(),
            "org_id".to_string(),
            "id".to_string(),
            "note".to_string(),
        ]
    );
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Int64(7),
            Value::Int64(8),
            Value::Text("note-z".to_string()),
        ]
    );
}

#[test]
fn simple_indexed_join_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [
        (1000, 1, "note-a"),
        (1001, 2, "note-b"),
        (1002, 2, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs JOIN archive ON docs.id = archive.doc_id \
             ORDER BY docs.id ASC, archive.note ASC",
    )
    .expect("parse indexed join without filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join without filter")
        .expect("indexed join without filter should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(2), Value::Text("note-c".to_string())]
    );
}

#[test]
fn simple_hashed_join_without_index_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [
        (1000, 1, "note-a"),
        (1001, 2, "note-b"),
        (1002, 2, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs JOIN archive ON docs.id = archive.doc_id \
             ORDER BY docs.id ASC, archive.note ASC",
    )
    .expect("parse hashed join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute hashed join")
        .expect("hashed join should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Int64(2), Value::Text("note-c".to_string())]
    );
}

#[test]
fn simple_hashed_full_join_without_index_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (8, 'doc-8')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, body) VALUES (9, 'doc-9')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1000, 8, 'match')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO archive (id, doc_id, note) VALUES (1001, 99, 'orphan')",
    );

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.id \
             FROM docs FULL JOIN archive ON docs.id = archive.doc_id \
             ORDER BY COALESCE(docs.id, archive.doc_id) ASC",
    )
    .expect("parse hashed full join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute hashed full join")
        .expect("hashed full join should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "id".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(8), Value::Int64(1000)]
    );
    assert_eq!(result.rows()[1].values(), &[Value::Int64(9), Value::Null]);
    assert_eq!(
        result.rows()[2].values(),
        &[Value::Null, Value::Int64(1001)]
    );
}

#[test]
fn simple_indexed_join_with_expression_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [
        (1000, 1, "note-a"),
        (1001, 2, "note-b"),
        (1002, 2, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs JOIN archive ON docs.id = archive.doc_id \
             WHERE docs.id + archive.doc_id >= 4 \
             ORDER BY docs.id ASC, archive.note ASC",
    )
    .expect("parse indexed join with expression filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed join with expression filter")
        .expect("indexed join with expression filter should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-c".to_string())]
    );
}

#[test]
fn composite_indexed_join_without_filter_uses_indexed_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_archive_org_doc ON archive(org_id, doc_id)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (3, 20, "doc-c")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 9, "note-z"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id",
    )
    .expect("parse composite indexed join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };
    let [
        FromItem::Join {
            left,
            right,
            kind,
            constraint,
        },
    ] = select.from.as_slice()
    else {
        panic!("expected join from item");
    };

    let left_dataset = runtime
        .evaluate_from_item(left, &[], &BTreeMap::new())
        .expect("evaluate left input");
    let dataset = runtime
        .try_indexed_equi_join_with_right_table(
            &left_dataset,
            right,
            *kind,
            constraint,
            &BTreeMap::new(),
        )
        .expect("execute composite indexed equi-join")
        .expect("composite indexed join should stay on indexed join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite indexed join result");

    assert_eq!(
        result.columns,
        vec![
            ColumnBinding::visible(None, "id".to_string()).with_type(ColumnType::Int64),
            ColumnBinding::visible(None, "note".to_string()).with_type(ColumnType::Text),
        ]
    );
    assert_eq!(result.rows.len(), 2);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows[1],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
}

#[test]
fn composite_hashed_join_without_filter_uses_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (9, 20, "doc-z")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 9, "note-z"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id",
    )
    .expect("parse composite hashed join");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };
    let [
        FromItem::Join {
            left,
            right,
            kind,
            constraint,
        },
    ] = select.from.as_slice()
    else {
        panic!("expected join from item");
    };

    let left_dataset = runtime
        .evaluate_from_item(left, &[], &BTreeMap::new())
        .expect("evaluate left input");
    let dataset = runtime
        .try_indexed_equi_join_with_right_table(
            &left_dataset,
            right,
            *kind,
            constraint,
            &BTreeMap::new(),
        )
        .expect("execute composite hashed equi-join")
        .expect("composite hashed join should stay on join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite hashed join result");

    assert_eq!(result.rows.len(), 3);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows[1],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(
        result.rows[2],
        vec![Value::Int64(9), Value::Text("note-z".to_string())]
    );
}

#[test]
fn composite_indexed_join_with_filter_uses_indexed_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_archive_org_doc ON archive(org_id, doc_id)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (3, 20, "doc-c")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 3, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
             WHERE docs.id = 2",
    )
    .expect("parse composite indexed join query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };

    let dataset = runtime
        .try_indexed_join(select, &[], &BTreeMap::new())
        .expect("execute composite indexed join query")
        .expect("composite indexed join query should stay on indexed join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite indexed join query result");

    assert_eq!(
        result.columns,
        vec![
            ColumnBinding::visible(None, "id".to_string()).with_type(ColumnType::Int64),
            ColumnBinding::visible(None, "note".to_string()).with_type(ColumnType::Text),
        ]
    );
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
}

#[test]
fn composite_hashed_join_with_filter_uses_join_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, org_id INT64, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, org_id INT64, doc_id INT64, note TEXT)",
    );
    for (id, org_id, body) in [(1, 10, "doc-a"), (2, 10, "doc-b"), (3, 20, "doc-c")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, org_id, body) VALUES ({id}, {org_id}, '{body}')"),
        );
    }
    for (id, org_id, doc_id, note) in [
        (1000, 10, 1, "note-a"),
        (1001, 10, 2, "note-b"),
        (1002, 20, 3, "note-c"),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO archive (id, org_id, doc_id, note) VALUES ({id}, {org_id}, {doc_id}, '{note}')"
            ),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs \
             JOIN archive ON docs.org_id = archive.org_id AND docs.id = archive.doc_id \
             WHERE docs.id = 2",
    )
    .expect("parse composite hashed join query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select query");
    };

    let dataset = runtime
        .try_indexed_join(select, &[], &BTreeMap::new())
        .expect("execute composite hashed join query")
        .expect("composite hashed join query should stay on filtered join path");
    let result = runtime
        .project_dataset(&dataset, &select.projection, &[], &BTreeMap::new(), None)
        .expect("project composite hashed join query result");

    assert_eq!(
        result.columns,
        vec![
            ColumnBinding::visible(None, "id".to_string()).with_type(ColumnType::Int64),
            ColumnBinding::visible(None, "note".to_string()).with_type(ColumnType::Text),
        ]
    );
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0],
        vec![Value::Int64(2), Value::Text("note-b".to_string())]
    );
}

#[test]
fn aggregate_join_query_uses_grouped_evaluation() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64, title TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (1, 'one')");
    execute_sql(&mut runtime, "INSERT INTO artists VALUES (2, 'two')");
    execute_sql(&mut runtime, "INSERT INTO albums VALUES (10, 1, 'first')");
    execute_sql(&mut runtime, "INSERT INTO albums VALUES (20, 2, 'second')");
    execute_sql(&mut runtime, "INSERT INTO songs VALUES (100, 10, 'alpha')");
    execute_sql(&mut runtime, "INSERT INTO songs VALUES (101, 10, 'beta')");
    execute_sql(&mut runtime, "INSERT INTO songs VALUES (200, 20, 'gamma')");

    let statement = parse_sql_statement(
        "SELECT COUNT(*) \
             FROM songs AS s \
             INNER JOIN albums AS a ON s.album_id = a.id \
             WHERE a.artist_id = 1",
    )
    .expect("parse aggregate join query");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute aggregate join query");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
}

#[test]
fn base_table_join_filters_against_join_scope_before_projection() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE shares (id INT64 PRIMARY KEY, user_id INT64, share_unique_id TEXT)",
    );
    execute_sql(&mut runtime, "INSERT INTO users VALUES (1, 'user-one')");
    execute_sql(&mut runtime, "INSERT INTO users VALUES (2, 'user-two')");
    execute_sql(&mut runtime, "INSERT INTO shares VALUES (10, 1, 'target')");
    execute_sql(&mut runtime, "INSERT INTO shares VALUES (20, 2, 'other')");

    let statement = parse_sql_statement(
        "SELECT s.id, u.name \
             FROM shares AS s \
             INNER JOIN users AS u ON s.user_id = u.id \
             WHERE s.share_unique_id = 'target' \
             LIMIT 1",
    )
    .expect("parse filtered join query");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute filtered join query");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(10), Value::Text("user-one".to_string())]
    );
}

#[test]
fn simple_indexed_left_join_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    for id in 1..=3 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [(1000, 1, "note-a"), (1001, 2, "note-b")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note \
             FROM docs LEFT JOIN archive ON docs.id = archive.doc_id \
             ORDER BY docs.id ASC",
    )
    .expect("parse indexed left join without filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed left join without filter")
        .expect("indexed left join without filter should stay on fast path");

    assert_eq!(result.columns(), &["id".to_string(), "note".to_string()]);
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Text("note-a".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Text("note-b".to_string())]
    );
    assert_eq!(result.rows()[2].values(), &[Value::Int64(3), Value::Null]);
}

#[test]
fn simple_indexed_full_join_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE archive (id INT64 PRIMARY KEY, doc_id INT64, note TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX archive_doc_idx ON archive (doc_id)",
    );
    for id in 1..=2 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO docs (id, body) VALUES ({id}, 'doc-{id}')"),
        );
    }
    for (id, doc_id, note) in [(1000, 1, "note-a"), (1001, 99, "orphan")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO archive (id, doc_id, note) VALUES ({id}, {doc_id}, '{note}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT docs.id, archive.note, COALESCE(docs.id, archive.doc_id) AS sort_key \
             FROM docs FULL JOIN archive ON docs.id = archive.doc_id \
             ORDER BY sort_key ASC",
    )
    .expect("parse indexed full join without filter");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query statement");
    };

    let result = runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute indexed full join without filter")
        .expect("indexed full join without filter should stay on fast path");

    assert_eq!(
        result.columns(),
        &["id".to_string(), "note".to_string(), "sort_key".to_string()]
    );
    assert_eq!(result.rows().len(), 3);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("note-a".to_string()),
            Value::Int64(1)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Null, Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[2].values(),
        &[
            Value::Null,
            Value::Text("orphan".to_string()),
            Value::Int64(99)
        ]
    );
}

#[test]
fn legacy_runtime_payload_decode_still_round_trips() {
    let mut runtime = EngineRuntime::empty(7);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT, body TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email, body) VALUES (1, 'a@example.com', 'alphabet soup')",
    );

    let payload = encode_runtime_payload(&runtime).expect("encode legacy runtime payload");
    let decoded = decode_runtime_payload(&payload).expect("decode legacy runtime payload");

    assert_eq!(decoded.catalog.schema_cookie, runtime.catalog.schema_cookie);
    assert_eq!(decoded.tables["docs"], runtime.tables["docs"]);
    assert!(decoded.catalog.indexes.contains_key("docs_email_idx"));
}

#[test]
fn manifest_payload_decode_loads_per_table_rows() {
    let mut runtime = EngineRuntime::empty(9);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT, body TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email, body) VALUES (1, 'a@example.com', 'alphabet soup')",
    );

    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let table_payload =
        encode_table_payload(runtime.tables["docs"].resident_data()).expect("encode table payload");
    let pointer =
        crate::record::overflow::write_overflow(&mut store, &table_payload, CompressionMode::Auto)
            .expect("write table payload");
    let tail = crate::record::overflow::read_uncompressed_overflow_tail(&store, pointer)
        .expect("read table tail")
        .expect("table tail");
    let mut table_states = runtime.persisted_tables.as_ref().clone();
    table_states.insert(
        "docs".to_string(),
        PersistedTableState {
            pointer,
            checksum: crate::storage::checksum::crc32c_parts(&[table_payload.as_slice()]),
            row_count: runtime.tables["docs"].resident_data().rows.len(),
            tail,
            pk_index_root: None,
        },
    );

    let manifest =
        encode_manifest_payload(&runtime, &table_states).expect("encode manifest payload");
    let decoded = decode_manifest_payload(&store, &manifest).expect("decode manifest payload");

    assert_eq!(decoded.catalog.schema_cookie, runtime.catalog.schema_cookie);
    // Table data is deferred — "docs" should not be in tables yet.
    assert!(decoded.deferred_tables.contains("docs"));
    assert!(!decoded.tables.contains_key("docs"));
    // Schema and persisted state (pointer, checksum) are available immediately.
    assert!(decoded.catalog.tables.contains_key("docs"));
    assert_eq!(
        decoded.persisted_tables["docs"].pointer,
        table_states["docs"].pointer
    );
    assert_eq!(
        decoded.persisted_tables["docs"].checksum,
        table_states["docs"].checksum
    );
}

#[test]
fn multi_chunk_paged_payload_reconstructs_legacy_table_payload() {
    let body = "x".repeat(2048);
    let data = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![
                    Value::Int64(row_id),
                    Value::Text(body.clone()),
                    Value::Int64(row_id * 10),
                ],
            })
            .collect(),
    );

    let encoded_chunks =
        encode_paged_table_chunks(&data, PAGE_SIZE).expect("encode paged table chunks");
    assert!(
        encoded_chunks.len() > 1,
        "expected large table to be split across multiple paged chunks"
    );
    let chunk_payloads = encoded_chunks
        .into_iter()
        .map(|chunk| Arc::new(chunk.payload))
        .collect::<Vec<_>>();

    let chunk_manifest = TablePageManifest::from_chunks(
        chunk_payloads
            .into_iter()
            .map(|payload| TablePageManifestChunk {
                pointer: OverflowPointer {
                    head_page_id: 0,
                    logical_len: 0,
                    flags: 0,
                },
                checksum: 0,
                row_count: 0,
                payload,
                tombstoned_row_ids: Arc::new(BTreeSet::new()),
                overlay_pointer: None,
                overlay_checksum: None,
                overlay_payload: None,
            })
            .collect(),
    )
    .expect("build chunk manifest");

    let reconstructed = encode_legacy_table_payload_from_manifest(&chunk_manifest)
        .expect("reconstruct legacy payload");
    let single_payload = encode_table_payload(&data).expect("encode legacy payload");

    assert_eq!(reconstructed, single_payload);
}

#[test]
fn deferred_row_lookup_reads_compressed_table_payload() {
    let data = TableData::from_rows(
        (1_i64..=4_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text("x".repeat(2048))],
            })
            .collect(),
    );
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let pointer = crate::record::overflow::write_overflow(
        &mut store,
        &payload,
        CompressionMode::AutoMinBytes(1),
    )
    .expect("write compressed table payload");
    assert!(
        pointer.is_compressed(),
        "expected compressed overflow pointer"
    );
    let state = PersistedTableState {
        pointer,
        checksum: crc32c_parts(&[payload.as_slice()]),
        row_count: data.rows.len(),
        ..PersistedTableState::default()
    };

    let row = read_deferred_row_by_id_from_table_payload(&store, state, 3)
        .expect("read deferred row")
        .expect("row should exist");
    assert_eq!(row.row_id, 3);
    assert_eq!(row.values, data.rows[2].values);
    assert!(
        read_deferred_row_by_id_from_table_payload(&store, state, 99)
            .expect("read missing deferred row")
            .is_none()
    );
}

#[test]
fn streaming_int64_pointer_scan_matches_materialized_scan_across_pages() {
    let data = TableData::from_rows(vec![
        StoredRow {
            row_id: 1,
            values: vec![
                Value::Int64(1),
                Value::Text("a".repeat(257)),
                Value::Int64(-8193),
            ],
        },
        StoredRow {
            row_id: 2,
            values: vec![Value::Int64(2), Value::Text("b".repeat(193)), Value::Null],
        },
        StoredRow {
            row_id: 3,
            values: vec![
                Value::Int64(3),
                Value::Text("c".repeat(129)),
                Value::Int64(i64::MAX),
            ],
        },
    ]);
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(64);
    let pointer =
        crate::record::overflow::write_overflow(&mut store, &payload, CompressionMode::Never)
            .expect("write uncompressed payload");
    assert!(
        store.allocated_page_count() > 3,
        "test payload should cross several overflow pages"
    );

    let mut materialized = Vec::new();
    let materialized_count =
        visit_table_payload_int64_column_from_bytes(&payload, 2, None, &mut |row_id, value| {
            materialized.push((row_id, value));
            Ok(())
        })
        .expect("scan materialized payload");
    let mut streamed = Vec::new();
    let streamed_count = visit_table_payload_int64_column_from_pointer(
        &store,
        pointer,
        2,
        None,
        &mut |row_id, value| {
            streamed.push((row_id, value));
            Ok(())
        },
    )
    .expect("stream overflow payload");

    assert_eq!(streamed_count, materialized_count);
    assert_eq!(streamed, materialized);
    assert_eq!(
        streamed,
        vec![(1, Some(-8193)), (2, None), (3, Some(i64::MAX))]
    );
}

#[test]
fn streaming_int64_pointer_scan_preserves_compression_and_tombstone_semantics() {
    let data = TableData::from_rows(
        (1_i64..=4_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![
                    Value::Int64(row_id),
                    Value::Text("compressible".repeat(128)),
                    Value::Int64(row_id * 100),
                ],
            })
            .collect(),
    );
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let pointer = crate::record::overflow::write_overflow(
        &mut store,
        &payload,
        CompressionMode::AutoMinBytes(1),
    )
    .expect("write compressed payload");
    assert!(pointer.is_compressed(), "test payload should compress");

    let tombstones = [2_i64];
    let mut materialized = Vec::new();
    visit_table_payload_int64_column_from_bytes(
        &payload,
        2,
        Some(&tombstones),
        &mut |row_id, value| {
            materialized.push((row_id, value));
            Ok(())
        },
    )
    .expect("scan materialized compressed payload");
    let mut streamed = Vec::new();
    visit_table_payload_int64_column_from_pointer(
        &store,
        pointer,
        2,
        Some(&tombstones),
        &mut |row_id, value| {
            streamed.push((row_id, value));
            Ok(())
        },
    )
    .expect("scan compressed pointer");

    assert_eq!(streamed, materialized);
    assert_eq!(streamed.len(), 3);
    assert!(!streamed.iter().any(|(row_id, _)| *row_id == 2));
}

#[test]
fn streaming_persisted_int64_scan_merges_base_tombstones_and_overlay() {
    let body = "x".repeat(2048);
    let data = TableData::from_rows(
        (1_i64..=96_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![
                    Value::Int64(row_id),
                    Value::Text(body.clone()),
                    Value::Int64(row_id * 10),
                ],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let chunks = encode_paged_table_chunks(&data, PAGE_SIZE).expect("encode paged chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &chunks,
        data.row_count(),
    )
    .expect("persist paged table");
    let manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read page manifest");
    let mut changes = BTreeMap::new();
    changes.insert(
        1,
        Some(vec![
            Value::Int64(1),
            Value::Text("updated".to_string()),
            Value::Int64(777),
        ]),
    );
    changes.insert(2, None);
    let updated =
        apply_paged_row_changes_to_manifest(&manifest, &changes).expect("apply sparse changes");
    assert!(updated.tombstoned_row_ids.contains(&1));
    assert!(updated.tombstoned_row_ids.contains(&2));
    assert!(
        updated
            .chunks
            .iter()
            .any(|chunk| chunk.overlay_payload.is_some())
    );
    let (updated_state, _) = rewrite_paged_table_from_manifest(&mut store, initial_state, &updated)
        .expect("persist sparse changes");

    let mut streamed = Vec::new();
    let count = visit_persisted_table_int64_column(&store, updated_state, 2, |row_id, value| {
        streamed.push((row_id, value));
        Ok(())
    })
    .expect("stream persisted table");

    assert_eq!(count, 95);
    assert_eq!(streamed.len(), 95);
    assert_eq!(
        streamed.iter().find(|(row_id, _)| *row_id == 1),
        Some(&(1, Some(777)))
    );
    assert!(!streamed.iter().any(|(row_id, _)| *row_id == 2));
    assert_eq!(
        streamed.iter().find(|(row_id, _)| *row_id == 96),
        Some(&(96, Some(960)))
    );
}

#[test]
fn streaming_int64_pointer_scan_rejects_row_and_chain_corruption() {
    let data = TableData::from_rows(vec![StoredRow {
        row_id: 1,
        values: vec![Value::Int64(7)],
    }]);
    let payload = encode_table_payload(&data).expect("encode table payload");
    let mut store = InMemoryPageStore::new(64);
    let pointer =
        crate::record::overflow::write_overflow(&mut store, &payload, CompressionMode::Never)
            .expect("write exact payload");

    let declared_too_long = OverflowPointer {
        logical_len: pointer.logical_len + 1,
        ..pointer
    };
    visit_table_payload_int64_column_from_pointer(
        &store,
        declared_too_long,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("short overflow chain should be rejected");

    let mut payload_with_extra_byte = payload.clone();
    payload_with_extra_byte.push(0);
    let physical_too_long = crate::record::overflow::write_overflow(
        &mut store,
        &payload_with_extra_byte,
        CompressionMode::Never,
    )
    .expect("write overlong physical payload");
    let declared_without_extra = OverflowPointer {
        logical_len: u32::try_from(payload.len()).expect("payload length"),
        ..physical_too_long
    };
    visit_table_payload_int64_column_from_pointer(
        &store,
        declared_without_extra,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("overlong overflow chain should be rejected");

    let row_len_offset = TABLE_PAYLOAD_MAGIC.len() + 4 + 8;
    let mut truncated_row = payload.clone();
    truncated_row[row_len_offset..row_len_offset + 4].copy_from_slice(&1_u32.to_le_bytes());
    let truncated_row_pointer =
        crate::record::overflow::write_overflow(&mut store, &truncated_row, CompressionMode::Never)
            .expect("write truncated row declaration");
    visit_table_payload_int64_column_from_pointer(
        &store,
        truncated_row_pointer,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("row-local truncation should be rejected");

    visit_table_payload_int64_column_from_pointer(&store, pointer, 1, None, &mut |_, _| Ok(()))
        .expect_err("column index beyond the encoded field count should be rejected");

    let mut trailing_int_payload = payload.clone();
    let row_body_offset = row_len_offset + 4;
    assert_eq!(trailing_int_payload[row_body_offset], 1, "one field");
    assert_eq!(trailing_int_payload[row_body_offset + 1], 1, "INT64 tag");
    trailing_int_payload[row_body_offset + 2] = 2;
    let trailing_pointer = crate::record::overflow::write_overflow(
        &mut store,
        &trailing_int_payload,
        CompressionMode::Never,
    )
    .expect("write trailing INT64 payload");
    visit_table_payload_int64_column_from_pointer(
        &store,
        trailing_pointer,
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("INT64 payload trailing bytes should be rejected");

    let mut internally_tombstoned = payload;
    let raw_len = u32::from_le_bytes(
        internally_tombstoned[row_len_offset..row_len_offset + 4]
            .try_into()
            .expect("row length bytes"),
    );
    internally_tombstoned[row_len_offset..row_len_offset + 4]
        .copy_from_slice(&(raw_len | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG).to_le_bytes());
    let tombstoned_pointer = crate::record::overflow::write_overflow(
        &mut store,
        &internally_tombstoned,
        CompressionMode::Never,
    )
    .expect("write internally tombstoned payload");
    let mut visited = Vec::new();
    let count = visit_table_payload_int64_column_from_pointer(
        &store,
        tombstoned_pointer,
        0,
        None,
        &mut |row_id, value| {
            visited.push((row_id, value));
            Ok(())
        },
    )
    .expect("skip internal tombstone");
    assert_eq!(count, 0);
    assert!(visited.is_empty());

    let mut zero_progress_store = InMemoryPageStore::new(64);
    let zero_progress_page = zero_progress_store
        .allocate_page()
        .expect("allocate malicious overflow page");
    let mut zero_progress_bytes = vec![0_u8; 64];
    zero_progress_bytes[..4].copy_from_slice(&zero_progress_page.to_le_bytes());
    zero_progress_store
        .write_page(zero_progress_page, &zero_progress_bytes)
        .expect("write malicious zero-progress page");
    visit_table_payload_int64_column_from_pointer(
        &zero_progress_store,
        OverflowPointer {
            head_page_id: zero_progress_page,
            logical_len: 12,
            flags: 0,
        },
        0,
        None,
        &mut |_, _| Ok(()),
    )
    .expect_err("zero-length self-looping overflow chunk should be rejected");
}

#[test]
fn persist_paged_table_writes_multi_chunk_manifest() {
    let body = "x".repeat(2048);
    let data = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);

    let encoded_chunks =
        encode_paged_table_chunks(&data, PAGE_SIZE).expect("encode paged table chunks");
    let state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &encoded_chunks,
        data.rows.len(),
    )
    .expect("persist paged table");
    assert!(state.pointer.is_table_paged_manifest());
    assert_eq!(state.row_count, data.rows.len());

    let manifest_payload =
        crate::record::overflow::read_overflow(&store, state.pointer).expect("read manifest");
    let persisted_manifest =
        decode_paged_table_manifest_payload(&manifest_payload).expect("decode paged manifest");
    assert!(
        persisted_manifest.chunks.len() > 1,
        "expected persisted paged table to span multiple chunks"
    );

    let decoded_manifest =
        read_table_page_manifest_from_state(&store, state).expect("read paged table manifest");
    assert_eq!(decoded_manifest.row_count(), data.rows.len());
    let last_row = decoded_manifest
        .row_by_id(96)
        .expect("read row by id")
        .expect("row should exist");
    assert_eq!(
        last_row.values(),
        &[Value::Int64(95), Value::Text(body.clone())]
    );
}

#[test]
fn append_paged_table_chunks_preserves_existing_chunk_pointers() {
    let body = "x".repeat(2048);
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial = TableData::from_rows(
        (0_i64..48_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    let initial_chunk_pointers = initial_manifest
        .chunks
        .iter()
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();

    let appended_rows = (48_i64..96_i64)
        .map(|row_id| StoredRow {
            row_id: row_id + 1,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let appended_chunks = encode_paged_table_chunks_from_rows(&appended_rows, PAGE_SIZE)
        .expect("encode appended chunks");
    let appended_state = append_paged_table_chunks(&mut store, initial_state, &appended_chunks, 96)
        .expect("append paged chunks");
    let appended_manifest_payload =
        crate::record::overflow::read_overflow(&store, appended_state.pointer)
            .expect("read appended manifest");
    let appended_manifest = decode_paged_table_manifest_payload(&appended_manifest_payload)
        .expect("decode appended manifest");

    assert!(
        appended_manifest.chunks.len() > initial_chunk_pointers.len(),
        "expected append path to add new chunk entries"
    );
    assert_eq!(
        appended_manifest.chunks[..initial_chunk_pointers.len()]
            .iter()
            .map(|chunk| chunk.pointer)
            .collect::<Vec<_>>(),
        initial_chunk_pointers,
        "append path should preserve existing paged chunk pointers"
    );
}

#[test]
fn append_only_paged_manifest_rewrite_preserves_untouched_chunk_pointers() {
    let body = "x".repeat(2048);
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let untouched_pointers = initial_manifest
        .chunks
        .iter()
        .take(initial_manifest.chunks.len() - 1)
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();

    let mut page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read manifest");
    for row_id in 96_i64..144_i64 {
        page_manifest
            .append_row(
                &StoredRow {
                    row_id: row_id + 1,
                    values: vec![Value::Int64(row_id), Value::Text(body.clone())],
                },
                PAGE_SIZE,
            )
            .expect("append row to paged manifest");
    }

    let (appended_state, persisted_chunks) =
        try_append_only_paged_table_from_manifest(&mut store, initial_state, &page_manifest)
            .expect("append-only paged manifest rewrite")
            .expect("append-only path should handle tail rewrite and new chunks");
    let appended_manifest_payload =
        crate::record::overflow::read_overflow(&store, appended_state.pointer)
            .expect("read appended manifest");
    let appended_manifest = decode_paged_table_manifest_payload(&appended_manifest_payload)
        .expect("decode appended manifest");
    let appended_page_manifest =
        read_table_page_manifest_from_state(&store, appended_state).expect("read appended");
    let preserved_untouched = appended_manifest
        .chunks
        .iter()
        .take(untouched_pointers.len())
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();
    let last_row = appended_page_manifest
        .row_by_id(144)
        .expect("read last row")
        .expect("last row should exist");

    assert_eq!(appended_state.row_count, 144);
    assert_eq!(persisted_chunks.len(), appended_manifest.chunks.len());
    assert_eq!(
        preserved_untouched, untouched_pointers,
        "append-only manifest rewrite should preserve chunks before the previous tail"
    );
    assert_eq!(
        last_row.values(),
        &[Value::Int64(143), Value::Text(body.clone())]
    );
}

#[test]
fn rewrite_paged_table_from_resident_preserves_untouched_chunk_pointers() {
    let body = "x".repeat(2048);
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial = TableData::from_rows(
        (0_i64..96_i64)
            .map(|row_id| StoredRow {
                row_id: row_id + 1,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let initial_untouched_pointers = initial_manifest
        .chunks
        .iter()
        .skip(1)
        .map(|chunk| chunk.pointer)
        .collect::<Vec<_>>();

    let mut updated = initial.clone();
    updated
        .replace_value(5, 0, Value::Int64(500))
        .expect("replace integer value");
    updated
        .replace_value(5, 1, Value::Text("y".repeat(2600)))
        .expect("replace text value");
    updated.remove_row(6);

    let rewritten_state =
        rewrite_paged_table_from_resident(&mut store, initial_state, &updated, PAGE_SIZE)
            .expect("rewrite paged table from resident rows");
    let rewritten_manifest_payload =
        crate::record::overflow::read_overflow(&store, rewritten_state.pointer)
            .expect("read rewritten manifest");
    let rewritten_manifest = decode_paged_table_manifest_payload(&rewritten_manifest_payload)
        .expect("decode rewritten manifest");
    let preserved_untouched = rewritten_manifest
        .chunks
        .iter()
        .filter_map(|chunk| {
            initial_untouched_pointers
                .contains(&chunk.pointer)
                .then_some(chunk.pointer)
        })
        .collect::<Vec<_>>();

    assert_eq!(rewritten_state.row_count, updated.rows.len());
    assert_eq!(
        preserved_untouched, initial_untouched_pointers,
        "unchanged paged chunks should retain their original pointers in order"
    );
}

#[test]
fn sparse_paged_row_changes_do_not_decode_untouched_chunks() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse update"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("changed row chunk");
    let corrupt_chunk = (0..manifest.chunks.len())
        .find(|index| *index != changed_chunk)
        .expect("untouched chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[corrupt_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let mut row_changes = BTreeMap::new();
    row_changes.insert(
        1,
        Some(vec![Value::Int64(1), Value::Text("updated".to_string())]),
    );

    let updated =
        apply_paged_row_changes_to_manifest(&corrupted_manifest, &row_changes).expect("update");
    let row = updated
        .row_by_id(1)
        .expect("lookup updated row")
        .expect("updated row");
    assert_eq!(row.values()[1], Value::Text("updated".to_string()));
    assert!(Arc::ptr_eq(
        &updated.chunks[corrupt_chunk].payload,
        &corrupted_manifest.chunks[corrupt_chunk].payload
    ));
}

#[test]
fn contiguous_paged_rows_use_compact_dense_directory_and_deferred_cache() {
    let body = "x".repeat(2048);
    let rows = (10_i64..=105_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(manifest.chunks.len() > 2, "expected multiple chunks");
    assert!(manifest.rows.is_dense());
    assert_eq!(std::mem::size_of::<super::RowLocatorV1>(), 8);
    assert!(
        manifest.rows.approximate_heap_bytes()
            <= rows.len() * 8 + manifest.chunks.len() * std::mem::size_of::<usize>(),
        "dense directory should use one eight-byte locator per row plus chunk ends"
    );
    assert_eq!(manifest.row_ids_in_range(8, 12), vec![10, 11, 12]);
    assert_eq!(manifest.row_ids_in_range(103, 110), vec![103, 104, 105]);
    for row_id in [10_i64, 58, 105] {
        let row = manifest
            .row_by_id(row_id)
            .expect("lookup row")
            .expect("row should exist");
        assert_eq!(row.row_id(), row_id);
        assert_eq!(row.values()[0], Value::Int64(row_id));
    }
    let full_row = manifest
        .full_query_row_by_id(58)
        .expect("decode full query row")
        .expect("full query row should exist");
    assert_eq!(full_row.values(), rows[48].values.as_slice());
    assert!(manifest.row_by_id(9).expect("lookup miss").is_none());
    assert!(manifest.row_by_id(106).expect("lookup miss").is_none());
    assert!(
        manifest
            .full_query_row_by_id(106)
            .expect("full query row miss")
            .is_none()
    );

    let state = PersistedTableState {
        pointer: OverflowPointer {
            head_page_id: 42,
            logical_len: 128,
            flags: 0,
        },
        checksum: 77,
        row_count: rows.len(),
        ..PersistedTableState::default()
    };
    let cache = super::build_deferred_paged_row_locator_cache(state, &manifest.chunks)
        .expect("build deferred cache");
    assert!(cache.locators.is_dense());
    assert_eq!(cache.locators.sparse_len(), 0);
    assert_eq!(cache.min_row_id(), Some(10));
    for row_id in [10_i64, 58, 105] {
        let cached = cache.locators.get(row_id).expect("cached locator");
        let (_, entry) = manifest
            .rows
            .entry_for_row_id(row_id)
            .expect("lookup directory")
            .expect("directory entry");
        assert_eq!(cached.locator, entry.locator);
        assert_eq!(
            cached.checksum,
            manifest.chunks[entry.chunk_index as usize].checksum
        );
    }
    assert!(cache.locators.get(9).is_none());
    assert!(cache.locators.get(106).is_none());
    assert!(cache.matches_state(state));
    assert!(!cache.matches_state(PersistedTableState {
        checksum: state.checksum.wrapping_add(1),
        ..state
    }));
}

#[test]
fn dense_paged_row_directory_grows_locators_amortized() {
    let mut directory = super::DensePagedRowDirectory::empty(1).expect("empty dense directory");
    let locator = super::RowLocatorV1 {
        byte_offset: 12,
        byte_len: 7,
    };
    let row_count = 16_385_usize;
    let mut capacity_growths = 0_usize;
    let mut previous_capacity = directory.locators.capacity();

    for offset in 0..row_count {
        assert!(
            directory
                .try_append(offset as i64 + 1, 0, false, locator)
                .expect("append dense locator")
        );
        if directory.locators.capacity() != previous_capacity {
            capacity_growths += 1;
            previous_capacity = directory.locators.capacity();
        }
    }
    assert_eq!(directory.locators.len(), row_count);
    assert!(
        capacity_growths <= usize::BITS as usize,
        "amortized growth should require logarithmically many allocations"
    );
    assert!(directory.locators.capacity() < row_count.saturating_mul(2));
    assert_eq!(
        directory
            .entry_at(row_count - 1)
            .expect("lookup appended locator")
            .expect("appended directory entry")
            .row_id,
        row_count as i64
    );
}

#[test]
fn prepared_paged_append_consumes_one_plan_without_replanning() {
    let mut manifest = TablePageManifest::from_rows(
        &[StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1), Value::Text("one".to_string())],
        }],
        PAGE_SIZE,
    )
    .expect("build manifest");
    let appended = StoredRow {
        row_id: 2,
        values: vec![Value::Int64(2), Value::Text("two".to_string())],
    };
    let mut encoded_values = Vec::new();

    super::reset_paged_row_append_plan_count();
    let prepared = manifest
        .try_prepare_append_row_with_scratch(&appended, PAGE_SIZE, &mut encoded_values)
        .expect("prepare append");
    assert_eq!(super::paged_row_append_plan_count(), 1);
    manifest
        .append_prepared_row_with_scratch(&appended, PAGE_SIZE, &encoded_values, prepared)
        .expect("consume prepared append");

    assert_eq!(super::paged_row_append_plan_count(), 1);
    assert_eq!(
        manifest
            .row_by_id(2)
            .expect("read appended row")
            .expect("appended row")
            .values(),
        appended.values.as_slice()
    );
}

#[test]
fn paged_manifest_heap_estimate_includes_overlay_and_chunk_metadata() {
    let rows = (1_i64..=8_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text("base".repeat(32))],
        })
        .collect::<Vec<_>>();
    let mut manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks.reserve(3);
    let mut overlay_payload = Vec::with_capacity(1024 * 1024 + 257);
    overlay_payload.extend_from_slice(b"overlay");
    chunks[0].overlay_payload = Some(Arc::new(overlay_payload));
    chunks[0].tombstoned_row_ids = Arc::new(BTreeSet::from([2_i64, 4_i64]));
    manifest.chunks = Arc::new(chunks);
    manifest.tombstoned_row_ids = Arc::new(BTreeSet::from([2_i64, 4_i64]));

    let expected_bytes = manifest
        .chunks
        .capacity()
        .saturating_mul(std::mem::size_of::<TablePageManifestChunk>())
        .saturating_add(manifest.chunks.iter().fold(0usize, |bytes, chunk| {
            bytes
                .saturating_add(chunk.payload.capacity())
                .saturating_add(
                    chunk
                        .overlay_payload
                        .as_ref()
                        .map_or(0, |payload| payload.capacity()),
                )
                .saturating_add(
                    chunk
                        .tombstoned_row_ids
                        .len()
                        .saturating_mul(std::mem::size_of::<i64>()),
                )
        }))
        .saturating_add(
            manifest
                .tombstoned_row_ids
                .len()
                .saturating_mul(std::mem::size_of::<i64>()),
        )
        .saturating_add(manifest.rows.approximate_heap_bytes());

    assert_eq!(manifest.approximate_heap_bytes(), expected_bytes);
    assert!(manifest.approximate_heap_bytes() >= 1024 * 1024);
}

#[test]
fn paged_row_locator_bounds_fail_as_corruption_without_panicking() {
    let error = TablePageManifest::row_bytes_from_locator(
        &[0_u8; 16],
        super::RowLocatorV1 {
            byte_offset: u32::MAX,
            byte_len: u32::MAX,
        },
    )
    .expect_err("oversized locator should fail");
    assert!(matches!(error, crate::DbError::Corruption { .. }));
}

#[test]
fn gapped_and_out_of_order_paged_rows_use_sparse_directories() {
    for row_ids in [vec![10_i64, 11, 13], vec![10_i64, 12, 11]] {
        let rows = row_ids
            .iter()
            .map(|row_id| StoredRow {
                row_id: *row_id,
                values: vec![Value::Int64(*row_id)],
            })
            .collect::<Vec<_>>();
        let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
        assert!(!manifest.rows.is_dense());
        for row_id in row_ids {
            assert!(
                manifest
                    .row_by_id(row_id)
                    .expect("lookup sparse row")
                    .is_some()
            );
        }
        let cache = super::build_deferred_paged_row_locator_cache(
            PersistedTableState::default(),
            &manifest.chunks,
        )
        .expect("build sparse deferred cache");
        assert!(!cache.locators.is_dense());
        assert_eq!(cache.locators.sparse_len(), rows.len());
    }
}

#[test]
fn paged_update_and_delete_fall_back_to_sparse_directories_and_locators() {
    let rows = (1_i64..=12_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(format!("row-{row_id}"))],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(manifest.rows.is_dense());

    let mut changes = BTreeMap::new();
    changes.insert(
        6,
        Some(vec![Value::Int64(6), Value::Text("updated".to_string())]),
    );
    let mut updated = apply_paged_row_changes_to_manifest(&manifest, &changes).expect("update");
    assert!(!updated.rows.is_dense());
    assert_eq!(
        updated
            .row_by_id(6)
            .expect("lookup updated row")
            .expect("updated row")
            .values()[1],
        Value::Text("updated".to_string())
    );
    for (chunk_index, chunk) in Arc::make_mut(&mut updated.chunks).iter_mut().enumerate() {
        chunk.pointer = OverflowPointer {
            head_page_id: 100 + u32::try_from(chunk_index).expect("chunk index"),
            logical_len: u32::try_from(chunk.payload.len()).expect("base payload length"),
            flags: 0,
        };
        if let Some(overlay_payload) = &chunk.overlay_payload {
            chunk.overlay_pointer = Some(OverflowPointer {
                head_page_id: 200 + u32::try_from(chunk_index).expect("chunk index"),
                logical_len: u32::try_from(overlay_payload.len()).expect("overlay payload length"),
                flags: 0,
            });
            chunk.overlay_checksum = Some(crc32c_parts(&[overlay_payload.as_slice()]));
        }
    }
    let update_cache = super::build_deferred_paged_row_locator_cache(
        PersistedTableState::default(),
        &updated.chunks,
    )
    .expect("build update cache");
    assert!(!update_cache.locators.is_dense());
    assert_eq!(update_cache.locators.sparse_len(), rows.len());
    let updated_locator = update_cache.locators.get(6).expect("updated locator");
    assert!(updated.chunks.iter().any(|chunk| {
        chunk.overlay_pointer == Some(updated_locator.pointer)
            && chunk.overlay_checksum == Some(updated_locator.checksum)
    }));

    let deleted_ids = [6_i64].into_iter().collect::<BTreeSet<_>>();
    let deleted = apply_paged_row_deletions_to_manifest(&manifest, &deleted_ids).expect("delete");
    assert!(!deleted.rows.is_dense());
    assert!(deleted.row_by_id(6).expect("lookup deleted row").is_none());
    let delete_cache = super::build_deferred_paged_row_locator_cache(
        PersistedTableState::default(),
        &deleted.chunks,
    )
    .expect("build delete cache");
    assert!(!delete_cache.locators.is_dense());
    assert_eq!(delete_cache.locators.sparse_len(), rows.len() - 1);
    assert!(delete_cache.locators.get(6).is_none());
}

#[test]
fn sparse_paged_row_update_does_not_decode_changed_base_chunk() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse update"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("changed row chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[changed_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let mut row_changes = BTreeMap::new();
    row_changes.insert(
        1,
        Some(vec![Value::Int64(1), Value::Text("updated".to_string())]),
    );

    let updated =
        apply_paged_row_changes_to_manifest(&corrupted_manifest, &row_changes).expect("update");
    let row = updated
        .row_by_id(1)
        .expect("lookup updated row")
        .expect("updated row");
    assert_eq!(row.values()[1], Value::Text("updated".to_string()));
    assert!(
        updated.chunks[changed_chunk]
            .tombstoned_row_ids
            .contains(&1)
    );
    assert!(updated.chunks[changed_chunk].overlay_payload.is_some());
}

#[test]
fn sparse_paged_row_deletions_do_not_decode_untouched_chunks() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse delete"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("deleted row chunk");
    let corrupt_chunk = (0..manifest.chunks.len())
        .find(|index| *index != changed_chunk)
        .expect("untouched chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[corrupt_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let deleted_row_ids = [1_i64].into_iter().collect::<BTreeSet<_>>();

    let updated = apply_paged_row_deletions_to_manifest(&corrupted_manifest, &deleted_row_ids)
        .expect("delete");
    assert!(updated.row_by_id(1).expect("lookup deleted row").is_none());
    assert!(Arc::ptr_eq(
        &updated.chunks[corrupt_chunk].payload,
        &corrupted_manifest.chunks[corrupt_chunk].payload
    ));
}

#[test]
fn sparse_paged_row_multi_deletions_do_not_decode_untouched_chunks() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse delete"
    );

    let changed_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("deleted row chunk");
    let corrupt_chunk = (0..manifest.chunks.len())
        .find(|index| *index != changed_chunk)
        .expect("untouched chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[corrupt_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let deleted_row_ids = [1_i64, 2_i64, 3_i64].into_iter().collect::<BTreeSet<_>>();

    let updated = apply_paged_row_deletions_to_manifest(&corrupted_manifest, &deleted_row_ids)
        .expect("delete");
    for row_id in &deleted_row_ids {
        assert!(
            updated
                .row_by_id(*row_id)
                .expect("lookup deleted row")
                .is_none()
        );
    }
    assert_eq!(
        updated.row_count(),
        manifest.row_count() - deleted_row_ids.len()
    );
    assert!(Arc::ptr_eq(
        &updated.chunks[corrupt_chunk].payload,
        &corrupted_manifest.chunks[corrupt_chunk].payload
    ));
}

#[test]
fn sparse_paged_row_deletions_do_not_decode_changed_base_chunk() {
    let body = "x".repeat(2048);
    let rows = (1_i64..=96_i64)
        .map(|row_id| StoredRow {
            row_id,
            values: vec![Value::Int64(row_id), Value::Text(body.clone())],
        })
        .collect::<Vec<_>>();
    let manifest = TablePageManifest::from_rows(&rows, PAGE_SIZE).expect("build manifest");
    assert!(
        manifest.chunks.len() > 2,
        "expected multiple chunks to isolate sparse delete"
    );

    let deleted_row_chunk = manifest
        .chunk_index_for_row_id(1)
        .expect("deleted row chunk");
    let mut chunks = manifest.chunks.as_ref().clone();
    chunks[deleted_row_chunk].payload = Arc::new(vec![0, 1, 2, 3]);
    let corrupted_manifest = TablePageManifest {
        chunks: Arc::new(chunks),
        rows: Arc::clone(&manifest.rows),
        tombstoned_row_ids: Arc::clone(&manifest.tombstoned_row_ids),
    };
    let deleted_row_ids = [1_i64].into_iter().collect::<BTreeSet<_>>();

    let updated = apply_paged_row_deletions_to_manifest(&corrupted_manifest, &deleted_row_ids)
        .expect("delete");
    assert!(updated.row_by_id(1).expect("lookup deleted row").is_none());
    assert_eq!(
        updated.chunks[deleted_row_chunk].row_count,
        manifest.chunks[deleted_row_chunk].row_count - 1
    );
    assert!(Arc::ptr_eq(
        &updated.chunks[deleted_row_chunk].payload,
        &corrupted_manifest.chunks[deleted_row_chunk].payload
    ));
}

#[test]
fn rewrite_paged_manifest_update_reuses_changed_base_chunk_pointer() {
    let body = "x".repeat(2048);
    let initial = TableData::from_rows(
        (1_i64..=96_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    let page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read page manifest");
    let changed_chunk_index = page_manifest
        .chunk_index_for_row_id(6)
        .expect("changed row chunk");
    let changed_chunk_pointer = initial_manifest.chunks[changed_chunk_index].pointer;

    let mut row_changes = BTreeMap::new();
    row_changes.insert(
        6,
        Some(vec![Value::Int64(6), Value::Text("updated".to_string())]),
    );
    let updated_manifest =
        apply_paged_row_changes_to_manifest(&page_manifest, &row_changes).expect("update row");
    let (updated_state, persisted_chunks) =
        rewrite_paged_table_from_manifest(&mut store, initial_state, &updated_manifest)
            .expect("rewrite paged table from manifest");
    let updated_manifest_payload =
        crate::record::overflow::read_overflow(&store, updated_state.pointer)
            .expect("read updated manifest");
    let updated_persisted = decode_paged_table_manifest_payload(&updated_manifest_payload)
        .expect("decode updated manifest");
    let updated_page_manifest =
        TablePageManifest::from_chunks(persisted_chunks).expect("read persisted chunks");
    let row = updated_page_manifest
        .row_by_id(6)
        .expect("read updated row")
        .expect("updated row should exist");

    assert_eq!(
        updated_persisted.chunks[changed_chunk_index].pointer, changed_chunk_pointer,
        "overlay update should preserve the changed chunk base payload pointer"
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .tombstoned_row_ids
            .contains(&6)
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .overlay_pointer
            .is_some()
    );
    assert_eq!(
        row.values(),
        &[Value::Int64(6), Value::Text("updated".to_string())]
    );
}

#[test]
fn rewrite_paged_manifest_delete_reuses_changed_base_chunk_pointer() {
    let body = "x".repeat(2048);
    let initial = TableData::from_rows(
        (1_i64..=96_i64)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text(body.clone())],
            })
            .collect(),
    );
    let mut store = InMemoryPageStore::new(PAGE_SIZE);
    let initial_chunks =
        encode_paged_table_chunks(&initial, PAGE_SIZE).expect("encode initial chunks");
    let initial_state = persist_paged_table(
        &mut store,
        PersistedTableState::default(),
        &initial_chunks,
        initial.rows.len(),
    )
    .expect("persist initial paged table");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read initial manifest");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode initial manifest");
    let page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read page manifest");
    let changed_chunk_index = page_manifest
        .chunk_index_for_row_id(6)
        .expect("deleted row chunk");
    let changed_chunk_pointer = initial_manifest.chunks[changed_chunk_index].pointer;
    let deleted_row_ids = [6_i64].into_iter().collect::<BTreeSet<_>>();

    let updated_manifest = apply_paged_row_deletions_to_manifest(&page_manifest, &deleted_row_ids)
        .expect("delete row");
    let (updated_state, persisted_chunks) =
        rewrite_paged_table_from_manifest(&mut store, initial_state, &updated_manifest)
            .expect("rewrite paged table from manifest");
    let updated_manifest_payload =
        crate::record::overflow::read_overflow(&store, updated_state.pointer)
            .expect("read updated manifest");
    let updated_persisted = decode_paged_table_manifest_payload(&updated_manifest_payload)
        .expect("decode updated manifest");
    let updated_page_manifest =
        TablePageManifest::from_chunks(persisted_chunks).expect("read persisted chunks");

    assert_eq!(
        updated_persisted.chunks[changed_chunk_index].pointer, changed_chunk_pointer,
        "delete should preserve the changed chunk base payload pointer"
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .tombstoned_row_ids
            .contains(&6)
    );
    assert!(
        updated_persisted.chunks[changed_chunk_index]
            .overlay_pointer
            .is_none()
    );
    assert_eq!(updated_page_manifest.row_count(), 95);
    assert!(
        updated_page_manifest
            .row_by_id(6)
            .expect("read deleted row")
            .is_none()
    );
}

#[test]
fn persist_to_db_resident_paged_row_updates_preserves_untouched_chunk_pointers() {
    let body = "x".repeat(2048);
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=96_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, '{}')",
            body
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    let initial_state = runtime.persisted_tables["docs"];
    let store = DbTxnPageStore { db: &db };
    db.begin_write().expect("begin write transaction");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read manifest payload");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode manifest payload");
    let initial_page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let changed_chunk_index = initial_page_manifest
        .rows
        .entry_at(5)
        .expect("read initial page entry")
        .expect("initial page entry")
        .chunk_index as usize;
    let untouched_pointers = initial_manifest
        .chunks
        .iter()
        .enumerate()
        .filter_map(|(index, chunk)| (index != changed_chunk_index).then_some(chunk.pointer))
        .collect::<Vec<_>>();

    let updated_body = "y".repeat(2600);
    let statement = parse_sql_statement(&format!(
        "UPDATE docs SET body = '{}' WHERE id = 6",
        updated_body
    ))
    .expect("parse update");
    let crate::sql::ast::Statement::Update(update) = statement else {
        panic!("expected update statement");
    };
    let prepared = runtime
        .prepare_simple_update(&update)
        .expect("prepare update")
        .expect("expected prepared update");
    runtime
        .execute_prepared_simple_update(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared update");
    assert_eq!(
        runtime
            .paged_mutations
            .get("docs")
            .map(|m| m.updated_rows.len()),
        Some(1)
    );

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    let rewritten_state = runtime.persisted_tables["docs"];
    db.begin_write().expect("begin write transaction");
    let rewritten_manifest_payload =
        crate::record::overflow::read_overflow(&store, rewritten_state.pointer)
            .expect("read manifest payload");
    let rewritten_manifest = decode_paged_table_manifest_payload(&rewritten_manifest_payload)
        .expect("decode manifest payload");
    let rewritten_page_manifest =
        read_table_page_manifest_from_state(&store, rewritten_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    let preserved_untouched = rewritten_manifest
        .chunks
        .iter()
        .filter_map(|chunk| {
            untouched_pointers
                .contains(&chunk.pointer)
                .then_some(chunk.pointer)
        })
        .collect::<Vec<_>>();
    let updated_row = rewritten_page_manifest
        .row_by_id(6)
        .expect("read updated row")
        .expect("row should exist");

    assert_eq!(
        preserved_untouched, untouched_pointers,
        "persisted paged row updates should preserve untouched chunk pointers"
    );
    assert_eq!(
        updated_row.values(),
        &[Value::Int64(6), Value::Text(updated_body)]
    );
}

#[test]
fn persist_to_db_paged_row_delete_succeeds_after_materialized_snapshot() {
    let body = "x".repeat(2048);
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=96_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, '{}')",
            body
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    let initial_state = runtime.persisted_tables["docs"];
    let store = DbTxnPageStore { db: &db };
    db.begin_write().expect("begin write transaction");
    let initial_manifest_payload =
        crate::record::overflow::read_overflow(&store, initial_state.pointer)
            .expect("read manifest payload");
    let initial_manifest = decode_paged_table_manifest_payload(&initial_manifest_payload)
        .expect("decode manifest payload");
    let initial_page_manifest =
        read_table_page_manifest_from_state(&store, initial_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    assert!(
        initial_manifest.chunks.len() > 2,
        "expected multiple chunks to observe pointer preservation"
    );
    let changed_chunk_index = initial_page_manifest
        .rows
        .entry_at(5)
        .expect("read initial page entry")
        .expect("initial page entry")
        .chunk_index as usize;
    let untouched_pointers = initial_manifest
        .chunks
        .iter()
        .enumerate()
        .filter_map(|(index, chunk)| (index != changed_chunk_index).then_some(chunk.pointer))
        .collect::<Vec<_>>();

    let statement = parse_sql_statement("DELETE FROM docs WHERE id = 6").expect("parse delete");
    let crate::sql::ast::Statement::Delete(delete) = statement else {
        panic!("expected delete statement");
    };
    let prepared = runtime
        .prepare_simple_delete(&delete)
        .expect("prepare delete")
        .expect("expected prepared delete");
    runtime
        .execute_prepared_simple_delete(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared delete");

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    let rewritten_state = runtime.persisted_tables["docs"];
    db.begin_write().expect("begin write transaction");
    let rewritten_manifest_payload =
        crate::record::overflow::read_overflow(&store, rewritten_state.pointer)
            .expect("read manifest payload");
    let rewritten_manifest = decode_paged_table_manifest_payload(&rewritten_manifest_payload)
        .expect("decode manifest payload");
    let rewritten_page_manifest =
        read_table_page_manifest_from_state(&store, rewritten_state).expect("read manifest");
    db.commit().expect("commit write transaction");
    let preserved_untouched = rewritten_manifest
        .chunks
        .iter()
        .filter_map(|chunk| {
            untouched_pointers
                .contains(&chunk.pointer)
                .then_some(chunk.pointer)
        })
        .collect::<Vec<_>>();

    assert_eq!(
        preserved_untouched, untouched_pointers,
        "materialized snapshot delete should preserve untouched chunk pointers"
    );
    assert_eq!(rewritten_page_manifest.row_count(), 95);
    assert!(
        rewritten_page_manifest
            .row_by_id(6)
            .expect("read deleted row")
            .is_none()
    );
}

#[test]
fn prepared_simple_update_multiple_assignments_updates_indexed_queries() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE issues (
            id INT64 PRIMARY KEY,
            project_id INT64,
            status TEXT,
            title TEXT,
            updated_at INT64
        )",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_status ON issues (status)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_issues_project_status ON issues (project_id, status)",
    );

    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status, title, updated_at) VALUES (1, 10, 'open', 'issue-1', 100)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO issues (id, project_id, status, title, updated_at) VALUES (2, 10, 'closed', 'issue-2', 200)",
    );

    let statement =
        parse_sql_statement("UPDATE issues SET status = $1, updated_at = $2 WHERE id = $3")
            .expect("parse update");
    let crate::sql::ast::Statement::Update(update) = &statement else {
        panic!("expected update");
    };
    let prepared = runtime
        .prepare_simple_update(update)
        .expect("prepare update")
        .expect("expected prepared update");
    runtime
        .execute_prepared_simple_update(
            &prepared,
            &[
                Value::Text("resolved".to_string()),
                Value::Int64(300),
                Value::Int64(1),
            ],
            PAGE_SIZE,
        )
        .expect("execute prepared update");

    let statement = parse_sql_statement(
        "SELECT id, status FROM issues WHERE project_id = $1 AND status = $2 ORDER BY id",
    )
    .expect("parse indexed query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_simple_indexed_projection_query(
            query,
            &[Value::Int64(10), Value::Text("resolved".to_string())],
        )
        .expect("execute indexed projection")
        .expect("query should remain on indexed projection path");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        vec![vec![Value::Int64(1), Value::Text("resolved".to_string())]]
    );

    let statement =
        parse_sql_statement("SELECT id, status FROM issues WHERE status = $1 ORDER BY id")
            .expect("parse status-only query");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let old_status = runtime
        .try_execute_simple_indexed_projection_query(query, &[Value::Text("open".to_string())])
        .expect("execute old-status query")
        .expect("old status query should remain on indexed projection path");
    assert!(old_status.rows().is_empty());
}

#[test]
fn persist_to_db_single_payload_update_succeeds_after_cached_payload_miss() {
    let config = DbConfig {
        paged_row_storage: false,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=8_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, 'x')"
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    runtime.cache_payload_remove("docs");
    assert!(runtime.cached_payload("docs").is_none());

    let statement =
        parse_sql_statement("UPDATE docs SET body = 'updated' WHERE id = 4").expect("parse update");
    let crate::sql::ast::Statement::Update(update) = statement else {
        panic!("expected update");
    };
    let prepared = runtime
        .prepare_simple_update(&update)
        .expect("prepare update")
        .expect("expected prepared update");
    runtime
        .execute_prepared_simple_update(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared update");

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    assert!(runtime.cached_payload("docs").is_some());

    let updated = db
        .execute("SELECT body FROM docs WHERE id = 4")
        .expect("select updated row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned();
    assert_eq!(updated, Some(Value::Text("updated".to_string())));

    let untouched = db
        .execute("SELECT body FROM docs WHERE id = 3")
        .expect("select untouched row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned();
    assert_eq!(untouched, Some(Value::Text("x".to_string())));

    let mut reloaded_runtime = db.debug_engine_snapshot().expect("reload snapshot runtime");
    assert!(reloaded_runtime.cached_payload("docs").is_none());

    let reload_statement = parse_sql_statement("UPDATE docs SET body = 'again' WHERE id = 5")
        .expect("parse second update");
    let crate::sql::ast::Statement::Update(reload_update) = reload_statement else {
        panic!("expected update");
    };
    let reload_prepared = reloaded_runtime
        .prepare_simple_update(&reload_update)
        .expect("prepare second update")
        .expect("expected prepared second update");
    reloaded_runtime
        .execute_prepared_simple_update(&reload_prepared, &[], PAGE_SIZE)
        .expect("execute second update");

    db.begin_write().expect("begin write for second update");
    reloaded_runtime
        .persist_to_db(&db)
        .expect("persist second update");
    db.commit().expect("commit second write txn");

    let second = db
        .execute("SELECT body FROM docs WHERE id = 5")
        .expect("select second updated row")
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .cloned();
    assert_eq!(second, Some(Value::Text("again".to_string())));
}

#[test]
fn persist_to_db_single_payload_delete_succeeds_after_cached_payload_miss() {
    let config = DbConfig {
        paged_row_storage: false,
        defer_table_materialization: false,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, body TEXT)")
        .expect("create table");
    for row_id in 1_i64..=8_i64 {
        db.execute(&format!(
            "INSERT INTO docs (id, body) VALUES ({row_id}, 'x')"
        ))
        .expect("insert row");
    }

    let mut runtime = db.debug_engine_snapshot().expect("snapshot runtime");
    runtime.cache_payload_remove("docs");
    assert!(runtime.cached_payload("docs").is_none());

    let statement = parse_sql_statement("DELETE FROM docs WHERE id = 4").expect("parse delete");
    let crate::sql::ast::Statement::Delete(delete) = statement else {
        panic!("expected delete");
    };
    let prepared = runtime
        .prepare_simple_delete(&delete)
        .expect("prepare delete")
        .expect("expected prepared delete");
    runtime
        .execute_prepared_simple_delete(&prepared, &[], PAGE_SIZE)
        .expect("execute prepared delete");

    db.begin_write().expect("begin write txn");
    runtime.persist_to_db(&db).expect("persist runtime");
    db.commit().expect("commit write txn");

    assert!(runtime.cached_payload("docs").is_some());
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM docs")
            .expect("count rows")
            .rows()
            .first()
            .and_then(|row| row.values().first())
            .cloned(),
        Some(Value::Int64(7))
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM docs WHERE id = 4")
            .expect("count deleted row")
            .rows()
            .first()
            .and_then(|row| row.values().first())
            .cloned(),
        Some(Value::Int64(0))
    );
}

#[test]
fn index_include_columns_round_trip_manifest_and_legacy_payloads() {
    let mut runtime = EngineRuntime::empty(13);
    execute_sql(
        &mut runtime,
        "CREATE TABLE cover_idx (id INT64 PRIMARY KEY, k TEXT, payload TEXT, flag BOOL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX cover_idx_k ON cover_idx (k) INCLUDE (payload, flag)",
    );

    let legacy = encode_runtime_payload(&runtime).expect("encode legacy runtime payload");
    let legacy_decoded = decode_runtime_payload(&legacy).expect("decode legacy runtime payload");
    assert_eq!(
        legacy_decoded.catalog.indexes["cover_idx_k"].include_columns,
        vec!["payload".to_string(), "flag".to_string()]
    );

    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest =
        encode_manifest_payload(&runtime, &runtime.persisted_tables).expect("encode manifest");
    let manifest_decoded =
        decode_manifest_payload(&store, &manifest).expect("decode manifest payload");
    assert_eq!(
        manifest_decoded.catalog.indexes["cover_idx_k"].include_columns,
        vec!["payload".to_string(), "flag".to_string()]
    );
}

#[test]
fn manifest_decode_without_index_include_section_defaults_to_empty_include_columns() {
    let mut runtime = EngineRuntime::empty(14);
    execute_sql(
        &mut runtime,
        "CREATE TABLE cover_legacy (id INT64 PRIMARY KEY, k TEXT, payload TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX cover_legacy_idx ON cover_legacy (k) INCLUDE (payload)",
    );
    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest =
        encode_manifest_payload(&runtime, &runtime.persisted_tables).expect("encode manifest");
    let legacy_manifest =
        drop_index_include_columns_section(&manifest).expect("drop include section");
    let decoded =
        decode_manifest_payload(&store, &legacy_manifest).expect("decode legacy manifest");
    assert!(
        decoded.catalog.indexes["cover_legacy_idx"]
            .include_columns
            .is_empty()
    );
}

#[test]
fn schema_entries_round_trip_manifest_and_legacy_payloads() {
    let mut runtime = EngineRuntime::empty(15);
    execute_sql(&mut runtime, "CREATE SCHEMA app");
    execute_sql(&mut runtime, "CREATE SCHEMA IF NOT EXISTS analytics");

    let legacy = encode_runtime_payload(&runtime).expect("encode legacy runtime payload");
    let legacy_decoded = decode_runtime_payload(&legacy).expect("decode legacy runtime payload");
    assert!(legacy_decoded.catalog.schemas.contains_key("app"));
    assert!(legacy_decoded.catalog.schemas.contains_key("analytics"));

    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest =
        encode_manifest_payload(&runtime, &runtime.persisted_tables).expect("encode manifest");
    let manifest_decoded =
        decode_manifest_payload(&store, &manifest).expect("decode manifest payload");
    assert!(manifest_decoded.catalog.schemas.contains_key("app"));
    assert!(manifest_decoded.catalog.schemas.contains_key("analytics"));
}

#[test]
fn manifest_template_patch_updates_next_row_id() {
    let mut runtime = EngineRuntime::empty(10);
    execute_sql(&mut runtime, "CREATE TABLE docs (id INT64 PRIMARY KEY)");
    runtime
        .catalog_mut()
        .tables
        .get_mut("docs")
        .expect("table should exist")
        .next_row_id = 42;
    let store = InMemoryPageStore::new(PAGE_SIZE);

    let first_payload = runtime
        .manifest_payload()
        .expect("build first manifest payload")
        .to_vec();
    let first = decode_manifest_payload(&store, &first_payload).expect("decode first payload");
    assert_eq!(first.catalog.tables["docs"].next_row_id, 42);

    runtime
        .catalog_mut()
        .tables
        .get_mut("docs")
        .expect("table should exist")
        .next_row_id = 99;
    let second_payload = runtime
        .manifest_payload()
        .expect("build second manifest payload")
        .to_vec();
    let second = decode_manifest_payload(&store, &second_payload).expect("decode second payload");
    assert_eq!(second.catalog.tables["docs"].next_row_id, 99);
}

#[test]
fn non_correlated_in_subquery_does_not_capture_outer_scope() {
    let mut runtime = EngineRuntime::empty(11);
    execute_sql(
        &mut runtime,
        "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, grp INT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 1)",
    );

    let statement = parse_sql_statement(
        "SELECT COUNT(*) FROM t WHERE grp IN (SELECT grp FROM t WHERE name = 'a')",
    )
    .expect("parse SQL");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute SQL");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(2)]);
}

#[test]
fn correlated_exists_uses_outer_table_name_when_inner_table_is_aliased() {
    let mut runtime = EngineRuntime::empty(12);
    execute_sql(
        &mut runtime,
        "CREATE TABLE del_artists (Id INT64 PRIMARY KEY, LibraryId INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE del_contributors (Id INT64 PRIMARY KEY, ArtistId INT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO del_artists VALUES (1, 10), (2, 20)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO del_contributors VALUES (1, 1), (2, 2)",
    );

    let delete = parse_sql_statement(
        "DELETE FROM del_contributors WHERE EXISTS (\
             SELECT 1 FROM del_contributors AS c \
             INNER JOIN del_artists AS a ON c.ArtistId = a.Id \
             WHERE a.LibraryId = $1 AND del_contributors.Id = c.Id)",
    )
    .expect("parse delete");
    let result = runtime
        .execute_statement(&delete, &[Value::Int64(10)], PAGE_SIZE)
        .expect("execute delete");
    assert_eq!(result.affected_rows(), 1);

    let count = parse_sql_statement("SELECT COUNT(*) FROM del_contributors").expect("parse count");
    let result = runtime
        .execute_statement(&count, &[], PAGE_SIZE)
        .expect("execute count");
    assert_eq!(result.rows()[0].values(), &[Value::Int64(1)]);
}

#[test]
fn simple_count_star_without_filter_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(16);
    execute_sql(
        &mut runtime,
        "CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    );

    let statement = parse_sql_statement("SELECT COUNT(*) FROM t").expect("parse count");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute count");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
}

#[test]
fn engine_runtime_clone_is_shallow_when_unmutated() {
    let mut runtime = EngineRuntime::empty(17);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE people (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_name_idx ON docs (name)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, name) VALUES (1, 'alpha')",
    );
    execute_sql(
        &mut runtime,
        "CREATE TEMP TABLE temp_docs (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO temp_docs (id, name) VALUES (1, 'temp')",
    );

    let cloned = runtime.clone();

    assert!(Arc::ptr_eq(&runtime.catalog, &cloned.catalog));
    assert!(Arc::ptr_eq(&runtime.tables, &cloned.tables));
    assert!(Arc::ptr_eq(
        &runtime.temp_table_data,
        &cloned.temp_table_data
    ));
    assert!(Arc::ptr_eq(&runtime.indexes, &cloned.indexes));
    assert_eq!(Arc::strong_count(&runtime.catalog), 2);
    assert_eq!(Arc::strong_count(&runtime.tables), 2);
    assert_eq!(Arc::strong_count(&runtime.temp_table_data), 2);
    assert_eq!(Arc::strong_count(&runtime.indexes), 2);
}

#[test]
fn engine_runtime_cow_isolates_mutations() {
    let mut runtime = EngineRuntime::empty(18);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TEMP TABLE temp_docs (id INT64 PRIMARY KEY, name TEXT)",
    );

    let mut cloned = runtime.clone();
    execute_sql(&mut cloned, "CREATE INDEX docs_name_idx ON docs (name)");
    execute_sql(
        &mut cloned,
        "INSERT INTO docs (id, name) VALUES (1, 'alpha')",
    );
    execute_sql(
        &mut cloned,
        "INSERT INTO temp_docs (id, name) VALUES (1, 'temp')",
    );

    assert!(!Arc::ptr_eq(&runtime.catalog, &cloned.catalog));
    assert!(!Arc::ptr_eq(&runtime.tables, &cloned.tables));
    assert!(!Arc::ptr_eq(
        &runtime.temp_table_data,
        &cloned.temp_table_data
    ));
    assert!(!Arc::ptr_eq(&runtime.indexes, &cloned.indexes));
    assert!(!runtime.catalog.indexes.contains_key("docs_name_idx"));
    assert!(cloned.catalog.indexes.contains_key("docs_name_idx"));
    assert!(
        runtime
            .table_data("docs")
            .expect("original table data")
            .rows
            .is_empty()
    );
    assert_eq!(
        cloned
            .table_data("docs")
            .expect("cloned table data")
            .rows
            .len(),
        1
    );
    assert!(
        runtime
            .temp_table_data("temp_docs")
            .expect("original temp table data")
            .rows
            .is_empty()
    );
    assert_eq!(
        cloned
            .temp_table_data("temp_docs")
            .expect("cloned temp table data")
            .rows
            .len(),
        1
    );

    drop(cloned);

    assert_eq!(Arc::strong_count(&runtime.catalog), 1);
    assert_eq!(Arc::strong_count(&runtime.tables), 1);
    assert_eq!(Arc::strong_count(&runtime.temp_table_data), 1);
    assert_eq!(Arc::strong_count(&runtime.indexes), 1);
}

#[test]
fn engine_runtime_autocommit_select_does_not_grow_strong_counts_unboundedly() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE docs (id INT64 PRIMARY KEY, name TEXT)")
        .expect("create table");
    db.execute("INSERT INTO docs (id, name) VALUES (1, 'alpha')")
        .expect("insert row 1");
    db.execute("INSERT INTO docs (id, name) VALUES (2, 'beta')")
        .expect("insert row 2");
    db.execute("INSERT INTO docs (id, name) VALUES (3, 'gamma')")
        .expect("insert row 3");

    for _ in 0..100 {
        let result = db
            .execute("SELECT COUNT(*) FROM docs")
            .expect("execute autocommit select");
        assert_eq!(result.rows()[0].values(), &[Value::Int64(3)]);
    }

    let snapshot = db.debug_engine_snapshot().expect("snapshot runtime");
    assert!(Arc::strong_count(&snapshot.catalog) <= 2);
    assert!(Arc::strong_count(&snapshot.tables) <= 2);
    assert!(Arc::strong_count(&snapshot.indexes) <= 2);
}

#[test]
fn cached_payloads_evicts_at_capacity() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(4);
    let mut runtime = EngineRuntime::from_config(20, &config);

    for key in ["a", "b", "c", "d", "e"] {
        runtime.cache_payload_insert(key.to_string(), Arc::new(vec![key.as_bytes()[0]]));
    }

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    assert_eq!(cache.len(), 4);
    assert!(!cache.contains_key("a"));
    assert!(cache.contains_key("e"));
}

#[test]
fn cached_payloads_lru_promotes_on_access() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(4);
    let mut runtime = EngineRuntime::from_config(21, &config);

    for key in ["a", "b", "c", "d"] {
        runtime.cache_payload_insert(key.to_string(), Arc::new(vec![key.as_bytes()[0]]));
    }
    assert!(runtime.cached_payload("a").is_some());

    runtime.cache_payload_insert("e".to_string(), Arc::new(vec![b'e']));

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    assert!(cache.contains_key("a"));
    assert!(!cache.contains_key("b"));
    assert!(cache.contains_key("e"));
}

#[test]
fn heap_bytes_cached_counter_accurate() {
    let data = TableData::from_rows(vec![
        StoredRow {
            row_id: 1,
            values: vec![
                Value::Int64(1),
                Value::Text("alpha".repeat(32)),
                Value::Blob(vec![0xAA; 128]),
            ],
        },
        StoredRow {
            row_id: 2,
            values: vec![Value::Text("beta".repeat(16)), Value::Bool(true)],
        },
    ]);

    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
    assert!(data.approximate_heap_bytes() > data.rows.len() * std::mem::size_of::<StoredRow>());
}

#[test]
fn heap_bytes_updates_on_mutation() {
    let mut data = TableData::default();
    assert_eq!(data.approximate_heap_bytes(), 0);

    data.push_row(StoredRow {
        row_id: 1,
        values: vec![Value::Int64(1), Value::Text("short".to_string())],
    });
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
    let after_insert = data.approximate_heap_bytes();

    data.replace_value(0, 1, Value::Text("long".repeat(128)))
        .expect("replace text value");
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
    assert!(data.approximate_heap_bytes() > after_insert);

    data.replace_row_values(0, vec![Value::Int64(1), Value::Blob(vec![0xBB; 256])])
        .expect("replace row values");
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());

    data.push_row(StoredRow {
        row_id: 2,
        values: vec![Value::Text("keep".repeat(32))],
    });
    data.retain_rows(|row| row.row_id == 2);
    assert_eq!(data.rows.len(), 1);
    assert_eq!(data.rows[0].row_id, 2);
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());

    let removed = data.remove_row(0);
    assert_eq!(removed.row_id, 2);
    assert_eq!(data.approximate_heap_bytes(), data.compute_heap_bytes());
}

#[test]
fn payload_cache_touch_is_o1() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(512);
    let mut runtime = EngineRuntime::from_config(22, &config);

    for idx in 0..512 {
        let key = format!("k{idx:03}");
        runtime.cache_payload_insert(key, Arc::new(vec![idx as u8]));
    }

    let before: Vec<(String, u64)> = {
        let cache = runtime
            .payload_cache
            .lock()
            .expect("payload cache lock should not be poisoned");
        (0..512)
            .map(|idx| {
                let key = format!("k{idx:03}");
                let touch_gen = cache
                    .last_touch_gen(&key)
                    .expect("inserted cache key should have a touch generation");
                (key, touch_gen)
            })
            .collect()
    };

    assert!(runtime.cached_payload("k000").is_some());

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    for (key, touch_gen) in &before {
        let after_touch_gen = cache
            .last_touch_gen(key)
            .expect("cache key should remain present");
        if key == "k000" {
            assert_ne!(after_touch_gen, *touch_gen);
        } else {
            assert_eq!(after_touch_gen, *touch_gen);
        }
    }
}

#[test]
fn payload_cache_eviction_is_lru() {
    let mut config = DbConfig::default();
    config.set_cached_payloads_max_entries_for_tests(512);
    let mut runtime = EngineRuntime::from_config(23, &config);

    for idx in 0..512 {
        let key = format!("k{idx:03}");
        runtime.cache_payload_insert(key, Arc::new(vec![idx as u8]));
    }
    assert!(runtime.cached_payload("k000").is_some());

    runtime.cache_payload_insert("k512".to_string(), Arc::new(vec![0xFF]));

    let cache = runtime
        .payload_cache
        .lock()
        .expect("payload cache lock should not be poisoned");
    assert_eq!(cache.len(), 512);
    assert!(cache.contains_key("k000"));
    assert!(!cache.contains_key("k001"));
    assert!(cache.contains_key("k512"));
}

#[test]
fn transaction_clone_is_cheap() {
    let mut runtime = EngineRuntime::empty(24);
    for idx in 0..1_000 {
        let table_name = format!("t{idx}");
        runtime
            .persisted_tables_mut()
            .insert(table_name.clone(), PersistedTableState::default());
        runtime.deferred_tables_mut().insert(table_name.clone());
        runtime.dirty_tables_mut().insert(table_name);
    }
    runtime.cache_payload_insert("payload".to_string(), Arc::new(vec![0xAA; 4096]));

    let cloned = runtime.clone();

    assert!(Arc::ptr_eq(
        &runtime.persisted_tables,
        &cloned.persisted_tables
    ));
    assert!(Arc::ptr_eq(
        &runtime.deferred_tables,
        &cloned.deferred_tables
    ));
    assert!(Arc::ptr_eq(&runtime.dirty_tables, &cloned.dirty_tables));
    assert!(Arc::ptr_eq(&runtime.payload_cache, &cloned.payload_cache));
    assert_eq!(Arc::strong_count(&runtime.persisted_tables), 2);
    assert_eq!(Arc::strong_count(&runtime.deferred_tables), 2);
    assert_eq!(Arc::strong_count(&runtime.dirty_tables), 2);

    runtime
        .persisted_tables_mut()
        .insert("new_table".to_string(), PersistedTableState::default());
    assert!(!Arc::ptr_eq(
        &runtime.persisted_tables,
        &cloned.persisted_tables
    ));
    assert!(!cloned.persisted_tables.contains_key("new_table"));
}

#[test]
fn cte_alias_shares_row_storage() {
    let runtime = EngineRuntime::empty(19);
    let original = Dataset::with_rows(
        vec![ColumnBinding::visible(
            Some("cte".to_string()),
            "id".to_string(),
        )],
        (0..1000).map(|id| vec![Value::Int64(id)]).collect(),
    );
    let mut ctes = BTreeMap::new();
    ctes.insert("cte".to_string(), original.clone());

    let aliased = runtime
        .evaluate_from_item_in_scope(
            &FromItem::Table {
                name: "cte".to_string(),
                alias: Some("alias_cte".to_string()),
            },
            &[],
            &ctes,
            &Dataset::empty(),
            &[],
        )
        .expect("resolve aliased cte");

    assert!(Arc::ptr_eq(&original.rows, &aliased.rows));
    assert_eq!(aliased.columns[0].table.as_deref(), Some("alias_cte"));
    assert_eq!(Arc::strong_count(&original.rows), 3);
}

#[test]
fn analyze_collects_table_and_index_stats() {
    let mut runtime = EngineRuntime::empty(12);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (1, 'a@example.com')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (2, 'a@example.com')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (3, 'b@example.com')",
    );

    execute_sql(&mut runtime, "ANALYZE docs");

    assert_eq!(
        runtime.catalog.table_stats.get("docs"),
        Some(&crate::catalog::TableStats { row_count: 3 })
    );
    assert_eq!(
        runtime.catalog.index_stats.get("docs_email_idx"),
        Some(&crate::catalog::IndexStats {
            entry_count: 3,
            distinct_key_count: 2,
        })
    );
}

#[test]
fn manifest_round_trip_preserves_analyze_stats() {
    let mut runtime = EngineRuntime::empty(13);
    execute_sql(
        &mut runtime,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, email TEXT)",
    );
    execute_sql(&mut runtime, "CREATE INDEX docs_email_idx ON docs (email)");
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (1, 'a@example.com')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO docs (id, email) VALUES (2, 'b@example.com')",
    );
    execute_sql(&mut runtime, "ANALYZE");

    let store = InMemoryPageStore::new(PAGE_SIZE);
    let manifest = encode_manifest_payload(&runtime, &runtime.persisted_tables)
        .expect("encode manifest payload");
    let decoded = decode_manifest_payload(&store, &manifest).expect("decode manifest payload");

    assert_eq!(
        decoded.catalog.table_stats.get("docs"),
        Some(&crate::catalog::TableStats { row_count: 2 })
    );
    assert_eq!(
        decoded.catalog.index_stats.get("docs_email_idx"),
        Some(&crate::catalog::IndexStats {
            entry_count: 2,
            distinct_key_count: 2,
        })
    );
}

fn execute_sql(runtime: &mut EngineRuntime, sql: &str) {
    let statement = parse_sql_statement(sql).expect("parse SQL");
    runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute SQL");
}

fn execute_query(runtime: &mut EngineRuntime, sql: &str, params: &[Value]) -> QueryResult {
    let statement = parse_sql_statement(sql).expect("parse query");
    runtime
        .execute_statement(&statement, params, PAGE_SIZE)
        .expect("execute query")
}

fn indexed_join_grouped_count_runtime(child_counts: &[i64]) -> EngineRuntime {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE parents (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE children (id INT64 PRIMARY KEY, parent_id INT64 NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_children_parent ON children (parent_id)",
    );

    let mut child_id = 1_i64;
    for (index, child_count) in child_counts.iter().copied().enumerate() {
        let parent_id = i64::try_from(index + 1).expect("test parent id fits INT64");
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO parents VALUES ({parent_id}, 'parent_{parent_id}')"),
        );
        for _ in 0..child_count {
            execute_sql(
                &mut runtime,
                &format!("INSERT INTO children VALUES ({child_id}, {parent_id})"),
            );
            child_id += 1;
        }
    }
    runtime
}

fn indexed_join_grouped_count_fast_and_generic(
    runtime: &EngineRuntime,
    sql: &str,
    expected_scalar_top_n_limit: Option<usize>,
) -> QueryResult {
    let statement = parse_sql_statement(sql).expect("parse grouped count SQL");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected grouped count query");
    };

    let plan = runtime
        .analyze_indexed_join_grouped_count_query(query, &[])
        .expect("analyze indexed grouped count")
        .expect("query should match indexed grouped count path");
    assert_eq!(
        plan.scalar_count_top_n_limit(),
        expected_scalar_top_n_limit,
        "unexpected scalar count top-N gate for {sql}"
    );

    let generic = super::dataset_to_result(
        runtime
            .evaluate_query(query, &[], &BTreeMap::new())
            .expect("generic grouped count executor"),
    );
    let fast = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("indexed grouped count execution")
        .expect("query should use indexed grouped count path");

    assert_eq!(
        fast.columns(),
        generic.columns(),
        "column mismatch for {sql}"
    );
    assert_eq!(
        fast.rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        generic
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        "row mismatch for {sql}"
    );
    fast
}

fn paged_row_source(rows: Vec<StoredRow>) -> TableRowSource {
    let payload = encode_table_payload(&TableData::from_rows(rows.clone()))
        .expect("encode paged test payload");
    let manifest =
        TablePageManifest::from_payload(Arc::new(payload)).expect("build paged test manifest");
    TableRowSource::Paged(Arc::new(manifest))
}

#[test]
fn general_grouped_group_concat_from_source() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE items (id INT64 PRIMARY KEY, cat TEXT, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO items (id, cat, name) VALUES (1, 'a', 'alpha')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO items (id, cat, name) VALUES (2, 'a', 'aplomb')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO items (id, cat, name) VALUES (3, 'b', 'bravo')",
    );

    let statement = parse_sql_statement(
        "SELECT cat, GROUP_CONCAT(name) AS names FROM items GROUP BY cat ORDER BY cat",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle GROUP_CONCAT");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("a".to_string()),
            Value::Text("alpha,aplomb".to_string())
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Text("b".to_string()),
            Value::Text("bravo".to_string())
        ]
    );
}

#[test]
fn general_grouped_having_with_order_by() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE sales (id INT64 PRIMARY KEY, region TEXT, amount INT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (1, 'east', 10)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (2, 'east', 20)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (3, 'west', 5)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (4, 'north', 15)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO sales (id, region, amount) VALUES (5, 'north', 15)",
    );

    let statement = parse_sql_statement(
        "SELECT region, SUM(amount) AS total FROM sales GROUP BY region \
             HAVING SUM(amount) > 20 ORDER BY total DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle HAVING + ORDER BY");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("east".to_string()), Value::Int64(30)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("north".to_string()), Value::Int64(30)]
    );
}

#[test]
fn general_grouped_order_by_qualified_projected_column_uses_projection_value() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE director_stats (person_id INT64 PRIMARY KEY, films INT64, avg_rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO director_stats (person_id, films, avg_rating) VALUES \
             (1, 2, 6.0), (2, 2, 9.5), (3, 3, 8.0)",
    );

    let statement = parse_sql_statement(
        "SELECT d.person_id, d.films, d.avg_rating \
             FROM director_stats d \
             GROUP BY d.person_id, d.films, d.avg_rating \
             ORDER BY d.avg_rating DESC \
             LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle qualified ORDER BY projection");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(2), Value::Float64(9.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(3), Value::Int64(3), Value::Float64(8.0)]
    );
}

#[test]
fn grouped_cte_order_by_qualified_projected_column_uses_projection_value() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE director_stats (person_id INT64 PRIMARY KEY, films INT64, avg_rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO director_stats (person_id, films, avg_rating) VALUES \
             (1, 2, 6.0), (2, 2, 9.5), (3, 3, 8.0)",
    );

    let statement = parse_sql_statement(
        "WITH top_dirs AS ( \
             SELECT person_id, films, avg_rating FROM director_stats \
         ) \
         SELECT d.person_id, d.films, d.avg_rating \
         FROM top_dirs d \
         GROUP BY d.person_id, d.films, d.avg_rating \
         ORDER BY d.avg_rating DESC \
         LIMIT 2",
    )
    .expect("parse");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Int64(2), Value::Float64(9.5)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(3), Value::Int64(3), Value::Float64(8.0)]
    );
}

#[test]
fn general_grouped_mixed_aggregates() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE metrics (id INT64 PRIMARY KEY, grp TEXT, val INT64)",
    );
    for (id, grp, val) in [(1, "x", 10), (2, "x", 20), (3, "x", 30), (4, "y", 5)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO metrics (id, grp, val) VALUES ({id}, '{grp}', {val})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, COUNT(*) AS cnt, AVG(val) AS avg_val, MIN(val) AS mn, MAX(val) AS mx \
             FROM metrics GROUP BY grp ORDER BY grp",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle mixed aggregates");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("x".to_string()),
            Value::Int64(3),
            Value::Float64(20.0),
            Value::Int64(10),
            Value::Int64(30),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Text("y".to_string()),
            Value::Int64(1),
            Value::Float64(5.0),
            Value::Int64(5),
            Value::Int64(5),
        ]
    );
}

#[test]
fn simple_numeric_aggregate_without_group_streams_rows() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE metrics (id INT64 PRIMARY KEY, val INT64)",
    );
    for (id, val) in [(1, 10), (2, 20), (3, 30)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO metrics (id, val) VALUES ({id}, {val})"),
        );
    }
    execute_sql(
        &mut runtime,
        "INSERT INTO metrics (id, val) VALUES (4, NULL)",
    );
    let rows = runtime
        .table_row_source("metrics")
        .expect("metrics rows")
        .resident_data()
        .rows
        .as_ref()
        .clone();
    runtime
        .replace_table_row_source("metrics", paged_row_source(rows))
        .expect("replace metrics row source");

    let statement =
        parse_sql_statement("SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) FROM metrics")
            .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute")
        .expect("simple numeric aggregate path should handle scalar aggregates");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(4),
            Value::Int64(60),
            Value::Float64(20.0),
            Value::Int64(10),
            Value::Int64(30),
        ]
    );
}

#[test]
fn simple_numeric_aggregate_without_group_returns_empty_group_defaults() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE metrics (id INT64 PRIMARY KEY, val INT64)",
    );

    let statement = parse_sql_statement(
        "SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) \
             FROM metrics WHERE val > 100",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute")
        .expect("simple numeric aggregate path should keep scalar empty-group semantics");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]
    );
}

#[test]
fn simple_scalar_filtered_count_sum_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE orders (id INT64 PRIMARY KEY, user_id INT64, amount FLOAT64)",
    );
    for (id, user_id, amount) in [(1, 7, 1.5), (2, 8, 10.0), (3, 7, 2.25)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO orders (id, user_id, amount) VALUES ({id}, {user_id}, {amount})"),
        );
    }

    let statement =
        parse_sql_statement("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = $1")
            .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[Value::Int64(7)])
        .expect("execute")
        .expect("simple scalar filtered aggregate should stay on fast path");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Float64(3.75)]
    );
}

#[test]
fn indexed_join_grouped_count_uses_child_index_counts() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_artist ON songs (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (3, 'c')",
    );
    for (id, artist_id) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 2)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO songs (id, artist_id, title) VALUES ({id}, {artist_id}, 's')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT a.id, a.name, COUNT(s.id) AS song_count \
             FROM artists a JOIN songs s ON s.artist_id = a.id \
             GROUP BY a.id, a.name ORDER BY song_count DESC, a.id ASC LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert_eq!(
        runtime
            .indexed_join_grouped_count_parent_table_name(query, &[])
            .expect("analyze")
            .expect("indexed grouped count parent table"),
        "artists"
    );
    let result = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("execute")
        .expect("indexed grouped join count path should match this query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(2),
            Value::Text("b".to_string()),
            Value::Int64(3)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Int64(2)
        ]
    );
}

#[test]
fn indexed_join_top10_like_shape_uses_child_index_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE creators (id INT64 PRIMARY KEY, display_name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE assets (id INT64 PRIMARY KEY, creator_id INT64 NOT NULL, label TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_assets_creator ON assets (creator_id)",
    );
    for creator_id in 1_i64..=12 {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO creators (id, display_name) VALUES ({creator_id}, 'creator_{creator_id}')"
            ),
        );
    }

    let mut asset_id = 1_i64;
    for creator_id in 1_i64..=12 {
        for _ in 0_i64..(13 - creator_id) {
            execute_sql(
                &mut runtime,
                &format!(
                    "INSERT INTO assets (id, creator_id, label) \
                     VALUES ({asset_id}, {creator_id}, 'asset')"
                ),
            );
            asset_id += 1;
        }
    }

    let statement = parse_sql_statement(
        "SELECT c.id, c.display_name, COUNT(a.id) AS asset_count \
             FROM creators c JOIN assets a ON a.creator_id = c.id \
             GROUP BY c.id, c.display_name \
             ORDER BY asset_count DESC, c.id ASC \
             LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert_eq!(
        runtime
            .indexed_join_grouped_count_parent_table_name(query, &[])
            .expect("analyze")
            .expect("indexed grouped count parent table"),
        "creators"
    );
    let result = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("execute")
        .expect("indexed grouped join count path should match this shape");

    let expected = (1_i64..=10)
        .map(|creator_id| {
            vec![
                Value::Int64(creator_id),
                Value::Text(format!("creator_{creator_id}")),
                Value::Int64(13 - creator_id),
            ]
        })
        .collect::<Vec<_>>();

    assert_eq!(result.rows().len(), 10);
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn indexed_join_top10_like_shape_with_album_table_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE collections (id INT64 PRIMARY KEY, title TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE tracks (id INT64 PRIMARY KEY, collection_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_tracks_collection ON tracks (collection_id)",
    );
    for collection_id in 1_i64..=11 {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO collections (id, title) VALUES ({collection_id}, 'collection_{collection_id}')"
            ),
        );
    }

    let mut track_id = 1_i64;
    for collection_id in 1_i64..=11 {
        for _ in 0_i64..(12 - collection_id) {
            execute_sql(
                &mut runtime,
                &format!(
                    "INSERT INTO tracks (id, collection_id, title) \
                     VALUES ({track_id}, {collection_id}, 'track')"
                ),
            );
            track_id += 1;
        }
    }

    let statement = parse_sql_statement(
        "SELECT c.id, c.title, COUNT(t.id) AS track_count \
             FROM collections c JOIN tracks t ON t.collection_id = c.id \
             GROUP BY c.id, c.title \
             ORDER BY track_count DESC, c.id ASC \
             LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert_eq!(
        runtime
            .indexed_join_grouped_count_parent_table_name(query, &[])
            .expect("analyze")
            .expect("indexed grouped count parent table"),
        "collections"
    );
    let result = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("execute")
        .expect("indexed grouped join count path should match this shape");

    let expected = (1_i64..=10)
        .map(|collection_id| {
            vec![
                Value::Int64(collection_id),
                Value::Text(format!("collection_{collection_id}")),
                Value::Int64(12 - collection_id),
            ]
        })
        .collect::<Vec<_>>();

    assert_eq!(result.rows().len(), 10);
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_matches_generic_above_limit() {
    let runtime = indexed_join_grouped_count_runtime(&[2, 8, 4, 7, 3, 6]);
    let result = indexed_join_grouped_count_fast_and_generic(
        &runtime,
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 3",
        Some(3),
    );

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(2), Value::Int64(4), Value::Int64(6)]
    );
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_preserves_cutoff_ties() {
    let runtime = indexed_join_grouped_count_runtime(&[5, 4, 4, 4, 3]);
    let result = indexed_join_grouped_count_fast_and_generic(
        &runtime,
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 2",
        Some(2),
    );

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(1), Value::Int64(2)],
        "a count tied with the cutoff must not displace the earlier candidate"
    );
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_handles_limit_zero() {
    let runtime = indexed_join_grouped_count_runtime(&[3, 2, 1]);
    let result = indexed_join_grouped_count_fast_and_generic(
        &runtime,
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 0",
        Some(0),
    );

    assert!(result.rows().is_empty());
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_rejects_other_order_shapes() {
    let runtime = indexed_join_grouped_count_runtime(&[5, 4, 4, 2]);
    for sql in [
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count ASC LIMIT 2",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC, p.id ASC LIMIT 2",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count COLLATE NOCASE DESC LIMIT 2",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 2 OFFSET 1",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC",
    ] {
        indexed_join_grouped_count_fast_and_generic(&runtime, sql, None);
    }
}

#[test]
fn simple_grouped_count_top_n_with_offset_bounds_rows() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, artist_id INT64, title TEXT)",
    );
    let mut song_id = 1_i64;
    for artist_id in 1_i64..=8 {
        for _ in 0_i64..(9 - artist_id) {
            execute_sql(
                &mut runtime,
                &format!(
                    "INSERT INTO songs (id, artist_id, title) VALUES ({song_id}, {artist_id}, 't')"
                ),
            );
            song_id += 1;
        }
    }

    let statement = parse_sql_statement(
        "SELECT artist_id, COUNT(*) AS song_count \
         FROM songs \
         GROUP BY artist_id \
         HAVING COUNT(*) >= 3 \
         ORDER BY song_count DESC \
         LIMIT 5 OFFSET 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute")
        .expect("simple grouped count top-N should stay on fast path");

    let expected = vec![
        vec![Value::Int64(2), Value::Int64(7)],
        vec![Value::Int64(3), Value::Int64(6)],
        vec![Value::Int64(4), Value::Int64(5)],
        vec![Value::Int64(5), Value::Int64(4)],
        vec![Value::Int64(6), Value::Int64(3)],
    ];

    assert_eq!(result.rows().len(), 5);
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn indexed_inner_join_aggregate_counts_distinct_child_values() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE people (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE roles (id INT64 PRIMARY KEY, person_id INT64 NOT NULL, movie_id INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_roles_person ON roles (person_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO people (id, name) VALUES (1, 'Ada'), (2, 'Bea'), (3, 'Cid')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO roles (id, person_id, movie_id) VALUES \
             (1, 1, 10), (2, 1, 10), (3, 1, 11), (4, 2, 12), (5, 2, NULL)",
    );

    let statement = parse_sql_statement(
        "SELECT p.id, p.name, COUNT(DISTINCT r.movie_id) AS films, COUNT(*) AS roles \
             FROM people p JOIN roles r ON r.person_id = p.id \
             GROUP BY p.id, p.name ORDER BY films DESC, p.id LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_left_join_aggregate_query(query, &[])
        .expect("execute")
        .expect("indexed join aggregate path should handle inner COUNT DISTINCT query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("Ada".to_string()),
            Value::Int64(2),
            Value::Int64(3),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(2),
            Value::Text("Bea".to_string()),
            Value::Int64(1),
            Value::Int64(2),
        ]
    );
}

#[test]
fn indexed_three_table_genre_popularity_aggregate_uses_bridge_index() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE genres (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL, rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE movie_genres (movie_id INT64 NOT NULL, genre_id INT64 NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_mgenres_genre ON movie_genres (genre_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO genres (id, name) VALUES (1, 'Action'), (2, 'Drama'), (3, 'Noir')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title, rating) VALUES \
             (10, 'A', 8.0), (20, 'B', 6.0), (30, 'C', 9.0)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movie_genres (movie_id, genre_id) VALUES \
             (10, 1), (20, 1), (30, 2), (999, 2)",
    );

    let statement = parse_sql_statement(
        "SELECT g.name, COUNT(*) AS movie_count, AVG(m.rating) AS avg_rating \
             FROM genres g \
             JOIN movie_genres mg ON mg.genre_id = g.id \
             JOIN movies m ON m.id = mg.movie_id \
             GROUP BY g.name \
             ORDER BY movie_count DESC, g.name",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_three_table_genre_popularity_query(query, &[])
        .expect("execute")
        .expect("genre popularity fast path should match this query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("Action".to_string()),
            Value::Int64(2),
            Value::Float64(7.0),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Text("Drama".to_string()),
            Value::Int64(1),
            Value::Float64(9.0),
        ]
    );
}

#[test]
fn showdown_directors_cte_fast_path_aggregates_without_materialized_rejoin() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL, rating FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE roles (id INT64 PRIMARY KEY, movie_id INT64 NOT NULL, person_id INT64 NOT NULL, job TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title, rating) VALUES \
             (1, 'A', 8.0), (2, 'B', 10.0), (3, 'C', 6.0), (4, 'D', 9.0)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO roles (id, movie_id, person_id, job) VALUES \
             (1, 1, 7, 'Director'), \
             (2, 2, 7, 'Director'), \
             (3, 3, 8, 'Director'), \
             (4, 4, 8, 'Director'), \
             (5, 1, 9, 'Director'), \
             (6, 2, 10, 'Actor')",
    );

    let statement = parse_sql_statement(
        "WITH directed AS ( \
             SELECT r.person_id, r.movie_id, m.title, m.rating \
             FROM roles r \
             JOIN movies m ON m.id = r.movie_id \
             WHERE r.job = 'Director' \
         ), \
         top_dirs AS ( \
             SELECT person_id, COUNT(*) AS films, AVG(rating) AS avg_rating \
             FROM directed \
             GROUP BY person_id \
             HAVING COUNT(*) >= 2 \
         ) \
         SELECT d.person_id, d.films, d.avg_rating, \
                STRING_AGG(dir.title, ', ') AS titles \
         FROM top_dirs d \
         JOIN directed dir ON dir.person_id = d.person_id \
         GROUP BY d.person_id, d.films, d.avg_rating \
         ORDER BY d.avg_rating DESC \
         LIMIT 20",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_showdown_directors_cte_query(query, &[])
        .expect("execute")
        .expect("directors CTE fast path should recognize the benchmark shape");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(7),
            Value::Int64(2),
            Value::Float64(9.0),
            Value::Text("A, B".to_string()),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(8),
            Value::Int64(2),
            Value::Float64(7.5),
            Value::Text("C, D".to_string()),
        ]
    );
}

#[test]
fn indexed_join_grouped_count_rejects_nullable_count_column() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_artist ON songs (artist_id)",
    );

    let statement = parse_sql_statement(
        "SELECT a.id, COUNT(s.title) AS titled_songs \
             FROM artists a JOIN songs s ON s.artist_id = a.id \
             GROUP BY a.id ORDER BY titled_songs DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert!(
        runtime
            .try_execute_indexed_join_grouped_count_query(query, &[])
            .expect("analyze")
            .is_none(),
        "nullable COUNT(child.column) must keep general SQL semantics"
    );
}

#[test]
fn indexed_join_limit_projection_stops_after_limit() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')",
    );

    let statement = parse_sql_statement(
        "SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_indexed_join_limit_projection_query(query, &[])
        .expect("execute")
        .expect("indexed join limit projection path should match this query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s1".to_string()),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s2".to_string()),
        ]
    );
}

#[test]
fn indexed_join_projection_orders_three_table_chain_without_limit() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')",
    );

    let statement = parse_sql_statement(
        "SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id \
             ORDER BY a.id, s.title DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_three_table_indexed_join_projection_query(query, &[])
        .expect("execute")
        .expect("indexed join ordered projection path should match this query");

    let actual = result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            vec![
                Value::Int64(1),
                Value::Text("a".to_string()),
                Value::Text("a1".to_string()),
                Value::Text("s2".to_string()),
            ],
            vec![
                Value::Int64(1),
                Value::Text("a".to_string()),
                Value::Text("a1".to_string()),
                Value::Text("s1".to_string()),
            ],
            vec![
                Value::Int64(2),
                Value::Text("b".to_string()),
                Value::Text("b1".to_string()),
                Value::Text("s3".to_string()),
            ],
        ]
    );
}

#[test]
fn view_projection_limit_pushes_into_indexed_join_chain() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "CREATE VIEW v_artist_songs AS \
             SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id",
    );

    let statement = parse_sql_statement(
        "SELECT artist_id, artist_name, album_title, song_title FROM v_artist_songs LIMIT 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_view_projection_limit_query(query, &[])
        .expect("execute")
        .expect("view projection limit path should match this query");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s1".to_string()),
        ]
    );
}

#[test]
fn paged_row_storage_deferred_view_filter_projection_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-deferred-view-filter-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        persistent_pk_index: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
            "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create albums");
        db.execute(
            "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create songs");
        db.execute("CREATE INDEX idx_albums_artist ON albums (artist_id)")
            .expect("create albums artist index");
        db.execute("CREATE INDEX idx_songs_album ON songs (album_id)")
            .expect("create songs album index");
        db.execute(
            "CREATE VIEW v_artist_songs AS \
                 SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                        s.title AS song_title \
                 FROM artists a JOIN albums al ON al.artist_id = a.id \
                 JOIN songs s ON s.album_id = al.id",
        )
        .expect("create view");
        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist 1");
        db.execute("INSERT INTO artists (id, name) VALUES (2, 'b')")
            .expect("insert artist 2");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')")
            .expect("insert album 1");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')")
            .expect("insert album 2");
        db.execute("INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')")
            .expect("insert song 1");
        db.execute("INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')")
            .expect("insert song 2");
        db.execute("INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')")
            .expect("insert song 3");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before query");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected deferred view tables to start unloaded, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":3"),
        "expected all view base tables to remain deferred at reopen, got: {json_before}"
    );

    let result = db
        .execute_with_params(
            "SELECT album_title, song_title FROM v_artist_songs WHERE artist_id = $1",
            &[Value::Int64(1)],
        )
        .expect("view filter projection query");

    assert_eq!(
        result.columns(),
        &["album_title".to_string(), "song_title".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a1".to_string()), Value::Text("s1".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("a1".to_string()), Value::Text("s2".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected deferred view filter projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected deferred view filter projection to leave base tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_deferred_view_projection_limit_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-deferred-view-projection-limit.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        persistent_pk_index: true,
        ..DbConfig::default()
    };
    let target_song_rows: i64 = DEFERRED_VIEW_LIMIT_MIN_PERSISTED_ROWS as i64 + 1;

    let mut song_values = String::new();
    for song_id in 1..=target_song_rows {
        if !song_values.is_empty() {
            song_values.push(',');
        }
        song_values.push_str(&format!("({song_id}, 10, 'song_{song_id:05}')"));
    }

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
            "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create albums");
        db.execute(
            "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create songs");
        db.execute("CREATE INDEX idx_albums_artist ON albums (artist_id)")
            .expect("create albums artist index");
        db.execute("CREATE INDEX idx_songs_album ON songs (album_id)")
            .expect("create songs album index");
        db.execute(
            "CREATE VIEW v_artist_songs AS \
                 SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                        s.id AS song_id, s.title AS song_title \
                 FROM artists a JOIN albums al ON al.artist_id = a.id \
                 JOIN songs s ON s.album_id = al.id",
        )
        .expect("create view");
        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')")
            .expect("insert album");
        db.execute(&format!(
            "INSERT INTO songs (id, album_id, title) VALUES {song_values}"
        ))
        .expect("insert songs");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before query");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected deferred view tables to start unloaded, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":3"),
        "expected view base tables to start deferred, got: {json_before}"
    );

    let result = db
        .execute_with_params(
            "SELECT artist_id, artist_name, album_title, song_id, song_title FROM v_artist_songs LIMIT 1000",
            &[],
        )
        .expect("view projection limit query");

    assert_eq!(
        result.rows().len(),
        1000,
        "expected 1000 rows from limited query"
    );
    assert_eq!(
        result.columns(),
        &[
            "artist_id".to_string(),
            "artist_name".to_string(),
            "album_title".to_string(),
            "song_id".to_string(),
            "song_title".to_string()
        ]
    );

    let mut seen_song_ids = std::collections::HashSet::new();
    for row in result.rows() {
        let Value::Int64(song_id) = row.values()[3] else {
            panic!("expected int64 song_id in result")
        };
        assert!((1..=target_song_rows).contains(&song_id));
        assert!(seen_song_ids.insert(song_id));
    }

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected deferred view projection limit to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected deferred view projection limit to leave base tables deferred, got: {json_after}"
    );
}

#[test]
fn view_filter_pushdown_can_prefilter_rowid_alias_join_chain() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE VIEW artist_songs AS
         SELECT a.id AS artist_id, a.name AS artist_name,
                al.title AS album_title, s.title AS song_title
         FROM artists a
         JOIN albums al ON al.artist_id = a.id
         JOIN songs s ON s.album_id = al.id",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')",
    );

    let statement = parse_sql_statement(
        "SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id \
             WHERE a.id = $1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select");
    };

    let dataset = runtime
        .try_indexed_prefiltered_inner_join_tree(select, &[Value::Int64(1)], &BTreeMap::new())
        .expect("execute")
        .expect("rowid-filtered view join chain should stay on the prefiltered fast path");

    assert_eq!(dataset.rows.len(), 2);
    assert!(
        dataset
            .rows
            .iter()
            .all(|row| row.first() == Some(&Value::Int64(1)))
    );

    let result = runtime
        .try_execute_resident_simple_row_id_projection(
            "artist_songs",
            &["album_title", "song_title"],
            "artist_id",
            1,
        )
        .expect("execute resident view projection")
        .expect("fully resident indexed view should use the observed-current path");
    assert_eq!(
        result.columns(),
        &["album_title".to_string(), "song_title".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a1".to_string()), Value::Text("s1".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("a1".to_string()), Value::Text("s2".to_string())]
    );

    redefer_runtime_table_with_verified_payload_for_test(&mut runtime, "artists", 100, 200);
    redefer_runtime_table_with_verified_payload_for_test(&mut runtime, "albums", 300, 400);
    redefer_runtime_table_with_verified_payload_for_test(&mut runtime, "songs", 500, 600);

    runtime.dirty_tables_mut().insert("artists".to_string());
    assert!(
        runtime
            .try_execute_resident_simple_row_id_projection("artists", &["id", "name"], "id", 1)
            .expect("reject stale table cache")
            .is_none()
    );
    assert!(
        runtime
            .try_execute_resident_simple_row_id_projection(
                "artist_songs",
                &["album_title", "song_title"],
                "artist_id",
                1,
            )
            .expect("reject view cache with dirty base table")
            .is_none()
    );
    runtime.dirty_tables_mut().remove("artists");

    let artist = runtime
        .try_execute_resident_simple_row_id_projection("artists", &["id", "name"], "id", 1)
        .expect("execute observed-current cached table projection")
        .expect("verified deferred payload should answer row-id lookup");
    assert_eq!(
        artist.rows()[0].values(),
        &[Value::Int64(1), Value::Text("a".to_string())]
    );

    let cached_view = runtime
        .try_execute_resident_simple_row_id_projection(
            "artist_songs",
            &["album_title", "song_title"],
            "artist_id",
            1,
        )
        .expect("execute observed-current cached view projection")
        .expect("verified deferred payloads should answer indexed view lookup");
    assert_eq!(cached_view.rows(), result.rows());

    runtime
        .deferred_paged_row_locator_caches_mut()
        .remove("songs");
    assert!(
        runtime
            .try_execute_resident_simple_row_id_projection(
                "artist_songs",
                &["album_title", "song_title"],
                "artist_id",
                1,
            )
            .expect("fall back when a view source has no verified cache")
            .is_none()
    );
}

#[test]
fn rowid_range_projection_allows_order_by_unprojected_key() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    for id in 0..5 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO users (id, name) VALUES ({id}, 'u{id}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY id LIMIT $3",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_filtered_projection_query(
            query,
            &[Value::Int64(1), Value::Int64(4), Value::Int64(2)],
        )
        .expect("execute")
        .expect("rowid range projection path should handle ORDER BY id outside projection");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Text("u1".to_string())]);
    assert_eq!(result.rows()[1].values(), &[Value::Text("u2".to_string())]);
}

#[test]
fn general_grouped_paged_row_source() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE paged_grp (id INT64 PRIMARY KEY, category TEXT, value INT64)",
    );

    let rows: Vec<StoredRow> = vec![
        StoredRow {
            row_id: 1,
            values: vec![
                Value::Int64(1),
                Value::Text("a".to_string()),
                Value::Int64(10),
            ],
        },
        StoredRow {
            row_id: 2,
            values: vec![
                Value::Int64(2),
                Value::Text("a".to_string()),
                Value::Int64(20),
            ],
        },
        StoredRow {
            row_id: 3,
            values: vec![
                Value::Int64(3),
                Value::Text("b".to_string()),
                Value::Int64(30),
            ],
        },
    ];
    runtime
        .tables_mut()
        .insert("paged_grp".to_string(), paged_row_source(rows));

    let statement = parse_sql_statement(
        "SELECT category, SUM(value) AS total FROM paged_grp GROUP BY category ORDER BY category",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle paged row source");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a".to_string()), Value::Int64(30)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("b".to_string()), Value::Int64(30)]
    );
}

#[test]
fn general_grouped_with_limit_offset() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE lo_data (id INT64 PRIMARY KEY, grp TEXT, val INT64)",
    );
    for (id, grp, val) in [(1, "a", 1), (2, "b", 2), (3, "c", 3), (4, "d", 4)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO lo_data (id, grp, val) VALUES ({id}, '{grp}', {val})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(val) AS total FROM lo_data GROUP BY grp ORDER BY grp LIMIT 2 OFFSET 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle LIMIT/OFFSET");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("b".to_string()), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("c".to_string()), Value::Int64(3)]
    );
}

#[test]
fn general_grouped_distinct() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE dist_data (id INT64 PRIMARY KEY, grp TEXT, val INT64)",
    );
    for (id, grp, val) in [(1, "a", 10), (2, "a", 5), (3, "a", 5), (4, "b", 20)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO dist_data (id, grp, val) VALUES ({id}, '{grp}', {val})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT DISTINCT grp, SUM(val) AS total FROM dist_data GROUP BY grp, val ORDER BY grp",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle DISTINCT");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a".to_string()), Value::Int64(10)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("b".to_string()), Value::Int64(20)]
    );
}
