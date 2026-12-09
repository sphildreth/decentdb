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

