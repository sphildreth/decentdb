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

    // Expression ORDER BY (COALESCE) is not representable by the simple
    // projection-order plan, so the fast path declines and the generic
    // evaluator must produce the same rows.
    let result = match runtime
        .try_execute_simple_indexed_join_projection_query(query, &[])
        .expect("execute hashed full join")
    {
        Some(result) => result,
        None => super::dataset_to_result(
            runtime
                .evaluate_query(query, &[], &BTreeMap::new())
                .expect("generic hashed full join"),
        ),
    };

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

