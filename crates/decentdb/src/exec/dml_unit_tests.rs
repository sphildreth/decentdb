//! Unit tests for exec/dml helpers to increase coverage.

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use super::super::*;
    use crate::exec::dml::{PreparedInsertValueSource, PreparedSimpleInsert};
    use crate::sql::ast::Statement;
    use crate::sql::parser::parse_sql_statement;

    fn paged_row_source(rows: Vec<StoredRow>) -> TableRowSource {
        let payload = super::super::encode_table_payload(&crate::exec::TableData::from_rows(rows))
            .expect("encode paged test payload");
        let manifest = super::super::TablePageManifest::from_payload(Arc::new(payload))
            .expect("build paged test manifest");
        TableRowSource::Paged(Arc::new(manifest))
    }

    #[test]
    fn prepare_simple_insert_success() {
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
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "name".to_string(),
                    column_type: crate::catalog::ColumnType::Text,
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
            foreign_keys: vec![],
            primary_key_columns: vec![],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t".to_string(), table);

        let stmt = parse_sql_statement("INSERT INTO t (id, name) VALUES (1, 'x')").unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let result = runtime.prepare_simple_insert(&insert);
        assert!(result.is_ok());
        let prepared = result.unwrap();
        assert!(prepared.is_some());
    }

    #[test]
    fn prepare_simple_insert_caches_hot_path_metadata() {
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
                    name: "name".to_string(),
                    column_type: crate::catalog::ColumnType::Text,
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
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t".to_string(), table);

        let stmt = parse_sql_statement("INSERT INTO t (id, name) VALUES ($1, $2)").unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare")
            .expect("prepared insert");
        assert_eq!(
            prepared.direct_positional_param_count,
            Some(2),
            "all value sources should be direct positional"
        );
        assert!(prepared.has_auto_increment);
    }

    #[test]
    fn prepare_simple_insert_accepts_casted_uuid_positional_param() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "movies".to_string(),
            crate::catalog::TableSchema {
                name: "movies".to_string(),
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
                        name: "external_id".to_string(),
                        column_type: crate::catalog::ColumnType::Uuid,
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
                next_row_id: 1,
                pk_index_root: None,
            },
        );
        runtime.tables_mut().insert(
            "movies".to_string(),
            TableRowSource::Resident(Arc::new(TableData::from_rows(Vec::new()))),
        );

        let stmt = parse_sql_statement(
            "INSERT INTO movies (id, external_id) VALUES ($1, CAST($2 AS UUID))",
        )
        .expect("parse insert");
        let Statement::Insert(insert) = stmt else {
            panic!("expected insert");
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("simple insert");
        assert_eq!(prepared.direct_positional_param_count, Some(2));
        assert!(matches!(
            &prepared.value_sources[1],
            PreparedInsertValueSource::Cast {
                target_type: crate::catalog::ColumnType::Uuid,
                ..
            }
        ));

        runtime
            .execute_prepared_simple_insert(
                &prepared,
                &[
                    Value::Int64(1),
                    Value::Text("550e8400-e29b-41d4-a716-446655440002".to_string()),
                ],
                4096,
            )
            .expect("execute casted insert");
        let stored = runtime.table_data("movies").expect("table data");
        assert_eq!(stored.rows.len(), 1);
        assert!(matches!(stored.rows[0].values[1], Value::Uuid(_)));
    }

    #[test]
    fn prepare_simple_insert_mismatched_values_error() {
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
        runtime.catalog_mut().tables.insert("t".to_string(), table);

        let stmt = parse_sql_statement("INSERT INTO t (id) VALUES (1, 2)").unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let result = runtime.prepare_simple_insert(&insert);
        assert!(result.is_err());
    }

    #[test]
    fn prepare_simple_insert_unknown_column_error() {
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
        runtime.catalog_mut().tables.insert("t".to_string(), table);
        let stmt = parse_sql_statement("INSERT INTO t (unknown) VALUES (1)").unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let result = runtime.prepare_simple_insert(&insert);
        assert!(result.is_err());
    }

    #[test]
    fn prepared_simple_insert_direct_params_update_explicit_auto_row_id() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "t".to_string(),
            crate::catalog::TableSchema {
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
                        name: "name".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
                next_row_id: 1,
                pk_index_root: None,
            },
        );
        runtime.tables_mut().insert(
            "t".to_string(),
            TableRowSource::Resident(Arc::new(TableData::from_rows(Vec::new()))),
        );

        let stmt =
            parse_sql_statement("INSERT INTO t (id, name) VALUES ($1, $2)").expect("parse insert");
        let Statement::Insert(insert) = stmt else {
            panic!("expected insert");
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("simple insert");
        assert_eq!(prepared.direct_positional_param_count, Some(2));
        assert!(prepared.has_auto_increment);

        runtime
            .execute_prepared_simple_insert(
                &prepared,
                &[Value::Int64(42), Value::Text("explicit".to_string())],
                4096,
            )
            .expect("execute explicit insert");
        runtime
            .execute_prepared_simple_insert(
                &prepared,
                &[Value::Null, Value::Text("default".to_string())],
                4096,
            )
            .expect("execute default insert");

        assert_eq!(
            runtime
                .catalog
                .tables
                .get("t")
                .expect("table schema")
                .next_row_id,
            44
        );
        let rows = &runtime.table_data("t").expect("table data").rows;
        assert_eq!(rows[0].row_id, 42);
        assert_eq!(rows[0].values[0], Value::Int64(42));
        assert_eq!(rows[1].row_id, 43);
        assert_eq!(rows[1].values[0], Value::Int64(43));
    }

    #[test]
    fn insert_and_update_returning_project_direct_columns() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "movies".to_string(),
            crate::catalog::TableSchema {
                name: "movies".to_string(),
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
                        name: "title".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
                        name: "rating".to_string(),
                        column_type: crate::catalog::ColumnType::Float64,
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
                next_row_id: 1,
                pk_index_root: None,
            },
        );
        runtime.tables_mut().insert(
            "movies".to_string(),
            TableRowSource::Resident(Arc::new(TableData::from_rows(Vec::new()))),
        );

        let insert = parse_sql_statement(
            "INSERT INTO movies (id, title, rating) VALUES (1, 'RETURNING Test', 3.5) RETURNING id, title",
        )
        .expect("parse insert returning");
        let insert_result = runtime
            .execute_statement(&insert, &[], 4096)
            .expect("execute insert returning");
        assert_eq!(
            insert_result.columns(),
            &["id".to_string(), "title".to_string()]
        );
        assert_eq!(
            insert_result.rows()[0].values(),
            &[Value::Int64(1), Value::Text("RETURNING Test".to_string())]
        );

        let update = parse_sql_statement(
            "UPDATE movies SET rating = rating + 0.5 WHERE id = 1 RETURNING id, rating",
        )
        .expect("parse update returning");
        let update_result = runtime
            .execute_statement(&update, &[], 4096)
            .expect("execute update returning");
        assert_eq!(
            update_result.columns(),
            &["id".to_string(), "rating".to_string()]
        );
        assert_eq!(
            update_result.rows()[0].values(),
            &[Value::Int64(1), Value::Float64(4.0)]
        );
        assert_eq!(
            runtime.table_data("movies").expect("table data").rows[0].values[2],
            Value::Float64(4.0)
        );
    }

    #[test]
    fn update_returning_arithmetic_noop_returns_expected_rows() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "movies".to_string(),
            crate::catalog::TableSchema {
                name: "movies".to_string(),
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
                        primary_key: false,
                        unique: false,
                        auto_increment: false,
                        checks: vec![],
                        foreign_key: None,
                    },
                    crate::catalog::ColumnSchema {
                        name: "title".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
                        name: "rating".to_string(),
                        column_type: crate::catalog::ColumnType::Float64,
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
                next_row_id: 1,
                pk_index_root: None,
            },
        );
        runtime.tables_mut().insert(
            "movies".to_string(),
            TableRowSource::Resident(Arc::new(TableData::from_rows(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![
                        Value::Int64(1),
                        Value::Text("A".to_string()),
                        Value::Float64(0.5),
                    ],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![
                        Value::Int64(2),
                        Value::Text("B".to_string()),
                        Value::Float64(1.5),
                    ],
                },
                StoredRow {
                    row_id: 3,
                    values: vec![
                        Value::Int64(3),
                        Value::Text("C".to_string()),
                        Value::Float64(2.5),
                    ],
                },
            ]))),
        );
        runtime.mark_table_dirty("movies");

        let update = parse_sql_statement(
            "UPDATE movies SET rating = rating + 0.0 WHERE id <= 3 RETURNING id, rating",
        )
        .expect("parse update returning");
        let update_result = runtime
            .execute_statement(&update, &[], 4096)
            .expect("execute update returning");
        assert_eq!(
            update_result.columns(),
            &["id".to_string(), "rating".to_string()]
        );
        assert_eq!(update_result.rows().len(), 3);
        assert_eq!(
            update_result.rows()[0].values(),
            &[Value::Int64(1), Value::Float64(0.5)]
        );
        assert_eq!(
            update_result.rows()[1].values(),
            &[Value::Int64(2), Value::Float64(1.5)]
        );
        assert_eq!(
            update_result.rows()[2].values(),
            &[Value::Int64(3), Value::Float64(2.5)]
        );
    }

    #[test]
    fn update_returning_arithmetic_restore_clears_resident_dirty_delta() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "movies".to_string(),
            crate::catalog::TableSchema {
                name: "movies".to_string(),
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
                        name: "rating".to_string(),
                        column_type: crate::catalog::ColumnType::Float64,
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
                next_row_id: 1,
                pk_index_root: None,
            },
        );
        runtime.tables_mut().insert(
            "movies".to_string(),
            TableRowSource::Resident(Arc::new(TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1), Value::Float64(9.0)],
            }]))),
        );

        let update = parse_sql_statement(
            "UPDATE movies SET rating = rating + 1.0 WHERE id = 1 RETURNING id, rating",
        )
        .expect("parse update returning");
        let update_result = runtime
            .execute_statement(&update, &[], 4096)
            .expect("execute update returning");
        assert_eq!(
            update_result.rows()[0].values(),
            &[Value::Int64(1), Value::Float64(10.0)]
        );
        assert!(runtime.dirty_tables.contains("movies"));
        assert!(runtime.paged_mutations.contains_key("movies"));

        let revert = parse_sql_statement("UPDATE movies SET rating = rating - 1.0 WHERE id = 1")
            .expect("parse update revert");
        let revert_result = runtime
            .execute_statement(&revert, &[], 4096)
            .expect("execute update revert");
        assert_eq!(revert_result.rows().len(), 0);
        assert_eq!(
            runtime.table_data("movies").unwrap().rows[0].values[1],
            Value::Float64(9.0)
        );
        assert!(!runtime.dirty_tables.contains("movies"));
        assert!(!runtime.paged_mutations.contains_key("movies"));
    }

    #[test]
    fn recursive_integer_series_cte_returns_expected_rows() {
        let mut runtime = EngineRuntime::empty(1);
        let statement = parse_sql_statement(
            "
            WITH RECURSIVE series(n) AS (
                SELECT 1
                UNION ALL
                SELECT n + 1 FROM series WHERE n < 100
            )
            SELECT n FROM series
            ",
        )
        .expect("parse recursive series CTE");
        let result = runtime
            .execute_statement(&statement, &[], 4096)
            .expect("execute recursive series CTE");
        assert_eq!(result.columns(), &["n".to_string()]);
        assert_eq!(result.rows().len(), 100);
        assert_eq!(result.rows()[0].values(), &[Value::Int64(1)]);
        assert_eq!(result.rows()[99].values(), &[Value::Int64(100)]);
    }

    #[test]
    fn resident_prepared_simple_insert_keeps_table_data_arc_stable() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "t".to_string(),
            crate::catalog::TableSchema {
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
                        primary_key: false,
                        unique: false,
                        auto_increment: false,
                        checks: vec![],
                        foreign_key: None,
                    },
                    crate::catalog::ColumnSchema {
                        name: "name".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
                primary_key_columns: vec![],
                next_row_id: 1,
                pk_index_root: None,
            },
        );
        runtime.tables_mut().insert(
            "t".to_string(),
            TableRowSource::Resident(Arc::new(TableData::from_rows(Vec::new()))),
        );

        let stmt =
            parse_sql_statement("INSERT INTO t (id, name) VALUES ($1, $2)").expect("parse insert");
        let Statement::Insert(insert) = stmt else {
            panic!("expected insert");
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("simple insert");

        let resident_ptr_before = match runtime.table_row_source("t") {
            Some(TableRowSource::Resident(data)) => Arc::as_ptr(data),
            other => panic!("expected resident row source, got {other:?}"),
        };

        runtime
            .execute_prepared_simple_insert(
                &prepared,
                &[Value::Int64(1), Value::Text("a".to_string())],
                4096,
            )
            .expect("execute first insert");
        runtime
            .execute_prepared_simple_insert(
                &prepared,
                &[Value::Int64(2), Value::Text("b".to_string())],
                4096,
            )
            .expect("execute second insert");

        let resident_ptr_after = match runtime.table_row_source("t") {
            Some(TableRowSource::Resident(data)) => Arc::as_ptr(data),
            other => panic!("expected resident row source, got {other:?}"),
        };
        assert_eq!(resident_ptr_before, resident_ptr_after);
        let rows = &runtime.table_data("t").expect("table data").rows;
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].values,
            vec![Value::Int64(1), Value::Text("a".to_string())]
        );
        assert_eq!(
            rows[1].values,
            vec![Value::Int64(2), Value::Text("b".to_string())]
        );
    }

    #[test]
    fn can_reuse_prepared_simple_insert_epoch_matches() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec![],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t".to_string(), table);

        let prepared = PreparedSimpleInsert {
            table_name: "t".to_string(),
            catalog_table_name: Some("t".to_string()),
            row_source_dependency_tables: vec![],
            columns: vec![],
            primary_auto_row_id_column_index: None,
            value_sources: vec![],
            required_columns: vec![],
            generated_columns: vec![],
            foreign_keys: vec![],
            unique_indexes: vec![],
            insert_indexes: vec![],
            use_generic_validation: false,
            use_generic_index_updates: false,
            check_exprs: vec![],
            check_dataset: Dataset::empty(),
            direct_positional_param_count: Some(0),
            has_auto_increment: false,
            compiled_index_state_epoch: runtime.index_state_epoch,
        };
        assert!(runtime.can_reuse_prepared_simple_insert(&prepared));
    }

    #[test]
    fn generic_validation_prepared_simple_insert_remains_reusable() {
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
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "doubled".to_string(),
                    column_type: crate::catalog::ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: Some("id * 2".to_string()),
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
            primary_key_columns: vec![],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t".to_string(), table);

        let stmt = parse_sql_statement("INSERT INTO t (id) VALUES (1)").expect("parse insert");
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("prepared insert");
        assert!(prepared.use_generic_validation);
        assert!(runtime.can_reuse_prepared_simple_insert(&prepared));
    }

    #[test]
    fn check_constraint_prepared_simple_insert_compiles_without_generic_validation() {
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
                primary_key: false,
                unique: false,
                auto_increment: false,
                checks: vec![crate::catalog::CheckConstraint {
                    name: None,
                    expression_sql: "id > 0".to_string(),
                }],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec![],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert("t".to_string(), table.clone());
        runtime
            .tables_mut()
            .insert("t".to_string(), TableData::from_rows(vec![]).into());

        let stmt = parse_sql_statement("INSERT INTO t VALUES ($1)").expect("parse insert");
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("prepared insert");
        assert!(!prepared.use_generic_validation);
        assert_eq!(prepared.check_exprs.len(), 1);
        assert!(
            runtime
                .execute_prepared_simple_insert(&prepared, &[Value::Int64(0)], 4096)
                .is_err()
        );
        assert_eq!(
            runtime
                .execute_prepared_simple_insert(&prepared, &[Value::Int64(1)], 4096)
                .expect("valid CHECK insert")
                .affected_rows(),
            1
        );
    }

    #[test]
    fn prepare_and_execute_simple_insert_roundtrip() {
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
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert("t".to_string(), table.clone());
        runtime
            .tables_mut()
            .insert("t".to_string(), TableData::from_rows(vec![]).into());

        let stmt = parse_sql_statement("INSERT INTO t (val) VALUES (20)").unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };

        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare didn't error")
            .expect("expected prepared insert");
        let res = runtime
            .execute_prepared_simple_insert(&prepared, &[], 4096)
            .expect("execute succeeded");
        assert_eq!(res.affected_rows(), 1);
        let rows = &runtime.tables.get("t").unwrap().resident_data().rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values[1], crate::record::value::Value::Int64(20));
        assert_eq!(rows[0].row_id, 1);
    }

    #[test]
    fn rowid_noop_upsert_preserves_unassigned_columns() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "genres".to_string(),
            crate::catalog::TableSchema {
                name: "genres".to_string(),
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
                        name: "name".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
                        name: "description".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
            },
        );
        runtime.tables_mut().insert(
            "genres".to_string(),
            TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![
                    Value::Int64(1),
                    Value::Text("Action".to_string()),
                    Value::Text("original".to_string()),
                ],
            }])
            .into(),
        );

        let stmt = parse_sql_statement(
            "INSERT INTO genres (id, name, description) VALUES (1, 'Action', 'changed') \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
        )
        .expect("parse rowid upsert");
        let result = runtime
            .execute_statement(&stmt, &[], 4096)
            .expect("execute rowid upsert");
        assert_eq!(result.affected_rows(), 1);
        let rows = &runtime.table_data("genres").expect("table data").rows;
        assert_eq!(
            rows[0].values,
            vec![
                Value::Int64(1),
                Value::Text("Action".to_string()),
                Value::Text("original".to_string()),
            ]
        );
    }

    #[test]
    fn rowid_noop_upsert_with_reordered_insert_columns_preserves_unassigned_columns() {
        let mut runtime = EngineRuntime::empty(1);
        runtime.catalog_mut().tables.insert(
            "genres".to_string(),
            crate::catalog::TableSchema {
                name: "genres".to_string(),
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
                        name: "name".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
                        name: "description".to_string(),
                        column_type: crate::catalog::ColumnType::Text,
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
            },
        );
        runtime.tables_mut().insert(
            "genres".to_string(),
            TableData::from_rows(vec![StoredRow {
                row_id: 1,
                values: vec![
                    Value::Int64(1),
                    Value::Text("Action".to_string()),
                    Value::Text("original".to_string()),
                ],
            }])
            .into(),
        );

        let stmt = parse_sql_statement(
            "INSERT INTO genres (description, id, name) VALUES ('changed', 1, 'Action') \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
        )
        .expect("parse rowid upsert");
        let result = runtime
            .execute_statement(&stmt, &[], 4096)
            .expect("execute rowid upsert");
        assert_eq!(result.affected_rows(), 1);
        let rows = &runtime.table_data("genres").expect("table data").rows;
        assert_eq!(
            rows[0].values,
            vec![
                Value::Int64(1),
                Value::Text("Action".to_string()),
                Value::Text("original".to_string()),
            ]
        );
    }

    #[test]
    fn prepare_simple_delete_with_restrict_child_succeeds() {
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
                auto_increment: true,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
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
                    auto_increment: true,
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
                referenced_columns: vec!["id".to_string()],
                on_delete: crate::catalog::ForeignKeyAction::Restrict,
                on_update: crate::catalog::ForeignKeyAction::Restrict,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child);

        let stmt = parse_sql_statement("DELETE FROM parent WHERE id = 1").unwrap();
        let delete = match stmt {
            Statement::Delete(delete) => delete,
            _ => panic!("expected delete"),
        };

        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete");
        assert!(prepared.is_some());
        assert_eq!(prepared.unwrap().restrict_children.len(), 1);
    }

    #[test]
    fn prepare_simple_delete_with_cascade_child_succeeds() {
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
                auto_increment: true,
                checks: vec![],
                foreign_key: None,
            }],
            checks: vec![],
            foreign_keys: vec![],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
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
                    auto_increment: true,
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
                referenced_columns: vec!["id".to_string()],
                on_delete: crate::catalog::ForeignKeyAction::Cascade,
                on_update: crate::catalog::ForeignKeyAction::Restrict,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child);

        let stmt = parse_sql_statement("DELETE FROM parent WHERE id = 1").unwrap();
        let delete = match stmt {
            Statement::Delete(delete) => delete,
            _ => panic!("expected delete"),
        };

        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete")
            .expect("expected prepared delete");
        assert!(prepared.restrict_children.is_empty());
        assert_eq!(
            prepared.child_index_hydration_targets().as_slice(),
            &[] as &[(&str, &str)]
        );
        assert_eq!(
            prepared.affected_table_names().as_slice(),
            &["parent", "child"]
        );
    }

    #[test]
    fn prepare_simple_delete_with_composite_restrict_child_succeeds() {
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
            next_row_id: 1,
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
                    auto_increment: true,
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
                on_delete: crate::catalog::ForeignKeyAction::Restrict,
                on_update: crate::catalog::ForeignKeyAction::Restrict,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime.catalog_mut().indexes.insert(
            "parent_a_idx".to_string(),
            crate::catalog::IndexSchema {
                name: "parent_a_idx".to_string(),
                table_name: "parent".to_string(),
                kind: crate::catalog::IndexKind::Btree,
                unique: false,
                columns: vec![crate::catalog::IndexColumn {
                    column_name: Some("a".to_string()),
                    expression_sql: None,
                }],
                include_columns: vec![],
                predicate_sql: None,
                full_text: None,
                composite_key_v2: false,
                fresh: true,
            },
        );
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child);

        let stmt = parse_sql_statement("DELETE FROM parent WHERE a = 1").unwrap();
        let delete = match stmt {
            Statement::Delete(delete) => delete,
            _ => panic!("expected delete"),
        };

        let prepared = runtime
            .prepare_simple_delete(&delete)
            .expect("prepare delete");
        assert!(prepared.is_some());
        assert_eq!(prepared.unwrap().restrict_children.len(), 1);
    }

    #[test]
    fn prepare_simple_insert_with_composite_foreign_key_succeeds() {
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
            next_row_id: 1,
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
                on_delete: crate::catalog::ForeignKeyAction::Restrict,
                on_update: crate::catalog::ForeignKeyAction::Restrict,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(parent.name.clone(), parent.clone());
        runtime
            .catalog_mut()
            .tables
            .insert(child.name.clone(), child);
        runtime.catalog_mut().indexes.insert(
            "parent_ab_unique".to_string(),
            crate::catalog::IndexSchema {
                name: "parent_ab_unique".to_string(),
                table_name: "parent".to_string(),
                kind: crate::catalog::IndexKind::Btree,
                unique: true,
                columns: vec![
                    crate::catalog::IndexColumn {
                        column_name: Some("a".to_string()),
                        expression_sql: None,
                    },
                    crate::catalog::IndexColumn {
                        column_name: Some("b".to_string()),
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
        runtime.indexes_mut().insert(
            "parent_ab_unique".to_string(),
            Arc::new(RuntimeIndex::Btree {
                keys: RuntimeBtreeKeys::UniqueEncoded(Arc::new(BTreeMap::new()), BTreeSet::new()),
                covering: None,
            }),
        );

        let stmt =
            parse_sql_statement("INSERT INTO child (id, parent_a, parent_b) VALUES (1, 7, 9)")
                .unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };

        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert");
        assert!(prepared.is_some());
        let prepared = prepared.unwrap();
        assert!(!prepared.use_generic_validation);
        assert_eq!(prepared.foreign_keys.len(), 1);
    }

    #[test]
    fn execute_prepared_simple_insert_with_composite_foreign_key_dirty_paged_parent() {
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
            next_row_id: 1,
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
                on_delete: crate::catalog::ForeignKeyAction::Restrict,
                on_update: crate::catalog::ForeignKeyAction::Restrict,
            }],
            primary_key_columns: vec!["id".to_string()],
            next_row_id: 1,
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
            "parent_ab_unique".to_string(),
            crate::catalog::IndexSchema {
                name: "parent_ab_unique".to_string(),
                table_name: "parent".to_string(),
                kind: crate::catalog::IndexKind::Btree,
                unique: true,
                columns: vec![
                    crate::catalog::IndexColumn {
                        column_name: Some("a".to_string()),
                        expression_sql: None,
                    },
                    crate::catalog::IndexColumn {
                        column_name: Some("b".to_string()),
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
        let mut parent_index_entries = BTreeMap::new();
        parent_index_entries.insert(
            crate::record::row::Row::new(vec![
                crate::record::value::Value::Int64(7),
                crate::record::value::Value::Int64(9),
            ])
            .encode()
            .expect("encode parent composite key")
            .into(),
            1,
        );
        runtime.indexes_mut().insert(
            "parent_ab_unique".to_string(),
            Arc::new(RuntimeIndex::Btree {
                keys: RuntimeBtreeKeys::UniqueEncoded(
                    Arc::new(parent_index_entries),
                    BTreeSet::new(),
                ),
                covering: None,
            }),
        );
        runtime.tables_mut().insert(
            "parent".to_string(),
            paged_row_source(vec![StoredRow {
                row_id: 1,
                values: vec![Value::Int64(7), Value::Int64(9)],
            }]),
        );
        runtime
            .tables_mut()
            .insert("child".to_string(), TableData::from_rows(vec![]).into());
        runtime.mark_table_dirty("parent");

        let stmt =
            parse_sql_statement("INSERT INTO child (id, parent_a, parent_b) VALUES (1, 7, 9)")
                .unwrap();
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("expected prepared insert");
        assert!(!prepared.use_generic_validation);

        let result = runtime
            .execute_prepared_simple_insert(&prepared, &[], 4096)
            .expect("execute prepared insert");
        assert_eq!(result.affected_rows(), 1);
        let rows = &runtime.tables.get("child").unwrap().resident_data().rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            &rows[0].values,
            &[Value::Int64(1), Value::Int64(7), Value::Int64(9)]
        );
    }

    #[test]
    fn append_only_paged_batch_insert_rolls_chunks_and_enforces_not_null() {
        let mut runtime = EngineRuntime::empty(1);
        let table = crate::catalog::TableSchema {
            name: "metrics".to_string(),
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
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: vec![],
                    foreign_key: None,
                },
                crate::catalog::ColumnSchema {
                    name: "val".to_string(),
                    column_type: crate::catalog::ColumnType::Float64,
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
            primary_key_columns: vec![],
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table);
        runtime
            .tables_mut()
            .insert("metrics".to_string(), paged_row_source(vec![]));

        let stmt = parse_sql_statement("INSERT INTO metrics (id, val) VALUES ($1, $2)")
            .expect("parse insert");
        let insert = match stmt {
            Statement::Insert(insert) => insert,
            _ => panic!("expected insert"),
        };
        let prepared = runtime
            .prepare_simple_insert(&insert)
            .expect("prepare insert")
            .expect("expected prepared insert");
        assert!(runtime.can_use_append_only_paged_batch_insert(&prepared));

        let mut next_row_id = runtime
            .prepared_insert_initial_next_row_id(&prepared)
            .expect("initial row id");
        let mut params = vec![Value::Null; 2];
        let mut build_ok = |idx: usize, slot: &mut [Value]| -> Result<()> {
            slot[0] = Value::Int64(idx as i64);
            slot[1] = Value::Float64(idx as f64 * 0.5);
            Ok(())
        };
        let inserted = runtime
            .execute_prepared_simple_insert_batch_append_only(
                &prepared,
                5_000,
                &mut params,
                &mut build_ok,
                &mut next_row_id,
                4096,
            )
            .expect("batch append");
        assert_eq!(inserted, 5_000);
        assert_eq!(next_row_id, 5_001);

        let TableRowSource::Paged(manifest) = runtime.table_row_source("metrics").unwrap() else {
            panic!("expected paged source");
        };
        assert!(manifest.chunks.len() > 1, "expected multi-chunk rollover");
        assert_eq!(manifest.row_count(), 5_000);
        let last = manifest.row_by_id(5_000).unwrap().expect("last row");
        assert_eq!(
            last.values(),
            &[Value::Int64(4_999), Value::Float64(4_999.0 * 0.5)]
        );

        let mut build_null = |idx: usize, slot: &mut [Value]| -> Result<()> {
            slot[0] = Value::Int64(idx as i64);
            slot[1] = if idx == 2 {
                Value::Null
            } else {
                Value::Float64(1.0)
            };
            Ok(())
        };
        let err = runtime
            .execute_prepared_simple_insert_batch_append_only(
                &prepared,
                5,
                &mut params,
                &mut build_null,
                &mut next_row_id,
                4096,
            )
            .unwrap_err();
        assert!(err.to_string().contains("may not be NULL"));
    }

    #[test]
    fn raw_paged_numeric_arithmetic_handles_varint_width_null_check_index_returning_and_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("raw_paged_arith.ddb");
        let config = crate::config::DbConfig {
            paged_row_storage: true,
            page_size: 4096,
            ..crate::config::DbConfig::default()
        };
        let db = crate::Db::create(&db_path, config).expect("create db");

        db.execute(
            "CREATE TABLE movies (
                id INT64 PRIMARY KEY,
                title TEXT NOT NULL,
                votes INT64,
                rating FLOAT64 NOT NULL
            )",
        )
        .expect("create movies");
        db.execute("CREATE INDEX idx_movies_votes ON movies(votes)")
            .expect("create votes index");
        db.execute(
            "CREATE TABLE reviews (
                id INT64 PRIMARY KEY,
                score INT64 NOT NULL CHECK (score BETWEEN 1 AND 10)
            )",
        )
        .expect("create reviews");

        // Insert enough movies to span multiple paged chunks and cross varint boundaries (127 <-> 128).
        db.begin_transaction().expect("begin");
        for i in 1..=2_500_i64 {
            let votes = match i {
                1 => Value::Null,
                2 => Value::Int64(63), // zigzag(63)=126 -> zigzag(64)=128 (1 byte -> 2 bytes)
                3 => Value::Int64(64), // zigzag(64)=128 -> zigzag(63)=126 (2 bytes -> 1 byte)
                _ => Value::Int64(100 + i),
            };
            db.execute_with_params(
                "INSERT INTO movies VALUES ($1, $2, $3, $4)",
                &[
                    Value::Int64(i),
                    Value::Text(format!(
                        "Movie Title Padding String Number {i} to force multi chunk layout"
                    )),
                    votes,
                    Value::Float64(7.5 + (i % 10) as f64 * 0.1),
                ],
            )
            .expect("insert movie");
        }
        db.execute("INSERT INTO reviews VALUES (1, 5)")
            .expect("insert review");
        db.commit_transaction().expect("commit initial");

        // Verify Int64 + 1 across varint width change (63 -> 64) & NULL preservation & index update.
        let res = db
            .execute("UPDATE movies SET votes = votes + 1 WHERE id <= 4 RETURNING id, votes")
            .expect("update votes returning");
        assert_eq!(
            res.rows()
                .iter()
                .map(|r| (r.values()[0].clone(), r.values()[1].clone()))
                .collect::<Vec<_>>(),
            vec![
                (Value::Int64(1), Value::Null),
                (Value::Int64(2), Value::Int64(64)),
                (Value::Int64(3), Value::Int64(65)),
                (Value::Int64(4), Value::Int64(105)),
            ]
        );
        // Verify secondary index reflects updated votes = 64.
        let idx_res = db
            .execute("SELECT id FROM movies WHERE votes = 64")
            .expect("select via votes index");
        assert_eq!(idx_res.rows().len(), 1);
        assert_eq!(idx_res.rows()[0].values(), &[Value::Int64(2)]);

        // Revert votes - 1 (2 bytes -> 1 byte) and check Float64 + 0.01 / - 0.01 RETURNING + chunk reuse.
        db.execute("UPDATE movies SET votes = votes - 1 WHERE id <= 4")
            .expect("revert votes");
        let ret = db
            .execute(
                "UPDATE movies SET rating = rating + 0.01 WHERE id BETWEEN 1 AND 100 RETURNING id, rating",
            )
            .expect("update rating returning");
        assert_eq!(ret.rows().len(), 100);
        assert_eq!(ret.rows()[0].values()[0], Value::Int64(1));
        assert!(
            (match ret.rows()[0].values()[1] {
                Value::Float64(v) => v,
                _ => panic!("expected Float64"),
            } - 7.61)
                .abs()
                < 1e-12
        );

        // Update + revert in one transaction to exercise lazy previous-chunk checksum reuse on commit.
        db.begin_transaction().expect("begin revert txn");
        db.execute("UPDATE movies SET rating = rating + 0.01 WHERE id BETWEEN 1 AND 100")
            .expect("plus 0.01");
        db.execute("UPDATE movies SET rating = rating - 0.01 WHERE id BETWEEN 1 AND 100")
            .expect("minus 0.01");
        db.commit_transaction().expect("commit revert txn");

        // Verify CHECK constraint still rejects invalid update on reviews (fallback path).
        let check_err = db
            .execute("UPDATE reviews SET score = score + 10 WHERE id = 1")
            .unwrap_err();
        assert!(check_err.to_string().to_lowercase().contains("check"));
    }
}
