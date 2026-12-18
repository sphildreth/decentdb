//! Unit tests for exec module helpers added to improve coverage.

#[cfg(test)]
mod tests {
    use crate::exec::{
        EngineRuntime, Int64IdentityHasher, Int64Map, NonUniqueInt64Keys, PendingIndexInsert,
        PersistedTableState, RuntimeBtreeKey, RuntimeBtreeKeys, RuntimeEncodedPostings,
        RuntimeEncodedRowIds, RuntimeIndex, RuntimeInt64RowIds, RuntimeRowIdSet, StoredRow,
        TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG, TableData, UniqueInt64Keys, append_table_payload,
        decode_table_payload, encode_table_payload, generated_columns_are_stored, map_get_ci,
        map_get_ci_mut, splice_deleted_rows_payload, splice_deleted_rows_payload_in_place,
        splice_updated_rows_payload, splice_updated_rows_payload_in_place,
        split_table_payload_row_len, tombstone_deleted_rows_payload_in_place,
    };
    use std::collections::{BTreeMap, BTreeSet};
    use std::hash::Hasher;
    use std::sync::Arc;

    use crate::catalog::{
        ColumnSchema, ColumnType, IndexColumn, IndexKind, IndexSchema, TableSchema,
    };
    use crate::record::key::RuntimeEncodedKey;
    use crate::record::value::Value;

    #[test]
    fn map_get_ci_case_insensitive() {
        let mut m: BTreeMap<String, i32> = BTreeMap::new();
        m.insert("KeyName".to_string(), 10);
        assert_eq!(map_get_ci(&m, "keyname"), Some(&10));
        assert_eq!(map_get_ci(&m, "KEYNAME"), Some(&10));
        assert_eq!(map_get_ci(&m, "notfound"), None);
    }

    #[test]
    fn map_get_ci_mut_and_modify() {
        let mut m: BTreeMap<String, i32> = BTreeMap::new();
        m.insert("abc".to_string(), 1);
        let slot = map_get_ci_mut(&mut m, "ABC").expect("expected slot");
        *slot = 42;
        assert_eq!(map_get_ci(&m, "abc"), Some(&42));
    }

    #[test]
    fn table_data_row_lookup_after_tombstone_handles_sparse_high_row_ids() {
        let mut rows = (1_i64..=10)
            .chain(40_000_i64..40_005)
            .map(|row_id| StoredRow {
                row_id,
                values: vec![Value::Int64(row_id)],
            })
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| row.row_id);
        let mut data = TableData::from_rows(rows);

        assert_eq!(data.mark_rows_deleted([&40_000].into_iter()), 1);
        let row = data
            .row_by_id(40_004)
            .expect("high row should remain visible");
        assert_eq!(row.values, vec![Value::Int64(40_004)]);
        assert!(data.row_by_id(40_000).is_none());
    }

    #[test]
    fn table_data_row_ids_in_range_uses_sorted_fast_path_and_unsorted_fallback() {
        let mut sorted = TableData::from_rows(
            [1_i64, 2, 3, 40_000, 40_001, 40_002]
                .into_iter()
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        assert_eq!(
            sorted.row_ids_in_range(40_000, 40_002),
            vec![40_000, 40_001, 40_002]
        );
        sorted.mark_existing_row_set_deleted(&BTreeSet::from([40_001]));
        assert_eq!(
            sorted.row_ids_in_range(40_000, 40_002),
            vec![40_000, 40_002]
        );

        let unsorted = TableData::from_rows(
            [10_i64, 3, 8, 4]
                .into_iter()
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        assert_eq!(unsorted.row_ids_in_range(3, 8), vec![3, 8, 4]);
    }

    #[test]
    fn runtime_row_id_set_basic() {
        assert_eq!(RuntimeRowIdSet::Empty.len(), 0);
        assert!(RuntimeRowIdSet::Empty.is_empty());
        assert_eq!(RuntimeRowIdSet::Single(5).len(), 1);
        assert!(!RuntimeRowIdSet::Single(5).is_empty());
        let arr = [1_i64, 2, 3];
        let many = RuntimeRowIdSet::Many(&arr);
        assert_eq!(many.len(), 3);
        let mut collected = Vec::new();
        many.for_each(|v| collected.push(v));
        assert_eq!(collected, vec![1, 2, 3]);
    }

    #[test]
    fn runtime_btree_keys_basic() {
        // UniqueEncoded
        let mut map = BTreeMap::<RuntimeEncodedKey, i64>::new();
        map.insert(vec![1, 2, 3].into(), 7);
        let keys = RuntimeBtreeKeys::UniqueEncoded(Arc::new(map), BTreeSet::new());
        let key = RuntimeBtreeKey::Encoded(vec![1, 2, 3].into());
        match keys.row_id_set_for_key(&key) {
            RuntimeRowIdSet::Single(v) => assert_eq!(v, 7),
            other => panic!("unexpected: {:?}", other),
        }
        assert_eq!(keys.row_ids_for_key(&key), vec![7]);
        assert!(keys.contains_any(&key));

        // insert duplicate into unique should error
        let mut keys2 = RuntimeBtreeKeys::UniqueEncoded(Arc::new(BTreeMap::new()), BTreeSet::new());
        assert!(
            keys2
                .insert_row_id(RuntimeBtreeKey::Encoded(vec![9, 9].into()), 1)
                .is_ok()
        );
        assert!(
            keys2
                .insert_row_id(RuntimeBtreeKey::Encoded(vec![9, 9].into()), 2)
                .is_err()
        );

        // NonUniqueEncoded
        let mut ne = BTreeMap::<RuntimeEncodedKey, RuntimeEncodedRowIds>::new();
        ne.insert(vec![4].into(), RuntimeEncodedRowIds::many(vec![1, 2]));
        let keys3 = RuntimeBtreeKeys::NonUniqueEncoded(
            Arc::new(RuntimeEncodedPostings::new(ne)),
            BTreeSet::new(),
        );
        let key4 = RuntimeBtreeKey::Encoded(vec![4].into());
        match keys3.row_id_set_for_key(&key4) {
            RuntimeRowIdSet::Many(s) => assert_eq!(s, &[1, 2]),
            other => panic!("unexpected: {:?}", other),
        }
        assert_eq!(keys3.row_ids_for_key(&key4), vec![1, 2]);
        let mut keys3_deleted = keys3.clone();
        keys3_deleted.mark_row_ids_deleted([2]);
        assert_eq!(keys3_deleted.row_ids_for_key(&key4), vec![1]);

        // UniqueInt64
        let mut ui: Int64Map<i64> = Int64Map::default();
        ui.insert(5, 33);
        let keys4 = RuntimeBtreeKeys::UniqueInt64(Arc::new(ui.into()), BTreeSet::new());
        let keyi = RuntimeBtreeKey::Int64(5);
        assert_eq!(keys4.row_ids_for_key(&keyi), vec![33]);

        // NonUniqueInt64
        let mut nui: Int64Map<Vec<i64>> = Int64Map::default();
        nui.insert(7, vec![100, 101]);
        let keys5 = RuntimeBtreeKeys::NonUniqueInt64(Arc::new(nui.into()), BTreeSet::new());
        let keyi2 = RuntimeBtreeKey::Int64(7);
        assert_eq!(keys5.row_ids_for_key(&keyi2), vec![100, 101]);

        // mismatch type errors
        let mut keys6 = RuntimeBtreeKeys::UniqueEncoded(Arc::new(BTreeMap::new()), BTreeSet::new());
        assert!(keys6.insert_row_id(RuntimeBtreeKey::Int64(10), 10).is_err());
        assert!(
            keys6
                .remove_row_id(&RuntimeBtreeKey::Int64(10), 10)
                .is_err()
        );
    }

    #[test]
    fn row_ids_for_value_set_encodes() {
        // UniqueEncoded representation
        let mut map = BTreeMap::<RuntimeEncodedKey, i64>::new();
        map.insert(
            crate::record::key::encode_runtime_index_key(&Value::Int64(123)).unwrap(),
            55,
        );
        let ke = RuntimeBtreeKeys::UniqueEncoded(Arc::new(map), BTreeSet::new());
        let v = Value::Int64(123);
        assert_eq!(ke.row_ids_for_value(&v).unwrap(), vec![55]);

        // UniqueInt64 representation
        let mut map2: Int64Map<i64> = Int64Map::default();
        map2.insert(123, 66);
        let keysii = RuntimeBtreeKeys::UniqueInt64(Arc::new(map2.into()), BTreeSet::new());
        assert_eq!(keysii.row_ids_for_value(&v).unwrap(), vec![66]);
    }

    #[test]
    fn table_data_row_index_and_row_by_id() {
        let td = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: Vec::new(),
            },
            StoredRow {
                row_id: 2,
                values: Vec::new(),
            },
        ]);
        assert_eq!(td.row_index_by_id(1), Some(0));
        assert_eq!(td.row_by_id(2).unwrap().row_id, 2);

        let td2 = TableData::from_rows(vec![
            StoredRow {
                row_id: 10,
                values: Vec::new(),
            },
            StoredRow {
                row_id: 20,
                values: Vec::new(),
            },
            StoredRow {
                row_id: 30,
                values: Vec::new(),
            },
        ]);
        assert_eq!(td2.row_index_by_id(20), Some(1));

        let td3 = TableData::from_rows(vec![
            StoredRow {
                row_id: 7,
                values: Vec::new(),
            },
            StoredRow {
                row_id: 3,
                values: Vec::new(),
            },
            StoredRow {
                row_id: 5,
                values: Vec::new(),
            },
        ]);
        assert_eq!(td3.row_index_by_id(3), Some(1));
    }

    #[test]
    fn persisted_table_state_default() {
        let p = PersistedTableState::default();
        assert_eq!(p.row_count, 0);
        assert_eq!(p.checksum, 0);
    }

    #[test]
    fn int64_identity_hasher_behaviour() {
        let mut h = Int64IdentityHasher::default();
        h.write_i64(123);
        assert_eq!(h.finish(), 123);

        let mut h2 = Int64IdentityHasher::default();
        h2.write(&[1, 2, 3]);
        let expected = 1u64 | (2u64 << 8) | (3u64 << 16);
        assert_eq!(h2.finish(), expected);
    }

    #[test]
    fn generated_columns_are_stored_test() {
        let col = ColumnSchema {
            name: "a".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: Some("g()".to_string()),
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![col.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        assert!(!generated_columns_are_stored(&table));
        let mut table2 = table.clone();
        table2.columns[0].generated_stored = true;
        assert!(generated_columns_are_stored(&table2));
    }

    #[test]
    fn runtime_btree_remove_mismatch_errors() {
        let mut ui: Int64Map<i64> = Int64Map::default();
        ui.insert(10, 99);
        let mut keys = RuntimeBtreeKeys::UniqueInt64(Arc::new(ui.into()), BTreeSet::new());
        assert!(keys.remove_row_id(&RuntimeBtreeKey::Int64(10), 98).is_err());
    }

    #[test]
    fn total_row_id_count_and_distinct_key_count_test() {
        // UniqueEncoded
        let mut map = BTreeMap::<RuntimeEncodedKey, i64>::new();
        map.insert(vec![1].into(), 1);
        let keys = RuntimeBtreeKeys::UniqueEncoded(Arc::new(map), BTreeSet::new());
        assert_eq!(keys.total_row_id_count(), 1);
        assert_eq!(keys.distinct_key_count(), 1);

        // NonUniqueEncoded
        let mut ne = BTreeMap::<RuntimeEncodedKey, RuntimeEncodedRowIds>::new();
        ne.insert(vec![2].into(), RuntimeEncodedRowIds::many(vec![1, 2, 3]));
        let kn = RuntimeBtreeKeys::NonUniqueEncoded(
            Arc::new(RuntimeEncodedPostings::new(ne)),
            BTreeSet::new(),
        );
        assert_eq!(kn.total_row_id_count(), 3);
        assert_eq!(kn.distinct_key_count(), 1);
    }

    #[test]
    fn rebuild_nonunique_indexes_use_compact_encoded_and_int64_postings() {
        let mut runtime = EngineRuntime::empty(1);
        let table = TableSchema {
            name: "items".to_string(),
            temporary: false,
            columns: vec![
                ColumnSchema {
                    name: "label".to_string(),
                    column_type: ColumnType::Text,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: Vec::new(),
                    foreign_key: None,
                },
                ColumnSchema {
                    name: "group_id".to_string(),
                    column_type: ColumnType::Int64,
                    spatial_type: None,
                    enum_type: None,
                    nullable: false,
                    default_sql: None,
                    generated_sql: None,
                    generated_stored: false,
                    primary_key: false,
                    unique: false,
                    auto_increment: false,
                    checks: Vec::new(),
                    foreign_key: None,
                },
            ],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 4,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert(table.name.clone(), table);
        runtime.tables_mut().insert(
            "items".to_string(),
            TableData::from_rows(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![Value::Text("alpha".to_string()), Value::Int64(7)],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![Value::Text("alpha".to_string()), Value::Int64(7)],
                },
                StoredRow {
                    row_id: 3,
                    values: vec![Value::Text("beta".to_string()), Value::Int64(8)],
                },
            ])
            .into(),
        );
        let index = IndexSchema {
            name: "items_label_idx".to_string(),
            table_name: "items".to_string(),
            kind: IndexKind::Btree,
            unique: false,
            columns: vec![IndexColumn {
                column_name: Some("label".to_string()),
                expression_sql: None,
            }],
            include_columns: Vec::new(),
            predicate_sql: None,
            full_text: None,
            composite_key_v2: false,
            fresh: true,
        };
        runtime
            .catalog_mut()
            .indexes
            .insert(index.name.clone(), index);
        let int_index = IndexSchema {
            name: "items_group_idx".to_string(),
            table_name: "items".to_string(),
            kind: IndexKind::Btree,
            unique: false,
            columns: vec![IndexColumn {
                column_name: Some("group_id".to_string()),
                expression_sql: None,
            }],
            include_columns: Vec::new(),
            predicate_sql: None,
            full_text: None,
            composite_key_v2: false,
            fresh: true,
        };
        runtime
            .catalog_mut()
            .indexes
            .insert(int_index.name.clone(), int_index);

        runtime.rebuild_indexes(4096).unwrap();
        let Some(RuntimeIndex::Btree {
            keys: RuntimeBtreeKeys::NonUniqueEncoded(entries, _),
            ..
        }) = runtime.index("items_label_idx")
        else {
            panic!("expected rebuilt encoded BTREE index");
        };
        let alpha =
            crate::record::key::encode_index_key(&Value::Text("alpha".to_string())).unwrap();
        let beta = crate::record::key::encode_index_key(&Value::Text("beta".to_string())).unwrap();
        assert_eq!(
            entries
                .get(alpha.as_slice())
                .map(|row_ids| row_ids.as_slice()),
            Some(&[1, 2][..])
        );
        assert_eq!(
            entries
                .get(beta.as_slice())
                .map(|row_ids| row_ids.as_slice()),
            Some(&[3][..])
        );

        let Some(RuntimeIndex::Btree {
            keys: RuntimeBtreeKeys::NonUniqueInt64(entries, _),
            ..
        }) = runtime.index("items_group_idx")
        else {
            panic!("expected rebuilt typed INT64 BTREE index");
        };
        assert!(entries.is_dense());
        assert_eq!(
            entries.get(&7),
            Some(&RuntimeInt64RowIds::Contiguous { start: 1, len: 2 })
        );
        assert_eq!(entries.get(&8), Some(&RuntimeInt64RowIds::One(3)));

        let grouped = crate::sql::parser::parse_sql_statement(
            "SELECT group_id, COUNT(*) FROM items GROUP BY group_id ORDER BY group_id",
        )
        .unwrap();
        let grouped = runtime.execute_read_statement(&grouped, &[], 4096).unwrap();
        assert_eq!(
            grouped
                .rows()
                .iter()
                .map(|row| row.values().to_vec())
                .collect::<Vec<_>>(),
            vec![
                vec![Value::Int64(7), Value::Int64(2)],
                vec![Value::Int64(8), Value::Int64(1)],
            ]
        );

        let ordered = crate::sql::parser::parse_sql_statement(
            "SELECT group_id FROM items ORDER BY group_id DESC",
        )
        .unwrap();
        let ordered = runtime.execute_read_statement(&ordered, &[], 4096).unwrap();
        assert_eq!(
            ordered
                .rows()
                .iter()
                .map(|row| row.values()[0].clone())
                .collect::<Vec<_>>(),
            vec![Value::Int64(8), Value::Int64(7), Value::Int64(7)]
        );
    }

    #[test]
    fn try_execute_simple_count_query() {
        use crate::sql::parser::parse_sql_statement;

        let statement = parse_sql_statement("SELECT COUNT(*) FROM t").expect("parsed");
        let mut runtime = EngineRuntime::empty(1);

        let col = ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![col],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t".to_string(), table);
        runtime.tables_mut().insert(
            "t".to_string(),
            TableData::from_rows(vec![
                StoredRow {
                    row_id: 1,
                    values: Vec::new(),
                },
                StoredRow {
                    row_id: 2,
                    values: Vec::new(),
                },
            ])
            .into(),
        );

        let res = runtime
            .execute_read_statement(&statement, &[], 4096)
            .expect("execute");
        assert_eq!(res.rows().len(), 1);
        assert_eq!(
            res.rows().first().unwrap().values().first(),
            Some(&Value::Int64(2))
        );
    }

    #[test]
    fn mark_table_dirty_variants() {
        let mut runtime = EngineRuntime::empty(1);

        let col = ColumnSchema {
            name: "c".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "x".to_string(),
            temporary: false,
            columns: vec![col.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };

        // mark_table_dirty
        runtime
            .catalog_mut()
            .tables
            .insert("x".to_string(), table.clone());
        runtime
            .tables_mut()
            .insert("x".to_string(), TableData::default().into());
        runtime.mark_table_dirty("x");
        assert!(runtime.dirty_tables.contains("x"));
        assert!(!runtime.paged_mutations.contains_key("x"));

        // mark_table_row_appended and mark_table_row_dirty
        let mut runtime2 = EngineRuntime::empty(1);
        runtime2
            .catalog_mut()
            .tables
            .insert("x".to_string(), table.clone());
        runtime2
            .tables_mut()
            .insert("x".to_string(), TableData::default().into());
        runtime2.mark_table_row_appended("x");
        assert!(runtime2.paged_mutations.get("x").unwrap().append_count > 0);
        runtime2.mark_table_row_dirty("x", 3, 30, &[Value::Int64(30)]);
        // append and row-update are both allowed
        assert!(runtime2.paged_mutations.contains_key("x"));
        runtime2.mark_table_row_deleted("x", 5);
        assert!(runtime2.paged_mutations.contains_key("x"));

        runtime2.catalog_mut().tables.insert(
            "y".to_string(),
            TableSchema {
                name: "y".to_string(),
                ..table.clone()
            },
        );
        runtime2
            .tables_mut()
            .insert("y".to_string(), TableData::default().into());
        runtime2.mark_table_row_deleted("y", 5);
        assert!(
            runtime2
                .paged_mutations
                .get("y")
                .unwrap()
                .deleted_rows
                .contains(&5)
        );

        // mark_all_tables_dirty
        let mut runtime3 = EngineRuntime::empty(1);
        runtime3
            .catalog_mut()
            .tables
            .insert("a".to_string(), table.clone());
        runtime3
            .catalog_mut()
            .tables
            .insert("b".to_string(), table.clone());
        runtime3.mark_all_tables_dirty();
        assert!(runtime3.dirty_tables.contains("a"));
        assert!(runtime3.dirty_tables.contains("b"));
        assert!(!runtime3.paged_mutations.contains_key("a"));
    }

    #[test]
    fn bump_temp_schema_cookie_wrap() {
        let mut runtime = EngineRuntime::empty(0);
        runtime.temp_schema_cookie = u32::MAX;
        runtime.bump_temp_schema_cookie();
        assert_eq!(runtime.temp_schema_cookie, 1);
        runtime.bump_temp_schema_cookie();
        assert_eq!(runtime.temp_schema_cookie, 2);
    }

    #[test]
    fn persistent_resolution_runtime_clears_temps() {
        let mut runtime = EngineRuntime::empty(1);
        let col = ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "temp".to_string(),
            temporary: true,
            columns: vec![col.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .temp_tables_mut()
            .insert("temp".to_string(), table.clone());
        runtime.temp_table_data_map_mut().insert(
            "temp".to_string(),
            std::sync::Arc::new(TableData::default()),
        );
        runtime.temp_views_mut().insert(
            "v".to_string(),
            crate::catalog::ViewSchema {
                name: "v".to_string(),
                temporary: true,
                sql_text: "".to_string(),
                column_names: Vec::new(),
                dependencies: Vec::new(),
            },
        );

        let persistent = runtime.persistent_resolution_runtime();
        assert!(persistent.temp_tables.is_empty());
        assert!(persistent.temp_table_data.is_empty());
        assert!(persistent.temp_views.is_empty());
    }

    #[test]
    fn planner_catalog_merges_temp_tables_and_views() {
        let mut runtime = EngineRuntime::empty(1);
        let col = ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "t".to_string(),
            temporary: true,
            columns: vec![col.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .temp_tables_mut()
            .insert("t".to_string(), table.clone());
        runtime.temp_views_mut().insert(
            "v".to_string(),
            crate::catalog::ViewSchema {
                name: "v".to_string(),
                temporary: true,
                sql_text: "".to_string(),
                column_names: Vec::new(),
                dependencies: Vec::new(),
            },
        );

        let catalog = runtime.planner_catalog();
        assert!(catalog.table("t").is_some());
        assert!(catalog.view("v").is_some());
    }

    #[test]
    fn encode_decode_table_payload_roundtrip() {
        let mut td = TableData::default();
        td.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Int64(10), Value::Text("x".to_string())],
        });
        td.push_row(StoredRow {
            row_id: 2,
            values: vec![Value::Null],
        });
        let payload = encode_table_payload(&td).expect("encode");
        assert!(!payload.is_empty());
        let decoded = decode_table_payload(&payload).expect("decode");
        assert_eq!(decoded.rows.len(), 2);
        assert_eq!(decoded.rows[0].row_id, 1);
        assert_eq!(decoded.rows[0].values[0], Value::Int64(10));
    }

    #[test]
    fn append_table_payload_appends_new_rows() {
        let mut base = TableData::default();
        base.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1)],
        });
        let mut extended = base.clone();
        extended.push_row(StoredRow {
            row_id: 2,
            values: vec![Value::Int64(2)],
        });
        let previous = encode_table_payload(&base).expect("encode base");
        let new_payload = append_table_payload(previous, &extended).expect("append");
        let decoded = decode_table_payload(&new_payload).expect("decode appended");
        assert_eq!(decoded.rows.len(), 2);
        assert_eq!(decoded.rows[1].row_id, 2);
    }

    #[test]
    fn splice_updated_rows_payload_preserves_padded_row_slot() {
        let mut before = TableData::default();
        before.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Text("a".to_string()), Value::Int64(10)],
        });
        before.push_row(StoredRow {
            row_id: 2,
            values: vec![Value::Text("keep".to_string()), Value::Int64(20)],
        });
        let before_payload = encode_table_payload(&before).expect("encode before");
        let first_row_body_len = u32::from_le_bytes(
            before_payload[20..24]
                .try_into()
                .expect("bad row body length"),
        ) as usize;

        let updated = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Text("ab".to_string()), Value::Int64(10)],
            },
            before.rows[1].clone(),
        ]);
        let expected_full_payload = encode_table_payload(&updated).expect("encode expected");
        let expected_first_row_len = u32::from_le_bytes(
            expected_full_payload[20..24]
                .try_into()
                .expect("bad expected row body length"),
        ) as usize;
        let first_row_start: usize = 12;
        let first_row_body_start = first_row_start + 12; // row_id + row_body_len prefix.
        assert!(
            expected_first_row_len > first_row_body_len,
            "updated row should grow but remain within padded row slot"
        );
        let expected_last_row_body_byte = first_row_body_start + first_row_body_len;

        let result =
            splice_updated_rows_payload(&before_payload, &updated, &[0]).expect("splice row");
        assert_eq!(result.payload.len(), before_payload.len());
        assert_eq!(result.first_dirty_byte, first_row_body_start);
        assert_eq!(result.last_dirty_byte, expected_last_row_body_byte);
        let decoded = decode_table_payload(&result.payload).expect("decode spliced");
        assert_eq!(decoded.rows.len(), 2);
        assert_eq!(decoded.rows[0].row_id, 1);
        assert_eq!(decoded.rows[0].values[0], Value::Text("ab".to_string()));
        assert_eq!(decoded.rows[1], before.rows[1]);
    }

    #[test]
    fn splice_updated_rows_payload_in_place_preserves_padded_row_slot() {
        let mut before = TableData::default();
        before.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Text("a".to_string()), Value::Int64(10)],
        });
        before.push_row(StoredRow {
            row_id: 2,
            values: vec![Value::Text("keep".to_string()), Value::Int64(20)],
        });
        let mut payload = encode_table_payload(&before).expect("encode before");
        let original_len = payload.len();

        let updated = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Text("ab".to_string()), Value::Int64(10)],
            },
            before.rows[1].clone(),
        ]);

        let range = splice_updated_rows_payload_in_place(&mut payload, &updated, &[0])
            .expect("splice row")
            .expect("in-place splice");
        assert_eq!(payload.len(), original_len);
        assert_eq!(range.first_dirty_byte, 24);
        let decoded = decode_table_payload(&payload).expect("decode spliced");
        assert_eq!(decoded.rows.len(), 2);
        assert_eq!(decoded.rows[0].values[0], Value::Text("ab".to_string()));
        assert_eq!(decoded.rows[1], before.rows[1]);
    }

    #[test]
    fn splice_updated_rows_payload_in_place_returns_none_when_row_grows_past_slot() {
        let mut before = TableData::default();
        before.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Text("a".to_string()), Value::Int64(10)],
        });
        let mut payload = encode_table_payload(&before).expect("encode before");
        let original = payload.clone();
        let updated = TableData::from_rows(vec![StoredRow {
            row_id: 1,
            values: vec![
                Value::Text("this value is larger than the row slack".to_string()),
                Value::Int64(10),
            ],
        }]);

        let result = splice_updated_rows_payload_in_place(&mut payload, &updated, &[0])
            .expect("splice decision");
        assert!(result.is_none());
        assert_eq!(payload, original);
    }

    #[test]
    fn splice_updated_rows_payload_falls_back_on_bad_header() {
        let mut data = TableData::default();
        data.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1)],
        });
        let old = vec![0u8, 1, 2]; // invalid short header
        let res = splice_updated_rows_payload(&old, &data, &[]).expect("splice fallback");
        let decoded = decode_table_payload(&res.payload).expect("decode");
        assert_eq!(decoded.rows.len(), 1);
        assert_eq!(res.first_dirty_byte, 0);
    }

    #[test]
    fn splice_deleted_rows_payload_removes_multiple_rows() {
        let mut before = TableData::default();
        for row_id in 1_i64..=5_i64 {
            before.push_row(StoredRow {
                row_id,
                values: vec![Value::Int64(row_id)],
            });
        }
        let before_payload = encode_table_payload(&before).expect("encode before payload");

        let after = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1)],
            },
            StoredRow {
                row_id: 3,
                values: vec![Value::Int64(3)],
            },
            StoredRow {
                row_id: 5,
                values: vec![Value::Int64(5)],
            },
        ]);
        let mut deleted_row_ids = BTreeSet::new();
        deleted_row_ids.insert(2);
        deleted_row_ids.insert(4);
        let first_row_len = u32::from_le_bytes(
            before_payload[20..24]
                .try_into()
                .expect("bad test payload header"),
        ) as usize;
        let first_row_start = 12usize + 12 + first_row_len;

        let result = splice_deleted_rows_payload(&before_payload, &after, &deleted_row_ids)
            .expect("splice delete");
        let decoded = decode_table_payload(&result.payload).expect("decode payload");
        assert_eq!(result.first_dirty_byte, first_row_start);
        assert_eq!(decoded.rows.len(), 3);
        assert_eq!(
            decoded
                .rows
                .iter()
                .map(|row| row.row_id)
                .collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
    }

    #[test]
    fn splice_deleted_rows_payload_in_place_removes_multiple_rows() {
        let mut before = TableData::default();
        for row_id in 1_i64..=5_i64 {
            before.push_row(StoredRow {
                row_id,
                values: vec![Value::Int64(row_id)],
            });
        }
        let mut payload = encode_table_payload(&before).expect("encode before payload");
        let original_len = payload.len();

        let after = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1)],
            },
            StoredRow {
                row_id: 3,
                values: vec![Value::Int64(3)],
            },
            StoredRow {
                row_id: 5,
                values: vec![Value::Int64(5)],
            },
        ]);
        let mut deleted_row_ids = BTreeSet::new();
        deleted_row_ids.insert(2);
        deleted_row_ids.insert(4);

        let dirty_ranges =
            splice_deleted_rows_payload_in_place(&mut payload, &after, &deleted_row_ids)
                .expect("splice delete")
                .expect("in-place delete");
        assert_eq!(dirty_ranges[0], 8..12);
        assert!(dirty_ranges.iter().any(|range| range.end < original_len));
        assert!(payload.len() < original_len);

        let decoded = decode_table_payload(&payload).expect("decode payload");
        assert_eq!(decoded.rows.len(), 3);
        assert_eq!(
            decoded
                .rows
                .iter()
                .map(|row| row.row_id)
                .collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
    }

    #[test]
    fn splice_deleted_rows_payload_in_place_returns_none_for_invalid_payload() {
        let after = TableData::from_rows(vec![StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1)],
        }]);
        let mut deleted_row_ids = BTreeSet::new();
        deleted_row_ids.insert(2);
        let mut payload = vec![0u8, 1, 2];
        let original = payload.clone();

        let result = splice_deleted_rows_payload_in_place(&mut payload, &after, &deleted_row_ids)
            .expect("splice decision");
        assert!(result.is_none());
        assert_eq!(payload, original);
    }

    #[test]
    fn splice_deleted_rows_payload_in_place_returns_none_on_row_count_mismatch() {
        let before = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1)],
            },
            StoredRow {
                row_id: 2,
                values: vec![Value::Int64(2)],
            },
        ]);
        let after = TableData::from_rows(vec![StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1)],
        }]);
        let mut deleted_row_ids = BTreeSet::new();
        deleted_row_ids.insert(2);
        deleted_row_ids.insert(99);
        let mut payload = encode_table_payload(&before).expect("encode before payload");
        let original = payload.clone();

        let result = splice_deleted_rows_payload_in_place(&mut payload, &after, &deleted_row_ids)
            .expect("splice decision");
        assert!(result.is_none());
        assert_eq!(payload, original);
    }

    #[test]
    fn splice_deleted_rows_payload_falls_back_on_missing_deleted_row() {
        let mut before = TableData::default();
        before.push_row(StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1)],
        });
        before.push_row(StoredRow {
            row_id: 2,
            values: vec![Value::Int64(2)],
        });
        let before_payload = encode_table_payload(&before).expect("encode before payload");

        let after = TableData::from_rows(vec![StoredRow {
            row_id: 1,
            values: vec![Value::Int64(1)],
        }]);
        let mut deleted_row_ids = BTreeSet::new();
        deleted_row_ids.insert(2);
        deleted_row_ids.insert(99);

        let result = splice_deleted_rows_payload(&before_payload, &after, &deleted_row_ids)
            .expect("splice fallback");
        let decoded = decode_table_payload(&result.payload).expect("decode payload");
        assert_eq!(result.first_dirty_byte, 0);
        assert_eq!(decoded.rows.len(), 1);
        assert_eq!(decoded.rows[0].row_id, 1);
    }

    #[test]
    fn tombstone_payload_in_place_marks_rows_and_preserves_length() {
        let mut before = TableData::default();
        for row_id in 1_i64..=5_i64 {
            before.push_row(StoredRow {
                row_id,
                values: vec![Value::Int64(row_id), Value::Text(format!("v{row_id}"))],
            });
        }
        let mut payload = encode_table_payload(&before).expect("encode payload");
        let original_len = payload.len();

        let mut deleted = BTreeSet::new();
        deleted.insert(2);
        deleted.insert(4);

        let dirty = tombstone_deleted_rows_payload_in_place(&mut payload, &deleted)
            .expect("tombstone")
            .expect("applied");
        // Length-field-only patches; payload length is unchanged (no shifting).
        assert_eq!(payload.len(), original_len);
        assert_eq!(dirty.len(), 2);
        for range in &dirty {
            assert_eq!(range.end - range.start, 4);
        }

        // Decoding skips the tombstoned slots and yields only the live rows.
        let decoded = decode_table_payload(&payload).expect("decode tombstoned payload");
        assert_eq!(
            decoded.rows.iter().map(|r| r.row_id).collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
    }

    #[test]
    fn tombstone_payload_in_place_returns_none_for_missing_row() {
        let before = TableData::from_rows(vec![
            StoredRow {
                row_id: 1,
                values: vec![Value::Int64(1)],
            },
            StoredRow {
                row_id: 2,
                values: vec![Value::Int64(2)],
            },
        ]);
        let mut payload = encode_table_payload(&before).expect("encode payload");

        let mut deleted = BTreeSet::new();
        deleted.insert(2);
        deleted.insert(99); // not present
        assert!(
            tombstone_deleted_rows_payload_in_place(&mut payload, &deleted)
                .expect("tombstone")
                .is_none(),
            "missing row id must force a fallback"
        );
    }

    #[test]
    fn tombstone_then_decode_round_trips_through_all_readers() {
        // A doubly-tombstoned payload must read consistently everywhere; this
        // also guards the fail-loud length masking in the row-stream readers.
        let before = TableData::from_rows(
            (1_i64..=6)
                .map(|row_id| StoredRow {
                    row_id,
                    values: vec![Value::Int64(row_id)],
                })
                .collect(),
        );
        let mut payload = encode_table_payload(&before).expect("encode payload");
        let mut deleted = BTreeSet::new();
        deleted.insert(1);
        deleted.insert(6);
        tombstone_deleted_rows_payload_in_place(&mut payload, &deleted)
            .expect("tombstone")
            .expect("applied");

        let decoded = decode_table_payload(&payload).expect("decode");
        assert_eq!(
            decoded.rows.iter().map(|r| r.row_id).collect::<Vec<_>>(),
            vec![2, 3, 4, 5]
        );
    }

    #[test]
    fn split_table_payload_row_len_round_trips_flag() {
        let (is_tombstone, len) = split_table_payload_row_len(123);
        assert!(!is_tombstone);
        assert_eq!(len, 123);
        let (is_tombstone, len) =
            split_table_payload_row_len(123 | TABLE_PAYLOAD_ROW_TOMBSTONE_FLAG);
        assert!(is_tombstone);
        assert_eq!(len, 123);
    }

    #[test]
    fn mark_table_dirty_and_row_append_behaviour() {
        let mut runtime = EngineRuntime::empty(1);
        // create a non-temporary table schema and insert into catalog
        let col = ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let t = TableSchema {
            name: "t".to_string(),
            temporary: false,
            columns: vec![col.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t".to_string(), t);
        let mut v = runtime
            .catalog
            .tables
            .get("t")
            .cloned()
            .expect("expected test table");
        v.name = "v".to_string();
        runtime.catalog_mut().tables.insert("v".to_string(), v);

        runtime.mark_table_row_dirty("t", 3, 30, &[Value::Int64(30)]);
        assert!(runtime.paged_mutations.contains_key("t"));
        runtime.mark_table_row_deleted("t", 7);
        assert!(runtime.paged_mutations.contains_key("t"));

        runtime.dirty_tables_mut().insert("w".to_string());
        runtime.mark_table_row_dirty("w", 5, 50, &[Value::Int64(50)]);
        assert!(!runtime.paged_mutations.contains_key("w"));

        // Append-only dirty on a fresh table
        runtime.mark_table_row_appended("u"); // no-op since u doesn't exist; should not panic
        runtime.mark_table_row_appended("t");
        assert!(runtime.paged_mutations.contains_key("t"));

        // Now test escalation when append-only present
        runtime.mark_table_row_appended("v");
        runtime.mark_table_row_dirty("v", 1, 10, &[Value::Int64(10)]);
        assert!(runtime.paged_mutations.contains_key("v"));

        runtime.mark_table_row_deleted("v", 9);
        assert!(
            runtime
                .paged_mutations
                .get("v")
                .unwrap()
                .deleted_rows
                .contains(&9)
        );
        runtime.mark_table_row_appended("v");
        assert!(
            runtime
                .paged_mutations
                .get("v")
                .unwrap()
                .deleted_rows
                .contains(&9)
        );

        runtime.mark_table_row_deleted("u", 9);
        assert!(!runtime.paged_mutations.contains_key("u"));
        runtime.mark_table_row_deleted("t", 9);
        assert!(
            runtime
                .paged_mutations
                .get("t")
                .unwrap()
                .deleted_rows
                .contains(&9)
        );
    }

    #[test]
    fn apply_insert_index_updates_returns_error_for_missing_index() {
        let mut runtime = EngineRuntime::empty(2);
        let updates = vec![PendingIndexInsert::Trigram {
            name: "missing_idx".to_string(),
            row_id: 1,
            text: "x".to_string(),
        }];
        let res = runtime.apply_insert_index_updates(updates);
        assert!(res.is_err());
    }

    #[test]
    fn group_by_aggregates() {
        use crate::sql::parser::parse_sql_statement;

        let statement = parse_sql_statement(
            "SELECT g, COUNT(*) AS c, SUM(v) AS s FROM grp GROUP BY g ORDER BY g",
        )
        .expect("parsed");
        let mut runtime = EngineRuntime::empty(1);

        let col_g = ColumnSchema {
            name: "g".to_string(),
            column_type: ColumnType::Text,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let col_v = ColumnSchema {
            name: "v".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "grp".to_string(),
            temporary: false,
            columns: vec![col_g.clone(), col_v.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert("grp".to_string(), table);
        runtime.tables_mut().insert(
            "grp".to_string(),
            TableData::from_rows(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![Value::Text("a".to_string()), Value::Int64(10)],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![Value::Text("a".to_string()), Value::Int64(5)],
                },
                StoredRow {
                    row_id: 3,
                    values: vec![Value::Text("b".to_string()), Value::Int64(7)],
                },
            ])
            .into(),
        );

        let res = runtime
            .execute_read_statement(&statement, &[], 4096)
            .expect("execute");
        assert_eq!(res.rows().len(), 2);
        let row0 = &res.rows()[0];
        assert_eq!(row0.values().first(), Some(&Value::Text("a".to_string())));
        assert_eq!(row0.values().get(1), Some(&Value::Int64(2)));
        assert_eq!(row0.values().get(2), Some(&Value::Int64(15)));
    }

    #[test]
    fn distinct_order_limit_offset() {
        use crate::sql::parser::parse_sql_statement;
        let statement =
            parse_sql_statement("SELECT DISTINCT v FROM t2 ORDER BY v LIMIT 1 OFFSET 1")
                .expect("parsed");
        let mut runtime = EngineRuntime::empty(1);
        let col = ColumnSchema {
            name: "v".to_string(),
            column_type: ColumnType::Text,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table = TableSchema {
            name: "t2".to_string(),
            temporary: false,
            columns: vec![col.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime.catalog_mut().tables.insert("t2".to_string(), table);
        runtime.tables_mut().insert(
            "t2".to_string(),
            TableData::from_rows(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![Value::Text("x".to_string())],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![Value::Text("y".to_string())],
                },
                StoredRow {
                    row_id: 3,
                    values: vec![Value::Text("x".to_string())],
                },
            ])
            .into(),
        );
        let res = runtime
            .execute_read_statement(&statement, &[], 4096)
            .expect("execute");
        assert_eq!(res.rows().len(), 1);
        assert_eq!(
            res.rows()[0].values().first(),
            Some(&Value::Text("y".to_string()))
        );
    }

    #[test]
    fn simple_indexed_join_projection_query_positive() {
        use crate::sql::parser::parse_sql_statement;

        let mut runtime = EngineRuntime::empty(1);

        let col_a_id = ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let col_a_filter = ColumnSchema {
            name: "filter".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table_a = TableSchema {
            name: "a".to_string(),
            temporary: false,
            columns: vec![col_a_id.clone(), col_a_filter.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 1,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert("a".to_string(), table_a);
        runtime.tables_mut().insert(
            "a".to_string(),
            TableData::from_rows(vec![
                StoredRow {
                    row_id: 1,
                    values: vec![Value::Int64(1), Value::Int64(100)],
                },
                StoredRow {
                    row_id: 2,
                    values: vec![Value::Int64(2), Value::Int64(200)],
                },
            ])
            .into(),
        );

        let col_b_id = ColumnSchema {
            name: "id".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let col_b_ref = ColumnSchema {
            name: "ref".to_string(),
            column_type: ColumnType::Int64,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let col_b_payload = ColumnSchema {
            name: "payload".to_string(),
            column_type: ColumnType::Text,
            spatial_type: None,
            enum_type: None,
            nullable: false,
            default_sql: None,
            generated_sql: None,
            generated_stored: false,
            primary_key: false,
            unique: false,
            auto_increment: false,
            checks: Vec::new(),
            foreign_key: None,
        };
        let table_b = TableSchema {
            name: "b".to_string(),
            temporary: false,
            columns: vec![col_b_id.clone(), col_b_ref.clone(), col_b_payload.clone()],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            primary_key_columns: Vec::new(),
            next_row_id: 10,
            pk_index_root: None,
        };
        runtime
            .catalog_mut()
            .tables
            .insert("b".to_string(), table_b);
        runtime.tables_mut().insert(
            "b".to_string(),
            TableData::from_rows(vec![
                StoredRow {
                    row_id: 10,
                    values: vec![
                        Value::Int64(10),
                        Value::Int64(1),
                        Value::Text("p1".to_string()),
                    ],
                },
                StoredRow {
                    row_id: 20,
                    values: vec![
                        Value::Int64(20),
                        Value::Int64(2),
                        Value::Text("p2".to_string()),
                    ],
                },
            ])
            .into(),
        );

        let idx_a = IndexSchema {
            name: "a_filter_idx".to_string(),
            table_name: "a".to_string(),
            kind: IndexKind::Btree,
            unique: false,
            columns: vec![IndexColumn {
                column_name: Some("filter".to_string()),
                expression_sql: None,
            }],
            include_columns: vec![],
            predicate_sql: None,
            full_text: None,
            composite_key_v2: false,
            fresh: true,
        };
        let idx_b = IndexSchema {
            name: "b_ref_idx".to_string(),
            table_name: "b".to_string(),
            kind: IndexKind::Btree,
            unique: false,
            columns: vec![IndexColumn {
                column_name: Some("ref".to_string()),
                expression_sql: None,
            }],
            include_columns: vec![],
            predicate_sql: None,
            full_text: None,
            composite_key_v2: false,
            fresh: true,
        };
        runtime
            .catalog_mut()
            .indexes
            .insert(idx_a.name.clone(), idx_a);
        runtime
            .catalog_mut()
            .indexes
            .insert(idx_b.name.clone(), idx_b);

        let _ = runtime.rebuild_indexes(4096);

        let stmt = parse_sql_statement(
            "SELECT a.filter, b.payload FROM a JOIN b ON a.id = b.ref WHERE a.filter = 100",
        )
        .expect("parsed");
        let res = runtime
            .execute_read_statement(&stmt, &[], 4096)
            .expect("execute");
        assert_eq!(res.rows().len(), 1);
        assert_eq!(res.rows()[0].values().first(), Some(&Value::Int64(100)));
        assert_eq!(
            res.rows()[0].values().get(1),
            Some(&Value::Text("p1".to_string()))
        );
    }
    #[test]
    fn index_content_signature_detects_count_equal_key_changes() {
        let mut entries = BTreeMap::new();
        entries.insert(smallvec::smallvec![1_u8], 7_i64);
        let first = RuntimeIndex::Btree {
            keys: RuntimeBtreeKeys::UniqueEncoded(Arc::new(entries.clone()), BTreeSet::new()),
            covering: None,
        };
        entries.clear();
        entries.insert(smallvec::smallvec![2_u8], 7_i64);
        let second = RuntimeIndex::Btree {
            keys: RuntimeBtreeKeys::UniqueEncoded(Arc::new(entries), BTreeSet::new()),
            covering: None,
        };
        assert_ne!(first.content_signature(), second.content_signature());
    }

    #[test]
    fn unique_int64_bulk_removal_trims_edges_and_handles_interior_and_sparse() {
        let mut dense = UniqueInt64Keys::new();
        for id in 1..=5 {
            dense.insert(id, id);
        }
        dense.remove_row_ids(&BTreeSet::from([1, 2, 5]));
        assert_eq!(dense.get(&1), None);
        assert_eq!(dense.get(&2), None);
        assert_eq!(dense.get(&3), Some(3));
        assert_eq!(dense.get(&4), Some(4));
        assert_eq!(dense.get(&5), None);

        // An interior deletion materializes the dense identity range once.
        dense.remove_row_ids(&BTreeSet::from([3]));
        assert_eq!(dense.get(&3), None);
        assert_eq!(dense.get(&4), Some(4));

        // General unique mappings (key != row id) take the sparse path.
        let mut general = UniqueInt64Keys::new();
        general.insert(10, 100);
        general.insert(20, 200);
        general.insert(30, 300);
        general.remove_row_ids(&BTreeSet::from([100, 300]));
        assert_eq!(general.get(&10), None);
        assert_eq!(general.get(&20), Some(200));
        assert_eq!(general.get(&30), None);
    }

    #[test]
    fn non_unique_int64_bulk_removal_uses_contiguous_membership() {
        let mut keys = NonUniqueInt64Keys::new();
        for (key, row_id) in [(1, 10), (1, 11), (2, 20), (3, 30)] {
            keys.insert_row_id(key, row_id);
        }
        keys.remove_row_ids(&BTreeSet::from([10, 11]));
        assert!(keys.get(&1).is_none());
        assert_eq!(keys.get(&2).map(|row_ids| row_ids.to_vec()), Some(vec![20]));
        assert_eq!(keys.get(&3).map(|row_ids| row_ids.to_vec()), Some(vec![30]));
    }
}
