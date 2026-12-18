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
    read_deferred_row_by_id_from_table_payload, read_deferred_stored_row_by_id,
    read_table_page_manifest_from_state, rewrite_paged_table_from_manifest,
    rewrite_paged_table_from_resident, simple_trigram_lookup,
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
fn deferred_native_table_row_read_uses_clustered_btree() -> crate::error::Result<()> {
    use crate::btree::table::TableBtree;
    use crate::storage::page::InMemoryPageStore;

    let mut tree = TableBtree::new(InMemoryPageStore::new(4096));
    tree.insert_row(1, vec![Value::Int64(1), Value::Text("one".into())])?;
    tree.insert_row(3, vec![Value::Int64(3), Value::Text("three".into())])?;
    let (store, root) = tree.into_parts();
    let schema = crate::catalog::TableSchema {
        name: "native_orders".to_string(),
        temporary: false,
        columns: Vec::new(),
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        primary_key_columns: Vec::new(),
        next_row_id: 4,
        pk_index_root: None,
    };
    let state = PersistedTableState {
        pointer: OverflowPointer {
            head_page_id: root.expect("native root"),
            logical_len: 0,
            flags: 0,
        }
        .with_table_page_btree(true),
        row_count: 2,
        ..PersistedTableState::default()
    };
    let row = read_deferred_stored_row_by_id(&store, state, &schema, 3, false, None)?
        .expect("native row");
    assert_eq!(
        row.values,
        vec![Value::Int64(3), Value::Text("three".into())]
    );
    assert!(read_deferred_stored_row_by_id(&store, state, &schema, 2, false, None)?.is_none());
    Ok(())
}

include!("part01.rs");
include!("part02.rs");
include!("part03.rs");
include!("part04.rs");
include!("part05.rs");
