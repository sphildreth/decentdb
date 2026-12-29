use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

use crate::catalog::{
    ColumnSchema, ColumnType, IndexKind, IndexSchema, TableSchema, TableStats, ViewSchema,
};
use crate::config::DbConfig;
use crate::db::SqlTxnSlot;
use crate::error::{DbError, Result};
use crate::exec::{
    EngineRuntime, PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD, PersistedTableState,
    RuntimeBtreeKeys, RuntimeIndex, TableData, TableRowSource, decode_paged_table_manifest_payload,
};
use crate::record::overflow::{OverflowPointer, OverflowTailInfo, read_overflow};
use crate::storage::DatabaseHeader;
use crate::storage::header::DB_HEADER_SIZE;
use crate::storage::page::{PageId, PageStore};

use crate::exec::dml::{
    PreparedInsertColumn, PreparedInsertValueSource, PreparedSimpleInsert,
    buffered_paged_insert_row_count, prepared_unconditional_index_fast_path_count,
    reset_buffered_paged_insert_row_count, reset_prepared_unconditional_index_fast_path_count,
};
use crate::sql::parser::parse_sql_statement;
use crate::{BulkLoadOptions, Db, QueuedWriteOptions, Value, WalSyncMode};

use super::{
    PAGED_ROW_SOURCE_HEAP_RELEASE_THRESHOLD, PreparedInsertCache,
    RESIDENT_COMMIT_HEAP_RELEASE_THRESHOLD, StatementCache, TempSchemaState,
    explicit_schema_batch_fast_path_count, force_next_bootstrap_sync_spawn_failure,
    paged_row_source_heap_release_count, parse_simple_count_star_sql,
    parse_simple_grouped_count_sql, parse_simple_ordered_limit_offset_select_sql,
    parse_simple_row_id_projection_sql, parse_simple_row_id_range_projection_sql,
    reset_paged_row_source_heap_release_count, reset_schema_batch_fixed_cost_counters,
    schema_batch_fixed_cost_counters, should_release_freed_paged_row_source_heap,
    simple_single_statement_fast_path_sql, split_sql_batch,
};

#[derive(Debug)]
struct PagerReadStore<'a> {
    db: &'a Db,
}

include!("part01.rs");
include!("part02.rs");
include!("part03.rs");
include!("part04.rs");
include!("part05.rs");
include!("part06.rs");
include!("part07.rs");
include!("part08.rs");
include!("part09.rs");
include!("part10.rs");
include!("part11.rs");
include!("part12.rs");
include!("part13.rs");
include!("part14.rs");
include!("part15.rs");
include!("part16.rs");
include!("part17.rs");
include!("part18.rs");
include!("part19.rs");
