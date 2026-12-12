//! DDB-105: streaming bulk loading must not inflate the on-disk database or
//! defer every checkpoint until the load finishes.

use decentdb::{BulkLoadStreamOptions, Db, DbConfig, Value};
use std::path::Path;
use tempfile::TempDir;

const ROWS: i64 = 200_000;
const SCHEMA: &str = "CREATE TABLE events (id INT64 PRIMARY KEY, gid TEXT NOT NULL, \
                      bucket INT64 NOT NULL)";

fn config() -> DbConfig {
    DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        ..DbConfig::default()
    }
}

fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).expect("metadata").len()
}

fn value(id: i64) -> [Value; 3] {
    [
        Value::Int64(id),
        Value::Text(format!("user-{id:012}")),
        Value::Int64(id % 17),
    ]
}

fn seed_prepared(db: &Db, rows: i64) {
    let mut id = 1;
    while id <= rows {
        let end = (id + 50_000 - 1).min(rows);
        let mut txn = db.transaction().expect("txn");
        let insert = txn
            .prepare("INSERT INTO events VALUES ($1, $2, $3)")
            .expect("prepare");
        for row in id..=end {
            insert.execute_in(&mut txn, &value(row)).expect("insert");
        }
        txn.commit().expect("commit");
        id = end + 1;
    }
}

fn seed_streaming(db: &Db, rows: i64) {
    let mut loader = db
        .begin_bulk_load(
            "events",
            &["id", "gid", "bucket"],
            BulkLoadStreamOptions {
                batch_size: 50_000,
                checkpoint_every_batches: 0,
            },
        )
        .expect("begin bulk load");
    for row in 1..=rows {
        loader.push_row(&value(row)).expect("push");
    }
    loader.finish().expect("finish");
}

#[test]
fn streaming_bulk_load_matches_prepared_batch_storage_size() {
    let dir = TempDir::new().expect("temp");
    let bulk_path = dir.path().join("bulk.ddb");
    let prepared_path = dir.path().join("prepared.ddb");

    let bulk = Db::open_or_create(&bulk_path, config()).expect("open bulk");
    bulk.execute(SCHEMA).expect("schema");
    seed_streaming(&bulk, ROWS);
    bulk.checkpoint_wal().expect("checkpoint");
    let bulk_info = bulk.storage_info().expect("info");
    let bulk_header = Db::read_header_info(&bulk_path).expect("header");
    let bulk_count = bulk.execute("SELECT COUNT(*) FROM events").expect("count");
    assert_eq!(bulk_count.rows()[0].values()[0], Value::Int64(ROWS));
    assert!(
        bulk_info.wal_file_size <= 1_048_576,
        "bulk load left a large WAL behind: {} bytes",
        bulk_info.wal_file_size
    );
    assert!(
        bulk_header.freelist_page_count <= bulk_info.page_count / 20,
        "bulk load left {} freelist pages of {} total",
        bulk_header.freelist_page_count,
        bulk_info.page_count
    );

    let prepared = Db::open_or_create(&prepared_path, config()).expect("open prepared");
    prepared.execute(SCHEMA).expect("schema");
    seed_prepared(&prepared, ROWS);
    prepared.checkpoint_wal().expect("checkpoint");
    let prepared_count = prepared
        .execute("SELECT COUNT(*) FROM events")
        .expect("count");
    assert_eq!(prepared_count.rows()[0].values()[0], Value::Int64(ROWS));

    let ratio = file_len(&bulk_path) as f64 / file_len(&prepared_path) as f64;
    assert!(
        (0.90..=1.10).contains(&ratio),
        "streaming bulk load storage ratio {ratio:.3} (bulk {} bytes, prepared {} bytes)",
        file_len(&bulk_path),
        file_len(&prepared_path)
    );
}

#[test]
fn streaming_bulk_load_bounds_wal_between_batches() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("bounded.ddb");
    let db = Db::open_or_create(
        &path,
        DbConfig {
            wal_checkpoint_threshold_bytes: 262_144,
            ..config()
        },
    )
    .expect("open");
    db.execute(SCHEMA).expect("schema");
    let mut loader = db
        .begin_bulk_load(
            "events",
            &["id", "gid", "bucket"],
            BulkLoadStreamOptions {
                batch_size: 5_000,
                checkpoint_every_batches: 0,
            },
        )
        .expect("begin bulk load");
    for row in 1..=60_000 {
        loader.push_row(&value(row)).expect("push");
    }
    let wal_size = db.storage_info().expect("info").wal_file_size;
    assert!(
        wal_size < 2 * 262_144,
        "bulk load did not checkpoint at the WAL threshold: {wal_size} bytes"
    );
    loader.finish().expect("finish");
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events")
            .expect("count")
            .rows()[0]
            .values()[0],
        Value::Int64(60_000)
    );
}

#[test]
fn checkpoint_compaction_does_not_inflate_merged_paged_tables() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("compacted.ddb");
    let db = Db::open_or_create(&path, config()).expect("open");
    db.execute("CREATE TABLE small (id INT64 PRIMARY KEY, b INT64 NOT NULL)")
        .expect("schema");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO small VALUES ($1, $2)")
        .expect("prepare");
    for id in 1..=200_000_i64 {
        insert
            .execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id % 7)])
            .expect("insert");
    }
    txn.commit().expect("commit");
    db.checkpoint_wal().expect("checkpoint");
    db.execute("DELETE FROM small WHERE id % 100 = 0")
        .expect("delete");
    db.checkpoint_wal().expect("checkpoint after delete");
    let before = file_len(&path);
    db.checkpoint().expect("compaction checkpoint");
    let after = file_len(&path);
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM small")
            .expect("count")
            .rows()[0]
            .values()[0],
        Value::Int64(198_000)
    );
    let ratio = after as f64 / before as f64;
    assert!(
        ratio <= 1.27,
        "checkpoint compaction inflated merged paged storage: {before} -> {after} ({ratio:.3}x)"
    );
    let info = db.storage_info().expect("info");
    let header = Db::read_header_info(&path).expect("header");
    assert!(
        header.freelist_page_count < info.page_count.max(1),
        "compaction must keep the freelist consistent"
    );
}
