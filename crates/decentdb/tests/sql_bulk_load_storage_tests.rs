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
    bulk.checkpoint().expect("compaction checkpoint");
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
    prepared.checkpoint().expect("compaction checkpoint");
    let prepared_count = prepared
        .execute("SELECT COUNT(*) FROM events")
        .expect("count");
    assert_eq!(prepared_count.rows()[0].values()[0], Value::Int64(ROWS));

    let ratio = file_len(&bulk_path) as f64 / file_len(&prepared_path) as f64;
    // The paged bulk path compresses chunks at write time; the prepared path
    // for an INTEGER PRIMARY KEY table keeps its legacy payload uncompressed
    // until a compaction that intentionally skips pk-indexed tables. The guard
    // is therefore one-sided: streaming bulk must never inflate storage.
    assert!(
        ratio <= 1.10,
        "streaming bulk load inflated storage: ratio {ratio:.3} (bulk {} bytes, prepared {} bytes)",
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

fn wide_row(id: i64) -> Vec<Value> {
    vec![
        Value::Int64(id),
        Value::Text(format!("gid-{id:012}")),
        Value::Text(format!("Release {id}")),
        Value::Int64(id % 997),
        Value::Int64(id % 4_193),
        Value::Int64(id % 7),
        Value::Int64(id % 11),
        Value::Int64(id % 13),
        Value::Int64(id % 17),
        if id % 3 == 0 {
            Value::Null
        } else {
            Value::Text(format!("{:012}", id))
        },
        Value::Text(String::new()),
        Value::Int64(0),
        Value::Int64(-1),
        if id % 5 == 0 {
            Value::Null
        } else {
            Value::Text("2026-01-01 00:00:00".into())
        },
    ]
}

#[test]
fn streaming_bulk_load_matches_prepared_for_non_pk_wide_nullable_tables() {
    const ROWS: i64 = 30_000;
    let dir = TempDir::new().expect("temp");
    let bulk_path = dir.path().join("wide_bulk.ddb");
    let prepared_path = dir.path().join("wide_prepared.ddb");
    const SCHEMA: &str = "CREATE TABLE release (\
        id INT64 NOT NULL, gid TEXT NOT NULL, name TEXT NOT NULL, \
        artist_credit INT64 NOT NULL, release_group INT64 NOT NULL, \
        status INT64, packaging INT64, language INT64, script INT64, \
        barcode TEXT, comment TEXT NOT NULL DEFAULT '', \
        edits_pending INT64 NOT NULL DEFAULT 0, quality INT64 NOT NULL DEFAULT -1, \
        last_updated TEXT)";
    let columns = [
        "id",
        "gid",
        "name",
        "artist_credit",
        "release_group",
        "status",
        "packaging",
        "language",
        "script",
        "barcode",
        "comment",
        "edits_pending",
        "quality",
        "last_updated",
    ];

    let bulk = Db::open_or_create(&bulk_path, config()).expect("open bulk");
    bulk.execute(SCHEMA).expect("schema");
    let mut loader = bulk
        .begin_bulk_load(
            "release",
            &columns,
            BulkLoadStreamOptions {
                batch_size: 5_000,
                checkpoint_every_batches: 0,
            },
        )
        .expect("begin bulk load");
    for id in 1..=ROWS {
        loader.push_row(&wide_row(id)).expect("push");
    }
    loader.finish().expect("finish");
    bulk.checkpoint_wal().expect("checkpoint");
    bulk.checkpoint().expect("compaction checkpoint");
    let bulk_info = bulk.storage_info().expect("bulk info");
    let bulk_header = Db::read_header_info(&bulk_path).expect("bulk header");

    let prepared = Db::open_or_create(&prepared_path, config()).expect("open prepared");
    prepared.execute(SCHEMA).expect("schema");
    let mut id = 1;
    while id <= ROWS {
        let end = (id + 5_000 - 1).min(ROWS);
        let mut txn = prepared.transaction().expect("txn");
        let placeholders = (1..=columns.len())
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let insert = txn
            .prepare(&format!("INSERT INTO release VALUES ({placeholders})"))
            .expect("prepare");
        for row in id..=end {
            insert.execute_in(&mut txn, &wide_row(row)).expect("insert");
        }
        txn.commit().expect("commit");
        id = end + 1;
    }
    prepared.checkpoint_wal().expect("checkpoint");
    prepared.checkpoint().expect("compaction checkpoint");
    let prepared_info = prepared.storage_info().expect("prepared info");
    let prepared_header = Db::read_header_info(&prepared_path).expect("prepared header");

    for db in [&bulk, &prepared] {
        assert_eq!(
            db.execute("SELECT COUNT(*) FROM release")
                .expect("count")
                .rows()[0]
                .values()[0],
            Value::Int64(ROWS)
        );
        let null_row = db
            .execute("SELECT barcode, last_updated FROM release WHERE id = 3")
            .expect("null lookup");
        assert_eq!(
            null_row.rows()[0].values(),
            &[Value::Null, Value::Text("2026-01-01 00:00:00".into())]
        );
        let text_row = db
            .execute("SELECT barcode FROM release WHERE id = 4")
            .expect("text lookup");
        assert_eq!(
            text_row.rows()[0].values(),
            &[Value::Text("000000000004".into())]
        );
    }

    let bulk_bytes = file_len(&bulk_path);
    let prepared_bytes = file_len(&prepared_path);
    let bulk_data_pages = bulk_info
        .page_count
        .saturating_sub(bulk_header.freelist_page_count);
    let prepared_data_pages = prepared_info
        .page_count
        .saturating_sub(prepared_header.freelist_page_count);
    let ratio = bulk_data_pages as f64 / prepared_data_pages.max(1) as f64;
    assert!(
        (0.90..=1.10).contains(&ratio),
        "wide non-PK streaming storage ratio {ratio:.3} \
         (bulk {bulk_bytes} bytes / {bulk_data_pages} live pages, \
          prepared {prepared_bytes} bytes / {prepared_data_pages} live pages)"
    );
    assert!(
        bulk_header.freelist_page_count <= bulk_info.page_count / 20,
        "wide bulk load left {} freelist pages of {}",
        bulk_header.freelist_page_count,
        bulk_info.page_count
    );
}
