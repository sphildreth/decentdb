//! Bounded-memory streaming bulk ingestion (DDB-82).

use decentdb::{BulkLoadStreamOptions, Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn strict_assertions_enabled() -> bool {
    std::env::var_os("DECENTDB_SANITIZER").is_none()
        && std::env::var_os("LLVM_PROFILE_FILE").is_none()
}

fn peak_rss_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        line.strip_prefix("VmHWM:")?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

#[test]
fn streaming_bulk_load_is_bounded_and_persists() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("stream.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open");
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, a TEXT, b TEXT)")
        .expect("create");
    let rows = 200_000_i64;
    let mut loader = db
        .begin_bulk_load(
            "t",
            &["id", "a", "b"],
            BulkLoadStreamOptions {
                batch_size: 10_000,
                checkpoint_every_batches: 5,
            },
        )
        .expect("begin");
    let started = Instant::now();
    for i in 1..=rows {
        loader
            .push_row(&[
                Value::Int64(i),
                Value::Text(format!("a-{i}")),
                Value::Text("x".repeat(100)),
            ])
            .expect("push");
    }
    let inserted = loader.finish().expect("finish");
    let elapsed = started.elapsed();
    assert_eq!(inserted, rows as u64);
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM t").expect("count").rows()[0].values(),
        &[Value::Int64(rows)]
    );
    if strict_assertions_enabled() {
        if let Some(peak) = peak_rss_kb() {
            assert!(
                peak < 512 * 1024,
                "peak RSS {peak} KiB should stay bounded by the batch size, not the table"
            );
        }
        assert!(
            elapsed < Duration::from_secs(30),
            "streaming ingest took {elapsed:?}"
        );
        let rows_per_second = rows as f64 / elapsed.as_secs_f64();
        assert!(
            rows_per_second >= 20_000.0,
            "streaming ingest throughput {rows_per_second:.0} rows/s is below the 20k rows/s debug-build gate"
        );
    }
    drop(db);

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen");
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM t").expect("count").rows()[0].values(),
        &[Value::Int64(rows)]
    );
    let row = db
        .execute("SELECT b FROM t WHERE id = 199991")
        .expect("point lookup");
    assert_eq!(row.rows().len(), 1);
    assert!(matches!(row.rows()[0].values()[0], Value::Text(ref text) if text.len() == 100));
}

#[test]
fn streaming_bulk_load_rejects_duplicate_primary_keys() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open");
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, a TEXT)")
        .expect("create");
    let mut loader = db
        .begin_bulk_load(
            "t",
            &["id", "a"],
            BulkLoadStreamOptions {
                batch_size: 2,
                checkpoint_every_batches: 0,
            },
        )
        .expect("begin");
    loader
        .push_row(&[Value::Int64(1), Value::Text("a".into())])
        .expect("first");
    let error = loader
        .push_row(&[Value::Int64(1), Value::Text("b".into())])
        .expect_err("duplicate primary key");
    assert!(error.to_string().contains("duplicate primary key"));
}

#[test]
fn streaming_bulk_load_requires_an_index_free_empty_table() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open");
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, a TEXT)")
        .expect("create");
    db.execute("CREATE INDEX ix_t_a ON t(a)").expect("index");
    let error = match db.begin_bulk_load("t", &["id", "a"], BulkLoadStreamOptions::default()) {
        Ok(_) => panic!("secondary index must be rejected"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("secondary indexes"));

    db.execute("CREATE TABLE u(id INT64 PRIMARY KEY, a TEXT)")
        .expect("create u");
    db.execute("INSERT INTO u VALUES (1, 'existing')")
        .expect("seed");
    let error = match db.begin_bulk_load("u", &["id", "a"], BulkLoadStreamOptions::default()) {
        Ok(_) => panic!("non-empty table must be rejected"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("empty target table"));
}

#[test]
fn streaming_bulk_load_supports_tables_without_primary_keys() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open");
    db.execute("CREATE TABLE logs(level TEXT, message TEXT)")
        .expect("create");
    let mut loader = db
        .begin_bulk_load(
            "logs",
            &["level", "message"],
            BulkLoadStreamOptions {
                batch_size: 2,
                checkpoint_every_batches: 0,
            },
        )
        .expect("begin");
    for i in 0..5 {
        loader
            .push_row(&[
                Value::Text("info".into()),
                Value::Text(format!("message-{i}")),
            ])
            .expect("push");
    }
    assert_eq!(loader.finish().expect("finish"), 5);
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM logs")
            .expect("count")
            .rows()[0]
            .values(),
        &[Value::Int64(5)]
    );
}

#[test]
fn streaming_crash_child() {
    let Some(path) = std::env::var_os("DDB82_CRASH_DB") else {
        return;
    };
    let db = Db::open_or_create(&path, DbConfig::default()).expect("child open");
    db.execute("CREATE TABLE IF NOT EXISTS t(id INT64 PRIMARY KEY, a TEXT, b TEXT)")
        .expect("child create");
    let mut loader = db
        .begin_bulk_load(
            "t",
            &["id", "a", "b"],
            BulkLoadStreamOptions {
                batch_size: 1_000,
                checkpoint_every_batches: 0,
            },
        )
        .expect("child begin");
    for i in 1..=100_000_i64 {
        loader
            .push_row(&[
                Value::Int64(i),
                Value::Text(format!("a-{i}")),
                Value::Text("x".repeat(100)),
            ])
            .expect("child push");
        if i == 5_000 {
            // Simulate SIGKILL after several committed batches.
            std::process::abort();
        }
    }
}

#[test]
fn streaming_ingest_survives_abrupt_process_death() {
    if std::env::var_os("DDB82_CRASH_DB").is_some() {
        return;
    }
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("crash.ddb");
    let status = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .args(["--exact", "streaming_crash_child", "--nocapture"])
        .env("DDB82_CRASH_DB", &path)
        .env(
            "LLVM_PROFILE_FILE",
            dir.path().join("aborted-child-%p.profraw"),
        )
        .status()
        .expect("spawn crash child");
    assert!(!status.success(), "crash child should abort");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("recover open");
    let integrity = db.execute("PRAGMA integrity_check").expect("integrity");
    assert_eq!(integrity.rows()[0].values(), &[Value::Text("ok".into())]);
    let count = match db.execute("SELECT COUNT(*) FROM t").expect("count").rows()[0].values()[0] {
        Value::Int64(count) => count,
        _ => panic!("count is not int"),
    };
    assert!(
        count > 0 && count <= 5_000,
        "unexpected recovered count {count}"
    );
    db.execute("INSERT INTO t VALUES (1000001, 'after', 'ok')")
        .expect("recovered database is writable");
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM t")
            .expect("count after")
            .rows()[0]
            .values(),
        &[Value::Int64(count + 1)]
    );
}
