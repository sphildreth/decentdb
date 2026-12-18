//! Repeatable DDB-133 profile for 30 sequential single-row durable commits.
//!
//! Run with:
//!   cargo test -p decentdb --features bench-internals --test durable_single_row_profile -- --nocapture
//!
//! Reports phase wall-clock timing, sync counts, and I/O counts per commit for
//! `process_coordination=auto`, `required`, and the single-process contrast.

#![cfg(feature = "bench-internals")]

use std::time::{Duration, Instant};

use decentdb::benchmark::{VfsStatsScope, reset_vfs_stats, snapshot_vfs_stats};
use decentdb::{Db, DbConfig, ProcessCoordinationMode};
use tempfile::TempDir;

const COMMITS: usize = 30;

fn percentile(values: &mut [Duration], percentile: f64) -> Duration {
    values.sort_unstable();
    let index = ((values.len() - 1) as f64 * percentile).round() as usize;
    values[index]
}

#[test]
fn profile_30_single_row_full_sync_commits() {
    let _scope = VfsStatsScope::begin(true);
    for (label, mode) in [
        ("auto", ProcessCoordinationMode::Auto),
        ("required", ProcessCoordinationMode::Required),
        (
            "single_process_unsafe",
            ProcessCoordinationMode::SingleProcessUnsafe,
        ),
    ] {
        let dir = TempDir::new().expect("temp");
        let config = DbConfig {
            process_coordination: mode,
            write_queue_enabled: false,
            temp_dir: dir.path().to_path_buf(),
            ..DbConfig::default()
        };
        let path = dir.path().join(format!("single-row-{label}.ddb"));
        let db = Db::open_or_create(&path, config).expect("open");
        db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, payload TEXT NOT NULL)")
            .expect("create table");

        let mut begin_times = Vec::with_capacity(COMMITS);
        let mut insert_times = Vec::with_capacity(COMMITS);
        let mut commit_times = Vec::with_capacity(COMMITS);
        let total_started = Instant::now();
        let mut wal_sync_data = 0_u64;
        let mut wal_sync_metadata = 0_u64;
        let mut db_sync_data = 0_u64;
        let mut db_sync_metadata = 0_u64;
        let mut wal_write_calls = 0_u64;
        let mut wal_bytes_written = 0_u64;
        let mut wal_read_calls = 0_u64;
        let mut db_write_calls = 0_u64;
        let mut db_bytes_written = 0_u64;
        for index in 0..COMMITS {
            let started = Instant::now();
            db.execute("BEGIN").expect("begin");
            begin_times.push(started.elapsed());
            let started = Instant::now();
            db.execute_with_params(
                "INSERT INTO t VALUES ($1, $2)",
                &[
                    decentdb::Value::Int64(index as i64 + 1),
                    decentdb::Value::Text(format!("payload-{index}")),
                ],
            )
            .expect("insert");
            insert_times.push(started.elapsed());
            reset_vfs_stats();
            let started = Instant::now();
            db.execute("COMMIT").expect("commit");
            commit_times.push(started.elapsed());
            let stats = snapshot_vfs_stats();
            wal_sync_data += stats.wal.sync_data_calls;
            wal_sync_metadata += stats.wal.sync_metadata_calls;
            db_sync_data += stats.db.sync_data_calls;
            db_sync_metadata += stats.db.sync_metadata_calls;
            wal_write_calls += stats.wal.write_calls;
            wal_bytes_written += stats.wal.bytes_written;
            wal_read_calls += stats.wal.read_calls;
            db_write_calls += stats.db.write_calls;
            db_bytes_written += stats.db.bytes_written;
        }
        let total = total_started.elapsed();
        let mut begin_sorted = begin_times.clone();
        let mut insert_sorted = insert_times.clone();
        let mut commit_sorted = commit_times.clone();
        println!(
            "DDB-133 durable profile mode={label} commits={COMMITS} total={total:?} \
             begin_p50={:?} begin_p95={:?} insert_p50={:?} insert_p95={:?} \
             commit_p50={:?} commit_p95={:?} avg_commit={:?}",
            percentile(&mut begin_sorted, 0.5),
            percentile(&mut begin_sorted, 0.95),
            percentile(&mut insert_sorted, 0.5),
            percentile(&mut insert_sorted, 0.95),
            percentile(&mut commit_sorted, 0.5),
            percentile(&mut commit_sorted, 0.95),
            total / COMMITS as u32,
        );
        println!(
            "DDB-133 durable profile mode={label} per_commit_syncs \
             wal_data={:.2} wal_meta={:.2} db_data={:.2} db_meta={:.2} \
             wal_writes={:.2} wal_bytes={:.0} wal_reads={:.2} db_writes={:.2} db_bytes={:.0}",
            wal_sync_data as f64 / COMMITS as f64,
            wal_sync_metadata as f64 / COMMITS as f64,
            db_sync_data as f64 / COMMITS as f64,
            db_sync_metadata as f64 / COMMITS as f64,
            wal_write_calls as f64 / COMMITS as f64,
            wal_bytes_written as f64 / COMMITS as f64,
            wal_read_calls as f64 / COMMITS as f64,
            db_write_calls as f64 / COMMITS as f64,
            db_bytes_written as f64 / COMMITS as f64,
        );
        // Verify every committed row is visible and durable after reopen.
        drop(db);
        let db = Db::open_or_create(
            &path,
            DbConfig {
                process_coordination: mode,
                temp_dir: dir.path().to_path_buf(),
                ..DbConfig::default()
            },
        )
        .expect("reopen");
        let count = db
            .execute("SELECT COUNT(*) FROM t")
            .expect("count")
            .rows()
            .first()
            .and_then(|row| match row.values().first() {
                Some(decentdb::Value::Int64(value)) => Some(*value),
                _ => None,
            });
        assert_eq!(count, Some(COMMITS as i64));
    }
}
