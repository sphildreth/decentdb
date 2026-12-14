//! Release-mode insert/cold-open measurement fixture for DDB-47.

use std::time::Instant;

use decentdb::{Db, DbConfig, Value, WalSyncMode};
use tempfile::TempDir;

const ROWS: usize = 100_000;

fn insert_throughput(config: DbConfig, dir: &std::path::Path, label: &str) -> (f64, u64) {
    let path = dir.join(format!("{label}.ddb"));
    let db = Db::open_or_create(&path, config).unwrap();
    db.execute("CREATE TABLE bench (id INT64 PRIMARY KEY, name TEXT, value FLOAT64)")
        .unwrap();
    let statement = db.prepare("INSERT INTO bench VALUES ($1, $2, $3)").unwrap();
    let start = Instant::now();
    db.begin_transaction().unwrap();
    for id in 0..ROWS {
        statement
            .execute(&[
                Value::Int64(id as i64 + 1),
                Value::Text(format!("name-{id}")),
                Value::Float64(id as f64 * 0.5),
            ])
            .unwrap();
    }
    db.commit_transaction().unwrap();
    let elapsed = start.elapsed();
    db.checkpoint().unwrap();
    let size = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    (ROWS as f64 / elapsed.as_secs_f64(), size)
}

fn cold_open_ms(config: DbConfig, path: &std::path::Path) -> f64 {
    let start = Instant::now();
    let db = Db::open(path, config).unwrap();
    let _ = db.execute("SELECT COUNT(*) FROM bench").unwrap();
    start.elapsed().as_secs_f64() * 1000.0
}

#[test]
fn measure_default_profiles_insert_and_cold_open() {
    let dir = TempDir::new().unwrap();
    let config = DbConfig {
        temp_dir: dir.path().to_path_buf(),
        process_coordination: decentdb::ProcessCoordinationMode::SingleProcessUnsafe,
        ..DbConfig::default()
    };
    let (default_rps, default_size) = insert_throughput(config.clone(), dir.path(), "default");

    let mut balanced = DbConfig::balanced();
    balanced.temp_dir = dir.path().to_path_buf();
    balanced.process_coordination = decentdb::ProcessCoordinationMode::SingleProcessUnsafe;
    let (balanced_rps, balanced_size) = insert_throughput(balanced.clone(), dir.path(), "balanced");

    let mut low = DbConfig::low_memory();
    low.temp_dir = dir.path().to_path_buf();
    low.process_coordination = decentdb::ProcessCoordinationMode::SingleProcessUnsafe;
    let (low_rps, low_size) = insert_throughput(low.clone(), dir.path(), "low_memory");

    let mut tuned = DbConfig::tuned_durable();
    tuned.temp_dir = dir.path().to_path_buf();
    tuned.process_coordination = decentdb::ProcessCoordinationMode::SingleProcessUnsafe;
    let (tuned_rps, tuned_size) = insert_throughput(tuned.clone(), dir.path(), "tuned");

    // Diagnostic only: never a shipped durability mode. This isolates fsync cost.
    let mut unsynced = config.clone();
    unsynced.wal_sync_mode = WalSyncMode::Normal;
    let (unsynced_rps, _) = insert_throughput(unsynced, dir.path(), "diagnostic_off");

    let cold_default = cold_open_ms(config.clone(), &dir.path().join("default.ddb"));
    let cold_balanced = cold_open_ms(balanced, &dir.path().join("balanced.ddb"));
    let cold_low = cold_open_ms(low, &dir.path().join("low_memory.ddb"));
    let cold_tuned = cold_open_ms(tuned, &dir.path().join("tuned.ddb"));

    println!(
        "insert profile sweep rows={ROWS} default_rps={default_rps:.0} balanced_rps={balanced_rps:.0} \
         low_memory_rps={low_rps:.0} tuned_rps={tuned_rps:.0} diagnostic_off_rps={unsynced_rps:.0} \
         sizes_bytes=[{default_size},{balanced_size},{low_size},{tuned_size}] \
         cold_open_ms=[{cold_default:.2},{cold_balanced:.2},{cold_low:.2},{cold_tuned:.2}]"
    );
    assert!(default_rps > 0.0);
    assert!(cold_default > 0.0);
}

#[test]
fn sweep_cache_sizes_for_insert_cold_open_and_size() {
    let dir = TempDir::new().unwrap();
    for cache_mb in [4usize, 6, 8, 16, 24, 32, 64] {
        let config = DbConfig {
            cache_size_mb: cache_mb,
            temp_dir: dir.path().to_path_buf(),
            process_coordination: decentdb::ProcessCoordinationMode::SingleProcessUnsafe,
            ..DbConfig::default()
        };
        let label = format!("cache_{cache_mb}");
        let (rps, size) = insert_throughput(config.clone(), dir.path(), &label);
        let cold = cold_open_ms(config, &dir.path().join(format!("{label}.ddb")));
        println!(
            "cache_sweep cache_mb={cache_mb} insert_rps={rps:.0} cold_open_ms={cold:.2} bytes={size}"
        );
    }
}
