use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use duckdb::Connection as DuckdbConnection;
use rusqlite::Connection as SqliteConnection;
use serde::Serialize;
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Workload constants
// ---------------------------------------------------------------------------
const INSERT_COUNT: usize = 100_000;
const READ_COUNT: usize = 100_000;
const COMMIT_COUNT: usize = 1000;
const JOIN_COUNT: usize = 1_000;
const JOIN_DATASET_COUNT: usize = 10_000;
const RANGE_SCAN_COUNT: usize = 10_000;
const AGGREGATE_COUNT: usize = 10_000;
const AGGREGATE_DISTINCT_USERS: usize = 10_000;
const POINT_READ_STRIDE: usize = 8_191;
const JOIN_READ_STRIDE: usize = 37;
const RANGE_SCAN_STRIDE: usize = 1_019;
const AGGREGATE_STRIDE: usize = 2_039;

// Number of independent benchmark runs for statistical sampling
const BENCH_RUNS: usize = 5;

// Concurrent-read configuration
const CONCURRENT_READ_THREADS: usize = 4;
const CONCURRENT_READS_PER_THREAD: usize = READ_COUNT / CONCURRENT_READ_THREADS;

const DECENTDB_BALANCED_DURABLE_PROFILE: &str = "decentdb_balanced_durable";
const DECENTDB_LOW_MEMORY_DURABLE_PROFILE: &str = "decentdb_low_memory_durable";
const DECENTDB_TUNED_DURABLE_PROFILE: &str = "decentdb_tuned_durable";
const DUCKDB_ENGINE_DEFAULT_PROFILE: &str = "duckdb_engine_default";
const SQLITE_WAL_FULL_PROFILE: &str = "sqlite_wal_full";

const DECENTDB_BALANCED_CACHE_MB: usize = 16;
const DECENTDB_LOW_MEMORY_CACHE_MB: usize = 4;
const DECENTDB_TUNED_CACHE_MB: usize = 64;

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn benchmark_storage_root() -> PathBuf {
    Path::new("../../target/embedded_compare").to_path_buf()
}

fn append_path_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn point_read_id(iteration: usize) -> usize {
    (iteration * POINT_READ_STRIDE) % INSERT_COUNT
}

fn join_read_id(iteration: usize) -> usize {
    (iteration * JOIN_READ_STRIDE) % JOIN_DATASET_COUNT
}

fn range_scan_params(iteration: usize) -> (usize, usize, usize) {
    let start = (iteration * RANGE_SCAN_STRIDE) % INSERT_COUNT;
    let end = (start + 100).min(INSERT_COUNT);
    let limit = 50;
    (start, end, limit)
}

fn aggregate_user_id(iteration: usize) -> usize {
    (iteration * AGGREGATE_STRIDE) % AGGREGATE_DISTINCT_USERS
}

fn aggregate_seed_amount(iteration: usize) -> f64 {
    (iteration % 100) as f64 + 0.5
}

fn p95_index(len: usize) -> usize {
    ((len as f64 * 0.95).ceil() as usize)
        .saturating_sub(1)
        .min(len.saturating_sub(1))
}

fn mean_f64(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

fn stddev_f64(values: &[f64]) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    let m = mean_f64(values);
    let variance = values.iter().map(|v| (v - m).powi(2)).sum::<f64>() / values.len() as f64;
    variance.sqrt()
}

// ---------------------------------------------------------------------------
// Data structures
// ---------------------------------------------------------------------------
#[derive(Serialize)]
struct BenchSummary {
    engines: BTreeMap<String, EngineMetrics>,
    metadata: BTreeMap<String, String>,
}

#[derive(Serialize, Default, Clone)]
struct EngineMetrics {
    read_p95_ms: f64,
    read_p95_stddev_ms: f64,
    join_p95_ms: f64,
    join_p95_stddev_ms: f64,
    commit_p95_ms: f64,
    commit_p95_stddev_ms: f64,
    insert_rows_per_sec: f64,
    insert_rps_stddev: f64,
    db_size_mb: f64,
    db_size_mb_main: f64,
    wal_size_mb: f64,
    db_plus_wal_size_mb: f64,
    // New metrics
    range_scan_p95_ms: f64,
    range_scan_p95_stddev_ms: f64,
    aggregate_p95_ms: f64,
    aggregate_p95_stddev_ms: f64,
    aggregate_cache_hits: u64,
    aggregate_cache_misses: u64,
    aggregate_cache_hit_rate: f64,
    aggregate_cache_status: String,
    concurrent_read_p95_ms: f64,
    concurrent_read_p95_stddev_ms: f64,
    concurrent_read_threads: usize,
}

#[derive(Clone, Copy, Default)]
struct StorageSizes {
    main_bytes: u64,
    wal_bytes: u64,
}

impl StorageSizes {
    fn total_bytes(self) -> u64 {
        self.main_bytes.saturating_add(self.wal_bytes)
    }
}

#[derive(Clone, Copy)]
enum DecentDbProfile {
    Balanced,
    LowMemory,
    Tuned,
}

impl DecentDbProfile {
    fn engine_name(&self) -> &'static str {
        match self {
            Self::Balanced => DECENTDB_BALANCED_DURABLE_PROFILE,
            Self::LowMemory => DECENTDB_LOW_MEMORY_DURABLE_PROFILE,
            Self::Tuned => DECENTDB_TUNED_DURABLE_PROFILE,
        }
    }
}

fn decentdb_config_for_profile(profile: DecentDbProfile, temp_dir: PathBuf) -> decentdb::DbConfig {
    let mut config = match profile {
        DecentDbProfile::Balanced => decentdb::DbConfig::balanced(),
        DecentDbProfile::LowMemory => decentdb::DbConfig::low_memory(),
        DecentDbProfile::Tuned => decentdb::DbConfig::tuned_durable(),
    };
    config.temp_dir = temp_dir;
    config.process_coordination = decentdb::ProcessCoordinationMode::SingleProcessUnsafe;
    config
}

trait DatabaseBenchmarker {
    fn name(&self) -> &'static str;
    fn setup(&mut self, path: &Path);
    fn insert_batch(&mut self) -> Vec<u64>; // returns per-run durations in ns
    fn random_reads(&mut self) -> Vec<u64>; // returns latencies in ns
    fn durable_commits(&mut self) -> Vec<u64>;
    fn join_reads(&mut self) -> Vec<u64>;
    fn range_scans(&mut self) -> Vec<u64>;
    fn aggregates(&mut self) -> Vec<u64>;
    fn aggregate_cache_metrics(&self) -> Option<decentdb::PreparedAggregateCacheMetrics> {
        None
    }
    fn concurrent_reads(&mut self, thread_count: usize) -> Vec<u64>;
    fn teardown(&mut self) -> StorageSizes;
}

// ---------------------------------------------------------------------------
// SQLite Implementation
// ---------------------------------------------------------------------------
struct SqliteBenchmarker {
    conn: Option<SqliteConnection>,
    db_path: PathBuf,
    join_seeded: bool,
}

impl SqliteBenchmarker {
    fn new() -> Self {
        Self {
            conn: None,
            db_path: PathBuf::new(),
            join_seeded: false,
        }
    }

    fn ensure_join_seeded(&mut self) {
        if self.join_seeded {
            return;
        }
        let conn = self.conn.as_mut().unwrap();
        let tx = conn.transaction().unwrap();
        {
            let mut users = tx
                .prepare("INSERT INTO join_users (id, name) VALUES (?, ?)")
                .unwrap();
            let mut profiles = tx
                .prepare("INSERT INTO join_profiles (id, bio) VALUES (?, ?)")
                .unwrap();
            for i in 0..JOIN_DATASET_COUNT {
                users
                    .execute(rusqlite::params![i as i64, format!("Join User {}", i)])
                    .unwrap();
                profiles
                    .execute(rusqlite::params![i as i64, format!("Bio {}", i)])
                    .unwrap();
            }
        }
        tx.commit().unwrap();
        self.join_seeded = true;
    }
}

impl DatabaseBenchmarker for SqliteBenchmarker {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn setup(&mut self, path: &Path) {
        self.db_path = path.join("sqlite.db");
        self.join_seeded = false;
        let conn = SqliteConnection::open(&self.db_path).unwrap();

        let journal_mode: String = conn
            .query_row("PRAGMA journal_mode=WAL;", [], |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode.to_ascii_lowercase(), "wal");
        conn.execute_batch(
            "PRAGMA synchronous=FULL;
             PRAGMA wal_autocheckpoint=0;
             CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
             CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, amount REAL);
             CREATE TABLE join_users (id INTEGER PRIMARY KEY, name TEXT);
             CREATE TABLE join_profiles (id INTEGER PRIMARY KEY, bio TEXT);",
        )
        .unwrap();
        let synchronous: i64 = conn
            .query_row("PRAGMA synchronous;", [], |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 2, "expected SQLite synchronous=FULL");
        let wal_autocheckpoint: i64 = conn
            .query_row("PRAGMA wal_autocheckpoint;", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            wal_autocheckpoint, 0,
            "expected SQLite wal_autocheckpoint=0"
        );

        conn.execute_batch("BEGIN").unwrap();
        {
            let mut seed = conn
                .prepare("INSERT INTO orders (id, user_id, amount) VALUES (?, ?, ?)")
                .unwrap();
            for i in 0..AGGREGATE_DISTINCT_USERS {
                seed.execute(rusqlite::params![
                    1_000_000_i64 + i as i64,
                    i as i64,
                    aggregate_seed_amount(i)
                ])
                .unwrap();
            }
        }
        conn.execute_batch("COMMIT").unwrap();

        self.conn = Some(conn);
    }

    fn insert_batch(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();

        let tx = conn.transaction().unwrap();
        let duration = {
            let mut stmt = tx
                .prepare("INSERT INTO users (id, name) VALUES (?, ?)")
                .unwrap();
            let start = Instant::now();
            for i in 0..INSERT_COUNT {
                stmt.execute(rusqlite::params![i as i64, format!("User {}", i)])
                    .unwrap();
            }
            start.elapsed()
        };
        tx.commit().unwrap();

        vec![duration.as_nanos() as u64]
    }

    fn random_reads(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(READ_COUNT);

        let mut stmt = conn.prepare("SELECT name FROM users WHERE id = ?").unwrap();
        let warmup_id = point_read_id(READ_COUNT / 2);
        let _warmup: String = stmt
            .query_row([warmup_id as i64], |row| row.get(0))
            .unwrap();
        for i in 0..READ_COUNT {
            let id = point_read_id(i);
            let start = Instant::now();
            let _name: String = stmt.query_row([id as i64], |row| row.get(0)).unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn durable_commits(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        conn.execute_batch("PRAGMA synchronous=FULL;").unwrap();

        let mut latencies = Vec::with_capacity(COMMIT_COUNT);

        let mut stmt = conn
            .prepare("INSERT INTO orders (id, user_id, amount) VALUES (?, ?, ?)")
            .unwrap();
        stmt.execute(rusqlite::params![-1, 0, 9.99]).unwrap();
        for i in 0..COMMIT_COUNT {
            let start = Instant::now();
            stmt.execute(rusqlite::params![i as i64, (i % 100) as i64, 9.99])
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn join_reads(&mut self) -> Vec<u64> {
        self.ensure_join_seeded();
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(JOIN_COUNT);

        let mut stmt = conn
            .prepare(
                "SELECT u.name, p.bio \
                 FROM join_users AS u \
                 JOIN join_profiles AS p ON u.id = p.id \
                 WHERE u.id = ?",
            )
            .unwrap();
        let warmup_id = join_read_id(JOIN_COUNT / 2);
        let _warmup: (String, String) = stmt
            .query_row([warmup_id as i64], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        for i in 0..JOIN_COUNT {
            let id = join_read_id(i);
            let start = Instant::now();
            let _row: (String, String) = stmt
                .query_row([id as i64], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn range_scans(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(RANGE_SCAN_COUNT);

        let mut stmt = conn
            .prepare("SELECT name FROM users WHERE id >= ? AND id < ? ORDER BY id LIMIT ?")
            .unwrap();
        let warmup = range_scan_params(RANGE_SCAN_COUNT / 2);
        let _warmup: Vec<String> = stmt
            .query_map([warmup.0 as i64, warmup.1 as i64, warmup.2 as i64], |row| {
                row.get(0)
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        for i in 0..RANGE_SCAN_COUNT {
            let (start_id, end_id, limit) = range_scan_params(i);
            let start = Instant::now();
            let _rows: Vec<String> = stmt
                .query_map([start_id as i64, end_id as i64, limit as i64], |row| {
                    row.get(0)
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn aggregates(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(AGGREGATE_COUNT);

        let mut stmt = conn
            .prepare("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = ?")
            .unwrap();
        let warmup = aggregate_user_id(AGGREGATE_COUNT / 2);
        let _warmup: (i64, f64) = stmt
            .query_row([warmup as i64], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        for i in 0..AGGREGATE_COUNT {
            let user_id = aggregate_user_id(i);
            let start = Instant::now();
            let _row: (i64, f64) = stmt
                .query_row([user_id as i64], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn concurrent_reads(&mut self, thread_count: usize) -> Vec<u64> {
        let db_path = self.db_path.clone();
        let mut handles = Vec::with_capacity(thread_count);

        for t in 0..thread_count {
            let path = db_path.clone();
            let handle = thread::spawn(move || {
                let conn = SqliteConnection::open(&path).unwrap();
                conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
                    .unwrap();
                let mut stmt = conn.prepare("SELECT name FROM users WHERE id = ?").unwrap();
                let mut latencies = Vec::with_capacity(CONCURRENT_READS_PER_THREAD);
                for i in 0..CONCURRENT_READS_PER_THREAD {
                    let id = point_read_id(i * thread_count + t);
                    let start = Instant::now();
                    let _name: String = stmt.query_row([id as i64], |row| row.get(0)).unwrap();
                    latencies.push(elapsed_nanos(start));
                }
                latencies
            });
            handles.push(handle);
        }

        let mut all = Vec::with_capacity(READ_COUNT);
        for h in handles {
            all.extend(h.join().unwrap());
        }
        all
    }

    fn teardown(&mut self) -> StorageSizes {
        if let Some(conn) = self.conn.as_mut() {
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .unwrap();
        }
        self.conn = None;
        let db_size = fs::metadata(&self.db_path).map(|m| m.len()).unwrap_or(0);
        let wal_path = append_path_suffix(&self.db_path, "-wal");
        let wal_size = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        StorageSizes {
            main_bytes: db_size,
            wal_bytes: wal_size,
        }
    }
}

// ---------------------------------------------------------------------------
// DuckDB Implementation
// ---------------------------------------------------------------------------
struct DuckDbBenchmarker {
    conn: Option<DuckdbConnection>,
    db_path: PathBuf,
    join_seeded: bool,
}

impl DuckDbBenchmarker {
    fn new() -> Self {
        Self {
            conn: None,
            db_path: PathBuf::new(),
            join_seeded: false,
        }
    }

    fn ensure_join_seeded(&mut self) {
        if self.join_seeded {
            return;
        }
        let conn = self.conn.as_mut().unwrap();
        conn.execute_batch("BEGIN TRANSACTION;").unwrap();
        {
            let mut users = conn
                .prepare("INSERT INTO join_users (id, name) VALUES (?, ?)")
                .unwrap();
            let mut profiles = conn
                .prepare("INSERT INTO join_profiles (id, bio) VALUES (?, ?)")
                .unwrap();
            for i in 0..JOIN_DATASET_COUNT {
                users
                    .execute(duckdb::params![i, format!("Join User {}", i)])
                    .unwrap();
                profiles
                    .execute(duckdb::params![i, format!("Bio {}", i)])
                    .unwrap();
            }
        }
        conn.execute_batch("COMMIT;").unwrap();
        self.join_seeded = true;
    }
}

impl DatabaseBenchmarker for DuckDbBenchmarker {
    fn name(&self) -> &'static str {
        DUCKDB_ENGINE_DEFAULT_PROFILE
    }

    fn setup(&mut self, path: &Path) {
        self.db_path = path.join("duck.db");
        self.join_seeded = false;
        let conn = DuckdbConnection::open(&self.db_path).unwrap();

        conn.execute_batch(
            "SET threads = 1;
              CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR);
              CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, amount DOUBLE);
              CREATE TABLE join_users (id INTEGER PRIMARY KEY, name VARCHAR);
              CREATE TABLE join_profiles (id INTEGER PRIMARY KEY, bio VARCHAR);",
        )
        .unwrap();

        conn.execute_batch("BEGIN TRANSACTION;").unwrap();
        {
            let mut seed = conn
                .prepare("INSERT INTO orders (id, user_id, amount) VALUES (?, ?, ?)")
                .unwrap();
            for i in 0..AGGREGATE_DISTINCT_USERS {
                seed.execute(duckdb::params![
                    1_000_000_i64 + i as i64,
                    i as i64,
                    aggregate_seed_amount(i)
                ])
                .unwrap();
            }
        }
        conn.execute_batch("COMMIT;").unwrap();

        self.conn = Some(conn);
    }

    fn insert_batch(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();

        conn.execute_batch("BEGIN TRANSACTION;").unwrap();
        let duration = {
            let mut stmt = conn
                .prepare("INSERT INTO users (id, name) VALUES (?, ?)")
                .unwrap();
            let start = Instant::now();
            for i in 0..INSERT_COUNT {
                stmt.execute(duckdb::params![i, format!("User {}", i)])
                    .unwrap();
            }
            start.elapsed()
        };
        conn.execute_batch("COMMIT;").unwrap();

        vec![duration.as_nanos() as u64]
    }

    fn random_reads(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(READ_COUNT);

        let mut stmt = conn.prepare("SELECT name FROM users WHERE id = ?").unwrap();
        let warmup_id = point_read_id(READ_COUNT / 2);
        let _warmup: String = stmt.query_row([warmup_id], |row| row.get(0)).unwrap();
        for i in 0..READ_COUNT {
            let id = point_read_id(i);
            let start = Instant::now();
            let _name: String = stmt.query_row([id], |row| row.get(0)).unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn durable_commits(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(COMMIT_COUNT);

        let mut stmt = conn
            .prepare("INSERT INTO orders (id, user_id, amount) VALUES (?, ?, ?)")
            .unwrap();
        stmt.execute(duckdb::params![-1, 0, 9.99]).unwrap();
        for i in 0..COMMIT_COUNT {
            let start = Instant::now();
            stmt.execute(duckdb::params![i, i % 100, 9.99]).unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn join_reads(&mut self) -> Vec<u64> {
        self.ensure_join_seeded();
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(JOIN_COUNT);

        let mut stmt = conn
            .prepare(
                "SELECT u.name, p.bio \
                 FROM join_users AS u \
                 JOIN join_profiles AS p ON u.id = p.id \
                 WHERE u.id = ?",
            )
            .unwrap();
        let warmup_id = join_read_id(JOIN_COUNT / 2);
        let _warmup: (String, String) = stmt
            .query_row([warmup_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        for i in 0..JOIN_COUNT {
            let id = join_read_id(i);
            let start = Instant::now();
            let _row: (String, String) = stmt
                .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn range_scans(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(RANGE_SCAN_COUNT);

        let mut stmt = conn
            .prepare("SELECT name FROM users WHERE id >= ? AND id < ? ORDER BY id LIMIT ?")
            .unwrap();
        let warmup = range_scan_params(RANGE_SCAN_COUNT / 2);
        let _warmup: Vec<String> = stmt
            .query_map([warmup.0, warmup.1, warmup.2], |row| row.get(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        for i in 0..RANGE_SCAN_COUNT {
            let (start_id, end_id, limit) = range_scan_params(i);
            let start = Instant::now();
            let _rows: Vec<String> = stmt
                .query_map([start_id, end_id, limit], |row| row.get(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn aggregates(&mut self) -> Vec<u64> {
        let conn = self.conn.as_mut().unwrap();
        let mut latencies = Vec::with_capacity(AGGREGATE_COUNT);

        let mut stmt = conn
            .prepare("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = ?")
            .unwrap();
        let warmup = aggregate_user_id(AGGREGATE_COUNT / 2);
        let _warmup: (i64, f64) = stmt
            .query_row([warmup], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        for i in 0..AGGREGATE_COUNT {
            let user_id = aggregate_user_id(i);
            let start = Instant::now();
            let _row: (i64, f64) = stmt
                .query_row([user_id], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn concurrent_reads(&mut self, _thread_count: usize) -> Vec<u64> {
        // DuckDB Connection is not Send; single-threaded fallback
        self.random_reads()
    }

    fn teardown(&mut self) -> StorageSizes {
        if let Some(conn) = self.conn.as_mut() {
            conn.execute_batch("CHECKPOINT;").unwrap();
        }
        self.conn = None;
        let db_size = fs::metadata(&self.db_path).map(|m| m.len()).unwrap_or(0);
        let wal_path = append_path_suffix(&self.db_path, ".wal");
        let wal_size = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        StorageSizes {
            main_bytes: db_size,
            wal_bytes: wal_size,
        }
    }
}

// ---------------------------------------------------------------------------
// DecentDB Implementation
// ---------------------------------------------------------------------------
struct DecentDbBenchmarker {
    db: Option<decentdb::Db>,
    db_path: PathBuf,
    join_seeded: bool,
    last_aggregate_cache_metrics: Option<decentdb::PreparedAggregateCacheMetrics>,
    profile: DecentDbProfile,
}

impl DecentDbBenchmarker {
    fn new(profile: DecentDbProfile) -> Self {
        Self {
            db: None,
            db_path: PathBuf::new(),
            join_seeded: false,
            last_aggregate_cache_metrics: None,
            profile,
        }
    }

    fn ensure_join_seeded(&mut self) {
        if self.join_seeded {
            return;
        }
        let db = self.db.as_ref().unwrap();
        let mut txn = db.transaction().unwrap();
        let users = txn
            .prepare("INSERT INTO join_users (id, name) VALUES ($1, $2);")
            .unwrap();
        let profiles = txn
            .prepare("INSERT INTO join_profiles (id, bio) VALUES ($1, $2);")
            .unwrap();
        for i in 0..JOIN_DATASET_COUNT {
            users
                .execute_in(
                    &mut txn,
                    &[
                        decentdb::Value::Int64(i as i64),
                        decentdb::Value::Text(format!("Join User {}", i)),
                    ],
                )
                .unwrap();
            profiles
                .execute_in(
                    &mut txn,
                    &[
                        decentdb::Value::Int64(i as i64),
                        decentdb::Value::Text(format!("Bio {}", i)),
                    ],
                )
                .unwrap();
        }
        txn.commit().unwrap();
        self.join_seeded = true;
    }
}

impl DatabaseBenchmarker for DecentDbBenchmarker {
    fn name(&self) -> &'static str {
        self.profile.engine_name()
    }

    fn setup(&mut self, path: &Path) {
        self.db_path = path.join("decent.db");
        self.join_seeded = false;

        let config = decentdb_config_for_profile(self.profile, path.to_path_buf());

        let db = decentdb::Db::create(&self.db_path, config).unwrap();

        db.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT);")
            .unwrap();
        db.execute("CREATE TABLE orders (id INT64 PRIMARY KEY, user_id INT64, amount FLOAT64);")
            .unwrap();
        db.execute("CREATE TABLE join_users (id INT64 PRIMARY KEY, name TEXT);")
            .unwrap();
        db.execute("CREATE TABLE join_profiles (id INT64 PRIMARY KEY, bio TEXT);")
            .unwrap();

        {
            let mut txn = db.transaction().unwrap();
            {
                let insert = txn
                    .prepare("INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3);")
                    .unwrap();
                let mut params = vec![
                    decentdb::Value::Int64(0),
                    decentdb::Value::Int64(0),
                    decentdb::Value::Float64(0.0),
                ];
                for i in 0..AGGREGATE_DISTINCT_USERS {
                    params[0] = decentdb::Value::Int64(1_000_000 + i as i64);
                    params[1] = decentdb::Value::Int64(i as i64);
                    params[2] = decentdb::Value::Float64(aggregate_seed_amount(i));
                    insert.execute_in_mut(&mut txn, &mut params).unwrap();
                }
            }
            txn.commit().unwrap();
        }

        self.db = Some(db);
    }

    fn insert_batch(&mut self) -> Vec<u64> {
        let db = self.db.as_ref().unwrap();
        let mut txn = db.transaction().unwrap();
        let insert = txn
            .prepare("INSERT INTO users (id, name) VALUES ($1, $2);")
            .unwrap();
        let mut params = vec![
            decentdb::Value::Int64(0),
            decentdb::Value::Text(String::new()),
        ];
        let start = Instant::now();
        for i in 0..INSERT_COUNT {
            params[0] = decentdb::Value::Int64(i as i64);
            params[1] = decentdb::Value::Text(format!("User {i}"));
            insert.execute_in_mut(&mut txn, &mut params).unwrap();
        }
        let duration = start.elapsed();
        txn.commit().unwrap();

        vec![duration.as_nanos() as u64]
    }

    fn random_reads(&mut self) -> Vec<u64> {
        let db = self.db.as_ref().unwrap();
        let select = db.prepare("SELECT name FROM users WHERE id = $1;").unwrap();
        let mut latencies = Vec::with_capacity(READ_COUNT);

        let warmup_id = point_read_id(READ_COUNT / 2);
        let _warmup = select
            .execute(&[decentdb::Value::Int64(warmup_id as i64)])
            .unwrap();
        for i in 0..READ_COUNT {
            let id = point_read_id(i);
            let start = Instant::now();
            let result = select
                .execute(&[decentdb::Value::Int64(id as i64)])
                .unwrap();
            assert_eq!(result.rows().len(), 1);
            let [decentdb::Value::Text(_name)] = result.rows()[0].values() else {
                panic!("expected one TEXT column from point lookup");
            };
            // Intentionally do NOT clone the string; we only verify shape.
            // This avoids heap-allocation overhead that skews latency.
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn durable_commits(&mut self) -> Vec<u64> {
        let db = self.db.as_ref().unwrap();

        let insert = db
            .prepare("INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3);")
            .unwrap();
        let mut latencies = Vec::with_capacity(COMMIT_COUNT);
        let mut params = vec![
            decentdb::Value::Int64(0),
            decentdb::Value::Int64(0),
            decentdb::Value::Float64(9.99),
        ];

        params[0] = decentdb::Value::Int64(-1);
        insert.execute_mut(&mut params).unwrap();

        for i in 0..COMMIT_COUNT {
            params[0] = decentdb::Value::Int64(i as i64);
            params[1] = decentdb::Value::Int64((i % 100) as i64);
            params[2] = decentdb::Value::Float64(9.99);
            let start = Instant::now();
            insert.execute_mut(&mut params).unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn join_reads(&mut self) -> Vec<u64> {
        self.ensure_join_seeded();
        let db = self.db.as_ref().unwrap();
        let join = db
            .prepare(
                "SELECT u.name, p.bio \
                 FROM join_users AS u \
                 JOIN join_profiles AS p ON u.id = p.id \
                 WHERE u.id = $1;",
            )
            .unwrap();
        let mut latencies = Vec::with_capacity(JOIN_COUNT);

        let warmup_id = join_read_id(JOIN_COUNT / 2);
        let _warmup = join
            .execute(&[decentdb::Value::Int64(warmup_id as i64)])
            .unwrap();
        for i in 0..JOIN_COUNT {
            let id = join_read_id(i);
            let start = Instant::now();
            let result = join.execute(&[decentdb::Value::Int64(id as i64)]).unwrap();
            assert_eq!(result.rows().len(), 1);
            let [decentdb::Value::Text(_name), decentdb::Value::Text(_bio)] =
                result.rows()[0].values()
            else {
                panic!("expected two TEXT columns from join lookup");
            };
            // No clone — measure engine latency, not heap allocator.
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn range_scans(&mut self) -> Vec<u64> {
        let db = self.db.as_ref().unwrap();
        let scan = db
            .prepare("SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY id LIMIT $3;")
            .unwrap();
        let mut latencies = Vec::with_capacity(RANGE_SCAN_COUNT);

        let warmup = range_scan_params(RANGE_SCAN_COUNT / 2);
        let _warmup = scan
            .execute(&[
                decentdb::Value::Int64(warmup.0 as i64),
                decentdb::Value::Int64(warmup.1 as i64),
                decentdb::Value::Int64(warmup.2 as i64),
            ])
            .unwrap();
        for i in 0..RANGE_SCAN_COUNT {
            let (start_id, end_id, limit) = range_scan_params(i);
            let start = Instant::now();
            let _result = scan
                .execute(&[
                    decentdb::Value::Int64(start_id as i64),
                    decentdb::Value::Int64(end_id as i64),
                    decentdb::Value::Int64(limit as i64),
                ])
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        latencies
    }

    fn aggregates(&mut self) -> Vec<u64> {
        let db = self.db.as_ref().unwrap();
        let agg = db
            .prepare("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = $1;")
            .unwrap();
        let mut latencies = Vec::with_capacity(AGGREGATE_COUNT);

        let warmup = aggregate_user_id(AGGREGATE_COUNT / 2);
        let _warmup = agg
            .execute(&[decentdb::Value::Int64(warmup as i64)])
            .unwrap();
        for i in 0..AGGREGATE_COUNT {
            let user_id = aggregate_user_id(i);
            let start = Instant::now();
            let _result = agg
                .execute(&[decentdb::Value::Int64(user_id as i64)])
                .unwrap();
            latencies.push(elapsed_nanos(start));
        }

        self.last_aggregate_cache_metrics = agg.aggregate_cache_metrics();
        latencies
    }

    fn aggregate_cache_metrics(&self) -> Option<decentdb::PreparedAggregateCacheMetrics> {
        self.last_aggregate_cache_metrics
    }

    fn concurrent_reads(&mut self, thread_count: usize) -> Vec<u64> {
        let db = Arc::new(self.db.as_ref().unwrap().clone());
        let mut handles = Vec::with_capacity(thread_count);

        for t in 0..thread_count {
            let db_clone = Arc::clone(&db);
            let handle = thread::spawn(move || {
                let select = db_clone
                    .prepare("SELECT name FROM users WHERE id = $1;")
                    .unwrap();
                let mut latencies = Vec::with_capacity(CONCURRENT_READS_PER_THREAD);
                for i in 0..CONCURRENT_READS_PER_THREAD {
                    let id = point_read_id(i * thread_count + t);
                    let start = Instant::now();
                    let result = select
                        .execute(&[decentdb::Value::Int64(id as i64)])
                        .unwrap();
                    assert_eq!(result.rows().len(), 1);
                    let [decentdb::Value::Text(_name)] = result.rows()[0].values() else {
                        panic!("expected one TEXT column from point lookup");
                    };
                    latencies.push(elapsed_nanos(start));
                }
                latencies
            });
            handles.push(handle);
        }

        let mut all = Vec::with_capacity(READ_COUNT);
        for h in handles {
            all.extend(h.join().unwrap());
        }
        all
    }

    fn teardown(&mut self) -> StorageSizes {
        if let Some(db) = self.db.as_ref() {
            db.checkpoint().unwrap();
        }
        self.db = None;
        let db_size = fs::metadata(&self.db_path).map(|m| m.len()).unwrap_or(0);
        let wal_path = append_path_suffix(&self.db_path, ".wal");
        let wal_size = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        StorageSizes {
            main_bytes: db_size,
            wal_bytes: wal_size,
        }
    }
}

// ---------------------------------------------------------------------------
// Statistical helpers
// ---------------------------------------------------------------------------

fn compute_p95_ms(latencies_ns: &mut [u64]) -> f64 {
    latencies_ns.sort_unstable();
    let p95_ns = latencies_ns[p95_index(latencies_ns.len())];
    p95_ns as f64 / 1_000_000.0
}

fn compute_insert_rps(durations_ns: &[u64]) -> f64 {
    let total_ns: u64 = durations_ns.iter().sum();
    if total_ns == 0 {
        return 0.0;
    }
    let total_sec = total_ns as f64 / 1_000_000_000.0;
    (INSERT_COUNT as f64) / total_sec
}

fn run_single(benchmarker: &mut dyn DatabaseBenchmarker) -> EngineMetrics {
    println!("Running benchmarks for {}...", benchmarker.name());

    let storage_root = benchmark_storage_root();
    fs::create_dir_all(&storage_root).unwrap();
    let temp_dir = TempDir::new_in(storage_root).unwrap();
    let mut metrics = EngineMetrics::default();

    // 1. Setup
    benchmarker.setup(temp_dir.path());

    // 2. Insert Throughput (one-shot, returns single duration)
    let insert_durations = benchmarker.insert_batch();
    metrics.insert_rows_per_sec = compute_insert_rps(&insert_durations);
    println!(
        "  -> Insert throughput: {:.0} rows/sec",
        metrics.insert_rows_per_sec
    );

    // 3. Point Reads
    let mut read_latencies = benchmarker.random_reads();
    metrics.read_p95_ms = compute_p95_ms(&mut read_latencies);
    println!("  -> Read p95: {:.6} ms", metrics.read_p95_ms);

    // 4. Durable Commits
    let mut commit_latencies = benchmarker.durable_commits();
    metrics.commit_p95_ms = compute_p95_ms(&mut commit_latencies);
    println!(
        "  -> Auto-commit insert p95: {:.6} ms",
        metrics.commit_p95_ms
    );

    // 5. Joins
    let mut join_latencies = benchmarker.join_reads();
    metrics.join_p95_ms = compute_p95_ms(&mut join_latencies);
    println!("  -> Join p95: {:.6} ms", metrics.join_p95_ms);

    // 6. Range scans
    let mut range_latencies = benchmarker.range_scans();
    metrics.range_scan_p95_ms = compute_p95_ms(&mut range_latencies);
    println!("  -> Range scan p95: {:.6} ms", metrics.range_scan_p95_ms);

    // 7. Aggregates
    let mut agg_latencies = benchmarker.aggregates();
    metrics.aggregate_p95_ms = compute_p95_ms(&mut agg_latencies);
    if let Some(cache) = benchmarker.aggregate_cache_metrics() {
        metrics.aggregate_cache_hits = cache.hits;
        metrics.aggregate_cache_misses = cache.misses;
        metrics.aggregate_cache_hit_rate = cache.hit_rate();
        println!(
            "  -> Aggregate cache: {} hits / {} misses ({:.2}%)",
            cache.hits,
            cache.misses,
            cache.hit_rate() * 100.0
        );
        assert!(
            cache.hit_rate() <= 0.01,
            "aggregate cache hit rate {:.2}% exceeds 1%; the aggregate metric is invalid",
            cache.hit_rate() * 100.0
        );
        metrics.aggregate_cache_status = "valid".to_string();
    } else {
        metrics.aggregate_cache_status = "not_applicable".to_string();
    }
    println!("  -> Aggregate p95: {:.6} ms", metrics.aggregate_p95_ms);

    // 8. Concurrent reads
    metrics.concurrent_read_threads = CONCURRENT_READ_THREADS;
    let mut concurrent_latencies = benchmarker.concurrent_reads(CONCURRENT_READ_THREADS);
    metrics.concurrent_read_p95_ms = compute_p95_ms(&mut concurrent_latencies);
    println!(
        "  -> Concurrent read p95 ({} threads): {:.6} ms",
        metrics.concurrent_read_threads, metrics.concurrent_read_p95_ms
    );

    // 9. Teardown & Size
    let storage = benchmarker.teardown();
    metrics.db_size_mb_main = storage.main_bytes as f64 / (1024.0 * 1024.0);
    metrics.wal_size_mb = storage.wal_bytes as f64 / (1024.0 * 1024.0);
    metrics.db_plus_wal_size_mb = storage.total_bytes() as f64 / (1024.0 * 1024.0);
    metrics.db_size_mb = metrics.db_plus_wal_size_mb;
    println!(
        "  -> DB Size: {:.2} MB main + {:.2} MB WAL = {:.2} MB",
        metrics.db_size_mb_main, metrics.wal_size_mb, metrics.db_plus_wal_size_mb
    );

    metrics
}

fn run_engine(benchmarker: &mut dyn DatabaseBenchmarker) -> EngineMetrics {
    let mut read_p95_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut join_p95_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut commit_p95_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut insert_rps_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut range_p95_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut agg_p95_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut agg_cache_hits: u64 = 0;
    let mut agg_cache_misses: u64 = 0;
    let mut agg_cache_measured = false;
    let mut concurrent_p95_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut db_size_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut db_size_main_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut wal_size_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);
    let mut db_plus_wal_size_samples: Vec<f64> = Vec::with_capacity(BENCH_RUNS);

    for run in 0..BENCH_RUNS {
        println!(
            "\n=== {} run {}/{} ===",
            benchmarker.name(),
            run + 1,
            BENCH_RUNS
        );
        let single = run_single(benchmarker);
        read_p95_samples.push(single.read_p95_ms);
        join_p95_samples.push(single.join_p95_ms);
        commit_p95_samples.push(single.commit_p95_ms);
        insert_rps_samples.push(single.insert_rows_per_sec);
        range_p95_samples.push(single.range_scan_p95_ms);
        agg_p95_samples.push(single.aggregate_p95_ms);
        agg_cache_hits = agg_cache_hits.saturating_add(single.aggregate_cache_hits);
        agg_cache_misses = agg_cache_misses.saturating_add(single.aggregate_cache_misses);
        agg_cache_measured |= single.aggregate_cache_status == "valid";
        concurrent_p95_samples.push(single.concurrent_read_p95_ms);
        db_size_samples.push(single.db_size_mb);
        db_size_main_samples.push(single.db_size_mb_main);
        wal_size_samples.push(single.wal_size_mb);
        db_plus_wal_size_samples.push(single.db_plus_wal_size_mb);
    }

    let aggregated = EngineMetrics {
        read_p95_ms: mean_f64(&read_p95_samples),
        read_p95_stddev_ms: stddev_f64(&read_p95_samples),
        join_p95_ms: mean_f64(&join_p95_samples),
        join_p95_stddev_ms: stddev_f64(&join_p95_samples),
        commit_p95_ms: mean_f64(&commit_p95_samples),
        commit_p95_stddev_ms: stddev_f64(&commit_p95_samples),
        insert_rows_per_sec: mean_f64(&insert_rps_samples),
        insert_rps_stddev: stddev_f64(&insert_rps_samples),
        range_scan_p95_ms: mean_f64(&range_p95_samples),
        range_scan_p95_stddev_ms: stddev_f64(&range_p95_samples),
        aggregate_p95_ms: mean_f64(&agg_p95_samples),
        aggregate_p95_stddev_ms: stddev_f64(&agg_p95_samples),
        aggregate_cache_hits: agg_cache_hits,
        aggregate_cache_misses: agg_cache_misses,
        aggregate_cache_hit_rate: if agg_cache_hits.saturating_add(agg_cache_misses) == 0 {
            0.0
        } else {
            agg_cache_hits as f64 / agg_cache_hits.saturating_add(agg_cache_misses) as f64
        },
        aggregate_cache_status: if agg_cache_measured {
            "valid".to_string()
        } else {
            "not_applicable".to_string()
        },
        concurrent_read_p95_ms: mean_f64(&concurrent_p95_samples),
        concurrent_read_p95_stddev_ms: stddev_f64(&concurrent_p95_samples),
        concurrent_read_threads: CONCURRENT_READ_THREADS,
        db_size_mb: mean_f64(&db_size_samples),
        db_size_mb_main: mean_f64(&db_size_main_samples),
        wal_size_mb: mean_f64(&wal_size_samples),
        db_plus_wal_size_mb: mean_f64(&db_plus_wal_size_samples),
    };

    println!("\n  === {} aggregated results ===", benchmarker.name());
    println!(
        "  -> Insert throughput: {:.0} +/- {:.0} rows/sec",
        aggregated.insert_rows_per_sec, aggregated.insert_rps_stddev
    );
    println!(
        "  -> Read p95: {:.6} +/- {:.6} ms",
        aggregated.read_p95_ms, aggregated.read_p95_stddev_ms
    );
    println!(
        "  -> Commit p95: {:.6} +/- {:.6} ms",
        aggregated.commit_p95_ms, aggregated.commit_p95_stddev_ms
    );
    println!(
        "  -> Join p95: {:.6} +/- {:.6} ms",
        aggregated.join_p95_ms, aggregated.join_p95_stddev_ms
    );
    println!(
        "  -> Range scan p95: {:.6} +/- {:.6} ms",
        aggregated.range_scan_p95_ms, aggregated.range_scan_p95_stddev_ms
    );
    println!(
        "  -> Aggregate p95: {:.6} +/- {:.6} ms (cache {} hits / {} misses, status {})",
        aggregated.aggregate_p95_ms,
        aggregated.aggregate_p95_stddev_ms,
        aggregated.aggregate_cache_hits,
        aggregated.aggregate_cache_misses,
        aggregated.aggregate_cache_status
    );
    println!(
        "  -> Concurrent read p95 ({} threads): {:.6} +/- {:.6} ms",
        aggregated.concurrent_read_threads,
        aggregated.concurrent_read_p95_ms,
        aggregated.concurrent_read_p95_stddev_ms
    );

    aggregated
}

fn main() {
    println!(
        "Starting Embedded DB Benchmarks ({} runs per engine)",
        BENCH_RUNS
    );

    let storage_root = benchmark_storage_root();
    let mut summary = BenchSummary {
        engines: BTreeMap::new(),
        metadata: BTreeMap::new(),
    };

    // Run ID
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    summary
        .metadata
        .insert("run_id".to_string(), run_id.to_string());

    summary
        .metadata
        .insert("os".to_string(), std::env::consts::OS.to_string());

    let mut cpu_model = std::env::consts::ARCH.to_string();
    if let Ok(cpu_info) = std::fs::read_to_string("/proc/cpuinfo") {
        if let Some(line) = cpu_info.lines().find(|l| l.starts_with("model name")) {
            if let Some(model) = line.split(':').nth(1) {
                cpu_model = model.trim().to_string();
            }
        }
    }
    summary.metadata.insert("machine".to_string(), cpu_model);
    summary.metadata.insert(
        "storage_root".to_string(),
        storage_root.display().to_string(),
    );

    // Durability profiles
    summary.metadata.insert(
        "durability_profile".to_string(),
        "engine_specific_with_profile_pairs".to_string(),
    );
    summary.metadata.insert(
        "sqlite_profile".to_string(),
        SQLITE_WAL_FULL_PROFILE.to_string(),
    );
    summary.metadata.insert(
        "sqlite_durability".to_string(),
        "wal+synchronous_full+wal_autocheckpoint_0".to_string(),
    );
    summary.metadata.insert(
        "decentdb_profile_balanced".to_string(),
        format!(
            "{}:wal_sync_full cache_size_mb={} process_coordination=single_process_unsafe",
            DECENTDB_BALANCED_DURABLE_PROFILE, DECENTDB_BALANCED_CACHE_MB
        ),
    );
    summary.metadata.insert(
        "decentdb_profile_default".to_string(),
        format!(
            "{}:wal_sync_full cache_size_mb={} process_coordination=single_process_unsafe",
            DECENTDB_BALANCED_DURABLE_PROFILE, DECENTDB_BALANCED_CACHE_MB
        ),
    );
    summary.metadata.insert(
        "decentdb_profile_low_memory".to_string(),
        format!(
            "{}:wal_sync_full cache_size_mb={} process_coordination=single_process_unsafe",
            DECENTDB_LOW_MEMORY_DURABLE_PROFILE, DECENTDB_LOW_MEMORY_CACHE_MB
        ),
    );
    summary.metadata.insert(
        "decentdb_profile_tuned".to_string(),
        format!(
            "{}:wal_sync_full cache_size_mb={} retain_paged_row_sources_after_commit=true paged_row_storage=false wal_autocheckpoint=0 process_coordination=single_process_unsafe",
            DECENTDB_TUNED_DURABLE_PROFILE, DECENTDB_TUNED_CACHE_MB
        ),
    );
    summary.metadata.insert(
        "duckdb_durability".to_string(),
        "engine_default".to_string(),
    );
    summary.metadata.insert(
        "duckdb_profile".to_string(),
        DUCKDB_ENGINE_DEFAULT_PROFILE.to_string(),
    );
    summary.metadata.insert(
        "duckdb_engine_note".to_string(),
        "engine-default durability and thread behavior are explicitly retained for this row"
            .to_string(),
    );
    summary.metadata.insert(
        "decentdb_durability".to_string(),
        "wal_sync_full".to_string(),
    );
    summary.metadata.insert(
        "decentdb_process_coordination".to_string(),
        "single_process_unsafe".to_string(),
    );
    summary.metadata.insert(
        "process_coordination_note".to_string(),
        "native cross-engine benchmarks are single-process comparisons; cross-process coordination overhead is measured separately"
            .to_string(),
    );
    summary
        .metadata
        .insert("process_state".to_string(), "warm_process".to_string());
    summary
        .metadata
        .insert("os_cache_state".to_string(), "unknown_os_cache".to_string());
    summary
        .metadata
        .insert("storage_state".to_string(), "reused_storage".to_string());

    // Benchmark scope disclaimers
    summary.metadata.insert(
        "benchmark_profile".to_string(),
        "single_thread_prepared_statement_oltp_with_concurrent_read_extension".to_string(),
    );
    summary.metadata.insert(
        "insert_workload".to_string(),
        "prepared_single_row_insert_loop_inside_one_explicit_transaction".to_string(),
    );
    summary.metadata.insert(
        "insert_timing_scope".to_string(),
        "prepared_transaction_body_excludes_begin_prepare_and_final_commit; durable commit cost is reported separately as commit_workload".to_string(),
    );
    summary.metadata.insert(
        "read_workload".to_string(),
        "prepared_point_lookup_with_value_materialization".to_string(),
    );
    summary.metadata.insert(
        "commit_workload".to_string(),
        "prepared_single_row_auto_commit_insert_p95".to_string(),
    );
    summary.metadata.insert(
        "join_workload".to_string(),
        "prepared_inner_join_lookup_with_value_materialization".to_string(),
    );
    summary.metadata.insert(
        "range_scan_workload".to_string(),
        "prepared_range_scan_50_rows_ordered".to_string(),
    );
    summary.metadata.insert(
        "aggregate_workload".to_string(),
        format!(
            "prepared_count_sum_aggregate_on_user_id with {} distinct user_id values over {} executions",
            AGGREGATE_DISTINCT_USERS, AGGREGATE_COUNT
        ),
    );
    summary.metadata.insert(
        "aggregate_cache_audit".to_string(),
        "the prepared scalar aggregate cache is keyed by snapshot, table state, row count, and parameter value with a 256-entry limit; the workload uses 10,000 distinct values so the headline aggregate metric cannot be dominated by cache hits"
            .to_string(),
    );
    summary.metadata.insert(
        "aggregate_cache_invalidation".to_string(),
        "aggregate_cache_status is valid only when the measured hit rate is <= 1%; the run asserts otherwise"
            .to_string(),
    );
    summary.metadata.insert(
        "read_cache_audit".to_string(),
        "point reads and concurrent reads use the prepared plan cache only; no prepared result cache can skip execution".to_string(),
    );
    summary.metadata.insert(
        "join_cache_audit".to_string(),
        "join lookups use the prepared plan cache only; no prepared result cache can skip execution".to_string(),
    );
    summary.metadata.insert(
        "range_scan_cache_audit".to_string(),
        "range scans use the prepared plan cache only; no prepared result cache can skip execution"
            .to_string(),
    );
    summary.metadata.insert(
        "commit_cache_audit".to_string(),
        "durable commits are writes and are not served by a prepared read cache".to_string(),
    );
    summary.metadata.insert(
        "concurrent_read_cache_audit".to_string(),
        "concurrent point reads use the prepared plan cache only; no prepared result cache can skip execution".to_string(),
    );
    summary.metadata.insert(
        "concurrent_read_workload".to_string(),
        format!(
            "{}_threads_each_doing_{}_prepared_point_lookups",
            CONCURRENT_READ_THREADS, CONCURRENT_READS_PER_THREAD
        ),
    );
    summary.metadata.insert(
        "read_pattern".to_string(),
        "deterministic_permutation".to_string(),
    );
    summary.metadata.insert(
        "size_measurement".to_string(),
        "db_plus_wal_after_checkpoint".to_string(),
    );
    summary.metadata.insert(
        "latency_capture_unit".to_string(),
        "nanoseconds".to_string(),
    );
    summary.metadata.insert(
        "latency_report_unit".to_string(),
        "milliseconds".to_string(),
    );
    summary
        .metadata
        .insert("statistical_runs".to_string(), BENCH_RUNS.to_string());
    summary.metadata.insert(
        "join_dataset_rows".to_string(),
        JOIN_DATASET_COUNT.to_string(),
    );

    // Methodology transparency notes
    summary.metadata.insert(
        "binding_parity_note".to_string(),
        "sqlite via rusqlite FFI; duckdb via duckdb-rs FFI; decentdb via native Rust API (zero FFI overhead in benchmark loop)".to_string(),
    );
    summary.metadata.insert(
        "hardware_class_note".to_string(),
        "native_linux_cpu; results may not generalize to embedded targets such as raspberry pi"
            .to_string(),
    );
    summary.metadata.insert(
        "wal_autocheckpoint_note".to_string(),
        "sqlite wal_autocheckpoint=0 is a benchmark-specific tuning; production defaults differ"
            .to_string(),
    );
    summary.metadata.insert(
        "duckdb_threads_note".to_string(),
        "duckdb forced to single thread; concurrent read test falls back to single-threaded for duckdb because Connection is not Send".to_string(),
    );
    summary.metadata.insert(
        "decentdb_clone_overhead_note".to_string(),
        "removed string.clone() on every read in this revision to eliminate heap-allocator skew"
            .to_string(),
    );

    // SQLite
    let mut sqlite = SqliteBenchmarker::new();
    summary
        .engines
        .insert(sqlite.name().to_string(), run_engine(&mut sqlite));

    // DuckDB
    let mut duckdb = DuckDbBenchmarker::new();
    summary
        .engines
        .insert(duckdb.name().to_string(), run_engine(&mut duckdb));

    // DecentDB
    let mut decentdb = DecentDbBenchmarker::new(DecentDbProfile::Balanced);
    summary
        .engines
        .insert(decentdb.name().to_string(), run_engine(&mut decentdb));

    let mut low_memory_decentdb = DecentDbBenchmarker::new(DecentDbProfile::LowMemory);
    summary.engines.insert(
        low_memory_decentdb.name().to_string(),
        run_engine(&mut low_memory_decentdb),
    );

    let mut tuned_decentdb = DecentDbBenchmarker::new(DecentDbProfile::Tuned);
    summary.engines.insert(
        tuned_decentdb.name().to_string(),
        run_engine(&mut tuned_decentdb),
    );

    let out_dir = Path::new("../../data");
    fs::create_dir_all(out_dir).unwrap();
    let json_path = out_dir.join("bench_summary.json");

    let json = serde_json::to_string_pretty(&summary).unwrap();
    fs::write(&json_path, json).unwrap();
    println!("\nWrote benchmark summary to {}", json_path.display());
}
