//! Shared harness utilities: argument parsing, RSS sampling, metrics, file sizes.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use decentdb::{DbConfig, WalSyncMode};
use serde::Serialize;

#[derive(Clone, Debug, Default)]
pub struct Args {
    pub command: String,
    pub values: HashMap<String, String>,
    pub flags: Vec<String>,
}

impl Args {
    pub fn parse() -> Self {
        let mut raw = std::env::args().skip(1).peekable();
        let command = raw.next().unwrap_or_default();
        let mut values = HashMap::new();
        let mut flags = Vec::new();
        while let Some(arg) = raw.next() {
            if let Some(key) = arg.strip_prefix("--") {
                let key = key.replace('-', "_");
                if let Some((k, v)) = key.split_once('=') {
                    values.insert(k.to_string(), v.to_string());
                } else if let Some(next) = raw.peek()
                    && !next.starts_with("--")
                {
                    values.insert(key, raw.next().unwrap());
                } else {
                    flags.push(key);
                }
            }
        }
        Self {
            command,
            values,
            flags,
        }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    pub fn s(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_string()
    }

    pub fn u(&self, key: &str, default: u64) -> u64 {
        self.get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    pub fn i(&self, key: &str, default: i64) -> i64 {
        self.get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    pub fn f(&self, key: &str, default: f64) -> f64 {
        self.get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    pub fn has(&self, key: &str) -> bool {
        self.flags.iter().any(|f| f == key)
    }

    pub fn required(&self, key: &str) -> String {
        self.get(key)
            .unwrap_or_else(|| panic!("missing required argument --{key}"))
            .to_string()
    }
}

pub fn db_config(args: &Args) -> DbConfig {
    let mut config = match args.s("profile", "default").as_str() {
        "balanced" => DbConfig::balanced(),
        "low_memory" => DbConfig::low_memory(),
        "tuned_durable" => DbConfig::tuned_durable(),
        "embedded_fast" => DbConfig::embedded_fast(),
        _ => DbConfig::default(),
    };
    if let Some(cache) = args.get("cache_mb") {
        config.cache_size_mb = cache.parse().expect("cache_mb");
    }
    config.wal_sync_mode = match args.s("sync", "full").as_str() {
        "normal" => WalSyncMode::Normal,
        "async" => WalSyncMode::AsyncCommit {
            interval_ms: args.u("sync_interval_ms", 10) as u32,
        },
        "unsafe" => WalSyncMode::TestingOnlyUnsafeNoSync,
        _ => WalSyncMode::Full,
    };
    if args.has("no_auto_checkpoint") {
        config.wal_checkpoint_threshold_pages = 0;
        config.wal_checkpoint_threshold_bytes = 0;
    }
    if let Some(dir) = args.get("temp_dir") {
        config.temp_dir = PathBuf::from(dir);
    } else if let Ok(dir) = std::env::var("AUDIT_TMP_DIR") {
        config.temp_dir = PathBuf::from(dir);
    }
    let _ = std::fs::create_dir_all(&config.temp_dir);
    config
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct Phase {
    pub name: String,
    pub ms: f64,
    pub rows: u64,
    pub note: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct Sample {
    pub t_ms: u64,
    pub rss_kb: u64,
    pub wal_bytes: u64,
    pub db_bytes: u64,
}

pub struct Sampler {
    stop: Arc<AtomicBool>,
    join: Option<std::thread::JoinHandle<Vec<Sample>>>,
    start: Instant,
    db_path: PathBuf,
    wal_path: PathBuf,
}

impl Sampler {
    pub fn start(db_path: PathBuf) -> Self {
        let start = Instant::now();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        let db_for_thread = db_path.clone();
        let wal_path = wal_path_for(&db_path);
        let wal_for_thread = wal_path.clone();
        let join = std::thread::Builder::new()
            .name("rss-sampler".to_string())
            .spawn(move || {
                let mut samples = Vec::with_capacity(4096);
                while !stop_thread.load(Ordering::Relaxed) {
                    let t_ms = start.elapsed().as_millis() as u64;
                    samples.push(Sample {
                        t_ms,
                        rss_kb: read_status_kb("VmRSS:").unwrap_or(0),
                        wal_bytes: file_len(&wal_for_thread),
                        db_bytes: file_len(&db_for_thread),
                    });
                    std::thread::sleep(Duration::from_millis(20));
                }
                let t_ms = start.elapsed().as_millis() as u64;
                samples.push(Sample {
                    t_ms,
                    rss_kb: read_status_kb("VmRSS:").unwrap_or(0),
                    wal_bytes: file_len(&wal_for_thread),
                    db_bytes: file_len(&db_for_thread),
                });
                samples
            })
            .expect("spawn rss sampler");
        Self {
            stop,
            join: Some(join),
            start,
            db_path,
            wal_path,
        }
    }

    pub fn stop(mut self) -> (Vec<Sample>, f64) {
        let elapsed = self.start.elapsed().as_secs_f64() * 1000.0;
        self.stop.store(true, Ordering::Relaxed);
        let samples = self
            .join
            .take()
            .map(|j| j.join().unwrap_or_default())
            .unwrap_or_default();
        let _ = (&self.db_path, &self.wal_path);
        (samples, elapsed)
    }
}

pub fn wal_path_for(db: &Path) -> PathBuf {
    let mut s = db.as_os_str().to_os_string();
    s.push(".wal");
    PathBuf::from(s)
}

pub fn file_len(path: &Path) -> u64 {
    fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

pub fn read_status_kb(field: &str) -> Option<u64> {
    let text = fs::read_to_string("/proc/self/status").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(field) {
            return rest
                .trim()
                .trim_end_matches("kB")
                .trim()
                .parse::<u64>()
                .ok();
        }
    }
    None
}

pub fn rss_kb() -> u64 {
    read_status_kb("VmRSS:").unwrap_or(0)
}

pub fn hwm_kb() -> u64 {
    read_status_kb("VmHWM:").unwrap_or(0)
}

pub fn cpu_ms() -> (f64, f64) {
    // SAFETY: getrusage writes into a zeroed, properly aligned libc::rusage.
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return (0.0, 0.0);
        }
        let user = usage.ru_utime.tv_sec as f64 * 1000.0 + usage.ru_utime.tv_usec as f64 / 1000.0;
        let sys = usage.ru_stime.tv_sec as f64 * 1000.0 + usage.ru_stime.tv_usec as f64 / 1000.0;
        (user, sys)
    }
}

pub fn dir_size(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Ok(meta) = entry.metadata() {
                if meta.is_dir() {
                    total += dir_size(&p);
                } else {
                    total += meta.len();
                }
            }
        }
    }
    total
}

#[derive(Clone, Debug, Serialize)]
pub struct RunMetrics {
    pub scenario: String,
    pub engine_version: String,
    pub git_commit: String,
    pub rows: u64,
    pub source_bytes: u64,
    pub schema: String,
    pub indexes: String,
    pub strategy: String,
    pub batch_size: u64,
    pub cache_mb: usize,
    pub sync_mode: String,
    pub profile: String,
    pub wall_ms: f64,
    pub rows_per_sec: f64,
    pub source_mb_per_sec: f64,
    pub baseline_rss_kb: u64,
    pub peak_rss_kb: u64,
    pub hwm_rss_kb: u64,
    pub end_rss_kb: u64,
    pub rss_after_close_kb: u64,
    pub cpu_user_ms: f64,
    pub cpu_sys_ms: f64,
    pub cpu_pct: f64,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub p99_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub result_rows: u64,
    pub peak_wal_bytes: u64,
    pub final_db_bytes: u64,
    pub temp_bytes: u64,
    pub phases: Vec<Phase>,
    pub notes: Vec<String>,
    pub error: Option<String>,
}

impl RunMetrics {
    pub fn new(scenario: &str, args: &Args) -> Self {
        Self {
            scenario: scenario.to_string(),
            engine_version: decentdb::version().to_string(),
            git_commit: option_env!("AUDIT_GIT_COMMIT")
                .unwrap_or("unknown")
                .to_string(),
            rows: 0,
            source_bytes: 0,
            schema: args.s("schema", "narrow"),
            indexes: args.s("indexes", "none"),
            strategy: args.s("strategy", "n/a"),
            batch_size: args.u("batch", 0),
            cache_mb: db_config(args).cache_size_mb,
            sync_mode: args.s("sync", "full"),
            profile: args.s("profile", "default"),
            wall_ms: 0.0,
            rows_per_sec: 0.0,
            source_mb_per_sec: 0.0,
            baseline_rss_kb: rss_kb(),
            peak_rss_kb: 0,
            hwm_rss_kb: hwm_kb(),
            end_rss_kb: 0,
            rss_after_close_kb: 0,
            cpu_user_ms: 0.0,
            cpu_sys_ms: 0.0,
            cpu_pct: 0.0,
            p50_ms: None,
            p95_ms: None,
            p99_ms: None,
            max_ms: None,
            result_rows: 0,
            peak_wal_bytes: 0,
            final_db_bytes: 0,
            temp_bytes: 0,
            phases: Vec::new(),
            notes: Vec::new(),
            error: None,
        }
    }

    pub fn set_latencies(&mut self, mut latencies_ms: Vec<f64>) {
        if latencies_ms.is_empty() {
            return;
        }
        latencies_ms.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let at = |q: f64| -> f64 {
            let idx = ((latencies_ms.len() - 1) as f64 * q).round() as usize;
            latencies_ms[idx.min(latencies_ms.len() - 1)]
        };
        self.p50_ms = Some(at(0.50));
        self.p95_ms = Some(at(0.95));
        self.p99_ms = Some(at(0.99));
        self.max_ms = latencies_ms.last().copied();
    }

    pub fn finalize(&mut self, samples: &[Sample], wall_ms: f64) {
        self.wall_ms = wall_ms;
        self.hwm_rss_kb = hwm_kb();
        self.peak_rss_kb = samples
            .iter()
            .map(|s| s.rss_kb)
            .max()
            .unwrap_or(0)
            .max(self.hwm_rss_kb);
        self.peak_wal_bytes = samples.iter().map(|s| s.wal_bytes).max().unwrap_or(0);
        self.end_rss_kb = samples.last().map(|s| s.rss_kb).unwrap_or(0);
        if self.wall_ms > 0.0 {
            self.rows_per_sec = self.rows as f64 / (self.wall_ms / 1000.0);
            self.source_mb_per_sec =
                (self.source_bytes as f64 / (1024.0 * 1024.0)) / (self.wall_ms / 1000.0);
        }
    }

    pub fn emit(&self, out: &Option<PathBuf>) {
        let line = serde_json::to_string(self).expect("serialize metrics");
        println!("{line}");
        if let Some(path) = out {
            if let Some(parent) = path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            if let Ok(mut file) = fs::OpenOptions::new().create(true).append(true).open(path) {
                let _ = writeln!(file, "{line}");
            }
        }
    }
}

pub struct Timer {
    start: Instant,
    name: String,
}

impl Timer {
    pub fn start(name: &str) -> Self {
        Self {
            start: Instant::now(),
            name: name.to_string(),
        }
    }
    pub fn stop(self) -> Phase {
        Phase {
            name: self.name,
            ms: self.start.elapsed().as_secs_f64() * 1000.0,
            rows: 0,
            note: String::new(),
        }
    }
}

pub fn phase(name: &str, ms: f64, rows: u64) -> Phase {
    Phase {
        name: name.to_string(),
        ms,
        rows,
        note: String::new(),
    }
}

pub fn json_escape(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

pub fn ensure_dir(path: &Path) {
    fs::create_dir_all(path).expect("create dir");
}

pub fn remove_db_files(db: &Path) {
    let _ = fs::remove_file(db);
    let _ = fs::remove_file(wal_path_for(db));
    let mut idx = db.as_os_str().to_os_string();
    idx.push(".wal-idx");
    let _ = fs::remove_file(PathBuf::from(idx));
}

pub fn open_log(path: &Option<PathBuf>) -> Option<File> {
    path.as_ref().and_then(|p| {
        if let Some(parent) = p.parent() {
            let _ = fs::create_dir_all(parent);
        }
        File::create(p).ok()
    })
}
