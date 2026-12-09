//! Concurrency and process-coordination experiments.

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use decentdb::{Db, Value};

use crate::common::*;
use crate::rowgen::*;

fn percentiles(mut v: Vec<f64>) -> (f64, f64, f64, f64) {
    if v.is_empty() {
        return (0.0, 0.0, 0.0, 0.0);
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let at = |q: f64| -> f64 {
        let idx = ((v.len() - 1) as f64 * q).round() as usize;
        v[idx.min(v.len() - 1)]
    };
    (at(0.5), at(0.95), at(0.99), v[v.len() - 1])
}

fn spawn_self(extra: &[String]) -> std::process::Child {
    let exe = std::env::current_exe().expect("current exe");
    Command::new(exe)
        .args(extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn child")
}

fn parse_last_json(stdout: &[u8]) -> serde_json::Value {
    let text = String::from_utf8_lossy(stdout);
    text.lines()
        .rev()
        .find_map(|line| serde_json::from_str(line.trim()).ok())
        .unwrap_or(serde_json::Value::Null)
}

fn marker_for(db: &Path, tag: &str) -> PathBuf {
    let mut s = db.as_os_str().to_os_string();
    s.push(format!(".{tag}.marker"));
    PathBuf::from(s)
}

pub fn populate(db_path: &Path, rows: u64, schema: Schema, seed: u64) {
    if db_path.exists() {
        return;
    }
    if let Some(parent) = db_path.parent() {
        ensure_dir(parent);
    }
    let db = Db::create(db_path, DbConfigCompat::default_config()).expect("create");
    if schema == Schema::Fk {
        db.execute("CREATE TABLE parent (id INT64 PRIMARY KEY, label TEXT)")
            .expect("parent");
    }
    db.execute(create_schema_sql(schema)).expect("schema");
    let spec = RowSpec {
        schema,
        text_len: 24,
        blob_len: 0,
        payload_len: 0,
    };
    let mut rowgen = Gen::new(seed);
    let mut txn = db.transaction().expect("txn");
    let stmt = txn.prepare(&insert_sql(schema)).expect("prepare");
    let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
    for _ in 0..rows {
        let (mut p, _) = rowgen.next(&spec);
        bh.execute_mut(&mut p).expect("insert");
    }
    drop(bh);
    txn.commit().expect("commit");
    db.checkpoint_wal().expect("checkpoint");
}

struct DbConfigCompat;

impl DbConfigCompat {
    fn default_config() -> decentdb::DbConfig {
        decentdb::DbConfig::default()
    }
}

pub fn reader_child(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    let duration_ms = args.u("duration_ms", 2000);
    let page = args.u("page", 1).max(1);
    let table = args.s("table", "events");
    let hold_ms = args.u("hold_ms", 0);
    let start = Instant::now();
    let db = Db::open(&db_path, db_config(args)).expect("reader open");
    let open_ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut latencies = Vec::new();
    let mut errors = 0_u64;
    let mut queries = 0_u64;
    let mut error_samples: Vec<String> = Vec::new();

    let snapshot_token = if hold_ms > 0 {
        let token = db.hold_snapshot().expect("hold snapshot");
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(marker_for(&db_path, "reader_holding"))
            .and_then(|mut f| std::io::Write::write_all(&mut f, b"1"));
        Some(token)
    } else {
        None
    };

    let run_start = Instant::now();
    let mut counter = 0_u64;
    let mut count_min = i64::MAX;
    let mut count_max = i64::MIN;
    let mut cols_min = usize::MAX;
    let mut cols_max = 0_usize;
    while run_start.elapsed() < Duration::from_millis(duration_ms) {
        let t = Instant::now();
        let result = if counter % 10 == 0 {
            db.execute(&format!("SELECT COUNT(*) FROM {table}"))
        } else {
            let id = (counter % 100_000) as i64;
            db.execute_with_params(
                &format!("SELECT id FROM {table} WHERE id = $1"),
                &[Value::Int64(id)],
            )
            .map(|mut r| {
                r.rows().len();
                r
            })
        };
        match result {
            Ok(result) => {
                if counter % 10 == 0
                    && let Some(Value::Int64(n)) =
                        result.rows().first().and_then(|r| r.values().first())
                {
                    count_min = count_min.min(*n);
                    count_max = count_max.max(*n);
                }
                if counter % 25 == 0
                    && let Ok(table) = db.describe_table(&table)
                {
                    cols_min = cols_min.min(table.columns.len());
                    cols_max = cols_max.max(table.columns.len());
                }
                let _ = result.rows().len();
                queries += 1;
            }
            Err(error) => {
                errors += 1;
                if error_samples.len() < 3 {
                    error_samples.push(error.to_string());
                }
            }
        }
        latencies.push(t.elapsed().as_secs_f64() * 1000.0);
        counter += 1;
        let _ = page;
    }

    if let Some(token) = snapshot_token {
        std::thread::sleep(Duration::from_millis(hold_ms));
        let _ = db.release_snapshot(token);
    }
    let (p50, p95, p99, max) = percentiles(latencies);
    let wal_bytes = db.storage_info().map(|s| s.wal_file_size).unwrap_or(0);
    let out = serde_json::json!({
        "role": "reader",
        "pid": std::process::id(),
        "open_ms": open_ms,
        "queries": queries,
        "errors": errors,
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "max_ms": max,
        "wal_bytes": wal_bytes,
        "held_snapshot": hold_ms > 0,
        "count_min": if count_min == i64::MAX { 0 } else { count_min },
        "count_max": if count_max == i64::MIN { 0 } else { count_max },
        "columns_min": if cols_min == usize::MAX { 0 } else { cols_min },
        "columns_max": cols_max,
        "error_samples": error_samples,
    });
    println!("{out}");
}

pub fn writer_child(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    let rows = args.u("rows", 10_000);
    let batch = args.u("batch", 1000).max(1);
    let delay_ms = args.u("delay_ms", 0);
    let workload = args.s("workload", "insert");
    let schema = Schema::parse(&args.s("schema", "narrow"));
    let start = Instant::now();
    let db = Db::open(&db_path, db_config(args)).expect("writer open");
    let open_ms = start.elapsed().as_secs_f64() * 1000.0;
    let spec = RowSpec {
        schema,
        text_len: 24,
        blob_len: 0,
        payload_len: 0,
    };
    let mut rowgen = Gen::new(args.u("seed", 7));
    let start_id = args.u("start_id", 1);
    let mut commits = 0_u64;
    let mut inserted = 0_u64;
    let mut commit_latencies = Vec::new();
    let mut error: Option<String> = None;

    if workload == "ddl" {
        let _ = std::fs::remove_file(marker_for(&db_path, "writer_ready"));
        let t = Instant::now();
        match db.execute("ALTER TABLE events ADD COLUMN extra TEXT") {
            Ok(_) => {}
            Err(e) => error = Some(e.to_string()),
        }
        commit_latencies.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    let mut done = 0_u64;
    while done < rows {
        let take = (rows - done).min(batch);
        let t = Instant::now();
        let result = (|| -> decentdb::Result<()> {
            let mut txn = db.transaction()?;
            let stmt = txn.prepare(&insert_sql(schema))?;
            let mut bh = txn.prepared_batch(&stmt, 5)?;
            for _ in 0..take {
                let (mut p, _) = rowgen.next(&spec);
                if let Some(Value::Int64(id)) = p.get_mut(0) {
                    *id += start_id as i64 - 1;
                }
                bh.execute_mut(&mut p)?;
            }
            drop(bh);
            txn.commit()?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                commits += 1;
                inserted += take;
                if commits == 1 {
                    let _ = OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(marker_for(&db_path, "writer_first_commit"))
                        .and_then(|mut f| std::io::Write::write_all(&mut f, b"1"));
                }
            }
            Err(e) => {
                error = Some(e.to_string());
                break;
            }
        }
        commit_latencies.push(t.elapsed().as_secs_f64() * 1000.0);
        done += take;
        if delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
    }
    let (p50, p95, p99, max) = percentiles(commit_latencies);
    let wal_bytes = db.storage_info().map(|s| s.wal_file_size).unwrap_or(0);
    let out = serde_json::json!({
        "role": "writer",
        "pid": std::process::id(),
        "open_ms": open_ms,
        "rows": inserted,
        "commits": commits,
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "max_ms": max,
        "wal_bytes": wal_bytes,
        "error": error,
        "wall_ms": start.elapsed().as_secs_f64() * 1000.0,
    });
    println!("{out}");
}

fn wait_for(path: &Path, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

fn base_args() -> Vec<String> {
    vec![]
}

pub fn run(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    let scenario = args.s("scenario", "read_under_write");
    let rows = args.u("rows", 100_000);
    let readers = args.u("readers", 2).max(1);
    let seed = args.u("seed", 42);
    let schema = Schema::parse(&args.s("schema", "narrow"));

    if !db_path.exists() || args.has("fresh") {
        remove_db_files(&db_path);
        populate(&db_path, rows, schema, seed);
    }
    let writer_rows = args.u("writer_rows", 50_000);
    let batch = args.u("batch", 1000);

    let reader_spawn = |duration: u64, hold_ms: u64| -> std::process::Child {
        let mut extra = base_args();
        extra.extend([
            "reader-child".to_string(),
            "--db".to_string(),
            db_path.display().to_string(),
            "--duration_ms".to_string(),
            duration.to_string(),
            "--hold_ms".to_string(),
            hold_ms.to_string(),
            "--seed".to_string(),
            seed.to_string(),
        ]);
        spawn_self(&extra)
    };
    let writer_spawn = |wrows: u64,
                        delay: u64,
                        workload: &str,
                        start_id: u64,
                        seed_off: u64|
     -> std::process::Child {
        let mut extra = base_args();
        extra.extend([
            "writer-child".to_string(),
            "--db".to_string(),
            db_path.display().to_string(),
            "--rows".to_string(),
            wrows.to_string(),
            "--batch".to_string(),
            batch.to_string(),
            "--delay_ms".to_string(),
            delay.to_string(),
            "--workload".to_string(),
            workload.to_string(),
            "--schema".to_string(),
            schema.name().to_string(),
            "--seed".to_string(),
            (seed + seed_off).to_string(),
            "--start_id".to_string(),
            start_id.to_string(),
        ]);
        spawn_self(&extra)
    };

    let mut result = serde_json::json!({
        "scenario": scenario,
        "preload_rows": rows,
        "writer_rows": writer_rows,
        "readers": readers,
        "batch_size": batch,
        "process_coordination": args.s("coordination", "auto"),
    });

    match scenario.as_str() {
        "read_under_write" | "writer_only" | "ddl_under_read" => {
            let workload = match scenario.as_str() {
                "ddl_under_read" => "ddl",
                _ => "insert",
            };
            let writer = writer_spawn(writer_rows, 5, workload, rows + 1, 0);
            let reader_children: Vec<_> = if scenario == "writer_only" {
                Vec::new()
            } else {
                (0..readers).map(|_| reader_spawn(2000, 0)).collect()
            };
            let writer_out = writer.wait_with_output().expect("writer wait");
            let writer_json = parse_last_json(&writer_out.stdout);
            let reader_json: Vec<_> = reader_children
                .into_iter()
                .map(|c| parse_last_json(&c.wait_with_output().expect("reader wait").stdout))
                .collect();
            result["writer"] = writer_json;
            result["reader_results"] = serde_json::Value::Array(reader_json);
        }
        "index_under_read" => {
            let reader_children: Vec<_> = (0..readers).map(|_| reader_spawn(2500, 0)).collect();
            std::thread::sleep(Duration::from_millis(250));
            let db = Db::open(&db_path, db_config(args)).expect("open for index");
            let t = Instant::now();
            let built = db.execute("CREATE INDEX conc_idx ON events(score)");
            result["index_ms"] = serde_json::json!(t.elapsed().as_secs_f64() * 1000.0);
            result["index_ok"] = serde_json::json!(built.is_ok());
            drop(db);
            let reader_json: Vec<_> = reader_children
                .into_iter()
                .map(|c| parse_last_json(&c.wait_with_output().expect("reader wait").stdout))
                .collect();
            result["reader_results"] = serde_json::Value::Array(reader_json);
        }
        "long_reader_wal" => {
            let holding = marker_for(&db_path, "reader_holding");
            let _ = fs::remove_file(&holding);
            let hold_ms = args.u("reader_hold_ms", 2500);
            let reader = reader_spawn(hold_ms + 1000, hold_ms);
            let held = wait_for(&holding, Duration::from_secs(30));
            result["reader_holding"] = serde_json::json!(held);
            let wal_start = file_len(&wal_path_for(&db_path));
            let writer = writer_spawn(writer_rows, 0, "insert", rows + 1, 0);
            let mut wal_peak = wal_start;
            let mut writer_child = writer;
            loop {
                match writer_child.try_wait().expect("try_wait") {
                    Some(_) => break,
                    None => {
                        wal_peak = wal_peak.max(file_len(&wal_path_for(&db_path)));
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            }
            let writer_out = writer_child.wait_with_output().expect("writer out");
            result["wal_start_bytes"] = serde_json::json!(wal_start);
            result["wal_peak_bytes"] = serde_json::json!(wal_peak);
            result["writer"] = parse_last_json(&writer_out.stdout);
            // Attempt a checkpoint while the reader still holds its snapshot.
            let wal_before_held_checkpoint = file_len(&wal_path_for(&db_path));
            let held_checkpoint = {
                let db = Db::open(&db_path, db_config(args)).expect("reopen for held checkpoint");
                let t = Instant::now();
                let outcome = db.checkpoint_wal();
                (
                    outcome.is_ok(),
                    t.elapsed().as_secs_f64() * 1000.0,
                    file_len(&wal_path_for(&db_path)),
                )
            };
            result["wal_before_held_checkpoint_bytes"] =
                serde_json::json!(wal_before_held_checkpoint);
            result["held_checkpoint_ok"] = serde_json::json!(held_checkpoint.0);
            result["held_checkpoint_ms"] = serde_json::json!(held_checkpoint.1);
            result["wal_after_held_checkpoint_bytes"] = serde_json::json!(held_checkpoint.2);
            let reader_out = reader.wait_with_output().expect("reader out");
            result["reader"] = parse_last_json(&reader_out.stdout);
            // After the reader drains, a checkpoint must be able to truncate.
            let db = Db::open(&db_path, db_config(args)).expect("reopen");
            let t = Instant::now();
            let checkpoint = db.checkpoint_wal();
            result["checkpoint_after_drain_ms"] =
                serde_json::json!(t.elapsed().as_secs_f64() * 1000.0);
            result["checkpoint_ok"] = serde_json::json!(checkpoint.is_ok());
            result["wal_after_checkpoint_bytes"] =
                serde_json::json!(file_len(&wal_path_for(&db_path)));
        }
        "two_writers" => {
            let w1 = writer_spawn(writer_rows.min(20_000), 0, "insert", rows + 1, 0);
            let w2 = writer_spawn(writer_rows.min(20_000), 0, "insert", rows + 1 + 20_000, 1);
            let start = Instant::now();
            let o1 = w1.wait_with_output().expect("w1");
            let o2 = w2.wait_with_output().expect("w2");
            result["elapsed_ms"] = serde_json::json!(start.elapsed().as_secs_f64() * 1000.0);
            result["writer1"] = parse_last_json(&o1.stdout);
            result["writer2"] = parse_last_json(&o2.stdout);
            let db = Db::open(&db_path, db_config(args)).expect("reopen");
            result["integrity"] = serde_json::json!(
                db.execute("PRAGMA integrity_check")
                    .ok()
                    .and_then(|r| r.rows().first().and_then(|x| x.values().first()).cloned())
                    .map(|v| format!("{v:?}"))
            );
        }
        "writer_crash" => {
            let reader = reader_spawn(6000, 0);
            let mut writer = writer_spawn(writer_rows, 5, "insert", rows + 1, 0);
            std::thread::sleep(Duration::from_millis(args.u("kill_after_ms", 300)));
            let killed = writer.kill().is_ok();
            let _ = writer.wait();
            result["writer_killed"] = serde_json::json!(killed);
            let reader_out = reader.wait_with_output().expect("reader out");
            let reader_json = parse_last_json(&reader_out.stdout);
            let t = Instant::now();
            let db = Db::open(&db_path, db_config(args)).expect("reopen after crash");
            result["recovery_open_ms"] = serde_json::json!(t.elapsed().as_secs_f64() * 1000.0);
            result["reader"] = reader_json;
            result["integrity"] = serde_json::json!(
                db.execute("PRAGMA integrity_check")
                    .ok()
                    .and_then(|r| r.rows().first().and_then(|x| x.values().first()).cloned())
                    .map(|v| format!("{v:?}"))
            );
            result["row_count"] = db
                .execute("SELECT COUNT(*) FROM events")
                .ok()
                .and_then(
                    |r| match r.rows().first().and_then(|x| x.values().first()) {
                        Some(Value::Int64(n)) => Some(*n),
                        _ => None,
                    },
                )
                .map(serde_json::Value::from)
                .unwrap_or(serde_json::Value::Null);
        }
        other => panic!("unknown concurrency scenario {other}"),
    }

    let out = serde_json::to_string(&result).expect("serialize");
    println!("{out}");
    if let Some(path) = args.get("out") {
        if let Some(parent) = Path::new(path).parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
            let _ = std::io::Write::write_all(&mut f, format!("{out}\n").as_bytes());
        }
    }
}
