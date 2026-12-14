//! Query execution, result materialization, and pagination measurements.

use std::path::PathBuf;
use std::time::Instant;

use decentdb::{Db, Value};

use crate::common::*;

fn count_of(result: &decentdb::QueryResult) -> u64 {
    result.rows().len() as u64
}

fn timed<F: FnOnce() -> usize>(f: F) -> (f64, usize) {
    let t = Instant::now();
    let rows = f();
    (t.elapsed().as_secs_f64() * 1000.0, rows)
}

pub fn run(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    let config = db_config(args);
    let schema = crate::rowgen::Schema::parse(&args.s("schema", "narrow"));
    let table = schema.table();
    let mode = args.s("mode", "scan");
    let page = args.u("page", 1000).max(1);
    let pages = args.u("pages", 100).max(1);
    let repeat = args.u("repeat", 5).max(1);
    let limit = args.u("limit", 0);

    let mut m = RunMetrics::new(&format!("query_{mode}"), args);
    let sampler = Sampler::start(db_path.clone());
    let (cpu0_user, cpu0_sys) = cpu_ms();
    let mut phases: Vec<Phase> = Vec::new();
    let mut notes: Vec<String> = Vec::new();

    let t = Instant::now();
    let db = Db::open(&db_path, config.clone()).expect("open db");
    phases.push(phase("open", t.elapsed().as_secs_f64() * 1000.0, 0));

    let row_count = db
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .ok()
        .and_then(
            |r| match r.rows().first().and_then(|x| x.values().first()) {
                Some(Value::Int64(n)) => Some(*n as u64),
                _ => None,
            },
        )
        .unwrap_or(0);
    m.rows = row_count;
    notes.push(format!("table_row_count={row_count}"));

    let mut latencies: Vec<f64> = Vec::new();
    let mut result_rows = 0_u64;
    let t = Instant::now();
    match mode.as_str() {
        "scan" => {
            let sql = if limit > 0 {
                format!("SELECT * FROM {table} LIMIT {limit}")
            } else {
                format!("SELECT * FROM {table}")
            };
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db.execute(&sql).expect("scan");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "point" => {
            let stmt = db
                .prepare(&format!("SELECT * FROM {table} WHERE id = $1"))
                .expect("prepare");
            let probes = repeat.max(1);
            for k in 0..probes {
                let id = if row_count > 0 {
                    ((k * 7919) % row_count) as i64
                } else {
                    0
                };
                let (ms, rows) = timed(|| {
                    let result = stmt.execute(&[Value::Int64(id)]).expect("point");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "page_offset" => {
            // Deep offsets are measured separately; they are quadratic, so keep
            // this sweep bounded to avoid multi-minute runs.
            let offsets = [0_u64, 100, 1_000];
            for _ in 0..repeat {
                for offset in offsets {
                    let sql =
                        format!("SELECT * FROM {table} ORDER BY id LIMIT {page} OFFSET {offset}");
                    let (ms, rows) = timed(|| {
                        let result = db.execute(&sql).expect("offset page");
                        count_of(&result) as usize
                    });
                    latencies.push(ms);
                    result_rows = rows as u64;
                }
            }
            notes.push(format!("offsets={offsets:?}"));
        }
        "page_keyset_implicit" => {
            let stmt = db
                .prepare(&format!("SELECT * FROM {table} WHERE id > $1 LIMIT {page}"))
                .expect("prepare implicit keyset");
            let mut last = 0_i64;
            let started = Instant::now();
            let mut fetched = 0_u64;
            for _ in 0..pages {
                let t = Instant::now();
                let result = stmt.execute(&[Value::Int64(last)]).expect("implicit page");
                latencies.push(t.elapsed().as_secs_f64() * 1000.0);
                let rows = count_of(&result);
                if rows == 0 {
                    break;
                }
                fetched += rows;
                last = match result.rows().last().and_then(|r| r.values().first()) {
                    Some(Value::Int64(v)) => *v,
                    _ => break,
                };
            }
            result_rows = fetched;
            notes.push(format!(
                "keyset_implicit_total_ms={:.3}",
                started.elapsed().as_secs_f64() * 1000.0
            ));
        }
        "page_keyset" => {
            let stmt = db
                .prepare(&format!(
                    "SELECT * FROM {table} WHERE id > $1 ORDER BY id LIMIT {page}"
                ))
                .expect("prepare keyset");
            let mut last = -1_i64;
            let started = Instant::now();
            let mut fetched = 0_u64;
            for _ in 0..pages {
                let t = Instant::now();
                let result = stmt.execute(&[Value::Int64(last)]).expect("keyset page");
                latencies.push(t.elapsed().as_secs_f64() * 1000.0);
                let rows = count_of(&result);
                if rows == 0 {
                    break;
                }
                fetched += rows;
                last = match result.rows().last().and_then(|r| r.values().first()) {
                    Some(Value::Int64(v)) => *v,
                    _ => break,
                };
            }
            result_rows = fetched;
            notes.push(format!(
                "keyset_total_ms={:.3}",
                started.elapsed().as_secs_f64() * 1000.0
            ));
        }
        "sort" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute(&format!(
                            "SELECT id, score FROM {table} ORDER BY score DESC LIMIT 100"
                        ))
                        .expect("sort");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "sort_full" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute(&format!("SELECT id FROM {table} ORDER BY score"))
                        .expect("sort full");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "group" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute(&format!(
                            "SELECT flag, COUNT(*) AS c, AVG(score) AS a FROM {table} GROUP BY flag"
                        ))
                        .expect("group");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "group_high" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute(&format!(
                            "SELECT name, COUNT(*) AS c FROM {table} GROUP BY name LIMIT 10"
                        ))
                        .expect("group high");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "distinct" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute(&format!("SELECT DISTINCT flag FROM {table}"))
                        .expect("distinct");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "join" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute(
                            "SELECT c.id, p.label FROM child c JOIN parent p ON p.id = c.parent_id LIMIT 10000",
                        )
                        .expect("join");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "wide_scan" => {
            for _ in 0..repeat {
                let (ms, rows) = timed(|| {
                    let result = db
                        .execute("SELECT id, title, body FROM metrics")
                        .expect("wide scan");
                    count_of(&result) as usize
                });
                latencies.push(ms);
                result_rows = rows as u64;
            }
        }
        "explain" => {
            let result = db
                .execute(&format!("EXPLAIN SELECT * FROM {table} WHERE id = 1"))
                .expect("explain");
            for line in result.explain_lines() {
                notes.push(format!("plan: {line}"));
            }
            let result = db
                .execute(&format!("EXPLAIN SELECT * FROM {table} WHERE score > 1"))
                .expect("explain scan");
            for line in result.explain_lines() {
                notes.push(format!("plan_score: {line}"));
            }
        }
        other => panic!("unknown query mode {other}"),
    }
    phases.push(phase(
        "query",
        t.elapsed().as_secs_f64() * 1000.0,
        result_rows,
    ));

    m.result_rows = result_rows;
    m.set_latencies(latencies);

    let storage = db.storage_info().ok();
    if let Some(storage) = storage {
        m.peak_wal_bytes = storage.wal_file_size;
        m.final_db_bytes = u64::from(storage.page_count) * u64::from(storage.page_size);
    }
    drop(db);
    m.rss_after_close_kb = rss_kb();

    let (samples, wall_ms) = sampler.stop();
    let (cpu1_user, cpu1_sys) = cpu_ms();
    m.cpu_user_ms = cpu1_user - cpu0_user;
    m.cpu_sys_ms = cpu1_sys - cpu0_sys;
    if wall_ms > 0.0 {
        m.cpu_pct = 100.0 * (m.cpu_user_ms + m.cpu_sys_ms) / wall_ms;
    }
    m.finalize(&samples, wall_ms);
    m.final_db_bytes = file_len(&db_path) + file_len(&wal_path_for(&db_path));
    m.phases = phases;
    m.notes = notes;
    m.emit(&args.get("out").map(PathBuf::from));
}
