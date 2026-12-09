//! Memory lifecycle measurements: creation, load, commit, checkpoint, close, reopen.

use std::path::PathBuf;
use std::time::Instant;

use decentdb::{Db, Value};

use crate::common::*;
use crate::rowgen::*;

pub fn run(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    if let Some(parent) = db_path.parent() {
        ensure_dir(parent);
    }
    remove_db_files(&db_path);
    let config = db_config(args);
    let rows = args.u("rows", 100_000);
    let sample_every = args.u("sample_every", 100_000).max(1);
    let schema = Schema::parse(&args.s("schema", "wide"));
    let spec = RowSpec::from_args(args);
    let seed = args.u("seed", 42);
    let batch = args.u("batch", 10_000).max(1);

    let mut m = RunMetrics::new("lifecycle", args);
    m.rows = rows;
    let sampler = Sampler::start(db_path.clone());
    let (cpu0_user, cpu0_sys) = cpu_ms();
    let mut phases: Vec<Phase> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    let mut source_bytes = 0_u64;
    let t_all = Instant::now();

    let rss0 = rss_kb();
    notes.push(format!("rss_baseline_kb={rss0}"));

    let t = Instant::now();
    let db = Db::create(&db_path, config.clone()).expect("create");
    phases.push(phase("create", t.elapsed().as_secs_f64() * 1000.0, 0));
    notes.push(format!("rss_after_create_kb={}", rss_kb()));

    let t = Instant::now();
    db.execute(create_schema_sql(schema)).expect("schema");
    phases.push(phase("schema", t.elapsed().as_secs_f64() * 1000.0, 0));
    notes.push(format!("rss_after_schema_kb={}", rss_kb()));

    let t = Instant::now();
    let mut rowgen = Gen::new(seed);
    let mut done = 0_u64;
    let mut curve = Vec::new();
    {
        let mut txn = db.transaction().expect("txn");
        let stmt = txn.prepare(&insert_sql(schema)).expect("prepare");
        let cols = match schema {
            Schema::Narrow => 5,
            Schema::Wide => 9,
            Schema::Fk => 3,
        };
        let mut bh = txn.prepared_batch(&stmt, cols).expect("batch");
        while done < rows {
            let take = (rows - done).min(batch);
            for _ in 0..take {
                let (mut p, nbytes) = rowgen.next(&spec);
                source_bytes += nbytes;
                bh.execute_mut(&mut p).expect("insert");
            }
            done += take;
            if done % sample_every == 0 || done == rows {
                let rss = rss_kb();
                curve.push(format!("rows={done},rss_kb={rss}"));
                notes.push(format!("rss_at_rows_{done}_kb={rss}"));
            }
            notes.push(format!(
                "wal_at_rows_{done}_bytes={}",
                file_len(&wal_path_for(&db_path))
            ));
        }
        drop(bh);
        let t = Instant::now();
        txn.commit().expect("commit");
        phases.push(phase("commit", t.elapsed().as_secs_f64() * 1000.0, done));
    }
    phases.push(phase("ingest", t.elapsed().as_secs_f64() * 1000.0, rows));
    notes.push(format!("rss_after_commit_kb={}", rss_kb()));
    notes.push("curve=".to_string());
    notes.extend(curve);

    let t = Instant::now();
    db.checkpoint_wal().expect("checkpoint");
    phases.push(phase(
        "checkpoint",
        t.elapsed().as_secs_f64() * 1000.0,
        rows,
    ));
    notes.push(format!("rss_after_checkpoint_kb={}", rss_kb()));
    let storage = db.storage_info().expect("storage");
    m.final_db_bytes = u64::from(storage.page_count) * u64::from(storage.page_size);
    m.peak_wal_bytes = storage.wal_file_size;
    notes.push(format!(
        "wal_after_checkpoint_bytes={}",
        file_len(&wal_path_for(&db_path))
    ));

    let t = Instant::now();
    let counted = db
        .execute(&format!("SELECT COUNT(*) FROM {}", schema.table()))
        .ok()
        .and_then(
            |r| match r.rows().first().and_then(|x| x.values().first()) {
                Some(Value::Int64(n)) => Some(*n as u64),
                _ => None,
            },
        )
        .unwrap_or(0);
    phases.push(phase(
        "count_query",
        t.elapsed().as_secs_f64() * 1000.0,
        counted,
    ));
    notes.push(format!("rss_after_count_kb={}", rss_kb()));

    let t = Instant::now();
    drop(db);
    phases.push(phase("close", t.elapsed().as_secs_f64() * 1000.0, 0));
    let rss_closed = rss_kb();
    m.rss_after_close_kb = rss_closed;
    notes.push(format!("rss_after_close_kb={rss_closed}"));

    let t = Instant::now();
    let db = Db::open(&db_path, config.clone()).expect("reopen");
    phases.push(phase("reopen", t.elapsed().as_secs_f64() * 1000.0, 0));
    notes.push(format!("rss_after_reopen_kb={}", rss_kb()));

    let t = Instant::now();
    let counted2 = db
        .execute(&format!("SELECT COUNT(*) FROM {}", schema.table()))
        .ok()
        .and_then(
            |r| match r.rows().first().and_then(|x| x.values().first()) {
                Some(Value::Int64(n)) => Some(*n as u64),
                _ => None,
            },
        )
        .unwrap_or(0);
    phases.push(phase(
        "reopen_count",
        t.elapsed().as_secs_f64() * 1000.0,
        counted2,
    ));
    notes.push(format!("rss_after_reopen_count_kb={}", rss_kb()));
    if counted != rows || counted2 != rows {
        notes.push(format!("COUNT MISMATCH first={counted} second={counted2}"));
    }

    let t = Instant::now();
    drop(db);
    phases.push(phase("final_close", t.elapsed().as_secs_f64() * 1000.0, 0));
    notes.push(format!("rss_after_final_close_kb={}", rss_kb()));

    let (samples, wall_ms) = sampler.stop();
    let (cpu1_user, cpu1_sys) = cpu_ms();
    m.cpu_user_ms = cpu1_user - cpu0_user;
    m.cpu_sys_ms = cpu1_sys - cpu0_sys;
    if wall_ms > 0.0 {
        m.cpu_pct = 100.0 * (m.cpu_user_ms + m.cpu_sys_ms) / wall_ms;
    }
    m.source_bytes = source_bytes;
    m.finalize(
        &samples,
        wall_ms.max(t_all.elapsed().as_secs_f64() * 1000.0),
    );
    m.final_db_bytes = file_len(&db_path) + file_len(&wal_path_for(&db_path));
    m.phases = phases;
    m.notes = notes;
    m.emit(&args.get("out").map(PathBuf::from));
}
