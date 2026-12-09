//! Crash-recovery experiments against disposable databases.
//!
//! A parent process spawns a child, kills it with SIGKILL at a controlled
//! point, then reopens and verifies the database.

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use decentdb::{Db, Value};

use crate::common::*;
use crate::rowgen::*;

fn marker_path(db: &Path, tag: &str) -> PathBuf {
    let mut s = db.as_os_str().to_os_string();
    s.push(format!(".{tag}.marker"));
    PathBuf::from(s)
}

fn write_marker(db: &Path, tag: &str) {
    let _ = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(marker_path(db, tag))
        .and_then(|mut f| std::io::Write::write_all(&mut f, b"1"));
}

fn hard_exit(code: i32) -> ! {
    // SAFETY: _exit terminates the process immediately without running
    // destructors, emulating a process crash.
    unsafe { libc::_exit(code) }
}

fn insert_journal(db: &Db, job: &str, rows: u64) {
    db.execute(
        "CREATE TABLE IF NOT EXISTS _import_journal (
            job_id TEXT PRIMARY KEY,
            committed_rows INT64 NOT NULL,
            phase TEXT NOT NULL
        )",
    )
    .expect("journal table");
    db.execute_with_params(
        "INSERT INTO _import_journal (job_id, committed_rows, phase) VALUES ($1, $2, $3)",
        &[
            Value::Text(job.to_string()),
            Value::Int64(rows as i64),
            Value::Text("committed".to_string()),
        ],
    )
    .expect("journal insert");
}

fn child(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    let rows = args.u("rows", 100_000);
    let batch = args.u("batch", 10_000).max(1);
    let mode = args.s("child_mode", "tx_commit");
    let schema = Schema::parse(&args.s("schema", "narrow"));
    let seed = args.u("seed", 42);
    let journal = args.has("journal");
    let spec = RowSpec {
        schema,
        text_len: 24,
        blob_len: 0,
        payload_len: 0,
    };

    remove_db_files(&db_path);
    let db = Db::create(&db_path, db_config(args)).expect("create");
    if schema == Schema::Fk && mode != "validate" {
        db.execute("CREATE TABLE parent (id INT64 PRIMARY KEY, label TEXT)")
            .expect("parent");
    }
    db.execute(create_schema_sql(schema)).expect("schema");
    let insert = insert_sql(schema);
    let mut rowgen = Gen::new(seed);

    match mode.as_str() {
        "tx_commit" => {
            if journal {
                db.execute(
                    "CREATE TABLE _import_journal (
                        job_id TEXT PRIMARY KEY,
                        committed_rows INT64 NOT NULL,
                        phase TEXT NOT NULL
                    )",
                )
                .expect("journal table");
            }
            let mut txn = db.transaction().expect("txn");
            let stmt = txn.prepare(&insert).expect("prepare");
            let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
            for _ in 0..rows {
                let (mut p, _) = rowgen.next(&spec);
                bh.execute_mut(&mut p).expect("insert");
            }
            drop(bh);
            if journal {
                let js = txn
                    .prepare(
                        "INSERT INTO _import_journal (job_id, committed_rows, phase) VALUES ($1, $2, $3)",
                    )
                    .expect("prepare journal");
                txn.execute_prepared(
                    &js,
                    &[
                        Value::Text("job-1".to_string()),
                        Value::Int64(rows as i64),
                        Value::Text("committed".to_string()),
                    ],
                )
                .expect("journal insert in txn");
            }
            txn.commit().expect("commit");
            // Crash immediately after commit, before any external journal write.
            hard_exit(137);
        }
        "tx_abort" => {
            let mut txn = db.transaction().expect("txn");
            let stmt = txn.prepare(&insert).expect("prepare");
            let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
            for _ in 0..rows {
                let (mut p, _) = rowgen.next(&spec);
                bh.execute_mut(&mut p).expect("insert");
            }
            // Crash before commit.
            hard_exit(137);
        }
        "batch_commit" => {
            let mut done = 0_u64;
            let mut commits = 0_u64;
            while done < rows {
                let take = (rows - done).min(batch);
                let mut txn = db.transaction().expect("txn");
                let stmt = txn.prepare(&insert).expect("prepare");
                let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
                for _ in 0..take {
                    let (mut p, _) = rowgen.next(&spec);
                    bh.execute_mut(&mut p).expect("insert");
                }
                drop(bh);
                txn.commit().expect("commit");
                commits += 1;
                done += take;
                if commits == 1 {
                    write_marker(&db_path, "first_commit");
                }
                if journal {
                    insert_journal(&db, &format!("job-commit-{commits}"), done);
                }
            }
            write_marker(&db_path, "all_committed");
            std::thread::sleep(Duration::from_secs(30));
            hard_exit(0);
        }
        "checkpoint" => {
            let mut txn = db.transaction().expect("txn");
            let stmt = txn.prepare(&insert).expect("prepare");
            let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
            for _ in 0..rows {
                let (mut p, _) = rowgen.next(&spec);
                bh.execute_mut(&mut p).expect("insert");
            }
            drop(bh);
            txn.commit().expect("commit");
            write_marker(&db_path, "before_checkpoint");
            db.checkpoint_wal().expect("checkpoint");
            write_marker(&db_path, "after_checkpoint");
            std::thread::sleep(Duration::from_secs(30));
            hard_exit(0);
        }
        "index" => {
            let mut txn = db.transaction().expect("txn");
            let stmt = txn.prepare(&insert).expect("prepare");
            let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
            for _ in 0..rows {
                let (mut p, _) = rowgen.next(&spec);
                bh.execute_mut(&mut p).expect("insert");
            }
            drop(bh);
            txn.commit().expect("commit");
            db.checkpoint_wal().expect("checkpoint");
            write_marker(&db_path, "before_index");
            db.execute("CREATE INDEX crash_idx ON events(score)")
                .expect("create index");
            write_marker(&db_path, "after_index");
            std::thread::sleep(Duration::from_secs(30));
            hard_exit(0);
        }
        "validate" => {
            // Load child rows, then add a FK constraint over existing rows.
            db.execute("CREATE TABLE parent (id INT64 PRIMARY KEY, label TEXT)")
                .expect("parent");
            let mut txn = db.transaction().expect("txn");
            let pstmt = txn
                .prepare("INSERT INTO parent (id, label) VALUES ($1, $2)")
                .expect("prepare parent");
            let mut pbh = txn.prepared_batch(&pstmt, 2).expect("parent batch");
            for id in 0..(rows / 10).max(1) {
                let mut p = vec![Value::Int64(id as i64), Value::Text(format!("p{id}"))];
                pbh.execute_mut(&mut p).expect("parent insert");
            }
            drop(pbh);
            txn.commit().expect("commit parents");
            let mut txn = db.transaction().expect("txn");
            let stmt = txn.prepare(&insert).expect("prepare");
            let mut bh = txn.prepared_batch(&stmt, 5).expect("batch");
            for _ in 0..rows {
                let (mut p, _) = rowgen.next(&spec);
                // parent_id is id % 100_000; ensure all parents exist by
                // rewriting the FK column to a valid parent id.
                if p.len() > 1 {
                    p[1] = Value::Int64(0);
                }
                bh.execute_mut(&mut p).expect("insert");
            }
            drop(bh);
            txn.commit().expect("commit");
            db.checkpoint_wal().expect("checkpoint");
            write_marker(&db_path, "before_validate");
            let _ = db.execute(
                "ALTER TABLE child ADD CONSTRAINT crash_fk FOREIGN KEY (parent_id) REFERENCES parent(id)",
            );
            write_marker(&db_path, "after_validate");
            std::thread::sleep(Duration::from_secs(30));
            hard_exit(0);
        }
        other => panic!("unknown child mode {other}"),
    }
}

fn child_output_json(stdout: &str) -> Option<serde_json::Value> {
    stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line.trim()).ok())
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

fn wait_for_marker(path: &Path, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

pub fn run(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    if let Some(parent) = db_path.parent() {
        ensure_dir(parent);
    }
    let mode = args.s("mode", "tx_commit");
    let rows = args.u("rows", 100_000);
    let delay_ms = args.u("delay_ms", 50);

    let marker_tag = match mode.as_str() {
        "batch_commit" => "first_commit",
        "checkpoint" => "before_checkpoint",
        "index" => "before_index",
        "validate" => "before_validate",
        _ => "none",
    };
    let marker = marker_path(&db_path, marker_tag);
    let _ = fs::remove_file(&marker);

    let mut extra: Vec<String> = vec![
        "crash-child".to_string(),
        "--db".to_string(),
        db_path.display().to_string(),
        "--child-mode".to_string(),
        mode.clone(),
        "--rows".to_string(),
        rows.to_string(),
        "--batch".to_string(),
        args.s("batch", "10000"),
        "--schema".to_string(),
        args.s("schema", "narrow"),
        "--seed".to_string(),
        args.s("seed", "42"),
        "--sync".to_string(),
        args.s("sync", "full"),
    ];
    if args.has("journal") {
        extra.push("--journal".to_string());
    }

    let start = Instant::now();
    let mut child = spawn_self(&extra);
    let observed = if marker_tag == "none" {
        // Crash modes without a marker commit then exit; wait for exit.
        true
    } else {
        wait_for_marker(&marker, Duration::from_secs(120))
    };
    if observed && marker_tag != "none" {
        std::thread::sleep(Duration::from_millis(delay_ms));
    }
    if marker_tag == "none" {
        // tx_commit / tx_abort exit on their own after the crash point.
        let _ = child.wait();
    } else {
        let killed = child.kill().is_ok();
        let _ = child.wait();
        let _ = killed;
    }
    let killed_at_ms = start.elapsed().as_secs_f64() * 1000.0;

    let t = Instant::now();
    let db = match Db::open(&db_path, db_config(args)) {
        Ok(db) => db,
        Err(error) => {
            println!(
                "{}",
                serde_json::json!({
                    "scenario": format!("crash_{mode}"),
                    "recovery": "open_failed",
                    "error": error.to_string(),
                    "killed_at_ms": killed_at_ms,
                    "marker_observed": observed,
                })
            );
            return;
        }
    };
    let recovery_ms = t.elapsed().as_secs_f64() * 1000.0;

    let integrity = db
        .execute("PRAGMA integrity_check")
        .ok()
        .and_then(|r| r.rows().first().and_then(|x| x.values().first()).cloned())
        .map(|v| format!("{v:?}"));
    let count = |table: &str| -> i64 {
        db.execute(&format!("SELECT COUNT(*) FROM {table}"))
            .ok()
            .and_then(
                |r| match r.rows().first().and_then(|x| x.values().first()) {
                    Some(Value::Int64(n)) => Some(*n),
                    _ => None,
                },
            )
            .unwrap_or(-1)
    };
    let table = Schema::parse(&args.s("schema", "narrow")).table();
    let row_count = count(table);
    let journal_count = count("_import_journal");
    let mut index_report = Vec::new();
    for index in db.list_indexes().unwrap_or_default() {
        let ok = db.verify_index(&index.name).is_ok();
        index_report.push(serde_json::json!({
            "name": index.name,
            "fresh": index.fresh,
            "verify_ok": ok,
        }));
    }
    // Writability probe with a valid literal row.
    let writable = match table {
        "events" => db
            .execute("INSERT INTO events (id, name, flag, score, note) VALUES (900000001, 'post-crash', true, 1.0, NULL)")
            .is_ok(),
        "metrics" => db
            .execute("INSERT INTO metrics (id, uid, title, body, amount, created, active) VALUES (900000002, CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID), 't', 'b', CAST('1.0' AS DECIMAL(18,4)), 0, true)")
            .is_ok(),
        _ => db
            .execute("INSERT INTO child (id, parent_id, payload) VALUES (900000003, 0, 'post-crash')")
            .is_ok(),
    };
    let checkpoint_ms = {
        let t = Instant::now();
        let _ = db.checkpoint_wal();
        t.elapsed().as_secs_f64() * 1000.0
    };
    let final_count = count(table);
    drop(db);

    let out = serde_json::json!({
        "scenario": format!("crash_{mode}"),
        "mode": mode,
        "rows_requested": rows,
        "marker_observed": observed,
        "killed_at_ms": killed_at_ms,
        "recovery_open_ms": recovery_ms,
        "integrity": integrity,
        "row_count": row_count,
        "journal_rows": journal_count,
        "indexes": index_report,
        "writable_after_recovery": writable,
        "checkpoint_ms": checkpoint_ms,
        "final_row_count": final_count,
        "db_bytes": file_len(&db_path),
        "wal_bytes": file_len(&wal_path_for(&db_path)),
    });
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

pub fn child_entry(args: &Args) {
    child(args);
}
