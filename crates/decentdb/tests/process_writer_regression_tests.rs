use decentdb::{Db, DbConfig, ProcessCoordinationMode};
use tempfile::TempDir;

const WORKER_DB: &str = "DDB_MP_WORKER_DB";
const WORKER_ID: &str = "DDB_MP_WORKER_ID";
const WORKER_MODE: &str = "DDB_MP_WORKER_MODE";
const WORKER_QUEUE: &str = "DDB_MP_WORKER_QUEUE";

fn multiprocess_config() -> DbConfig {
    DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        process_coordination_timeout_ms: 10_000,
        write_queue_enabled: std::env::var(WORKER_QUEUE).is_ok(),
        ..DbConfig::default()
    }
}

#[test]
fn multiprocess_worker_entry() {
    let Ok(path) = std::env::var(WORKER_DB) else {
        return;
    };
    let worker: i64 = std::env::var(WORKER_ID).unwrap().parse().unwrap();
    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let mode = std::env::var(WORKER_MODE).unwrap_or_else(|_| "explicit".to_string());
    for i in 0..25_i64 {
        let first = worker * 100 + i * 2 + 1;
        let sql = format!(
            "INSERT INTO ledger(id, cents) VALUES ({first}, 1), ({}, 2)",
            first + 1
        );
        let attempt_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let result = if mode == "autocommit" {
                if std::env::var(WORKER_QUEUE).is_ok() {
                    db.execute_queued(&sql).map(|_| 0)
                } else {
                    db.execute(&sql).map(|_| 0)
                }
            } else {
                db.begin_transaction().unwrap();
                db.execute(&sql).and_then(|_| db.commit_transaction())
            };
            match result {
                Ok(_) => break,
                Err(error) => {
                    let _ = db.rollback_transaction();
                    assert!(
                        std::time::Instant::now() < attempt_deadline,
                        "worker {worker} could not commit after retries: {error}"
                    );
                }
            }
        }
    }
}

fn run_multiprocess_ledger(mode: &str, queued: bool) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("multiprocess.ddb");
    let setup = Db::open_or_create(&path, multiprocess_config()).unwrap();
    setup
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        .unwrap();
    drop(setup);

    let exe = std::env::current_exe().unwrap();
    let mut children = Vec::new();
    for worker in 0..3_i64 {
        let mut command = std::process::Command::new(&exe);
        command
            .args(["--exact", "multiprocess_worker_entry", "--nocapture"])
            .env(WORKER_DB, &path)
            .env(WORKER_MODE, mode)
            .env(WORKER_ID, worker.to_string());
        if queued {
            command.env(WORKER_QUEUE, "1");
        }
        children.push(command.spawn().unwrap());
    }
    for mut child in children {
        assert!(child.wait().unwrap().success(), "worker process failed");
    }

    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let result = db
        .execute("SELECT COUNT(*), SUM(cents) FROM ledger")
        .unwrap();
    assert_eq!(result.rows()[0].values()[0], decentdb::Value::Int64(150));
    assert_eq!(result.rows()[0].values()[1], decentdb::Value::Int64(225));
}

#[test]
fn three_processes_do_not_lose_explicit_commits() {
    run_multiprocess_ledger("explicit", false);
}

#[test]
fn three_processes_do_not_lose_autocommit_rows() {
    run_multiprocess_ledger("autocommit", false);
}

#[test]
fn three_processes_do_not_lose_queued_autocommit_rows() {
    run_multiprocess_ledger("autocommit", true);
}

const READER_READY: &str = "DDB_MP_READER_READY";
const READER_GO: &str = "DDB_MP_READER_GO";
const READER_RESULT: &str = "DDB_MP_READER_RESULT";

#[test]
fn multiprocess_reader_worker_entry() {
    let Ok(ready) = std::env::var(READER_READY) else {
        return;
    };
    let path = std::env::var(WORKER_DB).unwrap();
    let go = std::env::var(READER_GO).unwrap();
    let result_path = std::env::var(READER_RESULT).unwrap();
    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let snapshot = db.hold_snapshot().unwrap();
    std::fs::write(&ready, b"ready").unwrap();
    while !std::path::Path::new(&go).exists() {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let outcome = match db.execute("INSERT INTO ledger(id, cents) VALUES (900, 1)") {
        Ok(_) => "ok",
        Err(error) if error.to_string().to_ascii_lowercase().contains("busy") => "busy",
        Err(error) => panic!("unexpected reader-writer error: {error}"),
    };
    std::fs::write(&result_path, outcome).unwrap();
    db.release_snapshot(snapshot).unwrap();
}

#[test]
fn active_reader_does_not_allow_overwriting_another_process_commit() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("reader-writer.ddb");
    let setup = Db::open_or_create(&path, multiprocess_config()).unwrap();
    setup
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        .unwrap();
    drop(setup);

    let ready = dir.path().join("ready");
    let go = dir.path().join("go");
    let result = dir.path().join("result");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "multiprocess_reader_worker_entry", "--nocapture"])
        .env(WORKER_DB, &path)
        .env(READER_READY, &ready)
        .env(READER_GO, &go)
        .env(READER_RESULT, &result)
        .spawn()
        .unwrap();
    while !ready.exists() {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let writer = Db::open_or_create(&path, multiprocess_config()).unwrap();
    writer
        .execute("INSERT INTO ledger(id, cents) VALUES (1, 1)")
        .unwrap();
    std::fs::write(&go, b"go").unwrap();
    assert!(child.wait().unwrap().success());

    let outcome = std::fs::read_to_string(&result).unwrap();
    assert!(outcome == "busy" || outcome == "ok", "{outcome}");
    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let rows = db
        .execute("SELECT id, cents FROM ledger ORDER BY id")
        .unwrap()
        .rows()
        .to_vec();
    assert!(
        rows.iter()
            .any(|row| row.values()[0] == decentdb::Value::Int64(1))
    );
    assert_eq!(rows.len(), if outcome == "ok" { 2 } else { 1 });
}
