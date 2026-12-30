use decentdb::{Db, DbConfig, ProcessCoordinationMode, Value};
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

const TXN_READ_READY: &str = "DDB_MP_TXN_READ_READY";
const TXN_READ_GO: &str = "DDB_MP_TXN_READ_GO";
const TXN_READ_RESULT: &str = "DDB_MP_TXN_READ_RESULT";
const TXN_WRITE_AFTER_READ: &str = "DDB_MP_TXN_WRITE_AFTER_READ";

fn short_wait_config() -> DbConfig {
    DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        process_coordination_timeout_ms: 2_000,
        ..DbConfig::default()
    }
}

#[test]
fn multiprocess_read_only_transaction_worker_entry() {
    let Ok(ready) = std::env::var(TXN_READ_READY) else {
        return;
    };
    let path = std::env::var(WORKER_DB).unwrap();
    let go = std::env::var(TXN_READ_GO).unwrap();
    let result_path = std::env::var(TXN_READ_RESULT).unwrap();
    let db = Db::open_or_create(&path, short_wait_config()).unwrap();
    let write_after_read = std::env::var(TXN_WRITE_AFTER_READ).is_ok();
    db.begin_transaction().unwrap();
    let before = db.execute("SELECT COUNT(*) FROM ledger").unwrap().rows()[0].values()[0].clone();
    std::fs::write(&ready, b"ready").unwrap();
    while !std::path::Path::new(&go).exists() {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    if write_after_read {
        let outcome = match db.execute("INSERT INTO ledger(id, cents) VALUES (900, 1)") {
            Ok(_) => "ok".to_string(),
            Err(error) => error.to_string(),
        };
        std::fs::write(&result_path, outcome).unwrap();
        let _ = db.rollback_transaction();
        return;
    }
    let after = db.execute("SELECT COUNT(*) FROM ledger").unwrap().rows()[0].values()[0].clone();
    std::fs::write(&result_path, format!("{before:?}|{after:?}")).unwrap();
    db.commit_transaction().unwrap();
}

fn run_read_transaction_case(write_after_read: bool) -> (String, Vec<i64>) {
    use std::process::Command;
    use std::thread;
    use std::time::Duration;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("read-txn.ddb");
    let setup = Db::open_or_create(&path, short_wait_config()).unwrap();
    setup
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        .unwrap();
    setup
        .execute("INSERT INTO ledger(id, cents) VALUES (1, 1)")
        .unwrap();
    drop(setup);

    let ready = dir.path().join("ready");
    let go = dir.path().join("go");
    let result = dir.path().join("result");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "multiprocess_read_only_transaction_worker_entry",
            "--nocapture",
        ])
        .env(WORKER_DB, &path)
        .env(TXN_READ_READY, &ready)
        .env(TXN_READ_GO, &go)
        .env(TXN_READ_RESULT, &result);
    if write_after_read {
        command.env(TXN_WRITE_AFTER_READ, "1");
    }
    let mut child = command.spawn().unwrap();
    while !ready.exists() {
        thread::sleep(Duration::from_millis(10));
    }

    let writer = Db::open_or_create(&path, short_wait_config()).unwrap();
    writer
        .execute("INSERT INTO ledger(id, cents) VALUES (2, 2)")
        .unwrap();
    writer.begin_transaction().unwrap();
    writer
        .execute("INSERT INTO ledger(id, cents) VALUES (3, 3)")
        .unwrap();
    writer.commit_transaction().unwrap();
    std::fs::write(&go, b"go").unwrap();
    assert!(child.wait().unwrap().success());
    let outcome = std::fs::read_to_string(&result).unwrap();
    let db = Db::open_or_create(&path, short_wait_config()).unwrap();
    let final_ids = db
        .execute("SELECT id FROM ledger ORDER BY id")
        .unwrap()
        .rows()
        .iter()
        .map(|row| match row.values()[0] {
            decentdb::Value::Int64(id) => id,
            ref other => panic!("unexpected id value: {other:?}"),
        })
        .collect();
    (outcome, final_ids)
}

#[test]
fn read_only_explicit_transaction_does_not_block_other_process_writers() {
    let (outcome, final_ids) = run_read_transaction_case(false);
    assert_eq!(outcome, "Int64(1)|Int64(1)");
    assert_eq!(final_ids, vec![1, 2, 3]);
}

#[test]
fn read_then_write_explicit_transaction_fails_with_conflict() {
    let (outcome, final_ids) = run_read_transaction_case(true);
    assert!(
        outcome.to_ascii_lowercase().contains("conflict")
            || outcome.to_ascii_lowercase().contains("busy"),
        "{outcome}"
    );
    assert_eq!(final_ids, vec![1, 2, 3]);
}

#[test]
fn reader_safe_refresh_preserves_spilled_versions_for_active_snapshot() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("spilled-reader.ddb");
    let config = DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        process_coordination_timeout_ms: 2_000,
        paged_row_storage: false,
        wal_index_hot_set_pages: 1,
        ..DbConfig::default()
    };
    let setup = Db::open_or_create(&path, config.clone()).unwrap();
    setup
        .execute("CREATE TABLE page_versions(id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    setup
        .execute("CREATE TABLE side(id INTEGER PRIMARY KEY)")
        .unwrap();
    setup
        .execute("INSERT INTO page_versions VALUES (1, 'v1')")
        .unwrap();
    drop(setup);

    let reader = Db::open_or_create(&path, config.clone()).unwrap();
    let writer = Db::open_or_create(&path, config.clone()).unwrap();
    reader.begin_transaction().unwrap();
    let before = reader
        .execute("SELECT val FROM page_versions WHERE id=1")
        .unwrap()
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(before, Value::Text("v1".into()));

    writer
        .execute("UPDATE page_versions SET val='v2' WHERE id=1")
        .unwrap();
    writer
        .execute("UPDATE page_versions SET val='v3' WHERE id=1")
        .unwrap();

    // The write-first upgrade triggers a reader-safe coordination refresh
    // and then rejects the stale read-then-write snapshot.
    let conflict = reader.execute("INSERT INTO side VALUES (1)");
    assert!(conflict.is_err(), "read-then-write must conflict");
    let after = reader
        .execute("SELECT val FROM page_versions WHERE id=1")
        .unwrap()
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(after, Value::Text("v1".into()));
    reader.rollback_transaction().unwrap();

    let fresh = writer
        .execute("SELECT val FROM page_versions WHERE id=1")
        .unwrap()
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(fresh, Value::Text("v3".into()));
}

const IMM_READY: &str = "DDB_MP_IMM_READY";
const IMM_GO: &str = "DDB_MP_IMM_GO";
const IMM_RESULT: &str = "DDB_MP_IMM_RESULT";

#[test]
fn multiprocess_begin_immediate_worker_entry() {
    let Ok(ready) = std::env::var(IMM_READY) else {
        return;
    };
    let path = std::env::var(WORKER_DB).unwrap();
    let go = std::env::var(IMM_GO).unwrap();
    let result_path = std::env::var(IMM_RESULT).unwrap();
    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();

    db.begin_immediate_transaction().unwrap();
    let before = db
        .execute("SELECT cents FROM ledger WHERE id = 1")
        .unwrap()
        .rows()[0]
        .values()[0]
        .clone();
    let Value::Int64(before_cents) = before else {
        panic!("expected Int64 cents, got {before:?}");
    };
    std::fs::write(&ready, b"ready").unwrap();
    while !std::path::Path::new(&go).exists() {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    // Because BEGIN IMMEDIATE holds the writer lock from BEGIN, no other
    // process could commit between our read and this write.
    db.execute(&format!(
        "UPDATE ledger SET cents = {} WHERE id = 1",
        before_cents + 10
    ))
    .unwrap();
    db.commit_transaction().unwrap();
    std::fs::write(&result_path, "ok").unwrap();
}

#[test]
fn begin_immediate_prevents_read_then_write_conflict() {
    use std::process::Command;
    use std::thread;
    use std::time::Duration;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("begin-immediate.ddb");
    let setup = Db::open_or_create(&path, multiprocess_config()).unwrap();
    setup
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        .unwrap();
    setup
        .execute("INSERT INTO ledger(id, cents) VALUES (1, 100)")
        .unwrap();
    drop(setup);

    // Open the competing handle before the BEGIN IMMEDIATE worker acquires
    // the cross-process writer lock (open also serializes recovery on it).
    let short_cfg = DbConfig {
        process_coordination: ProcessCoordinationMode::Required,
        process_coordination_timeout_ms: 150,
        ..DbConfig::default()
    };
    let contender = Db::open_or_create(&path, short_cfg).unwrap();

    let ready = dir.path().join("ready");
    let go = dir.path().join("go");
    let result = dir.path().join("result");
    let mut imm_child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "multiprocess_begin_immediate_worker_entry",
            "--nocapture",
        ])
        .env(WORKER_DB, &path)
        .env(IMM_READY, &ready)
        .env(IMM_GO, &go)
        .env(IMM_RESULT, &result)
        .spawn()
        .unwrap();
    while !ready.exists() {
        thread::sleep(Duration::from_millis(10));
    }

    let err = contender
        .execute("UPDATE ledger SET cents = 999 WHERE id = 1")
        .expect_err("competing writer must block and time out while BEGIN IMMEDIATE holds lock");
    assert!(
        err.diagnostic().retryable,
        "timeout error must be marked retryable: {:?}",
        err.diagnostic()
    );
    drop(contender);

    // Let the BEGIN IMMEDIATE transaction finish and commit without conflict.
    std::fs::write(&go, b"go").unwrap();
    assert!(imm_child.wait().unwrap().success());
    assert_eq!(std::fs::read_to_string(&result).unwrap(), "ok");

    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let cents = db
        .execute("SELECT cents FROM ledger WHERE id = 1")
        .unwrap()
        .rows()[0]
        .values()[0]
        .clone();
    assert_eq!(cents, Value::Int64(110));
}

#[test]
fn structured_transaction_conflict_is_retryable() {
    let err = decentdb::DbError::transaction_conflict(
        "transaction conflict: WAL advanced after this transaction read its snapshot; retry",
    );
    let diag = err.diagnostic();
    assert_eq!(diag.subcode, "transaction.conflict");
    assert!(diag.retryable);
    assert!(!diag.permanent);
    assert_eq!(diag.sqlstate, Some("40001"));
}

const STRESS_DB: &str = "DDB_MP_STRESS_DB";
const STRESS_WORKER: &str = "DDB_MP_STRESS_WORKER";
const STRESS_OPS: &str = "DDB_MP_STRESS_OPS";

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

#[test]
fn multiprocess_stress_worker_entry() {
    let Ok(path) = std::env::var(STRESS_DB) else {
        return;
    };
    let worker: i64 = std::env::var(STRESS_WORKER).unwrap().parse().unwrap();
    let ops: i64 = std::env::var(STRESS_OPS).unwrap().parse().unwrap();
    let mut rng = 0xD1B5_4A32_D192_ED03_u64 ^ ((worker as u64).wrapping_add(1) * 0x9E37_79B9);
    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let mut seq = 0_i64;
    for _ in 0..ops {
        let roll = xorshift64(&mut rng) % 10;
        let attempt_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        if roll < 3 {
            // Read-only explicit transaction.
            loop {
                let res = db.begin_transaction().and_then(|()| {
                    let count = db.execute("SELECT COUNT(*) FROM stress_ledger")?;
                    let _ = count;
                    db.commit_transaction()
                });
                match res {
                    Ok(_) => break,
                    Err(err) if err.diagnostic().retryable => {
                        let _ = db.rollback_transaction();
                        assert!(
                            std::time::Instant::now() < attempt_deadline,
                            "read txn timed out: {err}"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    Err(err) => {
                        let _ = db.rollback_transaction();
                        panic!("unexpected read txn error: {err}");
                    }
                }
            }
        } else if roll < 7 {
            // BEGIN IMMEDIATE read-modify-write inserting one row per worker op.
            seq += 1;
            let row_id = worker * 10_000 + seq;
            let cents = (seq % 7) + 1;
            loop {
                let res = db.begin_immediate_transaction().and_then(|()| {
                    let _ = db.execute("SELECT COUNT(*) FROM stress_ledger")?;
                    db.execute(&format!(
                        "INSERT INTO stress_ledger(id, cents) VALUES ({row_id}, {cents})"
                    ))?;
                    db.commit_transaction()
                });
                match res {
                    Ok(_) => break,
                    Err(err) if err.diagnostic().retryable => {
                        let _ = db.rollback_transaction();
                        assert!(
                            std::time::Instant::now() < attempt_deadline,
                            "immediate txn timed out: {err}"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    Err(err) => {
                        let _ = db.rollback_transaction();
                        panic!("unexpected immediate txn error: {err}");
                    }
                }
            }
        } else if roll < 9 {
            // Autocommit write.
            seq += 1;
            let row_id = worker * 10_000 + seq;
            let cents = (seq % 7) + 1;
            loop {
                match db.execute(&format!(
                    "INSERT INTO stress_ledger(id, cents) VALUES ({row_id}, {cents})"
                )) {
                    Ok(_) => break,
                    Err(err) if err.diagnostic().retryable => {
                        assert!(
                            std::time::Instant::now() < attempt_deadline,
                            "autocommit write timed out: {err}"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    Err(err) => panic!("unexpected autocommit error: {err}"),
                }
            }
        } else {
            // Periodic checkpoint (busy is acceptable while readers/writers are active).
            let _ = db.checkpoint();
        }
    }
    let out_path = format!("{path}.worker-{worker}.done");
    let expected_sum: i64 = (1..=seq).map(|s| (s % 7) + 1).sum();
    std::fs::write(out_path, format!("{seq},{expected_sum}")).unwrap();
}

#[test]
fn randomized_multiprocess_stress_with_readers_writers_and_checkpoints() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("stress.ddb");
    let setup = Db::open_or_create(&path, multiprocess_config()).unwrap();
    setup
        .execute("CREATE TABLE stress_ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        .unwrap();
    drop(setup);

    let exe = std::env::current_exe().unwrap();
    let worker_count = 4_i64;
    let ops_per_worker = 30_i64;
    let mut children = Vec::new();
    for worker in 0..worker_count {
        let mut command = std::process::Command::new(&exe);
        command
            .args(["--exact", "multiprocess_stress_worker_entry", "--nocapture"])
            .env(STRESS_DB, &path)
            .env(STRESS_WORKER, worker.to_string())
            .env(STRESS_OPS, ops_per_worker.to_string());
        children.push(command.spawn().unwrap());
    }
    let mut statuses = Vec::with_capacity(children.len());
    for mut child in children {
        statuses.push(child.wait().unwrap());
    }
    for (worker, status) in statuses.iter().enumerate() {
        assert!(status.success(), "stress worker {worker} failed: {status}");
    }

    let mut total_rows = 0_i64;
    let mut total_sum = 0_i64;
    for worker in 0..worker_count {
        let done_path = format!("{}.worker-{worker}.done", path.display());
        let text = std::fs::read_to_string(done_path).unwrap();
        let mut parts = text.trim().split(',');
        total_rows += parts.next().unwrap().parse::<i64>().unwrap();
        total_sum += parts.next().unwrap().parse::<i64>().unwrap();
    }

    let db = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let result = db
        .execute("SELECT COUNT(*), SUM(cents) FROM stress_ledger")
        .unwrap();
    assert_eq!(result.rows()[0].values()[0], Value::Int64(total_rows));
    assert_eq!(result.rows()[0].values()[1], Value::Int64(total_sum));
    let check = db.execute("PRAGMA integrity_check").unwrap();
    assert_eq!(
        check.rows().first().and_then(|r| r.values().first()),
        Some(&Value::Text("ok".into())),
        "integrity_check failed: {check:?}"
    );
}

#[test]
fn cross_process_checkpoint_and_same_lsn_commit_does_not_serve_stale_runtime() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("coord-checkpoint-epoch.ddb");
    let setup = Db::open_or_create(&path, multiprocess_config()).unwrap();
    setup
        .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    setup
        .execute("INSERT INTO items VALUES (1, 'one')")
        .unwrap();
    drop(setup);

    let reader = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let writer = Db::open_or_create(&path, multiprocess_config()).unwrap();

    // Prime reader's runtime and checkpoint epoch.
    assert_eq!(
        reader.execute("SELECT COUNT(*) FROM items").unwrap().rows()[0].values()[0],
        Value::Int64(1)
    );

    // Writer checkpoints and inserts identical-shape rows so post-checkpoint
    // WAL offsets can collide with prior LSNs.
    writer.checkpoint().unwrap();
    writer
        .execute("INSERT INTO items VALUES (2, 'two')")
        .unwrap();
    writer.checkpoint().unwrap();
    writer
        .execute("INSERT INTO items VALUES (3, 'tre')")
        .unwrap();

    // Reader must observe the new checkpoint epoch, refresh its runtime, and
    // pass integrity_check without serving stale manifest pointers.
    assert_eq!(
        reader.execute("SELECT COUNT(*) FROM items").unwrap().rows()[0].values()[0],
        Value::Int64(3)
    );
    let check = reader.execute("PRAGMA integrity_check").unwrap();
    assert_eq!(
        check.rows().first().and_then(|r| r.values().first()),
        Some(&Value::Text("ok".into())),
        "integrity_check failed: {check:?}"
    );
}

#[test]
fn cross_process_checkpoint_and_same_lsn_commit_followed_by_local_checkpoint_does_not_preserve_stale_runtime()
 {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("coord-local-checkpoint-aba.ddb");
    let setup = Db::open_or_create(&path, multiprocess_config()).unwrap();
    setup
        .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    setup
        .execute("INSERT INTO items VALUES (1, 'one')")
        .unwrap();
    setup.checkpoint().unwrap();
    drop(setup);

    let handle_a = Db::open_or_create(&path, multiprocess_config()).unwrap();
    let handle_b = Db::open_or_create(&path, multiprocess_config()).unwrap();

    // Handle A commits a single row so its last_runtime_lsn and
    // writer_last_commit_lsn sit at LSN K.
    handle_a
        .execute("INSERT INTO items VALUES (2, 'two')")
        .unwrap();

    // Handle B commits more rows, checkpoints (resetting WAL to 0), then
    // commits a single identical-shape row to collide with LSN K.
    handle_b
        .execute("INSERT INTO items VALUES (3, 'tre')")
        .unwrap();
    handle_b
        .execute("INSERT INTO items VALUES (4, 'for')")
        .unwrap();
    handle_b.checkpoint().unwrap();
    handle_b
        .execute("INSERT INTO items VALUES (5, 'fiv')")
        .unwrap();

    // Handle A checkpoints directly, folding Handle B's LSN K into the main
    // database file. It must NOT mark its stale pre-checkpoint runtime current
    // merely because header.last_checkpoint_lsn == last_runtime_lsn.
    handle_a.checkpoint().unwrap();

    assert_eq!(
        handle_a
            .execute("SELECT COUNT(*) FROM items")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(5)
    );
    handle_a
        .execute("INSERT INTO items VALUES (6, 'six')")
        .unwrap();
    assert_eq!(
        handle_a
            .execute("SELECT COUNT(*) FROM items")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(6)
    );
    let check = handle_a.execute("PRAGMA integrity_check").unwrap();
    assert_eq!(
        check.rows().first().and_then(|r| r.values().first()),
        Some(&Value::Text("ok".into())),
        "integrity_check failed: {check:?}"
    );
}
