use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir() -> PathBuf {
    let id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("decentdb-backup-cli-{id}"));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn run(args: &[&str]) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args(args)
        .output()
        .unwrap();
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[test]
fn backup_create_incremental_list_verify_and_restore() {
    let dir = temp_dir();
    let db = dir.join("source.ddb");
    let backup = dir.join("backup");
    let restored = dir.join("restored.ddb");
    let db_arg = db.to_string_lossy().to_string();
    let backup_arg = backup.to_string_lossy().to_string();
    let restored_arg = restored.to_string_lossy().to_string();

    let (code, _, stderr) = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'one');",
    ]);
    assert_eq!(code, 0, "{stderr}");
    let (code, _, stderr) = run(&[
        "backup",
        "create",
        "--db",
        &db_arg,
        "--dir",
        &backup_arg,
        "--format",
        "json",
    ]);
    assert_eq!(code, 0, "{stderr}");

    let (code, _, stderr) = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "INSERT INTO items VALUES (2, 'two');",
    ]);
    assert_eq!(code, 0, "{stderr}");
    let (code, stdout, stderr) = run(&[
        "backup",
        "incremental",
        "--db",
        &db_arg,
        "--dir",
        &backup_arg,
        "--marker",
        "after-two",
        "--format",
        "json",
    ]);
    assert_eq!(code, 0, "{stderr}");
    assert!(stdout.contains("after-two"), "{stdout}");

    let (code, stdout, _) = run(&["backup", "list", "--dir", &backup_arg, "--format", "json"]);
    assert_eq!(code, 0);
    let manifest: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(manifest["incrementals"].as_array().unwrap().len(), 1);
    assert_eq!(run(&["backup", "verify", "--dir", &backup_arg]).0, 0);

    let (code, stdout, stderr) = run(&[
        "backup",
        "restore",
        "--dir",
        &backup_arg,
        "--dest",
        &restored_arg,
        "--to",
        "marker:after-two",
        "--format",
        "json",
    ]);
    assert_eq!(code, 0, "{stderr}");
    assert!(stdout.contains("\"verified\":true"), "{stdout}");
    let (code, stdout, _) = run(&[
        "exec",
        "--db",
        &restored_arg,
        "--sql",
        "SELECT COUNT(*) FROM items",
        "--format",
        "json",
    ]);
    assert_eq!(code, 0);
    assert!(stdout.contains("\"2\""), "{stdout}");
}

#[test]
fn killed_backup_and_restore_leave_recoverable_state() {
    use std::process::Stdio;
    use std::thread;
    use std::time::Duration;

    let dir = temp_dir();
    let db = dir.join("source.ddb");
    let backup = dir.join("backup");
    let restored = dir.join("restored.ddb");
    let db_arg = db.to_string_lossy().to_string();
    let backup_arg = backup.to_string_lossy().to_string();
    let restored_arg = restored.to_string_lossy().to_string();
    {
        let source = decentdb::Db::open_or_create(&db, decentdb::DbConfig::default()).unwrap();
        source
            .execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")
            .unwrap();
        source.begin_transaction().unwrap();
        let insert = source.prepare("INSERT INTO items VALUES ($1, $2)").unwrap();
        for id in 0..20_000_i64 {
            insert
                .execute(&[
                    decentdb::Value::Int64(id),
                    decentdb::Value::Text(format!("name-{id}")),
                ])
                .unwrap();
        }
        source.commit_transaction().unwrap();
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args(["backup", "create", "--db", &db_arg, "--dir", &backup_arg])
        .env(
            "LLVM_PROFILE_FILE",
            dir.join("killed-backup-create-%p.profraw"),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    let _ = child.kill();
    let _ = child.wait();
    // Re-running must recover from a partial base copy or a complete manifest.
    assert_eq!(
        run(&[
            "backup",
            "create",
            "--db",
            &db_arg,
            "--dir",
            &backup_arg,
            "--replace",
        ])
        .0,
        0
    );
    assert_eq!(run(&["backup", "verify", "--dir", &backup_arg]).0, 0);

    let mut child = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args([
            "backup",
            "restore",
            "--dir",
            &backup_arg,
            "--dest",
            &restored_arg,
        ])
        .env(
            "LLVM_PROFILE_FILE",
            dir.join("killed-backup-restore-%p.profraw"),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(10));
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_file(&restored);
    let _ = std::fs::remove_file(format!("{restored_arg}.wal"));
    assert_eq!(
        run(&[
            "backup",
            "restore",
            "--dir",
            &backup_arg,
            "--dest",
            &restored_arg,
        ])
        .0,
        0
    );
    let (_, stdout, _) = run(&[
        "exec",
        "--db",
        &restored_arg,
        "--sql",
        "SELECT COUNT(*) FROM items",
        "--format",
        "json",
    ]);
    assert!(stdout.contains("\"20000\""), "{stdout}");
}

#[test]
fn maintenance_run_reports_progress_and_throttles() {
    let dir = temp_dir();
    let db = dir.join("maintenance.ddb");
    let db_arg = db.to_string_lossy().to_string();
    assert_eq!(
        run(&[
            "exec",
            "--db",
            &db_arg,
            "--sql",
            "CREATE TABLE t (id INT64 PRIMARY KEY); INSERT INTO t VALUES (1);",
        ])
        .0,
        0
    );
    let (code, stdout, stderr) = run(&[
        "maintenance",
        "run",
        "--db",
        &db_arg,
        "--steps",
        "analyze,integrity,checkpoint",
        "--delay-ms",
        "1",
        "--format",
        "json",
    ]);
    assert_eq!(code, 0, "{stderr}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(report["steps"].as_array().unwrap().len(), 3);
    assert!(
        report["steps"]
            .as_array()
            .unwrap()
            .iter()
            .all(|step| step["status"] == "ok")
    );
}

#[test]
fn schema_classify_reports_tiers_and_require_online() {
    let (code, stdout, _) = run(&[
        "schema",
        "classify",
        "--sql",
        "ALTER TABLE t ADD COLUMN c INT64",
        "--format",
        "json",
    ]);
    assert_eq!(code, 0);
    assert!(stdout.contains("\"metadata_only\""), "{stdout}");

    let (code, stdout, _) = run(&[
        "schema",
        "classify",
        "--sql",
        "CREATE INDEX idx ON t USING fulltext (body)",
        "--format",
        "json",
    ]);
    assert_eq!(code, 0);
    assert!(stdout.contains("\"online_readers\""), "{stdout}");

    let (code, _, _) = run(&[
        "schema",
        "classify",
        "--sql",
        "ALTER TABLE t DROP COLUMN c",
        "--require-online",
    ]);
    assert_ne!(code, 0);
}

#[test]
fn staged_schema_rewrite_resumes_after_kill() {
    use std::process::Stdio;
    use std::thread;
    use std::time::Duration;

    let dir = temp_dir();
    let db = dir.join("staged.ddb");
    let db_arg = db.to_string_lossy().to_string();
    {
        let source = decentdb::Db::open_or_create(&db, decentdb::DbConfig::default()).unwrap();
        source
            .execute("CREATE TABLE items (id INT64 PRIMARY KEY, keep TEXT, drop_me TEXT)")
            .unwrap();
        source.begin_transaction().unwrap();
        let insert = source
            .prepare("INSERT INTO items VALUES ($1, $2, $3)")
            .unwrap();
        for id in 0..2_000_i64 {
            insert
                .execute(&[
                    decentdb::Value::Int64(id),
                    decentdb::Value::Text(format!("keep-{id}")),
                    decentdb::Value::Text(format!("drop-{id}")),
                ])
                .unwrap();
        }
        source.commit_transaction().unwrap();
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args([
            "schema",
            "rewrite",
            "--db",
            &db_arg,
            "--table",
            "items",
            "--drop-column",
            "drop_me",
            "--chunk-rows",
            "10",
        ])
        .env(
            "LLVM_PROFILE_FILE",
            dir.join("killed-schema-rewrite-%p.profraw"),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(5));
    let _ = child.kill();
    let _ = child.wait();
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args([
            "schema",
            "rewrite",
            "--db",
            &db_arg,
            "--table",
            "items",
            "--drop-column",
            "drop_me",
            "--chunk-rows",
            "10",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "resume failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, stdout, _) = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "SELECT COUNT(*) FROM items; PRAGMA table_info(items)",
        "--format",
        "json",
    ]);
    assert!(stdout.contains("\"2000\""), "{stdout}");
    assert!(!stdout.contains("drop_me"), "{stdout}");
}

#[test]
fn sys_staged_rewrites_reports_progress() {
    let dir = temp_dir();
    let db = dir.join("staged-view.ddb");
    let db_arg = db.to_string_lossy().to_string();
    {
        let source = decentdb::Db::open_or_create(&db, decentdb::DbConfig::default()).unwrap();
        source
            .execute("CREATE TABLE items (id INT64 PRIMARY KEY, keep TEXT, drop_me TEXT)")
            .unwrap();
        source
            .execute("INSERT INTO items VALUES (1, 'a', 'b')")
            .unwrap();
    }
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args([
            "schema",
            "rewrite",
            "--db",
            &db_arg,
            "--table",
            "items",
            "--drop-column",
            "drop_me",
            "--chunk-rows",
            "10",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, stdout, _) = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "SELECT COUNT(*) FROM sys.staged_rewrites",
        "--format",
        "json",
    ]);
    assert!(stdout.contains("\"0\""), "{stdout}");
}
