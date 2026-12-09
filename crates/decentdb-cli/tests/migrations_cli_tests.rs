use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir() -> PathBuf {
    let id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("decentdb-migrations-cli-{id}"));
    fs::create_dir_all(&path).unwrap();
    path
}

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_decentdb")
}

fn run(args: &[&str]) -> String {
    let output = Command::new(bin()).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "command failed: {:?}\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn run_status(args: &[&str]) -> (i32, String, String) {
    let output = Command::new(bin()).args(args).output().unwrap();
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[test]
fn create_apply_status_verify_and_revert_cli_round_trip() {
    let dir = temp_dir();
    let migrations = dir.join("migrations");
    let db = dir.join("app.ddb");
    let migrations_arg = migrations.to_string_lossy().to_string();
    let db_arg = db.to_string_lossy().to_string();

    let created = run(&[
        "migrate",
        "create",
        "--dir",
        &migrations_arg,
        "--name",
        "create_users",
        "--sql",
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL); INSERT INTO users VALUES (1, 'Ada');",
    ]);
    assert!(created.contains("0001_create_users.sql"), "{created}");
    let file = migrations.join("0001_create_users.sql");
    let text = fs::read_to_string(&file).unwrap();
    assert!(text.contains("-- decentdb:migration"));
    assert!(text.contains("-- version: 0001"));
    assert!(text.contains("-- checksum:"));

    let plan = run(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--plan",
    ]);
    assert!(plan.contains("CREATE TABLE users"), "{plan}");
    let no_schema = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "SELECT name FROM sqlite_schema WHERE name IN ('users', '__decentdb_migrations')",
        "--format",
        "json",
    ]);
    assert!(no_schema.contains("\"rows\":[]"), "{no_schema}");

    let applied = run(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
    ]);
    assert!(applied.contains("applied 1 migration(s)"), "{applied}");
    let status = run(&[
        "migrate",
        "status",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
    ]);
    assert!(status.contains("applied"), "{status}");
    let verify = run(&[
        "migrate",
        "verify",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
    ]);
    assert!(verify.contains("OK history_checksums"), "{verify}");

    // Add a reversible migration and review the rollback before forcing it.
    run(&[
        "migrate",
        "create",
        "--dir",
        &migrations_arg,
        "--name",
        "add_email",
        "--sql",
        "ALTER TABLE users ADD COLUMN email TEXT;",
    ]);
    fs::write(
        migrations.join("0002_add_email.down.sql"),
        "ALTER TABLE users DROP COLUMN email;",
    )
    .unwrap();
    run(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
    ]);
    let revert_plan = run(&[
        "migrate",
        "revert",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--version",
        "2",
        "--plan",
    ]);
    assert!(revert_plan.contains("DROP COLUMN email"), "{revert_plan}");
    let (code, _, stderr) = run_status(&[
        "migrate",
        "revert",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--version",
        "2",
    ]);
    assert_ne!(code, 0);
    assert!(stderr.contains("--force"), "{stderr}");
    let reverted = run(&[
        "migrate",
        "revert",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--version",
        "2",
        "--force",
    ]);
    assert!(reverted.contains("reverted 2 add_email"), "{reverted}");
}

#[test]
fn branch_rehearsal_and_promote_cli() {
    let dir = temp_dir();
    let migrations = dir.join("migrations");
    let db = dir.join("app.ddb");
    let migrations_arg = migrations.to_string_lossy().to_string();
    let db_arg = db.to_string_lossy().to_string();

    run(&[
        "migrate",
        "create",
        "--dir",
        &migrations_arg,
        "--name",
        "create_users",
        "--sql",
        "CREATE TABLE users (id INT64 PRIMARY KEY);",
    ]);
    run(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
    ]);
    run(&[
        "migrate",
        "create",
        "--dir",
        &migrations_arg,
        "--name",
        "add_status",
        "--sql",
        "ALTER TABLE users ADD COLUMN status TEXT;",
    ]);
    let rehearsal = run(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--branch",
        "rehearsal",
    ]);
    assert!(rehearsal.contains("rehearsal only"), "{rehearsal}");
    let main_schema = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "PRAGMA table_info(users)",
        "--format",
        "json",
    ]);
    assert!(!main_schema.contains("status"), "{main_schema}");

    let promoted = run(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--branch",
        "rehearsal",
        "--promote",
    ]);
    assert!(promoted.contains("promoted 1 migration(s)"), "{promoted}");
    let main_schema = run(&[
        "exec",
        "--db",
        &db_arg,
        "--sql",
        "PRAGMA table_info(users)",
        "--format",
        "json",
    ]);
    assert!(main_schema.contains("status"), "{main_schema}");
}

#[test]
fn online_migration_rejects_exclusive_schema_change_before_apply() {
    let dir = temp_dir();
    let migrations = dir.join("migrations");
    let db = dir.join("app.ddb");
    let migrations_arg = migrations.to_string_lossy().to_string();
    let db_arg = db.to_string_lossy().to_string();
    run(&[
        "migrate",
        "create",
        "--dir",
        &migrations_arg,
        "--name",
        "bad",
        "--sql",
        "ALTER TABLE t DROP COLUMN c",
    ]);
    let (code, _, stderr) = run_status(&[
        "migrate",
        "apply",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
        "--online",
    ]);
    assert_ne!(code, 0);
    assert!(stderr.contains("exclusive schema change"), "{stderr}");
    let status = run(&[
        "migrate",
        "status",
        "--db",
        &db_arg,
        "--dir",
        &migrations_arg,
    ]);
    assert!(status.contains("pending"), "{status}");
}
