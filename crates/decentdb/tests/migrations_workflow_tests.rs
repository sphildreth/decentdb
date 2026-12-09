//! End-to-end application migration workflow tests.

use std::fs;

use decentdb::{
    Db, DbConfig, MigrationOptions, Value, create_migration_file, load_migration_directory,
};
use tempfile::TempDir;

fn create_file(dir: &std::path::Path, name: &str, sql: &str) -> std::path::PathBuf {
    create_migration_file(dir, name, sql, None).unwrap()
}

#[test]
fn create_apply_status_verify_and_restart() {
    let dir = TempDir::new().unwrap();
    let migrations = dir.path().join("migrations");
    create_file(
        &migrations,
        "create_users",
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL);\n\
         INSERT INTO users VALUES (1, 'Ada');",
    );
    create_file(
        &migrations,
        "add_email",
        "ALTER TABLE users ADD COLUMN email TEXT;",
    );
    fs::write(
        migrations.join("0002_add_email.down.sql"),
        "ALTER TABLE users DROP COLUMN email;",
    )
    .unwrap();

    let db_path = dir.path().join("app.ddb");
    {
        let db = Db::open_or_create(&db_path, DbConfig::default()).unwrap();
        let report = db
            .apply_migrations(&migrations, &MigrationOptions::default())
            .unwrap();
        assert_eq!(report.applied.len(), 2);
        assert_eq!(
            db.execute("SELECT name FROM users WHERE id = 1")
                .unwrap()
                .rows()[0]
                .values()[0],
            Value::Text("Ada".into())
        );
        let history = db
            .execute("SELECT version, status FROM sys.migrations ORDER BY version")
            .unwrap();
        assert_eq!(history.rows().len(), 2);
        assert_eq!(history.rows()[0].values()[1], Value::Text("applied".into()));
        assert!(db.verify_migrations(&migrations).unwrap().ok());
        assert_eq!(db.migration_status(&migrations).unwrap().len(), 2);
    }

    // History and schema survive restart.
    let db = Db::open_or_create(&db_path, DbConfig::default()).unwrap();
    assert_eq!(db.migration_history().unwrap().len(), 2);
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM users").unwrap().rows()[0].values()[0],
        Value::Int64(1)
    );
    assert!(db.verify_migrations(&migrations).unwrap().ok());
}

#[test]
fn dry_run_and_plan_do_not_create_history_or_schema() {
    let dir = TempDir::new().unwrap();
    let migrations = dir.path().join("migrations");
    create_file(
        &migrations,
        "create_users",
        "CREATE TABLE users (id INT64 PRIMARY KEY);",
    );
    let db = Db::open_or_create(dir.path().join("dry.ddb"), DbConfig::default()).unwrap();
    let options = MigrationOptions {
        dry_run: true,
        ..MigrationOptions::default()
    };
    let report = db.apply_migrations(&migrations, &options).unwrap();
    assert!(report.dry_run);
    assert!(!report.statements.is_empty());
    let table = db
        .execute("SELECT name FROM sqlite_schema WHERE name = '__decentdb_migrations'")
        .unwrap();
    assert!(table.rows().is_empty());
    let users = db
        .execute("SELECT name FROM sqlite_schema WHERE name = 'users'")
        .unwrap();
    assert!(users.rows().is_empty());
}

#[test]
fn checksum_drift_and_duplicate_versions_are_rejected() {
    let dir = TempDir::new().unwrap();
    let migrations = dir.path().join("migrations");
    create_file(&migrations, "one", "CREATE TABLE t (id INT64);");
    let db = Db::open_or_create(dir.path().join("drift.ddb"), DbConfig::default()).unwrap();
    db.apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap();

    // Replace the body while keeping the history record: checksum drift.
    let path = load_migration_directory(&migrations).unwrap()[0]
        .path
        .clone();
    fs::write(
        &path,
        "-- decentdb:migration\n-- version: 0001\n-- name: one\n\nCREATE TABLE t (id TEXT);",
    )
    .unwrap();
    let error = db
        .apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap_err();
    assert!(
        error.to_string().contains("checksum drift"),
        "unexpected error: {error}"
    );

    // Duplicate versions are rejected while loading.
    fs::write(
        migrations.join("0001_duplicate.sql"),
        "CREATE TABLE duplicate (id INT64);",
    )
    .unwrap();
    let error = load_migration_directory(&migrations).unwrap_err();
    assert!(
        error.to_string().contains("duplicate migration version"),
        "unexpected error: {error}"
    );
}

#[test]
fn revert_requires_force_and_marks_history_reverted() {
    let dir = TempDir::new().unwrap();
    let migrations = dir.path().join("migrations");
    create_file(
        &migrations,
        "create_users",
        "CREATE TABLE users (id INT64 PRIMARY KEY, email TEXT);",
    );
    fs::write(
        migrations.join("0001_create_users.down.sql"),
        "DROP TABLE users;",
    )
    .unwrap();
    let db = Db::open_or_create(dir.path().join("revert.ddb"), DbConfig::default()).unwrap();
    db.apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap();

    let plan = db
        .revert_migration(
            &migrations,
            1,
            &MigrationOptions {
                plan: true,
                ..MigrationOptions::default()
            },
        )
        .unwrap();
    assert!(plan.dry_run);
    assert!(!plan.statements.is_empty());

    let error = db
        .revert_migration(&migrations, 1, &MigrationOptions::default())
        .unwrap_err();
    assert!(error.to_string().contains("--force"), "unexpected: {error}");

    let report = db
        .revert_migration(
            &migrations,
            1,
            &MigrationOptions {
                force: true,
                ..MigrationOptions::default()
            },
        )
        .unwrap();
    assert!(!report.dry_run);
    let status = db.migration_status(&migrations).unwrap();
    assert_eq!(status[0].status, "reverted");
    assert!(
        db.execute("SELECT name FROM sqlite_schema WHERE name = 'users'")
            .unwrap()
            .rows()
            .is_empty()
    );

    // Re-apply works after revert.
    let report = db
        .apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap();
    assert_eq!(report.applied.len(), 1);
}

#[test]
fn branch_rehearsal_is_isolated_and_promote_updates_main() {
    let dir = TempDir::new().unwrap();
    let migrations = dir.path().join("migrations");
    create_file(
        &migrations,
        "create_users",
        "CREATE TABLE users (id INT64 PRIMARY KEY);",
    );
    let db_path = dir.path().join("branch.ddb");
    let db = Db::open_or_create(&db_path, DbConfig::default()).unwrap();
    db.apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap();
    create_file(
        &migrations,
        "add_status",
        "ALTER TABLE users ADD COLUMN status TEXT;",
    );

    let report = db
        .apply_migrations(
            &migrations,
            &MigrationOptions {
                branch: Some("rehearsal".into()),
                ..MigrationOptions::default()
            },
        )
        .unwrap();
    assert_eq!(report.applied.len(), 1);
    let main_columns = db.execute("PRAGMA table_info(users)").unwrap().rows().len();
    let branch_columns = db
        .execute_batch_on_branch("PRAGMA table_info(users)", "rehearsal")
        .unwrap()[0]
        .rows()
        .len();
    assert_eq!(main_columns, 1);
    assert_eq!(branch_columns, 2);

    let promoted = db
        .apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap();
    assert_eq!(promoted.applied.len(), 1);
    assert_eq!(
        db.execute("PRAGMA table_info(users)").unwrap().rows().len(),
        2
    );
}

#[test]
fn flyway_style_and_liquibase_style_sql_files_apply() {
    let dir = TempDir::new().unwrap();
    let migrations = dir.path().join("migrations");
    fs::create_dir_all(&migrations).unwrap();
    // Flyway-style versioned files: V1__create_users.sql.
    fs::write(
        migrations.join("V1__create_users.sql"),
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT);",
    )
    .unwrap();
    fs::write(
        migrations.join("V2__add_email.sql"),
        "ALTER TABLE users ADD COLUMN email TEXT;",
    )
    .unwrap();
    // Liquibase updateSQL output is plain ordered SQL; this file is the
    // exported V3 step.
    fs::write(
        migrations.join("V3__seed.sql"),
        "INSERT INTO users (id, name, email) VALUES (1, 'Ada', 'ada@example.com');",
    )
    .unwrap();

    let files = load_migration_directory(&migrations).unwrap();
    assert_eq!(
        files.iter().map(|file| file.version).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let db = Db::open_or_create(dir.path().join("flyway.ddb"), DbConfig::default()).unwrap();
    let report = db
        .apply_migrations(&migrations, &MigrationOptions::default())
        .unwrap();
    assert_eq!(report.applied.len(), 3);
    assert_eq!(
        db.execute("SELECT email FROM users WHERE id = 1")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Text("ada@example.com".into())
    );
}
