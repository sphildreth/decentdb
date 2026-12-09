use std::fs;

use decentdb::{
    BackupCreateOptions, BackupRestoreTarget, Db, DbConfig, DbEncryptionConfig, Value,
    backup_retention, read_manifest,
};
use tempfile::TempDir;

fn source(dir: &TempDir) -> (Db, std::path::PathBuf) {
    let path = dir.path().join("source.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).unwrap();
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'one')").unwrap();
    (db, path)
}

#[test]
fn base_incremental_restore_marker_and_lsn() {
    let dir = TempDir::new().unwrap();
    let (db, _path) = source(&dir);
    let backup = dir.path().join("backup");
    db.backup_create(&backup, &BackupCreateOptions::default())
        .unwrap();
    db.execute("INSERT INTO items VALUES (2, 'two')").unwrap();
    let sw = std::path::PathBuf::from(format!("{}.wal", _path.display()));
    eprintln!(
        "source wal after insert2 size={}",
        std::fs::metadata(&sw).map(|m| m.len()).unwrap_or(0)
    );
    let first = db
        .backup_incremental(
            &backup,
            &BackupCreateOptions {
                marker: Some("after-two".into()),
                ..BackupCreateOptions::default()
            },
        )
        .unwrap();
    let first_increment = first.incrementals.last().unwrap().clone();
    eprintln!(
        "increment file bytes={} lsn={}",
        first_increment.file.bytes, first_increment.wal_lsn
    );
    db.execute("INSERT INTO items VALUES (3, 'three')").unwrap();
    db.backup_incremental(&backup, &BackupCreateOptions::default())
        .unwrap();
    db.backup_verify(&backup).unwrap();

    let restored = dir.path().join("restored-latest.ddb");
    let report = db
        .backup_restore(
            &backup,
            &restored,
            &BackupRestoreTarget::Latest,
            DbConfig::default(),
        )
        .unwrap();
    assert!(report.verified);
    eprintln!(
        "restored files: base={} wal={} entries={:?}",
        restored.exists(),
        std::path::PathBuf::from(format!("{}.wal", restored.display())).exists(),
        read_manifest(&backup)
            .unwrap()
            .incrementals
            .iter()
            .map(|i| i.wal_lsn)
            .collect::<Vec<_>>()
    );
    let rw = std::path::PathBuf::from(format!("{}.wal", restored.display()));
    eprintln!(
        "wal exists={} size={}",
        rw.exists(),
        std::fs::metadata(&rw).map(|m| m.len()).unwrap_or(0)
    );
    let restored_db = Db::open(&restored, DbConfig::default()).unwrap();
    eprintln!(
        "rows={:?}",
        restored_db
            .execute("SELECT * FROM items")
            .unwrap()
            .rows()
            .iter()
            .map(|r| r.values().to_vec())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        restored_db
            .execute("SELECT COUNT(*) FROM items")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(3)
    );
    drop(restored_db);

    let at_marker = dir.path().join("restored-marker.ddb");
    db.backup_restore(
        &backup,
        &at_marker,
        &BackupRestoreTarget::Marker("after-two".into()),
        DbConfig::default(),
    )
    .unwrap();
    let marker_db = Db::open(&at_marker, DbConfig::default()).unwrap();
    assert_eq!(
        marker_db
            .execute("SELECT COUNT(*) FROM items")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(2)
    );
    drop(marker_db);

    let at_lsn = dir.path().join("restored-lsn.ddb");
    db.backup_restore(
        &backup,
        &at_lsn,
        &BackupRestoreTarget::Lsn(first_increment.wal_lsn),
        DbConfig::default(),
    )
    .unwrap();
    let lsn_db = Db::open(&at_lsn, DbConfig::default()).unwrap();
    assert_eq!(
        lsn_db.execute("SELECT COUNT(*) FROM items").unwrap().rows()[0].values()[0],
        Value::Int64(2)
    );
}

#[test]
fn manifest_verification_detects_tampering_and_retention_keeps_base() {
    let dir = TempDir::new().unwrap();
    let (db, _path) = source(&dir);
    let backup = dir.path().join("backup");
    db.backup_create(&backup, &BackupCreateOptions::default())
        .unwrap();
    db.execute("INSERT INTO items VALUES (2, 'two')").unwrap();
    db.backup_incremental(&backup, &BackupCreateOptions::default())
        .unwrap();
    let manifest = read_manifest(&backup).unwrap();
    let base_path = backup.join(&manifest.base.name);
    let mut bytes = fs::read(&base_path).unwrap();
    bytes[0] ^= 1;
    fs::write(&base_path, bytes).unwrap();
    assert!(db.backup_verify(&backup).is_err());

    // Restore the original base bytes and verify retention leaves the base.
    db.backup_create(
        &backup,
        &BackupCreateOptions {
            replace: true,
            marker: None,
        },
    )
    .unwrap();
    db.execute("INSERT INTO items VALUES (3, 'three')").unwrap();
    db.backup_incremental(&backup, &BackupCreateOptions::default())
        .unwrap();
    let manifest = backup_retention(&backup, 1).unwrap();
    assert_eq!(manifest.incrementals.len(), 1);
    assert!(backup.join(&manifest.base.name).exists());
}

#[test]
fn encrypted_backup_restores_with_the_same_key() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("encrypted.ddb");
    let config = DbConfig {
        encryption: Some(
            DbEncryptionConfig::from_key_bytes(b"correct horse battery staple").unwrap(),
        ),
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).unwrap();
    db.execute("CREATE TABLE secrets (id INT64 PRIMARY KEY, value TEXT)")
        .unwrap();
    db.execute("INSERT INTO secrets VALUES (1, 'classified')")
        .unwrap();
    let backup = dir.path().join("encrypted-backup");
    let manifest = db
        .backup_create(&backup, &BackupCreateOptions::default())
        .unwrap();
    assert!(manifest.encrypted);

    let restored = dir.path().join("encrypted-restored.ddb");
    db.backup_restore(
        &backup,
        &restored,
        &BackupRestoreTarget::Latest,
        config.clone(),
    )
    .unwrap();
    let restored_db = Db::open(&restored, config).unwrap();
    assert_eq!(
        restored_db
            .execute("SELECT value FROM secrets")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Text("classified".into())
    );
}

#[test]
fn base_backup_succeeds_with_an_open_reader_snapshot() {
    let dir = TempDir::new().unwrap();
    let (db, path) = source(&dir);
    let reader = Db::open(&path, DbConfig::default()).unwrap();
    reader.begin_transaction().unwrap();
    let _ = reader.execute("SELECT COUNT(*) FROM items").unwrap();
    db.execute("INSERT INTO items VALUES (2, 'two')").unwrap();
    let backup = dir.path().join("online-backup");
    db.backup_create(&backup, &BackupCreateOptions::default())
        .unwrap();
    let manifest = db.backup_verify(&backup).unwrap();
    assert_eq!(manifest.base.name, "base.ddb");
    reader.rollback_transaction().unwrap();
}

#[test]
fn restore_rejects_existing_destination_and_cleans_stale_staging() {
    let dir = TempDir::new().unwrap();
    let (db, _path) = source(&dir);
    let backup = dir.path().join("backup");
    db.backup_create(&backup, &BackupCreateOptions::default())
        .unwrap();
    let dest = dir.path().join("restored.ddb");
    fs::write(&dest, b"existing").unwrap();
    assert!(
        db.backup_restore(
            &backup,
            &dest,
            &BackupRestoreTarget::Latest,
            DbConfig::default()
        )
        .is_err()
    );
    fs::remove_file(&dest).unwrap();
    let stale = dest.with_extension("ddb.restore-tmp");
    fs::write(&stale, b"stale").unwrap();
    db.backup_restore(
        &backup,
        &dest,
        &BackupRestoreTarget::Latest,
        DbConfig::default(),
    )
    .unwrap();
    assert!(!stale.exists());
    let restored = Db::open(&dest, DbConfig::default()).unwrap();
    assert_eq!(
        restored
            .execute("SELECT COUNT(*) FROM items")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Int64(1)
    );
}

#[test]
fn combined_retention_covers_snapshots_and_branches() {
    let dir = TempDir::new().unwrap();
    let (db, _path) = source(&dir);
    for name in ["s1", "s2", "s3"] {
        db.snapshot_create(name).unwrap();
    }
    for name in ["b1", "b2"] {
        db.branch_create(name, Some("main")).unwrap();
    }
    let backup = dir.path().join("backup");
    db.backup_create(&backup, &BackupCreateOptions::default())
        .unwrap();
    let manifest = db
        .backup_retention_with_policy(
            &backup,
            &decentdb::BackupRetentionOptions {
                keep_incrementals: 1,
                keep_snapshots: Some(2),
                keep_branches: Some(1),
                prune_sync_through: None,
            },
        )
        .unwrap();
    assert!(backup.join(&manifest.base.name).exists());
    assert_eq!(db.snapshot_list().unwrap().len(), 2);
    let branches = db
        .branch_list()
        .unwrap()
        .into_iter()
        .filter(|branch| branch.name != "main")
        .count();
    assert_eq!(branches, 1);
}
