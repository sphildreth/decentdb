use decentdb::{Db, DbConfig};

#[test]
fn checkpoint_outcome_reports_reader_skips_and_normal_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).unwrap();
    db.execute("CREATE TABLE t(id INT64 PRIMARY KEY, v TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a')").unwrap();

    let first = db.checkpoint_wal_with_outcome().unwrap();
    assert!(!first.skipped, "{first:?}");

    let snapshot = db.hold_snapshot().unwrap();
    db.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    let held = db.checkpoint_wal_with_outcome().unwrap();
    assert!(held.skipped, "{held:?}");
    assert_eq!(held.reason, Some("active_reader"), "{held:?}");

    db.release_snapshot(snapshot).unwrap();
    let drained = db.checkpoint_wal_with_outcome().unwrap();
    assert!(!drained.skipped, "{drained:?}");
}
