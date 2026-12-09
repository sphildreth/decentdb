use decentdb::{Db, DbConfig};

#[test]
fn read_only_handle_allows_reads_and_rejects_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ro.ddb");
    {
        let writer = Db::open_or_create(&path, DbConfig::default()).unwrap();
        writer
            .execute("CREATE TABLE t(id INT64 PRIMARY KEY, v TEXT)")
            .unwrap();
        writer.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    }
    let read_only = Db::open(
        &path,
        DbConfig {
            read_only: true,
            ..DbConfig::default()
        },
    )
    .unwrap();
    assert_eq!(
        read_only.execute("SELECT v FROM t").unwrap().rows().len(),
        1
    );
    let error = read_only
        .execute("INSERT INTO t VALUES (2, 'b')")
        .unwrap_err();
    assert!(error.to_string().contains("read-only"), "{error}");
    let error = read_only.checkpoint_wal().unwrap_err();
    assert!(error.to_string().contains("read-only"), "{error}");
    drop(read_only);
    let writer = Db::open(&path, DbConfig::default()).unwrap();
    writer.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    assert_eq!(writer.execute("SELECT v FROM t").unwrap().rows().len(), 2);
}
