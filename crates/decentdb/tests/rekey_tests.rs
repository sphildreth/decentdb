use decentdb::{Db, DbConfig, DbEncryptionConfig};

#[test]
fn save_as_with_config_rotates_encryption_key() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.ddb");
    let dest_path = dir.path().join("dest.ddb");
    let key1 = [1u8; 32];
    let key2 = [2u8; 32];
    let config1 = DbConfig {
        encryption: Some(DbEncryptionConfig::from_key_bytes(key1).unwrap()),
        ..DbConfig::default()
    };
    let source = Db::open_or_create(&source_path, config1).unwrap();
    source
        .execute("CREATE TABLE t (id INT64 PRIMARY KEY, a TEXT)")
        .unwrap();
    source.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
    let config2 = DbConfig {
        encryption: Some(DbEncryptionConfig::from_key_bytes(key2).unwrap()),
        ..DbConfig::default()
    };
    source.save_as_with_config(&dest_path, &config2).unwrap();
    drop(source);
    let dest = Db::open(&dest_path, config2).unwrap();
    let rows = dest.execute("SELECT a FROM t").unwrap();
    assert_eq!(
        rows.rows()[0].values()[0],
        decentdb::Value::Text("x".into())
    );
}
