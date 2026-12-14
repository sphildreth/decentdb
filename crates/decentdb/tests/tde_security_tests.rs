use decentdb::{Db, DbConfig, DbEncryptionConfig, Value};

fn tde_config() -> DbConfig {
    DbConfig {
        encryption: Some(
            DbEncryptionConfig::from_key_bytes(b"test-only-32-byte-local-tde-key-material")
                .expect("valid key"),
        ),
        ..DbConfig::default()
    }
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[test]
fn encrypted_database_hides_header_and_payload_and_reopens() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("secure.ddb");
    let config = tde_config();

    {
        let db = Db::create(&path, config.clone()).expect("create encrypted db");
        db.execute("CREATE TABLE secrets (id INT PRIMARY KEY, tenant TEXT, secret TEXT)")
            .expect("create table");
        db.execute(
            "INSERT INTO secrets (id, tenant, secret) VALUES (1, 'tenant-a', 'ssn-111-22-3333')",
        )
        .expect("insert row");
        let result = db
            .execute("SELECT secret FROM secrets WHERE tenant = 'tenant-a'")
            .expect("select row");
        assert_eq!(
            result.rows()[0].values(),
            &[Value::Text("ssn-111-22-3333".to_string())]
        );
    }

    let db_bytes = std::fs::read(&path).expect("read encrypted db");
    assert!(db_bytes.starts_with(b"DDBTDE1\0") || db_bytes.starts_with(b"DDBTDE2\0"));
    assert!(!contains_bytes(&db_bytes, b"DECENTDB"));
    assert!(!contains_bytes(&db_bytes, b"ssn-111-22-3333"));

    let header = Db::read_header_info_with_config(&path, &config).expect("encrypted header");
    assert_eq!(header.magic_hex, "444543454e5444420000000000000000");

    let db = Db::open(&path, config).expect("reopen encrypted db");
    let result = db
        .execute("SELECT id, tenant, secret FROM secrets")
        .expect("read reopened row");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("tenant-a".to_string()),
            Value::Text("ssn-111-22-3333".to_string()),
        ]
    );
}

#[test]
fn encrypted_fresh_wal_overlap_reopens_empty_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("fresh-overlap.ddb");
    let config = tde_config();

    let db = Db::create(&path, config.clone()).expect("create encrypted database");
    let mut wal_path = path.as_os_str().to_os_string();
    wal_path.push(".wal");
    let wal_bytes = std::fs::read(std::path::Path::new(&wal_path)).expect("read fresh TDE WAL");
    assert!(
        wal_bytes.starts_with(b"DDBTDE1\0") || wal_bytes.starts_with(b"DDBTDE2\0"),
        "the WAL atomically created during bootstrap overlap must retain its TDE prefix"
    );
    drop(db);

    let reopened = Db::open(&path, config).expect("reopen empty encrypted database");
    reopened
        .execute("CREATE TABLE after_reopen (id INTEGER PRIMARY KEY, value TEXT)")
        .expect("write after encrypted fresh-WAL reopen");
    reopened
        .execute("INSERT INTO after_reopen VALUES (1, 'durable')")
        .expect("insert after reopen");
    let result = reopened
        .execute("SELECT value FROM after_reopen WHERE id = 1")
        .expect("query after reopen");
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("durable".to_string())]
    );
}

#[test]
fn encrypted_database_requires_the_correct_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("secure.ddb");
    let config = tde_config();

    Db::create(&path, config).expect("create encrypted db");

    let missing_key = Db::open(&path, DbConfig::default()).expect_err("missing key should fail");
    assert!(
        missing_key.to_string().contains("database is encrypted"),
        "{missing_key}"
    );

    let wrong_config = DbConfig {
        encryption: Some(DbEncryptionConfig::from_key_bytes(b"wrong-key").expect("valid key")),
        ..DbConfig::default()
    };
    let wrong_key = Db::open(&path, wrong_config).expect_err("wrong key should fail");
    assert!(
        wrong_key.to_string().contains("supplied encryption key"),
        "{wrong_key}"
    );
}

#[test]
fn encrypted_save_as_preserves_tde() {
    let dir = tempfile::tempdir().expect("tempdir");
    let source = dir.path().join("source.ddb");
    let dest = dir.path().join("backup.ddb");
    let config = tde_config();

    let db = Db::create(&source, config.clone()).expect("create encrypted db");
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)")
        .expect("create table");
    db.execute("INSERT INTO docs (id, body) VALUES (1, 'backup-secret')")
        .expect("insert row");
    db.save_as(&dest).expect("encrypted save_as");
    drop(db);

    let backup_bytes = std::fs::read(&dest).expect("read backup");
    assert!(backup_bytes.starts_with(b"DDBTDE1\0") || backup_bytes.starts_with(b"DDBTDE2\0"));
    assert!(!contains_bytes(&backup_bytes, b"backup-secret"));

    let reopened = Db::open(&dest, config).expect("open encrypted backup");
    let result = reopened
        .execute("SELECT body FROM docs WHERE id = 1")
        .expect("read backup");
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("backup-secret".to_string())]
    );
}

#[test]
fn encrypted_database_wrong_key_open_does_not_corrupt_file_for_future_recovery() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("secure.ddb");
    let config = tde_config();

    {
        let db = Db::create(&path, config.clone()).expect("create encrypted db");
        db.execute("CREATE TABLE secrets (id INT64 PRIMARY KEY, secret TEXT)")
            .expect("create table");
        db.execute("INSERT INTO secrets (id, secret) VALUES (1, 'top-secret')")
            .expect("insert encrypted secret");
    }

    let wrong_key_config = DbConfig {
        encryption: Some(
            DbEncryptionConfig::from_key_bytes(b"wrong-key-material-32-bytes-long")
                .expect("valid wrong key"),
        ),
        ..DbConfig::default()
    };
    let wrong_open = Db::open(&path, wrong_key_config).expect_err("wrong key should fail");
    assert!(
        wrong_open.to_string().contains("supplied encryption key"),
        "expected wrong-key rejection details, got {wrong_open}"
    );

    let db = Db::open(&path, config).expect("reopen with correct key");
    let recovered = db
        .execute("SELECT id, secret FROM secrets WHERE id = 1")
        .expect("recover after wrong-key attempt");
    assert_eq!(
        recovered.rows()[0].values(),
        &[Value::Int64(1), Value::Text("top-secret".to_string())]
    );
}

#[test]
fn legacy_v1_encrypted_database_remains_readable() {
    use chacha20::ChaCha20;
    use chacha20::cipher::{KeyIvInit, StreamCipher};
    use sha2::{Digest, Sha256};

    fn hash(parts: &[&[u8]]) -> [u8; 32] {
        let mut hasher = Sha256::new();
        for part in parts {
            hasher.update(part);
        }
        hasher.finalize().into()
    }

    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("plain.ddb");
    let legacy = dir.path().join("legacy.ddb");
    let config = tde_config();
    {
        let db = Db::create(&plain, DbConfig::default()).unwrap();
        db.execute("CREATE TABLE legacy_data (id INT64 PRIMARY KEY, value TEXT)")
            .unwrap();
        db.execute("INSERT INTO legacy_data VALUES (1, 'old-format')")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let plaintext = std::fs::read(&plain).unwrap();
    let key = b"test-only-32-byte-local-tde-key-material";
    let salt = [7u8; 32];
    let master = hash(&[b"decentdb tde master key v1", key]);
    let verifier = hash(&[b"decentdb tde verifier v1", &master, &salt]);
    let kind = [1u8];
    let stream_key = hash(&[b"decentdb tde file key v1", &master, &salt, &kind]);
    let nonce_hash = hash(&[b"decentdb tde nonce v1", &master, &salt, &kind]);
    let mut prefix = [0u8; 128];
    prefix[..8].copy_from_slice(b"DDBTDE1\0");
    prefix[8..12].copy_from_slice(&1u32.to_le_bytes());
    prefix[12] = 1;
    prefix[13] = 1;
    prefix[16..48].copy_from_slice(&salt);
    prefix[48..80].copy_from_slice(&verifier);
    let mut encrypted = plaintext;
    let mut cipher = ChaCha20::new(
        (&stream_key).into(),
        (&nonce_hash[..12]).try_into().unwrap(),
    );
    cipher.apply_keystream(&mut encrypted);
    let mut file = prefix.to_vec();
    file.extend_from_slice(&encrypted);
    std::fs::write(&legacy, file).unwrap();

    let db = Db::open(&legacy, config.clone()).expect("open v1 encrypted database");
    let value = db
        .execute("SELECT value FROM legacy_data WHERE id = 1")
        .unwrap();
    assert_eq!(
        value.rows()[0].values()[0],
        Value::Text("old-format".into())
    );
    let upgraded = dir.path().join("upgraded.ddb");
    db.save_as(&upgraded).expect("migrate v1 to v2 via save_as");
    drop(db);
    let upgraded_bytes = std::fs::read(&upgraded).unwrap();
    assert!(upgraded_bytes.starts_with(b"DDBTDE2\0"));
    let upgraded = Db::open(&upgraded, config).unwrap();
    assert_eq!(
        upgraded
            .execute("SELECT value FROM legacy_data")
            .unwrap()
            .rows()[0]
            .values()[0],
        Value::Text("old-format".into())
    );
}

#[test]
fn passphrase_argon2id_tde_round_trips_and_wrong_passphrase_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("passphrase.ddb");
    let config = DbConfig {
        encryption: Some(
            DbEncryptionConfig::from_passphrase(b"correct horse battery staple").unwrap(),
        ),
        ..DbConfig::default()
    };
    {
        let db = Db::create(&path, config.clone()).unwrap();
        db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, value TEXT)")
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 'secret')").unwrap();
        db.checkpoint().unwrap();
    }
    let reopened = Db::open(&path, config).unwrap();
    assert_eq!(
        reopened.execute("SELECT value FROM t").unwrap().rows()[0].values()[0],
        Value::Text("secret".into())
    );
    drop(reopened);
    let wrong = DbConfig {
        encryption: Some(DbEncryptionConfig::from_passphrase(b"wrong passphrase").unwrap()),
        ..DbConfig::default()
    };
    assert!(Db::open(&path, wrong).is_err());
}
