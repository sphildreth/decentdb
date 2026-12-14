use decentdb::{Db, DbConfig, DbEncryptionConfig};
use tempfile::TempDir;

fn config() -> DbConfig {
    DbConfig {
        encryption: Some(
            DbEncryptionConfig::from_key_bytes(b"tamper-test-key-material-32-bytes!").unwrap(),
        ),
        ..DbConfig::default()
    }
}

fn seed(path: &std::path::Path, payload_bytes: usize) -> DbConfig {
    let config = config();
    let db = Db::create(path, config.clone()).unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, payload TEXT)")
        .unwrap();
    for id in 0..20 {
        db.execute_with_params(
            "INSERT INTO t VALUES ($1, $2)",
            &[
                decentdb::Value::Int64(id),
                decentdb::Value::Text("x".repeat(payload_bytes)),
            ],
        )
        .unwrap_or_else(|error| panic!("insert {id}: {error}"));
    }
    db.checkpoint().unwrap();
    drop(db);
    config
}

#[test]
fn bit_flip_truncation_and_block_swap_are_detected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("secure.ddb");
    let config = seed(&path, 10_000);
    let original = std::fs::read(&path).unwrap();

    // Bit flip in the first ciphertext block.
    let mut flipped = original.clone();
    flipped[128 + 20] ^= 1;
    std::fs::write(&path, &flipped).unwrap();
    assert!(
        Db::open(&path, config.clone())
            .and_then(|db| db.execute("SELECT * FROM t"))
            .is_err(),
        "bit flip must fail authentication"
    );

    // Truncation.
    std::fs::write(&path, &original[..original.len() - 1]).unwrap();
    assert!(
        Db::open(&path, config.clone())
            .and_then(|db| db.execute("SELECT * FROM t"))
            .is_err(),
        "truncation must be detected"
    );

    // Swap the first two ciphertext blocks.
    std::fs::write(&path, &original).unwrap();
    let block = 4 * 1024 + 16;
    let mut swapped = original.clone();
    let first = swapped[128..128 + block].to_vec();
    let second = swapped[128 + block..128 + block * 2].to_vec();
    swapped[128..128 + block].copy_from_slice(&second);
    swapped[128 + block..128 + block * 2].copy_from_slice(&first);
    std::fs::write(&path, &swapped).unwrap();
    assert!(
        Db::open(&path, config.clone())
            .and_then(|db| db.execute("SELECT * FROM t"))
            .is_err(),
        "block swap must fail authentication"
    );

    // Splice a block from another encrypted database that uses the same key.
    let other_path = dir.path().join("other.ddb");
    let other_config = seed(&other_path, 1_000);
    let other = std::fs::read(&other_path).unwrap();
    let mut spliced = original;
    let block_len = 4 * 1024 + 16;
    spliced[128..128 + block_len].copy_from_slice(&other[128..128 + block_len]);
    std::fs::write(&path, spliced).unwrap();
    assert!(
        Db::open(&path, config)
            .and_then(|db| db.execute("SELECT * FROM t"))
            .is_err(),
        "cross-file page splice must fail authentication"
    );
    drop(other_config);
}
