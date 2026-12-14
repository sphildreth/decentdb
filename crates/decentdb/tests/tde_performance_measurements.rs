use std::time::Instant;

use decentdb::{Db, DbConfig, DbEncryptionConfig, Value};
use tempfile::TempDir;

fn run(config: DbConfig, dir: &std::path::Path, label: &str) -> (f64, f64, u64) {
    let path = dir.join(format!("{label}.ddb"));
    let db = Db::create(&path, config).unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, payload TEXT)")
        .unwrap();
    let insert = db.prepare("INSERT INTO t VALUES ($1, $2)").unwrap();
    db.begin_transaction().unwrap();
    let start = Instant::now();
    for id in 0..5_000_i64 {
        insert
            .execute(&[
                Value::Int64(id),
                Value::Text(format!("payload-{id}-{}", "x".repeat(128))),
            ])
            .unwrap();
    }
    db.commit_transaction().unwrap();
    let write_rps = 5_000.0 / start.elapsed().as_secs_f64();
    let start = Instant::now();
    let rows = db.execute("SELECT id, payload FROM t ORDER BY id").unwrap();
    let read_rps = rows.rows().len() as f64 / start.elapsed().as_secs_f64();
    let size = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    (write_rps, read_rps, size)
}

#[test]
fn measure_encrypted_vs_plain_release_throughput() {
    let dir = TempDir::new().unwrap();
    let (plain_write, plain_read, plain_size) = run(DbConfig::default(), dir.path(), "plain");
    let config = DbConfig {
        encryption: Some(
            DbEncryptionConfig::from_key_bytes(b"performance-measurement-key-material!").unwrap(),
        ),
        ..DbConfig::default()
    };
    let (enc_write, enc_read, enc_size) = run(config, dir.path(), "encrypted");
    println!(
        "tde_perf plain_write={plain_write:.0} enc_write={enc_write:.0} write_ratio={:.3} plain_read={plain_read:.0} enc_read={enc_read:.0} read_ratio={:.3} plain_size={plain_size} enc_size={enc_size}",
        enc_write / plain_write,
        enc_read / plain_read,
    );
    assert!(enc_write > 0.0 && enc_read > 0.0);
}
