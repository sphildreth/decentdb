use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

#[test]
fn database_byte_quota_rejects_growth_and_reopens_consistently() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("quota.ddb");
    let config = DbConfig {
        max_database_bytes: Some(96 * 1024),
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config.clone()).unwrap();
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, payload TEXT)")
        .unwrap();
    let mut rejected = false;
    for id in 0..2_000 {
        let result = db.execute_with_params(
            "INSERT INTO items VALUES ($1, $2)",
            &[Value::Int64(id), Value::Text("x".repeat(512))],
        );
        if let Err(error) = result {
            let message = error.to_string();
            assert!(message.contains("quota exceeded"), "{message}");
            rejected = true;
            break;
        }
    }
    assert!(
        rejected,
        "the quota should reject a growing insert workload"
    );
    let usage = db.quota_usage().unwrap();
    assert_eq!(usage.max_database_bytes, Some(96 * 1024));
    assert!(usage.database_bytes <= 96 * 1024);
    let view = db.execute("SELECT * FROM sys.quota").unwrap();
    assert_eq!(view.rows()[0].values()[0], Value::Int64(96 * 1024));
    assert!(matches!(view.rows()[0].values()[1], Value::Int64(bytes) if bytes > 0));
    drop(db);

    let reopened = Db::open(&path, config).unwrap();
    let integrity = reopened.execute("PRAGMA integrity_check").unwrap();
    assert!(integrity.rows().iter().any(|row| {
        row.values()
            .iter()
            .any(|value| matches!(value, Value::Text(text) if text == "ok"))
    }));
}
