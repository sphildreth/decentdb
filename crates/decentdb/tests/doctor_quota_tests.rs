use decentdb::{Db, DbConfig, DoctorOptions, DoctorPathMode, Value, run_doctor};
use tempfile::TempDir;

#[test]
fn doctor_reports_quota_pressure() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("quota.ddb");
    let limit = 96 * 1024;
    let config = DbConfig {
        max_database_bytes: Some(limit),
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).unwrap();
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, payload TEXT)")
        .unwrap();
    for id in 0..2_000 {
        if db
            .execute_with_params(
                "INSERT INTO items VALUES ($1, $2)",
                &[Value::Int64(id), Value::Text("x".repeat(512))],
            )
            .is_err()
        {
            break;
        }
    }
    drop(db);
    let report = run_doctor(
        &path,
        DoctorOptions {
            max_database_bytes: Some(limit),
            path_mode: DoctorPathMode::Basename,
            ..DoctorOptions::default()
        },
    )
    .unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|finding| finding.id == "quota.approaching_limit"),
        "expected quota finding, got {:?}",
        report.findings
    );
}
