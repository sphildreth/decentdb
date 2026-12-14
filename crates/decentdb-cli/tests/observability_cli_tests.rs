use std::process::Command;

use decentdb::{Db, DbConfig};
use tempfile::TempDir;

#[test]
fn otlp_export_contains_spans_and_metrics() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("obs.ddb");
    let path = path.to_string_lossy().into_owned();
    Db::open_or_create(&path, DbConfig::default()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args([
            "observability",
            "export",
            "--db",
            &path,
            "--enable-tracing",
            "--sql",
            "CREATE TABLE t(id INT64 PRIMARY KEY); INSERT INTO t VALUES (1); SELECT * FROM t",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let spans = &document["resourceSpans"][0]["scopeSpans"][0]["spans"];
    assert!(spans.as_array().is_some());
    let metrics = &document["resourceMetrics"][0]["scopeMetrics"][0]["metrics"];
    assert!(
        metrics
            .as_array()
            .unwrap()
            .iter()
            .any(|metric| metric["name"] == "decentdb.index.reads")
    );
}

#[test]
fn otlp_export_without_tracing_has_no_spans() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("obs-empty.ddb");
    let path = path.to_string_lossy().into_owned();
    assert!(
        Command::new(env!("CARGO_BIN_EXE_decentdb"))
            .args([
                "exec",
                "--db",
                &path,
                "--sql",
                "CREATE TABLE seed(id INT64 PRIMARY KEY)"
            ])
            .status()
            .unwrap()
            .success()
    );
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args(["observability", "export", "--db", &path])
        .output()
        .unwrap();
    assert!(output.status.success());
    let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        document["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn otlp_export_never_includes_sql_text_or_literals() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("obs-secret.ddb");
    let path = path.to_string_lossy().into_owned();
    Db::open_or_create(&path, DbConfig::default()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args([
            "observability",
            "export",
            "--db",
            &path,
            "--enable-tracing",
            "--sql",
            "SELECT 'secret-marker-42'",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(!text.contains("secret-marker-42"), "{text}");
}
