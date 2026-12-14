use std::path::PathBuf;
use std::process::Command;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/sqlite_compat")
        .join(name)
}

fn run(args: &[&str]) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args(args)
        .output()
        .expect("run compat");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8(output.stdout).expect("stdout"),
        String::from_utf8(output.stderr).expect("stderr"),
    )
}

#[test]
fn compat_assess_reports_kinds_severities_and_is_deterministic() {
    let schema = fixture("schema.sql");
    let corpus = fixture("corpus.sql");
    let schema_arg = schema.to_string_lossy().to_string();
    let corpus_arg = corpus.to_string_lossy().to_string();
    let args = [
        "compat",
        "assess",
        &schema_arg,
        "--sql",
        &corpus_arg,
        "--format",
        "json",
        "--max-errors",
        "100",
    ];
    let (code, first, stderr) = run(&args);
    assert_eq!(code, 0, "stderr: {stderr}");
    let (_, second, _) = run(&args);
    assert_eq!(first, second, "compatibility report must be deterministic");
    let report: serde_json::Value = serde_json::from_str(&first).expect("json report");
    assert_eq!(report["schema_version"], 1);
    assert!(report["summary"]["statements"].as_u64().unwrap() >= 6);
    let findings = report["findings"].as_array().expect("findings");
    for kind in ["pragma", "ddl", "index", "function", "query"] {
        assert!(
            findings.iter().any(|finding| finding["kind"] == kind),
            "missing {kind} finding in {first}"
        );
    }
    assert!(
        findings
            .iter()
            .any(|finding| finding["severity"] == "error")
    );
    assert!(
        findings
            .iter()
            .any(|finding| finding["severity"] == "warning")
    );
    assert!(findings.iter().any(|finding| {
        finding["hint"]
            .as_str()
            .is_some_and(|hint| !hint.is_empty())
    }));
}

#[test]
fn compat_assess_threshold_controls_exit_code() {
    let schema = fixture("schema.sql");
    let schema_arg = schema.to_string_lossy().to_string();
    let (strict, _, _) = run(&["compat", "assess", &schema_arg, "--format", "json"]);
    assert_eq!(strict, 1);
    let (relaxed, _, _) = run(&[
        "compat",
        "assess",
        &schema_arg,
        "--format",
        "json",
        "--max-errors",
        "100",
    ]);
    assert_eq!(relaxed, 0);
    let (never, _, _) = run(&[
        "compat",
        "assess",
        &schema_arg,
        "--format",
        "json",
        "--fail-on",
        "none",
    ]);
    assert_eq!(never, 0);
}
