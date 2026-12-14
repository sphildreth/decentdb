//! Executable SQL capability checks.
//!
//! `crates/decentdb/tests/fixtures/sql_capabilities.json` is the single source
//! of truth for advertised SQL capabilities. Every `supported` example runs
//! against the built engine; every `unsupported` example must fail with the
//! documented error. The generated Markdown table is also checked for drift.

use std::collections::BTreeSet;

use decentdb::{Db, DbConfig};
use serde_json::Value as JsonValue;

const MANIFEST: &str = include_str!("fixtures/sql_capabilities.json");
const GENERATED_DOC: &str = include_str!("../../../docs/user-guide/sql-capability-matrix.md");

fn manifest() -> JsonValue {
    serde_json::from_str(MANIFEST).expect("parse sql capabilities manifest")
}

#[test]
fn supported_examples_execute_and_unsupported_examples_fail() {
    let manifest = manifest();
    let features = manifest["features"].as_array().expect("features array");
    assert!(!features.is_empty());

    for feature in features {
        let id = feature["id"].as_str().expect("feature id");
        let status = feature["status"].as_str().expect("feature status");
        let setup = feature["setup"]
            .as_array()
            .expect("setup array")
            .iter()
            .map(|statement| statement.as_str().expect("setup statement"))
            .collect::<Vec<_>>();
        let example = feature["example"].as_str().expect("example SQL");

        let db = Db::open_or_create(":memory:", DbConfig::default())
            .unwrap_or_else(|error| panic!("{id}: open failed: {error}"));
        if !setup.is_empty() {
            db.execute_batch(&setup.join(";\n"))
                .unwrap_or_else(|error| panic!("{id}: setup failed: {error}"));
        }

        match status {
            "supported" => {
                db.execute(example)
                    .unwrap_or_else(|error| panic!("{id}: supported example failed: {error}"));
            }
            "unsupported" => {
                let expected = feature["expected_error_contains"]
                    .as_str()
                    .unwrap_or_else(|| {
                        panic!("{id}: unsupported entry needs expected_error_contains")
                    });
                let message = db
                    .execute(example)
                    .err()
                    .unwrap_or_else(|| panic!("{id}: expected unsupported example to fail"))
                    .to_string();
                assert!(
                    message.contains(expected),
                    "{id}: expected error containing {expected:?}, got {message:?}"
                );
            }
            "partial" => {
                // Partial entries document known limits; they are not
                // asserted to succeed or fail wholesale.
            }
            other => panic!("{id}: unknown capability status {other}"),
        }
    }
}

#[test]
fn generated_matrix_matches_manifest() {
    let manifest = manifest();
    let features = manifest["features"].as_array().expect("features array");
    let mut seen = BTreeSet::new();
    for feature in features {
        let id = feature["id"].as_str().expect("feature id");
        let status = feature["status"].as_str().expect("feature status");
        let expected = match status {
            "supported" => "✅ supported",
            "partial" => "⚠️ partial",
            "unsupported" => "❌ unsupported",
            other => panic!("unknown status {other}"),
        };
        let row = format!("| `{id}` | {expected} |");
        assert!(
            GENERATED_DOC.contains(&row),
            "generated capability matrix is missing {id} ({status}); run scripts/generate_sql_capabilities.py"
        );
        seen.insert(id.to_string());
    }
    let rows = GENERATED_DOC
        .lines()
        .filter(|line| line.starts_with("| ") && line.contains("| `"))
        .count();
    assert_eq!(
        rows,
        seen.len(),
        "generated capability matrix has rows not present in the manifest"
    );
}
