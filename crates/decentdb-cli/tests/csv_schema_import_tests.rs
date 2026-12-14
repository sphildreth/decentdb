//! Schema-driven CSV import/bulk-load tests (DDB-93).
//!
//! The CSV loader must use the target table's column types instead of blind
//! value inference: TEXT is preserved verbatim (including empty strings,
//! leading zeros, numeric-looking text, and whitespace), while INT64/BOOLEAN/
//! FLOAT64/DECIMAL are parsed strictly with row/column errors.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use decentdb::{Db, DbConfig, Value};

fn temp_dir() -> PathBuf {
    let id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    let path = std::env::temp_dir().join(format!("decentdb-csv-import-{id}"));
    fs::create_dir_all(&path).expect("create temp dir");
    path
}

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_decentdb")
}

fn run(args: &[&str]) -> String {
    let output = Command::new(bin())
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run command");
    assert!(
        output.status.success(),
        "command failed: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("utf8 stdout")
}

fn run_result(args: &[&str]) -> (i32, String, String) {
    let output = Command::new(bin())
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run command");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8(output.stdout).expect("utf8 stdout"),
        String::from_utf8(output.stderr).expect("utf8 stderr"),
    )
}

fn create_table(db: &Path, sql: &str) {
    run(&["exec", "--db", &db.display().to_string(), "--sql", sql]);
}

fn row_values(db: &Path, sql: &str) -> Vec<Value> {
    let handle = Db::open(db, DbConfig::default()).expect("open db");
    let result = handle.execute(sql).expect("query imported rows");
    assert_eq!(result.rows().len(), 1, "expected exactly one row");
    result.rows()[0].values().to_vec()
}

const ARTIST_DDL: &str = "CREATE TABLE artists (
        id INT64 PRIMARY KEY,
        comment TEXT NOT NULL,
        c1 TEXT NOT NULL,
        c2 TEXT NOT NULL,
        c3 TEXT NOT NULL,
        c4 TEXT NOT NULL,
        c5 TEXT NOT NULL,
        c6 TEXT NOT NULL,
        c7 TEXT NOT NULL,
        flag BOOL,
        score FLOAT64,
        amount DECIMAL
    )";

const ARTIST_HEADER: &str = "id,comment,c1,c2,c3,c4,c5,c6,c7,flag,score,amount";
const ARTIST_ROW: &str = "1,,030,2.0,0.,0075678912345,\" & \",true,,true,1.5,12.34";
const ARTIST_SELECT: &str =
    "SELECT id, comment, c1, c2, c3, c4, c5, c6, c7, flag, score, amount FROM ";

fn assert_artist_row(values: &[Value]) {
    assert_eq!(
        values,
        &[
            Value::Int64(1),
            Value::Text(String::new()),
            Value::Text("030".into()),
            Value::Text("2.0".into()),
            Value::Text("0.".into()),
            Value::Text("0075678912345".into()),
            Value::Text(" & ".into()),
            Value::Text("true".into()),
            Value::Text(String::new()),
            Value::Bool(true),
            Value::Float64(1.5),
            Value::Decimal {
                scaled: 1234,
                scale: 2
            },
        ]
    );
}

#[test]
fn import_preserves_text_verbatim_and_parses_native_types() {
    let dir = temp_dir();
    let db = dir.join("import.ddb");
    let csv = dir.join("artists.csv");
    fs::write(&csv, format!("{ARTIST_HEADER}\n{ARTIST_ROW}\n")).expect("write csv");
    create_table(&db, ARTIST_DDL);

    let inserted = run(&[
        "import",
        "--db",
        &db.display().to_string(),
        "--table",
        "artists",
        "--input",
        &csv.display().to_string(),
    ]);
    assert_eq!(inserted.trim(), "1");

    assert_artist_row(&row_values(&db, &format!("{ARTIST_SELECT}artists")));
}

#[test]
fn bulk_load_preserves_text_verbatim_and_parses_native_types() {
    let dir = temp_dir();
    let db = dir.join("bulk.ddb");
    let csv = dir.join("artists.csv");
    fs::write(&csv, format!("{ARTIST_HEADER}\n{ARTIST_ROW}\n")).expect("write csv");
    create_table(&db, ARTIST_DDL);

    let inserted = run(&[
        "bulk-load",
        "--db",
        &db.display().to_string(),
        "--table",
        "artists",
        "--input",
        &csv.display().to_string(),
    ]);
    assert_eq!(inserted.trim(), "1");

    assert_artist_row(&row_values(&db, &format!("{ARTIST_SELECT}artists")));
}

#[test]
fn import_rejects_invalid_typed_values_with_row_and_column() {
    let dir = temp_dir();
    let db = dir.join("strict.ddb");
    create_table(
        &db,
        "CREATE TABLE strict_types (id INT64, flag BOOL, amount DECIMAL)",
    );

    let cases = [
        ("not-an-int,true,1.0", "invalid INT64"),
        ("1,maybe,1.0", "invalid BOOLEAN"),
        ("1,true,1e5", "invalid DECIMAL"),
    ];
    for (index, (row, expected)) in cases.iter().enumerate() {
        let csv = dir.join(format!("strict-{index}.csv"));
        fs::write(&csv, format!("id,flag,amount\n{row}\n")).expect("write csv");
        let (code, _stdout, stderr) = run_result(&[
            "import",
            "--db",
            &db.display().to_string(),
            "--table",
            "strict_types",
            "--input",
            &csv.display().to_string(),
        ]);
        assert_ne!(code, 0, "invalid row {row} must fail");
        assert!(
            stderr.contains("row 1") && stderr.contains(expected),
            "expected row/column error containing {expected:?}, got: {stderr}"
        );
    }
}

#[test]
fn import_maps_empty_and_null_string_per_column_semantics() {
    let dir = temp_dir();
    let db = dir.join("nulls.ddb");
    create_table(
        &db,
        "CREATE TABLE nullable_values (
            id INT64,
            required_text TEXT NOT NULL,
            optional_text TEXT,
            optional_int INT64,
            required_int INT64 NOT NULL
        )",
    );

    let csv = dir.join("nulls.csv");
    fs::write(
        &csv,
        "id,required_text,optional_text,optional_int,required_int\n1,,,,\n",
    )
    .expect("write csv");
    let (code, _stdout, stderr) = run_result(&[
        "import",
        "--db",
        &db.display().to_string(),
        "--table",
        "nullable_values",
        "--input",
        &csv.display().to_string(),
    ]);
    assert_ne!(code, 0);
    assert!(
        stderr.contains("empty value for NOT NULL INT64"),
        "unexpected error: {stderr}"
    );

    // Nullable empty fields become NULL; empty TEXT stays an empty string.
    fs::write(
        &csv,
        "id,required_text,optional_text,optional_int,required_int\n1,,,,5\n",
    )
    .expect("write csv");
    run(&[
        "import",
        "--db",
        &db.display().to_string(),
        "--table",
        "nullable_values",
        "--input",
        &csv.display().to_string(),
    ]);
    let values = row_values(
        &db,
        "SELECT id, required_text, optional_text, optional_int, required_int FROM nullable_values",
    );
    assert_eq!(
        values,
        &[
            Value::Int64(1),
            Value::Text(String::new()),
            // TEXT is always preserved verbatim; use --null-string to store
            // NULL in a nullable TEXT column.
            Value::Text(String::new()),
            Value::Null,
            Value::Int64(5),
        ]
    );

    // An explicit --null-string marker maps TEXT fields to NULL as well.
    let marker_csv = dir.join("nulls-marker.csv");
    fs::write(
        &marker_csv,
        "id,required_text,optional_text,optional_int,required_int\n2,\\N,NA,NA,6\n",
    )
    .expect("write csv");
    run(&[
        "import",
        "--db",
        &db.display().to_string(),
        "--table",
        "nullable_values",
        "--input",
        &marker_csv.display().to_string(),
        "--null-string",
        "NA",
    ]);
    let values = row_values(
        &db,
        "SELECT id, required_text, optional_text, optional_int, required_int FROM nullable_values WHERE id = 2",
    );
    assert_eq!(
        values,
        &[
            Value::Int64(2),
            Value::Text("\\N".into()),
            Value::Null,
            Value::Null,
            Value::Int64(6),
        ]
    );
}
