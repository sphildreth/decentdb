//! End-to-end CLI tests for PostgreSQL COPY/headerless import support (DDB-100).
//!
//! These tests exercise the real `decentdb` binary: they create a database with
//! `decentdb exec`, stream raw PostgreSQL `COPY` text through stdin or files,
//! and assert exact stored values through the public `Db` API.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use decentdb::{Db, DbConfig, Value};

fn temp_dir() -> PathBuf {
    let id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("decentdb-copy-import-{}-{id}", std::process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    path
}

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_decentdb")
}

fn run(args: &[&str]) -> Output {
    run_with_stdin(args, &[])
}

fn run_with_stdin(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(bin())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn decentdb");
    child
        .stdin
        .take()
        .expect("stdin pipe")
        .write_all(input)
        .expect("write stdin");
    let output = child.wait_with_output().expect("wait for decentdb");
    assert!(
        output.status.success(),
        "command failed: {:?}\nstdout: {}\nstderr: {}",
        args,
        stdout(&output),
        stderr(&output)
    );
    output
}

fn run_failure_with_stdin(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(bin())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn decentdb");
    child
        .stdin
        .take()
        .expect("stdin pipe")
        .write_all(input)
        .expect("write stdin");
    let output = child.wait_with_output().expect("wait for decentdb");
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded: {:?}\nstdout: {}",
        args,
        stdout(&output)
    );
    output
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn create_table(db: &Path, sql: &str) {
    run(&["exec", "--db", &db.display().to_string(), "--sql", sql]);
}

fn open_db(db: &Path) -> Db {
    Db::open(db, DbConfig::default()).expect("open database")
}

fn query_rows(db: &Db, sql: &str) -> Vec<Vec<Value>> {
    let result = db.execute(sql).expect("query rows");
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn db_str(db: &Path) -> String {
    db.display().to_string()
}

#[test]
fn imports_headerless_pg_copy_tsv_from_stdin() {
    let dir = temp_dir();
    let db = dir.join("copy.ddb");
    create_table(
        &db,
        "CREATE TABLE copy_events (
            id INT64 PRIMARY KEY,
            name TEXT NOT NULL,
            note TEXT,
            active BOOL,
            score FLOAT64
        )",
    );

    // Raw PostgreSQL COPY text: tab-delimited, headerless, `\N` NULLs,
    // escaped backslash sequences, and t/f/TRUE booleans.
    let input = b"1\tAda\tline1\\nline2\tt\t1.5\n\
                  2\tBob\\tJr.\t\\N\tf\t2.25\n\
                  3\tCara\tc:\\\\tmp\tTRUE\t\\N\n";
    let output = run_with_stdin(
        &[
            "import",
            "--db",
            &db_str(&db),
            "--table",
            "copy_events",
            "--input",
            "-",
            "--format",
            "pg-copy",
            "--no-header",
            "--columns",
            "id,name,note,active,score",
            "--batch-size",
            "2",
        ],
        input,
    );
    assert_eq!(stdout(&output).trim(), "3");

    let handle = open_db(&db);
    let rows = query_rows(
        &handle,
        "SELECT id, name, note, active, score FROM copy_events ORDER BY id",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Text("Ada".into()),
                Value::Text("line1\nline2".into()),
                Value::Bool(true),
                Value::Float64(1.5),
            ],
            vec![
                Value::Int64(2),
                Value::Text("Bob\tJr.".into()),
                Value::Null,
                Value::Bool(false),
                Value::Float64(2.25),
            ],
            vec![
                Value::Int64(3),
                Value::Text("Cara".into()),
                Value::Text("c:\\tmp".into()),
                Value::Bool(true),
                Value::Null,
            ],
        ]
    );
}

#[test]
fn import_supports_pg_copy_from_a_file_with_cache_and_batch_options() {
    let dir = temp_dir();
    let db = dir.join("import.ddb");
    let input = dir.join("copy.tsv");
    create_table(
        &db,
        "CREATE TABLE import_copy (id INT64 PRIMARY KEY, note TEXT, flag BOOL)",
    );
    fs::write(&input, b"1\tfirst\tT\n2\t\\N\tF\n3\tthird\\tvalue\tTRUE\n")
        .expect("write pg-copy input");

    let output = run(&[
        "import",
        "--db",
        &db_str(&db),
        "--table",
        "import_copy",
        "--input",
        &input.display().to_string(),
        "--format",
        "pg-copy",
        "--no-header",
        "--columns",
        "id,note,flag",
        "--cacheMb",
        "4",
        "--batch-size",
        "1",
    ]);
    assert_eq!(stdout(&output).trim(), "3");

    let handle = open_db(&db);
    let rows = query_rows(
        &handle,
        "SELECT id, note, flag FROM import_copy ORDER BY id",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Text("first".into()),
                Value::Bool(true)
            ],
            vec![Value::Int64(2), Value::Null, Value::Bool(false)],
            vec![
                Value::Int64(3),
                Value::Text("third\tvalue".into()),
                Value::Bool(true)
            ],
        ]
    );
}

#[test]
fn no_header_columns_reorder_input_fields() {
    let dir = temp_dir();
    let db = dir.join("columns.ddb");
    create_table(
        &db,
        "CREATE TABLE reordered (id INT64 PRIMARY KEY, first TEXT, second TEXT)",
    );

    let output = run_with_stdin(
        &[
            "import",
            "--db",
            &db_str(&db),
            "--table",
            "reordered",
            "--input",
            "-",
            "--no-header",
            "--columns",
            "first,id,second",
        ],
        b"hello,7,world\n",
    );
    assert_eq!(stdout(&output).trim(), "1");

    let handle = open_db(&db);
    let rows = query_rows(&handle, "SELECT id, first, second FROM reordered");
    assert_eq!(
        rows,
        vec![vec![
            Value::Int64(7),
            Value::Text("hello".into()),
            Value::Text("world".into())
        ]]
    );
}

#[test]
fn no_header_without_columns_uses_schema_order() {
    let dir = temp_dir();
    let db = dir.join("schema-order.ddb");
    create_table(
        &db,
        "CREATE TABLE schema_order (id INT64 PRIMARY KEY, name TEXT, score INT64)",
    );

    let output = run_with_stdin(
        &[
            "bulk-load",
            "--db",
            &db_str(&db),
            "--table",
            "schema_order",
            "--input",
            "-",
            "--format",
            "tsv",
            "--no-header",
        ],
        b"5\tGrace\t99\n",
    );
    assert_eq!(stdout(&output).trim(), "1");

    let handle = open_db(&db);
    let rows = query_rows(&handle, "SELECT id, name, score FROM schema_order");
    assert_eq!(
        rows,
        vec![vec![
            Value::Int64(5),
            Value::Text("Grace".into()),
            Value::Int64(99)
        ]]
    );
}

#[test]
fn tsv_format_uses_tab_delimiter_and_csv_quoting() {
    let dir = temp_dir();
    let db = dir.join("tsv.ddb");
    create_table(
        &db,
        "CREATE TABLE tsv_notes (id INT64 PRIMARY KEY, note TEXT NOT NULL)",
    );

    let output = run_with_stdin(
        &[
            "import",
            "--db",
            &db_str(&db),
            "--table",
            "tsv_notes",
            "--input",
            "-",
            "--format",
            "tsv",
        ],
        b"id\tnote\n1\t\"line1\tline2\"\n2\t\"say \"\"hi\"\"\"\n",
    );
    assert_eq!(stdout(&output).trim(), "2");

    let handle = open_db(&db);
    let rows = query_rows(&handle, "SELECT id, note FROM tsv_notes ORDER BY id");
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(1), Value::Text("line1\tline2".into())],
            vec![Value::Int64(2), Value::Text("say \"hi\"".into())],
        ]
    );
}

#[test]
fn progress_emits_exact_milestones_with_timing_fields() {
    let dir = temp_dir();
    let db = dir.join("progress.ddb");
    create_table(
        &db,
        "CREATE TABLE batch_rows (id INT64 PRIMARY KEY, value TEXT)",
    );
    let input = dir.join("rows.csv");
    let mut csv = String::from("id,value\n");
    for id in 1..=7 {
        csv.push_str(&format!("{id},v{id}\n"));
    }
    fs::write(&input, csv).expect("write csv");

    let output = run(&[
        "bulk-load",
        "--db",
        &db_str(&db),
        "--table",
        "batch_rows",
        "--input",
        &input.display().to_string(),
        "--cacheMb",
        "8",
        "--batch-size",
        "2",
        "--progress-every",
        "3",
    ]);
    assert_eq!(stdout(&output).trim(), "7");

    let progress = stderr(&output)
        .lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("progress json"))
        .collect::<Vec<_>>();
    assert_eq!(progress.len(), 2, "progress: {progress:?}");
    assert_eq!(progress[0]["rows"], 3);
    assert_eq!(progress[1]["rows"], 6);
    for record in &progress {
        assert_eq!(record["table"], "batch_rows");
        assert!(record["elapsed_ms"].is_u64());
        assert!(record["rows_per_sec"].is_number());
    }

    let handle = open_db(&db);
    let rows = query_rows(&handle, "SELECT count(*) FROM batch_rows");
    assert_eq!(rows, vec![vec![Value::Int64(7)]]);
}

#[test]
fn defer_indexes_recreates_secondary_indexes_and_keeps_queries_correct() {
    let dir = temp_dir();
    let db = dir.join("deferred.ddb");
    create_table(
        &db,
        "CREATE TABLE deferred_rows (id INT64 PRIMARY KEY, name TEXT, score INT64); \
         CREATE INDEX deferred_rows_name_idx ON deferred_rows (name); \
         CREATE INDEX deferred_rows_score_idx ON deferred_rows (score);",
    );
    let input = dir.join("rows.csv");
    fs::write(
        &input,
        "id,name,score\n1,Ada,10\n2,Grace,42\n3,Linus,42\n4,Ken,7\n5,Barbara,42\n",
    )
    .expect("write csv");

    let output = run(&[
        "bulk-load",
        "--db",
        &db_str(&db),
        "--table",
        "deferred_rows",
        "--input",
        &input.display().to_string(),
        "--defer-indexes",
        "--batch-size",
        "2",
    ]);
    assert_eq!(stdout(&output).trim(), "5");

    let handle = open_db(&db);
    let indexes = handle.list_indexes().expect("list indexes");
    for expected in ["deferred_rows_name_idx", "deferred_rows_score_idx"] {
        let index = indexes
            .iter()
            .find(|index| index.name == expected)
            .expect("deferred index must exist after load");
        assert_eq!(index.table_name, "deferred_rows");
        let verification = handle.verify_index(expected).expect("verify index");
        assert!(verification.valid, "index {expected} must be valid");
    }

    let by_score = query_rows(
        &handle,
        "SELECT id, name FROM deferred_rows WHERE score = 42 ORDER BY id",
    );
    assert_eq!(
        by_score,
        vec![
            vec![Value::Int64(2), Value::Text("Grace".into())],
            vec![Value::Int64(3), Value::Text("Linus".into())],
            vec![Value::Int64(5), Value::Text("Barbara".into())],
        ]
    );
    let by_name = query_rows(&handle, "SELECT id FROM deferred_rows WHERE name = 'Ken'");
    assert_eq!(by_name, vec![vec![Value::Int64(4)]]);
}

#[test]
fn defer_indexes_leaves_unique_indexes_in_place() {
    let dir = temp_dir();
    let db = dir.join("deferred-unique.ddb");
    create_table(
        &db,
        "CREATE TABLE unique_deferred (id INT64 PRIMARY KEY, name TEXT NOT NULL); \
         CREATE UNIQUE INDEX unique_deferred_name_key ON unique_deferred (name);",
    );

    let output = run_with_stdin(
        &[
            "bulk-load",
            "--db",
            &db_str(&db),
            "--table",
            "unique_deferred",
            "--input",
            "-",
            "--no-header",
            "--defer-indexes",
        ],
        b"1,Ada\n2,Grace\n",
    );
    assert_eq!(stdout(&output).trim(), "2");
    assert!(
        stderr(&output).contains("leaves unique index unique_deferred_name_key in place"),
        "unexpected warning: {}",
        stderr(&output)
    );

    let handle = open_db(&db);
    let indexes = handle.list_indexes().expect("list indexes");
    assert!(
        indexes
            .iter()
            .any(|index| index.name == "unique_deferred_name_key"),
        "unique index must remain after --defer-indexes"
    );
    assert!(
        handle
            .verify_index("unique_deferred_name_key")
            .expect("verify unique index")
            .valid
    );
    let rows = query_rows(&handle, "SELECT id, name FROM unique_deferred ORDER BY id");
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(1), Value::Text("Ada".into())],
            vec![Value::Int64(2), Value::Text("Grace".into())],
        ]
    );
}

#[test]
fn pg_copy_rejects_unsupported_escape_with_row_and_column() {
    let dir = temp_dir();
    let db = dir.join("bad-escape.ddb");
    create_table(
        &db,
        "CREATE TABLE bad_copy (id INT64 PRIMARY KEY, note TEXT)",
    );

    let output = run_failure_with_stdin(
        &[
            "import",
            "--db",
            &db_str(&db),
            "--table",
            "bad_copy",
            "--input",
            "-",
            "--format",
            "pg-copy",
            "--no-header",
        ],
        b"1\tbad\\qvalue\n",
    );
    let message = stderr(&output);
    assert!(
        message.contains("row 1")
            && message.contains("column \"note\"")
            && message.contains("unsupported PostgreSQL COPY escape"),
        "unexpected error: {message}"
    );
}

#[test]
fn batch_size_zero_is_rejected() {
    let dir = temp_dir();
    let db = dir.join("batch-zero.ddb");
    create_table(&db, "CREATE TABLE batch_zero (id INT64 PRIMARY KEY)");

    let output = run_failure_with_stdin(
        &[
            "import",
            "--db",
            &db_str(&db),
            "--table",
            "batch_zero",
            "--input",
            "-",
            "--no-header",
            "--batch-size",
            "0",
        ],
        b"1\n",
    );
    assert!(
        stderr(&output).contains("--batch-size must be greater than 0"),
        "unexpected error: {}",
        stderr(&output)
    );
}
