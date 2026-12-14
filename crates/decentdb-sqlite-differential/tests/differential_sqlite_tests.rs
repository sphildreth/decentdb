//! Differential SQL execution against SQLite for the supported SQL subset.

use decentdb::{Db, DbConfig, Value};
use rusqlite::Connection;
use serde_json::Value as JsonValue;

const CORPUS: &str = include_str!("fixtures/differential_corpus.json");

fn format_decentdb_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int64(value) => format!("I:{value}"),
        Value::Float64(value) => format!("F:{value:.6}"),
        Value::Bool(value) => format!("B:{value}"),
        Value::Text(value) => format!("T:{value}"),
        Value::Decimal { scaled, scale } => format!("D:{scaled}:{scale}"),
        Value::Blob(bytes) => format!(
            "X:{}",
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ),
        other => format!("OTHER:{other:?}"),
    }
}

fn format_sqlite_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_string(),
        rusqlite::types::ValueRef::Integer(value) => format!("I:{value}"),
        rusqlite::types::ValueRef::Real(value) => format!("F:{value:.6}"),
        rusqlite::types::ValueRef::Text(value) => {
            format!("T:{}", String::from_utf8_lossy(value))
        }
        rusqlite::types::ValueRef::Blob(bytes) => {
            format!(
                "X:{}",
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
            )
        }
    }
}

fn sqlite_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut statement = conn.prepare(sql).map_err(|error| error.to_string())?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(|error| error.to_string())?;
    let mut output = Vec::new();
    while let Some(row) = rows.next().map_err(|error| error.to_string())? {
        let mut values = Vec::with_capacity(columns);
        for index in 0..columns {
            values.push(format_sqlite_value(
                row.get_ref(index).map_err(|error| error.to_string())?,
            ));
        }
        output.push(values);
    }
    Ok(output)
}

fn decentdb_rows(db: &Db, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let result = db.execute(sql).map_err(|error| error.to_string())?;
    Ok(result
        .rows()
        .iter()
        .map(|row| row.values().iter().map(format_decentdb_value).collect())
        .collect())
}

#[test]
fn differential_sqlite_corpus_matches() {
    let corpus: JsonValue = serde_json::from_str(CORPUS).expect("parse corpus");
    let seed_sql = corpus["seed_sql"]
        .as_array()
        .expect("seed_sql")
        .iter()
        .map(|statement| statement.as_str().expect("seed statement"))
        .collect::<Vec<_>>()
        .join(";\n");
    let queries = corpus["queries"].as_array().expect("queries");

    let sqlite = Connection::open_in_memory().expect("open sqlite");
    sqlite.execute_batch(&seed_sql).expect("seed sqlite");
    let decentdb = Db::open_or_create(":memory:", DbConfig::default()).expect("open decentdb");
    decentdb.execute_batch(&seed_sql).expect("seed decentdb");

    for query in queries {
        let sql = query.as_str().expect("query");
        let sqlite_result = sqlite_rows(&sqlite, sql);
        let decentdb_result = decentdb_rows(&decentdb, sql);
        match (sqlite_result, decentdb_result) {
            (Ok(sqlite_rows), Ok(decentdb_rows)) => assert_eq!(
                decentdb_rows, sqlite_rows,
                "differential mismatch\nseed: {}\nquery: {sql}",
                corpus["seed"]
            ),
            (Err(sqlite_error), Ok(_)) => {
                panic!(
                    "SQLite rejected but DecentDB accepted\nquery: {sql}\nsqlite: {sqlite_error}"
                )
            }
            (Ok(_), Err(decentdb_error)) => {
                panic!(
                    "DecentDB rejected but SQLite accepted\nquery: {sql}\ndecentdb: {decentdb_error}"
                )
            }
            (Err(sqlite_error), Err(decentdb_error)) => {
                // Both reject: error behavior is aligned for this corpus entry.
                let _ = (sqlite_error, decentdb_error);
            }
        }
    }
}

#[test]
fn differential_corpus_is_versioned_and_seeded() {
    let corpus: JsonValue = serde_json::from_str(CORPUS).expect("parse corpus");
    assert_eq!(corpus["version"], 1);
    assert!(corpus["seed"].is_u64() || corpus["seed"].is_i64());
    assert!(corpus["description"].is_string());
    assert!(
        corpus["queries"]
            .as_array()
            .is_some_and(|queries| !queries.is_empty()),
        "differential corpus must not be empty"
    );
}
