//! Planner/executor index usage for expression, partial, and compound-residual
//! predicates (DDB-99).

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 50_000;

fn explain_text(db: &Db, sql: &str) -> String {
    let result = db
        .execute(&format!("EXPLAIN {sql}"))
        .expect("explain query");
    result
        .rows()
        .iter()
        .flat_map(|row| row.values().iter())
        .filter_map(|value| match value {
            Value::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn best_query_time(db: &Db, sql: &str) -> Duration {
    let _ = db.execute(sql).expect("warm query");
    let mut best = Duration::MAX;
    for _ in 0..3 {
        let started = Instant::now();
        let result = db.execute(sql).expect("query");
        std::hint::black_box(result.rows().len());
        best = best.min(started.elapsed());
    }
    best
}

fn seed(db: &Db) {
    db.execute("CREATE TABLE artist(id INTEGER PRIMARY KEY, name TEXT, gid TEXT)")
        .expect("create artist");
    db.execute("CREATE INDEX idx_artist_lower_name ON artist((LOWER(name)))")
        .expect("create expression index");
    db.execute("CREATE TABLE release(id INTEGER PRIMARY KEY, barcode TEXT, name TEXT)")
        .expect("create release");
    db.execute(
        "CREATE INDEX idx_release_barcode_partial ON release(barcode) \
         WHERE barcode IS NOT NULL AND barcode <> ''",
    )
    .expect("create partial index");
    db.execute(
        "CREATE TABLE release_credit(id INTEGER PRIMARY KEY, artist_credit INT64, status INT64)",
    )
    .expect("create release_credit");
    db.execute("CREATE INDEX idx_release_artist_credit ON release_credit(artist_credit)")
        .expect("create compound-residual index");

    let mut txn = db.transaction().expect("transaction");
    let artist = txn
        .prepare("INSERT INTO artist VALUES ($1, $2, $3)")
        .expect("prepare artist");
    let release = txn
        .prepare("INSERT INTO release VALUES ($1, $2, $3)")
        .expect("prepare release");
    let credit = txn
        .prepare("INSERT INTO release_credit VALUES ($1, $2, $3)")
        .expect("prepare credit");
    for id in 1..=ROWS {
        let name = if id == 42 {
            "Radiohead".to_string()
        } else {
            format!("Artist {id}")
        };
        artist
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(name),
                    Value::Text(format!("gid-{id}")),
                ],
            )
            .expect("insert artist");
        let barcode = match id % 5 {
            0 => Value::Null,
            1 => Value::Text(String::new()),
            _ => Value::Text(format!("{id:013}")),
        };
        release
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    barcode,
                    Value::Text(format!("Release {id}")),
                ],
            )
            .expect("insert release");
        credit
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(id % 100),
                    Value::Int64(id % 2),
                ],
            )
            .expect("insert credit");
    }
    txn.commit().expect("commit");
}

#[test]
fn expression_index_equality_in_and_prefix_like_use_index() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("expression-index.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    seed(&db);

    let sql = "SELECT id, name FROM artist WHERE LOWER(name) = 'radiohead'";
    let explain = explain_text(&db, sql);
    assert!(
        explain.contains("IndexSeek") && explain.contains("idx_artist_lower_name"),
        "expression index must be selected:\n{explain}"
    );
    let rows = db.execute(sql).expect("query").rows().len();
    assert_eq!(rows, 1);
    let elapsed = best_query_time(&db, sql);
    eprintln!("DDB-99 expression equality: {elapsed:?}");
    assert!(elapsed < Duration::from_millis(50), "{elapsed:?}");

    let in_sql = "SELECT id FROM artist WHERE LOWER(name) IN ('radiohead', 'artist 7')";
    let explain = explain_text(&db, in_sql);
    assert!(
        explain.contains("IndexSeek") && explain.contains("idx_artist_lower_name"),
        "expression IN must be selected:\n{explain}"
    );
    assert_eq!(db.execute(in_sql).expect("in query").rows().len(), 2);
    let like_sql = "SELECT id FROM artist WHERE LOWER(name) LIKE 'radio%'";
    let explain = explain_text(&db, like_sql);
    assert!(
        explain.contains("IndexSeek") && explain.contains("idx_artist_lower_name"),
        "expression prefix LIKE must be selected:\n{explain}"
    );
    assert_eq!(db.execute(like_sql).expect("like query").rows().len(), 1);
}

#[test]
fn partial_index_predicate_implication_uses_index() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("partial-index.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    seed(&db);

    let sql = "SELECT id, name FROM release WHERE barcode = '0000000000003'";
    let explain = explain_text(&db, sql);
    assert!(
        explain.contains("IndexSeek") && explain.contains("idx_release_barcode_partial"),
        "partial barcode index must be selected:\n{explain}"
    );
    let result = db.execute(sql).expect("query");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values()[0], Value::Int64(3));
    let elapsed = best_query_time(&db, sql);
    eprintln!("DDB-99 partial equality: {elapsed:?}");
    assert!(elapsed < Duration::from_millis(50), "{elapsed:?}");

    // Empty-string equality still implies `IS NOT NULL` but not `<> ''`, so a
    // row with an empty barcode must not be returned from the partial index.
    let empty = db
        .execute("SELECT id FROM release WHERE barcode = ''")
        .expect("empty barcode query");
    assert_eq!(
        empty.rows().len(),
        (1..=ROWS).filter(|id| id % 5 == 1).count()
    );
}

#[test]
fn compound_predicate_uses_index_seek_plus_residual_filter() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("residual-index.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    seed(&db);

    let sql = "SELECT id FROM release_credit WHERE artist_credit = 66 AND status = 1";
    let explain = explain_text(&db, sql);
    assert!(
        explain.contains("IndexSeek") && explain.contains("idx_release_artist_credit"),
        "compound predicate must use an index seek:\n{explain}"
    );
    assert!(
        explain.contains("Filter"),
        "residual predicate must remain as a filter:\n{explain}"
    );
    let result = db.execute(sql).expect("query");
    let expected = (1..=ROWS)
        .filter(|id| id % 100 == 66 && id % 2 == 1)
        .collect::<Vec<_>>();
    assert_eq!(result.rows().len(), expected.len());
    let elapsed = best_query_time(&db, sql);
    eprintln!("DDB-99 compound residual: {elapsed:?}");
    assert!(elapsed < Duration::from_millis(50), "{elapsed:?}");
}
