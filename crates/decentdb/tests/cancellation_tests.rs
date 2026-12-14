//! Cooperative statement cancellation and deadline tests.

use std::time::{Duration, Instant};

use decentdb::{CancellationToken, Db, DbConfig, DbError, Value};

fn mem_db() -> Db {
    Db::open_or_create(":memory:", DbConfig::default()).expect("open db")
}

fn seed_cross_join(db: &Db) {
    db.execute("CREATE TABLE scan (id INT64 PRIMARY KEY, val INT64)")
        .unwrap();
    let mut sql = String::from("INSERT INTO scan VALUES ");
    for id in 1..=1500 {
        if id > 1 {
            sql.push(',');
        }
        sql.push_str(&format!("({id},{id})"));
    }
    sql.push(';');
    db.execute_batch(&sql).unwrap();
}

fn is_cancelled(error: &DbError) -> bool {
    matches!(error, DbError::Canceled { .. })
}

#[test]
fn canceled_before_start_is_deterministic() {
    let db = mem_db();
    let token = CancellationToken::new();
    token.cancel();
    let error = db
        .execute_cancellable("SELECT 1", &token)
        .expect_err("must be canceled");
    assert!(is_cancelled(&error), "unexpected error: {error}");
}

#[test]
fn repeated_cancellation_and_reset() {
    let db = mem_db();
    let token = CancellationToken::new();
    token.cancel();
    for _ in 0..3 {
        let error = db
            .execute_cancellable("SELECT 1", &token)
            .expect_err("must stay canceled");
        assert!(is_cancelled(&error));
    }
    token.reset();
    let result = db
        .execute_cancellable("SELECT 1", &token)
        .expect("reset token should execute");
    assert_eq!(result.rows()[0].values()[0], Value::Int64(1));
}

#[test]
fn cancellation_after_completion_keeps_handle_usable() {
    let db = mem_db();
    let token = CancellationToken::new();
    let result = db
        .execute_cancellable("SELECT 41 + 1", &token)
        .expect("execute");
    assert_eq!(result.rows()[0].values()[0], Value::Int64(42));
    token.cancel();
    let result = db.execute("SELECT 7").expect("later statement");
    assert_eq!(result.rows()[0].values()[0], Value::Int64(7));
}

#[test]
fn deadline_stops_a_long_cross_join() {
    let db = mem_db();
    seed_cross_join(&db);
    let token = CancellationToken::with_deadline(Duration::from_millis(20));
    let started = Instant::now();
    let error = db
        .execute_cancellable(
            "SELECT COUNT(*) FROM scan a, scan b WHERE a.val = b.val",
            &token,
        )
        .expect_err("deadline should cancel");
    assert!(is_cancelled(&error), "unexpected error: {error}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "deadline cancellation took {:?}",
        started.elapsed()
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM scan").unwrap().rows()[0].values()[0],
        Value::Int64(1500)
    );
}

#[test]
fn external_thread_cancels_running_scan_and_process_stays_usable() {
    let db = mem_db();
    seed_cross_join(&db);
    let token = CancellationToken::new();
    let cancel_from = token.clone();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(30));
        cancel_from.cancel();
    });
    let error = db
        .execute_cancellable(
            "SELECT COUNT(*) FROM scan a, scan b WHERE a.val = b.val",
            &token,
        )
        .expect_err("external cancellation should stop the scan");
    canceller.join().unwrap();
    assert!(is_cancelled(&error), "unexpected error: {error}");
    // The engine remains usable after cancellation.
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM scan").unwrap().rows()[0].values()[0],
        Value::Int64(1500)
    );
}

#[test]
fn transaction_cancellation_rolls_back_and_releases_writer() {
    let db = mem_db();
    seed_cross_join(&db);
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO scan VALUES (10000, 10000)")
        .unwrap();
    let token = CancellationToken::with_deadline(Duration::from_millis(20));
    let error = db
        .execute_cancellable(
            "SELECT COUNT(*) FROM scan a, scan b WHERE a.val = b.val",
            &token,
        )
        .expect_err("deadline should cancel in transaction");
    assert!(is_cancelled(&error), "unexpected error: {error}");
    db.execute("ROLLBACK").unwrap();
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM scan").unwrap().rows()[0].values()[0],
        Value::Int64(1500)
    );
    db.execute("INSERT INTO scan VALUES (10001, 10001)")
        .unwrap();
}

#[test]
fn prepared_statement_supports_cancellation() {
    let db = mem_db();
    seed_cross_join(&db);
    let stmt = db
        .prepare("SELECT COUNT(*) FROM scan a, scan b WHERE a.val = $1 AND b.val = $1")
        .unwrap();
    let token = CancellationToken::with_deadline(Duration::from_millis(20));
    let error = stmt
        .execute_cancellable(&[Value::Int64(1)], &token)
        .expect_err("prepared statement should cancel");
    assert!(is_cancelled(&error), "unexpected error: {error}");
    let token = CancellationToken::new();
    let result = stmt
        .execute_cancellable(&[Value::Int64(1)], &token)
        .expect("prepared statement after reset");
    assert_eq!(result.rows()[0].values()[0], Value::Int64(1));
}
