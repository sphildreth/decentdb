//! Measurement fixture for the plan-cache scope decision (DDB-46).
//!
//! This is not a pass/fail performance gate. It prints the connection-local
//! cache behavior used by ADR 0223: cross-connection duplicate parse work,
//! warm hit rate, and full-invalidation pressure under DDL churn.

use std::time::Instant;

use decentdb::{Db, DbConfig};
use tempfile::TempDir;

const QUERIES_PER_CONNECTION: usize = 32;
const CONNECTIONS: usize = 8;
const DDL_CHURN_STEPS: usize = 50;

fn query(index: usize) -> String {
    format!(
        "SELECT id, name FROM users WHERE id = {} ORDER BY id",
        index + 1
    )
}

#[test]
fn measure_connection_local_plan_cache_scope_and_ddl_churn() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("plan-cache-scope.ddb");
    let seed = Db::open_or_create(&path, DbConfig::default()).unwrap();
    seed.execute("CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT)")
        .unwrap();
    let mut insert = String::from("BEGIN;");
    for id in 1..=QUERIES_PER_CONNECTION {
        insert.push_str(&format!("INSERT INTO users VALUES ({id}, 'user-{id}');"));
    }
    insert.push_str("COMMIT;");
    seed.execute_batch(&insert).unwrap();
    drop(seed);

    let mut cold_total = std::time::Duration::ZERO;
    let mut warm_total = std::time::Duration::ZERO;
    let mut first_hit_rate = 0.0;
    for connection in 0..CONNECTIONS {
        let db = Db::open(&path, DbConfig::default()).unwrap();
        let start = Instant::now();
        for index in 0..QUERIES_PER_CONNECTION {
            let statement = db.prepare(&query(index)).unwrap();
            drop(statement);
        }
        cold_total += start.elapsed();
        let summary = db.plan_cache_summary().unwrap();
        if connection == 0 {
            first_hit_rate = summary.hit_rate;
        }

        let start = Instant::now();
        for index in 0..QUERIES_PER_CONNECTION {
            let statement = db.prepare(&query(index)).unwrap();
            drop(statement);
        }
        warm_total += start.elapsed();
        assert!(
            db.plan_cache_summary().unwrap().total_hits > 0,
            "warm pass must hit the connection-local cache"
        );
    }

    let db = Db::open(&path, DbConfig::default()).unwrap();
    let mut invalidation_total = std::time::Duration::ZERO;
    for step in 0..DDL_CHURN_STEPS {
        db.prepare(&query(step % QUERIES_PER_CONNECTION)).unwrap();
        let start = Instant::now();
        db.execute(&format!("ALTER TABLE users ADD COLUMN churn_{step} INT64"))
            .unwrap();
        invalidation_total += start.elapsed();
        assert!(
            db.plan_cache_summary().unwrap().total_entries <= 1,
            "persistent DDL currently invalidates the whole connection cache"
        );
    }

    println!(
        "plan-cache scope measurement: connections={CONNECTIONS} queries_per_connection={QUERIES_PER_CONNECTION} \
         cold_total_ms={:.3} warm_total_ms={:.3} first_pass_hit_rate={first_hit_rate:.2} \
         ddl_churn_steps={DDL_CHURN_STEPS} ddl_invalidation_total_ms={:.3}",
        cold_total.as_secs_f64() * 1000.0,
        warm_total.as_secs_f64() * 1000.0,
        invalidation_total.as_secs_f64() * 1000.0,
    );
}
