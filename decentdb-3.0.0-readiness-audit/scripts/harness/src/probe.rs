//! Targeted probes for post-3.0.0 public capabilities.
//!
//! The released 3.0.0 crate has no read-only config, no cancellation token and
//! no result budgets; building this module without the `head` feature keeps the
//! same harness usable against both revisions.

use std::time::Instant;

use decentdb::{Db, DbConfig};

use crate::common::*;

pub fn run(args: &Args) {
    let db_path = std::path::PathBuf::from(args.required("db"));
    let mode = args.s("mode", "readonly");
    #[cfg(feature = "head")]
    {
        match mode.as_str() {
            "readonly" => {
                let config = DbConfig {
                    read_only: true,
                    ..DbConfig::default()
                };
                let db = Db::open(&db_path, config).expect("open read-only");
                let count = db
                    .execute("SELECT COUNT(*) FROM events")
                    .ok()
                    .and_then(|r| r.rows().first().and_then(|x| x.values().first()).cloned());
                let write = db.execute("INSERT INTO events (id, name, flag, score, note) VALUES (999999, 'x', true, 1.0, NULL)");
                println!(
                    "{}",
                    serde_json::json!({
                        "mode": "readonly",
                        "select_count": format!("{count:?}"),
                        "write_ok": write.is_ok(),
                        "write_error": write.err().map(|e| e.to_string()),
                    })
                );
            }
            "cancel" => {
                let db = Db::open(&db_path, DbConfig::default()).expect("open");
                let stmt = db
                    .prepare("SELECT * FROM events ORDER BY score")
                    .expect("prepare");
                let token = decentdb::CancellationToken::new();
                let signal = token.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    signal.cancel();
                });
                let start = Instant::now();
                let result = stmt.execute_cancellable(&[], &token);
                println!(
                    "{}",
                    serde_json::json!({
                        "mode": "cancel",
                        "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0,
                        "ok": result.is_ok(),
                        "error": result.err().map(|e| e.to_string()),
                    })
                );
            }
            "budget" => {
                let config = DbConfig {
                    max_result_rows: Some(100),
                    ..DbConfig::default()
                };
                let db = Db::open(&db_path, config).expect("open");
                let start = Instant::now();
                let result = db.execute("SELECT * FROM events");
                println!(
                    "{}",
                    serde_json::json!({
                        "mode": "budget",
                        "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0,
                        "ok": result.is_ok(),
                        "rows": result.as_ref().ok().map(|r| r.rows().len()),
                        "error": result.err().map(|e| e.to_string()),
                    })
                );
            }
            other => panic!("unknown probe mode {other}"),
        }
    }
    #[cfg(not(feature = "head"))]
    {
        let _ = (&db_path, mode);
        println!("{}", serde_json::json!({"unsupported": "HEAD-only probe"}));
    }
}
