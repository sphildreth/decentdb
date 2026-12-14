//! Engine benchmark: bounded ordered top-K queries (DDB-81).
//!
//! Measures `ORDER BY <pk> LIMIT` (ordered index scan), `ORDER BY <unindexed>
//! LIMIT` (bounded heap), and `LIMIT/OFFSET` on a 1M-row table. Run with:
//!
//! ```text
//! cargo bench -p decentdb-benches --bench ordered_top_k
//! ```

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

const ROWS: i64 = 1_000_000;

fn seed_db() -> (TempDir, Db) {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("ordered-top-k-bench.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE events(id INTEGER PRIMARY KEY, score INT64, label TEXT)")
        .expect("create table");
    let mut txn = db.transaction().expect("transaction");
    let stmt = txn
        .prepare("INSERT INTO events VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for id in 1..=ROWS {
        stmt.execute_in(
            &mut txn,
            &[
                Value::Int64(id),
                Value::Int64((id * 7919) % ROWS),
                Value::Text(format!("label-{}", id % 97)),
            ],
        )
        .expect("insert row");
    }
    txn.commit().expect("commit");
    (dir, db)
}

fn benchmark_top_k(c: &mut Criterion) {
    let (_dir, db) = seed_db();
    let mut group = c.benchmark_group("ordered_top_k");
    group.bench_function("order_by_pk_limit_100", |b| {
        b.iter(|| {
            black_box(
                db.execute("SELECT * FROM events ORDER BY id LIMIT 100")
                    .expect("pk ordered top-k"),
            )
        });
    });
    group.bench_function("order_by_score_limit_100", |b| {
        b.iter(|| {
            black_box(
                db.execute("SELECT * FROM events ORDER BY score LIMIT 100")
                    .expect("unindexed ordered top-k"),
            )
        });
    });
    group.bench_function("order_by_score_limit_100_offset_1000", |b| {
        b.iter(|| {
            black_box(
                db.execute("SELECT * FROM events ORDER BY score LIMIT 100 OFFSET 1000")
                    .expect("unindexed ordered top-k with offset"),
            )
        });
    });
    group.finish();
}

criterion_group!(benches, benchmark_top_k);
criterion_main!(benches);
