use std::time::Instant;

use decentdb::{Db, DbConfig};

#[test]
fn jsonb_extraction_benchmark_against_text_json() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE text_docs (id INT64 PRIMARY KEY, payload TEXT)")
        .unwrap();
    db.execute("CREATE TABLE bin_docs (id INT64 PRIMARY KEY, payload JSONB)")
        .unwrap();
    for id in 0..2_000_i64 {
        db.execute_with_params(
            "INSERT INTO text_docs VALUES ($1, $2)",
            &[
                decentdb::Value::Int64(id),
                decentdb::Value::Text("{\"a\":{\"b\":42},\"z\":[1,2,3]}".into()),
            ],
        )
        .unwrap();
        db.execute_with_params(
            "INSERT INTO bin_docs VALUES ($1, CAST($2 AS JSONB))",
            &[
                decentdb::Value::Int64(id),
                decentdb::Value::Text("{\"a\":{\"b\":42},\"z\":[1,2,3]}".into()),
            ],
        )
        .unwrap();
    }
    let text_start = Instant::now();
    let text = db
        .execute("SELECT SUM(JSON_EXTRACT(payload, '$.a.b')) FROM text_docs")
        .unwrap();
    let text_elapsed = text_start.elapsed();
    let bin_start = Instant::now();
    let bin = db
        .execute("SELECT SUM(JSONB_EXTRACT(payload, '$.a.b')) FROM bin_docs")
        .unwrap();
    let bin_elapsed = bin_start.elapsed();
    assert_eq!(text.rows()[0].values()[0], bin.rows()[0].values()[0]);
    println!(
        "jsonb_bench text_ms={:.3} binary_ms={:.3} ratio={:.3}",
        text_elapsed.as_secs_f64() * 1000.0,
        bin_elapsed.as_secs_f64() * 1000.0,
        bin_elapsed.as_secs_f64() / text_elapsed.as_secs_f64()
    );
}
