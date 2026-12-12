//! DDB-104: cold keyset paging must come from the paged chunk manifest and
//! point lookups must stay cheap without materializing a runtime PK index.

use decentdb::{Db, DbConfig, QueryResult, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 200_000;

fn paged_config() -> DbConfig {
    DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        ..DbConfig::default()
    }
}

fn strict_wall_clock_assertions_enabled() -> bool {
    std::env::var_os("DECENTDB_SANITIZER").is_none()
        && std::env::var_os("LLVM_PROFILE_FILE").is_none()
}

fn seed(path: &str) {
    let db = Db::open_or_create(path, paged_config()).expect("create db");
    db.execute(
        "CREATE TABLE events (id INT64 PRIMARY KEY, name TEXT NOT NULL, flag BOOL NOT NULL, \
         score FLOAT64 NOT NULL)",
    )
    .expect("create table");
    let mut txn = db.transaction().expect("txn");
    let insert = txn
        .prepare("INSERT INTO events VALUES ($1, $2, $3, $4)")
        .expect("prepare");
    for id in 1..=ROWS {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("user-{id:012}")),
                    Value::Bool(id % 2 == 0),
                    Value::Float64((id % 10_000) as f64 / 2.0),
                ],
            )
            .expect("insert");
    }
    txn.commit().expect("commit");
    db.checkpoint().expect("checkpoint");
}

fn row_ids(result: &QueryResult) -> Vec<i64> {
    result
        .rows()
        .iter()
        .map(|row| match row.values().first() {
            Some(Value::Int64(id)) => *id,
            other => panic!("unexpected first projection value {other:?}"),
        })
        .collect()
}

fn sequential_ids(start: i64, len: i64) -> Vec<i64> {
    (start..start + len).collect()
}

fn storage_json(db: &Db) -> String {
    db.inspect_storage_state_json().expect("storage json")
}

fn json_number(json: &str, field: &str) -> i64 {
    let marker = format!("\"{field}\":");
    let start = json
        .find(&marker)
        .unwrap_or_else(|| panic!("{field}: {json}"))
        + marker.len();
    let end = json[start..]
        .find(|c: char| !c.is_ascii_digit())
        .map_or(json.len(), |offset| start + offset);
    json[start..end].parse().expect("json number")
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

#[test]
fn keyset_paging_and_point_lookup_do_not_materialize_the_table() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("keyset.ddb");
    seed(path.to_str().expect("path"));

    let db = Db::open_or_create(path.to_str().expect("path"), paged_config()).expect("reopen");
    let before = storage_json(&db);
    assert!(
        json_number(&before, "deferred_table_count") >= 1,
        "table should start deferred: {before}"
    );

    // Implicit keyset paging: WHERE id > $last LIMIT 100.
    let implicit = db
        .prepare("SELECT * FROM events WHERE id > $1 LIMIT 100")
        .expect("prepare implicit keyset");
    let started = Instant::now();
    let first = implicit.execute(&[Value::Int64(0)]).expect("page 1");
    let first_elapsed = started.elapsed();
    assert_eq!(row_ids(&first), sequential_ids(1, 100));

    let started = Instant::now();
    let second = implicit.execute(&[Value::Int64(100)]).expect("page 2");
    let warm_elapsed = started.elapsed();
    assert_eq!(row_ids(&second), sequential_ids(101, 100));

    // A deep first page must jump to the right chunk instead of scanning from
    // the start of the table.
    let started = Instant::now();
    let deep = implicit
        .execute(&[Value::Int64(ROWS - 1_000)])
        .expect("deep");
    let deep_elapsed = started.elapsed();
    assert_eq!(row_ids(&deep), sequential_ids(ROWS - 999, 100));

    // Explicit ORDER BY id paging.
    let explicit = db
        .prepare("SELECT * FROM events WHERE id > $1 ORDER BY id LIMIT 100")
        .expect("prepare explicit keyset");
    let started = Instant::now();
    let explicit_first = explicit
        .execute(&[Value::Int64(-1)])
        .expect("explicit page 1");
    let explicit_elapsed = started.elapsed();
    assert_eq!(row_ids(&explicit_first), sequential_ids(1, 100));

    // Prepared point lookups stay cheap and return the right row.
    let point = db
        .prepare("SELECT * FROM events WHERE id = $1")
        .expect("prepare point");
    let mut samples = Vec::with_capacity(32);
    for probe in 0..32_i64 {
        let id = (probe * 5_003) % ROWS + 1;
        let started = Instant::now();
        let result = point.execute(&[Value::Int64(id)]).expect("point");
        samples.push(started.elapsed());
        assert_eq!(row_ids(&result), vec![id]);
        assert_eq!(
            result.rows()[0].values()[1],
            Value::Text(format!("user-{id:012}"))
        );
    }
    let point_median = median(samples);

    // None of these reads may load the table or build a runtime index.
    let after = storage_json(&db);
    assert!(
        json_number(&after, "deferred_table_count") >= 1,
        "keyset/point reads materialized the table: {after}"
    );
    assert_eq!(
        json_number(&after, "rows_in_memory_count"),
        0,
        "reads loaded row sources into memory: {after}"
    );

    eprintln!(
        "DDB-104 keyset: first={first_elapsed:?} warm={warm_elapsed:?} \
         deep={deep_elapsed:?} explicit={explicit_elapsed:?} point_median={point_median:?}"
    );

    if strict_wall_clock_assertions_enabled() {
        assert!(
            first_elapsed < Duration::from_millis(200),
            "cold first keyset page took {first_elapsed:?}"
        );
        assert!(
            explicit_elapsed < Duration::from_millis(200),
            "cold explicit keyset page took {explicit_elapsed:?}"
        );
        // A full-table scan makes the deep page ~ROWS rows slower; the chunk
        // jump keeps it within the same order of magnitude as a shallow page.
        let deep_budget = first_elapsed
            .saturating_mul(10)
            .saturating_add(Duration::from_millis(20));
        assert!(
            deep_elapsed <= deep_budget,
            "deep keyset page {deep_elapsed:?} exceeded {deep_budget:?} (shallow {first_elapsed:?})"
        );
        assert!(
            point_median < Duration::from_millis(5),
            "prepared point median took {point_median:?}"
        );
    }
}
