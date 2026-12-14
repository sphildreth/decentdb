//! Differential coverage of specialized execution paths against the generic
//! evaluator.
//!
//! The harness builds two identical in-memory databases: one with
//! `DbConfig::disable_fast_paths` enabled and one with the normal dispatch.
//! Every corpus case runs against both and compares columns, result values,
//! row order when the statement has `ORDER BY`, affected-row counts, and error
//! codes/messages.

use decentdb::{Db, DbConfig, QueryResult, Value};

/// Deterministic seed for generated cases. Printed with failures so a run can
/// be reproduced exactly.
const CORPUS_SEED: u64 = 0x5EED_DDB0;

/// Cases where divergence is intentional. Each entry carries the follow-up
/// issue that owns the difference; empty means every case must match.
const INTENTIONAL_DIVERGENCES: &[(&str, &str)] = &[];

#[derive(Clone, Debug)]
struct Case {
    name: String,
    sql: String,
    params: Vec<Value>,
}

impl Case {
    fn new(name: &str, sql: &str, params: Vec<Value>) -> Self {
        Self {
            name: name.to_string(),
            sql: sql.to_string(),
            params,
        }
    }
}

#[derive(Debug, PartialEq)]
struct Outcome {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    affected_rows: u64,
}

fn database(disabled: bool) -> Db {
    let config = DbConfig {
        disable_fast_paths: disabled,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(":memory:", config).unwrap();
    db.execute_batch(&seed_sql()).unwrap();
    db
}

fn seed_sql() -> String {
    let mut sql = String::from(
        "CREATE TABLE teams (id INT64 PRIMARY KEY, name TEXT);\
         CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, age INT64, team_id INT64);\
         CREATE TABLE events (id INT64 PRIMARY KEY, user_id INT64, amount FLOAT64, status TEXT, created_at INT64);\
         CREATE TABLE scratch (id INT64 PRIMARY KEY, val INT64);\
         CREATE INDEX users_age_idx ON users(age);\
         CREATE INDEX users_name_idx ON users(name);\
         CREATE INDEX events_user_idx ON events(user_id);\
         CREATE INDEX events_status_idx ON events(status);",
    );
    for i in 0..5 {
        sql.push_str(&format!("INSERT INTO teams VALUES ({i}, 'Team {i}');"));
    }
    for i in 0..50 {
        let age = if i % 7 == 0 {
            "NULL".to_string()
        } else {
            (18 + (i * 13) % 50).to_string()
        };
        let team = if i % 11 == 0 {
            "NULL".to_string()
        } else {
            (i % 5).to_string()
        };
        sql.push_str(&format!(
            "INSERT INTO users VALUES ({i}, 'User {i}', {age}, {team});"
        ));
    }
    for i in 0..300 {
        let amount = if i % 13 == 0 {
            "NULL".to_string()
        } else {
            format!("{:.1}", (i % 1000) as f64 / 10.0)
        };
        let status = if i % 17 == 0 {
            "NULL".to_string()
        } else {
            format!("'{}'", ["new", "open", "done"][i % 3])
        };
        sql.push_str(&format!(
            "INSERT INTO events VALUES ({i}, {}, {amount}, {status}, {});",
            i % 50,
            i * 10
        ));
    }
    sql.push_str(
        "CREATE VIEW open_events AS SELECT id, user_id, amount FROM events WHERE status = 'open';",
    );
    sql
}

fn outcome(db: &Db, case: &Case) -> Result<Outcome, String> {
    match db.execute_with_params(&case.sql, &case.params) {
        Ok(result) => Ok(Outcome {
            columns: result.columns().to_vec(),
            rows: normalized_rows(&result, has_order_by(&case.sql)),
            affected_rows: result.affected_rows(),
        }),
        Err(error) => Err(format!("{:?}: {error}", error.code())),
    }
}

fn has_order_by(sql: &str) -> bool {
    sql.to_ascii_uppercase().contains("ORDER BY")
}

fn normalized_rows(result: &QueryResult, ordered: bool) -> Vec<Vec<Value>> {
    let mut rows: Vec<Vec<Value>> = result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect();
    if !ordered {
        rows.sort_by_key(|row| format!("{row:?}"));
    }
    rows
}

fn contract(db: &Db, sql: &str) -> Vec<String> {
    db.describe_query_contract(sql)
        .map(|contract| {
            contract
                .result_columns
                .iter()
                .map(|column| {
                    format!(
                        "{}:{:?}:{:?}",
                        column.name, column.type_name, column.nullable
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn fast_paths_forced_generic() -> bool {
    std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some()
}

fn run_case(fast: &Db, generic: &Db, case: &Case) {
    if INTENTIONAL_DIVERGENCES
        .iter()
        .any(|(name, _)| *name == case.name.as_str())
    {
        return;
    }

    let fast_result = outcome(fast, case);
    let generic_result = outcome(generic, case);
    if fast_result != generic_result {
        panic!(
            "fast/generic divergence in case '{}'\nSQL: {}\nparams: {:?}\nseed: {}\nmode fast (enabled): {:#?}\nmode generic (disabled): {:#?}",
            case.name, case.sql, case.params, CORPUS_SEED, fast_result, generic_result
        );
    }

    let sql = case.sql.trim_start().to_ascii_uppercase();
    if sql.starts_with("SELECT") || sql.starts_with("WITH") {
        let fast_contract = contract(fast, &case.sql);
        let generic_contract = contract(generic, &case.sql);
        if fast_contract != generic_contract {
            panic!(
                "result contract divergence in case '{}'\nSQL: {}\nseed: {}\nmode fast: {:?}\nmode generic: {:?}",
                case.name, case.sql, CORPUS_SEED, fast_contract, generic_contract
            );
        }
    }
}

fn static_cases() -> Vec<Case> {
    vec![
        Case::new(
            "pk point lookup",
            "SELECT id, name FROM users WHERE id = $1",
            vec![Value::Int64(7)],
        ),
        Case::new(
            "indexed age equality",
            "SELECT id, name FROM users WHERE age = $1 ORDER BY id",
            vec![Value::Int64(31)],
        ),
        Case::new(
            "indexed age range",
            "SELECT id, age FROM users WHERE age >= $1 AND age < $2 ORDER BY age, id LIMIT $3",
            vec![Value::Int64(20), Value::Int64(40), Value::Int64(7)],
        ),
        Case::new(
            "name prefix scan",
            "SELECT id FROM users WHERE name >= $1 AND name < $2 ORDER BY name LIMIT $3",
            vec![
                Value::Text("User 1".into()),
                Value::Text("User 3".into()),
                Value::Int64(10),
            ],
        ),
        Case::new(
            "order by default asc",
            "SELECT id, age FROM users WHERE age IS NOT NULL ORDER BY age",
            vec![],
        ),
        Case::new(
            "order by asc nulls first",
            "SELECT id, age FROM users ORDER BY age ASC NULLS FIRST, id",
            vec![],
        ),
        Case::new(
            "order by desc nulls last",
            "SELECT id, age FROM users ORDER BY age DESC NULLS LAST, id",
            vec![],
        ),
        Case::new(
            "limit offset",
            "SELECT id, amount FROM events ORDER BY id LIMIT $1 OFFSET $2",
            vec![Value::Int64(11), Value::Int64(5)],
        ),
        Case::new(
            "count aggregate",
            "SELECT COUNT(*), SUM(amount) FROM events WHERE user_id = $1",
            vec![Value::Int64(3)],
        ),
        Case::new(
            "grouped aggregate",
            "SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM events GROUP BY user_id HAVING COUNT(*) > $1 ORDER BY n DESC, user_id",
            vec![Value::Int64(4)],
        ),
        Case::new(
            "grouped null status",
            "SELECT status, COUNT(*) FROM events GROUP BY status ORDER BY status ASC NULLS LAST",
            vec![],
        ),
        Case::new(
            "group by ordinal",
            "SELECT status, COUNT(*) AS n, SUM(amount) AS total FROM events GROUP BY 1 ORDER BY 2 DESC, 1 ASC NULLS LAST",
            vec![],
        ),
        Case::new(
            "group by qualified key and order by ordinal",
            "SELECT u.team_id, COUNT(*) AS n FROM users u WHERE u.team_id IS NOT NULL GROUP BY u.team_id ORDER BY 1, 2 DESC",
            vec![],
        ),
        Case::new(
            "min max",
            "SELECT MIN(amount), MAX(amount), MIN(created_at), MAX(created_at) FROM events WHERE user_id = $1",
            vec![Value::Int64(9)],
        ),
        Case::new(
            "distinct",
            "SELECT DISTINCT status FROM events ORDER BY status NULLS LAST",
            vec![],
        ),
        Case::new(
            "distinct on",
            "SELECT DISTINCT ON (user_id) user_id, id, amount FROM events ORDER BY user_id, amount DESC NULLS LAST, id",
            vec![],
        ),
        Case::new(
            "inner join",
            "SELECT u.name, t.name FROM users u JOIN teams t ON u.team_id = t.id WHERE u.id = $1",
            vec![Value::Int64(7)],
        ),
        Case::new(
            "join using qualified wildcards",
            "SELECT users.*, teams.* FROM users JOIN teams USING (id) ORDER BY users.id",
            vec![],
        ),
        Case::new(
            "join using merged unqualified wildcard",
            "SELECT * FROM users JOIN teams USING (id) ORDER BY id",
            vec![],
        ),
        Case::new(
            "natural join wildcards",
            "SELECT * FROM users NATURAL JOIN teams ORDER BY id",
            vec![],
        ),
        Case::new(
            "left join aggregate",
            "SELECT t.name, COUNT(u.id) FROM teams t LEFT JOIN users u ON u.team_id = t.id GROUP BY t.id, t.name ORDER BY t.id",
            vec![],
        ),
        Case::new(
            "qualified non-unique join aggregates",
            "SELECT u.team_id, COUNT(*), COUNT(e.id), COUNT(DISTINCT e.amount), SUM(e.amount), MIN(e.amount), MAX(e.amount), AVG(e.amount) FROM users u JOIN events e ON e.user_id = u.id GROUP BY u.team_id ORDER BY u.team_id NULLS FIRST",
            vec![],
        ),
        Case::new(
            "qualified non-unique left join aggregates",
            "SELECT u.team_id, COUNT(*), SUM(e.amount) FROM users u LEFT JOIN events e ON e.user_id = u.id GROUP BY u.team_id ORDER BY u.team_id NULLS FIRST",
            vec![],
        ),
        Case::new(
            "qualified ordinal join aggregates",
            "SELECT u.team_id, COUNT(*) FROM users u JOIN events e ON e.user_id = u.id GROUP BY 1 ORDER BY 1 NULLS FIRST",
            vec![],
        ),
        Case::new(
            "indexed join filter",
            "SELECT e.id, e.amount FROM events e JOIN users u ON u.id = e.user_id WHERE u.age = $1 ORDER BY e.id LIMIT $2",
            vec![Value::Int64(31), Value::Int64(10)],
        ),
        Case::new(
            "window row_number",
            "SELECT id, user_id, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS LAST, id) AS rn FROM events WHERE user_id < $1 ORDER BY user_id, rn",
            vec![Value::Int64(5)],
        ),
        Case::new(
            "window rank",
            "SELECT id, RANK() OVER (ORDER BY status ASC NULLS LAST) AS rnk FROM events ORDER BY id LIMIT $1",
            vec![Value::Int64(50)],
        ),
        Case::new(
            "window lag",
            "SELECT id, LAG(amount) OVER (PARTITION BY user_id ORDER BY created_at) FROM events WHERE user_id = $1 ORDER BY created_at",
            vec![Value::Int64(2)],
        ),
        Case::new(
            "cte",
            "WITH recent AS (SELECT id, user_id, amount FROM events WHERE created_at >= $1) SELECT COUNT(*), SUM(amount) FROM recent",
            vec![Value::Int64(2_000)],
        ),
        Case::new(
            "union",
            "SELECT id FROM users WHERE id < $1 UNION SELECT id FROM scratch ORDER BY id",
            vec![Value::Int64(5)],
        ),
        Case::new(
            "except",
            "SELECT id FROM users EXCEPT SELECT id FROM users WHERE id < $1 ORDER BY id",
            vec![Value::Int64(10)],
        ),
        Case::new(
            "view",
            "SELECT id, user_id, amount FROM open_events WHERE user_id = $1 ORDER BY id",
            vec![Value::Int64(4)],
        ),
        Case::new(
            "subquery scalar",
            "SELECT id, (SELECT MAX(amount) FROM events e WHERE e.user_id = u.id) FROM users u WHERE u.id = $1",
            vec![Value::Int64(6)],
        ),
        Case::new(
            "case and coalesce",
            "SELECT id, CASE WHEN age IS NULL THEN -1 ELSE age END, COALESCE(status, 'missing') FROM users LEFT JOIN events ON events.user_id = users.id WHERE users.id = $1 LIMIT 1",
            vec![Value::Int64(8)],
        ),
        Case::new(
            "insert returning",
            "INSERT INTO scratch (id, val) VALUES ($1, $2) RETURNING id, val",
            vec![Value::Int64(1), Value::Int64(10)],
        ),
        Case::new(
            "update returning",
            "UPDATE scratch SET val = val + $1 WHERE id = $2 RETURNING id, val",
            vec![Value::Int64(5), Value::Int64(1)],
        ),
        Case::new(
            "delete returning",
            "DELETE FROM scratch WHERE id = $1 RETURNING id, val",
            vec![Value::Int64(1)],
        ),
        Case::new(
            "missing table error",
            "SELECT * FROM table_that_does_not_exist",
            vec![],
        ),
        Case::new("division by zero error", "SELECT 1 / 0", vec![]),
        Case::new(
            "aggregate over empty set",
            "SELECT COUNT(*), SUM(amount) FROM events WHERE user_id = $1",
            vec![Value::Int64(9_999)],
        ),
    ]
}

fn generated_cases() -> Vec<Case> {
    let mut state = CORPUS_SEED;
    let mut next = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state
    };

    let mut cases = Vec::with_capacity(500);
    for _ in 0..300 {
        cases.push(Case::new(
            "generated point lookup",
            "SELECT id, name FROM users WHERE id = $1",
            vec![Value::Int64((next() % 50) as i64)],
        ));
    }
    for _ in 0..100 {
        let start = 18 + next() % 40;
        let end = start + 10;
        cases.push(Case::new(
            "generated range scan",
            "SELECT id, age FROM users WHERE age >= $1 AND age < $2 ORDER BY age, id LIMIT $3",
            vec![
                Value::Int64(start as i64),
                Value::Int64(end as i64),
                Value::Int64(6),
            ],
        ));
    }
    for _ in 0..100 {
        cases.push(Case::new(
            "generated ordered limit",
            "SELECT id, amount FROM events WHERE user_id = $1 ORDER BY amount DESC NULLS LAST, id LIMIT $2",
            vec![Value::Int64((next() % 50) as i64), Value::Int64(5)],
        ));
    }
    cases
}

#[test]
fn differential_fast_paths_match_generic_executor() {
    if fast_paths_forced_generic() {
        return;
    }
    let fast = database(false);
    let generic = database(true);
    assert!(!fast.fast_paths_disabled());
    assert!(generic.fast_paths_disabled());

    let mut cases = static_cases();
    cases.extend(generated_cases());
    assert!(
        cases.len() >= 500,
        "differential corpus must contain at least 500 cases, found {}",
        cases.len()
    );

    for case in &cases {
        run_case(&fast, &generic, case);
    }
}

#[test]
fn disable_fast_paths_keeps_results_identical_for_control_queries() {
    if fast_paths_forced_generic() {
        return;
    }
    let fast = database(false);
    let generic = database(true);
    let sql = "SELECT id, name, age FROM users WHERE age IS NOT NULL ORDER BY age, id";
    let fast_rows = normalized_rows(&fast.execute(sql).unwrap(), true);
    let generic_rows = normalized_rows(&generic.execute(sql).unwrap(), true);
    assert_eq!(fast_rows, generic_rows);
}

fn batch_snapshot(results: &[QueryResult]) -> Vec<(Vec<String>, Vec<Vec<Value>>, u64)> {
    results
        .iter()
        .map(|result| {
            (
                result.columns().to_vec(),
                normalized_rows(result, true),
                result.affected_rows(),
            )
        })
        .collect()
}

#[test]
fn disable_fast_paths_is_honored_by_batch_and_transaction_paths() {
    if fast_paths_forced_generic() {
        return;
    }
    let fast = database(false);
    let generic = database(true);
    let batch = "INSERT INTO scratch VALUES (100, 1), (101, 2);\
                 SELECT id, val FROM scratch ORDER BY id;\
                 UPDATE scratch SET val = val + 10 WHERE id = 100;\
                 DELETE FROM scratch WHERE id = 101;";
    let fast_batch = fast.execute_batch(batch).unwrap();
    let generic_batch = generic.execute_batch(batch).unwrap();
    assert_eq!(batch_snapshot(&fast_batch), batch_snapshot(&generic_batch));

    for (db, expect_disabled) in [(&fast, false), (&generic, true)] {
        let mut txn = db.transaction().unwrap();
        {
            let insert = txn
                .prepare("INSERT INTO scratch (id, val) VALUES ($1, $2)")
                .unwrap();
            insert
                .execute_in(&mut txn, &[Value::Int64(200), Value::Int64(7)])
                .unwrap();
        }
        {
            let select = txn
                .prepare("SELECT id, val FROM scratch WHERE id = $1")
                .unwrap();
            let row = select.execute_in(&mut txn, &[Value::Int64(200)]).unwrap();
            assert_eq!(row.rows().len(), 1);
            assert_eq!(row.rows()[0].values()[1], Value::Int64(7));
        }
        txn.commit().unwrap();
        assert_eq!(db.fast_paths_disabled(), expect_disabled);
    }
}

#[test]
fn disabled_fast_paths_skip_the_prepared_aggregate_fast_path() {
    if fast_paths_forced_generic() {
        return;
    }
    let db = database(true);
    let aggregate = db
        .prepare("SELECT COUNT(*), SUM(amount) FROM events WHERE user_id = $1")
        .unwrap();
    for _ in 0..3 {
        aggregate.execute(&[Value::Int64(3)]).unwrap();
    }
    let metrics = aggregate.aggregate_cache_metrics();
    assert_eq!(
        metrics,
        Some(decentdb::PreparedAggregateCacheMetrics::default()),
        "the disabled path must not touch the prepared aggregate cache"
    );
}
