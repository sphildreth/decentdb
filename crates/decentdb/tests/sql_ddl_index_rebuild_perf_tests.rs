//! DDL performance regression: view/trigger/drop DDL must not rebuild
//! unrelated runtime indexes (DDB-97).
//!
//! Previously `CreateView`, `CreateTrigger`, `DropTable`, `DropIndex`,
//! `DropView`, and `DropTrigger` called `rebuild_indexes`, which rebuilt every
//! runtime index from every table. On a multi-million-row database that turned
//! a sub-millisecond catalog change into minutes of CPU and multi-GB
//! allocations. These tests seed several indexed tables and assert the DDL
//! statement wall time stays under the 50 ms target from the work item.

use decentdb::{Db, DbConfig, Value, WalSyncMode};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const DDL_BUDGET: Duration = Duration::from_millis(50);
const TABLE_ROWS: i64 = 60_000;

fn strict_wall_clock_assertions_enabled() -> bool {
    // Instrumented runs retain correctness checks but cannot measure
    // representative wall-clock performance.
    std::env::var_os("DECENTDB_SANITIZER").is_none()
        && std::env::var_os("LLVM_PROFILE_FILE").is_none()
}

fn timed<F>(label: &str, f: F)
where
    F: FnOnce(),
{
    let started = Instant::now();
    f();
    let elapsed = started.elapsed();
    eprintln!("DDB-97 {label}: {elapsed:?}");
    if strict_wall_clock_assertions_enabled() {
        assert!(
            elapsed < DDL_BUDGET,
            "{label} took {elapsed:?}, expected < {DDL_BUDGET:?}"
        );
    }
}

#[test]
fn view_trigger_and_drop_ddl_stay_fast_on_indexed_database() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("ddl-index-rebuild.ddb");
    // Isolate DDL cost from filesystem fsync latency: the regression under
    // test is index rebuilding, not commit durability.
    let config = DbConfig {
        wal_sync_mode: WalSyncMode::TestingOnlyUnsafeNoSync,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, config).expect("open db");

    db.execute("CREATE TABLE accounts(id INTEGER PRIMARY KEY, email TEXT, region INT64)")
        .expect("create accounts");
    db.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, account_id INT64, kind TEXT, ts INT64)",
    )
    .expect("create events");
    db.execute("CREATE TABLE scratch(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create scratch");
    db.execute("CREATE INDEX accounts_email_idx ON accounts(email)")
        .expect("index accounts.email");
    db.execute("CREATE INDEX accounts_region_idx ON accounts(region)")
        .expect("index accounts.region");
    db.execute("CREATE INDEX events_account_idx ON events(account_id)")
        .expect("index events.account");
    db.execute("CREATE INDEX events_kind_ts_idx ON events(kind, ts)")
        .expect("index events.kind_ts");
    db.execute("CREATE INDEX scratch_v_idx ON scratch(v)")
        .expect("index scratch.v");

    let mut txn = db.transaction().expect("transaction");
    let account_stmt = txn
        .prepare("INSERT INTO accounts VALUES ($1, $2, $3)")
        .expect("prepare account insert");
    let event_stmt = txn
        .prepare("INSERT INTO events VALUES ($1, $2, $3, $4)")
        .expect("prepare event insert");
    for id in 0..TABLE_ROWS {
        account_stmt
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("user-{id}@example.test")),
                    Value::Int64(id % 32),
                ],
            )
            .expect("insert account");
        event_stmt
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(id),
                    Value::Text(format!("kind-{}", id % 16)),
                    Value::Int64(id),
                ],
            )
            .expect("insert event");
    }
    txn.commit().expect("commit seed rows");

    // Warm the unrelated indexes so a rebuild is measurable if it regresses.
    assert_eq!(
        db.execute("SELECT id FROM accounts WHERE email = 'user-42@example.test'")
            .expect("indexed account lookup")
            .rows()
            .len(),
        1
    );
    assert_eq!(
        db.execute("SELECT id FROM events WHERE kind = 'kind-1' AND ts >= 1")
            .expect("indexed event lookup")
            .rows()
            .len(),
        (TABLE_ROWS / 16) as usize
    );

    timed("CREATE VIEW", || {
        db.execute("CREATE VIEW account_overview AS SELECT id, region FROM accounts")
            .expect("create view");
    });
    timed("CREATE TRIGGER", || {
        db.execute(
            "CREATE TRIGGER scratch_audit AFTER INSERT ON scratch FOR EACH ROW \
             EXECUTE FUNCTION decentdb_exec_sql('UPDATE scratch SET v = v')",
        )
        .expect("create trigger");
    });
    timed("DROP TRIGGER", || {
        db.execute("DROP TRIGGER scratch_audit ON scratch")
            .expect("drop trigger");
    });
    timed("DROP VIEW", || {
        db.execute("DROP VIEW account_overview").expect("drop view");
    });
    timed("DROP INDEX", || {
        db.execute("DROP INDEX scratch_v_idx").expect("drop index");
    });
    timed("DROP TABLE", || {
        db.execute("DROP TABLE scratch").expect("drop table");
    });

    // Unrelated indexes and data are untouched and still usable.
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM accounts")
            .expect("count accounts")
            .rows()[0]
            .values(),
        &[Value::Int64(TABLE_ROWS)]
    );
    assert_eq!(
        db.execute("SELECT id FROM accounts WHERE region = 7")
            .expect("indexed region lookup")
            .rows()
            .len(),
        (TABLE_ROWS / 32) as usize
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events WHERE kind = 'kind-3'")
            .expect("indexed kind count")
            .rows()[0]
            .values(),
        &[Value::Int64(TABLE_ROWS / 16)]
    );
}
