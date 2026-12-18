//! Correctness of the persistent primary-key locator index across writes.
//!
//! The incremental locator path is used above 4,096 rows, where the deferred
//! locator cache is intentionally disabled. These writes exercise append,
//! replacement and delete paths, then checkpoint/reopen and point reads.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

fn open(path: &std::path::Path) -> Db {
    Db::open_or_create(
        path,
        DbConfig {
            persistent_pk_index: true,
            ..DbConfig::default()
        },
    )
    .expect("open database")
}

fn read_value(db: &Db, id: i64) -> i64 {
    let rows = db
        .execute_with_params("SELECT v FROM t WHERE id = $1", &[Value::Int64(id)])
        .expect("point query")
        .rows()
        .to_vec();
    match rows.as_slice() {
        [row] => match row.values().first() {
            Some(Value::Int64(value)) => *value,
            other => panic!("expected an integer value, got {other:?}"),
        },
        _ => panic!("expected one row for id {id}, got {rows:?}"),
    }
}

#[test]
fn locator_index_tracks_append_update_delete_checkpoint_and_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("locator.ddb");
    {
        let db = open(&path);
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .expect("create table");
        db.execute("INSERT INTO t SELECT value, value * 2 FROM generate_series(1, 4200)")
            .expect("seed");
        for id in 4201..=4205 {
            db.execute_with_params(
                "INSERT INTO t VALUES ($1, $2)",
                &[Value::Int64(id), Value::Int64(id * 2)],
            )
            .expect("append");
        }
        db.execute("UPDATE t SET v = v + 1 WHERE id IN (4000, 4202)")
            .expect("update");
        db.execute("DELETE FROM t WHERE id IN (4201, 4203)")
            .expect("delete");
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = open(&path);
    assert_eq!(read_value(&db, 1), 2);
    assert_eq!(read_value(&db, 4000), 8_001);
    assert_eq!(read_value(&db, 4202), 8_405);
    assert_eq!(read_value(&db, 4205), 8_410);
    let missing = db
        .execute("SELECT v FROM t WHERE id = 4201")
        .expect("missing query");
    assert!(missing.rows().is_empty());
    let missing_updated = db
        .execute("SELECT v FROM t WHERE id = 4203")
        .expect("missing query");
    assert!(missing_updated.rows().is_empty());
}
