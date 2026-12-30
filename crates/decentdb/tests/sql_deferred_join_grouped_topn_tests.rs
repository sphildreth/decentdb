//! Regression coverage for deferred parent grouped join counts and bounded
//! top-N ordering, including ties at the LIMIT boundary.

use decentdb::{Db, DbConfig, QueryResult, Value};
use std::path::Path;
use tempfile::TempDir;

const PARENTS: i64 = 1_000;
const TIED_PARENTS: i64 = 200;
const TIED_CHILDREN: i64 = 50;

fn config(disable_fast_paths: bool) -> DbConfig {
    DbConfig {
        disable_fast_paths,
        ..DbConfig::default()
    }
}

fn seed(path: &Path, disable_fast_paths: bool) {
    let db = Db::open_or_create(path, config(disable_fast_paths)).expect("open db");
    db.execute_batch(
        "CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE children (
             id INTEGER PRIMARY KEY,
             parent_id INTEGER,
             label TEXT NOT NULL
         );
         CREATE INDEX idx_children_parent ON children (parent_id);",
    )
    .expect("create schema");
    {
        let mut txn = db.transaction().expect("begin");
        let insert_parent = txn
            .prepare("INSERT INTO parents (id, name) VALUES ($1, $2)")
            .expect("prepare parent insert");
        for id in 1..=PARENTS {
            insert_parent
                .execute_in(
                    &mut txn,
                    &[Value::Int64(id), Value::Text(format!("Parent {id}"))],
                )
                .expect("insert parent");
        }
        let insert_child = txn
            .prepare("INSERT INTO children (id, parent_id, label) VALUES ($1, $2, $3)")
            .expect("prepare child insert");
        let mut child_id = 0i64;
        for parent_id in 1..=PARENTS {
            let count = if parent_id <= TIED_PARENTS {
                TIED_CHILDREN
            } else {
                1
            };
            for _ in 0..count {
                child_id += 1;
                insert_child
                    .execute_in(
                        &mut txn,
                        &[
                            Value::Int64(child_id),
                            Value::Int64(parent_id),
                            Value::Text(format!("Child {child_id}")),
                        ],
                    )
                    .expect("insert child");
            }
        }
        // Orphan and NULL foreign keys must not contribute to any parent count.
        for (parent_id, label) in [(None, "Orphan NULL"), (Some(999_999), "Orphan id")] {
            child_id += 1;
            insert_child
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(child_id),
                        parent_id.map_or(Value::Null, Value::Int64),
                        Value::Text(label.to_string()),
                    ],
                )
                .expect("insert orphan child");
        }
        txn.commit().expect("commit seed");
    }
    db.checkpoint_wal().expect("checkpoint");
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

#[test]
fn deferred_parent_grouped_top_n_matches_generic_and_preserves_ties() {
    let dir = TempDir::new().expect("tempdir");
    let fast_path = dir.path().join("fast.ddb");
    let generic_path = dir.path().join("generic.ddb");
    seed(&fast_path, false);
    seed(&generic_path, true);

    let fast = Db::open_or_create(&fast_path, config(false)).expect("reopen fast");
    let generic = Db::open_or_create(&generic_path, config(true)).expect("reopen generic");

    let before = fast.inspect_storage_state_json().expect("storage before");
    assert!(
        before.contains("\"deferred_table_count\":2"),
        "expected both base tables to start deferred, got {before}"
    );

    for limit in [3usize, 5usize, 25usize] {
        let sql = format!(
            "SELECT p.id, p.name, COUNT(c.id) AS child_count \
             FROM parents p JOIN children c ON c.parent_id = p.id \
             GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT {limit}"
        );
        let fast_result = fast.execute(&sql).expect("fast grouped top-n");
        let generic_result = generic.execute(&sql).expect("generic grouped top-n");
        assert_eq!(
            rows(&fast_result),
            rows(&generic_result),
            "grouped top-{limit} mismatch including tie ordering"
        );
    }

    let after = fast.inspect_storage_state_json().expect("storage after");
    assert!(
        after.contains("\"deferred_table_count\":2"),
        "grouped top-N query should not materialize the base tables, got {after}"
    );
}
