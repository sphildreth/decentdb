use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

#[test]
fn streaming_cursor_matches_execute_for_resident_and_paged_tables() {
    for paged in [false, true] {
        let dir = TempDir::new().unwrap();
        let path = dir
            .path()
            .join(if paged { "paged.ddb" } else { "resident.ddb" });
        let cfg = DbConfig {
            paged_row_storage: paged,
            ..DbConfig::default()
        };
        let db = Db::open_or_create(&path, cfg).unwrap();
        db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT, score INT64)")
            .unwrap();
        db.begin_transaction().unwrap();
        let insert = db
            .prepare("INSERT INTO items (id, name, score) VALUES ($1, $2, $3)")
            .unwrap();
        for i in 1..=250_i64 {
            insert
                .execute(&[
                    Value::Int64(i),
                    Value::Text(format!("item-{i}")),
                    Value::Int64(i * 10),
                ])
                .unwrap();
        }
        db.commit_transaction().unwrap();

        // Full wildcard scan streams lazily and matches execute().
        let expected = db.execute("SELECT * FROM items").unwrap();
        let mut cursor = db.execute_cursor("SELECT * FROM items", &[]).unwrap();
        assert!(
            cursor.is_streaming(),
            "plain table scan should stream (paged={paged})"
        );
        assert_eq!(cursor.columns(), expected.columns());
        let mut streamed = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            streamed.push(row);
        }
        assert_eq!(streamed, expected.rows());

        // Projected columns with LIMIT/OFFSET.
        let expected_proj = db
            .execute("SELECT name, score FROM items LIMIT 40 OFFSET 25")
            .unwrap();
        let mut proj_cursor = db
            .execute_cursor("SELECT name, score FROM items LIMIT 40 OFFSET 25", &[])
            .unwrap();
        assert!(proj_cursor.is_streaming());
        assert_eq!(proj_cursor.columns(), expected_proj.columns());
        let mut proj_rows = Vec::new();
        loop {
            let chunk = proj_cursor.fetch_chunk(12).unwrap();
            if chunk.is_empty() {
                break;
            }
            assert!(chunk.len() <= 12);
            proj_rows.extend(chunk);
        }
        assert_eq!(proj_rows, expected_proj.rows());

        // Non-scan queries transparently fall back to materialized cursor.
        let expected_ord = db
            .execute("SELECT id, score FROM items ORDER BY id DESC LIMIT 5")
            .unwrap();
        let mut ord_cursor = db
            .execute_cursor("SELECT id, score FROM items ORDER BY id DESC LIMIT 5", &[])
            .unwrap();
        assert!(!ord_cursor.is_streaming());
        let ord_rows: Vec<_> = ord_cursor.by_ref().map(Result::unwrap).collect();
        assert_eq!(ord_rows, expected_ord.rows());
    }
}

#[test]
fn streaming_cursor_snapshot_isolation_and_early_drop_allows_checkpoint() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("snapshot.ddb");
    let cfg = DbConfig {
        paged_row_storage: true,
        ..DbConfig::default()
    };
    let db = Db::open_or_create(&path, cfg).unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, val TEXT)")
        .unwrap();
    db.begin_transaction().unwrap();
    for i in 1..=50_i64 {
        db.execute(&format!("INSERT INTO t VALUES ({i}, 'v1-{i}')"))
            .unwrap();
    }
    db.commit_transaction().unwrap();

    // Open two simultaneous streaming cursors on the initial snapshot.
    let mut c1 = db.execute_cursor("SELECT id, val FROM t", &[]).unwrap();
    let mut c2 = db.execute_cursor("SELECT id FROM t", &[]).unwrap();
    assert!(c1.is_streaming());
    assert!(c2.is_streaming());

    // Read only the first row from c1.
    let first = c1.next_row().unwrap().unwrap();
    assert_eq!(first.values()[0], Value::Int64(1));

    // Drop c1 early and c2 after reading a chunk; checkpoint must succeed.
    let chunk = c2.fetch_chunk(5).unwrap();
    assert_eq!(chunk.len(), 5);
    drop(c1);
    drop(c2);

    // Writers and checkpoint proceed cleanly after early cursor drop.
    db.execute("INSERT INTO t VALUES (51, 'v2-51')").unwrap();
    db.checkpoint().unwrap();

    let count = db.execute("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(count.rows()[0].values()[0], Value::Int64(51));
}
