//! Trigram runtime indexes must materialize lazily on first use after a cold
//! reopen and stay cached for subsequent queries (DDB-111).
//!
//! The regression: after `DDB-103` stopped rebuilding every runtime index on
//! open, `TrigramSearch`/`ILIKE` fell back to a full table scan on every
//! execution because nothing inserted the single requested trigram runtime
//! index into the live engine runtime.

use decentdb::{Db, DbConfig, Value};
use tempfile::TempDir;

const ARTIST_ROWS: i64 = 4_000;
const RELEASE_GROUP_ROWS: i64 = 1_000;

fn cold_config() -> DbConfig {
    DbConfig::default()
}

fn tracing_config() -> DbConfig {
    let mut config = DbConfig::default();
    config.tracing.enabled = true;
    config.tracing.index_usage.enabled = true;
    config
}

fn seed(db: &Db) {
    db.execute(
        "CREATE TABLE artist (\
             id INT64 PRIMARY KEY, \
             gid TEXT NOT NULL, \
             name TEXT NOT NULL, \
             comment TEXT NOT NULL)",
    )
    .expect("create artist");
    db.execute(
        "CREATE TABLE release_group (\
             id INT64 PRIMARY KEY, \
             name TEXT NOT NULL)",
    )
    .expect("create release group");

    // Unrelated indexes that must stay unmaterialized when an ILIKE query
    // needs only the trigram index.
    db.execute("CREATE INDEX idx_artist_name_btree ON artist (name)")
        .expect("create artist btree index");
    db.execute("CREATE INDEX idx_artist_lower_name ON artist (LOWER(name))")
        .expect("create artist expression index");
    db.execute(
        "CREATE INDEX idx_rg_name_fts ON release_group USING fulltext (name) \
         WITH (prefix = '2,3', stopwords = 'none')",
    )
    .expect("create release group fulltext index");

    let trgm_rows = [
        (1_i64, "Radiohead"),
        (2, "RADIOHEAD Tribute"),
        (3, "radiohead cover band"),
        (4, "Radiohead Cover Brasil"),
        (5, "Fake Plastic Radiohead"),
        (6, "An Evening of Radiohead"),
        (7, "DJ Radiohead"),
    ];
    let mut insert = String::from("INSERT INTO artist (id, gid, name, comment) VALUES ");
    for row_index in 0..ARTIST_ROWS {
        if row_index > 0 {
            insert.push(',');
        }
        if let Some((id, name)) = trgm_rows.iter().find(|(id, _)| *id == row_index + 1) {
            insert.push_str(&format!("({id}, 'gid-{id}', '{name}', 'matching artist')"));
        } else {
            insert.push_str(&format!(
                "({}, 'gid-{}', 'Artist {:04}', 'filler')",
                row_index + 1,
                row_index + 1,
                row_index + 1
            ));
        }
    }
    db.execute(&insert).expect("insert artist rows");

    let mut insert = String::from("INSERT INTO release_group (id, name) VALUES ");
    for row_index in 0..RELEASE_GROUP_ROWS {
        if row_index > 0 {
            insert.push(',');
        }
        insert.push_str(&format!(
            "({}, 'Release Group {:04}')",
            row_index + 1,
            row_index + 1
        ));
    }
    db.execute(&insert).expect("insert release group rows");
    db.checkpoint_wal().expect("checkpoint seeded database");
}

fn result_ids_and_names(db: &Db, sql: &str) -> Vec<(i64, String)> {
    let result = db.execute(sql).expect("execute ILIKE query");
    result
        .rows()
        .iter()
        .map(|row| match (row.values().first(), row.values().get(2)) {
            (Some(Value::Int64(id)), Some(Value::Text(name))) => (*id, name.clone()),
            other => panic!("unexpected row shape: {other:?}"),
        })
        .collect()
}

fn index_read_count(db: &Db, index_name: &str) -> i64 {
    let result = db
        .execute("SELECT * FROM sys.index_usage")
        .expect("query sys.index_usage");
    result
        .rows()
        .iter()
        .find_map(|row| {
            let name = match row.values().get(1) {
                Some(Value::Text(name)) => name,
                _ => return None,
            };
            if !name.eq_ignore_ascii_case(index_name) {
                return None;
            }
            match row.values().get(3) {
                Some(Value::Int64(count)) => Some(*count),
                _ => None,
            }
        })
        .unwrap_or(0)
}

#[test]
fn trigram_index_is_lazily_materialized_and_cached_after_cold_reopen() {
    let dir = TempDir::new().expect("temporary directory");
    let path = dir.path().join("trigram-lazy-cache.ddb");
    let query = "SELECT id, gid, name, comment FROM artist \
                 WHERE name ILIKE '%radiohead%' ORDER BY id LIMIT 20";

    // Capture the expected results with no trigram index present, so the
    // baseline is a genuine full table scan.
    let expected = {
        let db = Db::open_or_create(&path, cold_config()).expect("create database");
        seed(&db);
        let expected = result_ids_and_names(&db, query);
        assert_eq!(expected.len(), 7, "expected seven matching artists");
        db.execute("CREATE INDEX idx_artist_name_trgm ON artist USING trigram(name)")
            .expect("create trigram index");
        db.checkpoint_wal().expect("checkpoint trigram index");
        expected
    };

    let db = Db::open(&path, tracing_config()).expect("reopen cold");
    assert_eq!(
        result_ids_and_names(&db, query),
        expected,
        "first cold trigram query must match the forced full table scan"
    );

    for run in 0..5 {
        assert_eq!(
            result_ids_and_names(&db, query),
            expected,
            "warm trigram query {run} must match the forced full table scan"
        );
    }

    assert!(
        index_read_count(&db, "idx_artist_name_trgm") >= 6,
        "each cold and warm query must read the cached trigram index"
    );
    for unrelated in [
        "idx_artist_name_btree",
        "idx_artist_lower_name",
        "idx_rg_name_fts",
    ] {
        assert_eq!(
            index_read_count(&db, unrelated),
            0,
            "unrelated index {unrelated} must not be read by trigram queries"
        );
    }
}
