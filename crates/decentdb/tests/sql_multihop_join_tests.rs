//! Predicate pushdown and multi-hop indexed join execution (DDB-98).

use decentdb::{Db, DbConfig, Value};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ROWS: i64 = 20_000;

fn query_text(db: &Db, sql: &str) -> String {
    db.execute(sql)
        .expect("query")
        .rows()
        .iter()
        .flat_map(|row| row.values().iter())
        .filter_map(|value| match value {
            Value::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn explain_text(db: &Db, sql: &str) -> String {
    query_text(db, &format!("EXPLAIN {sql}"))
}

fn seed(db: &Db) {
    db.execute_batch(
        "CREATE TABLE artist(id INTEGER PRIMARY KEY, gid TEXT);
         CREATE UNIQUE INDEX ux_artist_gid ON artist(gid);
         CREATE TABLE artist_credit_name(artist_id INT64, release_id INT64);
         CREATE INDEX ix_acn_artist ON artist_credit_name(artist_id);
         CREATE INDEX ix_acn_release ON artist_credit_name(release_id);
         CREATE TABLE release(id INTEGER PRIMARY KEY, gid TEXT, group_id INT64);
         CREATE INDEX ix_release_group ON release(group_id);
         CREATE TABLE release_meta(release_id INT64, meta TEXT);
         CREATE INDEX ix_meta_release ON release_meta(release_id);
         CREATE TABLE release_group(id INTEGER PRIMARY KEY, gid TEXT);",
    )
    .expect("create schema");

    let mut txn = db.transaction().expect("txn");
    let artist = txn.prepare("INSERT INTO artist VALUES ($1, $2)").unwrap();
    let acn = txn
        .prepare("INSERT INTO artist_credit_name VALUES ($1, $2)")
        .unwrap();
    let release = txn
        .prepare("INSERT INTO release VALUES ($1, $2, $3)")
        .unwrap();
    let meta = txn
        .prepare("INSERT INTO release_meta VALUES ($1, $2)")
        .unwrap();
    let group = txn
        .prepare("INSERT INTO release_group VALUES ($1, $2)")
        .unwrap();
    for id in 1..=ROWS {
        artist
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("artist-gid-{id}"))],
            )
            .unwrap();
        acn.execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id)])
            .unwrap();
        release
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("release-gid-{id}")),
                    Value::Int64(id),
                ],
            )
            .unwrap();
        meta.execute_in(
            &mut txn,
            &[Value::Int64(id), Value::Text(format!("meta-{id}"))],
        )
        .unwrap();
        group
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("group-gid-{id}"))],
            )
            .unwrap();
    }
    txn.commit().expect("commit");
    db.execute("ANALYZE").expect("analyze");
}

const STAR_JOIN: &str = "SELECT g.gid \
     FROM artist a \
     JOIN artist_credit_name acn ON acn.artist_id = a.id \
     JOIN release r ON r.id = acn.release_id \
     JOIN release_meta m ON m.release_id = r.id \
     JOIN release_group g ON g.id = r.group_id \
     WHERE a.gid = 'artist-gid-42'";

#[test]
fn star_join_pushes_filter_and_uses_indexed_joins_at_every_hop() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("multihop.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
    seed(&db);

    let plan = explain_text(&db, STAR_JOIN);
    assert!(
        plan.contains("IndexSeek") && plan.contains("a.gid"),
        "filter should be pushed into an IndexSeek on artist:\n{plan}"
    );
    assert!(
        !plan.contains("NestedLoopJoin"),
        "every hop should use an indexed/hash join:\n{plan}"
    );
    assert!(
        plan.matches("IndexedJoin").count() >= 4,
        "expected an IndexedJoin at every hop:\n{plan}"
    );

    let result = db.execute(STAR_JOIN).expect("join query");
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("group-gid-42".into())]
    );

    // Warm query latency (the first query may materialize deferred tables).
    let _ = db.execute(STAR_JOIN).expect("warm join");
    let started = Instant::now();
    let result = db.execute(STAR_JOIN).expect("timed join");
    std::hint::black_box(result.rows().len());
    let elapsed = started.elapsed();
    eprintln!("DDB-98 star join: {elapsed:?}");
    // Generous bound: the indexed-join shape is asserted above, and this only
    // guards against regressing to a full scan under parallel test load.
    assert!(elapsed < Duration::from_millis(250), "{elapsed:?}");
}

#[test]
fn left_join_predicate_pushdown_preserves_outer_semantics() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE left_t(id INTEGER PRIMARY KEY, gid TEXT);
         CREATE UNIQUE INDEX ux_left_gid ON left_t(gid);
         CREATE TABLE right_t(id INTEGER PRIMARY KEY, left_id INT64);
         CREATE INDEX ix_right_left ON right_t(left_id);
         INSERT INTO left_t VALUES (1, 'one'), (2, 'two'), (3, 'three');
         INSERT INTO right_t VALUES (10, 1);",
    )
    .expect("seed");

    let expected = vec![
        vec![Value::Int64(1), Value::Int64(10)],
        vec![Value::Int64(2), Value::Null],
    ];
    let result = db
        .execute(
            "SELECT l.id, r.id FROM left_t l LEFT JOIN right_t r ON r.left_id = l.id \
             WHERE l.gid = 'one' OR l.gid = 'two' ORDER BY l.id",
        )
        .expect("filtered left join");
    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn explain_uses_tracked_row_counts_and_clamps_join_cardinality() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY, v INT64);
         CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INT64);
         CREATE TABLE c(id INTEGER PRIMARY KEY, b_id INT64);
         CREATE TABLE d(id INTEGER PRIMARY KEY, c_id INT64);
         CREATE TABLE e(id INTEGER PRIMARY KEY, d_id INT64);
         CREATE TABLE f(id INTEGER PRIMARY KEY, e_id INT64);
         CREATE TABLE g(id INTEGER PRIMARY KEY, f_id INT64);
         CREATE TABLE h(id INTEGER PRIMARY KEY, g_id INT64);
         CREATE TABLE i(id INTEGER PRIMARY KEY, h_id INT64);",
    )
    .expect("schema");
    let mut txn = db.transaction().expect("txn");
    let a = txn.prepare("INSERT INTO a VALUES ($1, $2)").unwrap();
    for id in 1..=2_500 {
        a.execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id)])
            .unwrap();
    }
    txn.commit().unwrap();

    let plan = explain_text(
        &db,
        "SELECT i.id FROM a \
         JOIN b ON b.a_id = a.id JOIN c ON c.b_id = b.id JOIN d ON d.c_id = c.id \
         JOIN e ON e.d_id = d.id JOIN f ON f.e_id = e.id JOIN g ON g.f_id = f.id \
         JOIN h ON h.g_id = g.id JOIN i ON i.h_id = h.id \
         WHERE a.v = 7",
    );
    assert!(
        plan.contains("estRows=250"),
        "EXPLAIN should derive 250 rows (10% of the tracked 2,500), not the 1,000 heuristic:\n{plan}"
    );
    assert!(
        !plan.contains("u64::MAX") && !plan.contains("18446744073709551615"),
        "join cardinality overflowed:\n{plan}"
    );
}

fn seed_discography(db: &Db) {
    db.execute_batch(
        "CREATE TABLE artist(id INTEGER PRIMARY KEY, gid TEXT);
         CREATE UNIQUE INDEX ux_artist_gid ON artist(gid);
         CREATE TABLE artist_credit(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE artist_credit_name(artist INT64, artist_credit INT64);
         CREATE INDEX ix2_acn_artist ON artist_credit_name(artist);
         CREATE INDEX ix2_acn_credit ON artist_credit_name(artist_credit);
         CREATE TABLE release(id INTEGER PRIMARY KEY, name TEXT, artist_credit INT64,
                              release_group INT64, gid TEXT, status INT64, packaging INT64);
         CREATE INDEX ix2_release_credit ON release(artist_credit);
         CREATE INDEX ix2_release_group ON release(release_group);
         CREATE UNIQUE INDEX ux2_release_gid ON release(gid);
         CREATE TABLE release_group(id INTEGER PRIMARY KEY, name TEXT, primary_type INT64);
         CREATE TABLE release_group_primary_type(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE release_group_meta(id INT64 PRIMARY KEY, first_release_date TEXT);
         CREATE TABLE release_status(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE release_packaging(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE release_meta(id INT64 PRIMARY KEY, cover_art_presence TEXT);",
    )
    .expect("create discography schema");
    let mut txn = db.transaction().expect("txn");
    let artist = txn.prepare("INSERT INTO artist VALUES ($1, $2)").unwrap();
    let credit = txn
        .prepare("INSERT INTO artist_credit VALUES ($1, $2)")
        .unwrap();
    let acn = txn
        .prepare("INSERT INTO artist_credit_name VALUES ($1, $2)")
        .unwrap();
    let release = txn
        .prepare("INSERT INTO release VALUES ($1, $2, $3, $4, $5, $6, $7)")
        .unwrap();
    let group = txn
        .prepare("INSERT INTO release_group VALUES ($1, $2, $3)")
        .unwrap();
    let group_type = txn
        .prepare("INSERT INTO release_group_primary_type VALUES ($1, $2)")
        .unwrap();
    let group_meta = txn
        .prepare("INSERT INTO release_group_meta VALUES ($1, $2)")
        .unwrap();
    let status = txn
        .prepare("INSERT INTO release_status VALUES ($1, $2)")
        .unwrap();
    let packaging = txn
        .prepare("INSERT INTO release_packaging VALUES ($1, $2)")
        .unwrap();
    let meta = txn
        .prepare("INSERT INTO release_meta VALUES ($1, $2)")
        .unwrap();
    let rows = 5_000_i64;
    for id in 1..=rows {
        artist
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("artist-gid-{id}"))],
            )
            .unwrap();
        credit
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("credit-{id}"))],
            )
            .unwrap();
        acn.execute_in(&mut txn, &[Value::Int64(id), Value::Int64(id)])
            .unwrap();
    }
    group_type
        .execute_in(&mut txn, &[Value::Int64(1), Value::Text("Album".into())])
        .unwrap();
    status
        .execute_in(&mut txn, &[Value::Int64(1), Value::Text("Official".into())])
        .unwrap();
    packaging
        .execute_in(&mut txn, &[Value::Int64(1), Value::Text("Digipak".into())])
        .unwrap();
    for id in 1..=rows {
        group
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("group-{id}")),
                    Value::Int64(1),
                ],
            )
            .unwrap();
        group_meta
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("1990-01-{id:02}"))],
            )
            .unwrap();
        release
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("release-{id}")),
                    Value::Int64(id),
                    Value::Int64(id),
                    Value::Text(format!("release-gid-{id}")),
                    Value::Int64(1),
                    Value::Int64(1),
                ],
            )
            .unwrap();
        meta.execute_in(&mut txn, &[Value::Int64(id), Value::Text("front".into())])
            .unwrap();
    }
    txn.commit().expect("commit");
    db.execute("ANALYZE").expect("analyze");
}

const DISCOGRAPHY_JOIN: &str = "SELECT r.id, r.name, rg.name, rm.cover_art_presence \
     FROM artist a \
     JOIN artist_credit_name acn ON acn.artist = a.id \
     JOIN release r ON r.artist_credit = acn.artist_credit \
     JOIN release_group rg ON rg.id = r.release_group \
     LEFT JOIN release_meta rm ON rm.id = r.id \
     WHERE a.gid = 'artist-gid-42' LIMIT 25";

const DISCOGRAPHY_JOIN_REVERSED: &str = "SELECT r.id, r.name, rg.name, rm.cover_art_presence \
     FROM artist a \
     JOIN artist_credit_name acn ON a.id = acn.artist \
     JOIN release r ON acn.artist_credit = r.artist_credit \
     JOIN release_group rg ON r.release_group = rg.id \
     LEFT JOIN release_meta rm ON r.id = rm.id \
     WHERE a.gid = 'artist-gid-42' LIMIT 25";

#[test]
fn five_table_inner_and_left_join_uses_indexed_join_at_every_hop() {
    let dir = TempDir::new().expect("temp");
    let db = Db::open_or_create(dir.path().join("discography.ddb"), DbConfig::default())
        .expect("open db");
    seed_discography(&db);

    for sql in [DISCOGRAPHY_JOIN, DISCOGRAPHY_JOIN_REVERSED] {
        let plan = explain_text(&db, sql);
        assert!(
            plan.contains("IndexSeek") && plan.contains("artist_gid"),
            "artist filter should become an IndexSeek:\n{plan}"
        );
        assert!(
            !plan.contains("NestedLoopJoin"),
            "every hop (including LEFT JOIN) must be indexed:\n{plan}"
        );
        assert!(
            plan.matches("IndexedJoin").count() >= 4,
            "expected IndexedJoin at every hop:\n{plan}"
        );

        let result = db.execute(sql).expect("discography join");
        assert_eq!(result.rows().len(), 1, "{sql}");
        assert_eq!(
            result.rows()[0].values(),
            &[
                Value::Int64(42),
                Value::Text("release-42".into()),
                Value::Text("group-42".into()),
                Value::Text("front".into()),
            ]
        );
    }
}

const DISCOGRAPHY_VIEW: &str = "CREATE VIEW v_release_overview AS \
     SELECT r.gid AS release_gid, r.name AS release_name, ac.name AS credit_name, \
            rg.name AS release_group_name, rgt.name AS group_type_name, \
            rst.name AS status_name, rp.name AS packaging_name, \
            rm.cover_art_presence AS cover_art_presence, rgm.first_release_date AS first_date \
     FROM release r \
     JOIN artist_credit ac ON ac.id = r.artist_credit \
     JOIN release_group rg ON rg.id = r.release_group \
     JOIN release_group_primary_type rgt ON rgt.id = rg.primary_type \
     LEFT JOIN release_status rst ON rst.id = r.status \
     LEFT JOIN release_packaging rp ON rp.id = r.packaging \
     LEFT JOIN release_meta rm ON rm.id = r.id \
     LEFT JOIN release_group_meta rgm ON rgm.id = rg.id";

#[test]
fn expanded_view_pushes_aliased_predicate_into_indexed_join_tree() {
    let dir = TempDir::new().expect("temp");
    let db = Db::open_or_create(dir.path().join("view_overview.ddb"), DbConfig::default())
        .expect("open db");
    seed_discography(&db);
    db.execute(DISCOGRAPHY_VIEW).expect("create view");

    let sql = "SELECT release_gid, release_name, credit_name, release_group_name, \
                      group_type_name, status_name, packaging_name, cover_art_presence, first_date \
               FROM v_release_overview WHERE release_gid = 'release-gid-42'";
    let plan = explain_text(&db, sql);
    assert!(
        plan.contains("ExpandedView") && plan.contains("pushedFilter=true"),
        "outer predicate must be pushed through the view:\n{plan}"
    );
    assert!(
        plan.contains("IndexSeek(release") || plan.contains("index=ux2_release_gid"),
        "view predicate must become an IndexSeek on release.gid:\n{plan}"
    );
    assert!(
        !plan.contains("NestedLoopJoin"),
        "expanded view hops must be indexed:\n{plan}"
    );

    let result = db.execute(sql).expect("view lookup");
    assert_eq!(result.rows().len(), 1, "{sql}");
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("release-gid-42".into()),
            Value::Text("release-42".into()),
            Value::Text("credit-42".into()),
            Value::Text("group-42".into()),
            Value::Text("Album".into()),
            Value::Text("Official".into()),
            Value::Text("Digipak".into()),
            Value::Text("front".into()),
            Value::Text("1990-01-42".into()),
        ]
    );
}

#[test]
fn explain_uses_persisted_row_counts_without_analyze() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("rowcounts.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute("CREATE TABLE events(id INTEGER PRIMARY KEY, payload TEXT)")
            .expect("create");
        let mut txn = db.transaction().expect("txn");
        let insert = txn
            .prepare("INSERT INTO events VALUES ($1, $2)")
            .expect("prepare");
        for id in 1..=5_000_i64 {
            insert
                .execute_in(
                    &mut txn,
                    &[Value::Int64(id), Value::Text(format!("payload-{id}"))],
                )
                .expect("insert");
        }
        txn.commit().expect("commit");
        db.checkpoint().expect("checkpoint");
    }
    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen");
    let plan = explain_text(&db, "SELECT * FROM events");
    assert!(
        plan.contains("TableScan(table=events, estRows=5000,"),
        "EXPLAIN should use the persisted row count, not 1000:\n{plan}"
    );
    assert!(
        !plan.contains("estRows=1000,"),
        "EXPLAIN fell back to the hardcoded estimate:\n{plan}"
    );
}

fn seed_join_order_fixture(db: &Db) {
    db.execute_batch(
        "CREATE TABLE release_group(id INT64, name TEXT);
         CREATE UNIQUE INDEX ux_rg_id ON release_group(id);
         CREATE TABLE release(id INT64, name TEXT, gid TEXT, release_group INT64);
         CREATE UNIQUE INDEX ux_release_gid ON release(gid);
         CREATE INDEX ix_release_rg ON release(release_group);
         CREATE TABLE release_meta(id INT64, cover_art_presence TEXT);
         CREATE UNIQUE INDEX ux_meta_id ON release_meta(id);",
    )
    .expect("create join-order schema");
    let mut txn = db.transaction().expect("txn");
    let group = txn
        .prepare("INSERT INTO release_group VALUES ($1, $2)")
        .unwrap();
    let release = txn
        .prepare("INSERT INTO release VALUES ($1, $2, $3, $4)")
        .unwrap();
    let meta = txn
        .prepare("INSERT INTO release_meta VALUES ($1, $2)")
        .unwrap();
    for id in 1..=5_000_i64 {
        group
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("group-{id}"))],
            )
            .unwrap();
        release
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("release-{id}")),
                    Value::Text(format!("release-gid-{id}")),
                    Value::Int64(id),
                ],
            )
            .unwrap();
        meta.execute_in(&mut txn, &[Value::Int64(id), Value::Text("front".into())])
            .unwrap();
    }
    txn.commit().expect("commit");
    db.execute("ANALYZE").expect("analyze");
}

#[test]
fn unique_index_equality_estimate_is_one_row() {
    let dir = TempDir::new().expect("temp");
    let db = Db::open_or_create(dir.path().join("unique_estimate.ddb"), DbConfig::default())
        .expect("open db");
    seed_join_order_fixture(&db);

    let plan = explain_text(&db, "SELECT * FROM release WHERE gid = 'release-gid-42'");
    assert!(
        plan.contains("IndexSeek(table=release, index=ux_release_gid")
            && plan.contains("estRows=1,"),
        "a unique-index equality must estimate exactly one row:\n{plan}"
    );
}

#[test]
fn selective_unique_seek_drives_inner_join_and_probes_indexed_table() {
    let dir = TempDir::new().expect("temp");
    let db = Db::open_or_create(dir.path().join("driver_order.ddb"), DbConfig::default())
        .expect("open db");
    seed_join_order_fixture(&db);

    let sql = "SELECT rg.name FROM release_group rg \
               JOIN release r ON rg.id = r.release_group \
               WHERE r.gid = 'release-gid-42'";
    let plan = explain_text(&db, sql);
    assert!(
        plan.contains("IndexSeek(table=release, index=ux_release_gid")
            && plan.contains("estRows=1,"),
        "unique filter should become a one-row IndexSeek:\n{plan}"
    );
    assert!(
        plan.contains("IndexedJoin(kind=Inner, index=ux_rg_id"),
        "the indexed side must be probed from the unique seek:\n{plan}"
    );
    assert!(
        !plan.contains("IndexedJoin(kind=Inner, index=ix_release_rg"),
        "the multi-million-row table must not drive the join:\n{plan}"
    );
    let seek = plan.find("IndexSeek(table=release").expect("seek line");
    let scan = plan
        .find("TableScan(table=release_group")
        .expect("release_group scan line");
    assert!(
        seek < scan,
        "the selective IndexSeek must be the outer (left) input:\n{plan}"
    );

    let result = db.execute(sql).expect("driven join");
    assert_eq!(result.rows()[0].values(), &[Value::Text("group-42".into())]);
}

#[test]
fn expanded_view_uses_unique_seek_as_driving_side() {
    let dir = TempDir::new().expect("temp");
    let db = Db::open_or_create(dir.path().join("view_order.ddb"), DbConfig::default())
        .expect("open db");
    seed_join_order_fixture(&db);
    db.execute(
        "CREATE VIEW v_release AS \
         SELECT r.gid AS release_gid, r.name AS release_name, \
                rg.name AS group_name, m.cover_art_presence \
         FROM release r \
         JOIN release_group rg ON rg.id = r.release_group \
         LEFT JOIN release_meta m ON m.id = r.id",
    )
    .expect("create view");

    let sql = "SELECT release_gid, release_name, group_name, cover_art_presence \
               FROM v_release WHERE release_gid = 'release-gid-42'";
    let plan = explain_text(&db, sql);
    assert!(
        plan.contains("ExpandedView") && plan.contains("pushedFilter=true"),
        "outer predicate must be pushed through the view:\n{plan}"
    );
    assert!(
        plan.contains("IndexSeek(table=release, index=ux_release_gid")
            && plan.contains("estRows=1,"),
        "unique filter should become a one-row IndexSeek:\n{plan}"
    );
    assert!(
        plan.contains("IndexedJoin(kind=Inner, index=ux_rg_id"),
        "the expanded view must probe release_group from the unique seek:\n{plan}"
    );
    let seek = plan.find("IndexSeek(table=release").expect("seek line");
    let scan = plan
        .find("TableScan(table=release_group")
        .expect("release_group scan line");
    assert!(
        seek < scan,
        "the selective IndexSeek must be the outer (left) input:\n{plan}"
    );

    let result = db.execute(sql).expect("view lookup");
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("release-gid-42".into()),
            Value::Text("release-42".into()),
            Value::Text("group-42".into()),
            Value::Text("front".into()),
        ]
    );
}

#[test]
fn persisted_join_fast_path_handles_unindexed_left_join_lookup_tables() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("persisted_view.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute_batch(
            "CREATE TABLE release(id INT64, gid TEXT, name TEXT, release_group INT64,
                                  artist_credit INT64, status INT64);
             CREATE TABLE release_group(id INT64, name TEXT);
             CREATE TABLE artist_credit(id INT64, name TEXT);
             CREATE TABLE release_status(id INT64, name TEXT);
             CREATE TABLE release_meta(id INT64, cover_art_presence TEXT);",
        )
        .expect("schema");
        let mut txn = db.transaction().expect("txn");
        let release = txn
            .prepare("INSERT INTO release VALUES ($1, $2, $3, $4, $5, $6)")
            .unwrap();
        let group = txn
            .prepare("INSERT INTO release_group VALUES ($1, $2)")
            .unwrap();
        let credit = txn
            .prepare("INSERT INTO artist_credit VALUES ($1, $2)")
            .unwrap();
        let status = txn
            .prepare("INSERT INTO release_status VALUES ($1, $2)")
            .unwrap();
        let meta = txn
            .prepare("INSERT INTO release_meta VALUES ($1, $2)")
            .unwrap();
        for id in 1..=5_000_i64 {
            group
                .execute_in(
                    &mut txn,
                    &[Value::Int64(id), Value::Text(format!("group-{id}"))],
                )
                .unwrap();
            credit
                .execute_in(
                    &mut txn,
                    &[Value::Int64(id), Value::Text(format!("credit-{id}"))],
                )
                .unwrap();
            release
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Text(format!("release-gid-{id}")),
                        Value::Text(format!("release-{id}")),
                        Value::Int64(id),
                        Value::Int64(id),
                        Value::Int64(1),
                    ],
                )
                .unwrap();
            meta.execute_in(&mut txn, &[Value::Int64(id), Value::Text("front".into())])
                .unwrap();
        }
        // A release with no matching release_meta row exercises LEFT JOIN NULL
        // padding for a persisted probe table.
        release
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(5_001),
                    Value::Text("release-gid-5001".into()),
                    Value::Text("release-5001".into()),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(1),
                ],
            )
            .unwrap();
        status
            .execute_in(&mut txn, &[Value::Int64(1), Value::Text("Official".into())])
            .unwrap();
        txn.commit().expect("commit");
        db.execute_batch(
            "CREATE UNIQUE INDEX pv_release_gid ON release(gid);
             CREATE UNIQUE INDEX pv_rg_id ON release_group(id);
             CREATE UNIQUE INDEX pv_ac_id ON artist_credit(id);
             CREATE UNIQUE INDEX pv_meta_id ON release_meta(id);",
        )
        .expect("indexes");
        db.execute(
            "CREATE VIEW pv_release AS \
             SELECT r.gid AS release_gid, r.name AS release_name, \
                    rg.name AS group_name, ac.name AS credit_name, \
                    st.name AS status_name, m.cover_art_presence \
             FROM release r \
             JOIN release_group rg ON rg.id = r.release_group \
             JOIN artist_credit ac ON ac.id = r.artist_credit \
             LEFT JOIN release_status st ON st.id = r.status \
             LEFT JOIN release_meta m ON m.id = r.id",
        )
        .expect("create view");
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen");
    let sql = "SELECT release_gid, release_name, group_name, credit_name, status_name, \
                      cover_art_presence \
               FROM pv_release WHERE release_gid = 'release-gid-42'";
    let explain = query_text(&db, &format!("EXPLAIN ANALYZE {sql}"));
    assert!(
        explain.contains("fast-path persisted_indexed_join_projection"),
        "the multi-hop view should stay on the persisted fast path:\n{explain}"
    );
    assert!(
        explain.contains("Actual Rows: 1"),
        "expected exactly one row:\n{explain}"
    );
    let result = db.execute(sql).expect("view lookup");
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("release-gid-42".into()),
            Value::Text("release-42".into()),
            Value::Text("group-42".into()),
            Value::Text("credit-42".into()),
            Value::Text("Official".into()),
            Value::Text("front".into()),
        ]
    );

    let missing = db
        .execute(
            "SELECT release_gid, cover_art_presence FROM pv_release \
             WHERE release_gid = 'release-gid-5001'",
        )
        .expect("left join lookup");
    assert_eq!(
        missing.rows()[0].values(),
        &[Value::Text("release-gid-5001".into()), Value::Null]
    );

    // The prepared read path must return the same rows as the direct path.
    let prepared = db.prepare(sql).expect("prepare view lookup");
    let prepared_rows = prepared.execute(&[]).expect("prepared view lookup");
    assert_eq!(
        prepared_rows.rows().len(),
        result.rows().len(),
        "prepared read path diverged from direct execution"
    );
    assert_eq!(prepared_rows.rows()[0].values(), result.rows()[0].values());
}

#[test]
fn persisted_join_limit_offset_and_left_join_semantics() {
    let dir = TempDir::new().expect("temp");
    let path = dir.path().join("limit_offset.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute_batch(
            "CREATE TABLE artist_credit_name(artist INT64, artist_credit INT64);
             CREATE INDEX lo_acn_artist ON artist_credit_name(artist);
             CREATE TABLE release(id INT64, name TEXT, artist_credit INT64, release_group INT64);
             CREATE INDEX lo_release_credit ON release(artist_credit);
             CREATE TABLE release_group(id INT64, name TEXT);
             CREATE UNIQUE INDEX lo_rg_id ON release_group(id);
             CREATE TABLE release_meta(id INT64, cover_art_presence TEXT);
             CREATE UNIQUE INDEX lo_meta_id ON release_meta(id);",
        )
        .expect("schema");
        let mut txn = db.transaction().expect("txn");
        let acn = txn
            .prepare("INSERT INTO artist_credit_name VALUES ($1, $2)")
            .unwrap();
        let release = txn
            .prepare("INSERT INTO release VALUES ($1, $2, $3, $4)")
            .unwrap();
        let group = txn
            .prepare("INSERT INTO release_group VALUES ($1, $2)")
            .unwrap();
        let meta = txn
            .prepare("INSERT INTO release_meta VALUES ($1, $2)")
            .unwrap();
        acn.execute_in(&mut txn, &[Value::Int64(1), Value::Int64(1)])
            .unwrap();
        for id in 1..=120_i64 {
            group
                .execute_in(
                    &mut txn,
                    &[Value::Int64(id), Value::Text(format!("group-{id}"))],
                )
                .unwrap();
            release
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Text(format!("release-{id}")),
                        Value::Int64(1),
                        Value::Int64(id),
                    ],
                )
                .unwrap();
            // Every third release has no metadata row to exercise LEFT JOIN
            // NULL padding under LIMIT/OFFSET.
            if id % 3 != 0 {
                meta.execute_in(&mut txn, &[Value::Int64(id), Value::Text("front".into())])
                    .unwrap();
            }
        }
        txn.commit().expect("commit");
        db.checkpoint_wal().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen");
    let base = "SELECT r.id, r.name, rg.name, m.cover_art_presence \
                FROM artist_credit_name acn \
                JOIN release r ON r.artist_credit = acn.artist_credit \
                JOIN release_group rg ON rg.id = r.release_group \
                LEFT JOIN release_meta m ON m.id = r.id \
                WHERE acn.artist = 1";
    let full = db.execute(base).expect("full join");
    assert_eq!(full.rows().len(), 120);
    assert!(
        full.rows().iter().any(|row| row.values()[3] == Value::Null),
        "fixture should contain a LEFT JOIN NULL row"
    );

    for (limit, offset) in [(5_i64, 0_i64), (5, 3), (1, 119), (0, 0), (7, 50)] {
        let sql = format!("{base} LIMIT {limit} OFFSET {offset}");
        let limited = db.execute(&sql).expect("limited join");
        let expected = if limit == 0 {
            Vec::new()
        } else {
            full.rows()
                .iter()
                .skip(offset as usize)
                .take(limit as usize)
                .map(|row| row.values().to_vec())
                .collect::<Vec<_>>()
        };
        let actual = limited
            .rows()
            .iter()
            .map(|row| row.values().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "{sql}");
    }
}
