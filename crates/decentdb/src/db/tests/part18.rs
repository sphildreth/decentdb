fn ddb125_base_config() -> DbConfig {
    DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        background_checkpoint_worker: false,
        ..DbConfig::default()
    }
}

fn ddb125_generic_config() -> DbConfig {
    DbConfig {
        disable_fast_paths: true,
        ..ddb125_base_config()
    }
}

fn ddb125_rows(db: &Db, sql: &str) -> Vec<Vec<Value>> {
    db.execute(sql)
        .expect("execute query")
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn ddb125_seed_ordered(db: &Db) {
    db.execute(
        "CREATE TABLE metrics (
            id INT64 PRIMARY KEY,
            rating FLOAT64,
            released TEXT,
            title TEXT,
            score INT64
        )",
    )
    .expect("create metrics");
    for id in 1..=40 {
        let rating = match id {
            1..=20 => Value::Float64(9.0),
            21..=25 => Value::Null,
            26..=30 => Value::Float64(10.0),
            _ => Value::Float64(5.0),
        };
        let released = if id <= 30 { "2021-01-01" } else { "2019-01-01" };
        db.execute(&format!(
            "INSERT INTO metrics VALUES ({id}, {}, '{released}', 'title {id}', {})",
            match rating {
                Value::Float64(value) => value.to_string(),
                _ => "NULL".to_string(),
            },
            id * 2
        ))
        .expect("insert metric");
    }
    db.execute("CREATE INDEX metrics_released_idx ON metrics (released)")
        .expect("create released index");
    db.execute("CREATE INDEX metrics_rating_idx ON metrics (rating)")
        .expect("create rating index");
}

#[test]
fn ordered_limit_topk_matches_generic_for_ties_nulls_offset_and_empty_ranges() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("ddb125-fast.ddb");
    let generic_path = tempdir.path().join("ddb125-generic.ddb");
    let fast = Db::create(&fast_path, ddb125_base_config()).expect("create fast db");
    let generic = Db::create(&generic_path, ddb125_generic_config()).expect("create generic db");
    ddb125_seed_ordered(&fast);
    ddb125_seed_ordered(&generic);

    let queries = [
        "SELECT id, rating, released FROM metrics WHERE released >= '2020-01-01' \
         ORDER BY rating DESC, id ASC LIMIT 5",
        "SELECT id, rating, released FROM metrics WHERE released >= '2020-01-01' \
         ORDER BY rating DESC, id ASC LIMIT 5 OFFSET 3",
        "SELECT id, rating, released FROM metrics WHERE released >= '2020-01-01' \
         ORDER BY rating ASC, id DESC LIMIT 7",
        "SELECT id, rating FROM metrics WHERE released >= '2099-01-01' \
         ORDER BY rating DESC, id ASC LIMIT 5",
        "SELECT id, rating FROM metrics WHERE released >= '2020-01-01' \
         ORDER BY rating DESC, id ASC LIMIT 0",
        "SELECT id, rating FROM metrics WHERE released >= '2020-01-01' \
         ORDER BY rating DESC, id ASC",
        "SELECT id, rating FROM metrics WHERE released >= '2021-01-01' \
         AND released < '2019-01-01' ORDER BY rating DESC, id ASC LIMIT 5",
        "SELECT id, rating FROM metrics WHERE score >= 0 \
         ORDER BY rating DESC, id ASC LIMIT 4",
        "SELECT id, rating FROM metrics WHERE score >= 0 \
         ORDER BY rating ASC, id ASC LIMIT 6 OFFSET 2",
    ];
    for sql in queries {
        crate::exec::begin_execution_path_capture();
        let fast_rows = ddb125_rows(&fast, sql);
        let path = crate::exec::take_execution_path();
        crate::exec::end_execution_path_capture();
        assert_eq!(
            path.as_deref(),
            Some("fast-path simple_filtered_projection"),
            "unexpected execution path for {sql}"
        );
        let generic_rows = ddb125_rows(&generic, sql);
        assert_eq!(fast_rows, generic_rows, "row mismatch for {sql}");
    }
}

fn ddb125_seed_grouped(db: &Db) {
    db.execute("CREATE TABLE genres (id INT64 PRIMARY KEY, name TEXT)")
        .expect("create genres");
    db.execute("CREATE TABLE movies (id INT64 PRIMARY KEY, rating FLOAT64)")
        .expect("create movies");
    db.execute(
        "CREATE TABLE movie_genres (
            movie_id INT64 NOT NULL,
            genre_id INT64 NOT NULL,
            PRIMARY KEY (movie_id, genre_id)
        )",
    )
    .expect("create movie_genres");
    db.execute("INSERT INTO genres VALUES (1, 'Action'), (2, 'Comedy'), (3, 'Empty')")
        .expect("insert genres");
    for id in 1..=60 {
        let rating = if id % 7 == 0 {
            "NULL".to_string()
        } else {
            format!("{:.1}", 1.0 + f64::from(id % 9))
        };
        db.execute(&format!("INSERT INTO movies VALUES ({id}, {rating})"))
            .expect("insert movie");
        let genre_id = if id % 3 == 0 { 2 } else { 1 };
        db.execute(&format!(
            "INSERT INTO movie_genres VALUES ({id}, {genre_id})"
        ))
        .expect("insert movie genre");
    }
    db.execute("CREATE INDEX mg_genre_idx ON movie_genres (genre_id)")
        .expect("create genre index");
    db.execute("CREATE INDEX movies_rating_idx ON movies (rating)")
        .expect("create rating index");
}

#[test]
fn three_table_grouped_aggregate_matches_generic() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("ddb125-group-fast.ddb");
    let generic_path = tempdir.path().join("ddb125-group-generic.ddb");
    let fast = Db::create(&fast_path, ddb125_base_config()).expect("create fast db");
    let generic = Db::create(&generic_path, ddb125_generic_config()).expect("create generic db");
    ddb125_seed_grouped(&fast);
    ddb125_seed_grouped(&generic);

    let queries = [
        "SELECT g.name, COUNT(*) AS movie_count, AVG(m.rating) AS avg_rating \
         FROM genres g \
         JOIN movie_genres mg ON mg.genre_id = g.id \
         JOIN movies m ON m.id = mg.movie_id \
         GROUP BY g.name ORDER BY movie_count DESC, g.name",
        "SELECT g.name, COUNT(*) AS movie_count, AVG(m.rating) AS avg_rating \
         FROM genres g \
         JOIN movie_genres mg ON mg.genre_id = g.id \
         JOIN movies m ON m.id = mg.movie_id \
         GROUP BY g.name ORDER BY movie_count DESC, g.name LIMIT 1 OFFSET 1",
    ];
    for sql in queries {
        crate::exec::begin_execution_path_capture();
        let fast_rows = ddb125_rows(&fast, sql);
        let path = crate::exec::take_execution_path();
        crate::exec::end_execution_path_capture();
        assert_eq!(
            path.as_deref(),
            Some("fast-path three_table_join_grouped_aggregate"),
            "unexpected execution path for {sql}"
        );
        let generic_rows = ddb125_rows(&generic, sql);
        assert_eq!(fast_rows, generic_rows, "row mismatch for {sql}");
    }
}

#[test]
fn in_place_autocommit_upsert_insert_update_noop_and_constraint_rollback() {
    let tempdir = TempDir::new().expect("tempdir");
    let db_path = tempdir.path().join("ddb128-upsert.ddb");
    let db = Db::create(&db_path, ddb125_base_config()).expect("create db");
    db.execute("CREATE TABLE genres (id INT64 PRIMARY KEY, name TEXT NOT NULL UNIQUE)")
        .expect("create table");
    db.execute("CREATE TABLE other (id INT64 PRIMARY KEY, note TEXT)")
        .expect("create unrelated table");
    db.execute("INSERT INTO other VALUES (1, 'stay-deferred')")
        .expect("seed other");
    drop(db);

    let db = Db::open(&db_path, ddb125_base_config()).expect("reopen");
    // No-conflict autocommit insert via in-place UPSERT
    db.execute(
        "INSERT INTO genres (id, name) VALUES (1, 'Action') \
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
    )
    .expect("insert 1");
    db.execute(
        "INSERT INTO genres (id, name) VALUES (2, 'Drama') \
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
    )
    .expect("insert 2");
    // Conflict no-op (exact same values)
    db.execute(
        "INSERT INTO genres (id, name) VALUES (1, 'Action') \
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
    )
    .expect("noop upsert");
    // Conflict update
    db.execute(
        "INSERT INTO genres (id, name) VALUES (1, 'Action-Updated') \
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
    )
    .expect("update upsert");
    // Conflict UNIQUE constraint violation rolls back cleanly without corrupting state
    assert!(
        db.execute(
            "INSERT INTO genres (id, name) VALUES (2, 'Action-Updated') \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
        )
        .is_err()
    );
    assert_eq!(
        ddb125_rows(&db, "SELECT id, name FROM genres ORDER BY id"),
        vec![
            vec![Value::Int64(1), Value::Text("Action-Updated".to_string())],
            vec![Value::Int64(2), Value::Text("Drama".to_string())],
        ]
    );
}

#[test]
fn recursive_cte_integer_series_fast_path_in_deferred_mode() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast = Db::create(tempdir.path().join("rcte-fast.ddb"), ddb125_base_config())
        .expect("create fast");
    let generic = Db::create(tempdir.path().join("rcte-gen.ddb"), ddb125_generic_config())
        .expect("create generic");

    fast.execute("CREATE TABLE seed (id INT64 PRIMARY KEY)")
        .expect("create seed");
    fast.execute("INSERT INTO seed VALUES (1)").expect("insert");
    drop(fast);
    let fast = Db::open(tempdir.path().join("rcte-fast.ddb"), ddb125_base_config())
        .expect("reopen fast");

    let fast_queries = [
        "WITH RECURSIVE series(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM series WHERE n < 100) SELECT n FROM series",
        "WITH RECURSIVE series(n) AS (SELECT 2 UNION ALL SELECT n + 3 FROM series WHERE n < 20) SELECT n FROM series",
        "WITH RECURSIVE series(n) AS (SELECT 5 UNION ALL SELECT n + 1 FROM series WHERE n < 5) SELECT n FROM series",
    ];
    for sql in fast_queries {
        crate::exec::begin_execution_path_capture();
        let fast_rows = ddb125_rows(&fast, sql);
        let path = crate::exec::take_execution_path();
        crate::exec::end_execution_path_capture();
        assert_eq!(
            path.as_deref(),
            Some("fast-path simple_integer_series"),
            "expected simple_integer_series fast path for {sql}"
        );
        let generic_rows = ddb125_rows(&generic, sql);
        assert_eq!(fast_rows, generic_rows, "mismatch for {sql}");
    }
    let fallback_sql = "WITH RECURSIVE series(n) AS (SELECT 10 UNION ALL SELECT n + 1 FROM series WHERE n < 5) SELECT n FROM series";
    assert_eq!(
        ddb125_rows(&fast, fallback_sql),
        ddb125_rows(&generic, fallback_sql)
    );
}

#[test]
fn substring_like_projected_scan_and_trigram_parity() {
    let tempdir = TempDir::new().expect("tempdir");
    let scan_path = tempdir.path().join("like-scan.ddb");
    let trigram_path = tempdir.path().join("like-trgm.ddb");
    let generic_path = tempdir.path().join("like-gen.ddb");

    let scan_db = Db::create(&scan_path, ddb125_base_config()).expect("create scan db");
    let trigram_db = Db::create(&trigram_path, ddb125_base_config()).expect("create trigram db");
    let generic_db =
        Db::create(&generic_path, ddb125_generic_config()).expect("create generic db");

    let ddl = "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL, overview TEXT NOT NULL, rating FLOAT64)";
    for db in [&scan_db, &trigram_db, &generic_db] {
        db.execute(ddl).expect("create movies");
        db.execute("BEGIN").expect("begin");
        for id in 1..=250_i64 {
            let title = if id % 17 == 0 {
                format!("The Shadow Movie {id}")
            } else {
                format!("Regular Title {id}")
            };
            let overview = "x".repeat(if id % 17 == 0 { 1200 } else { 128 });
            db.execute_with_params(
                "INSERT INTO movies VALUES ($1, $2, $3, $4)",
                &[
                    Value::Int64(id),
                    Value::Text(title),
                    Value::Text(overview),
                    Value::Float64(id as f64 * 0.1),
                ],
            )
            .expect("insert movie");
        }
        db.execute("COMMIT").expect("commit");
    }
    trigram_db
        .execute("CREATE INDEX idx_movies_title_trgm ON movies USING trigram (title)")
        .expect("create trigram index");
    drop(trigram_db);
    let trigram_db = Db::open(&trigram_path, ddb125_base_config()).expect("reopen trigram db");

    let sql = "SELECT id, title FROM movies WHERE title LIKE '%Shadow%'";
    let mut scan_rows = ddb125_rows(&scan_db, sql);
    let mut trigram_rows = ddb125_rows(&trigram_db, sql);
    let mut generic_rows = ddb125_rows(&generic_db, sql);
    scan_rows.sort_by_key(|row| match &row[0] {
        Value::Int64(id) => *id,
        _ => 0,
    });
    trigram_rows.sort_by_key(|row| match &row[0] {
        Value::Int64(id) => *id,
        _ => 0,
    });
    generic_rows.sort_by_key(|row| match &row[0] {
        Value::Int64(id) => *id,
        _ => 0,
    });
    assert_eq!(scan_rows.len(), 14);
    assert_eq!(scan_rows, generic_rows);
    assert_eq!(trigram_rows, generic_rows);
}

#[test]
fn two_table_join_unindexed_equality_filter_and_cte_parity() {
    let tempdir = TempDir::new().expect("tempdir");
    let fast = Db::create(tempdir.path().join("join-fast.ddb"), ddb125_base_config())
        .expect("create fast");
    let generic = Db::create(tempdir.path().join("join-gen.ddb"), ddb125_generic_config())
        .expect("create generic");

    for db in [&fast, &generic] {
        db.execute(
            "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT NOT NULL, overview TEXT NOT NULL, rating FLOAT64 NOT NULL)",
        )
        .expect("create movies");
        db.execute(
            "CREATE TABLE roles (id INT64 PRIMARY KEY, movie_id INT64 NOT NULL, person_id INT64 NOT NULL, job TEXT NOT NULL)",
        )
        .expect("create roles");
        db.execute("BEGIN").expect("begin");
        for m in 1..=50_i64 {
            db.execute_with_params(
                "INSERT INTO movies VALUES ($1, $2, $3, $4)",
                &[
                    Value::Int64(m),
                    Value::Text(format!("Film {m}")),
                    Value::Text("unused overview text".to_string()),
                    Value::Float64(5.0 + (m % 5) as f64),
                ],
            )
            .expect("insert movie");
            for slot in 0..4_i64 {
                let role_id = (m - 1) * 4 + slot + 1;
                let job = if slot == 0 { "Director" } else { "Actor" };
                let person_id = (m % 10) + 1;
                db.execute_with_params(
                    "INSERT INTO roles VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Int64(role_id),
                        Value::Int64(m),
                        Value::Int64(person_id),
                        Value::Text(job.to_string()),
                    ],
                )
                .expect("insert role");
            }
        }
        db.execute("COMMIT").expect("commit");
    }

    let standalone_sql = "SELECT r.person_id, r.movie_id, m.title, m.rating \
        FROM roles r JOIN movies m ON m.id = r.movie_id \
        WHERE r.job = 'Director' ORDER BY r.movie_id";
    let cte_sql = "WITH directed AS ( \
            SELECT r.person_id, r.movie_id, m.title, m.rating \
            FROM roles r JOIN movies m ON m.id = r.movie_id \
            WHERE r.job = 'Director' \
        ), \
        top_dirs AS ( \
            SELECT person_id, COUNT(*) AS films, AVG(rating) AS avg_rating \
            FROM directed GROUP BY person_id HAVING COUNT(*) >= 2 \
        ) \
        SELECT d.person_id, d.films, d.avg_rating, STRING_AGG(dir.title, ', ') AS titles \
        FROM top_dirs d JOIN directed dir ON dir.person_id = d.person_id \
        GROUP BY d.person_id, d.films, d.avg_rating \
        ORDER BY d.person_id";

    assert_eq!(ddb125_rows(&fast, standalone_sql), ddb125_rows(&generic, standalone_sql));
    assert_eq!(ddb125_rows(&fast, cte_sql), ddb125_rows(&generic, cte_sql));
}

#[test]
fn checkpoint_compaction_retains_persistent_pk_index_and_rows() {
    let tempdir = TempDir::new().expect("tempdir");
    let db_path = tempdir.path().join("ckpt-pk.ddb");
    let config = DbConfig {
        persistent_pk_index: true,
        ..ddb125_base_config()
    };
    let db = Db::create(&db_path, config.clone()).expect("create db");
    db.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT NOT NULL)")
        .expect("create items");
    db.execute("BEGIN").expect("begin");
    for id in 1..=200_i64 {
        db.execute_with_params(
            "INSERT INTO items VALUES ($1, $2)",
            &[Value::Int64(id), Value::Text(format!("item-{id}"))],
        )
        .expect("insert");
    }
    db.execute("COMMIT").expect("commit");
    db.execute("UPDATE items SET name = 'updated' WHERE id <= 50")
        .expect("update");
    db.execute("DELETE FROM items WHERE id BETWEEN 151 AND 180")
        .expect("delete");
    db.checkpoint().expect("checkpoint compaction");
    drop(db);

    let reopened = Db::open(&db_path, config).expect("reopen");
    assert_eq!(
        ddb125_rows(&reopened, "SELECT COUNT(*) FROM items"),
        vec![vec![Value::Int64(170)]]
    );
    assert_eq!(
        ddb125_rows(&reopened, "SELECT name FROM items WHERE id = 25"),
        vec![vec![Value::Text("updated".to_string())]]
    );
    assert!(ddb125_rows(&reopened, "SELECT name FROM items WHERE id = 160").is_empty());
    assert_eq!(
        ddb125_rows(&reopened, "SELECT name FROM items WHERE id = 195"),
        vec![vec![Value::Text("item-195".to_string())]]
    );
}

fn ddb_ordered_filter_insert_rows(db: &Db) {
    db.execute(
        "CREATE TABLE ordered_filter (
            id INT64 PRIMARY KEY,
            filter_col INT64 NOT NULL,
            order_col INT64 NOT NULL,
            payload TEXT NOT NULL
        )",
    )
    .expect("create ordered_filter");
    let payload = "x".repeat(1024);
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO ordered_filter VALUES ($1, $2, $3, $4)")
        .expect("prepare insert");
    for id in 1..=300_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(id % 100),
                    Value::Int64(id % 7),
                    Value::Text(payload.clone()),
                ],
            )
            .expect("insert ordered_filter row");
    }
    txn.commit().expect("commit ordered_filter rows");
}

fn ddb_ordered_filter_prepare_db(path: &std::path::Path, config: DbConfig) {
    {
        let db = Db::create(path, config.clone()).expect("create ordered_filter db");
        ddb_ordered_filter_insert_rows(&db);
        db.checkpoint().expect("checkpoint ordered_filter rows");
    }
    {
        let db = Db::open_or_create(path, config).expect("reopen for ordered_filter indexes");
        db.execute("CREATE INDEX ordered_filter_filter_idx ON ordered_filter(filter_col)")
            .expect("create filter index");
        db.execute("CREATE INDEX ordered_filter_order_idx ON ordered_filter(order_col)")
            .expect("create order index");
        db.checkpoint().expect("checkpoint ordered_filter indexes");
    }
}

fn ddb_ordered_filter_expected_rows(
    min_filter: i64,
    descending: bool,
    limit: usize,
    offset: usize,
) -> Vec<Vec<Value>> {
    let mut rows: Vec<(i64, i64, i64)> = (1..=300_i64)
        .filter(|id| id % 100 >= min_filter)
        .map(|id| (id, id % 7, id % 100))
        .collect();
    rows.sort_by(|left, right| {
        let order = if descending {
            right.1.cmp(&left.1)
        } else {
            left.1.cmp(&right.1)
        };
        order.then_with(|| left.0.cmp(&right.0))
    });
    rows.into_iter()
        .skip(offset)
        .take(limit)
        .map(|(id, order_col, filter_col)| {
            vec![
                Value::Int64(id),
                Value::Int64(order_col),
                Value::Int64(filter_col),
            ]
        })
        .collect()
}

#[test]
fn persisted_ordered_filter_scan_matches_generic_and_uses_native_index() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("ordered-filter-fast.ddb");
    let generic_path = tempdir.path().join("ordered-filter-generic.ddb");
    let fast_config = ddb125_base_config();
    let generic_config = ddb125_generic_config();
    ddb_ordered_filter_prepare_db(&fast_path, fast_config.clone());
    ddb_ordered_filter_prepare_db(&generic_path, generic_config.clone());
    let fast = Db::open_or_create(&fast_path, fast_config).expect("reopen ordered_filter fast");
    let generic =
        Db::open_or_create(&generic_path, generic_config).expect("reopen ordered_filter generic");

    let ordered_queries = [
        (
            "SELECT id, order_col, filter_col FROM ordered_filter \
             WHERE filter_col >= 25 ORDER BY order_col DESC, id ASC LIMIT 10",
            true,
            10usize,
            0usize,
        ),
        (
            "SELECT id, order_col, filter_col FROM ordered_filter \
             WHERE filter_col >= 25 ORDER BY order_col ASC, id ASC LIMIT 8 OFFSET 5",
            false,
            8usize,
            5usize,
        ),
    ];
    for (sql, descending, limit, offset) in ordered_queries {
        crate::exec::reset_persisted_ordered_filter_scan_count();
        crate::exec::begin_execution_path_capture();
        let fast_rows = ddb125_rows(&fast, sql);
        let path = crate::exec::take_execution_path();
        crate::exec::end_execution_path_capture();
        assert_eq!(
            path.as_deref(),
            Some("fast-path persisted_secondary_index_snapshot"),
            "unexpected execution path for {sql}"
        );
        assert_eq!(
            crate::exec::persisted_ordered_filter_scan_count(),
            1,
            "ordered persisted scan was not selected for {sql}"
        );
        assert_eq!(
            fast_rows,
            ddb_ordered_filter_expected_rows(25, descending, limit, offset),
            "unexpected ordered rows for {sql}"
        );
        let generic_rows = ddb125_rows(&generic, sql);
        assert_eq!(fast_rows, generic_rows, "row mismatch for {sql}");
    }

    // A highly selective filter should take the existing filter-index path;
    // it must still produce the same result as the generic executor.
    crate::exec::reset_persisted_ordered_filter_scan_count();
    let selective =
        "SELECT id, order_col, filter_col FROM ordered_filter WHERE filter_col >= 98 \
         ORDER BY order_col DESC, id ASC LIMIT 5";
    let fast_selective = ddb125_rows(&fast, selective);
    assert_eq!(crate::exec::persisted_ordered_filter_scan_count(), 0);
    assert_eq!(fast_selective, ddb125_rows(&generic, selective));
}

fn ddb_ordered_filter_text_expected_rows(
    min_filter: i64,
    descending: bool,
    limit: usize,
    offset: usize,
) -> Vec<Vec<Value>> {
    let mut rows: Vec<(i64, f64, i64)> = (1..=300_i64)
        .filter(|id| id % 100 >= min_filter)
        .map(|id| (id, (id % 7) as f64, id % 100))
        .collect();
    rows.sort_by(|left, right| {
        let order = if descending {
            right.1.total_cmp(&left.1)
        } else {
            left.1.total_cmp(&right.1)
        };
        order.then_with(|| left.0.cmp(&right.0))
    });
    rows.into_iter()
        .skip(offset)
        .take(limit)
        .map(|(id, order_col, filter_col)| {
            vec![
                Value::Int64(id),
                Value::Float64(order_col),
                Value::Text(format!("f{filter_col:03}")),
            ]
        })
        .collect()
}

fn ddb_ordered_filter_mem_insert_rows(db: &Db) {
    db.execute(
        "CREATE TABLE ordered_filter_mem (
            id INT64 PRIMARY KEY,
            filter_col TEXT NOT NULL,
            order_col FLOAT64 NOT NULL
        )",
    )
    .expect("create ordered_filter_mem");
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO ordered_filter_mem VALUES ($1, $2, $3)")
        .expect("prepare insert");
    for id in 1..=300_i64 {
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("f{:03}", id % 100)),
                    Value::Float64((id % 7) as f64),
                ],
            )
            .expect("insert ordered_filter_mem row");
    }
    txn.commit().expect("commit ordered_filter_mem rows");
    db.execute(
        "CREATE INDEX ordered_filter_mem_filter_idx ON ordered_filter_mem(filter_col)",
    )
    .expect("create mem filter index");
    db.execute("CREATE INDEX ordered_filter_mem_order_idx ON ordered_filter_mem(order_col)")
        .expect("create mem order index");
}

#[test]
fn in_memory_ordered_filter_preference_matches_expected_rows() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("ordered-filter-mem-fast.ddb");
    let generic_path = tempdir.path().join("ordered-filter-mem-generic.ddb");
    let fast = Db::create(&fast_path, ddb125_base_config()).expect("create mem fast db");
    let generic = Db::create(&generic_path, ddb125_generic_config()).expect("create mem generic db");
    ddb_ordered_filter_mem_insert_rows(&fast);
    ddb_ordered_filter_mem_insert_rows(&generic);

    let sql = "SELECT id, order_col, filter_col FROM ordered_filter_mem \
               WHERE filter_col >= 'f075' ORDER BY order_col DESC, id ASC LIMIT 10";
    // Warm the load/index paths, then verify the next execution uses the
    // in-memory ordered preference rather than materializing the range hits.
    let _ = ddb125_rows(&fast, sql);
    crate::exec::reset_in_memory_ordered_filter_preference_count();
    crate::exec::begin_execution_path_capture();
    let fast_rows = ddb125_rows(&fast, sql);
    let path = crate::exec::take_execution_path();
    crate::exec::end_execution_path_capture();
    assert_eq!(path.as_deref(), Some("fast-path simple_filtered_projection"));
    assert_eq!(
        crate::exec::in_memory_ordered_filter_preference_count(),
        1,
        "in-memory ordered preference was not selected"
    );
    assert_eq!(fast_rows, ddb_ordered_filter_text_expected_rows(75, true, 10, 0));
    assert_eq!(fast_rows, ddb125_rows(&generic, sql));
}

fn ddb_left_join_aggregate_projection_seed(db: &Db) {
    db.execute(
        "CREATE TABLE agg_movies (
            id INT64 PRIMARY KEY,
            title TEXT NOT NULL,
            year INT64 NOT NULL,
            synopsis TEXT NOT NULL
        )",
    )
    .expect("create agg_movies");
    db.execute(
        "CREATE TABLE agg_reviews (
            id INT64 PRIMARY KEY,
            movie_id INT64 NOT NULL,
            score FLOAT64 NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .expect("create agg_reviews");
    let synopsis = "s".repeat(2048);
    let body = "b".repeat(1024);
    let mut txn = db.transaction().expect("begin txn");
    let parent_insert = txn
        .prepare("INSERT INTO agg_movies VALUES ($1, $2, $3, $4)")
        .expect("prepare parent insert");
    for id in 1..=100_i64 {
        let year = if id <= 50 { 2020 } else { 2021 };
        parent_insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Text(format!("Movie {id:03}")),
                    Value::Int64(year),
                    Value::Text(synopsis.clone()),
                ],
            )
            .expect("insert agg_movies row");
    }
    let child_insert = txn
        .prepare("INSERT INTO agg_reviews VALUES ($1, $2, $3, $4)")
        .expect("prepare child insert");
    for movie_id in 1..=100_i64 {
        let review_count = if movie_id <= 25 {
            1
        } else if movie_id <= 50 {
            2
        } else {
            1
        };
        let score = if movie_id <= 25 {
            7.0
        } else if movie_id <= 50 {
            9.0
        } else {
            5.0
        };
        for j in 1..=review_count {
            child_insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(movie_id * 10 + j),
                        Value::Int64(movie_id),
                        Value::Float64(score),
                        Value::Text(body.clone()),
                    ],
                )
                .expect("insert agg_reviews row");
        }
    }
    txn.commit().expect("commit agg rows");
    db.execute("CREATE INDEX agg_reviews_movie_idx ON agg_reviews(movie_id)")
        .expect("create agg_reviews movie index");
}

#[test]
fn left_join_aggregate_projection_matches_generic_and_uses_lazy_parent_projection() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("left-join-projection-fast.ddb");
    let generic_path = tempdir.path().join("left-join-projection-generic.ddb");
    let fast_config = ddb125_base_config();
    let generic_config = ddb125_generic_config();
    for (path, config) in [
        (&fast_path, fast_config.clone()),
        (&generic_path, generic_config.clone()),
    ] {
        let db = Db::create(path, config).expect("create left-join projection db");
        ddb_left_join_aggregate_projection_seed(&db);
        db.checkpoint().expect("checkpoint left-join projection db");
    }
    let fast = Db::open_or_create(&fast_path, fast_config).expect("reopen fast left-join db");
    let generic =
        Db::open_or_create(&generic_path, generic_config).expect("reopen generic left-join db");
    let sql = "SELECT m.id, m.title, m.year, m.synopsis, \
               AVG(r.score) AS avg_score, COUNT(r.id) AS review_count \
               FROM agg_movies m JOIN agg_reviews r ON r.movie_id = m.id \
               WHERE m.year = 2020 GROUP BY m.id \
               HAVING COUNT(r.id) >= 2 \
               ORDER BY avg_score DESC, m.title LIMIT 10";
    crate::exec::reset_left_join_aggregate_projection_count();
    crate::exec::begin_execution_path_capture();
    let fast_rows = ddb125_rows(&fast, sql);
    let path = crate::exec::take_execution_path();
    crate::exec::end_execution_path_capture();
    assert_eq!(path.as_deref(), Some("fast-path left_join_aggregate"));
    assert!(
        crate::exec::left_join_aggregate_projection_count() > 0,
        "left-join aggregate projection pushdown was not used"
    );
    let generic_rows = ddb125_rows(&generic, sql);
    assert_eq!(fast_rows, generic_rows);
    assert_eq!(fast_rows.len(), 10);
}

fn ddb_rolling_window_seed(db: &Db) {
    db.execute(
        "CREATE TABLE rolling_metrics (
            id INT64 PRIMARY KEY,
            rating FLOAT64,
            filler TEXT NOT NULL
        )",
    )
    .expect("create rolling_metrics");
    let filler = "x".repeat(512);
    let mut txn = db.transaction().expect("begin txn");
    let insert = txn
        .prepare("INSERT INTO rolling_metrics VALUES ($1, $2, $3)")
        .expect("prepare rolling insert");
    for id in 1..=300_i64 {
        let rating = if id == 1 || id % 7 == 0 {
            Value::Null
        } else {
            Value::Float64((id % 11) as f64)
        };
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(id), rating, Value::Text(filler.clone())],
            )
            .expect("insert rolling_metrics row");
    }
    txn.commit().expect("commit rolling rows");
}

#[test]
fn rolling_window_fast_path_matches_generic_with_nulls() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("rolling-window-fast.ddb");
    let generic_path = tempdir.path().join("rolling-window-generic.ddb");
    let fast_config = ddb125_base_config();
    let generic_config = ddb125_generic_config();
    for (path, config) in [
        (&fast_path, fast_config.clone()),
        (&generic_path, generic_config.clone()),
    ] {
        let db = Db::create(path, config).expect("create rolling window db");
        ddb_rolling_window_seed(&db);
        db.checkpoint().expect("checkpoint rolling window db");
    }
    let fast = Db::open_or_create(&fast_path, fast_config).expect("reopen fast rolling db");
    let generic =
        Db::open_or_create(&generic_path, generic_config).expect("reopen generic rolling db");
    let sql = "SELECT id, rating, \
               AVG(rating) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) \
               AS rolling \
               FROM rolling_metrics ORDER BY id";
    crate::exec::begin_execution_path_capture();
    let fast_rows = ddb125_rows(&fast, sql);
    let path = crate::exec::take_execution_path();
    crate::exec::end_execution_path_capture();
    assert_eq!(path.as_deref(), Some("fast-path simple_rolling_window"));
    let generic_rows = ddb125_rows(&generic, sql);
    assert_eq!(fast_rows, generic_rows);
    assert_eq!(fast_rows.len(), 300);
    assert_eq!(fast_rows[0][2], Value::Null);
    assert!(matches!(fast_rows[2][2], Value::Float64(_)));
}
