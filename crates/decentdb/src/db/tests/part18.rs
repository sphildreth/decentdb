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
