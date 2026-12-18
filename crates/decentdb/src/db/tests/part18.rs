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
fn prepared_literal_upsert_uses_minimal_prepare_and_executes() {
    let tempdir = TempDir::new().expect("tempdir");
    let db_path = tempdir.path().join("prepared-literal-upsert.ddb");
    let db = Db::create(&db_path, ddb125_base_config()).expect("create db");
    db.execute("CREATE TABLE genres (id INT64 PRIMARY KEY, name TEXT NOT NULL)")
        .expect("create table");
    let sql = "INSERT INTO genres (id, name) VALUES (1, 'Action') \
               ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name";
    let prepared = db.prepare(sql).expect("fast prepare upsert");
    let result = prepared.execute(&[]).expect("execute prepared upsert");
    assert_eq!(result.affected_rows(), 1);
    let prepared = db.prepare(sql).expect("fast prepare noop upsert");
    let result = prepared.execute(&[]).expect("execute prepared noop upsert");
    assert_eq!(result.affected_rows(), 1);
    assert_eq!(
        ddb125_rows(&db, "SELECT id, name FROM genres"),
        vec![vec![Value::Int64(1), Value::Text("Action".to_string())]]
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

fn ddb148_stmt_rows(
    statement: &crate::db::PreparedStatement,
    params: &[Value],
) -> Vec<Vec<Value>> {
    statement
        .execute(params)
        .expect("execute prepared query")
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn ddb148_seed_tag_cache(db: &Db) {
    db.execute(
        "CREATE TABLE cache_movies (
            id INT64 PRIMARY KEY,
            title TEXT,
            release_year INT64
        )",
    )
    .expect("create cache_movies");
    db.execute("CREATE TABLE cache_movietags (movie_id INT64, tag_id INT64)")
        .expect("create cache_movietags");
    db.execute("CREATE TABLE cache_tags (id INT64 PRIMARY KEY, name TEXT)")
        .expect("create cache_tags");
    db.execute("CREATE INDEX cache_movietags_tag ON cache_movietags (tag_id)")
        .expect("create movietags index");
    db.execute("CREATE INDEX cache_tags_name ON cache_tags (name)")
        .expect("create tags index");
    for (id, title, year) in [
        (1, "M1", 2020),
        (2, "M2", 2021),
        (3, "M3", 2022),
        (4, "M4", 2019),
    ] {
        db.execute(&format!(
            "INSERT INTO cache_movies VALUES ({id}, '{title}', {year})"
        ))
        .expect("insert cache movie");
    }
    for (id, name) in [(1, "Action"), (2, "Drama")] {
        db.execute(&format!(
            "INSERT INTO cache_tags VALUES ({id}, '{name}')"
        ))
        .expect("insert cache tag");
    }
    for (movie_id, tag_id) in [(1, 1), (2, 1), (3, 2), (4, 1)] {
        db.execute(&format!(
            "INSERT INTO cache_movietags VALUES ({movie_id}, {tag_id})"
        ))
        .expect("insert cache movietag");
    }
}

#[test]
fn prepared_tag_plan_cache_matches_generic_across_parameters_and_data_changes() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast = Db::create(
        tempdir.path().join("tag-plan-cache-fast.ddb"),
        ddb125_base_config(),
    )
    .expect("create fast tag db");
    let generic = Db::create(
        tempdir.path().join("tag-plan-cache-generic.ddb"),
        ddb125_generic_config(),
    )
    .expect("create generic tag db");
    ddb148_seed_tag_cache(&fast);
    ddb148_seed_tag_cache(&generic);

    let sql = "SELECT m.id, m.title, m.release_year \
               FROM cache_movies m \
               JOIN cache_movietags mt ON mt.movie_id = m.id \
               JOIN cache_tags t ON t.id = mt.tag_id \
               WHERE t.name = $1 \
               ORDER BY m.release_year DESC, m.id ASC \
               LIMIT $2";
    let fast_stmt = fast.prepare(sql).expect("prepare fast tag query");
    let generic_stmt = generic.prepare(sql).expect("prepare generic tag query");

    let action_two = [Value::Text("Action".to_string()), Value::Int64(2)];
    let expected = vec![
        vec![
            Value::Int64(2),
            Value::Text("M2".to_string()),
            Value::Int64(2021),
        ],
        vec![
            Value::Int64(1),
            Value::Text("M1".to_string()),
            Value::Int64(2020),
        ],
    ];
    let first = ddb148_stmt_rows(&fast_stmt, &action_two);
    assert_eq!(first, expected);
    assert_eq!(
        first,
        ddb148_stmt_rows(&generic_stmt, &action_two),
        "prepared tag fast path must match the generic executor"
    );
    assert_eq!(
        ddb148_stmt_rows(&fast_stmt, &action_two),
        expected,
        "repeated prepared tag execution must remain correct"
    );

    for db in [&fast, &generic] {
        db.execute("INSERT INTO cache_movies VALUES (5, 'M5', 2023)")
            .expect("insert fifth movie");
        db.execute("INSERT INTO cache_movietags VALUES (5, 1)")
            .expect("link fifth movie to Action");
    }
    let after_insert = ddb148_stmt_rows(&fast_stmt, &action_two);
    let expected_after_insert = vec![
        vec![
            Value::Int64(5),
            Value::Text("M5".to_string()),
            Value::Int64(2023),
        ],
        vec![
            Value::Int64(2),
            Value::Text("M2".to_string()),
            Value::Int64(2021),
        ],
    ];
    assert_eq!(after_insert, expected_after_insert);
    assert_eq!(
        after_insert,
        ddb148_stmt_rows(&generic_stmt, &action_two),
        "cached tag plan must observe committed row changes"
    );

    let action_three = [Value::Text("Action".to_string()), Value::Int64(3)];
    let action_three_rows = ddb148_stmt_rows(&fast_stmt, &action_three);
    assert_eq!(
        action_three_rows,
        vec![
            vec![
                Value::Int64(5),
                Value::Text("M5".to_string()),
                Value::Int64(2023),
            ],
            vec![
                Value::Int64(2),
                Value::Text("M2".to_string()),
                Value::Int64(2021),
            ],
            vec![
                Value::Int64(1),
                Value::Text("M1".to_string()),
                Value::Int64(2020),
            ],
        ]
    );
    assert_eq!(
        action_three_rows,
        ddb148_stmt_rows(&generic_stmt, &action_three)
    );

    let drama_one = [Value::Text("Drama".to_string()), Value::Int64(1)];
    assert_eq!(
        ddb148_stmt_rows(&fast_stmt, &drama_one),
        vec![vec![
            Value::Int64(3),
            Value::Text("M3".to_string()),
            Value::Int64(2022),
        ]]
    );
    assert_eq!(
        ddb148_stmt_rows(&fast_stmt, &drama_one),
        ddb148_stmt_rows(&generic_stmt, &drama_one)
    );
}

fn ddb148_seed_watchlist_cache(db: &Db) {
    db.execute(
        "CREATE TABLE cache_wmovies (
            id TEXT PRIMARY KEY,
            title TEXT
        )",
    )
    .expect("create cache_wmovies");
    db.execute(
        "CREATE TABLE cache_watchlist (
            id TEXT PRIMARY KEY,
            user_handle TEXT,
            movie_id TEXT,
            priority INT64
        )",
    )
    .expect("create cache_watchlist");
    db.execute(
        "CREATE TABLE cache_wreviews (
            id TEXT PRIMARY KEY,
            movie_id TEXT,
            score FLOAT64
        )",
    )
    .expect("create cache_wreviews");
    db.execute("CREATE INDEX cache_watchlist_user ON cache_watchlist (user_handle)")
        .expect("create watchlist index");
    db.execute("CREATE INDEX cache_wreviews_movie ON cache_wreviews (movie_id)")
        .expect("create reviews index");
    db.execute(
        "INSERT INTO cache_wmovies VALUES
            ('m1', 'Alpha'), ('m2', 'Beta'), ('m3', 'Gamma')",
    )
    .expect("insert cache watchlist movies");
    db.execute(
        "INSERT INTO cache_watchlist VALUES
            ('w1', 'bob', 'm1', 1),
            ('w2', 'bob', 'm2', 1),
            ('w3', 'alice', 'm3', 5)",
    )
    .expect("insert cache watchlist rows");
    db.execute(
        "INSERT INTO cache_wreviews VALUES
            ('r1', 'm1', 8.0), ('r2', 'm1', 6.0), ('r3', 'm3', 2.0)",
    )
    .expect("insert cache reviews");
}

#[test]
fn prepared_watchlist_plan_cache_matches_generic_across_parameters_and_data_changes() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast = Db::create(
        tempdir.path().join("watchlist-plan-cache-fast.ddb"),
        ddb125_base_config(),
    )
    .expect("create fast watchlist db");
    let generic = Db::create(
        tempdir.path().join("watchlist-plan-cache-generic.ddb"),
        ddb125_generic_config(),
    )
    .expect("create generic watchlist db");
    ddb148_seed_watchlist_cache(&fast);
    ddb148_seed_watchlist_cache(&generic);

    let sql = "SELECT m.id, m.title, w.priority, AVG(r.score) AS avg \
               FROM cache_watchlist w JOIN cache_wmovies m ON m.id = w.movie_id \
               LEFT JOIN cache_wreviews r ON r.movie_id = m.id \
               WHERE w.user_handle = $1 \
               GROUP BY m.id \
               ORDER BY w.priority DESC, avg DESC NULLS LAST \
               LIMIT $2";
    let fast_stmt = fast.prepare(sql).expect("prepare fast watchlist query");
    let generic_stmt = generic
        .prepare(sql)
        .expect("prepare generic watchlist query");
    let bob_ten = [Value::Text("bob".to_string()), Value::Int64(10)];
    let expected_bob = vec![
        vec![
            Value::Text("m1".to_string()),
            Value::Text("Alpha".to_string()),
            Value::Int64(1),
            Value::Float64(7.0),
        ],
        vec![
            Value::Text("m2".to_string()),
            Value::Text("Beta".to_string()),
            Value::Int64(1),
            Value::Null,
        ],
    ];
    let first = ddb148_stmt_rows(&fast_stmt, &bob_ten);
    assert_eq!(first, expected_bob);
    assert_eq!(
        first,
        ddb148_stmt_rows(&generic_stmt, &bob_ten),
        "prepared watchlist fast path must match the generic executor"
    );
    assert_eq!(
        ddb148_stmt_rows(&fast_stmt, &bob_ten),
        expected_bob,
        "repeated prepared watchlist execution must remain correct"
    );

    for db in [&fast, &generic] {
        db.execute("INSERT INTO cache_wmovies VALUES ('m4', 'Delta')")
            .expect("insert fourth watchlist movie");
        db.execute("INSERT INTO cache_watchlist VALUES ('w4', 'bob', 'm4', 2)")
            .expect("insert fourth watchlist row");
        db.execute("INSERT INTO cache_wreviews VALUES ('r4', 'm4', 9.0)")
            .expect("insert fourth review");
    }
    let after_insert = ddb148_stmt_rows(&fast_stmt, &bob_ten);
    let expected_after_insert = vec![
        vec![
            Value::Text("m4".to_string()),
            Value::Text("Delta".to_string()),
            Value::Int64(2),
            Value::Float64(9.0),
        ],
        vec![
            Value::Text("m1".to_string()),
            Value::Text("Alpha".to_string()),
            Value::Int64(1),
            Value::Float64(7.0),
        ],
        vec![
            Value::Text("m2".to_string()),
            Value::Text("Beta".to_string()),
            Value::Int64(1),
            Value::Null,
        ],
    ];
    assert_eq!(after_insert, expected_after_insert);
    assert_eq!(
        after_insert,
        ddb148_stmt_rows(&generic_stmt, &bob_ten),
        "cached watchlist plan must observe committed row changes"
    );

    let alice_ten = [Value::Text("alice".to_string()), Value::Int64(10)];
    let alice_rows = ddb148_stmt_rows(&fast_stmt, &alice_ten);
    assert_eq!(
        alice_rows,
        vec![vec![
            Value::Text("m3".to_string()),
            Value::Text("Gamma".to_string()),
            Value::Int64(5),
            Value::Float64(2.0),
        ]]
    );
    assert_eq!(
        alice_rows,
        ddb148_stmt_rows(&generic_stmt, &alice_ten)
    );
}

fn ddb148_seed_paged_docs(db: &Db) {
    db.execute(
        "CREATE TABLE cache_docs (
            id INT64 PRIMARY KEY,
            title TEXT,
            body TEXT
        )",
    )
    .expect("create cache_docs");
    let body = "x".repeat(256);
    for id in 1..=60_i64 {
        let title = if id % 3 == 0 {
            format!("shadow title {id}")
        } else if id % 5 == 0 {
            format!("Shadow title {id}")
        } else {
            format!("plain title {id}")
        };
        db.execute(&format!(
            "INSERT INTO cache_docs VALUES ({id}, '{title}', '{body}')"
        ))
        .expect("insert cache doc");
    }
}

#[test]
fn paged_range_scan_and_cached_contains_like_match_generic() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let fast_path = tempdir.path().join("paged-range-fast.ddb");
    let generic_path = tempdir.path().join("paged-range-generic.ddb");
    let fast_config = ddb125_base_config();
    let generic_config = ddb125_generic_config();
    for (path, config) in [
        (&fast_path, fast_config.clone()),
        (&generic_path, generic_config.clone()),
    ] {
        let db = Db::create(path, config).expect("create paged range db");
        ddb148_seed_paged_docs(&db);
        db.checkpoint().expect("checkpoint paged range db");
    }
    let fast = Db::open_or_create(&fast_path, fast_config).expect("reopen fast paged db");
    let generic =
        Db::open_or_create(&generic_path, generic_config).expect("reopen generic paged db");

    let range_queries = [
        "SELECT id, title FROM cache_docs WHERE id > 10 ORDER BY id LIMIT 5",
        "SELECT id, title FROM cache_docs WHERE id > 10 ORDER BY id LIMIT 5 OFFSET 3",
    ];
    for sql in range_queries {
        assert_eq!(
            ddb125_rows(&fast, sql),
            ddb125_rows(&generic, sql),
            "paged row-id range scan must match the generic executor"
        );
    }

    for db in [&fast, &generic] {
        db.execute("DELETE FROM cache_docs WHERE id IN (12, 13)")
            .expect("delete cache docs");
    }
    for sql in range_queries {
        assert_eq!(
            ddb125_rows(&fast, sql),
            ddb125_rows(&generic, sql),
            "paged row-id range scan must skip tombstones"
        );
    }

    let like_sql = "SELECT id, title FROM cache_docs WHERE title LIKE '%shadow%'";
    let first = ddb125_rows(&fast, like_sql);
    assert_eq!(first, ddb125_rows(&generic, like_sql));
    assert_eq!(
        ddb125_rows(&fast, like_sql),
        first,
        "cached contains-like projection must remain correct on reuse"
    );

    for db in [&fast, &generic] {
        db.execute("INSERT INTO cache_docs VALUES (61, 'new shadow', 'body')")
            .expect("insert matching shadow document");
    }
    let after_insert = ddb125_rows(&fast, like_sql);
    assert_eq!(after_insert, ddb125_rows(&generic, like_sql));
    assert!(
        after_insert
            .iter()
            .any(|row| row.get(1) == Some(&Value::Text("new shadow".to_string()))),
        "cached contains-like projection must observe a new matching row"
    );
}

#[test]
fn runtime_trigram_text_cache_projection_matches_scan_without_reopen() {
    if std::env::var_os("DDB_DISABLE_FAST_PATHS").is_some() {
        return;
    }
    let tempdir = TempDir::new().expect("tempdir");
    let indexed = Db::create(
        tempdir.path().join("runtime-trigram-indexed.ddb"),
        ddb125_base_config(),
    )
    .expect("create indexed db");
    let scan = Db::create(
        tempdir.path().join("runtime-trigram-scan.ddb"),
        ddb125_base_config(),
    )
    .expect("create scan db");
    for db in [&indexed, &scan] {
        db.execute("CREATE TABLE cache_shadow_movies (id INT64 PRIMARY KEY, title TEXT)")
            .expect("create cache_shadow_movies");
        db.execute(
            "INSERT INTO cache_shadow_movies VALUES
                (1, 'The Shadow'),
                (2, 'No match'),
                (3, 'another shadow'),
                (4, 'SHADOW uppercase')",
        )
        .expect("insert cache_shadow_movies");
    }
    indexed
        .execute("CREATE INDEX cache_shadow_movies_trgm ON cache_shadow_movies USING trigram (title)")
        .expect("create runtime trigram index");

    let sql = "SELECT id, title FROM cache_shadow_movies WHERE title LIKE '%hadow%'";
    let sort_rows = |mut rows: Vec<Vec<Value>>| {
        rows.sort_by_key(|row| match row.first() {
            Some(Value::Int64(id)) => *id,
            _ => 0,
        });
        rows
    };
    let first = sort_rows(ddb125_rows(&indexed, sql));
    assert_eq!(first, sort_rows(ddb125_rows(&scan, sql)));
    assert_eq!(first.len(), 2);
    assert_eq!(
        sort_rows(ddb125_rows(&indexed, sql)),
        first,
        "runtime trigram text-cache projection must be stable on reuse"
    );

    for db in [&indexed, &scan] {
        db.execute("INSERT INTO cache_shadow_movies VALUES (5, 'new shadow')")
            .expect("insert new shadow movie");
    }
    let after_insert = sort_rows(ddb125_rows(&indexed, sql));
    assert_eq!(after_insert, sort_rows(ddb125_rows(&scan, sql)));
    assert!(
        after_insert
            .iter()
            .any(|row| row.get(1) == Some(&Value::Text("new shadow".to_string()))),
        "runtime trigram projection must observe a new matching row"
    );
}
