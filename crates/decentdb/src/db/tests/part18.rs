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
