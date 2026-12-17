#[test]
fn simple_numeric_aggregate_without_group_streams_rows() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE metrics (id INT64 PRIMARY KEY, val INT64)",
    );
    for (id, val) in [(1, 10), (2, 20), (3, 30)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO metrics (id, val) VALUES ({id}, {val})"),
        );
    }
    execute_sql(
        &mut runtime,
        "INSERT INTO metrics (id, val) VALUES (4, NULL)",
    );
    let rows = runtime
        .table_row_source("metrics")
        .expect("metrics rows")
        .resident_data()
        .rows
        .as_ref()
        .clone();
    runtime
        .replace_table_row_source("metrics", paged_row_source(rows))
        .expect("replace metrics row source");

    let statement =
        parse_sql_statement("SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) FROM metrics")
            .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute")
        .expect("simple numeric aggregate path should handle scalar aggregates");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(4),
            Value::Int64(60),
            Value::Float64(20.0),
            Value::Int64(10),
            Value::Int64(30),
        ]
    );
}

#[test]
fn simple_numeric_aggregate_without_group_returns_empty_group_defaults() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE metrics (id INT64 PRIMARY KEY, val INT64)",
    );

    let statement = parse_sql_statement(
        "SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) \
             FROM metrics WHERE val > 100",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[])
        .expect("execute")
        .expect("simple numeric aggregate path should keep scalar empty-group semantics");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]
    );
}

#[test]
fn simple_scalar_filtered_count_sum_uses_fast_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE orders (id INT64 PRIMARY KEY, user_id INT64, amount FLOAT64)",
    );
    for (id, user_id, amount) in [(1, 7, 1.5), (2, 8, 10.0), (3, 7, 2.25)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO orders (id, user_id, amount) VALUES ({id}, {user_id}, {amount})"),
        );
    }

    let statement =
        parse_sql_statement("SELECT COUNT(*), SUM(amount) FROM orders WHERE user_id = $1")
            .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_numeric_aggregate_query(query, &[Value::Int64(7)])
        .expect("execute")
        .expect("simple scalar filtered aggregate should stay on fast path");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(2), Value::Float64(3.75)]
    );
}

#[test]
fn indexed_join_grouped_count_uses_child_index_counts() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_artist ON songs (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (3, 'c')",
    );
    for (id, artist_id) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 2)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO songs (id, artist_id, title) VALUES ({id}, {artist_id}, 's')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT a.id, a.name, COUNT(s.id) AS song_count \
             FROM artists a JOIN songs s ON s.artist_id = a.id \
             GROUP BY a.id, a.name ORDER BY song_count DESC, a.id ASC LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert_eq!(
        runtime
            .indexed_join_grouped_count_parent_table_name(query, &[])
            .expect("analyze")
            .expect("indexed grouped count parent table"),
        "artists"
    );
    let result = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("execute")
        .expect("indexed grouped join count path should match this query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(2),
            Value::Text("b".to_string()),
            Value::Int64(3)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Int64(2)
        ]
    );
}

#[test]
fn indexed_join_top10_like_shape_uses_child_index_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE creators (id INT64 PRIMARY KEY, display_name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE assets (id INT64 PRIMARY KEY, creator_id INT64 NOT NULL, label TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_assets_creator ON assets (creator_id)",
    );
    for creator_id in 1_i64..=12 {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO creators (id, display_name) VALUES ({creator_id}, 'creator_{creator_id}')"
            ),
        );
    }

    let mut asset_id = 1_i64;
    for creator_id in 1_i64..=12 {
        for _ in 0_i64..(13 - creator_id) {
            execute_sql(
                &mut runtime,
                &format!(
                    "INSERT INTO assets (id, creator_id, label) \
                     VALUES ({asset_id}, {creator_id}, 'asset')"
                ),
            );
            asset_id += 1;
        }
    }

    let statement = parse_sql_statement(
        "SELECT c.id, c.display_name, COUNT(a.id) AS asset_count \
             FROM creators c JOIN assets a ON a.creator_id = c.id \
             GROUP BY c.id, c.display_name \
             ORDER BY asset_count DESC, c.id ASC \
             LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert_eq!(
        runtime
            .indexed_join_grouped_count_parent_table_name(query, &[])
            .expect("analyze")
            .expect("indexed grouped count parent table"),
        "creators"
    );
    let result = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("execute")
        .expect("indexed grouped join count path should match this shape");

    let expected = (1_i64..=10)
        .map(|creator_id| {
            vec![
                Value::Int64(creator_id),
                Value::Text(format!("creator_{creator_id}")),
                Value::Int64(13 - creator_id),
            ]
        })
        .collect::<Vec<_>>();

    assert_eq!(result.rows().len(), 10);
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
fn indexed_join_top10_like_shape_with_album_table_path() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE collections (id INT64 PRIMARY KEY, title TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE tracks (id INT64 PRIMARY KEY, collection_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_tracks_collection ON tracks (collection_id)",
    );
    for collection_id in 1_i64..=11 {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO collections (id, title) VALUES ({collection_id}, 'collection_{collection_id}')"
            ),
        );
    }

    let mut track_id = 1_i64;
    for collection_id in 1_i64..=11 {
        for _ in 0_i64..(12 - collection_id) {
            execute_sql(
                &mut runtime,
                &format!(
                    "INSERT INTO tracks (id, collection_id, title) \
                     VALUES ({track_id}, {collection_id}, 'track')"
                ),
            );
            track_id += 1;
        }
    }

    let statement = parse_sql_statement(
        "SELECT c.id, c.title, COUNT(t.id) AS track_count \
             FROM collections c JOIN tracks t ON t.collection_id = c.id \
             GROUP BY c.id, c.title \
             ORDER BY track_count DESC, c.id ASC \
             LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert_eq!(
        runtime
            .indexed_join_grouped_count_parent_table_name(query, &[])
            .expect("analyze")
            .expect("indexed grouped count parent table"),
        "collections"
    );
    let result = runtime
        .try_execute_indexed_join_grouped_count_query(query, &[])
        .expect("execute")
        .expect("indexed grouped join count path should match this shape");

    let expected = (1_i64..=10)
        .map(|collection_id| {
            vec![
                Value::Int64(collection_id),
                Value::Text(format!("collection_{collection_id}")),
                Value::Int64(12 - collection_id),
            ]
        })
        .collect::<Vec<_>>();

    assert_eq!(result.rows().len(), 10);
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
fn indexed_join_grouped_count_scalar_top_n_matches_generic_above_limit() {
    let runtime = indexed_join_grouped_count_runtime(&[2, 8, 4, 7, 3, 6]);
    let result = indexed_join_grouped_count_fast_and_generic(
        &runtime,
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 3",
        Some(3),
    );

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(2), Value::Int64(4), Value::Int64(6)]
    );
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_preserves_cutoff_ties() {
    let runtime = indexed_join_grouped_count_runtime(&[5, 4, 4, 4, 3]);
    let result = indexed_join_grouped_count_fast_and_generic(
        &runtime,
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 2",
        Some(2),
    );

    assert_eq!(
        result
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(1), Value::Int64(2)],
        "a count tied with the cutoff must not displace the earlier candidate"
    );
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_handles_limit_zero() {
    let runtime = indexed_join_grouped_count_runtime(&[3, 2, 1]);
    let result = indexed_join_grouped_count_fast_and_generic(
        &runtime,
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 0",
        Some(0),
    );

    assert!(result.rows().is_empty());
}

#[test]
fn indexed_join_grouped_count_scalar_top_n_rejects_other_order_shapes() {
    let runtime = indexed_join_grouped_count_runtime(&[5, 4, 4, 2]);
    for sql in [
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count ASC LIMIT 2",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC, p.id ASC LIMIT 2",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count COLLATE NOCASE DESC LIMIT 2",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC LIMIT 2 OFFSET 1",
        "SELECT p.id, p.name, COUNT(c.id) AS child_count \
         FROM parents p JOIN children c ON c.parent_id = p.id \
         GROUP BY p.id, p.name ORDER BY child_count DESC",
    ] {
        indexed_join_grouped_count_fast_and_generic(&runtime, sql, None);
    }
}

#[test]
fn simple_grouped_count_top_n_with_offset_bounds_rows() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, artist_id INT64, title TEXT)",
    );
    let mut song_id = 1_i64;
    for artist_id in 1_i64..=8 {
        for _ in 0_i64..(9 - artist_id) {
            execute_sql(
                &mut runtime,
                &format!(
                    "INSERT INTO songs (id, artist_id, title) VALUES ({song_id}, {artist_id}, 't')"
                ),
            );
            song_id += 1;
        }
    }

    let statement = parse_sql_statement(
        "SELECT artist_id, COUNT(*) AS song_count \
         FROM songs \
         GROUP BY artist_id \
         HAVING COUNT(*) >= 3 \
         ORDER BY song_count DESC \
         LIMIT 5 OFFSET 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_grouped_count_query(query, &[])
        .expect("execute")
        .expect("simple grouped count top-N should stay on fast path");

    let expected = vec![
        vec![Value::Int64(2), Value::Int64(7)],
        vec![Value::Int64(3), Value::Int64(6)],
        vec![Value::Int64(4), Value::Int64(5)],
        vec![Value::Int64(5), Value::Int64(4)],
        vec![Value::Int64(6), Value::Int64(3)],
    ];

    assert_eq!(result.rows().len(), 5);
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
fn indexed_inner_join_aggregate_counts_distinct_child_values() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE people (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE roles (id INT64 PRIMARY KEY, person_id INT64 NOT NULL, movie_id INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_roles_person ON roles (person_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO people (id, name) VALUES (1, 'Ada'), (2, 'Bea'), (3, 'Cid')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO roles (id, person_id, movie_id) VALUES \
             (1, 1, 10), (2, 1, 10), (3, 1, 11), (4, 2, 12), (5, 2, NULL)",
    );

    let statement = parse_sql_statement(
        "SELECT p.id, p.name, COUNT(DISTINCT r.movie_id) AS films, COUNT(*) AS roles \
             FROM people p JOIN roles r ON r.person_id = p.id \
             GROUP BY p.id, p.name ORDER BY films DESC, p.id LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_left_join_aggregate_query(query, &[])
        .expect("execute")
        .expect("indexed join aggregate path should handle inner COUNT DISTINCT query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("Ada".to_string()),
            Value::Int64(2),
            Value::Int64(3),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(2),
            Value::Text("Bea".to_string()),
            Value::Int64(1),
            Value::Int64(2),
        ]
    );
}

#[test]
fn indexed_join_grouped_count_rejects_nullable_count_column() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_artist ON songs (artist_id)",
    );

    let statement = parse_sql_statement(
        "SELECT a.id, COUNT(s.title) AS titled_songs \
             FROM artists a JOIN songs s ON s.artist_id = a.id \
             GROUP BY a.id ORDER BY titled_songs DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    assert!(
        runtime
            .try_execute_indexed_join_grouped_count_query(query, &[])
            .expect("analyze")
            .is_none(),
        "nullable COUNT(child.column) must keep general SQL semantics"
    );
}

#[test]
fn indexed_join_limit_projection_stops_after_limit() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')",
    );

    let statement = parse_sql_statement(
        "SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_indexed_join_limit_projection_query(query, &[])
        .expect("execute")
        .expect("indexed join limit projection path should match this query");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s1".to_string()),
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s2".to_string()),
        ]
    );
}

#[test]
fn indexed_join_projection_orders_three_table_chain_without_limit() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')",
    );

    let statement = parse_sql_statement(
        "SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id \
             ORDER BY a.id, s.title DESC",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_three_table_indexed_join_projection_query(query, &[])
        .expect("execute")
        .expect("indexed join ordered projection path should match this query");

    let actual = result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            vec![
                Value::Int64(1),
                Value::Text("a".to_string()),
                Value::Text("a1".to_string()),
                Value::Text("s2".to_string()),
            ],
            vec![
                Value::Int64(1),
                Value::Text("a".to_string()),
                Value::Text("a1".to_string()),
                Value::Text("s1".to_string()),
            ],
            vec![
                Value::Int64(2),
                Value::Text("b".to_string()),
                Value::Text("b1".to_string()),
                Value::Text("s3".to_string()),
            ],
        ]
    );
}

#[test]
fn indexed_join_projection_reorders_to_filtered_root_table() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT, release_year INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE movietags (movie_id INT64, tag_id INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE tags (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_movietags_tag ON movietags (tag_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_tags_name ON tags (name)",
    );
    for (id, title, year) in [
        (10, "M1", 2020),
        (11, "M2", 2021),
        (12, "M3", 2020),
    ] {
        execute_sql(
            &mut runtime,
            &format!(
                "INSERT INTO movies (id, title, release_year) VALUES ({id}, '{title}', {year})"
            ),
        );
    }
    for (id, name) in [(1, "Action"), (2, "Drama")] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO tags (id, name) VALUES ({id}, '{name}')"),
        );
    }
    for (movie_id, tag_id) in [(10, 1), (11, 1), (11, 2), (12, 2)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO movietags (movie_id, tag_id) VALUES ({movie_id}, {tag_id})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT m.id, m.title, m.release_year \
         FROM movies m JOIN movietags mt ON mt.movie_id = m.id \
         JOIN tags t ON t.id = mt.tag_id \
         WHERE t.name = 'Action' \
         ORDER BY m.release_year DESC, m.id ASC LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_three_table_indexed_join_projection_query(query, &[])
        .expect("execute")
        .expect("filtered three-table indexed join path should reorder to the filtered root");

    let actual = result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            vec![
                Value::Int64(11),
                Value::Text("M2".to_string()),
                Value::Int64(2021),
            ],
            vec![
                Value::Int64(10),
                Value::Text("M1".to_string()),
                Value::Int64(2020),
            ],
        ]
    );
}

#[test]
fn indexed_join_projection_does_not_reorder_when_natural_order_is_required() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE movietags (movie_id INT64, tag_id INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE tags (id INT64 PRIMARY KEY, name TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_movietags_tag ON movietags (tag_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_tags_name ON tags (name)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES (10, 'M1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES (11, 'M2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO tags (id, name) VALUES (1, 'Action')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movietags (movie_id, tag_id) VALUES (10, 1)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movietags (movie_id, tag_id) VALUES (11, 1)",
    );

    let statement = parse_sql_statement(
        "SELECT m.id, m.title \
         FROM movies m JOIN movietags mt ON mt.movie_id = m.id \
         JOIN tags t ON t.id = mt.tag_id \
         WHERE t.name = 'Action' ORDER BY m.id LIMIT 2",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_three_table_indexed_join_projection_query(query, &[])
        .expect("execute");
    assert!(
        result.is_none(),
        "a query ordered by the original root row id must keep the natural root order and fall back"
    );
}

#[test]
fn view_projection_limit_pushes_into_indexed_join_chain() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INT64 PRIMARY KEY, artist_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INT64 PRIMARY KEY, album_id INT64 NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "CREATE VIEW v_artist_songs AS \
             SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id",
    );

    let statement = parse_sql_statement(
        "SELECT artist_id, artist_name, album_title, song_title FROM v_artist_songs LIMIT 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_view_projection_limit_query(query, &[])
        .expect("execute")
        .expect("view projection limit path should match this query");

    assert_eq!(result.rows().len(), 1);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("a".to_string()),
            Value::Text("a1".to_string()),
            Value::Text("s1".to_string()),
        ]
    );
}

#[test]
fn paged_row_storage_deferred_view_filter_projection_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-deferred-view-filter-projection.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        persistent_pk_index: true,
        ..DbConfig::default()
    };

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
            "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create albums");
        db.execute(
            "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create songs");
        db.execute("CREATE INDEX idx_albums_artist ON albums (artist_id)")
            .expect("create albums artist index");
        db.execute("CREATE INDEX idx_songs_album ON songs (album_id)")
            .expect("create songs album index");
        db.execute(
            "CREATE VIEW v_artist_songs AS \
                 SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                        s.title AS song_title \
                 FROM artists a JOIN albums al ON al.artist_id = a.id \
                 JOIN songs s ON s.album_id = al.id",
        )
        .expect("create view");
        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist 1");
        db.execute("INSERT INTO artists (id, name) VALUES (2, 'b')")
            .expect("insert artist 2");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')")
            .expect("insert album 1");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')")
            .expect("insert album 2");
        db.execute("INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')")
            .expect("insert song 1");
        db.execute("INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')")
            .expect("insert song 2");
        db.execute("INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')")
            .expect("insert song 3");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before query");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected deferred view tables to start unloaded, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":3"),
        "expected all view base tables to remain deferred at reopen, got: {json_before}"
    );

    let result = db
        .execute_with_params(
            "SELECT album_title, song_title FROM v_artist_songs WHERE artist_id = $1",
            &[Value::Int64(1)],
        )
        .expect("view filter projection query");

    assert_eq!(
        result.columns(),
        &["album_title".to_string(), "song_title".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a1".to_string()), Value::Text("s1".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("a1".to_string()), Value::Text("s2".to_string())]
    );

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected deferred view filter projection to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected deferred view filter projection to leave base tables deferred, got: {json_after}"
    );
}

#[test]
fn paged_row_storage_deferred_view_projection_limit_keeps_tables_deferred() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("paged-row-storage-deferred-view-projection-limit.ddb");
    let config = DbConfig {
        paged_row_storage: true,
        defer_table_materialization: true,
        persistent_pk_index: true,
        ..DbConfig::default()
    };
    let target_song_rows: i64 = DEFERRED_VIEW_LIMIT_MIN_PERSISTED_ROWS as i64 + 1;

    let mut song_values = String::new();
    for song_id in 1..=target_song_rows {
        if !song_values.is_empty() {
            song_values.push(',');
        }
        song_values.push_str(&format!("({song_id}, 10, 'song_{song_id:05}')"));
    }

    {
        let db = Db::open_or_create(&path, config.clone()).expect("create db");
        db.execute("CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create artists");
        db.execute(
            "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create albums");
        db.execute(
            "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT)",
        )
        .expect("create songs");
        db.execute("CREATE INDEX idx_albums_artist ON albums (artist_id)")
            .expect("create albums artist index");
        db.execute("CREATE INDEX idx_songs_album ON songs (album_id)")
            .expect("create songs album index");
        db.execute(
            "CREATE VIEW v_artist_songs AS \
                 SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                        s.id AS song_id, s.title AS song_title \
                 FROM artists a JOIN albums al ON al.artist_id = a.id \
                 JOIN songs s ON s.album_id = al.id",
        )
        .expect("create view");
        db.execute("INSERT INTO artists (id, name) VALUES (1, 'a')")
            .expect("insert artist");
        db.execute("INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')")
            .expect("insert album");
        db.execute(&format!(
            "INSERT INTO songs (id, album_id, title) VALUES {song_values}"
        ))
        .expect("insert songs");
        db.checkpoint().expect("checkpoint");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    let json_before = db.inspect_storage_state_json().expect("json before query");
    assert!(
        json_before.contains("\"loaded_table_count\":0"),
        "expected deferred view tables to start unloaded, got: {json_before}"
    );
    assert!(
        json_before.contains("\"deferred_table_count\":3"),
        "expected view base tables to start deferred, got: {json_before}"
    );

    let result = db
        .execute_with_params(
            "SELECT artist_id, artist_name, album_title, song_id, song_title FROM v_artist_songs LIMIT 1000",
            &[],
        )
        .expect("view projection limit query");

    assert_eq!(
        result.rows().len(),
        1000,
        "expected 1000 rows from limited query"
    );
    assert_eq!(
        result.columns(),
        &[
            "artist_id".to_string(),
            "artist_name".to_string(),
            "album_title".to_string(),
            "song_id".to_string(),
            "song_title".to_string()
        ]
    );

    let mut seen_song_ids = std::collections::HashSet::new();
    for row in result.rows() {
        let Value::Int64(song_id) = row.values()[3] else {
            panic!("expected int64 song_id in result")
        };
        assert!((1..=target_song_rows).contains(&song_id));
        assert!(seen_song_ids.insert(song_id));
    }

    let json_after = db.inspect_storage_state_json().expect("json after query");
    assert!(
        json_after.contains("\"loaded_table_count\":0"),
        "expected deferred view projection limit to avoid resident table materialization, got: {json_after}"
    );
    assert!(
        json_after.contains("\"deferred_table_count\":3"),
        "expected deferred view projection limit to leave base tables deferred, got: {json_after}"
    );
}

#[test]
fn view_filter_pushdown_can_prefilter_rowid_alias_join_chain() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE artists (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE albums (id INTEGER PRIMARY KEY, artist_id INTEGER NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE songs (id INTEGER PRIMARY KEY, album_id INTEGER NOT NULL, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_albums_artist ON albums (artist_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_songs_album ON songs (album_id)",
    );
    execute_sql(
        &mut runtime,
        "CREATE VIEW artist_songs AS
         SELECT a.id AS artist_id, a.name AS artist_name,
                al.title AS album_title, s.title AS song_title
         FROM artists a
         JOIN albums al ON al.artist_id = a.id
         JOIN songs s ON s.album_id = al.id",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (1, 'a')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO artists (id, name) VALUES (2, 'b')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (10, 1, 'a1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO albums (id, artist_id, title) VALUES (20, 2, 'b1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (100, 10, 's1')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (101, 10, 's2')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO songs (id, album_id, title) VALUES (200, 20, 's3')",
    );

    let statement = parse_sql_statement(
        "SELECT a.id AS artist_id, a.name AS artist_name, al.title AS album_title, \
                    s.title AS song_title \
             FROM artists a JOIN albums al ON al.artist_id = a.id \
             JOIN songs s ON s.album_id = al.id \
             WHERE a.id = $1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let crate::sql::ast::QueryBody::Select(select) = &query.body else {
        panic!("expected select");
    };

    let dataset = runtime
        .try_indexed_prefiltered_inner_join_tree(select, &[Value::Int64(1)], &BTreeMap::new())
        .expect("execute")
        .expect("rowid-filtered view join chain should stay on the prefiltered fast path");

    assert_eq!(dataset.rows.len(), 2);
    assert!(
        dataset
            .rows
            .iter()
            .all(|row| row.first() == Some(&Value::Int64(1)))
    );

    let result = runtime
        .try_execute_resident_simple_row_id_projection(
            "artist_songs",
            &["album_title", "song_title"],
            "artist_id",
            1,
        )
        .expect("execute resident view projection")
        .expect("fully resident indexed view should use the observed-current path");
    assert_eq!(
        result.columns(),
        &["album_title".to_string(), "song_title".to_string()]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a1".to_string()), Value::Text("s1".to_string())]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("a1".to_string()), Value::Text("s2".to_string())]
    );

    redefer_runtime_table_with_verified_payload_for_test(&mut runtime, "artists", 100, 200);
    redefer_runtime_table_with_verified_payload_for_test(&mut runtime, "albums", 300, 400);
    redefer_runtime_table_with_verified_payload_for_test(&mut runtime, "songs", 500, 600);

    runtime.dirty_tables_mut().insert("artists".to_string());
    assert!(
        runtime
            .try_execute_resident_simple_row_id_projection("artists", &["id", "name"], "id", 1)
            .expect("reject stale table cache")
            .is_none()
    );
    assert!(
        runtime
            .try_execute_resident_simple_row_id_projection(
                "artist_songs",
                &["album_title", "song_title"],
                "artist_id",
                1,
            )
            .expect("reject view cache with dirty base table")
            .is_none()
    );
    runtime.dirty_tables_mut().remove("artists");

    let artist = runtime
        .try_execute_resident_simple_row_id_projection("artists", &["id", "name"], "id", 1)
        .expect("execute observed-current cached table projection")
        .expect("verified deferred payload should answer row-id lookup");
    assert_eq!(
        artist.rows()[0].values(),
        &[Value::Int64(1), Value::Text("a".to_string())]
    );

    let cached_view = runtime
        .try_execute_resident_simple_row_id_projection(
            "artist_songs",
            &["album_title", "song_title"],
            "artist_id",
            1,
        )
        .expect("execute observed-current cached view projection")
        .expect("verified deferred payloads should answer indexed view lookup");
    assert_eq!(cached_view.rows(), result.rows());

    runtime
        .deferred_paged_row_locator_caches_mut()
        .remove("songs");
    assert!(
        runtime
            .try_execute_resident_simple_row_id_projection(
                "artist_songs",
                &["album_title", "song_title"],
                "artist_id",
                1,
            )
            .expect("fall back when a view source has no verified cache")
            .is_none()
    );
}

#[test]
fn rowid_range_projection_allows_order_by_unprojected_key() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    for id in 0..5 {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO users (id, name) VALUES ({id}, 'u{id}')"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT name FROM users WHERE id >= $1 AND id < $2 ORDER BY id LIMIT $3",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_simple_filtered_projection_query(
            query,
            &[Value::Int64(1), Value::Int64(4), Value::Int64(2)],
        )
        .expect("execute")
        .expect("rowid range projection path should handle ORDER BY id outside projection");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(result.rows()[0].values(), &[Value::Text("u1".to_string())]);
    assert_eq!(result.rows()[1].values(), &[Value::Text("u2".to_string())]);
}

#[test]
fn general_grouped_paged_row_source() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE paged_grp (id INT64 PRIMARY KEY, category TEXT, value INT64)",
    );

    let rows: Vec<StoredRow> = vec![
        StoredRow {
            row_id: 1,
            values: vec![
                Value::Int64(1),
                Value::Text("a".to_string()),
                Value::Int64(10),
            ],
        },
        StoredRow {
            row_id: 2,
            values: vec![
                Value::Int64(2),
                Value::Text("a".to_string()),
                Value::Int64(20),
            ],
        },
        StoredRow {
            row_id: 3,
            values: vec![
                Value::Int64(3),
                Value::Text("b".to_string()),
                Value::Int64(30),
            ],
        },
    ];
    runtime
        .tables_mut()
        .insert("paged_grp".to_string(), paged_row_source(rows));

    let statement = parse_sql_statement(
        "SELECT category, SUM(value) AS total FROM paged_grp GROUP BY category ORDER BY category",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle paged row source");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a".to_string()), Value::Int64(30)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("b".to_string()), Value::Int64(30)]
    );
}

#[test]
fn general_grouped_with_limit_offset() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE lo_data (id INT64 PRIMARY KEY, grp TEXT, val INT64)",
    );
    for (id, grp, val) in [(1, "a", 1), (2, "b", 2), (3, "c", 3), (4, "d", 4)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO lo_data (id, grp, val) VALUES ({id}, '{grp}', {val})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT grp, SUM(val) AS total FROM lo_data GROUP BY grp ORDER BY grp LIMIT 2 OFFSET 1",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle LIMIT/OFFSET");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("b".to_string()), Value::Int64(2)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("c".to_string()), Value::Int64(3)]
    );
}

#[test]
fn general_grouped_distinct() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE dist_data (id INT64 PRIMARY KEY, grp TEXT, val INT64)",
    );
    for (id, grp, val) in [(1, "a", 10), (2, "a", 5), (3, "a", 5), (4, "b", 20)] {
        execute_sql(
            &mut runtime,
            &format!("INSERT INTO dist_data (id, grp, val) VALUES ({id}, '{grp}', {val})"),
        );
    }

    let statement = parse_sql_statement(
        "SELECT DISTINCT grp, SUM(val) AS total FROM dist_data GROUP BY grp, val ORDER BY grp",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };

    let result = runtime
        .try_execute_general_grouped_query(query, &[])
        .expect("execute")
        .expect("general grouped path should handle DISTINCT");

    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Text("a".to_string()), Value::Int64(10)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Text("b".to_string()), Value::Int64(20)]
    );
}

#[test]
fn row_equality_key_encoding_matches_row_identity() {
    let cases: Vec<Vec<Value>> = vec![
        vec![Value::Int64(7)],
        vec![Value::Text("hello".to_string())],
        vec![Value::Null],
        vec![Value::Float64(1.5)],
        vec![Value::Bool(true)],
        vec![Value::TimestampMicros(-42)],
        vec![Value::TimestampTzMicros(123_456)],
        vec![Value::Decimal {
            scaled: 150,
            scale: 2,
        }],
        vec![Value::Uuid([9; 16])],
        vec![Value::Int64(1), Value::Text("x".to_string())],
    ];
    for values in cases {
        let mut encoded = Vec::new();
        super::Row::encode_values_into(&values, &mut encoded).expect("encode row");
        let indexes = (0..values.len()).collect::<Vec<_>>();
        let mut key = Vec::new();
        assert!(
            super::Row::encode_equality_key_from_row_into(&encoded, &indexes, &mut key)
                .expect("encode equality key")
        );
        let expected = super::row_identity(&values).expect("row identity");
        assert_eq!(key, expected, "values {values:?}");
    }

    // Non-contiguous projection keeps the requested column order.
    let values = vec![
        Value::Int64(1),
        Value::Text("x".to_string()),
        Value::Bool(true),
    ];
    let mut encoded = Vec::new();
    super::Row::encode_values_into(&values, &mut encoded).expect("encode row");
    let mut key = Vec::new();
    assert!(
        super::Row::encode_equality_key_from_row_into(&encoded, &[0, 2], &mut key)
            .expect("encode projected key")
    );
    let expected = super::row_identity(&[values[0].clone(), values[2].clone()])
        .expect("projected row identity");
    assert_eq!(key, expected);
}

#[test]
fn strftime_year_fast_path_matches_date_values() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE dates (id INT64 PRIMARY KEY, d DATE)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO dates (id, d) VALUES (1, CAST('2024-03-15' AS DATE))",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO dates (id, d) VALUES (2, CAST('0999-12-31' AS DATE))",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO dates (id, d) VALUES (3, CAST('1000-01-01' AS DATE))",
    );
    let statement = parse_sql_statement("SELECT strftime('%Y', d) FROM dates ORDER BY id")
        .expect("parse SQL");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute SQL");
    let years = result
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        years,
        vec![
            Value::Text("2024".to_string()),
            Value::Text("0999".to_string()),
            Value::Text("1000".to_string()),
        ]
    );

    let statement =
        parse_sql_statement("SELECT strftime('%Y', '2024-03-15')").expect("parse SQL");
    let result = runtime
        .execute_statement(&statement, &[], PAGE_SIZE)
        .expect("execute SQL");
    assert_eq!(
        result.rows()[0].values()[0],
        Value::Text("2024".to_string())
    );
}

#[test]
fn indexed_join_aggregate_supports_parent_filters_having_and_extra_columns() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id INT64 PRIMARY KEY, title TEXT, year INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE reviews (id INT64 PRIMARY KEY, movie_id INT64, score FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_reviews_movie ON reviews (movie_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title, year) VALUES \
             (1, 'Alpha', 2020), (2, 'Beta', 2020), (3, 'Gamma', 2020), \
             (4, 'Delta', 2021), (5, 'Epsilon', 2021)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO reviews (id, movie_id, score) VALUES \
             (1, 1, 8.0), (2, 1, 6.0), (3, 2, 9.0), \
             (4, 3, 7.0), (5, 3, 7.0), (6, 3, 7.0), \
             (7, 4, 10.0), (8, 4, 8.0), (9, 5, 5.0)",
    );

    let statement = parse_sql_statement(
        "SELECT m.id, m.title, m.year, AVG(r.score) AS AvgScore, \
                COUNT(r.id) AS ReviewCount \
             FROM movies m JOIN reviews r ON r.movie_id = m.id \
             WHERE m.year = $1 GROUP BY m.id HAVING COUNT(r.id) >= $2 \
             ORDER BY AvgScore DESC, m.title LIMIT $3",
    )
    .expect("parse SQL");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let params = [
        Value::Int64(2020),
        Value::Int64(2),
        Value::Int64(10),
    ];

    runtime.fast_paths_disabled = true;
    let generic = runtime
        .execute_statement(&statement, &params, PAGE_SIZE)
        .expect("generic execution");
    runtime.fast_paths_disabled = false;
    let lifted = runtime
        .try_execute_left_join_aggregate_query(query, &params)
        .expect("fast execution")
        .expect("left join aggregate path should handle the query");

    assert_eq!(lifted.rows().len(), generic.rows().len());
    for (fast_row, generic_row) in lifted.rows().iter().zip(generic.rows()) {
        assert_eq!(fast_row.values(), generic_row.values());
    }
    assert_eq!(
        lifted.rows()[0].values(),
        &[
            Value::Int64(1),
            Value::Text("Alpha".to_string()),
            Value::Int64(2020),
            Value::Float64(7.0),
            Value::Int64(2),
        ]
    );
    assert_eq!(
        lifted.rows()[1].values(),
        &[
            Value::Int64(3),
            Value::Text("Gamma".to_string()),
            Value::Int64(2020),
            Value::Float64(7.0),
            Value::Int64(3),
        ]
    );

    // A residual parent predicate uses the general expression fallback.
    let statement = parse_sql_statement(
        "SELECT m.id, m.title, m.year, AVG(r.score) AS AvgScore, \
                COUNT(r.id) AS ReviewCount \
             FROM movies m JOIN reviews r ON r.movie_id = m.id \
             WHERE m.year = $1 AND m.title <> 'Alpha' \
             GROUP BY m.id HAVING COUNT(r.id) >= $2 \
             ORDER BY AvgScore DESC, m.title LIMIT $3",
    )
    .expect("parse SQL");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    runtime.fast_paths_disabled = true;
    let generic = runtime
        .execute_statement(&statement, &params, PAGE_SIZE)
        .expect("generic execution");
    runtime.fast_paths_disabled = false;
    let lifted = runtime
        .try_execute_left_join_aggregate_query(query, &params)
        .expect("fast execution")
        .expect("left join aggregate path should handle the residual filter");
    assert_eq!(lifted.rows().len(), generic.rows().len());
    for (fast_row, generic_row) in lifted.rows().iter().zip(generic.rows()) {
        assert_eq!(fast_row.values(), generic_row.values());
    }
    assert_eq!(lifted.rows().len(), 1);
    assert_eq!(
        lifted.rows()[0].values(),
        &[
            Value::Int64(3),
            Value::Text("Gamma".to_string()),
            Value::Int64(2020),
            Value::Float64(7.0),
            Value::Int64(3),
        ]
    );
}

#[test]
fn left_join_aggregate_sum_preserves_int64_type() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE orders (id INT64 PRIMARY KEY, user_id INT64, total INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE UNIQUE INDEX idx_users_name ON users (name)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX idx_orders_user ON orders (user_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Grace')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO orders (id, user_id, total) VALUES (10, 1, 50), (11, 1, 75)",
    );

    let statement = parse_sql_statement(
        "SELECT u.name, COUNT(o.id) AS order_count, SUM(o.total) AS total_sum \
         FROM users AS u LEFT JOIN orders AS o ON u.id = o.user_id \
         GROUP BY u.name HAVING COUNT(o.id) >= 1 \
         ORDER BY total_sum DESC LIMIT 1",
    )
    .expect("parse SQL");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_left_join_aggregate_query(query, &[])
        .expect("execute")
        .expect("left join aggregate path should handle SUM over INT64");
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("Ada".to_string()),
            Value::Int64(2),
            Value::Int64(125),
        ]
    );
}


#[test]
fn filtered_inner_parent_left_join_aggregate_matches_watchlist_shape() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE watchlist (id TEXT PRIMARY KEY, user_handle TEXT, movie_id TEXT, priority INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id TEXT PRIMARY KEY, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE reviews (id TEXT PRIMARY KEY, movie_id TEXT, score FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_watchlist_user ON watchlist (user_handle)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_reviews_movie ON reviews (movie_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES ('m1', 'Alpha'), ('m2', 'Beta'), ('m3', 'Gamma')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO watchlist (id, user_handle, movie_id, priority) VALUES              ('w1', 'bob', 'm1', 1), ('w2', 'bob', 'm2', 1), ('w3', 'alice', 'm3', 5)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO reviews (id, movie_id, score) VALUES              ('r1', 'm1', 8.0), ('r2', 'm1', 6.0), ('r3', 'm3', 2.0)",
    );

    let statement = parse_sql_statement(
        "SELECT m.id, m.title, w.priority, AVG(r.score) AS avg \
         FROM watchlist w JOIN movies m ON m.id = w.movie_id \
         LEFT JOIN reviews r ON r.movie_id = m.id \
         WHERE w.user_handle = 'bob' GROUP BY m.id \
         ORDER BY w.priority DESC, avg DESC NULLS LAST LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_filtered_inner_parent_left_join_aggregate_query(query, &[])
        .expect("execute")
        .expect("filtered inner-parent left-join aggregate path should match");

    let actual = result
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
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
        ]
    );

    execute_sql(
        &mut runtime,
        "INSERT INTO watchlist (id, user_handle, movie_id, priority) VALUES ('w4', 'bob', 'm1', 9)",
    );
    let duplicate = runtime
        .try_execute_filtered_inner_parent_left_join_aggregate_query(query, &[])
        .expect("execute");
    assert!(
        duplicate.is_none(),
        "duplicate filtered root rows must fall back to the generic grouped evaluator"
    );
}

#[test]
fn filtered_inner_parent_left_join_aggregate_preserves_count_star_on_empty_child() {
    let mut runtime = EngineRuntime::empty(1);
    execute_sql(
        &mut runtime,
        "CREATE TABLE watchlist (id TEXT PRIMARY KEY, user_handle TEXT, movie_id TEXT, priority INT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE movies (id TEXT PRIMARY KEY, title TEXT)",
    );
    execute_sql(
        &mut runtime,
        "CREATE TABLE reviews (id TEXT PRIMARY KEY, movie_id TEXT, score FLOAT64)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_watchlist_user ON watchlist (user_handle)",
    );
    execute_sql(
        &mut runtime,
        "CREATE INDEX ix_reviews_movie ON reviews (movie_id)",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO movies (id, title) VALUES ('m1', 'Alpha')",
    );
    execute_sql(
        &mut runtime,
        "INSERT INTO watchlist (id, user_handle, movie_id, priority) VALUES ('w1', 'bob', 'm1', 1)",
    );

    let statement = parse_sql_statement(
        "SELECT m.id, w.priority, COUNT(*) AS reviews, AVG(r.score) AS avg \
         FROM watchlist w JOIN movies m ON m.id = w.movie_id \
         LEFT JOIN reviews r ON r.movie_id = m.id \
         WHERE w.user_handle = 'bob' GROUP BY m.id \
         ORDER BY w.priority DESC LIMIT 10",
    )
    .expect("parse");
    let crate::sql::ast::Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let result = runtime
        .try_execute_filtered_inner_parent_left_join_aggregate_query(query, &[])
        .expect("execute")
        .expect("filtered inner-parent left-join aggregate path should match");

    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Text("m1".to_string()),
            Value::Int64(1),
            Value::Int64(1),
            Value::Null,
        ]
    );
}
