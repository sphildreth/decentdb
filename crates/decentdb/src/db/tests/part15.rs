fn paged_deferred_fk_config() -> DbConfig {
    DbConfig {
        paged_row_storage: true,
        retain_paged_row_sources_after_commit: false,
        ..DbConfig::default()
    }
}

const PAGED_FK_PARENT_ROWS: i64 = 1200;

fn seed_paged_fk_schema(db: &Db) {
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create users");
    db.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id), amount REAL)",
    )
    .expect("create orders");
    let mut txn = db.transaction().expect("begin seed txn");
    let insert = txn
        .prepare("INSERT INTO users (id, name) VALUES ($1, $2)")
        .expect("prepare user insert");
    for id in 0..PAGED_FK_PARENT_ROWS {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(id), Value::Text(format!("user-{id}"))],
            )
            .expect("insert parent row");
    }
    txn.commit().expect("commit parents");
}

fn batch_insert_child_rows(db: &Db, start: i64, rows: i64) -> u64 {
    let prepared = db
        .prepare("INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)")
        .expect("prepare child insert");
    db.begin_transaction().expect("begin child txn");
    let affected = db
        .execute_prepared_batch_with_builder(&prepared, usize::try_from(rows).unwrap(), 3, |index, params| {
            let index = i64::try_from(index).map_err(|_| {
                DbError::internal("batch index does not fit the test row id space")
            })?;
            params[0] = Value::Int64(start + index);
            params[1] = Value::Int64((start + index) % PAGED_FK_PARENT_ROWS);
            params[2] = Value::Float64(1.25);
            Ok(())
        })
        .expect("batch insert child rows");
    db.commit_transaction().expect("commit child txn");
    affected
}

fn assert_parent_row_source_deferred(db: &Db) {
    let runtime = db.inner.engine.read().expect("runtime read lock");
    assert!(
        runtime
            .deferred_table_names()
            .any(|name| name.eq_ignore_ascii_case("users")),
        "paged parent row source should be re-deferred after commit"
    );
    assert!(
        !runtime.tables.contains_key("users"),
        "deferred parent must not keep a resident row source"
    );
}

#[test]
fn paged_deferred_foreign_key_batch_and_single_row_inserts_succeed() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-fk-batch.ddb");
    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
    seed_paged_fk_schema(&db);
    assert_parent_row_source_deferred(&db);

    let affected = batch_insert_child_rows(&db, 0, 64);
    assert_eq!(affected, 64);

    db.execute_with_params(
        "INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)",
        &[Value::Int64(1000), Value::Int64(7), Value::Float64(2.5)],
    )
    .expect("single-row child insert");

    let count = db
        .execute("SELECT COUNT(*) FROM orders")
        .expect("count child rows");
    assert_eq!(scalar_i64(&count), 65);

    let missing_parent = db
        .execute_with_params(
            "INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)",
            &[
                Value::Int64(1001),
                Value::Int64(PAGED_FK_PARENT_ROWS + 1),
                Value::Float64(1.0),
            ],
        )
        .expect_err("missing parent must be rejected");
    assert!(
        missing_parent
            .to_string()
            .contains("references missing parent row in users"),
        "unexpected FK error: {missing_parent}"
    );
}

#[test]
fn paged_deferred_foreign_key_inserts_survive_reopen() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-fk-reopen.ddb");
    {
        let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
        seed_paged_fk_schema(&db);
        db.checkpoint().expect("checkpoint seed");
    }

    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("reopen db");
    let affected = batch_insert_child_rows(&db, 0, 32);
    assert_eq!(affected, 32);
    db.execute_with_params(
        "INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)",
        &[Value::Int64(2000), Value::Int64(1), Value::Float64(3.5)],
    )
    .expect("single-row child insert after reopen");
    let count = db
        .execute("SELECT COUNT(*) FROM orders")
        .expect("count child rows after reopen");
    assert_eq!(scalar_i64(&count), 33);

    let missing_parent = db
        .execute_with_params(
            "INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)",
            &[
                Value::Int64(2001),
                Value::Int64(PAGED_FK_PARENT_ROWS + 5),
                Value::Float64(1.0),
            ],
        )
        .expect_err("missing parent must be rejected after reopen");
    assert!(
        missing_parent
            .to_string()
            .contains("references missing parent row in users"),
        "unexpected FK error: {missing_parent}"
    );
}

#[test]
fn paged_deferred_foreign_key_rejects_deleted_parent() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-fk-deleted-parent.ddb");
    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
    seed_paged_fk_schema(&db);
    db.execute_with_params(
        "DELETE FROM users WHERE id = $1",
        &[Value::Int64(3)],
    )
    .expect("delete parent row");
    assert_parent_row_source_deferred(&db);

    let deleted_parent = db
        .execute_with_params(
            "INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)",
            &[Value::Int64(3000), Value::Int64(3), Value::Float64(1.0)],
        )
        .expect_err("deleted parent must be rejected");
    assert!(
        deleted_parent
            .to_string()
            .contains("references missing parent row in users"),
        "unexpected FK error: {deleted_parent}"
    );

    db.execute_with_params(
        "INSERT INTO orders (id, user_id, amount) VALUES ($1, $2, $3)",
        &[Value::Int64(3001), Value::Int64(4), Value::Float64(1.0)],
    )
    .expect("existing parent still accepted");
    let count = db
        .execute("SELECT COUNT(*) FROM orders")
        .expect("count child rows");
    assert_eq!(scalar_i64(&count), 1);
}

#[test]
fn paged_join_aggregate_genre_popularity_uses_bounded_join() {
    use crate::exec::{nested_loop_join_pair_count, reset_nested_loop_join_pair_count};

    const GENRES: i64 = 12;
    const MOVIES: i64 = 600;
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-join-aggregate.ddb");
    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
    db.execute("CREATE TABLE genres (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create genres");
    db.execute("CREATE TABLE movies (id INTEGER PRIMARY KEY, title TEXT, rating REAL)")
        .expect("create movies");
    db.execute(
        "CREATE TABLE movie_genres (movie_id INTEGER NOT NULL, genre_id INTEGER NOT NULL)",
    )
    .expect("create movie_genres");
    db.begin_transaction().expect("begin seed");
    for id in 0..GENRES {
        db.execute_with_params(
            "INSERT INTO genres (id, name) VALUES ($1, $2)",
            &[Value::Int64(id), Value::Text(format!("Genre {id:02}"))],
        )
        .expect("insert genre");
    }
    for id in 0..MOVIES {
        db.execute_with_params(
            "INSERT INTO movies (id, title, rating) VALUES ($1, $2, $3)",
            &[
                Value::Int64(id),
                Value::Text(format!("Movie {id:04}")),
                Value::Float64(1.0 + f64::from((id % 50) as u32) / 10.0),
            ],
        )
        .expect("insert movie");
    }
    for id in 0..MOVIES {
        let first = id % GENRES;
        let second = (id * 7 + 3) % GENRES;
        let second = if second == first {
            (first + 1) % GENRES
        } else {
            second
        };
        for genre_id in [first, second] {
            db.execute_with_params(
                "INSERT INTO movie_genres (movie_id, genre_id) VALUES ($1, $2)",
                &[Value::Int64(id), Value::Int64(genre_id)],
            )
            .expect("insert movie genre");
        }
    }
    db.commit_transaction().expect("commit seed");
    db.execute("CREATE INDEX idx_movie_genres_genre ON movie_genres(genre_id)")
        .expect("create genre index");

    let mut expected: BTreeMap<String, (i64, f64)> = BTreeMap::new();
    for id in 0..MOVIES {
        let first = id % GENRES;
        let second = (id * 7 + 3) % GENRES;
        let second = if second == first {
            (first + 1) % GENRES
        } else {
            second
        };
        let rating = 1.0 + f64::from((id % 50) as u32) / 10.0;
        for genre_id in [first, second] {
            let entry = expected
                .entry(format!("Genre {genre_id:02}"))
                .or_insert((0, 0.0));
            entry.0 += 1;
            entry.1 += rating;
        }
    }
    let mut expected_rows = expected
        .into_iter()
        .map(|(name, (count, sum))| (name, count, sum / count as f64))
        .collect::<Vec<_>>();
    expected_rows.sort_by(|left, right| {
        right
            .1
            .cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });

    reset_nested_loop_join_pair_count();
    let result = db
        .execute(
            "SELECT g.name, COUNT(*) AS movie_count, AVG(m.rating) AS avg_rating
             FROM genres g
             JOIN movie_genres mg ON mg.genre_id = g.id
             JOIN movies m ON m.id = mg.movie_id
             GROUP BY g.name
             ORDER BY movie_count DESC, g.name",
        )
        .expect("genre popularity query");
    assert_eq!(result.rows().len(), expected_rows.len());
    for (row, (name, count, avg)) in result.rows().iter().zip(&expected_rows) {
        assert_eq!(row.values().first(), Some(&Value::Text(name.clone())));
        assert_eq!(row.values().get(1), Some(&Value::Int64(*count)));
        let Value::Float64(actual_avg) = row.values()[2] else {
            panic!("expected FLOAT64 average, got {:?}", row.values()[2]);
        };
        assert!(
            (actual_avg - avg).abs() < 1e-9,
            "average mismatch for {name}: {actual_avg} vs {avg}"
        );
    }
    assert_eq!(
        nested_loop_join_pair_count(),
        0,
        "indexed/hashed equi joins must not fall back to a cross-product scan"
    );
}

#[test]
fn paged_multi_reference_cte_join_with_string_agg_uses_bounded_join() {
    use crate::exec::{nested_loop_join_pair_count, reset_nested_loop_join_pair_count};

    const PEOPLE: i64 = 120;
    const MOVIES: i64 = 400;
    const ROLES: i64 = 3_000;
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-cte-join.ddb");
    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
    db.execute("CREATE TABLE movies (id INTEGER PRIMARY KEY, title TEXT, rating REAL)")
        .expect("create movies");
    db.execute(
        "CREATE TABLE roles (id INTEGER PRIMARY KEY, person_id INTEGER NOT NULL, movie_id INTEGER NOT NULL, job TEXT NOT NULL)",
    )
    .expect("create roles");
    db.begin_transaction().expect("begin seed");
    for id in 0..MOVIES {
        db.execute_with_params(
            "INSERT INTO movies (id, title, rating) VALUES ($1, $2, $3)",
            &[
                Value::Int64(id),
                Value::Text(format!("Film-{id:04}")),
                Value::Float64(1.0 + f64::from((id % 40) as u32) / 10.0),
            ],
        )
        .expect("insert movie");
    }
    for id in 0..ROLES {
        let movie_id = id % MOVIES;
        db.execute_with_params(
            "INSERT INTO roles (id, person_id, movie_id, job) VALUES ($1, $2, $3, $4)",
            &[
                Value::Int64(id),
                Value::Int64(id % PEOPLE),
                Value::Int64(movie_id),
                Value::Text(if id % 5 == 0 { "Director" } else { "Actor" }.to_string()),
            ],
        )
        .expect("insert role");
    }
    db.commit_transaction().expect("commit seed");
    db.execute("CREATE INDEX idx_roles_movie ON roles(movie_id)")
        .expect("create roles index");

    let mut expected: BTreeMap<i64, (i64, f64, Vec<String>)> = BTreeMap::new();
    for id in 0..ROLES {
        if id % 5 != 0 {
            continue;
        }
        let person_id = id % PEOPLE;
        let movie_id = id % MOVIES;
        let rating = 1.0 + f64::from((movie_id % 40) as u32) / 10.0;
        let entry = expected.entry(person_id).or_default();
        entry.0 += 1;
        entry.1 += rating;
        entry.2.push(format!("Film-{movie_id:04}"));
    }
    for (_, _, titles) in expected.values_mut() {
        titles.sort();
    }

    reset_nested_loop_join_pair_count();
    let result = db
        .execute(
            "WITH directed AS (
                 SELECT r.person_id, r.movie_id, m.title, m.rating
                 FROM roles r
                 JOIN movies m ON m.id = r.movie_id
                 WHERE r.job = 'Director'
             ),
             top_dirs AS (
                 SELECT person_id, COUNT(*) AS films, AVG(rating) AS avg_rating
                 FROM directed
                 GROUP BY person_id
                 HAVING COUNT(*) >= 2
             )
             SELECT d.person_id, d.films, d.avg_rating,
                    STRING_AGG(dir.title, ', ') AS titles
             FROM top_dirs d
             JOIN directed dir ON dir.person_id = d.person_id
             GROUP BY d.person_id, d.films, d.avg_rating
             ORDER BY d.avg_rating DESC
             LIMIT 20",
        )
        .expect("directors CTE query");
    assert_eq!(result.rows().len(), 20);
    let mut previous_avg = f64::INFINITY;
    for row in result.rows() {
        let Value::Int64(person_id) = row.values()[0] else {
            panic!("expected INT64 person id");
        };
        let (films, sum, expected_titles) = expected
            .get(&person_id)
            .expect("person should qualify as a top director");
        assert_eq!(row.values()[1], Value::Int64(*films));
        let Value::Float64(avg) = row.values()[2] else {
            panic!("expected FLOAT64 average");
        };
        assert!((avg - sum / *films as f64).abs() < 1e-9);
        assert!(
            avg <= previous_avg,
            "results must be ordered by descending average rating"
        );
        previous_avg = avg;
        let Value::Text(titles) = &row.values()[3] else {
            panic!("expected TEXT aggregate titles");
        };
        let mut actual_titles = titles.split(", ").map(str::to_string).collect::<Vec<_>>();
        actual_titles.sort();
        assert_eq!(&actual_titles, expected_titles);
    }
    assert_eq!(
        nested_loop_join_pair_count(),
        0,
        "multi-reference CTE joins must not fall back to a cross-product scan"
    );
}

#[test]
fn paged_grouped_numeric_aggregate_btree_index_ranges_and_empty_bounds() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-grouped-agg-index.ddb");
    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, seq INTEGER, amount REAL)")
        .expect("create items");
    db.execute("CREATE INDEX idx_items_seq ON items(seq)")
        .expect("create index");

    let mut txn = db.transaction().expect("begin insert txn");
    let insert = txn
        .prepare("INSERT INTO items (id, grp, seq, amount) VALUES ($1, $2, $3, $4)")
        .expect("prepare insert");
    for id in 0..160_i64 {
        let grp = id % 4;
        let seq = if id % 25 == 0 {
            Value::Null
        } else {
            Value::Int64(id)
        };
        insert
            .execute_in(
                &mut txn,
                &[
                    Value::Int64(id),
                    Value::Int64(grp),
                    seq,
                    Value::Float64(id as f64 * 1.5),
                ],
            )
            .expect("insert item");
    }
    txn.commit().expect("commit items");

    let grouped_sql =
        "SELECT grp, COUNT(*), SUM(amount) FROM items WHERE seq >= $1 AND seq <= $2 GROUP BY grp ORDER BY grp";

    let inverted = db
        .execute_with_params(grouped_sql, &[Value::Int64(100), Value::Int64(10)])
        .expect("inverted grouped range");
    assert!(
        inverted.rows().is_empty(),
        "inverted range should return no grouped rows"
    );

    let selective = db
        .execute_with_params(grouped_sql, &[Value::Int64(10), Value::Int64(29)])
        .expect("selective grouped range");
    let mut expected_selective: BTreeMap<i64, (i64, f64)> = BTreeMap::new();
    for id in 10..=29_i64 {
        if id % 25 == 0 {
            continue;
        }
        let entry = expected_selective.entry(id % 4).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += id as f64 * 1.5;
    }
    assert_eq!(selective.rows().len(), expected_selective.len());
    for (row, (grp, (cnt, sum))) in selective.rows().iter().zip(expected_selective.iter()) {
        assert_eq!(row.values()[0], Value::Int64(*grp));
        assert_eq!(row.values()[1], Value::Int64(*cnt));
        let Value::Float64(actual_sum) = row.values()[2] else {
            panic!("expected FLOAT64 sum");
        };
        assert!((actual_sum - *sum).abs() < 1e-9);
    }

    let broad = db
        .execute_with_params(grouped_sql, &[Value::Int64(0), Value::Int64(159)])
        .expect("broad grouped range");
    let mut expected_broad: BTreeMap<i64, (i64, f64)> = BTreeMap::new();
    for id in 0..=159_i64 {
        if id % 25 == 0 {
            continue;
        }
        let entry = expected_broad.entry(id % 4).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += id as f64 * 1.5;
    }
    assert_eq!(broad.rows().len(), expected_broad.len());
    for (row, (grp, (cnt, sum))) in broad.rows().iter().zip(expected_broad.iter()) {
        assert_eq!(row.values()[0], Value::Int64(*grp));
        assert_eq!(row.values()[1], Value::Int64(*cnt));
        let Value::Float64(actual_sum) = row.values()[2] else {
            panic!("expected FLOAT64 sum");
        };
        assert!((actual_sum - *sum).abs() < 1e-9);
    }

    let residual_grouped = db
        .execute_with_params(
            "SELECT grp, COUNT(*), SUM(amount) FROM items \
             WHERE seq >= $1 AND seq <= $2 AND amount < $3 GROUP BY grp ORDER BY grp",
            &[
                Value::Int64(0),
                Value::Int64(159),
                Value::Float64(100.0),
            ],
        )
        .expect("residual grouped range");
    let mut expected_residual: BTreeMap<i64, (i64, f64)> = BTreeMap::new();
    for id in 0..=159_i64 {
        if id % 25 == 0 || id as f64 * 1.5 >= 100.0 {
            continue;
        }
        let entry = expected_residual.entry(id % 4).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += id as f64 * 1.5;
    }
    assert_eq!(residual_grouped.rows().len(), expected_residual.len());
    for (row, (grp, (cnt, sum))) in residual_grouped
        .rows()
        .iter()
        .zip(expected_residual.iter())
    {
        assert_eq!(row.values()[0], Value::Int64(*grp));
        assert_eq!(row.values()[1], Value::Int64(*cnt));
        let Value::Float64(actual_sum) = row.values()[2] else {
            panic!("expected FLOAT64 sum");
        };
        assert!((actual_sum - *sum).abs() < 1e-9);
    }

    let ungrouped_empty = db
        .execute_with_params(
            "SELECT COUNT(*), SUM(amount) FROM items WHERE seq >= $1 AND seq <= $2",
            &[Value::Int64(100), Value::Int64(10)],
        )
        .expect("ungrouped inverted range");
    assert_eq!(ungrouped_empty.rows().len(), 1);
    assert_eq!(ungrouped_empty.rows()[0].values()[0], Value::Int64(0));
    assert_eq!(ungrouped_empty.rows()[0].values()[1], Value::Null);
}

#[test]
fn paged_repeated_updates_overlay_compaction_and_zero_budget_cache() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-overlay-compaction.ddb");
    let row_count = 180_i64;

    {
        let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
        db.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)")
            .expect("create kv");
        let mut txn = db.transaction().expect("begin insert");
        let insert = txn
            .prepare("INSERT INTO kv (id, val, note) VALUES ($1, $2, $3)")
            .expect("prepare insert");
        for id in 0..row_count {
            insert
                .execute_in(
                    &mut txn,
                    &[
                        Value::Int64(id),
                        Value::Int64(id),
                        Value::Text(format!("init-{id}")),
                    ],
                )
                .expect("insert kv");
        }
        txn.commit().expect("commit kv");

        // Re-update the same row multiple times across commits (stays in overlay without compacting).
        for step in 1..=5_i64 {
            db.execute_with_params(
                "UPDATE kv SET val = $1, note = $2 WHERE id = $3",
                &[
                    Value::Int64(10_000 + step),
                    Value::Text(format!("hot-{step}")),
                    Value::Int64(0),
                ],
            )
            .expect("update hot row");
        }

        // Update 150 distinct rows in the same chunk to trigger overlay compaction (> 128 overlay rows).
        let upd = db
            .prepare("UPDATE kv SET val = $1, note = $2 WHERE id = $3")
            .expect("prepare update");
        for id in 1..=150_i64 {
            db.begin_transaction().expect("begin update txn");
            upd.execute(&[
                Value::Int64(id * 100),
                Value::Text(format!("compacted-{id}")),
                Value::Int64(id),
            ])
            .expect("update distinct row");
            db.commit_transaction().expect("commit update txn");
        }

        // Delete one updated row and update one compacted row afterwards.
        db.execute_with_params("DELETE FROM kv WHERE id = $1", &[Value::Int64(10)])
            .expect("delete overlay/compacted row");
        db.execute_with_params(
            "UPDATE kv SET val = $1 WHERE id = $2",
            &[Value::Int64(777_777), Value::Int64(20)],
        )
        .expect("re-update row after compaction");

        let cnt = db
            .execute("SELECT COUNT(*) FROM kv")
            .expect("count before reopen");
        assert_eq!(scalar_i64(&cnt), row_count - 1);
    }

    // Reopen with zero cache budget and verify manifest cache stays disabled while rows match.
    let zero_cache_config = DbConfig {
        cache_size_mb: 0,
        ..paged_deferred_fk_config()
    };
    let db = Db::open_or_create(&path, zero_cache_config).expect("reopen db");
    let cnt = db
        .execute("SELECT COUNT(*) FROM kv")
        .expect("count after reopen");
    assert_eq!(scalar_i64(&cnt), row_count - 1);

    let r0 = db
        .execute_with_params("SELECT val, note FROM kv WHERE id = $1", &[Value::Int64(0)])
        .expect("select hot row");
    assert_eq!(r0.rows()[0].values()[0], Value::Int64(10_005));
    assert_eq!(r0.rows()[0].values()[1], Value::Text("hot-5".to_string()));

    let r20 = db
        .execute_with_params("SELECT val FROM kv WHERE id = $1", &[Value::Int64(20)])
        .expect("select re-updated row");
    assert_eq!(r20.rows()[0].values()[0], Value::Int64(777_777));

    let r150 = db
        .execute_with_params("SELECT val, note FROM kv WHERE id = $1", &[Value::Int64(150)])
        .expect("select row 150");
    assert_eq!(r150.rows()[0].values()[0], Value::Int64(15_000));
    assert_eq!(
        r150.rows()[0].values()[1],
        Value::Text("compacted-150".to_string())
    );

    let deleted = db
        .execute_with_params("SELECT id FROM kv WHERE id = $1", &[Value::Int64(10)])
        .expect("select deleted row");
    assert!(deleted.rows().is_empty());

    let runtime = db.inner.engine.read().expect("runtime read lock");
    let state = *runtime
        .persisted_tables
        .get("kv")
        .expect("persisted kv state");
    assert!(
        runtime.get_cached_paged_manifest("kv", state).is_none(),
        "zero cache budget must not retain runtime paged manifests"
    );
}

#[test]
fn paged_fk_deletes_preserve_index_freshness_and_restrict() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir.path().join("paged-fk-delete-index-freshness.ddb");
    let db = Db::open_or_create(&path, paged_deferred_fk_config()).expect("create db");
    seed_paged_fk_schema(&db);
    db.execute("CREATE INDEX idx_orders_user_id ON orders(user_id)")
        .expect("create child index");
    batch_insert_child_rows(&db, 0, 200);

    // Update one child row into overlay before deleting both overlay and base child rows.
    db.execute_with_params(
        "UPDATE orders SET amount = $1 WHERE id = $2",
        &[Value::Float64(99.5), Value::Int64(1)],
    )
    .expect("update child row to overlay");

    // Deleting a referenced parent must still fail with FK restrict error.
    let fk_err = db
        .execute_with_params("DELETE FROM users WHERE id = $1", &[Value::Int64(1)])
        .expect_err("referenced parent delete must fail");
    assert!(
        fk_err
            .to_string()
            .to_ascii_lowercase()
            .contains("foreign key"),
        "unexpected FK error: {fk_err}"
    );

    // Delete child rows (id=1 is overlay, id=100 is base) and an unreferenced parent (id=500).
    db.execute_with_params("DELETE FROM orders WHERE id = $1", &[Value::Int64(1)])
        .expect("delete overlay child row");
    db.execute_with_params("DELETE FROM orders WHERE id = $1", &[Value::Int64(100)])
        .expect("delete base child row");
    db.execute_with_params("DELETE FROM users WHERE id = $1", &[Value::Int64(500)])
        .expect("delete unreferenced parent row");

    {
        let runtime = db.inner.engine.read().expect("runtime read lock");
        assert!(
            runtime.catalog.indexes.values().all(|idx| idx.fresh),
            "incremental paged deletes must keep secondary indexes fresh"
        );
    }

    let remaining = db
        .execute("SELECT COUNT(*) FROM orders")
        .expect("count orders");
    assert_eq!(scalar_i64(&remaining), 198);
    // Row id=1 was the only child referencing user_id=1 (since 200 < 1200),
    // so deleting parent id=1 must now succeed.
    db.execute_with_params("DELETE FROM users WHERE id = $1", &[Value::Int64(1)])
        .expect("delete now-unreferenced parent");
}
