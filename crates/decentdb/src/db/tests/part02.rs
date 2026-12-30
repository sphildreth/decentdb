#[test]
fn spatial_geography_points_and_indexed_radius_query() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE places(
                id INT PRIMARY KEY,
                name TEXT,
                geog GEOGRAPHY(POINT,4326)
            )",
    )
    .expect("create places");
    db.execute("CREATE INDEX places_geog_spatial ON places USING spatial (geog)")
        .expect("create spatial index");
    db.execute(
        "INSERT INTO places VALUES
                (1, 'austin', ST_GeogPoint(-97.7431, 30.2672)),
                (2, 'dallas', ST_GeogPoint(-96.7970, 32.7767)),
                (3, 'houston', ST_GeogPoint(-95.3698, 29.7604))",
    )
    .expect("insert places");

    let nearby = db
        .execute(
            "SELECT id FROM places
                 WHERE ST_DWithin(geog, ST_GeogPoint(-97.7431, 30.2672), 5000)
                 ORDER BY id",
        )
        .expect("radius query");
    assert_eq!(nearby.rows().len(), 1);
    assert_eq!(nearby.rows()[0].values(), &[Value::Int64(1)]);

    let accessors = db
        .execute("SELECT ST_SRID(geog), ST_X(geog), ST_Y(geog) FROM places WHERE id = 1")
        .expect("spatial accessors");
    assert_eq!(accessors.rows()[0].values()[0], Value::Int64(4326));
    assert!(
        matches!(accessors.rows()[0].values()[1], Value::Float64(x) if (x + 97.7431).abs() < 1e-9)
    );
    assert!(
        matches!(accessors.rows()[0].values()[2], Value::Float64(y) if (y - 30.2672).abs() < 1e-9)
    );

    let explain = db
        .execute(
            "EXPLAIN SELECT id FROM places
                 WHERE ST_DWithin(geog, ST_GeogPoint(-97.7431, 30.2672), 5000)",
        )
        .expect("explain spatial filter");
    assert!(
        explain
            .explain_lines()
            .iter()
            .any(|line| line.contains("SpatialFilter"))
    );

    let knn = db
        .execute(
            "EXPLAIN SELECT id FROM places
                 ORDER BY geog <-> ST_GeogPoint(-97.7431, 30.2672)
                 LIMIT 1",
        )
        .expect("explain spatial knn");
    assert!(
        knn.explain_lines()
            .iter()
            .any(|line| line.contains("SpatialKnn"))
    );
}

#[test]
fn spatial_geometry_polygons_predicates_and_measurements() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE regions(
                id INT PRIMARY KEY,
                area GEOMETRY(POLYGON,0)
            )",
    )
    .expect("create regions");
    db.execute("CREATE INDEX regions_area_spatial ON regions USING spatial (area)")
        .expect("create spatial index");
    db.execute(
        "INSERT INTO regions VALUES
             (1, ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'))",
    )
    .expect("insert polygon");

    let result = db
        .execute(
            "SELECT
                    ST_Contains(area, ST_GeomFromText('POINT(2 2)')),
                    ST_Within(ST_GeomFromText('POINT(2 2)'), area),
                    ST_Intersects(area, ST_GeomFromText('POINT(12 12)')),
                    ST_Area(area)
                 FROM regions
                 WHERE ST_Intersects(area, ST_GeomFromText('POINT(2 2)'))",
        )
        .expect("polygon predicates");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values()[0], Value::Bool(true));
    assert_eq!(result.rows()[0].values()[1], Value::Bool(true));
    assert_eq!(result.rows()[0].values()[2], Value::Bool(false));
    assert!(
        matches!(result.rows()[0].values()[3], Value::Float64(area) if (area - 100.0).abs() < 1e-9)
    );
}

#[test]
fn spatial_geometry_point_in_polygon_join_uses_spatial_index() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE houses(
                id INT PRIMARY KEY,
                location GEOMETRY(POINT,0)
            )",
    )
    .expect("create houses");
    db.execute(
        "CREATE TABLE zones(
                id INT PRIMARY KEY,
                boundary GEOMETRY(POLYGON,0)
            )",
    )
    .expect("create zones");
    db.execute("CREATE INDEX zones_boundary_spatial ON zones USING spatial(boundary)")
        .expect("create spatial index");
    db.execute(
        "INSERT INTO houses VALUES
                (1, ST_GeomFromText('POINT(2 2)')),
                (2, ST_GeomFromText('POINT(12 12)')),
                (3, ST_GeomFromText('POINT(22 22)'))",
    )
    .expect("insert houses");
    db.execute(
        "INSERT INTO zones VALUES
                (10, ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')),
                (20, ST_GeomFromText('POLYGON((10 10,20 10,20 20,10 20,10 10))'))",
    )
    .expect("insert zones");

    let result = db
        .execute(
            "SELECT h.id, z.id
                 FROM houses h JOIN zones z
                   ON ST_Contains(z.boundary, h.location)",
        )
        .expect("spatial join");
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[Value::Int64(1), Value::Int64(10)]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[Value::Int64(2), Value::Int64(20)]
    );

    let explain = db
        .execute(
            "EXPLAIN SELECT h.id, z.id
                 FROM houses h JOIN zones z
                   ON ST_Contains(z.boundary, h.location)",
        )
        .expect("explain spatial join");
    assert!(
        explain
            .explain_lines()
            .iter()
            .any(|line| line.contains("SpatialJoin"))
    );
}

#[test]
fn spatial_schema_values_and_indexes_persist_after_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("spatial.ddb");
    let path = path.to_string_lossy().to_string();
    {
        let db = Db::open_or_create(&path, DbConfig::default()).expect("open db");
        db.execute(
            "CREATE TABLE places(
                    id INT PRIMARY KEY,
                    geog GEOGRAPHY(POINT,4326)
                )",
        )
        .expect("create places");
        db.execute("CREATE INDEX idx_places_geog ON places USING spatial(geog)")
            .expect("create spatial index");
        db.execute("INSERT INTO places VALUES (1, ST_GeogPoint(-97.7431, 30.2672))")
            .expect("insert place");
    }

    let db = Db::open_or_create(&path, DbConfig::default()).expect("reopen db");
    let result = db
        .execute(
            "SELECT ST_SRID(geog), ST_DWithin(geog, ST_GeogPoint(-97.7431, 30.2672), 1)
                 FROM places",
        )
        .expect("query reopened spatial data");
    assert_eq!(result.rows().len(), 1);
    assert_eq!(result.rows()[0].values()[0], Value::Int64(4326));
    assert_eq!(result.rows()[0].values()[1], Value::Bool(true));

    let indexes = db.list_indexes().expect("list indexes");
    assert!(
        indexes
            .iter()
            .any(|index| index.name == "idx_places_geog" && index.kind == "spatial")
    );
}

#[test]
fn pragma_table_info_query() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t(id INT PRIMARY KEY, name TEXT DEFAULT 'anon')")
        .expect("create table");

    let result = db.execute("PRAGMA table_info(t)").expect("table_info");
    assert_eq!(
        result.columns(),
        &[
            "cid".to_string(),
            "name".to_string(),
            "type".to_string(),
            "notnull".to_string(),
            "dflt_value".to_string(),
            "pk".to_string()
        ]
    );
    assert_eq!(result.rows().len(), 2);
    assert_eq!(
        result.rows()[0].values(),
        &[
            Value::Int64(0),
            Value::Text("id".to_string()),
            Value::Text("INT64".to_string()),
            Value::Int64(1),
            Value::Null,
            Value::Int64(1)
        ]
    );
    assert_eq!(
        result.rows()[1].values(),
        &[
            Value::Int64(1),
            Value::Text("name".to_string()),
            Value::Text("TEXT".to_string()),
            Value::Int64(0),
            Value::Text("'anon'".to_string()),
            Value::Int64(0)
        ]
    );
}

#[test]
fn pragma_table_info_assignment_is_rejected() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let error = db
        .execute("PRAGMA table_info = 1")
        .expect_err("assignment should fail");
    assert!(
        error.to_string().contains("does not support assignment"),
        "unexpected error: {error}"
    );
}

#[test]
fn pragma_assignments_are_limited() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let page_size_noop = db.execute("PRAGMA page_size = 4096");
    assert!(
        page_size_noop.is_ok(),
        "expected no-op assignment to succeed"
    );

    let cache_size_error = db
        .execute("PRAGMA cache_size = 8")
        .expect_err("cache_size assignment should fail");
    assert!(
        cache_size_error
            .to_string()
            .contains("cannot be changed on an open connection")
    );

    let integrity_assignment_error = db
        .execute("PRAGMA integrity_check = 1")
        .expect_err("integrity_check assignment should fail");
    assert!(
        integrity_assignment_error
            .to_string()
            .contains("does not support assignment")
    );
}

#[test]
fn unsupported_pragma_reports_sql_error() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    let error = db
        .execute("PRAGMA auto_vacuum")
        .expect_err("unsupported pragma should fail");
    assert!(error.to_string().contains("not supported"));
}

#[test]
fn pragma_compat_queries_are_implemented() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t(id INT PRIMARY KEY, val TEXT)")
        .expect("create table");
    assert_eq!(
        db.execute("PRAGMA quick_check")
            .expect("quick_check")
            .rows()[0]
            .values(),
        &[Value::Text("ok".to_string())]
    );
    assert_eq!(
        db.execute("PRAGMA foreign_keys")
            .expect("foreign_keys")
            .rows()[0]
            .values(),
        &[Value::Int64(1)]
    );
    assert_eq!(
        db.execute("PRAGMA journal_mode")
            .expect("journal_mode")
            .rows()[0]
            .values(),
        &[Value::Text("wal".to_string())]
    );
    assert_eq!(
        db.execute("PRAGMA synchronous")
            .expect("synchronous")
            .rows()[0]
            .values(),
        &[Value::Int64(2)]
    );
    assert_eq!(
        db.execute("PRAGMA schema_version")
            .expect("schema_version")
            .rows()[0]
            .values(),
        &[Value::Int64(1)]
    );
    assert_eq!(
        db.execute("PRAGMA encoding").expect("encoding").rows()[0].values(),
        &[Value::Text("UTF-8".to_string())]
    );
    assert_eq!(
        db.execute("PRAGMA locking_mode")
            .expect("locking_mode")
            .rows()[0]
            .values(),
        &[Value::Text("normal".to_string())]
    );
    assert_eq!(
        db.execute("PRAGMA temp_store").expect("temp_store").rows()[0].values(),
        &[Value::Int64(1)]
    );
}

#[test]
fn pragma_pragma_assignment_compatibility_is_narrow() {
    let wal_async = DbConfig {
        wal_sync_mode: WalSyncMode::AsyncCommit { interval_ms: 16 },
        ..DbConfig::default()
    };
    let normal_db = Db::open_or_create(":memory:", DbConfig::default())
        .expect("open database for full-mode sync test");
    let normal_assign = normal_db.execute("PRAGMA synchronous = FULL");
    assert!(normal_assign.is_ok(), "expected sync mode match to succeed");
    let async_db =
        Db::open_or_create(":memory:", wal_async).expect("open database for normal-mode sync test");
    let async_assign = async_db.execute("PRAGMA synchronous = NORMAL");
    assert!(
        async_assign.is_ok(),
        "expected async mode sync update to succeed"
    );
    let off_reject = normal_db
        .execute("PRAGMA synchronous = OFF")
        .expect_err("unsafe sync assignment should fail");
    assert!(off_reject.to_string().contains("reopening"));

    assert!(
        normal_db
            .execute("PRAGMA foreign_keys = ON")
            .expect("foreign keys no-op")
            .affected_rows()
            == 0
    );
    assert!(
        normal_db
            .execute("PRAGMA foreign_keys = TRUE")
            .expect("foreign keys no-op")
            .affected_rows()
            == 0
    );
    let foreign_keys_off = normal_db
        .execute("PRAGMA foreign_keys = OFF")
        .expect_err("disabling foreign_keys should fail");
    assert!(
        foreign_keys_off
            .to_string()
            .contains("cannot disable foreign key enforcement")
    );

    assert_eq!(
        normal_db
            .execute("PRAGMA journal_mode = wal")
            .expect("journal_mode wal")
            .rows()[0]
            .values(),
        &[Value::Text("wal".to_string())]
    );
    let journal_mode_reject = normal_db
        .execute("PRAGMA journal_mode = OFF")
        .expect_err("unsupported journal mode should fail");
    assert!(
        journal_mode_reject
            .to_string()
            .contains("supports only WAL")
    );

    assert!(
        normal_db
            .execute("PRAGMA encoding = utf8")
            .expect("encoding utf-8")
            .affected_rows()
            == 0
    );
    let encoding_reject = normal_db
        .execute("PRAGMA encoding = latin1")
        .expect_err("non-UTF8 encoding should fail");
    assert!(
        encoding_reject
            .to_string()
            .contains("can only be set to UTF-8")
    );

    assert!(
        normal_db
            .execute("PRAGMA locking_mode = normal")
            .expect("locking mode")
            .affected_rows()
            == 0
    );
    let locking_mode_reject = normal_db
        .execute("PRAGMA locking_mode = exclusive")
        .expect_err("unsupported locking mode should fail");
    assert!(
        locking_mode_reject
            .to_string()
            .contains("supports only NORMAL")
    );

    assert!(
        normal_db
            .execute("PRAGMA temp_store = 1")
            .expect("temp_store")
            .affected_rows()
            == 0
    );
    assert!(
        normal_db
            .execute("PRAGMA temp_store = DEFAULT")
            .expect("temp_store")
            .affected_rows()
            == 0
    );
    let temp_store_reject = normal_db
        .execute("PRAGMA temp_store = memory")
        .expect_err("unsupported temp_store should fail");
    assert!(temp_store_reject.to_string().contains("not supported"));
}

#[test]
fn pragma_main_and_temp_qualifiers_are_supported() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE main_table(id INT)")
        .expect("create main table");
    db.execute("CREATE TEMP TABLE temp_table(id INT)")
        .expect("create temp table");

    assert_eq!(
        db.execute("PRAGMA main.table_info(main_table)")
            .expect("main.schema-qualified table_info")
            .rows()
            .len(),
        1
    );
    assert_eq!(
        db.execute("PRAGMA temp.table_info(temp_table)")
            .expect("temp.schema-qualified table_info")
            .rows()
            .len(),
        1
    );

    let unsupported_schema = db
        .execute("PRAGMA foo.table_info(main_table)")
        .expect_err("unsupported pragma schema qualifier");
    assert!(
        unsupported_schema
            .to_string()
            .contains("unsupported PRAGMA schema qualifier")
    );
}

#[test]
fn pragma_extended_compatibility_surface_is_implemented() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.execute("CREATE TABLE parent(id INT PRIMARY KEY)")?;
    db.execute(
        "CREATE TABLE child(
                id INT PRIMARY KEY,
                parent_id INT REFERENCES parent(id) ON DELETE CASCADE ON UPDATE SET NULL,
                name TEXT,
                doubled INT GENERATED ALWAYS AS (id * 2) STORED
            )",
    )?;
    db.execute("CREATE INDEX child_name_idx ON child(name) INCLUDE(parent_id)")?;

    let xinfo = db.execute("PRAGMA table_xinfo(child)")?;
    assert_eq!(
        xinfo.columns(),
        &[
            "cid".to_string(),
            "name".to_string(),
            "type".to_string(),
            "notnull".to_string(),
            "dflt_value".to_string(),
            "pk".to_string(),
            "hidden".to_string()
        ]
    );
    assert!(xinfo.rows().iter().any(|row| {
        row.values()[1] == Value::Text("doubled".to_string()) && row.values()[6] == Value::Int64(3)
    }));

    let table_list = db.execute("PRAGMA table_list")?;
    assert!(table_list.rows().iter().any(|row| {
        row.values()[0] == Value::Text("main".to_string())
            && row.values()[1] == Value::Text("child".to_string())
            && row.values()[2] == Value::Text("table".to_string())
            && row.values()[3] == Value::Int64(4)
    }));

    let index_list = db.execute("PRAGMA index_list(child)")?;
    assert!(
        index_list
            .rows()
            .iter()
            .any(|row| row.values()[1] == Value::Text("child_name_idx".to_string()))
    );

    let index_xinfo = db.execute("PRAGMA index_xinfo(child_name_idx)")?;
    assert!(index_xinfo.rows().iter().any(|row| {
        row.values()[2] == Value::Text("parent_id".to_string())
            && row.values()[5] == Value::Int64(0)
    }));

    let foreign_keys = db.execute("PRAGMA foreign_key_list(child)")?;
    assert_eq!(foreign_keys.rows().len(), 1);
    assert_eq!(
        foreign_keys.rows()[0].values()[2],
        Value::Text("parent".to_string())
    );
    assert_eq!(
        foreign_keys.rows()[0].values()[6],
        Value::Text("CASCADE".to_string())
    );

    let checkpoint = db.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        checkpoint.columns(),
        &[
            "busy".to_string(),
            "log".to_string(),
            "checkpointed".to_string()
        ]
    );
    assert!(
        checkpoint.rows()[0]
            .values()
            .iter()
            .all(|value| matches!(value, Value::Int64(v) if *v >= 0))
    );

    assert_eq!(
        db.execute("PRAGMA busy_timeout")?.rows()[0].values(),
        &[Value::Int64(0)]
    );
    db.execute("PRAGMA busy_timeout = 1250")?;
    assert_eq!(
        db.execute("PRAGMA busy_timeout")?.rows()[0].values(),
        &[Value::Int64(1_250)]
    );
    assert_eq!(
        db.execute("PRAGMA journal_mode = WAL")?.rows()[0].values(),
        &[Value::Text("wal".to_string())]
    );
    Ok(())
}

#[test]
fn application_metadata_pragmas_are_durable_and_transactional() -> Result<()> {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("application-pragmas.ddb");
    {
        let db = Db::open_or_create(&path, DbConfig::default())?;
        assert_eq!(
            db.execute("PRAGMA user_version")?.rows()[0].values(),
            &[Value::Int64(0)]
        );
        db.execute("PRAGMA user_version = 42")?;
        db.execute("PRAGMA application_id = -7")?;
        db.execute("BEGIN")?;
        db.execute("PRAGMA user_version = 99")?;
        assert_eq!(
            db.execute("PRAGMA user_version")?.rows()[0].values(),
            &[Value::Int64(99)]
        );
        db.execute("ROLLBACK")?;
        assert_eq!(
            db.execute("PRAGMA user_version")?.rows()[0].values(),
            &[Value::Int64(42)]
        );
    }

    let reopened = Db::open_or_create(&path, DbConfig::default())?;
    assert_eq!(
        reopened.execute("PRAGMA user_version")?.rows()[0].values(),
        &[Value::Int64(42)]
    );
    assert_eq!(
        reopened.execute("PRAGMA application_id")?.rows()[0].values(),
        &[Value::Int64(-7)]
    );
    let out_of_range = reopened
        .execute("PRAGMA user_version = 2147483648")
        .expect_err("out-of-range user_version should fail");
    assert!(out_of_range.to_string().contains("signed 32-bit"));
    Ok(())
}

#[test]
fn compatibility_catalog_views_and_pragma_table_functions_work() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.execute("CREATE TABLE audit(id INT)")?;
    db.execute("CREATE TABLE users(id INT PRIMARY KEY, name TEXT)")?;
    db.execute("CREATE INDEX users_name_idx ON users(name)")?;
    db.execute("CREATE VIEW user_names AS SELECT name FROM users")?;
    db.execute(
        "CREATE TRIGGER users_ai AFTER INSERT ON users
             FOR EACH ROW EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO audit VALUES (1)')",
    )?;
    db.execute("CREATE TEMP TABLE temp_users(id INT)")?;
    db.execute("CREATE TEMP VIEW temp_user_ids AS SELECT id FROM temp_users")?;

    let schema = db.execute("SELECT type, name, tbl_name FROM sqlite_schema ORDER BY name")?;
    let schema_rows = schema
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect::<Vec<_>>();
    assert!(schema_rows.contains(&vec![
        Value::Text("table".to_string()),
        Value::Text("users".to_string()),
        Value::Text("users".to_string())
    ]));
    assert!(schema_rows.contains(&vec![
        Value::Text("index".to_string()),
        Value::Text("users_name_idx".to_string()),
        Value::Text("users".to_string())
    ]));
    assert!(schema_rows.contains(&vec![
        Value::Text("view".to_string()),
        Value::Text("user_names".to_string()),
        Value::Text("user_names".to_string())
    ]));
    assert!(schema_rows.contains(&vec![
        Value::Text("trigger".to_string()),
        Value::Text("users_ai".to_string()),
        Value::Text("users".to_string())
    ]));
    assert!(!schema_rows.iter().any(|row| {
        row.iter()
            .any(|value| matches!(value, Value::Text(text) if text.starts_with("__decentdb_")))
    }));

    let temp_schema = db.execute("SELECT type, name FROM temp.sqlite_schema ORDER BY name")?;
    assert!(temp_schema.rows().iter().any(|row| {
        row.values()[0] == Value::Text("table".to_string())
            && row.values()[1] == Value::Text("temp_users".to_string())
    }));
    assert!(temp_schema.rows().iter().any(|row| {
        row.values()[0] == Value::Text("view".to_string())
            && row.values()[1] == Value::Text("temp_user_ids".to_string())
    }));
    assert!(db
            .execute("INSERT INTO sqlite_schema(type, name, tbl_name, rootpage, sql) VALUES ('table', 'x', 'x', 0, NULL)")
            .is_err());

    let table_info = db.execute("SELECT name FROM pragma_table_info('users') WHERE pk = 1")?;
    assert_eq!(
        table_info.rows()[0].values(),
        &[Value::Text("id".to_string())]
    );
    let table_list =
        db.execute("SELECT name FROM pragma_table_list() WHERE schema = 'main' ORDER BY name")?;
    assert!(
        table_list
            .rows()
            .iter()
            .any(|row| row.values()[0] == Value::Text("users".to_string()))
    );
    let index_info = db.execute("SELECT name FROM pragma_index_info('users_name_idx')")?;
    assert_eq!(
        index_info.rows()[0].values(),
        &[Value::Text("name".to_string())]
    );
    let databases = db.execute("SELECT name FROM pragma_database_list()")?;
    assert_eq!(
        databases.rows()[0].values(),
        &[Value::Text("main".to_string())]
    );
    Ok(())
}

#[test]
fn information_schema_views_expose_minimal_metadata() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.execute("CREATE SCHEMA app")?;
    db.execute("CREATE TABLE users(id INT PRIMARY KEY, name TEXT NOT NULL)")?;
    db.execute("CREATE VIEW user_names AS SELECT name FROM users")?;
    db.execute("CREATE TEMP TABLE temp_users(id INT)")?;

    let schemata =
        db.execute("SELECT schema_name FROM information_schema.schemata ORDER BY schema_name")?;
    let schema_names = schemata
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect::<Vec<_>>();
    assert!(schema_names.contains(&Value::Text("app".to_string())));
    assert!(schema_names.contains(&Value::Text("main".to_string())));
    assert!(schema_names.contains(&Value::Text("temp".to_string())));

    let tables = db.execute(
            "SELECT table_schema, table_name, table_type FROM information_schema.tables ORDER BY table_name",
        )?;
    assert!(tables.rows().iter().any(|row| {
        row.values()
            == [
                Value::Text("main".to_string()),
                Value::Text("users".to_string()),
                Value::Text("BASE TABLE".to_string()),
            ]
    }));
    assert!(tables.rows().iter().any(|row| {
        row.values()
            == [
                Value::Text("temp".to_string()),
                Value::Text("temp_users".to_string()),
                Value::Text("LOCAL TEMPORARY".to_string()),
            ]
    }));

    let columns = db.execute(
        "SELECT column_name, ordinal_position, is_nullable, data_type
             FROM information_schema.columns
             WHERE table_name = 'users'
             ORDER BY ordinal_position",
    )?;
    assert_eq!(
        columns.rows()[0].values(),
        &[
            Value::Text("id".to_string()),
            Value::Int64(1),
            Value::Text("NO".to_string()),
            Value::Text("INT64".to_string())
        ]
    );
    assert_eq!(
        columns.rows()[1].values(),
        &[
            Value::Text("name".to_string()),
            Value::Int64(2),
            Value::Text("NO".to_string()),
            Value::Text("TEXT".to_string())
        ]
    );
    Ok(())
}

#[test]
fn generate_series_supports_required_integer_and_temporal_forms() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    let ints = db.execute("SELECT value FROM generate_series(1, 5, 2)")?;
    assert_eq!(
        ints.rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(1), Value::Int64(3), Value::Int64(5)]
    );
    let descending = db.execute("SELECT value FROM generate_series(3, 1, -1)")?;
    assert_eq!(
        descending
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(3), Value::Int64(2), Value::Int64(1)]
    );
    assert_eq!(
        db.execute("SELECT value FROM generate_series(5, 1)")?
            .rows()
            .len(),
        0
    );
    assert!(
        db.execute("SELECT value FROM generate_series(1, 5, 0)")
            .expect_err("zero step should fail")
            .to_string()
            .contains("step cannot be zero")
    );
    assert!(
        db.execute("SELECT value FROM generate_series(1, 1000002)")
            .expect_err("large series should fail")
            .to_string()
            .contains("1000000")
    );

    let timestamps = db.execute(
        "SELECT value FROM generate_series(
                TIMESTAMP '2026-01-01 00:00:00',
                TIMESTAMP '2026-01-01 02:00:00',
                INTERVAL '1 hour'
            )",
    )?;
    assert_eq!(
        timestamps
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::TimestampMicros(1_767_225_600_000_000),
            Value::TimestampMicros(1_767_229_200_000_000),
            Value::TimestampMicros(1_767_232_800_000_000)
        ]
    );
    let dates = db.execute(
        "SELECT value FROM generate_series(
                DATE '2026-01-01',
                DATE '2026-01-03',
                INTERVAL '1 day'
            )",
    )?;
    assert_eq!(
        dates
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::DateDays(20_454),
            Value::DateDays(20_455),
            Value::DateDays(20_456)
        ]
    );

    let prepared = db.prepare("SELECT value FROM generate_series($1, $2, $3)")?;
    let prepared_rows = prepared.execute(&[Value::Int64(2), Value::Int64(6), Value::Int64(2)])?;
    assert_eq!(
        prepared_rows
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int64(2), Value::Int64(4), Value::Int64(6)]
    );
    Ok(())
}

#[test]
fn main_and_temp_schema_qualified_names_are_narrowly_supported() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.execute("CREATE TABLE main.shadow(id INT PRIMARY KEY, note TEXT)")?;
    db.execute("CREATE TEMP TABLE temp.shadow(id INT PRIMARY KEY)")?;
    db.execute("INSERT INTO main.shadow VALUES (1, 'main')")?;
    db.execute("INSERT INTO temp.shadow VALUES (2)")?;

    assert_eq!(
        db.execute("SELECT id FROM shadow")?.rows()[0].values(),
        &[Value::Int64(2)]
    );
    assert_eq!(
        db.execute("SELECT id FROM main.shadow")?.rows()[0].values(),
        &[Value::Int64(1)]
    );
    assert_eq!(
        db.execute("SELECT id FROM temp.shadow")?.rows()[0].values(),
        &[Value::Int64(2)]
    );

    db.execute("UPDATE main.shadow SET note = 'updated' WHERE id = 1")?;
    db.execute("DELETE FROM temp.shadow WHERE id = 2")?;
    assert_eq!(
        db.execute("SELECT note FROM main.shadow")?.rows()[0].values(),
        &[Value::Text("updated".to_string())]
    );
    assert_eq!(db.execute("SELECT * FROM temp.shadow")?.rows().len(), 0);

    db.execute("CREATE VIEW main.shadow_view AS SELECT id FROM main.shadow")?;
    assert_eq!(
        db.execute("SELECT id FROM main.shadow_view")?.rows()[0].values(),
        &[Value::Int64(1)]
    );
    db.execute("CREATE TEMP VIEW temp.empty_shadow AS SELECT id FROM temp.shadow")?;
    assert_eq!(
        db.execute("SELECT * FROM temp.empty_shadow")?.rows().len(),
        0
    );
    db.execute("CREATE INDEX shadow_note_idx ON main.shadow(note)")?;
    db.execute("DROP INDEX shadow_note_idx")?;
    db.execute("ALTER TABLE main.shadow ADD COLUMN extra TEXT")?;
    db.execute("DROP VIEW main.shadow_view")?;
    db.execute("DROP TABLE main.shadow")?;
    db.execute("DROP TABLE temp.shadow")?;

    db.execute("CREATE SCHEMA app")?;
    let schema_error = db
        .execute("SELECT * FROM app.shadow")
        .expect_err("registered schema object lookup should fail");
    assert!(schema_error.to_string().contains("schema 'app'"));
    assert!(
        schema_error
            .to_string()
            .contains("advanced compatibility work")
    );
    Ok(())
}

#[test]
fn query_time_collations_and_scalar_compatibility_helpers_work() -> Result<()> {
    let db = Db::open_or_create(":memory:", DbConfig::default())?;
    db.execute("CREATE TABLE names(name TEXT)")?;
    db.execute("INSERT INTO names VALUES ('b'), ('A'), ('a'), ('a ')")?;

    let ordered = db.execute("SELECT name FROM names ORDER BY name COLLATE NOCASE")?;
    assert_eq!(
        ordered
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::Text("A".to_string()),
            Value::Text("a".to_string()),
            Value::Text("a ".to_string()),
            Value::Text("b".to_string())
        ]
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM names WHERE name COLLATE NOCASE = 'a'")?
            .rows()[0]
            .values(),
        &[Value::Int64(2)]
    );
    assert_eq!(
        db.execute("SELECT 'a ' COLLATE RTRIM = 'a'")?.rows()[0].values(),
        &[Value::Bool(true)]
    );
    assert!(
        db.execute("SELECT 'a' COLLATE unicode = 'A'")
            .expect_err("unsupported collation should fail")
            .to_string()
            .contains("unsupported collation")
    );
    assert!(
        db.execute("CREATE INDEX names_nocase_idx ON names(name COLLATE NOCASE)")
            .expect_err("persistent non-binary index collation should fail")
            .to_string()
            .contains("persistent index collations")
    );
    assert!(
        db.execute("SELECT DISTINCT name COLLATE NOCASE FROM names")
            .expect_err("collated distinct should fail clearly")
            .to_string()
            .contains("COLLATE in DISTINCT")
    );
    assert!(
        db.execute("SELECT name COLLATE NOCASE FROM names GROUP BY name COLLATE NOCASE")
            .expect_err("collated group by should fail clearly")
            .to_string()
            .contains("COLLATE in GROUP BY")
    );

    let helpers =
        db.execute("SELECT current_database(), current_schema(), database(), schema(), version()")?;
    assert_eq!(
        helpers.rows()[0].values()[0],
        Value::Text("main".to_string())
    );
    assert_eq!(
        helpers.rows()[0].values()[1],
        Value::Text("main".to_string())
    );
    assert_eq!(
        helpers.rows()[0].values()[2],
        Value::Text("main".to_string())
    );
    assert_eq!(
        helpers.rows()[0].values()[3],
        Value::Text("main".to_string())
    );
    assert!(
        matches!(&helpers.rows()[0].values()[4], Value::Text(version) if version.starts_with("DecentDB "))
    );
    assert!(
        db.execute("SELECT sqlite_version()")
            .expect_err("sqlite_version should not lie")
            .to_string()
            .contains("not SQLite")
    );
    assert!(
        db.execute("SELECT pg_backend_pid()")
            .expect_err("pg_backend_pid should not be faked")
            .to_string()
            .contains("embedded")
    );
    Ok(())
}

#[test]
fn prepared_insert_cache_is_scoped_by_schema_cookie() {
    let mut cache = PreparedInsertCache::with_capacity(4);
    let first = cache
        .get_or_prepare("INSERT INTO users (id) VALUES ($1)", 1, 0, || {
            Ok(Some(dummy_prepared_insert("users_v1")))
        })
        .expect("prepare first")
        .expect("prepared plan");
    let cached = cache
        .get_or_prepare("INSERT INTO users (id) VALUES ($1)", 1, 0, || {
            Ok(Some(dummy_prepared_insert("users_v1_new")))
        })
        .expect("prepare cached")
        .expect("cached plan");
    assert!(Arc::ptr_eq(&first, &cached));

    let second_schema = cache
        .get_or_prepare("INSERT INTO users (id) VALUES ($1)", 2, 0, || {
            Ok(Some(dummy_prepared_insert("users_v2")))
        })
        .expect("prepare second schema")
        .expect("prepared plan");
    assert!(!Arc::ptr_eq(&first, &second_schema));
    assert_eq!(second_schema.table_name, "users_v2");
}

#[test]
fn default_deferred_materialization_keeps_prepared_insert_fast_path_enabled() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    assert!(
        db.can_use_autocommit_prepared_insert_fast_path("t")
            .expect("prepared insert fast path check"),
        "default deferred materialization must not disable prepared inserts"
    );
}

#[test]
fn shared_transaction_prepared_insert_refreshes_generic_cached_plan_once() {
    let tempdir = TempDir::new().expect("tempdir");
    let path = tempdir
        .path()
        .join("shared-txn-prepared-insert-refresh.ddb");
    let config = DbConfig::default();

    {
        let db = Db::open_or_create(&path, config.clone()).expect("open db");
        db.execute("CREATE TABLE bench (id INTEGER, val TEXT, f FLOAT64)")
            .expect("create bench table");
        db.execute("CREATE INDEX bench_id_idx ON bench(id)")
            .expect("create bench index");
    }

    let db = Db::open_or_create(&path, config).expect("reopen db");
    db.begin_transaction().expect("begin shared transaction");
    let mut prepared = db
        .prepare("INSERT INTO bench VALUES ($1, $2, $3)")
        .expect("prepare insert");
    let cached_plan = prepared
        .prepared_insert
        .as_ref()
        .expect("prepared insert plan");
    let mut generic_plan = (**cached_plan).clone();
    generic_plan.use_generic_index_updates = true;
    prepared.prepared_insert = Some(Arc::new(generic_plan));

    prepared
        .execute(&[
            Value::Int64(1),
            Value::Text("value-1".to_string()),
            Value::Float64(1.0),
        ])
        .expect("execute prepared insert in shared transaction");

    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        let cached_runtime_plan = state
            .prepared_insert_runtime_cache
            .get(&Db::prepared_statement_cache_key(&prepared))
            .expect("refreshed runtime insert plan");
        assert!(
            !cached_runtime_plan.use_generic_index_updates,
            "transaction runtime should cache a specialized insert plan once row sources are loaded"
        );
    }

    prepared
        .execute(&[
            Value::Int64(2),
            Value::Text("value-2".to_string()),
            Value::Float64(2.0),
        ])
        .expect("reuse prepared insert in shared transaction");
    db.commit_transaction().expect("commit shared transaction");

    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM bench")
                .expect("count committed rows")
        ),
        2
    );
}

#[test]
fn shared_transaction_prepared_insert_caches_loaded_runtime_plan() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    db.begin_transaction().expect("begin shared transaction");
    let prepared = db
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");

    prepared
        .execute(&[Value::Int64(1), Value::Text("value-1".to_string())])
        .expect("execute first prepared insert");

    {
        let txn = db.inner.sql_txn.lock().expect("lock shared txn slot");
        let SqlTxnSlot::Shared(state) = &*txn else {
            panic!("expected shared sql transaction state");
        };
        let cached_runtime_plan = state
            .prepared_insert_runtime_cache
            .get(&Db::prepared_statement_cache_key(&prepared))
            .expect("cached runtime insert plan");
        let prepared_plan = prepared
            .prepared_insert
            .as_ref()
            .expect("prepared insert plan");
        assert!(
            Arc::ptr_eq(cached_runtime_plan, prepared_plan),
            "shared transaction should retain the reusable prepared insert plan in the runtime cache"
        );
    }

    prepared
        .execute(&[Value::Int64(2), Value::Text("value-2".to_string())])
        .expect("execute second prepared insert");
    db.commit_transaction().expect("commit shared transaction");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        2
    );
}

#[test]
fn exclusive_transaction_commit_persists_prepared_writes() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    for i in 0_i64..32_i64 {
        insert
            .execute_in(
                &mut txn,
                &[Value::Int64(i), Value::Text(format!("value-{i}"))],
            )
            .expect("insert row");
    }
    txn.commit().expect("commit txn");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        32
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT id FROM t WHERE val = 'value-17'")
                .expect("lookup committed row")
        ),
        17
    );
}

#[test]
fn exclusive_transaction_execute_in_mut_reuses_buffered_positional_params() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    let mut params = vec![Value::Int64(1), Value::Text("value-1".to_string())];
    insert
        .execute_in_mut(&mut txn, &mut params)
        .expect("insert row with mutable params");
    params[0] = Value::Int64(2);
    params[1] = Value::Text("value-2".to_string());
    insert
        .execute_in_mut(&mut txn, &mut params)
        .expect("insert second row with mutable params");
    txn.commit().expect("commit txn");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        2
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t WHERE val IN ('value-1', 'value-2')")
                .expect("lookup committed rows")
        ),
        2
    );
}

#[test]
fn exclusive_transaction_prepared_batch_reuses_insert_plan() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    let mut params = vec![Value::Int64(0), Value::Text(String::new())];
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");
        for row_id in 1..=4 {
            params[0] = Value::Int64(row_id);
            params[1] = Value::Text(format!("value-{row_id}"));
            assert_eq!(batch.execute_mut(&mut params).expect("insert row"), 1);
        }
    }
    txn.commit().expect("commit txn");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        4
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT id FROM t WHERE val = 'value-3'")
                .expect("lookup committed row")
        ),
        3
    );
}

#[test]
fn exclusive_prepared_batch_updates_multiple_unconditional_nonunique_indexes() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE indexed_items (
             id INTEGER PRIMARY KEY,
             group_id INTEGER NOT NULL,
             label TEXT NOT NULL
         );
         CREATE INDEX indexed_items_group_idx ON indexed_items(group_id);
         CREATE INDEX indexed_items_label_idx ON indexed_items(label);",
    )
    .expect("create indexed table");

    let insert = db
        .prepare("INSERT INTO indexed_items VALUES ($1, $2, $3)")
        .expect("prepare insert");
    let mut txn = db.transaction().expect("begin exclusive txn");
    let mut params = vec![Value::Null, Value::Null, Value::Null];
    reset_prepared_unconditional_index_fast_path_count();
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");
        for row_id in 1..=64_i64 {
            params[0] = Value::Int64(row_id);
            params[1] = Value::Int64(row_id % 4);
            params[2] = Value::Text(format!("label-{row_id}"));
            assert_eq!(batch.execute_mut(&mut params).expect("insert row"), 1);
        }
    }
    assert_eq!(prepared_unconditional_index_fast_path_count(), 64);
    txn.commit().expect("commit transaction");

    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM indexed_items WHERE group_id = 2")
                .expect("query integer index")
        ),
        16
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT id FROM indexed_items WHERE label = 'label-37'")
                .expect("query text index")
        ),
        37
    );
}

#[test]
fn prepared_unconditional_index_fast_path_enforces_multiple_unique_indexes_and_rolls_back() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE unique_items (
             id INTEGER PRIMARY KEY,
             email TEXT NOT NULL,
             external_code TEXT NOT NULL
         );
         CREATE UNIQUE INDEX unique_items_email_idx ON unique_items(email);
         CREATE UNIQUE INDEX unique_items_code_idx ON unique_items(external_code);",
    )
    .expect("create unique indexes");
    let insert = db
        .prepare("INSERT INTO unique_items VALUES ($1, $2, $3)")
        .expect("prepare insert");

    let mut txn = db.transaction().expect("begin transaction");
    let mut params = vec![Value::Null, Value::Null, Value::Null];
    reset_prepared_unconditional_index_fast_path_count();
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");
        params[0] = Value::Int64(1);
        params[1] = Value::Text("first@example.test".to_string());
        params[2] = Value::Text("duplicate-code".to_string());
        batch.execute_mut(&mut params).expect("insert first row");

        params[0] = Value::Int64(2);
        params[1] = Value::Text("second@example.test".to_string());
        params[2] = Value::Text("duplicate-code".to_string());
        let error = batch
            .execute_mut(&mut params)
            .expect_err("second unique index must reject duplicate code");
        assert!(matches!(error, DbError::Constraint { .. }));
    }
    assert_eq!(prepared_unconditional_index_fast_path_count(), 2);
    txn.rollback().expect("roll back failed batch");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM unique_items")
                .expect("count rolled-back rows")
        ),
        0
    );

    let mut txn = db.transaction().expect("begin replacement transaction");
    let mut params = vec![
        Value::Int64(2),
        Value::Text("second@example.test".to_string()),
        Value::Text("replacement-code".to_string()),
    ];
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare replacement batch");
        batch
            .execute_mut(&mut params)
            .expect("rolled-back index entries must not survive");
    }
    txn.commit().expect("commit replacement row");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT id FROM unique_items WHERE email = 'second@example.test'")
                .expect("query replacement unique index")
        ),
        2
    );
}

#[test]
fn prepared_index_fast_path_defers_partial_and_covering_indexes_to_general_updates() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE indexed_docs (
             id INTEGER PRIMARY KEY,
             label TEXT NOT NULL,
             payload TEXT NOT NULL,
             active BOOLEAN NOT NULL
         );
         CREATE INDEX indexed_docs_partial_idx ON indexed_docs(label) WHERE active = TRUE;
         CREATE INDEX indexed_docs_covering_idx ON indexed_docs(label) INCLUDE (payload);",
    )
    .expect("create partial and covering indexes");
    let insert = db
        .prepare("INSERT INTO indexed_docs VALUES ($1, $2, $3, $4)")
        .expect("prepare insert");
    let mut txn = db.transaction().expect("begin transaction");
    let mut params = vec![Value::Null, Value::Null, Value::Null, Value::Null];
    reset_prepared_unconditional_index_fast_path_count();
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");
        for (id, active) in [(1_i64, true), (2_i64, false)] {
            params[0] = Value::Int64(id);
            params[1] = Value::Text("shared-label".to_string());
            params[2] = Value::Text(format!("payload-{id}"));
            params[3] = Value::Bool(active);
            batch.execute_mut(&mut params).expect("insert indexed doc");
        }
    }
    assert_eq!(prepared_unconditional_index_fast_path_count(), 0);
    txn.commit().expect("commit indexed docs");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM indexed_docs WHERE label = 'shared-label'")
                .expect("query indexed docs")
        ),
        2
    );
}

#[test]
fn prepared_index_fast_path_defers_tombstoned_unique_indexes_to_cleanup_path() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE reusable_emails (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
         CREATE UNIQUE INDEX reusable_emails_email_idx ON reusable_emails(email);
         INSERT INTO reusable_emails VALUES (1, 'reuse@example.test');",
    )
    .expect("seed unique row");
    let mut txn = db.transaction().expect("begin transaction");
    let delete = txn
        .prepare("DELETE FROM reusable_emails WHERE id = $1")
        .expect("prepare delete");
    let insert = txn
        .prepare("INSERT INTO reusable_emails VALUES ($1, $2)")
        .expect("prepare insert");
    delete
        .execute_in(&mut txn, &[Value::Int64(1)])
        .expect("tombstone original row");

    reset_prepared_unconditional_index_fast_path_count();
    let mut params = vec![
        Value::Int64(2),
        Value::Text("reuse@example.test".to_string()),
    ];
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare replacement batch");
        batch
            .execute_mut(&mut params)
            .expect("reuse tombstoned unique key");
    }
    assert_eq!(prepared_unconditional_index_fast_path_count(), 0);
    txn.commit().expect("commit replacement");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT id FROM reusable_emails WHERE email = 'reuse@example.test'")
                .expect("query reused key")
        ),
        2
    );
}

#[test]
fn exclusive_transaction_prepared_batch_reuses_paged_insert_buffers() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1, $2)")
        .expect("prepare insert");
    let mut params = vec![Value::Null, Value::Null];
    let first_paged_row_id = PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 1;
    let second_paged_row_id = first_paged_row_id + 1;
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");

        for row_id in 1..=PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 {
            params[0] = Value::Int64(row_id);
            params[1] = Value::Text(format!("value-{row_id}"));
            assert_eq!(batch.execute_mut(&mut params).expect("insert row"), 1);
        }

        // Resident rows retain ownership of their values, so neither buffer is
        // available for recycling until the following append reaches the now
        // paged row source.
        let resident_state = batch.prepared_insert_buffer_state_for_tests();
        assert_eq!(resident_state.0, 0);
        assert_eq!(resident_state.1, 0);
        assert_eq!(resident_state.3, 0);

        params[0] = Value::Int64(first_paged_row_id);
        params[1] = Value::Text(format!("value-{first_paged_row_id}"));
        assert_eq!(batch.execute_mut(&mut params).expect("insert paged row"), 1);
        let first_paged_state = batch.prepared_insert_buffer_state_for_tests();
        assert_eq!(first_paged_state.0, 0);
        assert!(first_paged_state.1 >= params.len());
        assert!(first_paged_state.3 > 0);

        params[0] = Value::Int64(second_paged_row_id);
        params[1] = Value::Text(format!("value-{second_paged_row_id}"));
        assert_eq!(
            batch.execute_mut(&mut params).expect("reuse paged buffers"),
            1
        );
        let second_paged_state = batch.prepared_insert_buffer_state_for_tests();
        assert_eq!(second_paged_state.0, 0);
        assert_eq!(second_paged_state.1, first_paged_state.1);
        assert_eq!(second_paged_state.2, first_paged_state.2);
        assert_eq!(second_paged_state.3, first_paged_state.3);
        assert_eq!(second_paged_state.4, first_paged_state.4);
    }
    txn.commit().expect("commit txn");

    assert_eq!(
        scalar_i64(&db.execute("SELECT COUNT(*) FROM t").expect("count rows")),
        second_paged_row_id
    );
    db.execute("INSERT INTO t VALUES (NULL, 'auto')")
        .expect("insert generated row id");
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT id FROM t WHERE val = 'auto'")
                .expect("read generated row id")
        ),
        second_paged_row_id + 1
    );
}

#[test]
fn prepared_paged_insert_directory_reservation_failure_is_atomic_and_retryable() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute("CREATE TABLE t (val TEXT NOT NULL)")
        .expect("create table");

    let mut txn = db.transaction().expect("begin exclusive txn");
    let insert = txn
        .prepare("INSERT INTO t VALUES ($1)")
        .expect("prepare insert");
    let mut params = vec![Value::Null];
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");
        for row_id in 1..=PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 {
            params[0] = Value::Text(format!("value-{row_id}"));
            assert_eq!(
                batch.execute_mut(&mut params).expect("seed resident row"),
                1
            );
        }

        crate::exec::force_next_paged_row_directory_reservation_failure("dense row locators");
        params[0] = Value::Text("failed-attempt".to_string());
        let error = batch
            .execute_mut(&mut params)
            .expect_err("directory reservation failure must abort the append");
        assert!(
            error
                .to_string()
                .contains("injected paged row directory reservation failure"),
            "unexpected error: {error}"
        );

        params[0] = Value::Text("retry".to_string());
        assert_eq!(batch.execute_mut(&mut params).expect("retry append"), 1);
    }

    let count = txn
        .prepare("SELECT COUNT(*) FROM t")
        .expect("prepare count");
    assert_eq!(
        scalar_i64(
            &txn.execute_prepared(&count, &[])
                .expect("count rows in same transaction")
        ),
        PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 1
    );
    let retry = txn
        .prepare("SELECT COUNT(*) FROM t WHERE val = 'retry'")
        .expect("prepare retry lookup");
    assert_eq!(
        scalar_i64(
            &txn.execute_prepared(&retry, &[])
                .expect("select retry in same transaction")
        ),
        1
    );
    txn.commit().expect("commit retried transaction");

    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t")
                .expect("count committed rows")
        ),
        PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD as i64 + 1
    );
    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM t WHERE val = 'failed-attempt'")
                .expect("check failed attempt")
        ),
        0
    );
}


#[test]
fn paged_prepared_batch_with_secondary_indexes_uses_buffered_append() {
    reset_buffered_paged_insert_row_count();
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open db");
    db.execute_batch(
        "CREATE TABLE items (
             id INTEGER PRIMARY KEY,
             group_id INTEGER NOT NULL,
             label TEXT NOT NULL
         );
         CREATE INDEX items_group_idx ON items(group_id);
         CREATE INDEX items_label_idx ON items(label);",
    )
    .expect("create indexed table");
    let insert = db
        .prepare("INSERT INTO items VALUES ($1, $2, $3)")
        .expect("prepare insert");
    let row_count = PAGED_TABLE_RESIDENT_APPEND_ROW_THRESHOLD + 4_096 + 100;
    let mut expected_group_3 = 0_i64;
    for id in 1..=row_count as i64 {
        if id % 7 == 3 {
            expected_group_3 += 1;
        }
    }
    let mut txn = db.transaction().expect("begin transaction");
    let mut params = vec![Value::Null, Value::Null, Value::Null];
    {
        let mut batch = txn
            .prepared_batch(&insert, params.len())
            .expect("prepare batch");
        for id in 1..=row_count as i64 {
            params[0] = Value::Int64(id);
            params[1] = Value::Int64(id % 7);
            params[2] = Value::Text(format!("label-{id}"));
            assert_eq!(batch.execute_mut(&mut params).expect("insert row"), 1);
        }
    }
    // A transaction statement after the batch drops must flush the remaining
    // buffered rows before observing the table.
    let count = txn
        .prepare("SELECT COUNT(*) FROM items")
        .expect("prepare count");
    assert_eq!(
        scalar_i64(&txn.execute_prepared(&count, &[]).expect("count rows")),
        row_count as i64
    );
    assert_eq!(
        buffered_paged_insert_row_count(),
        4_096 + 100,
        "expected one automatic threshold flush and one statement-boundary flush"
    );
    txn.commit().expect("commit transaction");

    assert_eq!(
        scalar_i64(
            &db.execute("SELECT COUNT(*) FROM items WHERE group_id = 3")
                .expect("query integer index")
        ),
        expected_group_3
    );
    assert_eq!(
        scalar_i64(
            &db.execute(&format!(
                "SELECT id FROM items WHERE label = 'label-{row_count}'"
            ))
            .expect("query text index")
        ),
        row_count as i64
    );
}
