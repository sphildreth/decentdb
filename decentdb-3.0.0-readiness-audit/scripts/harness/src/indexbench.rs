//! Index construction, constraint validation, statistics, and failure consistency.

use std::path::PathBuf;
use std::time::Instant;

use decentdb::{Db, Value};

use crate::common::*;
use crate::rowgen::*;

fn load_rows(db: &Db, schema: Schema, rows: u64, batch: u64, seed: u64) {
    let spec = RowSpec {
        schema,
        text_len: 24,
        blob_len: 0,
        payload_len: 0,
    };
    let sql = insert_sql(schema);
    let mut txn = db.transaction().expect("txn");
    let stmt = txn.prepare(&sql).expect("prepare insert");
    let mut batch_handle = txn.prepared_batch(&stmt, 5).expect("batch");
    let mut rowgen = Gen::new(seed);
    for _ in 0..rows {
        let (mut params, _) = rowgen.next(&spec);
        batch_handle.execute_mut(&mut params).expect("insert");
    }
    drop(batch_handle);
    txn.commit().expect("commit");
    let _ = batch;
}

fn load_parents(db: &Db, count: u64, seed: u64) {
    db.execute("CREATE TABLE parent (id INT64 PRIMARY KEY, label TEXT NOT NULL)")
        .expect("create parent");
    let mut txn = db.transaction().expect("parent txn");
    let stmt = txn
        .prepare("INSERT INTO parent (id, label) VALUES ($1, $2)")
        .expect("prepare parent");
    let mut batch_handle = txn.prepared_batch(&stmt, 2).expect("parent batch");
    let rowgen = Gen::new(seed);
    for id in 0..count {
        let mut params = rowgen.parent_row(id as i64);
        batch_handle
            .execute_mut(&mut params)
            .expect("parent insert");
    }
    drop(batch_handle);
    txn.commit().expect("commit parents");
}

fn ddl_for(kind: &str, schema: Schema) -> Option<&'static str> {
    match (kind, schema) {
        ("unique", Schema::Narrow) => Some("CREATE UNIQUE INDEX ib_uq ON events(name)"),
        ("nonunique", Schema::Narrow) => Some("CREATE INDEX ib_score ON events(score)"),
        ("composite", Schema::Narrow) => Some("CREATE INDEX ib_comp ON events(flag, score)"),
        ("trigram", Schema::Narrow) => Some("CREATE INDEX ib_trgm ON events USING trigram(note)"),
        ("unique", Schema::Wide) => Some("CREATE UNIQUE INDEX ib_uq ON metrics(uid)"),
        ("nonunique", Schema::Wide) => Some("CREATE INDEX ib_created ON metrics(created)"),
        ("composite", Schema::Wide) => Some("CREATE INDEX ib_comp ON metrics(active, created)"),
        ("trigram", Schema::Wide) => Some("CREATE INDEX ib_trgm ON metrics USING trigram(title)"),
        ("unique", Schema::Fk) => Some("CREATE UNIQUE INDEX ib_uq ON child(payload)"),
        ("nonunique", Schema::Fk) => Some("CREATE INDEX ib_parent ON child(parent_id)"),
        ("check", Schema::Fk) => {
            Some("ALTER TABLE child ADD CONSTRAINT ib_check CHECK (length(payload) > 0)")
        }
        ("unique_constraint", Schema::Fk) => {
            Some("ALTER TABLE child ADD CONSTRAINT ib_uq_c UNIQUE (payload)")
        }
        ("fk", Schema::Fk) => Some(
            "ALTER TABLE child ADD CONSTRAINT ib_fk FOREIGN KEY (parent_id) REFERENCES parent(id)",
        ),
        ("stats", _) => Some("ANALYZE"),
        ("level", _) => Some("ALTER TABLE events ADD CONSTRAINT level_check CHECK (score >= 0)"),
        _ => None,
    }
}

pub fn run(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    let schema = Schema::parse(&args.s("schema", "narrow"));
    let rows = args.u("rows", 100_000);
    let batch = args.u("batch", 10_000);
    let kind = args.s("kind", "unique");
    let seed = args.u("seed", 42);
    let config = db_config(args);

    if let Some(parent) = db_path.parent() {
        ensure_dir(parent);
    }
    let mut m = RunMetrics::new(&format!("index_{kind}"), args);
    let sampler = Sampler::start(db_path.clone());
    let (cpu0_user, cpu0_sys) = cpu_ms();
    let mut phases: Vec<Phase> = Vec::new();
    let mut notes: Vec<String> = Vec::new();

    let use_existing = args.has("use_existing");
    let db = if use_existing {
        let t = Instant::now();
        let db = Db::open(&db_path, config.clone()).expect("open existing");
        phases.push(phase("open", t.elapsed().as_secs_f64() * 1000.0, 0));
        db
    } else {
        remove_db_files(&db_path);
        let t = Instant::now();
        let db = Db::create(&db_path, config.clone()).expect("create");
        phases.push(phase("create_open", t.elapsed().as_secs_f64() * 1000.0, 0));
        let t = Instant::now();
        if schema == Schema::Fk {
            load_parents(&db, (rows / 10).max(1), seed);
        }
        db.execute(create_schema_sql(schema)).expect("schema");
        phases.push(phase(
            "create_schema",
            t.elapsed().as_secs_f64() * 1000.0,
            0,
        ));

        let t = Instant::now();
        load_rows(&db, schema, rows, batch, seed);
        phases.push(phase("load", t.elapsed().as_secs_f64() * 1000.0, rows));

        let t = Instant::now();
        db.checkpoint_wal().expect("checkpoint");
        phases.push(phase(
            "checkpoint_before_build",
            t.elapsed().as_secs_f64() * 1000.0,
            0,
        ));
        db
    };

    if schema == Schema::Fk && args.has("negative") {
        // Inject one row that cannot satisfy the future FK.
        db.execute_with_params(
            "INSERT INTO child (id, parent_id, payload) VALUES ($1, $2, $3)",
            &[
                Value::Int64(rows as i64 + 1),
                Value::Int64(999_999_999),
                Value::Text("bad-child".to_string()),
            ],
        )
        .expect("insert bad child");
        db.checkpoint_wal().expect("checkpoint");
    }

    let ddl = ddl_for(&kind, schema).unwrap_or_else(|| panic!("no DDL for kind {kind}"));
    let rss_before_build = rss_kb();
    let hwm_before_build = hwm_kb();
    let t = Instant::now();
    let build_result = db.execute(ddl);
    let build_ms = t.elapsed().as_secs_f64() * 1000.0;
    phases.push(phase("build", build_ms, rows));
    let rss_after_build = rss_kb();
    notes.push(format!("ddl={ddl}"));
    notes.push(format!("rss_before_build_kb={rss_before_build}"));
    notes.push(format!("hwm_before_build_kb={hwm_before_build}"));
    notes.push(format!("rss_after_build_kb={rss_after_build}"));
    notes.push(format!("hwm_after_build_kb={}", hwm_kb()));

    match build_result {
        Ok(_) => notes.push("build=ok".to_string()),
        Err(error) => {
            notes.push(format!("build=failed: {error}"));
            if args.has("negative") {
                // Consistency after a failed validation: DB must remain usable.
                let t = Instant::now();
                let integrity = db.execute("PRAGMA integrity_check").ok();
                let integrity = integrity
                    .as_ref()
                    .and_then(|r| r.rows().first())
                    .and_then(|r| r.values().first().cloned());
                notes.push(format!("integrity_after_failure={integrity:?}"));
                let count = db
                    .execute(&format!("SELECT COUNT(*) FROM {}", schema.table()))
                    .ok()
                    .and_then(
                        |r| match r.rows().first().and_then(|x| x.values().first()) {
                            Some(Value::Int64(n)) => Some(*n),
                            _ => None,
                        },
                    )
                    .unwrap_or(-1);
                notes.push(format!("count_after_failure={count}"));
                let write = db.execute(
                    "INSERT INTO child (id, parent_id, payload) VALUES (99999999, 0, 'after-failure')",
                );
                notes.push(format!("write_after_failure={:?}", write.is_ok()));
                let _ = db.checkpoint_wal();
                phases.push(phase(
                    "post_failure_checks",
                    t.elapsed().as_secs_f64() * 1000.0,
                    0,
                ));
            }
        }
    }

    // Verify count and reopen path.
    let t = Instant::now();
    let count = db
        .execute(&format!("SELECT COUNT(*) FROM {}", schema.table()))
        .ok()
        .and_then(
            |r| match r.rows().first().and_then(|x| x.values().first()) {
                Some(Value::Int64(n)) => Some(*n as u64),
                _ => None,
            },
        )
        .unwrap_or(0);
    notes.push(format!("count={count}"));
    phases.push(phase(
        "verify_count",
        t.elapsed().as_secs_f64() * 1000.0,
        count,
    ));

    if args.has("explain_after") {
        let table = schema.table();
        let result = db
            .execute(&format!("EXPLAIN SELECT * FROM {table} WHERE id = 1"))
            .ok();
        if let Some(result) = result {
            for line in result.explain_lines() {
                notes.push(format!("plan: {line}"));
            }
        }
    }

    let storage = db.storage_info().ok();
    if let Some(storage) = storage {
        m.peak_wal_bytes = storage.wal_file_size;
        m.final_db_bytes = u64::from(storage.page_count) * u64::from(storage.page_size);
    }
    drop(db);
    m.rss_after_close_kb = rss_kb();

    let (samples, wall_ms) = sampler.stop();
    let (cpu1_user, cpu1_sys) = cpu_ms();
    m.cpu_user_ms = cpu1_user - cpu0_user;
    m.cpu_sys_ms = cpu1_sys - cpu0_sys;
    if wall_ms > 0.0 {
        m.cpu_pct = 100.0 * (m.cpu_user_ms + m.cpu_sys_ms) / wall_ms;
    }
    m.rows = count;
    m.source_bytes = 0;
    m.finalize(&samples, wall_ms);
    m.final_db_bytes = file_len(&db_path) + file_len(&wal_path_for(&db_path));
    m.phases = phases;
    m.notes = notes;
    m.emit(&args.get("out").map(PathBuf::from));
}
