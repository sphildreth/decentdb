//! Bulk / incremental ingestion strategies.

use std::path::PathBuf;
use std::time::Instant;

use decentdb::{BulkLoadOptions, Db, Value};

use crate::common::*;
use crate::rowgen::*;

fn count_rows(db: &Db, table: &str) -> u64 {
    let result = db
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count query");
    match result.rows().first().and_then(|r| r.values().first()) {
        Some(Value::Int64(n)) => *n as u64,
        other => panic!("unexpected count result: {other:?}"),
    }
}

fn bulk_options(args: &Args) -> BulkLoadOptions {
    #[cfg(feature = "head")]
    {
        let _ = args;
        BulkLoadOptions {
            checkpoint_on_complete: args.has("checkpoint_each"),
        }
    }
    #[cfg(not(feature = "head"))]
    {
        BulkLoadOptions {
            batch_size: args.u("batch", 1000).max(1) as usize,
            sync_interval: args.u("sync_interval", 1000) as usize,
            disable_indexes: args.has("disable_indexes"),
            checkpoint_on_complete: args.has("checkpoint_each"),
        }
    }
}

pub fn run(args: &Args) {
    let db_path = PathBuf::from(args.required("db"));
    if let Some(parent) = db_path.parent() {
        ensure_dir(parent);
    }
    if !args.has("keep") {
        remove_db_files(&db_path);
    }
    let config = db_config(args);
    let spec = RowSpec::from_args(args);
    let schema = spec.schema;
    let rows_n = args.u("rows", 10_000);
    let batch = args.u("batch", 1_000).max(1);
    let strategy = args.s("strategy", "prepared_batch");
    let indexes = args.s("indexes", "none");
    let checkpoint = args.s("checkpoint", "auto");
    let table = schema.table();

    let mut m = RunMetrics::new("ingest", args);
    m.rows = rows_n;
    let sampler = Sampler::start(db_path.clone());
    let (cpu0_user, cpu0_sys) = cpu_ms();
    let all_start = Instant::now();
    let mut phases: Vec<Phase> = Vec::new();
    let mut source_bytes = 0_u64;
    let mut notes: Vec<String> = Vec::new();

    let t = Instant::now();
    let db = Db::create(&db_path, config.clone()).expect("create db");
    phases.push(phase("create_open", t.elapsed().as_secs_f64() * 1000.0, 0));

    let t = Instant::now();
    let parent_count = if schema == Schema::Fk {
        (rows_n / 10).max(1)
    } else {
        0
    };
    if schema == Schema::Fk {
        db.execute("CREATE TABLE parent (id INT64 PRIMARY KEY, label TEXT NOT NULL)")
            .expect("create parent");
        db.execute("BEGIN").ok();
        let mut rowgen = Gen::new(args.u("seed", 42));
        let stmt = db
            .prepare("INSERT INTO parent (id, label) VALUES ($1, $2)")
            .expect("prepare parent");
        for id in 0..parent_count {
            let mut params = rowgen.parent_row(id as i64);
            stmt.execute_mut(&mut params).expect("parent insert");
        }
        db.execute("COMMIT").expect("commit parents");
    }
    db.execute(create_schema_sql(schema)).expect("create table");
    if args.has("enforce_fk") {
        db.execute(
            "ALTER TABLE child ADD CONSTRAINT ingest_fk FOREIGN KEY (parent_id) REFERENCES parent(id)",
        )
        .expect("enforce fk");
    }
    if args.has("enforce_check") {
        db.execute("ALTER TABLE events ADD CONSTRAINT ingest_check CHECK (score >= 0)")
            .expect("enforce check");
    }
    if indexes == "pre" {
        for sql in create_index_sql(schema) {
            db.execute(sql).expect("create index");
        }
    }
    phases.push(phase(
        "create_schema",
        t.elapsed().as_secs_f64() * 1000.0,
        0,
    ));

    let insert_sql = insert_sql(schema);
    let columns: Vec<&str> = match schema {
        Schema::Narrow => vec!["id", "name", "flag", "score", "note"],
        Schema::Wide => vec![
            "id", "uid", "title", "body", "amount", "created", "active", "payload", "tag",
        ],
        Schema::Fk => vec!["id", "parent_id", "payload"],
    };
    let options = bulk_options(args);

    let t = Instant::now();
    let mut rowgen = Gen::new(args.u("seed", 42));
    match strategy.as_str() {
        "autocommit" => {
            let stmt = db.prepare(&insert_sql).expect("prepare insert");
            for _ in 0..rows_n {
                let (mut params, nbytes) = rowgen.next(&spec);
                source_bytes += nbytes;
                stmt.execute_mut(&mut params).expect("autocommit insert");
            }
        }
        "txn_sql" => {
            db.begin_transaction().expect("begin");
            for _ in 0..rows_n {
                let (params, nbytes) = rowgen.next(&spec);
                source_bytes += nbytes;
                db.execute_with_params(&insert_sql, &params)
                    .expect("insert");
            }
            db.commit_transaction().expect("commit");
        }
        "txn_handle" | "prepared_batch" => {
            let mut txn = db.transaction().expect("transaction");
            let stmt = txn.prepare(&insert_sql).expect("prepare");
            if strategy == "txn_handle" {
                for _ in 0..rows_n {
                    let (params, nbytes) = rowgen.next(&spec);
                    source_bytes += nbytes;
                    txn.execute_prepared(&stmt, &params).expect("insert");
                }
            } else {
                let mut batch_handle = txn.prepared_batch(&stmt, columns.len()).expect("batch");
                for _ in 0..rows_n {
                    let (mut params, nbytes) = rowgen.next(&spec);
                    source_bytes += nbytes;
                    batch_handle.execute_mut(&mut params).expect("batch insert");
                }
            }
            txn.commit().expect("commit");
        }
        "txn_batches" => {
            let mut done = 0_u64;
            while done < rows_n {
                let take = (rows_n - done).min(batch);
                let mut txn = db.transaction().expect("transaction");
                let stmt = txn.prepare(&insert_sql).expect("prepare");
                let mut batch_handle = txn.prepared_batch(&stmt, columns.len()).expect("batch");
                for _ in 0..take {
                    let (mut params, nbytes) = rowgen.next(&spec);
                    source_bytes += nbytes;
                    batch_handle.execute_mut(&mut params).expect("batch insert");
                }
                drop(batch_handle);
                txn.commit().expect("commit");
                done += take;
                if checkpoint == "every" {
                    db.checkpoint_wal().expect("batch checkpoint");
                }
            }
        }
        "bulk_load" => {
            let mut done = 0_u64;
            while done < rows_n {
                let take = (rows_n - done).min(batch);
                let mut chunk: Vec<Vec<Value>> = Vec::with_capacity(take as usize);
                for _ in 0..take {
                    let (values, nbytes) = rowgen.next(&spec);
                    source_bytes += nbytes;
                    chunk.push(values);
                }
                db.bulk_load_rows(table, &columns, &chunk, options.clone())
                    .expect("bulk load batch");
                done += take;
                drop(chunk);
            }
        }
        "bulk_load_single" => {
            let mut chunk: Vec<Vec<Value>> = Vec::with_capacity(rows_n as usize);
            for _ in 0..rows_n {
                let (values, nbytes) = rowgen.next(&spec);
                source_bytes += nbytes;
                chunk.push(values);
            }
            db.bulk_load_rows(table, &columns, &chunk, options.clone())
                .expect("bulk load single");
        }
        other => panic!("unknown strategy {other}"),
    }
    phases.push(phase("ingest", t.elapsed().as_secs_f64() * 1000.0, rows_n));

    if checkpoint == "end" {
        let t = Instant::now();
        db.checkpoint_wal().expect("checkpoint");
        phases.push(phase("checkpoint", t.elapsed().as_secs_f64() * 1000.0, 0));
    }

    if indexes == "deferred" {
        let t = Instant::now();
        for sql in create_index_sql(schema) {
            db.execute(sql).expect("create index after load");
        }
        phases.push(phase(
            "index_build",
            t.elapsed().as_secs_f64() * 1000.0,
            rows_n,
        ));
    }

    let t = Instant::now();
    let counted = count_rows(&db, table);
    phases.push(phase(
        "verify_count",
        t.elapsed().as_secs_f64() * 1000.0,
        counted,
    ));
    if counted != rows_n {
        notes.push(format!(
            "ROW COUNT MISMATCH expected {rows_n} got {counted}"
        ));
    }

    let t = Instant::now();
    for index in db.list_indexes().expect("list indexes") {
        if let Err(error) = db.verify_index(&index.name) {
            notes.push(format!("index verify failed {}: {error}", index.name));
        }
    }
    phases.push(phase(
        "verify_indexes",
        t.elapsed().as_secs_f64() * 1000.0,
        0,
    ));

    let storage = db.storage_info().expect("storage info");
    m.final_db_bytes = u64::from(storage.page_count) * u64::from(storage.page_size);
    m.peak_wal_bytes = storage.wal_file_size;
    let t = Instant::now();
    drop(db);
    phases.push(phase("close", t.elapsed().as_secs_f64() * 1000.0, 0));
    m.rss_after_close_kb = rss_kb();

    let (samples, wall_ms) = sampler.stop();
    let (cpu1_user, cpu1_sys) = cpu_ms();
    m.cpu_user_ms = cpu1_user - cpu0_user;
    m.cpu_sys_ms = cpu1_sys - cpu0_sys;
    if wall_ms > 0.0 {
        m.cpu_pct = 100.0 * (m.cpu_user_ms + m.cpu_sys_ms) / wall_ms;
    }
    m.source_bytes = source_bytes;
    m.finalize(
        &samples,
        wall_ms.max(all_start.elapsed().as_secs_f64() * 1000.0),
    );
    m.peak_wal_bytes = m
        .peak_wal_bytes
        .max(samples.iter().map(|s| s.wal_bytes).max().unwrap_or(0));
    m.phases = phases;
    m.notes.extend(notes);
    m.temp_bytes = dir_size(&config.temp_dir);
    m.emit(&args.get("out").map(PathBuf::from));
}
