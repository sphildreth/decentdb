use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use decentdb::benchmark::{
    BtreeFixture, WalDeltaMaterializeFixture, append_wal_page_frame, copy_page_bytes, crc32c_parts,
    decode_row, decode_wal_frame_payload_len, default_page_size, encode_index_key, encode_row,
    encode_wal_frame_page, intersect_sorted_postings, reset_wal_delta_materialize_counters,
    take_wal_delta_materialize_counters, trigram_tokens,
};
use decentdb::{Db, DbConfig, Value};

fn bench_scalar_arithmetic(c: &mut Criterion) {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open arithmetic fixture");
    let mut group = c.benchmark_group("scalar_arithmetic");
    for (name, sql) in [
        ("integer", "SELECT 125 + 75"),
        (
            "float",
            "SELECT CAST(1.25 AS FLOAT64) + CAST(0.75 AS FLOAT64)",
        ),
        (
            "decimal",
            "SELECT CAST('1.25' AS NUMERIC) + CAST('0.75' AS NUMERIC)",
        ),
        (
            "decimal_division",
            "SELECT CAST('1.25' AS NUMERIC) / CAST('0.75' AS NUMERIC)",
        ),
    ] {
        let stmt = db.prepare(sql).expect("prepare arithmetic");
        group.bench_function(name, |b| {
            b.iter(|| black_box(stmt.execute(&[]).expect("execute arithmetic")))
        });
    }
    group.finish();
}

fn bench_numeric_reports(c: &mut Criterion) {
    let mut group = c.benchmark_group("numeric_reports");
    for (name, sql_type, values) in [
        ("integer", "INT64", [Value::Int64(1), Value::Int64(10)]),
        (
            "float",
            "FLOAT64",
            [Value::Float64(0.01), Value::Float64(0.1)],
        ),
        (
            "decimal",
            "NUMERIC",
            [
                Value::Decimal {
                    scaled: 1,
                    scale: 2,
                },
                Value::Decimal {
                    scaled: 1,
                    scale: 1,
                },
            ],
        ),
    ] {
        let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open report fixture");
        db.execute(&format!(
            "CREATE TABLE amounts(id INT PRIMARY KEY, amount {sql_type})"
        ))
        .expect("create report fixture");
        db.execute("BEGIN").expect("begin report seed");
        for id in 1..=1000 {
            db.execute_with_params(
                "INSERT INTO amounts VALUES($1, $2)",
                &[Value::Int64(id), values[(id % 2) as usize].clone()],
            )
            .expect("seed report fixture");
        }
        db.execute("COMMIT").expect("commit report seed");
        let report = db
            .prepare("SELECT SUM(amount), AVG(amount) FROM amounts")
            .expect("prepare report");
        let result = report.execute(&[]).expect("validate report");
        assert_eq!(result.rows().len(), 1);
        if name == "decimal" {
            assert_eq!(
                result.rows()[0].values(),
                &[
                    Value::Decimal {
                        scaled: 55,
                        scale: 0
                    },
                    Value::Decimal {
                        scaled: 55,
                        scale: 3
                    },
                ]
            );
        }
        group.bench_function(name, |b| {
            b.iter(|| black_box(report.execute(&[]).expect("execute report")));
        });
        if name == "decimal" {
            db.execute("CREATE INDEX amounts_amount ON amounts(amount)")
                .expect("index report fixture");
            let lookup = db
                .prepare("SELECT id FROM amounts WHERE amount = '0.01'")
                .expect("prepare quoted decimal lookup");
            assert_eq!(
                lookup
                    .execute(&[])
                    .expect("validate indexed lookup")
                    .rows()
                    .len(),
                500
            );
            group.bench_function("decimal_indexed_literal", |b| {
                b.iter(|| black_box(lookup.execute(&[]).expect("execute decimal lookup")));
            });
        }
    }
    group.finish();
}

fn bench_wal_frame_encode_decode(c: &mut Criterion) {
    let page_size = default_page_size();
    let payload = vec![0xA5_u8; page_size as usize];
    let encoded = encode_wal_frame_page(7, &payload, page_size).expect("encode frame");

    let mut group = c.benchmark_group("wal_frame");
    group.bench_function("wal_frame_encode_page_4k", |b| {
        b.iter(|| {
            let out = encode_wal_frame_page(black_box(7), black_box(&payload), page_size)
                .expect("encode frame");
            black_box(out);
        });
    });

    group.bench_function("wal_frame_decode_page_4k", |b| {
        b.iter(|| {
            let payload_len =
                decode_wal_frame_payload_len(black_box(&encoded), page_size).expect("decode");
            black_box(payload_len);
        });
    });
    group.finish();
}

fn bench_wal_append_path(c: &mut Criterion) {
    let page_size = default_page_size();
    let payload = vec![0xA5_u8; page_size as usize];

    let mut group = c.benchmark_group("wal_append");
    group.bench_function("wal_append_page_frame_4k", |b| {
        b.iter(|| {
            let mut out = Vec::with_capacity(payload.len() + 13);
            let written =
                append_wal_page_frame(&mut out, 7, &payload, page_size).expect("append frame");
            black_box(written);
            black_box(out);
        });
    });
    group.finish();
}

fn bench_wal_delta_materialize(c: &mut Criterion) {
    let fixture = WalDeltaMaterializeFixture::new().expect("build WAL delta fixture");

    let mut group = c.benchmark_group("wal_delta");
    group.bench_function("wal_delta_materialize_4k_scratch_reuse", |b| {
        reset_wal_delta_materialize_counters();
        b.iter(|| {
            let page = fixture.materialize().expect("materialize delta page");
            black_box(page);
        });
        black_box(take_wal_delta_materialize_counters());
    });
    group.finish();
}

fn bench_checksum_and_copy(c: &mut Criterion) {
    let page_payload = vec![0x77_u8; default_page_size() as usize];
    let bulk_payload = vec![0x5A_u8; 64 * 1024];

    let mut group = c.benchmark_group("page_kernels");
    group.bench_function("page_copy_4k", |b| {
        b.iter(|| {
            let copied = copy_page_bytes(black_box(&page_payload));
            black_box(copied);
        });
    });

    group.throughput(Throughput::Bytes(bulk_payload.len() as u64));
    group.bench_function("crc32c_64k", |b| {
        b.iter(|| {
            let crc = crc32c_parts(&[black_box(bulk_payload.as_slice())]);
            black_box(crc);
        });
    });
    group.finish();
}

fn bench_btree_seek(c: &mut Criterion) {
    let fixture = BtreeFixture::with_sequential_keys(default_page_size(), 1, 100_000, 64)
        .expect("build fixture");

    let mut group = c.benchmark_group("btree");
    group.bench_function("btree_seek_point_lookup_warm_100k", |b| {
        b.iter(|| {
            let row = fixture
                .point_lookup(black_box(50_000))
                .expect("lookup")
                .expect("existing key");
            black_box(row);
        });
    });
    group.finish();
}

fn bench_btree_insert_split(c: &mut Criterion) {
    let mut group = c.benchmark_group("btree");
    group.bench_function("btree_insert_split_1k_small_page", |b| {
        b.iter_batched(
            || BtreeFixture::with_sequential_keys(512, 1, 1_024, 32).expect("seed split fixture"),
            |mut fixture| {
                fixture
                    .insert_generated(200_000, 32)
                    .expect("insert generated key");
                black_box(fixture.len());
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn bench_record_encode_decode(c: &mut Criterion) {
    let values = vec![
        Value::Int64(42),
        Value::Text("alpha".repeat(8)),
        Value::Bool(true),
        Value::Float64(123.5),
        Value::Blob(vec![0xCC; 48]),
        Value::TimestampMicros(1_735_000_000),
    ];
    let encoded = encode_row(&values).expect("seed row");

    let mut group = c.benchmark_group("record");
    group.bench_function("record_row_encode_mixed_fields", |b| {
        b.iter(|| {
            let out = encode_row(black_box(&values)).expect("encode row");
            black_box(out);
        });
    });

    group.bench_function("record_row_decode_mixed_fields", |b| {
        b.iter(|| {
            let decoded = decode_row(black_box(&encoded)).expect("decode row");
            black_box(decoded);
        });
    });

    let key_values = [
        Value::Int64(123),
        Value::Int64(-9_876),
        Value::Text("key-alpha".repeat(4)),
        Value::Blob(vec![0x7A; 64]),
        Value::Uuid([0x11; 16]),
    ];
    for (idx, value) in key_values.iter().enumerate() {
        group.bench_with_input(
            BenchmarkId::new("record_index_key_encode", idx),
            value,
            |b, input| {
                b.iter(|| {
                    let out = encode_index_key(black_box(input)).expect("encode index key");
                    black_box(out);
                });
            },
        );
    }

    group.finish();
}

fn bench_trigram_kernels(c: &mut Criterion) {
    let text = "decentdb trigram tokenization benchmark payload for hot path diagnostics";
    let postings = vec![
        (0_u64..20_000).step_by(2).collect::<Vec<_>>(),
        (5_000_u64..25_000).step_by(3).collect::<Vec<_>>(),
        (7_500_u64..30_000).step_by(5).collect::<Vec<_>>(),
    ];

    let mut group = c.benchmark_group("trigram");
    group.bench_function("trigram_tokenization", |b| {
        b.iter(|| {
            let tokens = trigram_tokens(black_box(text));
            black_box(tokens);
        });
    });

    group.bench_function("trigram_postings_intersection", |b| {
        b.iter(|| {
            let intersection = intersect_sorted_postings(black_box(&postings));
            black_box(intersection);
        });
    });
    group.finish();
}

fn bench_index_order_and_range(c: &mut Criterion) {
    let mut group = c.benchmark_group("index_order_and_range");
    for (label, disabled) in [("indexed", false), ("full_scan", true)] {
        let db = Db::open_or_create(
            ":memory:",
            DbConfig {
                disable_fast_paths: disabled,
                ..DbConfig::default()
            },
        )
        .expect("open order fixture");
        db.execute_batch(
            "CREATE TABLE customers (id INT64 PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE orders (
                 id INT64 PRIMARY KEY,
                 customer_id INT64 NOT NULL REFERENCES customers(id),
                 order_date TIMESTAMP NOT NULL,
                 total_cents INT64 NOT NULL
             );
             CREATE INDEX idx_orders_date ON orders(order_date);",
        )
        .expect("create order fixture");
        let mut seed = String::from("BEGIN;");
        for id in 1..=1_000 {
            seed.push_str(&format!(
                "INSERT INTO customers VALUES ({id}, 'Customer {id}');"
            ));
        }
        for id in 1..=20_000 {
            let day = 1 + (id % 28);
            let month = 1 + (id % 12);
            let year = 2020 + (id % 5);
            seed.push_str(&format!(
                "INSERT INTO orders VALUES ({id}, {}, '{year:04}-{month:02}-{day:02} 12:00:00', {});",
                1 + (id % 1_000),
                id * 7
            ));
        }
        seed.push_str("COMMIT;");
        db.execute_batch(&seed).expect("seed order fixture");

        let top_n = db
            .prepare(
                "SELECT orders.id, customers.name, orders.total_cents \
                 FROM orders JOIN customers ON customers.id = orders.customer_id \
                 ORDER BY orders.order_date DESC NULLS LAST LIMIT 12",
            )
            .expect("prepare top-n");
        let range_aggregate = db
            .prepare(
                "SELECT COUNT(*), SUM(total_cents) FROM orders \
                 WHERE order_date >= '2023-01-01 00:00:00'",
            )
            .expect("prepare range aggregate");

        group.bench_function(BenchmarkId::new("top_n_join_limit", label), |b| {
            b.iter(|| black_box(top_n.execute(&[]).expect("top-n")))
        });
        group.bench_function(BenchmarkId::new("timestamp_range_aggregate", label), |b| {
            b.iter(|| black_box(range_aggregate.execute(&[]).expect("range aggregate")))
        });
    }
    group.finish();
}

fn bench_search_index_warmup(c: &mut Criterion) {
    let dir = tempfile::TempDir::new().expect("temp dir");
    let path = dir.path().join("search-warmup.ddb");
    let db = Db::open_or_create(&path, DbConfig::default()).expect("open search fixture");
    db.execute_batch(
        "CREATE TABLE docs (id INT64 PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL);         CREATE INDEX idx_docs_fts ON docs USING fulltext(title, body) WITH (prefix = '2,3', stopwords = 'none');",
    )
    .expect("create search fixture");
    let mut seed = String::from("BEGIN;");
    for id in 1..=5_000 {
        seed.push_str(&format!(
            "INSERT INTO docs VALUES ({id}, 'Document {id}', 'durable cable battery sound quality item {id}');"
        ));
    }
    seed.push_str("COMMIT;");
    db.execute_batch(&seed).expect("seed search fixture");
    let query = db
        .prepare(
            "SELECT id, bm25('idx_docs_fts') AS rank FROM docs \
             WHERE fulltext_match('idx_docs_fts', 'battery OR durable') \
             ORDER BY rank DESC LIMIT 20",
        )
        .expect("prepare search query");

    let mut group = c.benchmark_group("search_index_warmup");
    group.bench_function("warm_search_indexes", |b| {
        b.iter(|| black_box(db.warm_search_indexes().expect("warm indexes")))
    });
    group.bench_function("warm_first_query", |b| {
        b.iter(|| black_box(query.execute(&[]).expect("search query")))
    });
    group.finish();
}

fn bench_projection_identity(c: &mut Criterion) {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open projection fixture");
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, score FLOAT64)")
        .expect("create projection fixture");
    let mut seed = String::from("BEGIN;");
    for id in 1..=10_000 {
        seed.push_str(&format!(
            "INSERT INTO t VALUES ({id}, 'user-{id}', {}.5);",
            id % 97
        ));
    }
    seed.push_str("COMMIT;");
    db.execute_batch(&seed).expect("seed projection fixture");
    let star = db.prepare("SELECT * FROM t").expect("prepare star");
    let identity = db
        .prepare("SELECT id, name, score FROM t")
        .expect("prepare identity");
    let reordered = db
        .prepare("SELECT score, id, name FROM t")
        .expect("prepare reordered");

    let mut group = c.benchmark_group("projection_identity");
    group.bench_function("select_star_identity", |b| {
        b.iter(|| black_box(star.execute(&[]).expect("star")))
    });
    group.bench_function("select_three_identity", |b| {
        b.iter(|| black_box(identity.execute(&[]).expect("identity")))
    });
    group.bench_function("select_three_reordered_copy", |b| {
        b.iter(|| black_box(reordered.execute(&[]).expect("reordered")))
    });
    group.finish();
}

fn bench_multi_join_reordering(c: &mut Criterion) {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open join fixture");
    db.execute_batch(
        "CREATE TABLE customers (id INT64 PRIMARY KEY, name TEXT);
         CREATE TABLE orders (id INT64 PRIMARY KEY, customer_id INT64, order_date TIMESTAMP);
         CREATE TABLE order_items (id INT64 PRIMARY KEY, order_id INT64, product_id INT64, qty INT64);
         CREATE TABLE products (id INT64 PRIMARY KEY, name TEXT, category TEXT);
         CREATE TABLE inventory (id INT64 PRIMARY KEY, product_id INT64, on_hand INT64);
         CREATE INDEX idx_orders_customer ON orders(customer_id);
         CREATE INDEX idx_items_order ON order_items(order_id);
         CREATE INDEX idx_items_product ON order_items(product_id);
         CREATE INDEX idx_inventory_product ON inventory(product_id);",
    )
    .expect("create join fixture");
    let mut seed = String::from("BEGIN;");
    for id in 1..=500 {
        seed.push_str(&format!(
            "INSERT INTO customers VALUES ({id}, 'Customer {id}');"
        ));
        seed.push_str(&format!(
            "INSERT INTO products VALUES ({id}, 'Product {id}', 'cat{}');",
            id % 8
        ));
        seed.push_str(&format!(
            "INSERT INTO inventory VALUES ({id}, {id}, {});",
            id * 3
        ));
        seed.push_str(&format!(
            "INSERT INTO orders VALUES ({id}, {}, '2026-01-01 00:00:00');",
            1 + id % 500
        ));
        seed.push_str(&format!(
            "INSERT INTO order_items VALUES ({id}, {id}, {}, {});",
            1 + id % 500,
            1 + id % 5
        ));
    }
    seed.push_str("COMMIT;");
    db.execute_batch(&seed).expect("seed join fixture");
    let stmt = db
        .prepare(
            "SELECT c.name, p.category, SUM(oi.qty) AS qty \
             FROM customers c \
             JOIN orders o ON o.customer_id = c.id \
             JOIN order_items oi ON oi.order_id = o.id \
             JOIN products p ON p.id = oi.product_id \
             JOIN inventory i ON i.product_id = p.id \
             WHERE c.id <= 400 \
             GROUP BY c.name, p.category ORDER BY c.name LIMIT 20",
        )
        .expect("prepare five-table join");
    let mut group = c.benchmark_group("multi_join_reordering");
    group.bench_function("five_table_aggregate", |b| {
        b.iter(|| black_box(stmt.execute(&[]).expect("five-table join")))
    });
    group.finish();
}

fn bench_explain_dispatch(c: &mut Criterion) {
    let db = Db::open_or_create(":memory:", DbConfig::default()).expect("open dispatch fixture");
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, val INT64)")
        .expect("create dispatch fixture");
    let mut seed = String::from("BEGIN;");
    for id in 1..=1_000 {
        seed.push_str(&format!("INSERT INTO t VALUES ({id}, {});", id % 17));
    }
    seed.push_str("COMMIT;");
    db.execute_batch(&seed).expect("seed dispatch fixture");
    let count = db.prepare("SELECT COUNT(*) FROM t").expect("prepare count");

    let mut group = c.benchmark_group("explain_dispatch");
    group.bench_function("count_direct_capture_off", |b| {
        b.iter(|| black_box(count.execute(&[]).expect("count")))
    });
    group.bench_function("count_explain_analyze", |b| {
        b.iter(|| {
            black_box(
                db.execute("EXPLAIN ANALYZE SELECT COUNT(*) FROM t")
                    .expect("explain"),
            )
        })
    });
    group.finish();
}

criterion_group!(
    micro_hot_paths,
    bench_scalar_arithmetic,
    bench_numeric_reports,
    bench_wal_frame_encode_decode,
    bench_wal_append_path,
    bench_wal_delta_materialize,
    bench_checksum_and_copy,
    bench_btree_seek,
    bench_btree_insert_split,
    bench_record_encode_decode,
    bench_trigram_kernels,
    bench_index_order_and_range,
    bench_search_index_warmup,
    bench_multi_join_reordering,
    bench_projection_identity,
    bench_explain_dispatch
);
criterion_main!(micro_hot_paths);
