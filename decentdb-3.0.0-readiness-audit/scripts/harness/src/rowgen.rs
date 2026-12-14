//! Deterministic, incremental synthetic row generation.
//!
//! No dataset is ever materialized in full: callers pull one row at a time and
//! the generator keeps only its seed and row counter.

use decentdb::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Schema {
    Narrow,
    Wide,
    Fk,
}

impl Schema {
    pub fn parse(s: &str) -> Self {
        match s {
            "wide" => Self::Wide,
            "fk" => Self::Fk,
            _ => Self::Narrow,
        }
    }
    pub fn name(&self) -> &'static str {
        match self {
            Self::Narrow => "narrow",
            Self::Wide => "wide",
            Self::Fk => "fk",
        }
    }
    pub fn table(&self) -> &'static str {
        match self {
            Self::Narrow => "events",
            Self::Wide => "metrics",
            Self::Fk => "child",
        }
    }
}

pub struct RowSpec {
    pub schema: Schema,
    pub text_len: usize,
    pub blob_len: usize,
    pub payload_len: usize,
}

impl RowSpec {
    pub fn from_args(args: &super::common::Args) -> Self {
        let payload = args.u("payload", 0) as usize;
        Self {
            schema: Schema::parse(&args.s("schema", "narrow")),
            text_len: args.u("text_len", 24) as usize,
            blob_len: args.u("blob_len", 0) as usize,
            payload_len: payload,
        }
    }
}

const UNICODE_ALPHABET: &[char] = &[
    'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r', 's',
    't', 'u', 'v', 'w', 'x', 'y', 'z', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'é', 'ñ',
    'ü', 'ß', 'Ω', 'λ', '中', '文', '日', '本', '語', '한', '국', '😀', '🚀', '✨',
];

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn corpus() -> &'static str {
    use std::sync::OnceLock;
    static CORPUS: OnceLock<String> = OnceLock::new();
    CORPUS.get_or_init(|| {
        let mut out = String::with_capacity(8192);
        let mut i = 0usize;
        while out.len() < 8192 {
            out.push(UNICODE_ALPHABET[i % UNICODE_ALPHABET.len()]);
            i += 1;
        }
        out
    })
}

fn seeded_text(seed: u64, approx_bytes: usize, prefix: &str) -> String {
    let corpus = corpus();
    let mut out = String::with_capacity(approx_bytes + prefix.len() + 24);
    out.push_str(prefix);
    out.push_str(&format!("{seed:016x}-"));
    let mut start = (seed as usize) % 64;
    while start > 0 && !corpus.is_char_boundary(start) {
        start -= 1;
    }
    while out.len() < approx_bytes {
        out.push_str(&corpus[start..]);
    }
    let mut end = approx_bytes.min(out.len());
    while end > 0 && !out.is_char_boundary(end) {
        end -= 1;
    }
    out.truncate(end);
    out
}

pub struct Gen {
    seed: u64,
    row: u64,
}

impl Gen {
    pub fn new(seed: u64) -> Self {
        Self { seed, row: 0 }
    }

    /// Generates the next row for `spec` (row id is monotonically increasing).
    /// Returns the row and an estimate of its logical source bytes.
    pub fn next(&mut self, spec: &RowSpec) -> (Vec<Value>, u64) {
        // Start at 1 so that contiguous integer primary keys satisfy the
        // engine's dense row-id fast path (row_id == position + 1).
        let id = self.row as i64 + 1;
        self.row += 1;
        let mut state = self
            .seed
            .wrapping_mul(0x2545_F491_4F6C_DD1D)
            .wrapping_add(id as u64 + 1);
        let r1 = splitmix64(&mut state);
        let r2 = splitmix64(&mut state);
        match spec.schema {
            Schema::Narrow => {
                let name = format!("user-{id:012}");
                let note = if id % 5 == 0 {
                    Value::Null
                } else {
                    Value::Text(seeded_text(r1, spec.text_len, "note-"))
                };
                let score = ((r2 % 1_000_000) as f64) / 100.0;
                let values = vec![
                    Value::Int64(id),
                    Value::Text(name),
                    Value::Bool(id % 2 == 0),
                    Value::Float64(score),
                    note,
                ];
                let bytes = 8 + 20 + 1 + 8 + 32;
                (values, bytes)
            }
            Schema::Wide => {
                let mut uid = [0u8; 16];
                let hi = splitmix64(&mut state).to_le_bytes();
                let lo = splitmix64(&mut state).to_le_bytes();
                uid[..8].copy_from_slice(&hi);
                uid[8..].copy_from_slice(&lo);
                let title = seeded_text(r1, spec.text_len, "title-");
                let body = if spec.payload_len > 0 {
                    seeded_text(r2, spec.payload_len, "body-")
                } else {
                    seeded_text(r2, spec.text_len * 4, "body-")
                };
                let tag = if id % 7 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("tag-{}", r1 % 1000))
                };
                let payload = if spec.blob_len > 0 {
                    Value::Blob(vec![(id & 0xff) as u8; spec.blob_len])
                } else {
                    Value::Null
                };
                let amount = Value::Decimal {
                    scaled: (r2 % 10_000_000) as i64,
                    scale: 4,
                };
                let created = Value::TimestampMicros(1_700_000_000_000_000 + id * 1_000_000);
                let title_len = title.len() as u64;
                let body_len = body.len() as u64;
                let values = vec![
                    Value::Int64(id),
                    Value::Uuid(uid),
                    Value::Text(title),
                    Value::Text(body),
                    amount,
                    created,
                    Value::Bool(id % 3 == 0),
                    payload,
                    tag,
                ];
                let bytes = 8 + 16 + title_len + body_len + 8 + 8 + 1 + spec.blob_len as u64 + 16;
                (values, bytes)
            }
            Schema::Fk => {
                let values = vec![
                    Value::Int64(id),
                    Value::Int64(id % 100_000),
                    Value::Text(seeded_text(r1, spec.text_len.max(16), "child-")),
                ];
                (values, 8 + 8 + spec.text_len.max(16) as u64)
            }
        }
    }

    pub fn parent_row(&self, id: i64) -> Vec<Value> {
        vec![Value::Int64(id), Value::Text(format!("parent-{id:08}"))]
    }
}

pub fn create_schema_sql(schema: Schema) -> &'static str {
    match schema {
        Schema::Narrow => {
            "CREATE TABLE events (
                id INT64 PRIMARY KEY,
                name TEXT NOT NULL,
                flag BOOL NOT NULL,
                score FLOAT64 NOT NULL,
                note TEXT
            )"
        }
        Schema::Wide => {
            "CREATE TABLE metrics (
                id INT64 PRIMARY KEY,
                uid UUID NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                amount DECIMAL(18,4) NOT NULL,
                created TIMESTAMP NOT NULL,
                active BOOL NOT NULL,
                payload BYTEA,
                tag TEXT
            )"
        }
        Schema::Fk => {
            "CREATE TABLE child (
                id INT64 PRIMARY KEY,
                parent_id INT64 NOT NULL,
                payload TEXT NOT NULL
            )"
        }
    }
}

pub fn create_index_sql(schema: Schema) -> Vec<&'static str> {
    match schema {
        Schema::Narrow => vec![
            "CREATE UNIQUE INDEX events_name_uq ON events(name)",
            "CREATE INDEX events_score_idx ON events(score)",
            "CREATE INDEX events_flag_score_idx ON events(flag, score)",
        ],
        Schema::Wide => vec![
            "CREATE UNIQUE INDEX metrics_uid_uq ON metrics(uid)",
            "CREATE INDEX metrics_created_idx ON metrics(created)",
            "CREATE INDEX metrics_tag_idx ON metrics(tag)",
        ],
        Schema::Fk => vec![
            "CREATE UNIQUE INDEX child_payload_uq ON child(payload)",
            "CREATE INDEX child_parent_idx ON child(parent_id)",
        ],
    }
}

pub fn insert_sql(schema: Schema) -> String {
    match schema {
        Schema::Narrow => {
            "INSERT INTO events (id, name, flag, score, note) VALUES ($1, $2, $3, $4, $5)"
                .to_string()
        }
        Schema::Wide => "INSERT INTO metrics (id, uid, title, body, amount, created, active, payload, tag) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)".to_string(),
        Schema::Fk => "INSERT INTO child (id, parent_id, payload) VALUES ($1, $2, $3)".to_string(),
    }
}

pub fn index_list(schema: Schema) -> Vec<(&'static str, &'static str)> {
    // (kind, DDL)
    match schema {
        Schema::Narrow => vec![
            ("unique", "CREATE UNIQUE INDEX bench_uq ON events(name)"),
            ("nonunique", "CREATE INDEX bench_score ON events(score)"),
            (
                "composite",
                "CREATE INDEX bench_composite ON events(flag, score)",
            ),
            (
                "trigram",
                "CREATE INDEX bench_trigram ON events USING trigram(note)",
            ),
        ],
        Schema::Wide => vec![
            ("unique", "CREATE UNIQUE INDEX bench_uq ON metrics(uid)"),
            (
                "nonunique",
                "CREATE INDEX bench_created ON metrics(created)",
            ),
            (
                "composite",
                "CREATE INDEX bench_composite ON metrics(active, created)",
            ),
            (
                "trigram",
                "CREATE INDEX bench_trigram ON metrics USING trigram(title)",
            ),
        ],
        Schema::Fk => vec![
            ("unique", "CREATE UNIQUE INDEX bench_uq ON child(payload)"),
            ("nonunique", "CREATE INDEX bench_parent ON child(parent_id)"),
        ],
    }
}
