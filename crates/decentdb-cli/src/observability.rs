//! OTLP JSON export from runtime trace snapshots.

use std::path::Path;

use anyhow::Result;
use decentdb::{Db, Value};
use serde_json::{Value as Json, json};

pub fn export_otlp(db: &Db, out: Option<&Path>) -> Result<()> {
    let mut spans = Vec::new();
    append_slow_query_spans(db, &mut spans)?;
    append_lock_wait_spans(db, &mut spans)?;
    let metrics = index_usage_metrics(db)?;
    let document = json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "decentdb"}},
                {"key": "service.version", "value": {"stringValue": decentdb::version()}},
                {"key": "telemetry.sdk.name", "value": {"stringValue": "decentdb-otlp-json"}},
            ]},
            "scopeSpans": [{
                "scope": {"name": "decentdb.runtime", "version": decentdb::version()},
                "spans": spans,
            }]
        }],
        "resourceMetrics": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "decentdb"}},
            ]},
            "scopeMetrics": [{
                "scope": {"name": "decentdb.runtime", "version": decentdb::version()},
                "metrics": metrics,
            }]
        }]
    });
    let text = serde_json::to_string_pretty(&document)?;
    match out {
        Some(path) => std::fs::write(path, text + "\n")?,
        None => println!("{text}"),
    }
    Ok(())
}

fn append_slow_query_spans(db: &Db, spans: &mut Vec<Json>) -> Result<()> {
    let result = db.execute("SELECT * FROM sys.slow_queries")?;
    let column = |name: &str| {
        result
            .columns()
            .iter()
            .position(|column| column == name)
            .unwrap_or(0)
    };
    let event = column("event_id");
    let session = column("session_id");
    let connection = column("connection_id");
    let started = column("started_at_unix_ms");
    let duration = column("duration_us");
    let kind = column("statement_kind");
    let fingerprint = column("sql_fingerprint");
    let status = column("status");
    let error = column("error_code");
    for row in result.rows() {
        let values = row.values();
        let event_id = int(&values[event]);
        let started_ms = int(&values[started]).max(0);
        let duration_us = int(&values[duration]).max(0);
        let start_ns = started_ms.saturating_mul(1_000_000);
        let end_ns = start_ns.saturating_add(duration_us.saturating_mul(1_000));
        spans.push(json!({
            "traceId": trace_id("slow", event_id),
            "spanId": span_id("slow", event_id),
            "name": "decentdb.slow_query",
            "kind": 1,
            "startTimeUnixNano": start_ns.to_string(),
            "endTimeUnixNano": end_ns.to_string(),
            "attributes": [
                attr("decentdb.session_id", int(&values[session])),
                attr("decentdb.connection_id", text(&values[connection])),
                attr("decentdb.statement.kind", text(&values[kind])),
                attr("decentdb.statement.hash", format!("{:016x}", fnv(&text(&values[fingerprint])))),
                attr("decentdb.status", text(&values[status])),
                attr("decentdb.duration_us", duration_us),
                attr("decentdb.error_code", optional_text(&values[error])),
            ],
            "status": {"code": if text(&values[status]) == "error" { 2 } else { 1 }},
        }));
    }
    Ok(())
}

fn append_lock_wait_spans(db: &Db, spans: &mut Vec<Json>) -> Result<()> {
    let result = db.execute("SELECT * FROM sys.lock_waits")?;
    let column = |name: &str| {
        result
            .columns()
            .iter()
            .position(|column| column == name)
            .unwrap_or(0)
    };
    let event = column("event_id");
    let session = column("session_id");
    let connection = column("connection_id");
    let duration = column("duration_us");
    let source = column("wait_source");
    let status = column("status");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0);
    for row in result.rows() {
        let values = row.values();
        let event_id = int(&values[event]);
        let duration_us = int(&values[duration]).max(0);
        let end_ns = now_ms.saturating_mul(1_000_000);
        let start_ns = end_ns.saturating_sub(duration_us.saturating_mul(1_000));
        spans.push(json!({
            "traceId": trace_id("lock", event_id),
            "spanId": span_id("lock", event_id),
            "name": "decentdb.lock_wait",
            "kind": 1,
            "startTimeUnixNano": start_ns.to_string(),
            "endTimeUnixNano": end_ns.to_string(),
            "attributes": [
                attr("decentdb.session_id", int(&values[session])),
                attr("decentdb.connection_id", text(&values[connection])),
                attr("decentdb.wait.source", text(&values[source])),
                attr("decentdb.status", text(&values[status])),
                attr("decentdb.duration_us", duration_us),
            ],
            "status": {"code": if text(&values[status]) == "ok" { 1 } else { 2 }},
        }));
    }
    Ok(())
}

fn index_usage_metrics(db: &Db) -> Result<Vec<Json>> {
    let result = db.execute("SELECT * FROM sys.index_usage")?;
    let column = |name: &str| {
        result
            .columns()
            .iter()
            .position(|column| column == name)
            .unwrap_or(0)
    };
    let table = column("table_name");
    let index = column("index_name");
    let kind = column("index_kind");
    let reads_column = column("read_count");
    let writes_column = column("write_count");
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    for row in result.rows() {
        let values = row.values();
        let attributes = vec![
            attr("decentdb.table", text(&values[table])),
            attr("decentdb.index", text(&values[index])),
            attr("decentdb.index_kind", text(&values[kind])),
        ];
        reads.push(
            json!({"asInt": int(&values[reads_column]).to_string(), "attributes": attributes}),
        );
        writes.push(
            json!({"asInt": int(&values[writes_column]).to_string(), "attributes": attributes}),
        );
    }
    Ok(vec![
        json!({"name": "decentdb.index.reads", "unit": "1", "sum": {"dataPoints": reads, "aggregationTemporality": 1, "isMonotonic": true}}),
        json!({"name": "decentdb.index.writes", "unit": "1", "sum": {"dataPoints": writes, "aggregationTemporality": 1, "isMonotonic": true}}),
    ])
}

fn attr(key: &str, value: impl Into<Json>) -> Json {
    let value = value.into();
    let encoded = match value {
        Json::Number(number) => {
            if let Some(value) = number.as_i64() {
                json!({"intValue": value.to_string()})
            } else {
                json!({"doubleValue": number.as_f64().unwrap_or(0.0)})
            }
        }
        Json::Null => json!({"stringValue": ""}),
        other => json!({"stringValue": other.as_str().unwrap_or_default()}),
    };
    json!({"key": key, "value": encoded})
}

fn trace_id(kind: &str, event_id: i64) -> String {
    format!("{:016x}{:016x}", kind_hash(kind), event_id as u64)
}

fn span_id(kind: &str, event_id: i64) -> String {
    format!("{:016x}", (event_id as u64) ^ kind_hash(kind))
}

fn fnv(value: &str) -> u64 {
    value.bytes().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    })
}

fn kind_hash(kind: &str) -> u64 {
    kind.bytes().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    })
}

fn text(value: &Value) -> String {
    match value {
        Value::Text(value) => value.clone(),
        Value::Null => String::new(),
        other => format!("{other:?}"),
    }
}

fn optional_text(value: &Value) -> String {
    text(value)
}

fn int(value: &Value) -> i64 {
    match value {
        Value::Int64(value) => *value,
        _ => 0,
    }
}
