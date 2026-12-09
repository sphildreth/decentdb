# OpenTelemetry Export

DecentDB exports its opt-in runtime trace snapshots as OTLP JSON. The core
engine has no network listener or exporter dependency: the CLI writes a file or
stdout, and an external OpenTelemetry Collector/agent forwards it.

## Export

```bash
# Existing tracing-enabled handle data is not shared across handles; this
# command opens the database with tracing enabled for its own workload.
decentdb observability export --db app.ddb --enable-tracing \
  --sql "SELECT * FROM orders WHERE customer_id = 7" \
  --out traces.json
```

Without `--enable-tracing` the export contains no spans. Without `--sql` it
exports whatever the newly opened handle has observed (normally nothing).

## Mapping

| Source | OTLP signal | Name |
|---|---|---|
| `sys.slow_queries` | span | `decentdb.slow_query` |
| `sys.lock_waits` | span | `decentdb.lock_wait` |
| `sys.index_usage.read_count` | sum metric | `decentdb.index.reads` |
| `sys.index_usage.write_count` | sum metric | `decentdb.index.writes` |

Attributes use stable `decentdb.*` keys (`session_id`, `statement.kind`,
`statement.hash`, `status`, `duration_us`, `wait.source`, table/index names,
memory units). `statement.hash` is a stable hash, not the SQL template. Span trace/span IDs are deterministic for a given event
snapshot, so repeated exports of the same buffer are stable.

## Privacy

- SQL text is not exported; only the fingerprint and statement kind.
- Parameter values, paths, TDE keys, and encrypted-path metadata are never
  exported.
- `SqlTextMode::Full` still does not change the exporter: it reads only the
  fingerprint/metadata columns.
- Redaction is enforced by constructing the OTLP document from the trace views,
  not by copying raw events.

## Sampling and collector

Sampling belongs downstream; DecentDB's trace buffers are already bounded by
the tracing budgets. A minimal Collector configuration:

```yaml
receivers:
  file:
    path: traces.json
    format: json
exporters:
  debug: {}
service:
  pipelines:
    traces:
      receivers: [file]
      exporters: [debug]
```

For production, use an OTLP/HTTP or OTLP/gRPC exporter in the Collector and the
sampling/redaction policy appropriate to your environment.

## Trace context in bindings

Python and Node expose W3C `traceparent` helpers:

```python
from decentdb.observability import create_traceparent, child_traceparent, parse_traceparent

traceparent = create_traceparent()
child = child_traceparent(traceparent)
parsed = parse_traceparent(child)
```

```js
const { createTraceparent, childTraceparent, parseTraceparent } = require('decentdb-native');
const parent = createTraceparent();
const child = childTraceparent(parent);
```

Pass the resulting `traceparent` as application metadata/header alongside a
query; it does not alter SQL semantics or engine telemetry. Invalid version/IDs
return `None`/`null` (Python/Node) rather than raising.

## Overhead

Tracing is disabled by default. With tracing disabled, the export path is not
invoked and adds no foreground work. Export cost is proportional to the bounded
trace buffers and runs in the CLI process, not on the database write path.
Downstream sampling should be used if the Collector is slow; DecentDB does not
buffer or retry exporter network failures.
