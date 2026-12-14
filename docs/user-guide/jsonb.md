# JSONB Binary Storage

`JSONB` columns and `CAST(... AS JSONB)` use a canonical binary encoding
(length-prefixed values, sorted object keys, typed scalars) stored as BLOB
payloads, so large values use the existing overflow path. `CAST(jsonb AS TEXT)`
and `jsonb_*` functions expose canonical text; the binary decoder feeds
`jsonb_*` functions directly without a JSON text parse.

```sql
CREATE TABLE events (id INT64 PRIMARY KEY, payload JSONB);
INSERT INTO events VALUES (1, CAST('{"user":{"id":7},"tags":["a","b"]}' AS JSONB));

SELECT CAST(payload AS TEXT) AS text_json,
       JSONB_EXTRACT(payload, '$.user.id') AS user_id,
       JSONB_TYPE(payload) AS kind
FROM events;
```

## Behavior

- Malformed JSON is rejected at write/cast time, including JSONB column checks.
- NULL stays NULL through JSONB functions.
- `jsonb_valid`, `jsonb_type`, `jsonb_extract`, `jsonb_array_length`,
  `jsonb_object`, `jsonb_array`, `jsonb_each`, and `jsonb_tree` accept binary
  JSONB or text JSON.
- `->` / `->>` work on JSONB as well as text JSON.
- Expression/path indexes such as
  `CREATE INDEX ... ON t ((jsonb_extract(payload, '$.name')))` can be created,
  persist across reopen, round-trip through SQL dump, and appear as `IndexSeek`
  in `EXPLAIN` when the same expression is compared for equality.
- SQL dumps render JSONB as `CAST('...' AS JSONB)`.
- Tooling reports the column kind as `jsonb_binary`.
- The Go binding decodes object/array JSONB payloads to canonical JSON text so
  Bun/JSON fields keep round-tripping. Other bindings can use
  `CAST(payload AS TEXT)`.

## Binary layout

Each value starts with a one-byte tag:

| Tag | Payload |
|---|---|
| `0` | null |
| `1` / `2` | false / true |
| `3` | `i64` little-endian |
| `4` | `f64` little-endian |
| `5` | `u32` byte length + UTF-8 |
| `6` | `u32` element count + encoded elements |
| `7` | `u32` member count + (`u32` key length + UTF-8 key + encoded value), keys sorted |

The decoder rejects truncated/trailing bytes, unknown tags, non-UTF-8 strings,
and non-finite floats. Encoded values are stored as BLOBs.

## Limits

- There is no separate JSONB path-index type; path indexing uses existing
  expression indexes.
- JSONB values are opaque BLOBs at the C ABI/storage boundary; use the SQL casts
  and functions for text projection.
- ANN/vector indexing is unrelated; see [Vector and Hybrid Search](vector-search.md).

See ADR 0229 (`design/adr/0229-jsonb-binary-storage.md`) for the format and
migration contract.
