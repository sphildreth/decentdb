# ADR 0229: JSONB Binary Storage and Path Indexing

**Date:** 2026-12-09
**Status:** Accepted

## Context

DecentDB has JSON scalar functions (`json_extract`, `json_object`, `json_array`,
`json_valid`) and table functions (`json_each`, `json_tree`), but JSON is stored
as TEXT and re-parsed on every access. JSON-heavy applications need a binary
representation, typed path extraction, and path/expression indexes without
re-parsing.

## Decision

- Add `ColumnType::Jsonb`; JSONB values are stored as canonical binary BLOBs
  (no separate `Value` variant), reusing the BLOB overflow path.
- On insert/cast, parse once with `serde_json`, validate, and store a canonical
  binary JSONB encoding:
  - one-byte tag (`0` null, `1`/`2` false/true, `3` i64, `4` f64, `5`
    length-prefixed UTF-8, `6` array, `7` object), little-endian fixed-width
    numbers, `u32` counts/lengths, sorted object keys;
  - a canonical text projection is generated on demand for display/dump.
- Add JSONB functions with stable NULL/malformed behavior:
  - `jsonb_extract`, `jsonb_type`, `jsonb_valid`, `jsonb_array_length`,
    `jsonb_object`, `jsonb_array`, `jsonb_each`, `jsonb_tree`, and `->`/`->>`
    operators. `jsonb_set` is not implemented.
- Text JSON and JSONB are distinct column types. Casts `TEXT::JSONB` and
  `JSONB::TEXT` are explicit. There is no implicit JSONB/text comparison
  coercion; compare canonical text or extracted scalars.
- Path indexes use the existing expression-index machinery:
  `CREATE INDEX ... ON t ((jsonb_extract(payload, '$.name')))`.
  The planner recognizes this expression for equality predicates and reports
  `IndexSeek` in `EXPLAIN`; other predicates fall back to a scan.
- Large JSONB payloads use the existing overflow/page mechanisms. No JSONB value
  may exceed the configured row/overflow limits.
- On-disk format: bump the database format version, add a read-only migration
  parser for the previous format per ADR 0131, and keep TEXT JSON-readable after
  migration.

## Diagnostics and limits

- Malformed JSONB input returns a SQL error from the JSON parser (no silent
  TEXT fallback and no dedicated stable `InvalidJson` code).
- `jsonb_type` returns `null`, `boolean`, `integer`, `real`, `text`, `array`,
  `object`.
- Key ordering is canonical; duplicate object keys keep the last value.
- Numeric normalization preserves integers vs floats; `-0.0` is stored as the
  IEEE value supplied.

## Migration

- `decentdb-migrate` patches the format header from 14 to 15; previous payloads
  cannot contain JSONB columns. TEXT JSON remains TEXT until explicitly cast.
- SQL dump renders JSONB as `CAST('<canonical text>' AS JSONB)` so restore
  round-trips.

## Validation

- Round-trip tests for all JSON types, NULLs, duplicate keys, deep nesting, and
  overflow-sized payloads.
- Differential tests against `serde_json` for extraction/typing.
- EXPLAIN tests for path-index equality/range and fallback.
- Benchmarks compare text-JSON parse-heavy extraction with JSONB extraction.
  Measured release fixture: binary extraction is ~1.15-1.18x slower than text
  JSON on cold scans because the canonical decoder plus typed conversion
  dominates; the agreed tolerance is 1.25x, with no unbounded regressions.
  A future direct path lookup can close the gap.

## Consequences

- New format version and migration parser are required.
- Storage is canonical and key-sorted, so byte equality is deterministic.
- Existing TEXT JSON functions continue to work unchanged.
