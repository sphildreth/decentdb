# ADR 0238: Order-Preserving Composite Index Keys with an Optional Catalog Marker

**Date:** 2026-12-14
**Status:** Accepted

## Context

DDB-133 needs bounded equality-prefix + trailing-range seeks and ordered sort
elision over composite B-tree indexes. Composite keys historically used
`Row::encode`, which is a valid equality/prefix key but is not byte-ordered by
the trailing field values (for example zigzag LEB128 integer bytes sort 128
before 127). A bounded seek or `ORDER BY` elision over those bytes would be
incorrect.

The existing database/WAL format version must not be bumped and no migration
parser should be required. Older readers also must not see a new-order tree as
if it were a legacy tree.

## Decision

Newly created multi-column B-tree indexes use an order-preserving framed
encoding: each field is the existing canonical single-value key wrapped with a
byte-stuffing terminator, and fields are concatenated. Equality prefixes are
true byte prefixes of matching keys, and tuple lexicographic order matches
value order. Legacy indexes continue to use `Row::encode`.

The metadata is an optional catalog section after the existing PK/index-roots
section, carrying the marked index names and their roots. Marked roots are
excluded from the legacy PK/index-roots entries. Therefore:

- New readers decode both legacy indexes and marked order-preserving indexes.
- Older readers stop decoding at the PK/index-roots section, see no root for a
  marked index, ignore the optional section, and rebuild or fall back from the
  table data using the legacy key representation.
- Every legacy index keeps its existing bytes and takes the legacy fallback
  path (no bounded range seek or order elision over non-ordered bytes).
- No database/WAL format version changes, no page/table-row format changes, and
  no migration parser are required. The optional section is backward-compatible
  in the same manner as the existing optional INCLUDE-columns/fulltext sections.
- The index schema marker is carried only by that optional section; the main
  catalog index entries remain byte-compatible.

## Consequences

- `CREATE INDEX`/rebuilds produce order-preserving composite keys; bounded
  range seeks and ordered sort elision apply to them on both runtime and
  persisted native page-level secondary B+Trees.
- Legacy composite indexes remain correct but do not receive the bounded-seek
  optimization until rebuilt or recreated.
- An older reader that opens a database written by a new writer safely
  ignores the new index representation and rebuilds/falls back from rows.
