# ADR 0231: Online-Safe Schema Change Tiers

**Date:** 2026-12-09
**Status:** Accepted

## Context

DecentDB keeps one writer and many readers under snapshot isolation. Some DDL is
metadata-only, some lets readers continue while the writer builds/publishes, and
some requires a full exclusive rewrite. The engine previously had no explicit
classification or guard, so a caller could unknowingly request a long exclusive
change in an online maintenance path.

## Decision

Define three tiers:

1. **metadata_only** — catalog-only and effectively instantaneous:
   `CREATE TABLE/VIEW/TRIGGER`, `DROP VIEW/TRIGGER`, and
   `ALTER TABLE ... ADD COLUMN` (no table rewrite).
2. **online_readers** — readers keep stable snapshots while the writer
   builds/rebuilds and atomically publishes: `CREATE INDEX`, `REINDEX`,
   `DROP INDEX`. The writer may still be blocked for the build duration.
3. **exclusive** — table rewrites or destructive operations that require the
   writer lock for the whole operation: column drops/type changes, table drops,
   truncation, and other `ALTER TABLE` forms.

`decentdb schema classify --sql ... [--require-online]` reports the tier and
fails for exclusive changes when online execution is required.
`decentdb migrate apply --online` classifies migration files first and refuses
exclusive statements before applying anything.

Staged/resumable table rewrites are enabled for simple single-column-primary-key
tables: `decentdb schema rewrite --table ... --drop-column ...` creates a
shadow table, copies in chunks, persists `last_pk`/`baseline_rows` in
`__decentdb_staged_rewrites`, aborts if the row count changes, resumes after a
kill, and atomically renames/cuts over. Tables with secondary indexes, foreign
keys, checks, generated columns, or composite keys are rejected with an
actionable error.

Type changes and broader rewrites remain exclusive in this release.

## Consequences

- No silent long exclusive lock in `--online` flows; the error is actionable.
- Readers retain snapshot stability for online-reader-tier changes.
- Metadata-only changes remain fast.
- Staged rewrites remain a follow-up behind the same tier vocabulary.
