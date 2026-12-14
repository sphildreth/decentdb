# ADR 0222: Application Migration Workflow

**Date:** 2026-12-08
**Status:** Accepted

## Context

Branch rehearsal, diff, restore, and merge are available, but application teams
work with ordered migration files, CI validation, and rollback plans. DecentDB
had only a legacy on-disk-format migration helper (`decentdb-migrate`).

## Decision

Add a file-based application migration workflow while keeping migration files
as plain SQL:

- `decentdb migrate create/apply/revert/status/verify`.
- Ordered `NNNN_name.sql` files with a comment header containing version, name,
  checksum, and creation time. The checksum covers the SQL body after the
  header.
- An internal `__decentdb_migrations` table records applied and reverted
  versions, checksums, timestamps, and statement counts. It is hidden by the
  existing `__decentdb_` catalog-hiding rule and exposed through the
  `sys.migrations` virtual table.
- `apply --dry-run/--plan` is read-only and does not create the history table.
- Branch rehearsal applies pending files on an isolated branch, prints
  `branch_diff`, and leaves `main` untouched. `--promote` is the explicit
  confirmation that re-applies the same validated SQL files to `main`.
- `revert` requires a companion `.down.sql`, a reviewed `--plan`, and
  `--force` before executing destructive SQL.
- `verify` checks history checksums, runtime indexes, view compilation,
  policy/mask catalog readability, and sync metadata readability.

The internal table is ordinary catalog state created with
`CREATE TABLE IF NOT EXISTS`; it does not change the on-disk format version.
ADR 0131 migration-parser coverage is therefore not triggered. Any future
change to the history table's serialized columns or the file header grammar
must include a format/upgrade note and parser coverage.

## Consequences

- No new migration DSL; tool authors can generate SQL files.
- Checksums reject edits to already-applied files. Intentional edits must use a
  new version or remove the checksum header before re-applying on a fresh
  database.
- Promotion is explicit SQL replay, not an automatic destructive branch merge.
  This keeps branch merge semantics conservative.
- The internal table is visible through `sys.migrations` only, not through
  `list_tables` or `sqlite_schema` catalog listings.
