# Application Migrations

DecentDB ships a small, file-based migration workflow for application schemas.
Migration files remain plain SQL; DecentDB adds ordering, checksums, durable
history, branch rehearsal, validation, and a reviewable rollback plan.

> For upgrading an old on-disk *format*, see [Upgrading Legacy Databases](migration.md).
> The format tool is available as `decentdb migrate format`.

## Files and ordering

```text
migrations/
  0001_create_users.sql
  0001_create_users.down.sql
  0002_add_email.sql
  0003_add_status.sql
```

- Files are applied in ascending numeric version order.
- The numeric prefix and the `-- version:` header must agree.
- Versions must be unique; duplicate versions are rejected.
- A companion `<stem>.down.sql` is optional and is used by `migrate revert`.
- Plain SQL files without a header are accepted; the version then comes from
  the filename prefix. Flyway-style `V1__create_users.sql` files and plain
  Liquibase `updateSQL` output are accepted as-is.

`decentdb migrate create` writes the documented header:

```sql
-- decentdb:migration
-- version: 0001
-- name: create_users
-- checksum: 2d784d…
-- created_at_micros: 1796785144935768
-- Write migration SQL below this line. Keep it reversible where possible;
-- add a companion <stem>.down.sql for `migrate revert`.

CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL);
```

The checksum covers the SQL body after the header. `migrate apply` stores the
checksum in history and refuses to apply a changed file under an already-applied
version. Delete the `-- checksum:` header after an intentional edit if you need
to regenerate it, or create a new migration version.

## Commands

```bash
# Create the next versioned file
decentdb migrate create --dir migrations --name create_users \
  --sql "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT NOT NULL)"

# Review without mutating the database
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online --dry-run
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online --plan

# Apply pending files
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online

# Applied / pending / reverted / drift
decentdb migrate status --db app.ddb --dir migrations

# Validate history, views, indexes, policies/masks, and sync metadata
decentdb migrate verify --db app.ddb --dir migrations
```

`migrate status` and `migrate verify` are read-only and work on a database that
has never run a migration. `--format json` is available on apply/status/verify.

## Durable history

Applied versions are recorded in an internal table and exposed as
`sys.migrations`:

```sql
SELECT version, name, checksum, status, applied_at_micros,
       reverted_at_micros, statement_count
FROM sys.migrations
ORDER BY version;
```

`status` is `applied` or `reverted`. History survives restart and WAL
checkpoint. A reverted version can be re-applied by running `migrate apply`
again.

## Branch rehearsal and promotion

```bash
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online \
  --branch migration-rehearsal
```

This creates the branch if needed, applies only pending files on the branch,
prints the branch diff, and leaves `main` untouched. Review the output, then
promote explicitly:

```bash
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online \
  --branch migration-rehearsal --promote
```

Promotion re-applies the validated SQL files to `main` and records history
there. It is not an automatic destructive merge; the confirmation flag is the
promotion gate. The rehearsal branch remains available for audit or restore.

## Rollback

```bash
# Review the down SQL and history update
decentdb migrate revert --db app.ddb --dir migrations --version 2 --plan

# Execute after review
decentdb migrate revert --db app.ddb --dir migrations --version 2 --force
```

Revert requires a companion `.down.sql`. Without one, `--plan` reports that a
reviewable down file or branch diff/restore plan is needed. `--force` is
required for execution because down migrations are treated as destructive.
Use `--branch <name>` to rehearse a rollback.

## Failure recovery

A migration batch and its history insert are submitted together. If a statement
fails, the CLI reports the failing version and leaves the database available:

1. Inspect `decentdb migrate status` and the failing SQL file.
2. Prefer `--branch` rehearsal to reproduce and repair the failure.
3. Use `decentdb branch diff`/`branch restore` if partial DDL needs review.
4. Re-run `migrate apply` after fixing the file; already-applied versions are
   skipped and checksum drift is rejected.

## CI recipes

GitHub Actions with DecentDB's own files:

```yaml
- name: Validate migrations
  run: |
    cargo build --release -p decentdb-cli
    ./target/release/decentdb migrate apply \
      --db app.ddb --dir migrations --plan
    ./target/release/decentdb migrate apply \
      --db app.ddb --dir migrations
    ./target/release/decentdb migrate verify --db app.ddb --dir migrations
```

Flyway-style pipelines can keep Flyway as the authoring tool and use DecentDB
for rehearsal/validation by exporting the generated SQL into ordered files:

```bash
flyway migrate -url=jdbc:postgresql://... -locations=filesystem:db/migration
cp db/migration/V*.sql migrations/
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online --branch flyway-rehearsal
decentdb migrate apply --db app.ddb --dir migrations

# Refuse exclusive schema changes before applying anything
decentdb migrate apply --db app.ddb --dir migrations --online --branch flyway-rehearsal --promote
```

A Liquibase `updateSQL` output can be split into ordered files the same way.
Commit the ordered SQL files with the application so CI validates exactly what
production will apply.

## Validation checks

`migrate verify` runs:

- `history_checksums` — applied non-reverted files match the checked-in
  checksums.
- `indexes` — `sys_indexes` reports no missing runtime index (stale indexes are
  reported and rebuild on next access).
- `query_contracts` — every view compiles with `SELECT * FROM view LIMIT 0`.
- `row_policies_and_masks` — the internal security catalog is readable when
  present.
- `sync_shapes` — `sys_sync_status` is readable, or the database is not
  configured for sync.

Failures are printed per check and the command exits non-zero.
