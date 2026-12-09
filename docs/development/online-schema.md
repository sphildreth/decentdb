# Online-Safe Schema Changes

DecentDB classifies schema changes into three tiers. “Online” means normal
application reads/writes are not stopped for the whole operation; it does not
mean a network connection.

| Tier | Examples | Reader behavior | Writer behavior |
|---|---|---|---|
| `metadata_only` | `CREATE TABLE/VIEW/TRIGGER`, `DROP VIEW/TRIGGER`, `ALTER TABLE ... ADD COLUMN` (not `CREATE TABLE ... AS SELECT`) | Unaffected | Brief catalog update |
| `online_readers` | `CREATE INDEX`, `REINDEX`, `DROP INDEX` | Stable snapshots during build/publish | Writer blocked for the build |
| `exclusive` | column drop/type change, table drop, truncate, other `ALTER TABLE` | Snapshots stay valid, but new writes queue | Writer blocked for the whole rewrite |

## Classify before running

```bash
decentdb schema classify --sql "ALTER TABLE t ADD COLUMN c INT64" --format json
decentdb schema classify --sql "ALTER TABLE t DROP COLUMN c" --require-online
```

`--require-online` exits non-zero for `exclusive` changes. The error tells the
caller to schedule a maintenance window or rehearse on a branch.

## Migration workflow

```bash
decentdb migrate apply --db app.ddb --dir migrations --online --dry-run
decentdb migrate apply --db app.ddb --dir migrations --online
```

The online path classifies every statement before applying anything; an
exclusive statement aborts the run with its migration version and SQL.

## Staged drop-column rewrite

```bash
decentdb schema rewrite --db app.ddb --table items --drop-column legacy --chunk-rows 1000
```

The rewrite:

- creates a shadow table and copies rows in pk-ordered chunks;
- persists progress in `__decentdb_staged_rewrites`;
- aborts if the row count changes (conflicting writes);
- resumes from the persisted pk after a crash/kill;
- atomically renames/drops at cutover.

`sys.staged_rewrites` exposes `table_name`, `column_name`, `shadow_name`,
`last_pk`, `baseline_rows`, and `phase`.

Supported: single-column primary-key tables without secondary indexes,
foreign keys, checks, or generated columns. Other tables get an actionable
error and must use an exclusive maintenance window.

## Current limits

Type changes and broader table rewrites remain exclusive. Readers keep stable
snapshots; the writer is not held for the whole staged copy, but conflicting
writes abort the rewrite rather than being replayed.
