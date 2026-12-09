# SQLite Compatibility Assessment

`decentdb compat assess` is a static adoption check for SQLite-originated
schemas and SQL. It does **not** import data, rewrite production SQL, or connect
to your database: statements are classified and trial-executed against a
throwaway in-memory database, then reported deterministically.

```bash
decentdb compat assess path/to/schema.sql --format json
decentdb compat assess schema.sql --sql queries.sql --sql migrations.sql
```

## Report

The JSON report has a stable `schema_version` (currently `1`), the input
`files`, a `summary`, and ordered `findings`:

```json
{
  "schema_version": 1,
  "files": ["schema.sql"],
  "summary": {
    "statements": 6,
    "info": 1,
    "warnings": 1,
    "errors": 5,
    "accepted": 2,
    "unsupported": 5
  },
  "findings": [
    {
      "file": "schema.sql",
      "statement": 2,
      "kind": "pragma",
      "severity": "error",
      "message": "PRAGMA `journal_size_limit` is SQLite-specific and is not part of the supported subset",
      "hint": "Remove the PRAGMA or move the behavior to DecentDB configuration/CLI options.",
      "docs": "https://decentdb.org/user-guide/sql-reference/#pragma-compatibility"
    }
  ]
}
```

Each finding has:

- `kind`: `ddl`, `query`, `pragma`, `index`, `function`, or `collation`;
- `severity`: `info`, `warning`, or `error`;
- `message`: the parser/executor result or compatibility reason;
- `hint`: an actionable rewrite or configuration suggestion;
- `docs`: the most relevant documentation anchor.

`info` findings record accepted statements; `warning` findings identify accepted
but undocumented behavior or SQLite-only functions/collations; `error` findings
are statements DecentDB rejects.

## PRAGMA mapping

The assessment uses the documented compatibility subset in
[SQL Reference: PRAGMA Compatibility](sql-reference.md#pragma-compatibility).
Known SQLite-only PRAGMAs (for example `journal_size_limit`, `mmap_size`,
`query_only`, `secure_delete`, and `writable_schema`) are reported as errors.
Undocumented PRAGMAs that happen to execute are reported as warnings rather than
silent successes.

## Exit codes for CI

By default the command exits non-zero when any `error` finding exists:

```bash
decentdb compat assess schema.sql --format json
```

- `--max-errors N` allows up to `N` errors before failing (default `0`).
- `--fail-on error|warning|none` selects the threshold. `warning` fails on
  warnings or errors; `none` always exits `0` for reporting-only runs.
- `--format json` is the stable machine-readable form for CI and agents.

Example GitHub Actions step:

```yaml
- name: SQLite compatibility gate
  run: |
    decentdb compat assess db/sqlite/schema.sql \
      --sql db/sqlite/queries.sql \
      --format json > compat-report.json
```

## Limits

- The report is a compatibility assessment, not a data migration. Use
  [Decent Bench](https://github.com/sphildreth/decent-bench) for conversion and
  richer import/export workflows.
- Trial execution stops at the first syntax error in a statement, so cascade
  errors (for example an index after a failed table) are reported against that
  statement.
- SQLite extensions, virtual tables, and custom collations/functions are not
  loaded; they appear as unsupported or SQLite-specific findings.
- The report is deterministic for the same input files and engine version. It is
  not a substitute for running the application test suite after migration.
