# ORM and Framework Certification

The checked-in matrix is `bindings/orm-certification.json`. It is validated by
`scripts/validate_orm_certification.py` in CI and in the pre-commit runner.

## Certified frameworks

| Language | Framework | Tier | Suite | CI key |
|---|---|---|---|---|
| Python | SQLAlchemy | certified | `bindings/python/tests/test_sqlalchemy.py` | `python-regressions` |
| Node.js | Knex | certified | `bindings/node/knex-decentdb/test/knex.test.js` | `node-knex-tests` |
| .NET | EF Core | certified | `bindings/dotnet/tests/DecentDB.EntityFrameworkCore.Tests` | `dotnet-stack` |
| Go | database/sql | certified | `bindings/go/decentdb-go/driver_test.go` | `go-tests` |

Each certified suite covers connect, schema creation/model setup, CRUD,
transactions, and prepared/positional bindings. The JSON matrix records the
supporting suites and the known gaps.

## Known gaps

- Python: Alembic migration certification is not included.
- Node: Knex migrations/seeds are not included.
- .NET: EF Core conformance is the checked-in subset, not the full provider
  conformance suite.
- Go: Windows cgo linkage is tracked by DDB-57; Bun is an example/smoke, not a
  certified ORM.
- No framework is certified on Linux aarch64 or Windows beyond the lanes listed
  above.

## Adding a framework

1. Add a runnable suite that covers connect, schema, CRUD, transactions, and
   prepared statements.
2. Add the entry to `bindings/orm-certification.json` with language, framework,
   tier, suite paths, CI key, coverage list, and known gaps.
3. Wire the suite into `scripts/do-pre-commit-checks.py` or a GitHub workflow
   and reference that key in the matrix.
4. Run `python3 scripts/validate_orm_certification.py`.
5. Link the kit from the binding reference and update the release matrix.

## Performance notes

Batch insert and cursor iteration are benchmarked by the Rust release metrics
and the per-binding suites; there is no separate ORM microbenchmark yet. Treat
ORM batching as advisory and measure your own workload before relying on it.
