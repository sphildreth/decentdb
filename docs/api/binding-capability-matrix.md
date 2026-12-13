# Binding Cursor and Batch Capability Matrix

The C ABI is the authoritative contract. Higher-level bindings either expose
borrowed row views/streaming directly or materialize results where their idiom
requires random access. This matrix is checked in as documentation; the
language tests referenced below exercise the same prepared query, streaming
sequence, and early close.

| Binding | Cursor / streaming API | Batch fetch/insert helper | Early close | Fallback and notes |
|---|---|---|---|---|
| C ABI | `ddb_stmt_step_row_view`, `ddb_stmt_row_view` | `ddb_stmt_fetch_row_views`, `ddb_stmt_fetch_rows_i64_text_f64`, `ddb_stmt_execute_batch_*` | `ddb_stmt_free` / `ddb_result_free` | Borrowed views only; `ddb_*_value_copy` for ownership. Tests: `tests/bindings/c/row_view_smoke.c`. |
| Python | `Cursor.fetchone`, `fetchmany` (native row-view path when available) | `executemany`, native batch helpers | `Cursor.close` | `fetchall` materializes; SQLAlchemy sees a DB-API cursor. Test: `bindings/python/tests/test_cursor_streaming.py`. |
| Node.js | `Statement.rows()` async iterator, `stepRowView` | `fetchRowsI64TextF64`, `fetchRowsI64TextF64Number`, `executeBatch*` | `Statement.finalize` / `reset` | `allAsync`/`all` materialize by design. Test: `bindings/node/decentdb/test/streaming.test.js`. |
| .NET | `DbDataReader` (`Read`/`ReadAsync`), `AsAsyncEnumerable` | ADO.NET batch and MicroOrm helpers | `Dispose`/`DisposeAsync` | `ToList`/Dapper materialize; reader is forward-only. |
| Go | `database/sql` `Rows.Next`, `FetchRowViews` | `FetchRowViews`, batch statement helpers | `Rows.Close` / `Stmt.Close` | `database/sql` cursors are forward-only; `Next` copies into `driver.Value`. |
| Java/JDBC | `ResultSet.next` forward cursor | `PreparedStatement.executeBatch`, typed batch helpers | `ResultSet.close` / statement close | JDBC result sets are forward-only; `last`/scroll not supported. |
| Dart | `Statement.step` / `readRow` / `nextPage` | Native batch helpers (`executeBatchInt64`, `executeBatchI64TextF64`, `executeBatchTyped`) | statement dispose/close | Materializes only for list-returning convenience APIs. |
| WASM/browser | Query results are JS arrays | batch helpers where the wasm protocol exposes them | result object GC / close | Documented materialization fallback: the wasm protocol returns a decoded result matrix, not borrowed native row views. |

## Shared row-view lifetime rules

1. A row-view pointer is borrowed from the statement or result handle. It is
   valid only until the next advancing/mutating call on that same handle or
   until the handle is freed, whichever comes first.
2. Do not retain `ddb_value_view_t` pointers after `step`, `reset`, `free`, or
   any execution that can replace the result set. Copy with
   `ddb_*_value_copy` when ownership is required.
3. `ddb_stmt_fetch_row_views(include_current_row, max_rows, ...)` returns a
   contiguous matrix of `rows * columns` views. `include_current_row=1`
   includes the row already positioned by a previous step; otherwise fetching
   starts at the next row.
4. Early close is always allowed: callers do not need to drain a cursor before
   freeing the statement or result. Closing a cursor releases native handles;
   subsequent use of the closed handle returns an error.
5. Row views are not thread-safe and must not be shared across threads while
   their owner is alive.

## Conformance fixture

The C, Python, and Node tests use the same seed and query:

```sql
CREATE TABLE teams (id INT64 PRIMARY KEY, name TEXT);
CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, team_id INT64);
INSERT INTO teams VALUES (1, 'alpha'), (2, 'beta');
INSERT INTO users VALUES (1, 'Ada', 1), (2, 'Grace', 2), (3, 'Linus', 1);

SELECT u.id, u.name FROM users u JOIN teams t ON t.id = u.team_id
WHERE u.id <= 3 ORDER BY u.id;
-- expected: (1,'Ada'), (2,'Grace'), (3,'Linus')
```

Bindings that cannot expose borrowed row views document the materialization
fallback above rather than silently claiming zero-copy behavior.

## Performance gate

Use each binding's `bench_fetch` program against the same large fixture. The
streaming/batch path must stay within 2x the native C row-view fetch for the
same row count, and small-result setup must add no more than 1 ms over the
materialized baseline. No binding changes were required by this matrix; it
records the existing gate inputs for CI and local comparison.
