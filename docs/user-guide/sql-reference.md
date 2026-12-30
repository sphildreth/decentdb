# SQL Reference

DecentDB supports a PostgreSQL-like SQL subset.

See also: [Comparison Overview](comparison.md)

## Data Definition Language (DDL)

### CREATE TABLE

```sql
CREATE TABLE table_name (
    column1 datatype [constraints],
    column2 datatype [constraints],
    ...
);
```

Example:
```sql
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE,
    created_at INT,
    CHECK (name IS NULL OR LENGTH(name) > 0)
);
```

Constraints:
- `PRIMARY KEY` — enforces uniqueness and implies `NOT NULL`. If a table has a single INT64 primary key column, omitting it on INSERT will auto-assign the next sequential ID (`INT`/`INTEGER`/`INT64`/`BIGINT` are synonyms here).
- `NOT NULL` — rejects NULL values.
- `UNIQUE` — enforces uniqueness via a secondary index.
- `CHECK (expression)` — row-level validation; the expression must evaluate to `TRUE` or `NULL` (only `FALSE` is a violation).
- `DEFAULT value` — default value used when a column is omitted from INSERT or
  when `DEFAULT` is supplied in INSERT VALUES or an UPDATE assignment.
- `REFERENCES table(column)` — foreign key constraint.
- `GENERATED ALWAYS AS (expr) STORED|VIRTUAL` — computed column in persisted (`STORED`) or read-time (`VIRTUAL`) mode (see [Generated Columns](#generated-columns)).

`SERIAL`, `BIGSERIAL`, and `SMALLSERIAL` declarations use native auto-assignment
when the declared column is the single integer primary key. Other serial
declarations are rejected. JSON declarations store validated JSON text; JSONB
declarations store canonical binary JSONB (BLOB-backed, overflow-aware);
`VECTOR(dim)` stores fixed-dimension f32 values (`dim` 1–4096). BYTEA accepts
PostgreSQL hex input such as `'\x0001ff'`.

### CREATE TEMP TABLE / CREATE TEMP VIEW

```sql
CREATE TEMP TABLE temp_results (id INT, value TEXT);
CREATE TEMP VIEW temp_summary AS SELECT category, COUNT(*) AS cnt FROM products GROUP BY category;
```

Session-scoped temporary objects that are not persisted to disk. They are visible only to the connection that created them and are dropped when the connection closes. See `design/adr/0109-temporary-tables-views.md`.

### CREATE SCHEMA

```sql
CREATE SCHEMA app;
CREATE SCHEMA IF NOT EXISTS analytics;
```

Notes:
- Schemas are currently catalog namespaces only (name registration and persistence).
- `main.` and `temp.` qualified local object names are supported as compatibility
  aliases for persisted and session-scoped objects.
- Registered application schemas are not object owners yet. Schema-qualified
  relation names outside `main`, `temp`, and built-in compatibility namespaces
  (for example `app.users`) are rejected.
- `CREATE SCHEMA ... AUTHORIZATION ...` and inline schema elements are not supported.

### Security DDL

Row policies and column masks are durable security metadata. Audit context is
connection-local metadata supplied by the host application.

```sql
SET AUDIT CONTEXT tenant_id = 'tenant-a';
SET AUDIT CONTEXT actor = 'alice@example.com';

CREATE POLICY tenant_filter
  ON invoices
  USING tenant_id = current_tenant();

CREATE MASK ssn_mask
  ON employees(ssn)
  USING '***-**-' || right(ssn, 4);

ALTER POLICY tenant_filter DISABLE;
ALTER MASK ssn_mask ENABLE;
DROP POLICY IF EXISTS tenant_filter;
DROP MASK IF EXISTS ssn_mask;
```

Policy expressions must evaluate to `BOOL`; `FALSE` and `NULL` hide the row.
Masks rewrite query output for matching columns without changing stored values.
See [Local Data Security](security.md) for TDE, policy, masking, and audit
context details.

### CREATE INDEX

```sql
-- B-Tree index (default)
CREATE INDEX index_name ON table_name(column_name);

-- Trigram index for text search
CREATE INDEX index_name ON table_name USING trigram(column_name);

-- Full-text index for tokenized search and BM25 ranking
CREATE INDEX index_name
ON table_name USING fulltext(title, body)
WITH (prefix = '2,3', diacritics = 'remove');

-- Spatial index for GEOMETRY / GEOGRAPHY
CREATE INDEX index_name ON table_name USING spatial(column_name);

-- Unique index
CREATE UNIQUE INDEX index_name ON table_name(column_name);

-- Partial/filtered index (BTREE only)
CREATE INDEX index_name ON table_name(column_name) WHERE column_name IS NOT NULL;

-- Expression index (BTREE only; single expression)
CREATE INDEX index_name ON table_name((LOWER(column_name)));

-- Covering index (BTREE only; include payload columns)
CREATE INDEX index_name ON table_name(column_name) INCLUDE (other_col, more_col);
```

Notes:
- Partial/filtered indexes are supported for BTREE indexes with arbitrary predicates (including multi-column and `UNIQUE`). Partial trigram indexes are not supported.
- Full-text indexes are supported for one or more plain `TEXT` columns and are
  queried with `fulltext_match('index_name', query)` plus optional
  `bm25('index_name')` ranking. Predicates work on the base table, through
  aliases, in joins, and in aggregate-only queries such as
  `SELECT COUNT(*) FROM docs WHERE fulltext_match(...)`. Full-text indexes do
  not support `UNIQUE`, predicates, expressions, or `INCLUDE` columns.
- Spatial indexes are supported for a single `GEOMETRY` or `GEOGRAPHY` column and accelerate `ST_DWithin`, `ST_Intersects`, `ST_Contains`, `ST_Within`, `ST_Equals`, and nearest-neighbor `<->` planning.
- Covering indexes (`INCLUDE (...)`) are supported for BTREE key-column indexes and store additional non-key columns in index metadata for compatibility.
- Expression indexes are currently limited to **a single** deterministic expression:
  - column reference
  - `LOWER(col)`, `UPPER(col)`, `TRIM(col)`, `LENGTH(col)`
  - `CAST(col AS INT64|FLOAT64|TEXT|BOOL)`
- `UNIQUE` expression indexes, partial expression indexes, and multi-expression index keys are not supported.
- `INCLUDE (...)` is not supported on expression or trigram indexes, and included columns cannot duplicate key columns.
- `COLLATE BINARY` in persistent column and index definitions is accepted as
  the default binary behavior. Persistent `NOCASE` and `RTRIM` column/index
  collations are rejected; query-time collations are supported separately.

### DROP TABLE / DROP INDEX / ALTER INDEX

```sql
DROP TABLE table_name;
DROP INDEX index_name;
ALTER INDEX index_name VERIFY;
ALTER INDEX index_name REBUILD;
```

`ALTER INDEX ... VERIFY` and `ALTER INDEX ... REBUILD` are supported for
full-text indexes. `VERIFY` validates the derived runtime index against base
table rows, and `REBUILD` reconstructs it synchronously.

### ALTER TABLE

Modify the structure of an existing table.

#### Add Column

```sql
ALTER TABLE table_name ADD COLUMN column_name datatype [constraints];
```

Adds a new column to the table. Existing rows will have `NULL` values for the new column.

Example:
```sql
-- Add a new column with no default
ALTER TABLE users ADD COLUMN age INT;

-- Add a column with NOT NULL constraint
-- (will fail if table has existing rows)
ALTER TABLE users ADD COLUMN status TEXT NOT NULL DEFAULT 'active';
```

#### Drop Column

```sql
ALTER TABLE table_name DROP COLUMN column_name;
```

Removes a column from the table. This operation:
- Deletes all data in that column
- Automatically drops any indexes on that column
- Rebuilds remaining indexes
- Migrates all data to a new table structure

Example:
```sql
ALTER TABLE users DROP COLUMN age;
```

#### Rename Column

```sql
ALTER TABLE table_name RENAME COLUMN old_column_name TO new_column_name;
```

Renames a column in table metadata. This operation also updates index and foreign-key metadata that reference the renamed column.

Example:
```sql
ALTER TABLE users RENAME COLUMN name TO full_name;
```

#### Alter Column Type

```sql
ALTER TABLE table_name ALTER COLUMN column_name TYPE new_datatype;
```

Changes the type of an existing column by rewriting table rows and rebuilding indexes on the table.

Example:
```sql
ALTER TABLE users ALTER COLUMN age TYPE TEXT;
```

**Notes:**
- Supported `ALTER TABLE` operations: `ADD COLUMN`, `DROP COLUMN`, `RENAME TO`, `RENAME COLUMN`, `ALTER COLUMN TYPE`, `ADD CONSTRAINT`, `DROP CONSTRAINT`
- `ALTER TABLE` operations are currently rejected for tables that define `CHECK` constraints
- `ALTER TABLE` operations are currently rejected for tables that define expression indexes
- `RENAME COLUMN` is rejected when dependent views exist
- `ALTER COLUMN TYPE` currently supports only `INT64`, `FLOAT64`, `TEXT`, and `BOOL`
- `ALTER COLUMN TYPE` is rejected for PRIMARY KEY columns, FK child columns, and columns referenced by foreign keys
- `ADD CONSTRAINT` supports named `CHECK`, named `FOREIGN KEY`, and named `UNIQUE`
- Existing rows are validated before a new constraint is committed
- Duplicate constraint names are rejected across named `CHECK`, `FOREIGN KEY`, and `UNIQUE` constraints
- `DROP CONSTRAINT` supports named `CHECK`, `FOREIGN KEY`, and named `UNIQUE` constraints backed by table indexes
- Schema changes require an exclusive lock on the database

### CREATE VIEW / DROP VIEW / ALTER VIEW

```sql
CREATE VIEW view_name AS SELECT ...;
CREATE VIEW IF NOT EXISTS view_name AS SELECT ...;
CREATE OR REPLACE VIEW view_name AS SELECT ...;

DROP VIEW [IF EXISTS] view_name;

ALTER VIEW view_name RENAME TO new_name;
```

Example:
```sql
CREATE VIEW active_users AS
  SELECT id, email FROM users WHERE status = 'active';

ALTER VIEW active_users RENAME TO active_users_v1;
DROP VIEW active_users_v1;
```

**Notes:**
- View definitions must be a pure `SELECT` statement.
- Views may include GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET, and DISTINCT ON — these are expanded as derived tables at query time.
- Views are read-only unless you define `INSTEAD OF` triggers for DML.
- Parameters (`$1`, etc.) are not allowed in view definitions.
- Dropping or renaming a view is `RESTRICT`ed when dependent views exist.

### CREATE TRIGGER / DROP TRIGGER

```sql
CREATE TRIGGER trigger_name
AFTER INSERT OR UPDATE OR DELETE ON table_name
FOR EACH ROW
EXECUTE FUNCTION decentdb_exec_sql('single_dml_sql');

CREATE TRIGGER trigger_name
INSTEAD OF INSERT OR UPDATE OR DELETE ON view_name
FOR EACH ROW
EXECUTE FUNCTION decentdb_exec_sql('single_dml_sql');

DROP TRIGGER [IF EXISTS] trigger_name ON object_name;
```

Example:
```sql
CREATE TABLE audit (tag TEXT);
CREATE TRIGGER users_ins_audit
AFTER INSERT ON users
FOR EACH ROW
EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO audit(tag) VALUES (''I'')');
```

**Notes:**
- Trigger support is intentionally narrow:
  - timing: `AFTER` (tables) and `INSTEAD OF` (views)
  - events: `INSERT`, `UPDATE`, `DELETE`
  - scope: `FOR EACH ROW` only
- Trigger action SQL must be exactly one DML statement (`INSERT`, `UPDATE`, or `DELETE`) and cannot use parameters.
- Trigger actions do not support `NEW`/`OLD` row references.
- View DML without a matching `INSTEAD OF` trigger remains read-only.

## Data Manipulation Language (DML)

### INSERT

```sql
INSERT INTO table_name VALUES (val1, val2, ...);
INSERT INTO table_name (col1, col2) VALUES (val1, val2);
INSERT INTO table_name (...) VALUES (...) ON CONFLICT DO NOTHING;
INSERT INTO table_name (...) VALUES (...) ON CONFLICT (col1, col2) DO NOTHING;
INSERT INTO table_name (...) VALUES (...) ON CONFLICT ON CONSTRAINT constraint_name DO NOTHING;
INSERT INTO table_name (...) VALUES (...) ON CONFLICT (col1, col2) DO UPDATE SET col3 = EXCLUDED.col3;
INSERT INTO table_name (...) VALUES (...) ON CONFLICT ON CONSTRAINT constraint_name DO UPDATE SET col3 = EXCLUDED.col3 WHERE table_name.col4 > 0;
INSERT INTO table_name (...) VALUES (...) RETURNING *;
INSERT INTO table_name (...) VALUES (...) RETURNING col1, col2;
```

Notes:
- A single INT64 `PRIMARY KEY` column supports auto-assignment. If the column is omitted from the INSERT column list, DecentDB automatically assigns the next sequential ID:
  ```sql
  CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
  INSERT INTO users (name) VALUES ('Alice');  -- id auto-assigned as 1
  INSERT INTO users (name) VALUES ('Bob');    -- id auto-assigned as 2
  INSERT INTO users VALUES (10, 'Carol');     -- explicit id = 10
  INSERT INTO users (name) VALUES ('Dave');   -- id auto-assigned as 11
  ```
- `ON CONFLICT ... DO NOTHING` is supported.
- `ON CONSTRAINT name` resolves against DecentDB unique index names.
- `ON CONFLICT ... DO UPDATE` is supported with explicit conflict target (`(cols)` or `ON CONSTRAINT name`).
- In `DO UPDATE` expressions, unqualified columns resolve to the target table; `EXCLUDED.col` is supported.
- Targetless `ON CONFLICT DO UPDATE` is not supported.
- `INSERT ... RETURNING` is supported.
- `CHECK` constraints are enforced on `INSERT` and `UPDATE` (including `ON CONFLICT ... DO UPDATE`).
- CHECK fails only when the predicate is `FALSE`; `TRUE` and `NULL` pass.
- `UPDATE ... RETURNING` and `DELETE ... RETURNING` are supported.

### SELECT

```sql
SELECT * FROM table_name;
SELECT col1, col2 FROM table_name WHERE condition;
SELECT DISTINCT col1 FROM table_name;
SELECT DISTINCT ON (category) category, name FROM products ORDER BY category, price;
SELECT * FROM table_name ORDER BY col1 ASC, col2 DESC NULLS LAST;
SELECT * FROM table_name LIMIT 10 OFFSET 20;
SELECT * FROM table_name OFFSET 20 ROWS FETCH FIRST 10 ROWS ONLY;  -- SQL:2008 syntax
SELECT id FROM a UNION ALL SELECT id FROM b;
```

### UPDATE

```sql
UPDATE table_name SET col1 = val1 WHERE condition;
```

### DELETE

```sql
DELETE FROM table_name WHERE condition;
```

### ANALYZE

Collects table and index statistics used by the query planner (row counts and index key cardinality).

```sql
ANALYZE;
ANALYZE table_name;
```

Notes:
- `ANALYZE table_name` computes statistics for a single table.
- `ANALYZE` (no table) analyzes all tables.
- `ANALYZE` is a write operation and is currently rejected inside an explicit transaction (`BEGIN`/`COMMIT`).

## Query Features

### WHERE Clause

Supports:
- Comparison operators: `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`
- Logical operators: `AND`, `OR`, `NOT`
- Arithmetic operators: `+`, `-`, `*`, `/`
- Pattern matching: `LIKE`, `ILIKE` (case-insensitive), with optional `ESCAPE` clause
- Null checks: `IS NULL`, `IS NOT NULL`
- Null-safe comparisons: `IS DISTINCT FROM`, `IS NOT DISTINCT FROM`
- IN operator: `col IN (val1, val2, ...)` or `col IN (SELECT ...)`
- Scalar subqueries: a parenthesized `SELECT` that returns a single value, usable anywhere an expression is expected
- Range predicates: `BETWEEN`, `NOT BETWEEN`
- Existence predicates: `EXISTS (SELECT ...)`
- Membership predicates: `col IN (SELECT ...)` / `col NOT IN (SELECT ...)`.
  Uncorrelated subqueries are materialized once per statement and answered
  from a hash set, so they scale with outer rows rather than re-running the
  subquery per row. `EXPLAIN` shows `MaterializedSubqueryFilter`. Correlated
  subqueries still evaluate with the outer row as before.
- String concatenation: `lhs || rhs`

NULL handling follows SQL three-valued logic:
- Comparisons with `NULL` evaluate to `NULL` (unknown), not `TRUE` or `FALSE`
- `NOT NULL` is `NULL`
- In `WHERE`, only `TRUE` keeps a row (`FALSE` and `NULL` are both filtered out)
- `IS DISTINCT FROM` treats `NULL` as a comparable value: `NULL IS DISTINCT FROM NULL` is `FALSE`, and `NULL IS DISTINCT FROM 1` is `TRUE`. `IS NOT DISTINCT FROM` is the inverse.

`ORDER BY` uses PostgreSQL-compatible NULL placement by default: ascending order
places NULLs last, and descending order places them first. Add an explicit
`NULLS FIRST` or `NULLS LAST` clause to override the default; the clause is
independent of `ASC`/`DESC` and is preserved in views and SQL dumps.

```sql
SELECT name, score FROM players ORDER BY score DESC NULLS LAST;
SELECT name, score FROM players ORDER BY score ASC NULLS FIRST;
```

A bare integer in `ORDER BY` is a 1-based ordinal reference to the select list,
matching PostgreSQL: `ORDER BY 1` sorts by the first output expression. An
out-of-range ordinal is rejected with `ORDER BY position N is not in select
list`. The same ordinal rule applies to `GROUP BY` (see Aggregate Functions).

When a single-column B-tree index covers the leading `ORDER BY` key, a query
with `LIMIT` can be satisfied by walking that index instead of sorting the full
input; `EXPLAIN` renders this as `IndexOrderScan`. Range predicates on an
indexed column (for example `order_date >= '2026-01-01'` or `BETWEEN`) can use
an `IndexRangeScan` instead of a full table scan. Index-order scans honor
`ASC`/`DESC` and explicit `NULLS FIRST`/`NULLS LAST`; when the requested NULL
placement cannot be produced by the index, the planner keeps an explicit sort.

```sql
SELECT * FROM users WHERE age > 18 AND name LIKE '%son%';
SELECT * FROM users WHERE email IS NOT NULL;
SELECT * FROM users WHERE id IN (1, 2, 3);
SELECT * FROM users WHERE id IN (SELECT user_id FROM orders WHERE amount > 100);
SELECT * FROM users WHERE age = (SELECT MAX(age) FROM users);
SELECT * FROM users WHERE age BETWEEN 18 AND 30;
SELECT * FROM users WHERE name LIKE 'a\_%' ESCAPE '\';
SELECT * FROM users WHERE status IS DISTINCT FROM 'active';
```

### Collations

DecentDB supports built-in query-time collations for compatibility SQL:

- `BINARY` — default byte/codepoint comparison.
- `NOCASE` — ASCII case-insensitive comparison for `A-Z` and `a-z`.
- `RTRIM` — compares text after trimming trailing ASCII spaces.

Supported forms include `ORDER BY expression COLLATE <name>` and comparison
expressions where either side is explicitly collated.

```sql
SELECT name FROM users ORDER BY name COLLATE NOCASE;
SELECT * FROM users WHERE name COLLATE NOCASE = 'alice';
SELECT 'a ' COLLATE RTRIM = 'a';
```

Current limits:

- `COLLATE` in `GROUP BY` keys and `DISTINCT` keys is rejected.
- Persistent non-binary column and index collations are rejected. This avoids
  claiming that a binary index satisfies non-binary collation semantics.
- `NOCASE` is ASCII-only; it is not a Unicode collation.

### Scalar Functions

Supported scalar functions:

**General:**
- `COALESCE`
- `NULLIF`
- `CAST(expr AS type)` for `INT/INTEGER/INT64`, `FLOAT/FLOAT64/REAL`, `DECIMAL/NUMERIC`, `TEXT`, `BOOL/BOOLEAN`, `UUID`
- `CASE WHEN ... THEN ... ELSE ... END` and `CASE expr WHEN ... THEN ... ELSE ... END`

**String:**
- `LENGTH`
- `LOWER`
- `UPPER`
- `TRIM`
- `LTRIM(str [, chars])` — remove leading characters (default: whitespace)
- `RTRIM(str [, chars])` — remove trailing characters (default: whitespace)
- `REPLACE`
- `SUBSTRING` / `SUBSTR`
- `INSTR(str, substr)` — returns 1-based position of first occurrence (0 if not found)
- `LEFT(str, n)` — first `n` characters
- `RIGHT(str, n)` — last `n` characters
- `LPAD(str, len [, fill])` — pad left to `len` with `fill` (default: space)
- `RPAD(str, len [, fill])` — pad right to `len` with `fill` (default: space)
- `REPEAT(str, n)` — repeat string `n` times
- `REVERSE(str)` — reverse a string
- `CHR(n)` / `CHAR(n)` — returns the character for ASCII code point `n`
- `HEX(val)` — returns uppercase hexadecimal encoding of text, a BLOB, or a UUID

**Math:**
- `ABS`
- `ROUND`
- `CEIL` / `CEILING`
- `FLOOR`
- `SIGN(x)` — returns -1, 0, or 1
- `SQRT(x)` — square root (returns FLOAT64; errors on negative input)
- `POWER(x, y)` / `POW(x, y)` — exponentiation (returns FLOAT64)
- `MOD(x, y)` — modulo (also available as `x % y` operator)
- `LN(x)` — natural logarithm
- `LOG(x)` / `LOG10(x)` — base-10 logarithm; `LOG(base, x)` for custom base
- `EXP(x)` — exponential (e^x)
- `RANDOM()` — random float in [0, 1)

**UUID:**
- `GEN_RANDOM_UUID`
- `UUID_PARSE`
- `UUID_TO_STRING`

**JSON:**
- `JSON_ARRAY_LENGTH(json [, path])` — returns element count of a JSON array
- `JSON_EXTRACT(json, path)` — extracts a value using JSONPath (`$`, `$[N]`, `$.key`)
- `JSON_TYPE(json)` — returns the type as a string (`null`, `boolean`, `integer`, `real`, `text`, `array`, `object`)
- `JSON_VALID(json)` — returns 1 if valid JSON, 0 otherwise
- `JSONB_VALID`, `JSONB_EXTRACT`, `JSONB_TYPE`, `JSONB_ARRAY_LENGTH`,
  `JSONB_OBJECT`, `JSONB_ARRAY` — JSONB aliases that accept binary JSONB or
  text JSON. `CAST(text AS JSONB)` validates/canonicalizes;
  `CAST(jsonb AS TEXT)` returns canonical text.
- `JSON_OBJECT(key1, val1, ...)` — creates a JSON object from key-value pairs
- `JSON_ARRAY(val1, val2, ...)` — creates a JSON array from arguments
- `json -> key` — JSON field access (returns JSON text). Works with text keys on objects and integer indexes on arrays.
- `json ->> key` — JSON field access (returns text). Extracts the value as plain text.

**VECTOR:**

- `VECTOR(dim)` — fixed-dimension `f32` vector, `dim` 1–4096, stored in the
  BLOB/overflow path. `CAST('[1,2,3]' AS VECTOR(3))` validates dimensions and
  finite values; dumps render the same cast.
- `VECTOR_L2(a, b)` / `l2_distance(a, b)` — Euclidean distance.
- `VECTOR_COSINE(a, b)` / `cosine_distance(a, b)` — cosine distance.
- `VECTOR_DOT(a, b)` / `dot_product(a, b)` — dot product.
- `RRF(rank1, ..., rankN, k)` / `reciprocal_rank_fusion(...)` — reciprocal rank
  fusion score `sum(1/(k+rank))`.
- `CREATE INDEX ... USING vector (column)` — durable exact payload index;
  `sys.vector_indexes` reports dimension and metric. ANN is not enabled.
- `ORDER BY vector_l2(column, query) LIMIT k` reports `VectorSearch` in
  `EXPLAIN`; result ordering is exact.

**Date/Time:**
- `NOW()` / `CURRENT_TIMESTAMP` — current date and time as a native TIMESTAMP value
- `CURRENT_DATE` — current date as `YYYY-MM-DD` TEXT
- `CURRENT_TIME` — current time as `HH:MM:SS` TEXT
- `DATE(value)` — parse/normalize a date string
- `DATETIME(value)` — parse/normalize a datetime string
- `STRFTIME(format, value)` — format a datetime using `%Y`, `%m`, `%d`, `%H`, `%M`, `%S`, `%w`
- `EXTRACT(field FROM value)` — extract `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND` from a TIMESTAMP column or datetime string
- `DATE_TRUNC(part, value)` — truncate a timestamp to `year`, `month`, `day`, `hour`, `minute`, or `second`
- `DATE_PART(part, value)` — alias-style extraction for date/time parts such as `year` and `doy`
- `DATE_DIFF(part, start, end)` — difference between two date/time values in the requested part
- `LAST_DAY(value)` — last day of the month for a date/time value
- `NEXT_DAY(value, weekday)` — next named weekday after a date/time value
- `MAKE_DATE(year, month, day)` — construct a date string
- `MAKE_TIMESTAMP(year, month, day, hour, minute, second)` — construct a TIMESTAMP value
- `TO_TIMESTAMP(value [, format])` — convert Unix seconds or supported formatted text to TIMESTAMP
- `AGE(end, start)` — interval-style text difference between two date/time values
- `CAST(value AS TIMESTAMP)` — convert an ISO 8601 string or int64 microseconds to a native TIMESTAMP

**Other:**
- `PRINTF(format, args...)` — **not implemented**; calling it returns
  `unsupported scalar function printf`. Use `||` and the string functions above.
- `fulltext_match(index_name, query)` — boolean predicate over a full-text
  index. It resolves the indexed table through aliases, joins (including outer
  joins), subqueries, and aggregate-only query blocks; the query text may be a
  prepared parameter.
- `bm25(index_name)` — FLOAT64 ranking score for rows matched by
  `fulltext_match` in the same query block, including joined query blocks.
- `current_database()` / `current_schema()` — return `main`
- `database()` / `schema()` — compatibility aliases returning `main`
- `version()` — returns the DecentDB engine version string

`sqlite_version()` and `pg_backend_pid()` are deliberately rejected instead of
returning misleading SQLite or PostgreSQL server values.

**Spatial:**
- Constructors: `ST_Point`, `ST_MakePoint`, `ST_PointZ`, `ST_PointM`, `ST_PointZM`, `ST_GeogPoint`, `ST_GeogPointZ`, `ST_GeogPointM`, `ST_GeogPointZM`
- Text/binary/JSON I/O: `ST_GeomFromText`, `ST_GeogFromText`, `ST_GeomFromWKB`, `ST_GeogFromWKB`, `ST_GeomFromGeoJSON`, `ST_GeogFromGeoJSON`, `ST_AsText`, `ST_AsBinary`, `ST_AsGeoJSON`
- Accessors: `ST_SRID`, `ST_SetSRID`, `ST_GeometryType`, `ST_X`, `ST_Y`, `ST_Z`, `ST_M`, `ST_IsValid`
- Predicates and measurements: `ST_Distance`, `ST_DWithin`, `ST_Intersects`, `ST_Contains`, `ST_Within`, `ST_Equals`, `ST_Length`, `ST_Area`
- Distance operator: `left <-> right`

```sql
SELECT COALESCE(nickname, name) FROM users;
SELECT NULLIF(status, 'active') FROM users;
SELECT LENGTH(name), LOWER(name), UPPER(name), TRIM(name) FROM users;
SELECT REPLACE(name, 'old', 'new') FROM users;
SELECT SUBSTRING(name, 1, 3) FROM users;
SELECT LEFT(name, 3), RIGHT(name, 3) FROM users;
SELECT LPAD(code, 5, '0'), RPAD(name, 20) FROM items;
SELECT REPEAT('*', 5);  -- Returns '*****'
SELECT REVERSE('hello');  -- Returns 'olleh'
SELECT ABS(balance), ROUND(price, 2), CEIL(rating), FLOOR(rating) FROM products;
SELECT SQRT(area), POWER(base, 2), MOD(total, 10) FROM data;
SELECT LN(x), LOG(x), EXP(x), SIGN(x) FROM data;
SELECT RANDOM();  -- Random float in [0, 1)
SELECT 17 % 5;  -- Modulo operator, returns 2
SELECT INSTR('hello world', 'world');  -- Returns 7
SELECT CHR(65);  -- Returns 'A'
SELECT HEX('ABC');  -- Returns '414243'
SELECT GEN_RANDOM_UUID();
SELECT UUID_TO_STRING(id) FROM users;
SELECT CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID);
SELECT TRIM(name) || '_suffix' FROM users;
SELECT CAST(id AS TEXT) FROM users;
SELECT CAST('12.34' AS DECIMAL(10,2));
SELECT CASE WHEN active THEN 'on' ELSE 'off' END FROM users;
SELECT id, bm25('idx_docs_search') AS rank
FROM docs
WHERE fulltext_match('idx_docs_search', 'database OR search')
ORDER BY rank DESC;
SELECT JSON_ARRAY_LENGTH('["a","b","c"]');  -- Returns 3
SELECT JSON_EXTRACT('{"name":"Alice"}', '$.name');  -- Returns 'Alice'
SELECT JSON_TYPE('{"a":1}');  -- Returns 'object'
SELECT JSON_VALID('not json');  -- Returns 0
SELECT JSON_OBJECT('name', 'Alice', 'age', 30);
SELECT JSON_ARRAY(1, 'two', 3.0);

-- JSONB and vectors
SELECT JSONB_EXTRACT(CAST('{"a":{"b":2}}' AS JSONB), '$.a.b');  -- 2
SELECT VECTOR_L2(CAST('[1,2,3]' AS VECTOR(3)), CAST('[1,2,4]' AS VECTOR(3)));  -- 1
SELECT RRF(1, 2, 60);
SELECT '{"a":1}' -> 'a';  -- Returns '1' (JSON text)
SELECT '{"a":"hello"}' ->> 'a';  -- Returns 'hello' (text)
SELECT '[10,20,30]' -> 1;  -- Returns '20' (JSON text, 0-indexed)
SELECT '[10,20,30]' ->> 1;  -- Returns '20' (text)
SELECT NOW(), CURRENT_DATE, CURRENT_TIME;
SELECT EXTRACT(YEAR FROM '2026-02-24');  -- Returns 2026
SELECT STRFTIME('%Y-%m-%d', CURRENT_TIMESTAMP);
SELECT DATE_TRUNC('month', '2024-03-15 14:30:45');
SELECT DATE_DIFF('day', '2024-03-10', '2024-03-15');
SELECT LAST_DAY('2024-02-11');
SELECT NEXT_DAY('2024-03-15', 'Monday');
SELECT MAKE_DATE(2024, 3, 15);
SELECT TO_TIMESTAMP(1710505800);
SELECT AGE('2024-03-15', '2024-03-14');
SELECT ST_DWithin(geog, ST_GeogPoint(-97.7431, 30.2672), 5000) FROM places;
SELECT ST_Area(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'));
```

### Common Table Expressions (CTE)

Supported:
- Non-recursive `WITH ...` on `SELECT`
- `WITH RECURSIVE` for hierarchical queries (tree traversal, series generation). See `design/adr/0107-recursive-cte-execution.md`.
- Multiple CTEs in declaration order (`a`, then `b` may reference `a`)
- Optional CTE output column list (`WITH cte(col1, ...) AS (...)`)

```sql
WITH recent AS (
  SELECT id, name FROM users WHERE id > 10
)
SELECT name FROM recent ORDER BY id;

WITH a AS (SELECT id FROM users), b(x) AS (SELECT id FROM a WHERE id > 1)
SELECT x FROM b ORDER BY x;

-- Recursive CTE: generate numbers 1..5
WITH RECURSIVE cnt(x) AS (
  SELECT 1
  UNION ALL
  SELECT x + 1 FROM cnt WHERE x < 5
)
SELECT x FROM cnt;

-- Recursive CTE: tree traversal
WITH RECURSIVE tree(id, name, lvl) AS (
  SELECT id, name, 0 FROM categories WHERE parent_id IS NULL
  UNION ALL
  SELECT c.id, c.name, t.lvl + 1
  FROM categories c JOIN tree t ON c.parent_id = t.id
)
SELECT * FROM tree;
```

Current limits:
- Recursive CTE iteration limit: 1000 iterations per statement; exceeding the limit returns an error

### Set Operations

Supported:
- `UNION ALL`
- `UNION`
- `INTERSECT`
- `INTERSECT ALL`
- `EXCEPT`
- `EXCEPT ALL`

`INTERSECT ALL` and `EXCEPT ALL` preserve duplicate counts using multiset
semantics.

### JOINs

```sql
-- Inner join
SELECT * FROM users JOIN orders ON users.id = orders.user_id;

-- Left join
SELECT * FROM users LEFT JOIN orders ON users.id = orders.user_id;

-- Right join (rewritten internally as LEFT JOIN with swapped operands)
SELECT * FROM orders RIGHT JOIN users ON users.id = orders.user_id;

-- Full outer join
SELECT * FROM users FULL OUTER JOIN orders ON users.id = orders.user_id;

-- Cross join (Cartesian product)
SELECT * FROM colors CROSS JOIN sizes;

-- Natural join (matches on shared column names)
SELECT * FROM employees NATURAL JOIN departments;
```

### Aggregate Functions

```sql
SELECT COUNT(*) FROM users;
SELECT COUNT(email) FROM users;  -- Count non-NULL
SELECT SUM(amount) FROM orders;
SELECT AVG(price) FROM products;
SELECT MIN(created_at), MAX(created_at) FROM users;
SELECT TOTAL(amount) FROM orders;  -- Like SUM but returns 0.0 for empty sets (never NULL)
SELECT category, SUM(amount) FROM orders GROUP BY category;
SELECT category, COUNT(*) FROM orders GROUP BY category HAVING COUNT(*) > 5;
SELECT GROUP_CONCAT(name, ', ') FROM users;  -- Concatenate with separator
SELECT STRING_AGG(name, ', ') FROM users;    -- Alias for GROUP_CONCAT
SELECT STDDEV(amount), VARIANCE(amount) FROM orders;
SELECT BOOL_AND(active), BOOL_OR(active) FROM users;
SELECT ARRAY_AGG(id ORDER BY id) FROM users;
SELECT MEDIAN(amount) FROM orders;
SELECT PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY amount) FROM orders;
SELECT PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY amount) FROM orders;

-- DISTINCT aggregates: de-duplicate values before aggregating
SELECT COUNT(DISTINCT category) FROM products;
SELECT SUM(DISTINCT amount) FROM orders;
SELECT AVG(DISTINCT score) FROM results;
SELECT ARRAY_AGG(DISTINCT category ORDER BY category) FROM products;
```

`GROUP BY` accepts column references, aliases, arbitrary expressions, and
1-based select-list ordinals. A bare integer is an ordinal reference, matching
PostgreSQL: `SELECT category, SUM(amount) FROM orders GROUP BY 1` groups by
`category`. Qualified references such as `GROUP BY p.category` resolve to the
same expression as unqualified references. An out-of-range ordinal is rejected
with `GROUP BY position N is not in select list` rather than being treated as a
constant.

`SUM` and `AVG` preserve DECIMAL/NUMERIC inputs as exact decimal values, including
DISTINCT and window forms. Results use checked intermediates and the existing
signed 64-bit coefficient/scale limits. Decimal averages calculate to the larger
input scale or six fractional digits, whichever is greater, and round ties away
from zero. Trailing zeros normalize. Explicit FLOAT64 operands
promote numeric aggregates to FLOAT64; integer AVG and TOTAL return FLOAT64.
SUM/AVG return NULL for empty or all-NULL inputs; TOTAL returns `0.0`.

### Window Functions

Supported window functions:

- `ROW_NUMBER() OVER (...)` — sequential row numbering within each partition
- `RANK() OVER (...)` — ranking with gaps for ties (e.g., 1, 1, 3)
- `DENSE_RANK() OVER (...)` — ranking without gaps (e.g., 1, 1, 2)
- `LAG(expr [, offset [, default]]) OVER (...)` — access a previous row's value
- `LEAD(expr [, offset [, default]]) OVER (...)` — access a following row's value
- `FIRST_VALUE(expr) OVER (...)` — first value in the partition
- `LAST_VALUE(expr) OVER (...)` — last value in the partition
- `NTH_VALUE(expr, n) OVER (...)` — nth value in the partition (1-based)
- `NTILE(n) OVER (...)` — distribute rows into `n` buckets
- `PERCENT_RANK() OVER (...)` — relative rank as a fraction
- `CUME_DIST() OVER (...)` — cumulative distribution

All functions support:

- `PARTITION BY` (optional) — divides rows into groups
- `ORDER BY` inside `OVER (...)` — determines row ordering within partitions;
  ranking/analytic functions require it, while aggregate windows may omit it
- `ROWS` frame clauses (`BETWEEN ... PRECEDING/FOLLOWING ...`) and `RANGE`
  frames with `CURRENT ROW` or `UNBOUNDED` bounds. `RANGE` with numeric offset
  bounds is rejected with an explicit error.

```sql
-- ROW_NUMBER: sequential numbering
SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn
FROM employees ORDER BY dept, id;

-- RANK: ties get same rank, with gaps
SELECT name, RANK() OVER (ORDER BY score DESC) AS rank
FROM scores ORDER BY score DESC;

-- DENSE_RANK: ties get same rank, no gaps
SELECT name, DENSE_RANK() OVER (ORDER BY score DESC) AS drank
FROM scores ORDER BY score DESC;

-- LAG: previous row's value (default offset = 1, default value = NULL)
SELECT name, score, LAG(score, 1, 0) OVER (ORDER BY id) AS prev_score
FROM scores ORDER BY id;

-- LEAD: next row's value
SELECT name, LEAD(score) OVER (PARTITION BY dept ORDER BY id) AS next_score
FROM scores ORDER BY dept, id;

-- FIRST_VALUE / LAST_VALUE / NTH_VALUE
SELECT name,
  FIRST_VALUE(score) OVER (PARTITION BY dept ORDER BY id) AS first,
  LAST_VALUE(score) OVER (PARTITION BY dept ORDER BY id) AS last,
  NTH_VALUE(score, 2) OVER (PARTITION BY dept ORDER BY id) AS second
FROM scores ORDER BY dept, id;
```

`EXPLAIN` renders a `Window(functions=..., estRows=..., estCost=...)` operator above
the input scan/join, listing each window expression and its partition/order
specification.

Current limits:

- Window expressions are supported only in `SELECT` projection items.
- `ORDER BY` in the outer query cannot reference window function aliases directly; use base column ordering instead.
- `ROWS BETWEEN ...` frames are supported, including running sums and rolling
  averages. `RANGE` frames without offset bounds are supported; `RANGE` frames
  with numeric offset bounds are rejected with an explicit error.
- An unsupported function in `OVER (...)` fails with
  `unsupported window function NAME in OVER (...) clause`.

### Transactions

```sql
BEGIN;             -- Deferred: acquires cross-process writer lock on first write
BEGIN IMMEDIATE;   -- Acquires cross-process writer lock immediately at BEGIN
BEGIN EXCLUSIVE;   -- Alias for BEGIN IMMEDIATE
COMMIT;
ROLLBACK;

-- Savepoints (within a transaction)
SAVEPOINT name;
RELEASE SAVEPOINT name;
ROLLBACK TO SAVEPOINT name;
```

For details, see [Transactions](transactions.md).

### Explain

```sql
EXPLAIN SELECT * FROM users WHERE id = 1;
```

Produces a text-based query execution plan. `EXPLAIN` currently supports `SELECT` queries.
It appends an `Execution: planner (...)` line noting that planning does not run the
query; use `EXPLAIN ANALYZE` to see the dispatcher path.

### Explain Analyze

```sql
EXPLAIN ANALYZE SELECT * FROM users WHERE id = 1;
```

Executes the query through the same read dispatcher as normal execution and
annotates the plan with the selected path, actual result row count, and elapsed
time:

```text
Execution Path: fast-path simple_count
Actual Rows: 1
Actual Time: 0.042 ms
```

`Execution Path` is a diagnostic implementation detail and may change between
releases; it is not a stable compatibility contract. It names the specialized
fast path that handled the statement, or `generic` variants such as
`generic (fast paths disabled)` and `generic (full-text index scan)`.
Queries that can be served from a persisted secondary-index snapshot report
`fast-path persisted_secondary_index_snapshot`; `EXPLAIN ANALYZE` itself never
forces runtime-index materialization, and a query that needs one in-memory
index builds only that index.
The parenthesized form `EXPLAIN (ANALYZE) ...` is also supported.
`EXPLAIN ANALYZE` currently supports `SELECT` queries only.

### PRAGMA Compatibility

DecentDB supports a safe SQLite-style PRAGMA subset for configuration probes,
schema discovery, application metadata, and WAL maintenance:

```sql
PRAGMA page_size;
PRAGMA cache_size;
PRAGMA integrity_check;
PRAGMA quick_check;
PRAGMA database_list;
PRAGMA foreign_keys;
PRAGMA journal_mode;
PRAGMA synchronous;
PRAGMA wal_checkpoint(TRUNCATE);
PRAGMA schema_version;
PRAGMA user_version;
PRAGMA application_id;
PRAGMA encoding;
PRAGMA busy_timeout;
PRAGMA locking_mode;
PRAGMA temp_store;
PRAGMA flush_plan_cache;
PRAGMA table_info(users);
PRAGMA table_xinfo(users);
PRAGMA table_list;
PRAGMA index_list(users);
PRAGMA index_info(users_name_idx);
PRAGMA index_xinfo(users_name_idx);
PRAGMA foreign_key_list(orders);
```

`PRAGMA wal_checkpoint(...)` flushes committed WAL frames into the database
file. It does not run DecentDB's optional payload compaction pass; use the
embedding API or CLI checkpoint command for that maintenance operation.

Assignment behavior is constrained:

- `page_size` and `cache_size` assignments are no-ops only when the assigned
  value matches the open database configuration.
- `foreign_keys = ON`, `journal_mode = WAL`, `encoding = UTF-8`,
  `locking_mode = NORMAL`, and `temp_store = DEFAULT|FILE|0|1` are accepted as
  safe compatibility no-ops.
- `synchronous = FULL|NORMAL|OFF` succeeds only when it matches the open-time
  WAL sync mode. `NORMAL` is also accepted for async-commit opens because that
  is the SQLite compatibility bucket for non-full per-commit fsync behavior. It
  is not a runtime durability downgrade.
- `user_version` and `application_id` persist signed 32-bit transactional
  application metadata.
- `busy_timeout` sets a connection-local default for queued writes.
- `flush_plan_cache` flushes the connection-local plan cache; assignment accepts
  only `PRAGMA flush_plan_cache = local`.
- PRAGMAs that would imply dirty reads, disabled constraints, alternate journal
  modes, or in-memory temp storage are rejected.

`main.` and `temp.` PRAGMA qualifiers are accepted for compatibility:

```sql
PRAGMA main.table_info(users);
PRAGMA temp.table_info(temp_users);
```

### Compatibility Catalog Views

Read-only compatibility views expose catalog metadata for schema browsers and
generic SQL tools:

- `sqlite_schema`, `sqlite_master`, `main.sqlite_schema`, `main.sqlite_master`
  with columns `type`, `name`, `tbl_name`, `rootpage`, `sql`.
- `sqlite_temp_schema`, `sqlite_temp_master`, `temp.sqlite_schema`,
  `temp.sqlite_master` with the same shape for temporary objects.
- `information_schema.schemata` with `main`, `temp`, and registered schemas.
- `information_schema.tables` with visible persistent and temporary tables and
  views.
- `information_schema.columns` with visible persistent and temporary table
  columns.

```sql
SELECT type, name, tbl_name FROM sqlite_schema ORDER BY name;
SELECT table_schema, table_name, table_type FROM information_schema.tables;
SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'users';
```

- `sys.quota` with `max_database_bytes`, `database_bytes`, `wal_bytes`,
  `used_bytes`, and `usage_percent` for the current handle.

```sql
SELECT * FROM sys.quota;
```

- `sys.vector_indexes` with `index_name`, `table_name`, `column_name`,
  `dimension`, and `metric` (`exact`) for vector payload indexes.
- `sys.staged_rewrites` with `table_name`, `column_name`, `shadow_name`,
  `last_pk`, `baseline_rows`, and `phase` for in-progress/resumable staged
  schema rewrites.

These are virtual read-only views, not mutable catalog tables.

### Table-Valued Functions

Table-valued functions appear in the `FROM` clause and return a set of rows. See `design/adr/0111-table-valued-functions.md`.

**`json_each(json)` / `jsonb_each(json)`** — iterates top-level key/value pairs
of a JSON object or array. The `jsonb_` form also accepts binary JSONB.

Returns columns: `key` (TEXT), `value` (TEXT), `type` (TEXT).

```sql
-- Iterate a JSON object
SELECT key, value, type FROM json_each('{"name":"Alice","age":30}');
-- Returns: name|Alice|string, age|30|number

-- Iterate a JSON array
SELECT key, value, type FROM json_each('[10, 20, 30]');
-- Returns: 0|10|number, 1|20|number, 2|30|number
```

**`json_tree(json)` / `jsonb_tree(json)`** — recursively walks a nested JSON
structure. The `jsonb_` form also accepts binary JSONB.

Returns columns: `key` (TEXT), `value` (TEXT), `type` (TEXT), `path` (TEXT).

```sql
SELECT key, value, type, path FROM json_tree('{"a":{"b":1},"c":[2,3]}');
```

**`generate_series(start, stop [, step])`** — returns an inclusive series in a
single `value` column.

Supported forms:

- `INT64` start/stop with optional `INT64` step. The default step is `1`.
- `TIMESTAMP` start/stop with an explicit `INTERVAL` step.
- `DATE` start/stop with an explicit whole-day `INTERVAL` step.

```sql
SELECT value FROM generate_series(1, 5);
SELECT value FROM generate_series(5, 1, -1);
SELECT value FROM generate_series(
  TIMESTAMP '2026-01-01 00:00:00',
  TIMESTAMP '2026-01-01 02:00:00',
  INTERVAL '1 hour'
);
SELECT value FROM generate_series(
  DATE '2026-01-01',
  DATE '2026-01-03',
  INTERVAL '1 day'
);
```

`generate_series` rejects zero steps and result sets larger than 1,000,000
rows. Temporal series require an explicit interval.

**SQLite-compatible PRAGMA table functions** — expose PRAGMA result shapes in
the `FROM` clause so callers can filter and join introspection results:

```sql
SELECT name FROM pragma_table_info('users') WHERE pk = 1;
SELECT * FROM pragma_table_xinfo('users');
SELECT name FROM pragma_table_list() WHERE schema = 'main';
SELECT name FROM pragma_index_list('users');
SELECT name FROM pragma_index_info('users_name_idx');
SELECT * FROM pragma_index_xinfo('users_name_idx');
SELECT * FROM pragma_foreign_key_list('orders');
SELECT * FROM pragma_database_list();
```

`main.` and `temp.` prefixes are accepted for these functions, for example
`main.pragma_table_info('users')`.

### Generated Columns

Columns defined with `GENERATED ALWAYS AS (expr)` support both storage modes:

- `STORED` computes on INSERT/UPDATE and persists the value to disk.
- `VIRTUAL` computes on read and is not persisted as a materialized value.

See `design/adr/0108-generated-columns-stored.md` for the original STORED design baseline.

Generated expressions are re-evaluated from their normalized SQL form after a
reopen, so literal types are preserved: a float literal such as `1.0` stays
`FLOAT64` and `(price_cents - 100) * 1.0 / price_cents` performs floating-point
division. Integer division keeps SQL integer semantics (`5 / 2 = 2`), and
division by zero yields `NULL`.

```sql
CREATE TABLE products (
    id INT PRIMARY KEY,
    price REAL,
    qty INT,
    total REAL GENERATED ALWAYS AS (price * qty) STORED
);

INSERT INTO products (id, price, qty) VALUES (1, 9.99, 3);
SELECT total FROM products WHERE id = 1;  -- Returns 29.97

CREATE TABLE products_virtual (
    id INT PRIMARY KEY,
    price REAL,
    qty INT,
    total REAL GENERATED ALWAYS AS (price * qty) VIRTUAL
);

INSERT INTO products_virtual (id, price, qty) VALUES (1, 9.99, 3);
SELECT total FROM products_virtual WHERE id = 1;  -- Returns 29.97
```

## Constraints

### Primary Key

```sql
CREATE TABLE users (
    id INT PRIMARY KEY,
    ...
);
```

### Foreign Key

```sql
CREATE TABLE orders (
    id INT PRIMARY KEY,
    user_id INT REFERENCES users(id) ON DELETE CASCADE,
    ...
);
```

Notes:
- Supported `ON DELETE` actions: `NO ACTION`/`RESTRICT`, `CASCADE`, `SET NULL`.
- Supported `ON UPDATE` actions: `NO ACTION`/`RESTRICT`, `CASCADE`, `SET NULL`.
- `ON DELETE SET NULL` and `ON UPDATE SET NULL` require the child FK column to be nullable.

### Unique

```sql
CREATE TABLE users (
    id INT PRIMARY KEY,
    email TEXT UNIQUE,
    ...
);
```

### NOT NULL

```sql
CREATE TABLE users (
    id INT PRIMARY KEY,
    name TEXT NOT NULL,
    ...
);
```

### CHECK

```sql
CREATE TABLE products (
    id INT PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL CHECK (price > 0),
    CHECK (name IS NULL OR LENGTH(name) > 0)
);
```

CHECK constraints are evaluated on INSERT and UPDATE (including `ON CONFLICT DO UPDATE`). A CHECK expression that evaluates to `TRUE` or `NULL` passes; only `FALSE` is a violation.

### DEFAULT

```sql
CREATE TABLE users (
    id INT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT DEFAULT 'active',
    ref UUID DEFAULT GEN_RANDOM_UUID()
);
```

DEFAULT values are used when a column is omitted from an INSERT statement.

## Parameters

Use positional parameters with `$1`, `$2`, etc.:

```sql
SELECT * FROM users WHERE id = $1 AND name = $2;
```

CLI usage:
```bash
decentdb exec --db=my.ddb --sql="SELECT * FROM users WHERE id = \$1" --params=int:42
```

## Unsupported Features

Not currently supported:
- Stored procedures
- Distributed transactions

See the changelog and release notes for current limitations and follow-up work.
