#include "decentdb.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void check(ddb_status_t status, const char *context) {
  if (status != DDB_OK) {
    const char *error = ddb_last_error_message();
    fprintf(stderr, "%s failed with status %u: %s\n", context, status,
            error == NULL ? "<null>" : error);
    exit(1);
  }
}

static void expect_int64(const ddb_value_view_t *value, int64_t expected,
                         const char *context) {
  if (value->tag != DDB_VALUE_INT64 || value->int64_value != expected) {
    fprintf(stderr, "%s expected INT64 %lld, got tag %u value %lld\n", context,
            (long long)expected, value->tag, (long long)value->int64_value);
    exit(1);
  }
}

static void expect_text(const ddb_value_view_t *value, const char *expected,
                        const char *context) {
  size_t expected_len = strlen(expected);
  if (value->tag != DDB_VALUE_TEXT || value->len != expected_len ||
      memcmp(value->data, expected, expected_len) != 0) {
    fprintf(stderr, "%s expected TEXT %s, got tag %u len %zu\n", context,
            expected, value->tag, value->len);
    exit(1);
  }
}

int main(void) {
  ddb_db_t *db = NULL;
  ddb_stmt_t *stmt = NULL;
  ddb_result_t *result = NULL;
  const ddb_value_view_t *values = NULL;
  size_t columns = 0;
  uint8_t has_row = 0;

  check(ddb_db_open_or_create(":memory:", &db), "open");
  check(ddb_db_execute(db, "CREATE TABLE t(id INT64 PRIMARY KEY, name TEXT)",
                       NULL, 0, &result),
        "create");
  check(ddb_result_free(&result), "free create result");
  check(ddb_db_execute(db,
                       "INSERT INTO t VALUES (1,'Ada'),(2,'Grace'),(3,'Linus')",
                       NULL, 0, &result),
        "seed");
  check(ddb_result_free(&result), "free seed result");

  check(ddb_db_prepare(db, "SELECT id, name FROM t ORDER BY id", &stmt),
        "prepare");
  check(ddb_stmt_step_row_view(stmt, &values, &columns, &has_row),
        "step_row_view");
  if (!has_row || columns != 2) {
    fprintf(stderr, "expected first row with 2 columns, got has_row=%u columns=%zu\n",
            has_row, columns);
    exit(1);
  }
  expect_int64(&values[0], 1, "first id");
  expect_text(&values[1], "Ada", "first name");

  /* Early close after one row: no requirement to drain the statement. */
  check(ddb_stmt_free(&stmt), "early close");

  /* Fresh statement exercises batch row views across two rows. */
  check(ddb_db_prepare(db, "SELECT id, name FROM t ORDER BY id", &stmt),
        "prepare batch");
  size_t got_rows = 0;
  check(ddb_stmt_fetch_row_views(stmt, 0, 2, &values, &got_rows, &columns),
        "fetch_row_views");
  if (got_rows != 2 || columns != 2) {
    fprintf(stderr, "expected 2 rows x 2 columns, got %zu rows %zu columns\n",
            got_rows, columns);
    exit(1);
  }
  expect_int64(&values[0], 1, "batch first id");
  expect_text(&values[1], "Ada", "batch first name");
  expect_int64(&values[2], 2, "batch second id");
  expect_text(&values[3], "Grace", "batch second name");

  check(ddb_stmt_free(&stmt), "free batch");
  check(ddb_db_free(&db), "close");
  puts("c row-view smoke ok");
  return 0;
}
