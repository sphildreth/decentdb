//! Fast path parser for a narrow literal `INSERT ... ON CONFLICT` shape.
//!
//! The general `pg_query` parser costs tens of microseconds per statement.
//! Applications (and benchmarks) often issue the same simple upsert shape with
//! inline literals:
//!
//! ```sql
//! INSERT INTO genres (id, name) VALUES (1, 'Action')
//! ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name
//! ```
//!
//! This module recognizes that grammar and produces the same AST the general
//! parser would, letting callers skip the general parser entirely. Anything
//! outside the deliberately tiny grammar returns `None` so the caller falls
//! back without changing behavior.

use super::ast::{
    Assignment, ConflictAction, ConflictTarget, Expr, InsertSource, InsertStatement, Statement,
};
use super::simple_select::Cursor;

pub(crate) fn parse_simple_upsert_sql(sql: &str) -> Option<Statement> {
    if !sql.is_ascii() || !contains_ascii_case_insensitive(sql.as_bytes(), b"conflict") {
        return None;
    }

    let mut cursor = Cursor::new(sql);
    if !cursor.consume_keyword("insert") {
        return None;
    }
    if !cursor.consume_keyword("into") {
        return None;
    }
    let table_name = cursor.identifier()?;

    cursor.skip_whitespace();
    if !cursor.consume_char('(') {
        return None;
    }
    let mut columns = Vec::new();
    loop {
        columns.push(cursor.identifier()?);
        cursor.skip_whitespace();
        if cursor.consume_char(',') {
            continue;
        }
        if cursor.consume_char(')') {
            break;
        }
        return None;
    }

    if !cursor.consume_keyword("values") {
        return None;
    }
    let mut rows = Vec::new();
    loop {
        cursor.skip_whitespace();
        if !cursor.consume_char('(') {
            return None;
        }
        let mut values = Vec::new();
        loop {
            values.push(Expr::Literal(cursor.literal()?));
            cursor.skip_whitespace();
            if cursor.consume_char(',') {
                continue;
            }
            if cursor.consume_char(')') {
                break;
            }
            return None;
        }
        rows.push(values);
        cursor.skip_whitespace();
        if cursor.consume_char(',') {
            continue;
        }
        break;
    }

    if !cursor.consume_keyword("on") {
        return None;
    }
    if !cursor.consume_keyword("conflict") {
        return None;
    }
    cursor.skip_whitespace();
    let target = if cursor.consume_char('(') {
        let mut target_columns = Vec::new();
        loop {
            target_columns.push(cursor.identifier()?);
            cursor.skip_whitespace();
            if cursor.consume_char(',') {
                continue;
            }
            if cursor.consume_char(')') {
                break;
            }
            return None;
        }
        ConflictTarget::Columns(target_columns)
    } else {
        ConflictTarget::Any
    };

    if !cursor.consume_keyword("do") {
        return None;
    }
    let on_conflict = if cursor.consume_keyword("nothing") {
        if !cursor.is_at_end() {
            return None;
        }
        ConflictAction::DoNothing { target }
    } else if cursor.consume_keyword("update") {
        if !cursor.consume_keyword("set") {
            return None;
        }
        let mut assignments = Vec::new();
        loop {
            let column_name = cursor.identifier()?;
            cursor.skip_whitespace();
            if !cursor.consume_char('=') {
                return None;
            }
            if !cursor.consume_keyword("excluded") {
                return None;
            }
            cursor.skip_whitespace();
            if !cursor.consume_char('.') {
                return None;
            }
            let source_column = cursor.identifier()?;
            assignments.push(Assignment {
                column_name,
                expr: Expr::Column {
                    table: Some("excluded".to_string()),
                    column: source_column,
                },
            });
            cursor.skip_whitespace();
            if cursor.consume_char(',') {
                continue;
            }
            break;
        }
        if !cursor.is_at_end() {
            return None;
        }
        ConflictAction::DoUpdate {
            target,
            assignments,
            filter: None,
        }
    } else {
        return None;
    };

    Some(Statement::Insert(InsertStatement {
        table_name,
        columns,
        source: InsertSource::Values(rows),
        on_conflict: Some(on_conflict),
        returning: Vec::new(),
    }))
}

fn contains_ascii_case_insensitive(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || needle.len() > haystack.len() {
        return needle.is_empty();
    }
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::parse_sql_statement;

    fn assert_matches_general_parser(sql: &str) {
        let fast =
            parse_simple_upsert_sql(sql).unwrap_or_else(|| panic!("fast parser declined: {sql}"));
        let general = parse_sql_statement(sql).expect("general parser");
        assert_eq!(fast, general, "AST mismatch for {sql}");
    }

    #[test]
    fn matches_general_parser_for_supported_shapes() {
        for sql in [
            "INSERT INTO genres (id, name) VALUES (1, 'Action') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
            "INSERT INTO genres (id, name) VALUES (1, 'Action')\nON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
            "  insert into T (ID, NAME) values (1, 'O''Brien') on conflict (ID) do update set NAME = excluded.NAME;  ",
            "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            "INSERT INTO t (a, b, c) VALUES (1, NULL, TRUE) ON CONFLICT (a, b) DO UPDATE SET b = excluded.b, c = excluded.c",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO NOTHING",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING",
            "INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT DO UPDATE SET b = excluded.b",
            "INSERT INTO t ( a , b ) VALUES ( 1 , 'x' ) ON CONFLICT ( a ) DO UPDATE SET b=EXCLUDED.b",
        ] {
            assert_matches_general_parser(sql);
        }
    }

    #[test]
    fn declines_shapes_outside_the_fast_path() {
        for sql in [
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO t (a) VALUES (1) RETURNING a",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = a + 1",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 1",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a WHERE a > 0",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT ON CONSTRAINT c DO NOTHING",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a,",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE",
            "INSERT INTO t (a) VALUES ($1) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO t (a) VALUES (1.5) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO t (a) VALUES (-1) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO \"t\" (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO main.t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO t (a) SELECT 1 ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = \"excluded\".a",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO NOTHING RETURNING a",
            "INSERT INTO t (a) VALUES (1) /* comment */ ON CONFLICT (a) DO NOTHING",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a; extra",
            "INSERT INTO t (a) VALUES ('é') ON CONFLICT (a) DO NOTHING",
        ] {
            assert!(
                parse_simple_upsert_sql(sql).is_none(),
                "fast parser should decline: {sql}"
            );
        }
    }
}
