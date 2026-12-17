//! Fast path parser for the simplest point-lookup `SELECT` shape.
//!
//! Application workloads (and ORMs that inline literals) issue large numbers of
//! structurally identical, single-table equality lookups:
//!
//! ```sql
//! SELECT cover_art_presence FROM release_meta WHERE id = 1146044
//! SELECT id, gid FROM artist WHERE gid = 'a74b1b7f-...'
//! SELECT release FROM caa_release_group_cover_art WHERE release_group = 12
//! ```
//!
//! Parsing these through the general `pg_query` parser costs tens of
//! microseconds per statement, which dominates warm multi-hop workflows where
//! every hop inlines a fresh literal (DDB-112). This module recognizes exactly
//! that grammar and produces the same AST the general parser would, letting
//! callers skip the general parser entirely.
//!
//! The grammar is deliberately tiny. Anything that is not unambiguously handled
//! here — aliases, qualified names, quoted identifiers, expressions in the
//! projection, non-equality predicates, `ORDER BY`/`GROUP BY`, functions,
//! comments, or non-literal right-hand sides — returns `None` so the caller
//! falls back to the general parser.

use super::ast::{BinaryOp, Expr, FromItem, Query, QueryBody, Select, SelectItem, Statement};
use crate::record::value::Value;

/// Recognizes a single-table equality `SELECT` whose predicates compare plain
/// columns against literals.
///
/// Returns `None` for anything outside the supported shape so callers can fall
/// back to the general parser without changing behavior.
pub(crate) fn parse_simple_select_sql(sql: &str) -> Option<Statement> {
    if !sql.is_ascii() {
        return None;
    }
    let mut cursor = Cursor::new(sql);
    cursor.skip_whitespace();
    if !cursor.consume_keyword("select") {
        return None;
    }

    let mut projection = Vec::new();
    loop {
        cursor.skip_whitespace();
        if cursor.consume_char('*') {
            projection.push(SelectItem::Wildcard);
        } else {
            let column = cursor.identifier()?;
            projection.push(SelectItem::Expr {
                expr: Expr::Column {
                    table: None,
                    column,
                },
                alias: None,
            });
        }
        cursor.skip_whitespace();
        if cursor.consume_char(',') {
            continue;
        }
        break;
    }

    if !cursor.consume_keyword("from") {
        return None;
    }
    let table_name = cursor.identifier()?;

    let mut filter: Option<Expr> = None;
    if cursor.consume_keyword("where") {
        loop {
            let column = cursor.identifier()?;
            cursor.skip_whitespace();
            // Only equality is handled. `=` is the operator apps use for
            // primary-key and foreign-key point lookups.
            if !cursor.consume_char('=') {
                return None;
            }
            let value = cursor.literal()?;
            let term = Expr::Binary {
                left: Box::new(Expr::Column {
                    table: None,
                    column,
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expr::Literal(value)),
            };
            filter = Some(match filter {
                None => term,
                Some(previous) => Expr::Binary {
                    left: Box::new(previous),
                    op: BinaryOp::And,
                    right: Box::new(term),
                },
            });
            if !cursor.consume_keyword("and") {
                break;
            }
        }
    }

    let limit = if cursor.consume_keyword("limit") {
        Some(Expr::Literal(Value::Int64(cursor.non_negative_integer()?)))
    } else {
        None
    };
    let offset = if cursor.consume_keyword("offset") {
        Some(Expr::Literal(Value::Int64(cursor.non_negative_integer()?)))
    } else {
        None
    };
    if !cursor.is_at_end() {
        return None;
    }

    Some(Statement::Query(Query {
        recursive: false,
        ctes: Vec::new(),
        body: QueryBody::Select(Select {
            projection,
            from: vec![FromItem::Table {
                name: table_name,
                alias: None,
            }],
            filter,
            group_by: Vec::new(),
            having: None,
            distinct: false,
            distinct_on: Vec::new(),
        }),
        order_by: Vec::new(),
        limit,
        offset,
    }))
}

pub(super) struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        Self {
            bytes: text.as_bytes(),
            offset: 0,
        }
    }

    pub(super) fn skip_whitespace(&mut self) {
        while let Some(byte) = self.bytes.get(self.offset) {
            if byte.is_ascii_whitespace() {
                self.offset += 1;
            } else {
                break;
            }
        }
    }

    pub(super) fn consume_char(&mut self, expected: char) -> bool {
        debug_assert!(expected.is_ascii());
        match self.bytes.get(self.offset) {
            Some(byte) if *byte == expected as u8 => {
                self.offset += 1;
                true
            }
            _ => false,
        }
    }

    /// Consumes `keyword` when it appears as a whole word, regardless of case.
    /// Leading whitespace is skipped on a successful match only.
    pub(super) fn consume_keyword(&mut self, keyword: &str) -> bool {
        let start = self.offset;
        self.skip_whitespace();
        let keyword_bytes = keyword.as_bytes();
        let end = self.offset.saturating_add(keyword_bytes.len());
        let Some(candidate) = self.bytes.get(self.offset..end) else {
            self.offset = start;
            return false;
        };
        if !candidate.eq_ignore_ascii_case(keyword_bytes) {
            self.offset = start;
            return false;
        }
        if self
            .bytes
            .get(end)
            .is_some_and(|byte| is_identifier_continue(*byte))
        {
            self.offset = start;
            return false;
        }
        self.offset = end;
        true
    }

    /// Parses an unquoted SQL identifier and folds it to lowercase, matching
    /// PostgreSQL's handling of unquoted identifiers.
    pub(super) fn identifier(&mut self) -> Option<String> {
        self.skip_whitespace();
        let start = self.offset;
        let first = *self.bytes.get(self.offset)?;
        if !first.is_ascii_alphabetic() && first != b'_' {
            return None;
        }
        self.offset += 1;
        while let Some(byte) = self.bytes.get(self.offset) {
            if is_identifier_continue(*byte) {
                self.offset += 1;
            } else {
                break;
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.offset]).ok()?;
        Some(text.to_ascii_lowercase())
    }

    pub(super) fn literal(&mut self) -> Option<Value> {
        self.skip_whitespace();
        let start = self.offset;
        if self.consume_keyword("null") {
            return Some(Value::Null);
        }
        self.offset = start;
        if self.consume_keyword("true") {
            return Some(Value::Bool(true));
        }
        self.offset = start;
        if self.consume_keyword("false") {
            return Some(Value::Bool(false));
        }
        self.offset = start;
        match self.bytes.get(self.offset) {
            Some(b'\'') => self.string_literal(),
            Some(byte) if byte.is_ascii_digit() => self.integer_literal(),
            _ => None,
        }
    }

    /// Parses a standard SQL string literal. Doubled quotes escape a quote; any
    /// other escape form (backslash, `E'...'`, dollar quoting) is declined so
    /// the general parser keeps responsibility for it.
    fn string_literal(&mut self) -> Option<Value> {
        if !self.consume_char('\'') {
            return None;
        }
        let mut text = String::new();
        loop {
            let byte = *self.bytes.get(self.offset)?;
            self.offset += 1;
            match byte {
                b'\'' => {
                    if self.bytes.get(self.offset) == Some(&b'\'') {
                        self.offset += 1;
                        text.push('\'');
                    } else {
                        return Some(Value::Text(text));
                    }
                }
                b'\\' => return None,
                byte if byte.is_ascii() => text.push(char::from(byte)),
                _ => return None,
            }
        }
    }

    fn integer_literal(&mut self) -> Option<Value> {
        let text = self.digit_run()?;
        // A trailing decimal point, exponent, or fractional part makes this a
        // numeric literal that the general parser must classify.
        if self
            .bytes
            .get(self.offset)
            .is_some_and(|byte| matches!(byte, b'.' | b'e' | b'E'))
        {
            return None;
        }
        text.parse::<i64>().ok().map(Value::Int64)
    }

    fn non_negative_integer(&mut self) -> Option<i64> {
        self.skip_whitespace();
        let value = self.integer_literal()?;
        match value {
            Value::Int64(value) if value >= 0 => Some(value),
            _ => None,
        }
    }

    fn digit_run(&mut self) -> Option<&'a str> {
        let start = self.offset;
        while self
            .bytes
            .get(self.offset)
            .is_some_and(|byte| byte.is_ascii_digit())
        {
            self.offset += 1;
        }
        if self.offset == start {
            return None;
        }
        if self
            .bytes
            .get(self.offset)
            .is_some_and(|byte| is_identifier_continue(*byte))
        {
            return None;
        }
        std::str::from_utf8(&self.bytes[start..self.offset]).ok()
    }

    /// True when only whitespace and at most one trailing semicolon remain.
    pub(super) fn is_at_end(&mut self) -> bool {
        self.skip_whitespace();
        if self.bytes.get(self.offset) == Some(&b';') {
            self.offset += 1;
            self.skip_whitespace();
        }
        self.offset == self.bytes.len()
    }
}

fn is_identifier_continue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::parse_sql_statement;

    fn assert_matches_general_parser(sql: &str) {
        let fast =
            parse_simple_select_sql(sql).unwrap_or_else(|| panic!("fast parser declined: {sql}"));
        let general = parse_sql_statement(sql).expect("general parser");
        assert_eq!(fast, general, "AST mismatch for {sql}");
    }

    #[test]
    fn matches_general_parser_for_supported_shapes() {
        for sql in [
            "SELECT id FROM artist WHERE id = 66",
            "SELECT id, gid, name FROM artist WHERE gid = 'a74b1b7f-71a5-4011-9441-d0b5e4122711'",
            "select ID from ARTIST where ID = 66",
            "SELECT * FROM artist WHERE id = 66",
            "SELECT cover_art_presence FROM release_meta WHERE id = 1146044",
            "SELECT id FROM t WHERE a = 1 AND b = 'x' AND c = NULL",
            "SELECT id FROM t WHERE a = 1 LIMIT 5",
            "SELECT id FROM t WHERE a = 1 LIMIT 5 OFFSET 2",
            "SELECT id FROM t",
            "SELECT id FROM t WHERE a = TRUE AND b = false",
            "SELECT id FROM t WHERE name = 'O''Brien'",
            "SELECT id FROM t WHERE id=42",
            "select*from t where a=1",
            "  SELECT id FROM t WHERE a = 1  ;  ",
        ] {
            assert_matches_general_parser(sql);
        }
    }

    #[test]
    fn declines_shapes_outside_the_fast_path() {
        for sql in [
            "SELECT upper(name) FROM artist WHERE id = 66",
            "SELECT id AS x FROM artist WHERE id = 66",
            "SELECT t.id FROM artist t WHERE id = 66",
            "SELECT id FROM artist WHERE id > 66",
            "SELECT id FROM artist WHERE id = 66 ORDER BY id",
            "SELECT id FROM artist WHERE id = 66 GROUP BY id",
            "SELECT id FROM artist WHERE id = 66 AND",
            "SELECT id FROM artist WHERE name LIKE 'a%'",
            "SELECT id FROM artist WHERE name = E'a\\n'",
            "SELECT id FROM artist WHERE id = 1.5",
            "SELECT id FROM artist WHERE id = -1",
            "SELECT id FROM artist WHERE a=1AND b=2",
            "SELECT id FROM artist WHERE id = $1",
            "SELECT id FROM \"Artist\" WHERE id = 66",
            "SELECT id FROM main.artist WHERE id = 66",
            "INSERT INTO t VALUES (1)",
            "-- comment\nSELECT id FROM t",
        ] {
            assert!(
                parse_simple_select_sql(sql).is_none(),
                "fast parser should decline: {sql}"
            );
        }
    }
}
