//! Pinned PostgreSQL-compatible parser support.
//!
//! The engine depends on `pg_query` directly so the published crate graph does
//! not include an unpublished path-only wrapper. This module keeps the small
//! amount of DecentDB-specific parser error and helper logic local.

pub use pg_query::protobuf;
pub use pg_query::protobuf::node::Node as NodeEnum;

/// Result alias for parser operations.
pub type Result<T> = std::result::Result<T, ParserError>;

/// Deterministic parser error used by the engine wrapper.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParserError {
    message: String,
}

impl ParserError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for ParserError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ParserError {}

/// Parses a single SQL statement into the libpg_query protobuf tree.
pub fn parse_statement(sql: &str) -> Result<protobuf::ParseResult> {
    let parsed = parse_statements(sql)?;
    if parsed.stmts.len() != 1 {
        return Err(ParserError::new(
            "expected exactly one SQL statement after parser split",
        ));
    }
    Ok(parsed)
}

/// Parses one or more SQL statements into the libpg_query protobuf tree.
pub fn parse_statements(sql: &str) -> Result<protobuf::ParseResult> {
    pg_query::parse(sql, 0)
        .map(|parsed| parsed.protobuf)
        .map_err(|error| ParserError::new(error.to_string()))
}

/// Splits a SQL batch into individual statements using the parser.
pub fn split_statements(sql: &str) -> Result<Vec<String>> {
    pg_query::split_with_parser(sql)
        .map(|parts| parts.into_iter().map(ToOwned::to_owned).collect())
        .map_err(|error| ParserError::new(error.to_string()))
}
