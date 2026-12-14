//! Static-ish SQLite compatibility assessment for adoption planning.
//!
//! Statements are classified, checked against the documented PRAGMA/collation
//! surface, and trial-executed against a throwaway in-memory database. The
//! report is deterministic and machine-readable; it never executes against the
//! user's database.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use decentdb::{Db, DbConfig};
use serde::Serialize;

const DOCS_BASE: &str = "https://decentdb.org";

const SUPPORTED_PRAGMAS: &[&str] = &[
    "page_size",
    "cache_size",
    "integrity_check",
    "quick_check",
    "database_list",
    "foreign_keys",
    "journal_mode",
    "synchronous",
    "wal_checkpoint",
    "schema_version",
    "user_version",
    "application_id",
    "encoding",
    "busy_timeout",
    "locking_mode",
    "temp_store",
    "flush_plan_cache",
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
];

const SQLITE_ONLY_PRAGMAS: &[&str] = &[
    "auto_vacuum",
    "automatic_index",
    "cache_spill",
    "cell_size_check",
    "checkpoint_fullfsync",
    "defer_foreign_keys",
    "fullfsync",
    "ignore_check_constraints",
    "journal_size_limit",
    "legacy_alter_table",
    "mmap_size",
    "query_only",
    "read_uncommitted",
    "recursive_triggers",
    "reverse_unordered_selects",
    "secure_delete",
    "trusted_schema",
    "writable_schema",
];

const SQLITE_ONLY_FUNCTIONS: &[&str] = &[
    "changes",
    "char",
    "date",
    "datetime",
    "format",
    "glob",
    "hex",
    "iif",
    "instr",
    "julianday",
    "last_insert_rowid",
    "likelihood",
    "likely",
    "load_extension",
    "printf",
    "quote",
    "randomblob",
    "sqlite_compileoption_get",
    "sqlite_compileoption_used",
    "sqlite_offset",
    "sqlite_source_id",
    "sqlite_version",
    "strftime",
    "time",
    "total_changes",
    "typeof",
    "unhex",
    "unicode",
    "unlikely",
    "zeroblob",
];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Info,
    Warning,
    Error,
}

impl Severity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Finding {
    pub file: String,
    pub statement: usize,
    pub kind: String,
    pub severity: Severity,
    pub message: String,
    pub hint: String,
    pub docs: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Summary {
    pub statements: usize,
    pub info: usize,
    pub warnings: usize,
    pub errors: usize,
    pub accepted: usize,
    pub unsupported: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct Report {
    pub schema_version: u32,
    pub files: Vec<String>,
    pub summary: Summary,
    pub findings: Vec<Finding>,
}

impl Report {
    pub fn exit_code(&self, fail_on: Severity, max_errors: usize) -> i32 {
        let failed = match fail_on {
            Severity::Info => self.summary.info + self.summary.warnings + self.summary.errors > 0,
            Severity::Warning => self.summary.warnings + self.summary.errors > 0,
            Severity::Error => self.summary.errors > max_errors,
        };
        i32::from(failed)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Ddl,
    Query,
    Pragma,
    Index,
    Function,
    Collation,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ddl => "ddl",
            Self::Query => "query",
            Self::Pragma => "pragma",
            Self::Index => "index",
            Self::Function => "function",
            Self::Collation => "collation",
        }
    }
}

pub fn assess(schema: &Path, sql_files: &[PathBuf]) -> Result<Report> {
    let mut files = vec![schema.to_path_buf()];
    files.extend(sql_files.iter().cloned());
    let mut report = Report {
        schema_version: 1,
        files: files
            .iter()
            .map(|path| path.display().to_string())
            .collect(),
        summary: Summary::default(),
        findings: Vec::new(),
    };
    let db = Db::open_or_create(":memory:", DbConfig::default())
        .context("open compatibility assessment database")?;
    for path in files {
        let text = fs::read_to_string(&path)
            .with_context(|| format!("read compatibility input {}", path.display()))?;
        let file = path.display().to_string();
        for (index, statement) in split_statements(&text).into_iter().enumerate() {
            let statement_number = index + 1;
            let trimmed = statement.trim();
            if trimmed.is_empty() {
                continue;
            }
            report.summary.statements += 1;
            assess_statement(&db, &file, statement_number, trimmed, &mut report)?;
        }
    }
    report.rfindings_sort();
    Ok(report)
}

impl Report {
    fn rfindings_sort(&mut self) {
        self.findings.sort_by(|left, right| {
            left.file
                .cmp(&right.file)
                .then(left.statement.cmp(&right.statement))
                .then(left.kind.cmp(&right.kind))
                .then(left.severity.cmp(&right.severity))
                .then(left.message.cmp(&right.message))
        });
    }

    fn push(&mut self, finding: Finding) {
        match finding.severity {
            Severity::Info => self.summary.info += 1,
            Severity::Warning => self.summary.warnings += 1,
            Severity::Error => self.summary.errors += 1,
        }
        if finding.severity == Severity::Error {
            self.summary.unsupported += 1;
        } else {
            self.summary.accepted += 1;
        }
        self.findings.push(finding);
    }
}

fn assess_statement(
    db: &Db,
    file: &str,
    statement: usize,
    sql: &str,
    report: &mut Report,
) -> Result<()> {
    let kind = classify(sql);
    let display = sql
        .split_whitespace()
        .take(12)
        .collect::<Vec<_>>()
        .join(" ");
    if kind == Kind::Pragma {
        assess_pragma(db, file, statement, sql, &display, report);
        return Ok(());
    }

    for function in sqlite_only_functions(sql) {
        report.push(Finding {
            file: file.to_string(),
            statement,
            kind: Kind::Function.as_str().to_string(),
            severity: Severity::Warning,
            message: format!("SQLite-specific function `{function}()` was found in this statement"),
            hint: format!(
                "Replace `{function}()` with a supported DecentDB function, a JSON/extension equivalent, or precompute the value in the application."
            ),
            docs: format!("{DOCS_BASE}/user-guide/sql-reference/"),
        });
    }
    for collation in unsupported_collations(sql) {
        report.push(Finding {
            file: file.to_string(),
            statement,
            kind: Kind::Collation.as_str().to_string(),
            severity: Severity::Warning,
            message: format!("Collation `{collation}` is not one of BINARY, NOCASE, or RTRIM"),
            hint: "Use a supported built-in collation or normalize the values in application code."
                .to_string(),
            docs: format!("{DOCS_BASE}/user-guide/sql-reference/#collations"),
        });
    }

    let kind_name = if kind == Kind::Index {
        Kind::Index
    } else {
        kind
    };
    match db.execute(sql) {
        Ok(_) => {
            report.push(Finding {
                file: file.to_string(),
                statement,
                kind: kind_name.as_str().to_string(),
                severity: Severity::Info,
                message: "accepted by the DecentDB parser and executor".to_string(),
                hint: String::new(),
                docs: String::new(),
            });
        }
        Err(error) => {
            let message = format!("{error}");
            let hint = rewrite_hint(&message);
            report.push(Finding {
                file: file.to_string(),
                statement,
                kind: kind_name.as_str().to_string(),
                severity: Severity::Error,
                message,
                hint,
                docs: format!("{DOCS_BASE}/user-guide/sql-feature-matrix/"),
            });
        }
    }
    Ok(())
}

fn assess_pragma(
    db: &Db,
    file: &str,
    statement: usize,
    sql: &str,
    display: &str,
    report: &mut Report,
) {
    let Some(name) = pragma_name(sql) else {
        report.push(Finding {
            file: file.to_string(),
            statement,
            kind: Kind::Pragma.as_str().to_string(),
            severity: Severity::Error,
            message: format!("malformed PRAGMA: {display}"),
            hint: "Use `PRAGMA name` or `PRAGMA name(value)`.".to_string(),
            docs: format!("{DOCS_BASE}/user-guide/sql-reference/#pragma-compatibility"),
        });
        return;
    };
    let lower = name.to_ascii_lowercase();
    if SQLITE_ONLY_PRAGMAS.contains(&lower.as_str()) {
        report.push(Finding {
            file: file.to_string(),
            statement,
            kind: Kind::Pragma.as_str().to_string(),
            severity: Severity::Error,
            message: format!(
                "PRAGMA `{name}` is SQLite-specific and is not part of the supported subset"
            ),
            hint: "Remove the PRAGMA or move the behavior to DecentDB configuration/CLI options."
                .to_string(),
            docs: format!("{DOCS_BASE}/user-guide/sql-reference/#pragma-compatibility"),
        });
        return;
    }
    let supported = SUPPORTED_PRAGMAS.contains(&lower.as_str());
    match db.execute(sql) {
        Ok(_) => {
            report.push(Finding {
                file: file.to_string(),
                statement,
                kind: Kind::Pragma.as_str().to_string(),
                severity: if supported {
                    Severity::Info
                } else {
                    Severity::Warning
                },
                message: if supported {
                    format!("PRAGMA `{name}` is in the documented compatibility subset")
                } else {
                    format!("PRAGMA `{name}` was accepted but is not in the documented subset")
                },
                hint: if supported {
                    String::new()
                } else {
                    "Verify the behavior on your DecentDB version; undocumented PRAGMAs are not a stability contract.".to_string()
                },
                docs: format!("{DOCS_BASE}/user-guide/sql-reference/#pragma-compatibility"),
            });
        }
        Err(error) => {
            report.push(Finding {
                file: file.to_string(),
                statement,
                kind: Kind::Pragma.as_str().to_string(),
                severity: Severity::Error,
                message: format!("PRAGMA `{name}` failed: {error}"),
                hint:
                    "Remove the PRAGMA or use the documented equivalent configuration/CLI option."
                        .to_string(),
                docs: format!("{DOCS_BASE}/user-guide/sql-reference/#pragma-compatibility"),
            });
        }
    }
}

fn classify(sql: &str) -> Kind {
    let lower = sql.trim_start().to_ascii_lowercase();
    let first = lower.split_whitespace().next().unwrap_or_default();
    if first == "pragma" {
        return Kind::Pragma;
    }
    if lower.starts_with("create index")
        || lower.starts_with("create unique index")
        || lower.starts_with("drop index")
        || lower.starts_with("reindex")
    {
        return Kind::Index;
    }
    if first == "select"
        || first == "with"
        || first == "insert"
        || first == "update"
        || first == "delete"
        || first == "replace"
        || first == "values"
    {
        return Kind::Query;
    }
    Kind::Ddl
}

fn pragma_name(sql: &str) -> Option<String> {
    let trimmed = sql.trim();
    if !trimmed
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("pragma"))
    {
        return None;
    }
    let rest = trimmed.get(6..)?.trim();
    let (name, _) = rest.split_once(['(', '=', ';']).unwrap_or((rest, ""));
    let name = name.trim().trim_matches('"').trim_matches('`');
    (!name.is_empty()).then(|| name.to_string())
}

fn sqlite_only_functions(sql: &str) -> Vec<String> {
    let mut found = BTreeSet::new();
    let bytes = sql.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\'' || bytes[index] == b'"' {
            let quote = bytes[index];
            index += 1;
            while index < bytes.len() {
                if bytes[index] == quote {
                    if quote == b'\'' && index + 1 < bytes.len() && bytes[index + 1] == b'\'' {
                        index += 2;
                        continue;
                    }
                    break;
                }
                index += 1;
            }
        } else if bytes[index].is_ascii_alphabetic() || bytes[index] == b'_' {
            let start = index;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
            {
                index += 1;
            }
            let word = &sql[start..index];
            let mut lookahead = index;
            while lookahead < bytes.len() && bytes[lookahead].is_ascii_whitespace() {
                lookahead += 1;
            }
            if lookahead < bytes.len() && bytes[lookahead] == b'(' {
                let lower = word.to_ascii_lowercase();
                if SQLITE_ONLY_FUNCTIONS.contains(&lower.as_str()) {
                    found.insert(lower);
                }
            }
            continue;
        }
        index += 1;
    }
    found.into_iter().collect()
}

fn unsupported_collations(sql: &str) -> Vec<String> {
    let mut found = BTreeSet::new();
    let lower = sql.to_ascii_lowercase();
    for (match_index, _) in lower.match_indices("collate") {
        let before_ok =
            match_index == 0 || !lower.as_bytes()[match_index - 1].is_ascii_alphanumeric();
        let after = &sql[match_index + "collate".len()..];
        let after_ok = after
            .as_bytes()
            .first()
            .is_none_or(|byte| !byte.is_ascii_alphanumeric());
        if !before_ok || !after_ok {
            continue;
        }
        let name = after
            .trim_start()
            .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if !name.is_empty() && !matches!(name.as_str(), "binary" | "nocase" | "rtrim") {
            found.insert(name);
        }
    }
    found.into_iter().collect()
}

fn rewrite_hint(message: &str) -> String {
    let lower = message.to_ascii_lowercase();
    if lower.contains("unknown function") {
        return "Replace the SQLite-specific function with a supported scalar function or Lua extension."
            .to_string();
    }
    if lower.contains("unknown table") || lower.contains("relation") {
        return "Create referenced tables before dependent statements, or rewrite the schema in dependency order."
            .to_string();
    }
    if lower.contains("syntax error") {
        return "Rewrite the SQLite syntax using the DecentDB SQL reference; see the SQL capability matrix for supported constructs."
            .to_string();
    }
    if lower.contains("constraint") {
        return "SQLite and DecentDB enforce constraints differently; review the constraint definition and data compatibility."
            .to_string();
    }
    "Review the SQL feature matrix and migration guide; Decent Bench can handle broader conversion workflows."
        .to_string()
}

/// Splits SQL text on top-level semicolons, respecting comments and SQLite
/// quoting styles.
pub fn split_statements(text: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut chars = text.chars().peekable();
    let mut quote: Option<char> = None;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    while let Some(character) = chars.next() {
        if in_line_comment {
            current.push(character);
            if character == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if in_block_comment {
            current.push(character);
            if character == '*' && chars.peek() == Some(&'/') {
                current.push(chars.next().unwrap());
                in_block_comment = false;
            }
            continue;
        }
        if let Some(active_quote) = quote {
            current.push(character);
            if character == active_quote {
                if active_quote != ']' && chars.peek() == Some(&active_quote) {
                    current.push(chars.next().unwrap());
                    continue;
                }
                quote = None;
            }
            continue;
        }
        match character {
            '\'' | '"' | '`' => {
                quote = Some(character);
                current.push(character);
            }
            '[' => {
                quote = Some(']');
                current.push(character);
            }
            '-' if chars.peek() == Some(&'-') => {
                current.push(character);
                current.push(chars.next().unwrap());
                in_line_comment = true;
            }
            '/' if chars.peek() == Some(&'*') => {
                current.push(character);
                current.push(chars.next().unwrap());
                in_block_comment = true;
            }
            ';' => {
                statements.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(character),
        }
    }
    if !current.trim().is_empty() {
        statements.push(current.trim().to_string());
    }
    statements
}
