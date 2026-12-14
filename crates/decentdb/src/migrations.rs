//! Application migration workflow: ordered SQL files, durable history, branch
//! rehearsal, validation, and rollback planning.
//!
//! Migration files remain plain SQL. A small comment header records the
//! version, name, and body checksum. The internal history table is hidden from
//! catalog listings (the `__decentdb_` prefix) and exposed through
//! `sys.migrations`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use crate::error::{DbError, Result};
use crate::{Db, Value};

pub const MIGRATION_HEADER_MARKER: &str = "-- decentdb:migration";
pub const MIGRATIONS_TABLE: &str = "__decentdb_migrations";
const HISTORY_TABLE: &str = MIGRATIONS_TABLE;

fn history_table_ddl() -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} (\
         version INT64 PRIMARY KEY, \
         name TEXT NOT NULL, \
         checksum TEXT NOT NULL, \
         applied_at_micros INT64 NOT NULL, \
         reverted_at_micros INT64, \
         statement_count INT64 NOT NULL)"
    )
}

#[derive(Clone, Debug)]
pub struct MigrationFile {
    pub version: i64,
    pub name: String,
    pub path: PathBuf,
    pub checksum: String,
    pub sql: String,
    pub down_sql: Option<String>,
    pub statement_count: i64,
}

#[derive(Clone, Debug)]
pub struct AppliedMigration {
    pub version: i64,
    pub name: String,
    pub checksum: String,
    pub applied_at_micros: i64,
    pub reverted_at_micros: Option<i64>,
    pub statement_count: i64,
}

#[derive(Clone, Debug, Default)]
pub struct MigrationOptions {
    pub dry_run: bool,
    pub plan: bool,
    pub branch: Option<String>,
    pub force: bool,
}

#[derive(Clone, Debug, Default)]
pub struct MigrationApplyReport {
    pub applied: Vec<AppliedMigration>,
    pub skipped: Vec<AppliedMigration>,
    pub statements: Vec<String>,
    pub branch: Option<String>,
    pub dry_run: bool,
}

#[derive(Clone, Debug, Default)]
pub struct MigrationRevertReport {
    pub version: i64,
    pub name: String,
    pub statements: Vec<String>,
    pub branch: Option<String>,
    pub dry_run: bool,
    pub requires_force: bool,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct MigrationStatusEntry {
    pub version: i64,
    pub name: String,
    pub checksum: String,
    pub status: String,
    pub applied_at_micros: Option<i64>,
    pub reverted_at_micros: Option<i64>,
    pub path: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub struct MigrationCheck {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Default)]
pub struct MigrationValidationReport {
    pub checks: Vec<MigrationCheck>,
}

impl MigrationValidationReport {
    #[must_use]
    pub fn ok(&self) -> bool {
        self.checks.iter().all(|check| check.ok)
    }
}

pub fn create_migration_file(
    dir: &Path,
    name: &str,
    sql: &str,
    version: Option<i64>,
) -> Result<PathBuf> {
    if name.trim().is_empty() {
        return Err(DbError::sql("migration name must not be empty"));
    }
    let normalized = normalize_name(name);
    fs::create_dir_all(dir).map_err(|error| {
        DbError::sql(format!(
            "cannot create migration directory {}: {error}",
            dir.display()
        ))
    })?;
    let existing = load_migration_directory(dir).unwrap_or_default();
    let version = version.unwrap_or_else(|| {
        existing
            .iter()
            .map(|migration| migration.version)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
    });
    let body = sql.trim_end();
    let checksum = checksum(body.as_bytes());
    let filename = format!("{version:04}_{normalized}.sql");
    let path = dir.join(&filename);
    if path.exists() {
        return Err(DbError::sql(format!(
            "migration file already exists: {}",
            path.display()
        )));
    }
    let content = format!(
        "{MIGRATION_HEADER_MARKER}\n\
         -- version: {version:04}\n\
         -- name: {normalized}\n\
         -- checksum: {checksum}\n\
         -- created_at_micros: {}\n\
         -- Write migration SQL below this line. Keep it reversible where possible;\n\
         -- add a companion <stem>.down.sql for `migrate revert`.\n\
         \n{body}\n",
        now_micros()
    );
    fs::write(&path, content).map_err(|error| {
        DbError::sql(format!(
            "cannot write migration file {}: {error}",
            path.display()
        ))
    })?;
    Ok(path)
}

pub fn load_migration_directory(dir: &Path) -> Result<Vec<MigrationFile>> {
    if !dir.exists() {
        return Err(DbError::sql(format!(
            "migration directory does not exist: {}",
            dir.display()
        )));
    }
    let mut paths = Vec::new();
    let entries = fs::read_dir(dir).map_err(|error| {
        DbError::sql(format!(
            "cannot read migration directory {}: {error}",
            dir.display()
        ))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            DbError::sql(format!(
                "cannot read migration directory {}: {error}",
                dir.display()
            ))
        })?;
        let path = entry.path();
        if path.extension().is_some_and(|extension| extension == "sql")
            && !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".down.sql"))
        {
            paths.push(path);
        }
    }
    paths.sort();
    let mut migrations = Vec::with_capacity(paths.len());
    let mut seen = BTreeMap::new();
    for path in paths {
        let migration = load_migration_file(&path)?;
        if let Some(previous) = seen.insert(migration.version, migration.path.clone()) {
            return Err(DbError::sql(format!(
                "duplicate migration version {} in {} and {}",
                migration.version,
                previous.display(),
                migration.path.display()
            )));
        }
        migrations.push(migration);
    }
    migrations.sort_by_key(|migration| migration.version);
    Ok(migrations)
}

pub fn load_migration_file(path: &Path) -> Result<MigrationFile> {
    let text = fs::read_to_string(path).map_err(|error| {
        DbError::sql(format!(
            "cannot read migration file {}: {error}",
            path.display()
        ))
    })?;
    let (header, body) = parse_header(&text)?;
    let version = header
        .get("version")
        .and_then(|value| value.parse::<i64>().ok())
        .or_else(|| version_from_filename(path))
        .ok_or_else(|| {
            DbError::sql(format!(
                "migration file {} is missing `-- version: N` and a numeric filename prefix",
                path.display()
            ))
        })?;
    if version < 1 {
        return Err(DbError::sql(format!(
            "migration {} must use a positive version",
            path.display()
        )));
    }
    let name = header.get("name").cloned().unwrap_or_else(|| {
        name_from_filename(path).unwrap_or_else(|| format!("migration_{version}"))
    });
    let computed = checksum(body.as_bytes());
    if let Some(declared) = header.get("checksum")
        && declared != &computed
    {
        return Err(DbError::sql(format!(
            "migration {} checksum mismatch: header declares {declared}, body is {computed}; re-create the file or remove the checksum header after an intentional edit",
            path.display()
        )));
    }
    let down_path = down_file_path(path);
    let down_sql = if down_path.exists() {
        let down_text = fs::read_to_string(&down_path).map_err(|error| {
            DbError::sql(format!(
                "cannot read down migration {}: {error}",
                down_path.display()
            ))
        })?;
        let (_down_header, down_body) = parse_header(&down_text)?;
        Some(down_body)
    } else {
        None
    };
    Ok(MigrationFile {
        version,
        name,
        path: path.to_path_buf(),
        checksum: computed,
        statement_count: count_statements(&body),
        sql: body,
        down_sql,
    })
}

fn parse_header(text: &str) -> Result<(BTreeMap<String, String>, String)> {
    let mut header = BTreeMap::new();
    let mut lines = text.lines();
    let first = lines.next().unwrap_or_default().trim();
    if first != MIGRATION_HEADER_MARKER {
        // Allow plain SQL files; metadata then comes from the filename.
        return Ok((header, text.to_string()));
    }
    let mut header_lines = 0usize;
    let mut body_lines = Vec::new();
    let mut in_header = true;
    for line in text.lines().skip(1) {
        let trimmed = line.trim_start();
        if in_header && trimed_starts_with_comment(trimmed) {
            header_lines += 1;
            if let Some((key, value)) = trimmed.trim_start_matches("--").trim().split_once(':') {
                let key = key.trim().to_ascii_lowercase().replace(' ', "_");
                header.insert(key, value.trim().to_string());
            }
            continue;
        }
        in_header = false;
        body_lines.push(line);
    }
    let body = body_lines.join("\n");
    if header_lines == 0 && body.is_empty() {
        return Ok((header, String::new()));
    }
    Ok((header, body.trim().to_string()))
}

fn trimed_starts_with_comment(line: &str) -> bool {
    line.starts_with("--")
}

fn version_from_filename(path: &Path) -> Option<i64> {
    let name = path.file_stem()?.to_str()?;
    let digit_start = name
        .char_indices()
        .find(|(_, character)| character.is_ascii_digit())
        .map(|(index, _)| index)?;
    if digit_start > 1 || (digit_start == 1 && !name.starts_with('V') && !name.starts_with('v')) {
        return None;
    }
    let digits = name[digit_start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>();
    digits.parse::<i64>().ok()
}

fn name_from_filename(path: &Path) -> Option<String> {
    let name = path.file_stem()?.to_str()?;
    let digit_start = name
        .char_indices()
        .find(|(_, character)| character.is_ascii_digit())
        .map(|(index, _)| index)?;
    let digits = name[digit_start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .count();
    let rest = name[digit_start + digits..].trim_start_matches(['_', '-']);
    (!rest.is_empty()).then(|| rest.to_string())
}

fn down_file_path(path: &Path) -> PathBuf {
    let stem = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("migration");
    path.with_file_name(format!("{stem}.down.sql"))
}

fn normalize_name(name: &str) -> String {
    let mut output = String::with_capacity(name.len());
    let mut previous_underscore = false;
    for character in name.chars() {
        if character.is_ascii_alphanumeric() {
            output.push(character.to_ascii_lowercase());
            previous_underscore = false;
        } else if !previous_underscore {
            output.push('_');
            previous_underscore = true;
        }
    }
    output.trim_matches('_').to_string()
}

fn checksum(bytes: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(bytes);
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn count_statements(sql: &str) -> i64 {
    let mut count = 0i64;
    for statement in sql.split(';') {
        if !statement.trim().is_empty() {
            count = count.saturating_add(1);
        }
    }
    count
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_micros()).ok())
        .unwrap_or(0)
}

impl Db {
    /// Creates the internal migration history table when it does not exist.
    pub fn ensure_migration_history(&self) -> Result<()> {
        self.execute(&history_table_ddl())?;
        Ok(())
    }

    /// Returns applied/rolled-back migration history ordered by version.
    ///
    /// This is a read-only operation: a database that has never run
    /// migrations returns an empty history rather than creating the internal
    /// table.
    pub fn migration_history(&self) -> Result<Vec<AppliedMigration>> {
        self.migration_history_from(None)
    }

    fn ensure_migration_history_for(&self, branch: Option<&str>) -> Result<()> {
        match branch {
            Some(branch) => {
                self.execute_batch_on_branch(&history_table_ddl(), branch)?;
                Ok(())
            }
            None => self.ensure_migration_history(),
        }
    }

    fn migration_history_for_branch(&self, branch: Option<&str>) -> Result<Vec<AppliedMigration>> {
        match branch {
            Some(branch) => {
                self.execute_batch_on_branch(&history_table_ddl(), branch)?;
                self.migration_history_from(Some(branch))
            }
            None => {
                self.ensure_migration_history()?;
                self.migration_history_from(None)
            }
        }
    }

    fn migration_history_from(&self, branch: Option<&str>) -> Result<Vec<AppliedMigration>> {
        let sql = format!(
            "SELECT version, name, checksum, applied_at_micros, reverted_at_micros, statement_count \
             FROM {HISTORY_TABLE} ORDER BY version"
        );
        if branch.is_none() && !self.internal_table_exists(MIGRATIONS_TABLE)? {
            return Ok(Vec::new());
        }
        let results = match branch {
            Some(branch) => match self.execute_batch_on_branch(&sql, branch) {
                Ok(results) => results,
                Err(error) if error.to_string().contains("unknown table") => return Ok(Vec::new()),
                Err(error) => return Err(error),
            },
            None => self.execute_batch(&sql)?,
        };
        let result = results
            .into_iter()
            .next()
            .ok_or_else(|| DbError::internal("migration history query returned no result"))?;
        let mut migrations = Vec::with_capacity(result.rows().len());
        for row in result.rows() {
            let values = row.values();
            migrations.push(AppliedMigration {
                version: int64_value(values, 0)?,
                name: text_value(values, 1)?,
                checksum: text_value(values, 2)?,
                applied_at_micros: int64_value(values, 3)?,
                reverted_at_micros: match values.get(4) {
                    Some(Value::Null) | None => None,
                    Some(Value::Int64(value)) => Some(*value),
                    Some(other) => {
                        return Err(DbError::internal(format!(
                            "migration history reverted_at_micros is not INT64: {other:?}"
                        )));
                    }
                },
                statement_count: int64_value(values, 5)?,
            });
        }
        Ok(migrations)
    }

    /// Applies all pending migration files in `dir`.
    pub fn apply_migrations(
        &self,
        dir: &Path,
        options: &MigrationOptions,
    ) -> Result<MigrationApplyReport> {
        let files = load_migration_directory(dir)?;
        if !(options.dry_run || options.plan) {
            if let Some(branch) = options.branch.as_deref()
                && !self.branch_list()?.iter().any(|info| info.name == branch)
            {
                self.ensure_migration_history()?;
                self.branch_create(branch, Some("main"))?;
            }
            self.ensure_migration_history_for(options.branch.as_deref())?;
        }
        let history = self.migration_history_for_branch(options.branch.as_deref())?;
        let applied = history
            .iter()
            .map(|migration| (migration.version, migration.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut pending = Vec::new();
        let mut skipped = Vec::new();
        for file in &files {
            match applied.get(&file.version) {
                Some(record) if record.reverted_at_micros.is_none() => {
                    if record.checksum != file.checksum {
                        return Err(DbError::sql(format!(
                            "migration {} checksum drift: database has {}, file is {}; do not edit applied migrations",
                            file.version, record.checksum, file.checksum
                        )));
                    }
                    skipped.push(record.clone());
                }
                _ => pending.push(file.clone()),
            }
        }
        let mut report = MigrationApplyReport {
            applied: Vec::new(),
            skipped,
            statements: Vec::new(),
            branch: options.branch.clone(),
            dry_run: options.dry_run || options.plan,
        };
        if options.dry_run || options.plan {
            for file in pending {
                report.statements.push(format!(
                    "-- {} {} ({})",
                    file.version,
                    file.name,
                    file.path.display()
                ));
                report.statements.push(file.sql.clone());
            }
            return Ok(report);
        }
        for file in pending {
            let timestamp = now_micros();
            let history_sql = format!(
                "DELETE FROM {HISTORY_TABLE} WHERE version = {};\n\
                 INSERT INTO {HISTORY_TABLE} \
                 (version, name, checksum, applied_at_micros, reverted_at_micros, statement_count) \
                 VALUES ({}, '{}', '{}', {}, NULL, {});",
                file.version,
                file.version,
                escape_sql(&file.name),
                file.checksum,
                timestamp,
                file.statement_count
            );
            let batch = format!("{}\n{history_sql}", file.sql);
            match options.branch.as_deref() {
                Some(branch) => {
                    self.execute_batch_on_branch(&batch, branch)?;
                }
                None => {
                    self.execute_batch(&batch)?;
                }
            }
            report.statements.push(batch);
            report.applied.push(AppliedMigration {
                version: file.version,
                name: file.name,
                checksum: file.checksum,
                applied_at_micros: timestamp,
                reverted_at_micros: None,
                statement_count: file.statement_count,
            });
        }
        Ok(report)
    }

    /// Produces or applies a reviewable rollback for one migration version.
    pub fn revert_migration(
        &self,
        dir: &Path,
        version: i64,
        options: &MigrationOptions,
    ) -> Result<MigrationRevertReport> {
        let files = load_migration_directory(dir)?;
        let file = files
            .iter()
            .find(|migration| migration.version == version)
            .ok_or_else(|| DbError::sql(format!("unknown migration version {version}")))?;
        if !(options.dry_run || options.plan) {
            self.ensure_migration_history_for(options.branch.as_deref())?;
        }
        let history = self.migration_history_for_branch(options.branch.as_deref())?;
        let record = history
            .iter()
            .find(|migration| migration.version == version)
            .ok_or_else(|| {
                DbError::sql(format!("migration version {version} has not been applied"))
            })?;
        if record.reverted_at_micros.is_some() {
            return Err(DbError::sql(format!(
                "migration version {version} is already rolled back"
            )));
        }
        let Some(down_sql) = file.down_sql.as_ref() else {
            return Ok(MigrationRevertReport {
                version,
                name: file.name.clone(),
                statements: Vec::new(),
                branch: options.branch.clone(),
                dry_run: true,
                requires_force: true,
                message: format!(
                    "no down migration at {}; review the branch diff/restore plan or add the down file",
                    down_file_path(&file.path).display()
                ),
            });
        };
        let update = format!(
            "UPDATE {HISTORY_TABLE} SET reverted_at_micros = {} WHERE version = {version};",
            now_micros()
        );
        let report = MigrationRevertReport {
            version,
            name: file.name.clone(),
            statements: vec![down_sql.clone(), update.clone()],
            branch: options.branch.clone(),
            dry_run: options.dry_run || options.plan,
            requires_force: true,
            message: "rollback includes destructive schema/data changes".to_string(),
        };
        if options.dry_run || options.plan {
            return Ok(report);
        }
        if !options.force {
            return Err(DbError::sql(
                "revert is destructive; re-run with --force after reviewing --plan",
            ));
        }
        let batch = format!("{down_sql}\n{update}");
        match options.branch.as_deref() {
            Some(branch) => {
                self.execute_batch_on_branch(&batch, branch)?;
            }
            None => {
                self.execute_batch(&batch)?;
            }
        }
        Ok(report)
    }

    /// Returns pending, applied, and drifted migration state.
    pub fn migration_status(&self, dir: &Path) -> Result<Vec<MigrationStatusEntry>> {
        let files = load_migration_directory(dir)?;
        let history = self.migration_history()?;
        let by_version = history
            .iter()
            .map(|migration| (migration.version, migration))
            .collect::<BTreeMap<_, _>>();
        let mut entries = Vec::new();
        for file in &files {
            let (status, record) = match by_version.get(&file.version) {
                Some(record) if record.reverted_at_micros.is_some() => ("reverted", Some(*record)),
                Some(record) if record.checksum != file.checksum => ("drift", Some(*record)),
                Some(record) => ("applied", Some(*record)),
                None => ("pending", None),
            };
            entries.push(MigrationStatusEntry {
                version: file.version,
                name: file.name.clone(),
                checksum: file.checksum.clone(),
                status: status.to_string(),
                applied_at_micros: record.map(|record| record.applied_at_micros),
                reverted_at_micros: record.and_then(|record| record.reverted_at_micros),
                path: Some(file.path.clone()),
            });
        }
        Ok(entries)
    }

    /// Runs checksums, catalog/index, view, policy/mask, and sync validation.
    pub fn verify_migrations(&self, dir: &Path) -> Result<MigrationValidationReport> {
        self.verify_migrations_for(dir, None)
    }

    /// Runs the same validation against a rehearsal branch's schema/catalog.
    pub fn verify_branch_migrations(
        &self,
        dir: &Path,
        branch: &str,
    ) -> Result<MigrationValidationReport> {
        self.verify_migrations_for(dir, Some(branch))
    }

    fn verify_migrations_for(
        &self,
        dir: &Path,
        branch: Option<&str>,
    ) -> Result<MigrationValidationReport> {
        let files = load_migration_directory(dir)?;
        let history = self.migration_history_for_branch(branch)?;
        let mut checks = Vec::new();
        let mut history_ok = true;
        let mut history_detail = String::new();
        for file in &files {
            if let Some(record) = history.iter().find(|record| record.version == file.version)
                && record.reverted_at_micros.is_none()
                && record.checksum != file.checksum
            {
                history_ok = false;
                history_detail.push_str(&format!(
                    "version {} checksum {} != {}\n",
                    file.version, record.checksum, file.checksum
                ));
            }
        }
        checks.push(MigrationCheck {
            name: "history_checksums".to_string(),
            ok: history_ok,
            detail: if history_ok {
                "applied checksums match files".to_string()
            } else {
                history_detail
            },
        });

        let indexes = self.query_migrations_for(
            "SELECT index_name, state FROM sys_indexes ORDER BY index_name",
            branch,
        )?;
        let mut index_detail = String::new();
        let mut index_ok = true;
        for row in indexes.rows() {
            let name = row
                .values()
                .first()
                .and_then(|value| match value {
                    Value::Text(name) => Some(name.as_str()),
                    _ => None,
                })
                .unwrap_or("<unknown>");
            let state = row
                .values()
                .get(1)
                .and_then(|value| match value {
                    Value::Text(state) => Some(state.as_str()),
                    _ => None,
                })
                .unwrap_or("<unknown>");
            if state == "missing" {
                index_ok = false;
                index_detail.push_str(&format!("{name}: missing\n"));
            } else if state == "stale" {
                index_detail.push_str(&format!("{name}: stale (rebuilt on next access)\n"));
            }
        }
        checks.push(MigrationCheck {
            name: "indexes".to_string(),
            ok: index_ok,
            detail: if index_detail.is_empty() {
                "all runtime indexes loaded".to_string()
            } else {
                index_detail
            },
        });

        let views = self
            .query_migrations_for("SELECT name FROM sqlite_schema WHERE type = 'view'", branch)?;
        let mut view_detail = String::new();
        let mut view_ok = true;
        for row in views.rows() {
            let Some(Value::Text(view)) = row.values().first() else {
                continue;
            };
            if let Err(error) = self.query_migrations_for(
                &format!("SELECT * FROM \"{}\" LIMIT 0", escape_sql(view)),
                branch,
            ) {
                view_ok = false;
                view_detail.push_str(&format!("{view}: {error}\n"));
            }
        }
        checks.push(MigrationCheck {
            name: "query_contracts".to_string(),
            ok: view_ok,
            detail: if view_detail.is_empty() {
                "all views compile".to_string()
            } else {
                view_detail
            },
        });

        let mut security_detail = String::new();
        let mut security_ok = true;
        for table in ["__decentdb_policies", "__decentdb_masks"] {
            let exists = self.query_migrations_for(
                &format!(
                    "SELECT name FROM sqlite_schema WHERE type = 'table' AND name = '{}'",
                    table
                ),
                branch,
            )?;
            if exists.rows().is_empty() {
                continue;
            }
            if let Err(error) =
                self.query_migrations_for(&format!("SELECT COUNT(*) FROM {table}"), branch)
            {
                security_ok = false;
                security_detail.push_str(&format!("{table}: {error}\n"));
            }
        }
        checks.push(MigrationCheck {
            name: "row_policies_and_masks".to_string(),
            ok: security_ok,
            detail: if security_detail.is_empty() {
                "security catalog is readable".to_string()
            } else {
                security_detail
            },
        });

        let sync_ok =
            match self.query_migrations_for("SELECT * FROM sys_sync_status LIMIT 0", branch) {
                Ok(_) => true,
                Err(error) => {
                    let message = error.to_string();
                    message.contains("unknown")
                        || message.contains("not found")
                        || message.contains("missing")
                }
            };
        checks.push(MigrationCheck {
            name: "sync_shapes".to_string(),
            ok: sync_ok,
            detail: if sync_ok {
                "sync catalog readable or not configured".to_string()
            } else {
                "sys_sync_status is not readable".to_string()
            },
        });

        Ok(MigrationValidationReport { checks })
    }
}

impl Db {
    fn query_migrations_for(&self, sql: &str, branch: Option<&str>) -> Result<crate::QueryResult> {
        match branch {
            Some(branch) => self
                .execute_batch_on_branch(sql, branch)?
                .into_iter()
                .next()
                .ok_or_else(|| DbError::internal("migration branch query returned no result")),
            None => self.execute(sql),
        }
    }
}

fn int64_value(values: &[Value], index: usize) -> Result<i64> {
    match values.get(index) {
        Some(Value::Int64(value)) => Ok(*value),
        Some(other) => Err(DbError::internal(format!(
            "migration history column {index} is not INT64: {other:?}"
        ))),
        None => Err(DbError::internal(format!(
            "migration history row is missing column {index}"
        ))),
    }
}

fn text_value(values: &[Value], index: usize) -> Result<String> {
    match values.get(index) {
        Some(Value::Text(value)) => Ok(value.clone()),
        Some(other) => Err(DbError::internal(format!(
            "migration history column {index} is not TEXT: {other:?}"
        ))),
        None => Err(DbError::internal(format!(
            "migration history row is missing column {index}"
        ))),
    }
}

fn escape_sql(value: &str) -> String {
    value.replace('\'', "''")
}
