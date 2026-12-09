//! Consistent base/incremental backups with manifest verification and
//! point-in-time restore from retained WAL snapshots.

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::db::Db;
use crate::error::{DbError, Result};
use crate::{DbConfig, QueryResult, Value};

pub const BACKUP_FORMAT_VERSION: u32 = 1;
const MANIFEST_FILE: &str = "manifest.json";
const BASE_FILE: &str = "base.ddb";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupFile {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupIncrement {
    pub file: BackupFile,
    pub created_at_unix_micros: i64,
    pub wal_lsn: u64,
    pub marker: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupManifest {
    pub backup_format: u32,
    pub created_at_unix_micros: i64,
    pub source_path: String,
    pub database_format_version: u32,
    pub page_size: u32,
    pub encrypted: bool,
    pub base: BackupFile,
    pub base_checkpoint_lsn: u64,
    pub incrementals: Vec<BackupIncrement>,
}

#[derive(Clone, Debug, Default)]
pub struct BackupCreateOptions {
    pub replace: bool,
    pub marker: Option<String>,
}

#[derive(Clone, Debug)]
pub enum BackupRestoreTarget {
    Latest,
    Lsn(u64),
    TimestampMicros(i64),
    Marker(String),
}

#[derive(Clone, Debug, Serialize)]
pub struct BackupRestoreReport {
    pub destination: PathBuf,
    pub base: String,
    pub increment: Option<String>,
    pub wal_lsn: u64,
    pub marker: Option<String>,
    pub verified: bool,
}

impl Db {
    /// Creates a consistent base backup. The source database is checkpointed,
    /// then copied into `dir/base.ddb`.
    pub fn backup_create(
        &self,
        dir: &Path,
        options: &BackupCreateOptions,
    ) -> Result<BackupManifest> {
        if !dir.exists() {
            fs::create_dir_all(dir).map_err(|error| {
                DbError::io(format!("create backup directory {}", dir.display()), error)
            })?;
        }
        let manifest_path = dir.join(MANIFEST_FILE);
        if manifest_path.exists() && !options.replace {
            return Err(DbError::transaction(format!(
                "backup manifest already exists at {}",
                manifest_path.display()
            )));
        }
        let base_path = dir.join(BASE_FILE);
        if base_path.exists() {
            fs::remove_file(&base_path).map_err(|error| {
                DbError::io(format!("remove old base {}", base_path.display()), error)
            })?;
        }
        self.save_as(&base_path)?;
        let header = Db::read_header_info_with_config(&base_path, self.config())?;
        let base = file_entry(&base_path, BASE_FILE)?;
        let encrypted = is_encrypted_file(&base_path)?;
        let manifest = BackupManifest {
            backup_format: BACKUP_FORMAT_VERSION,
            created_at_unix_micros: now_micros(),
            source_path: self.path().display().to_string(),
            database_format_version: header.format_version,
            page_size: header.page_size,
            encrypted,
            base,
            base_checkpoint_lsn: header.last_checkpoint_lsn,
            incrementals: Vec::new(),
        };
        write_manifest(dir, &manifest)?;
        Ok(manifest)
    }

    /// Captures the current WAL as the next incremental restore point.
    pub fn backup_incremental(
        &self,
        dir: &Path,
        options: &BackupCreateOptions,
    ) -> Result<BackupManifest> {
        let mut manifest = read_manifest(dir)?;
        let wal_path = wal_path(self.path());
        let wal_size = fs::metadata(&wal_path).map(|meta| meta.len()).unwrap_or(0);
        if wal_size <= 32 {
            return Err(DbError::transaction(
                "no WAL frames to back up; run a write or checkpoint first",
            ));
        }
        let sequence = manifest.incrementals.len() + 1;
        let name = format!("wal-{sequence:04}.ddb.wal");
        let dest = dir.join(&name);
        fs::copy(&wal_path, &dest).map_err(|error| {
            DbError::io(
                format!("copy WAL {} to {}", wal_path.display(), dest.display()),
                error,
            )
        })?;
        let file = file_entry(&dest, &name)?;
        let wal_lsn = self.current_wal_lsn()?;
        manifest.incrementals.push(BackupIncrement {
            file,
            created_at_unix_micros: now_micros(),
            wal_lsn,
            marker: options.marker.clone(),
        });
        write_manifest(dir, &manifest)?;
        Ok(manifest)
    }

    /// Applies a base backup plus the selected retained WAL snapshot to `dest`.
    pub fn backup_restore(
        &self,
        dir: &Path,
        dest: &Path,
        target: &BackupRestoreTarget,
        config: DbConfig,
    ) -> Result<BackupRestoreReport> {
        restore_backup(dir, dest, target, config)
    }

    /// Verifies manifest hashes and base header metadata.
    pub fn backup_verify(&self, dir: &Path) -> Result<BackupManifest> {
        verify_backup(dir)
    }

    /// Applies backup plus branch/snapshot retention. Sync-journal pruning is
    /// intentionally delegated to `sync prune`, which already refuses to delete
    /// the last viable peer/shape restore point.
    pub fn backup_retention_with_policy(
        &self,
        dir: &Path,
        options: &BackupRetentionOptions,
    ) -> Result<BackupManifest> {
        let manifest = backup_retention(dir, options.keep_incrementals)?;
        if let Some(keep) = options.keep_snapshots {
            let mut snapshots = self.snapshot_list()?;
            snapshots.sort_by_key(|snapshot| snapshot.created_at_micros);
            let keep = keep.max(1);
            while snapshots.len() > keep {
                let snapshot = snapshots.remove(0);
                self.snapshot_delete(&snapshot.name)?;
            }
        }
        if let Some(sequence) = options.prune_sync_through {
            self.sync_prune_journal_through(sequence)?;
        }
        if let Some(keep) = options.keep_branches {
            let mut branches = self
                .branch_list()?
                .into_iter()
                .filter(|branch| branch.name != "main" && branch.deleted_at_micros.is_none())
                .collect::<Vec<_>>();
            branches.sort_by_key(|branch| branch.created_at_micros);
            let keep = keep.max(1);
            while branches.len() > keep {
                let branch = branches.remove(0);
                self.branch_delete(&branch.name)?;
            }
        }
        Ok(manifest)
    }

    fn current_wal_lsn(&self) -> Result<u64> {
        let result = self.execute("SELECT * FROM sys.wal_metrics")?;
        result
            .rows()
            .first()
            .and_then(|row| row.values().first())
            .and_then(|value| match value {
                Value::Int64(value) => u64::try_from(*value).ok(),
                _ => None,
            })
            .ok_or_else(|| DbError::internal("sys.wal_metrics returned no latest_lsn"))
    }
}

/// Retention options for backup artifacts plus local branch/snapshot history.
#[derive(Clone, Debug, Default)]
pub struct BackupRetentionOptions {
    pub keep_incrementals: usize,
    pub keep_snapshots: Option<usize>,
    pub keep_branches: Option<usize>,
    /// Optional sync-journal sequence to prune through, after checking the
    /// existing peer/shape retention report. `sync_prune_journal_through`
    /// remains responsible for refusing an unsafe last-record prune.
    pub prune_sync_through: Option<u64>,
}

/// Removes the oldest incrementals while retaining at least `keep` restore
/// points and always retaining the base backup.
pub fn backup_retention(dir: &Path, keep: usize) -> Result<BackupManifest> {
    let mut manifest = read_manifest(dir)?;
    let keep = keep.max(1);
    while manifest.incrementals.len() > keep {
        let removed = manifest.incrementals.remove(0);
        let path = dir.join(&removed.file.name);
        if path.exists() {
            fs::remove_file(&path).map_err(|error| {
                DbError::io(format!("remove retained WAL {}", path.display()), error)
            })?;
        }
    }
    write_manifest(dir, &manifest)?;
    Ok(manifest)
}

/// Restores a backup directory into `dest` without requiring a source handle.
pub fn restore_backup(
    dir: &Path,
    dest: &Path,
    target: &BackupRestoreTarget,
    config: DbConfig,
) -> Result<BackupRestoreReport> {
    let manifest = read_manifest(dir)?;
    verify_manifest(dir, &manifest)?;
    let selected = select_increment(&manifest, target)?;
    if dest.exists() {
        return Err(DbError::io(
            format!("restore destination {} already exists", dest.display()),
            std::io::Error::new(std::io::ErrorKind::AlreadyExists, "destination exists"),
        ));
    }
    let temp = dest.with_extension("ddb.restore-tmp");
    if temp.exists() {
        fs::remove_file(&temp).map_err(|error| {
            DbError::io(
                format!("remove stale restore file {}", temp.display()),
                error,
            )
        })?;
    }
    copy_verified(dir, &manifest.base, &temp)?;
    let selected_file = selected.map(|increment| &increment.file);
    let report = BackupRestoreReport {
        destination: dest.to_path_buf(),
        base: manifest.base.name.clone(),
        increment: selected_file.map(|file| file.name.clone()),
        wal_lsn: selected.map_or(manifest.base_checkpoint_lsn, |increment| increment.wal_lsn),
        marker: selected.and_then(|increment| increment.marker.clone()),
        verified: false,
    };
    if let Some(file) = selected_file {
        copy_verified(dir, file, &wal_path(&temp))?;
    }
    // Recover and checkpoint the staged copy before publishing it. Opening
    // the final path with a shared-WAL sidecar can otherwise let a drop
    // discard a recovered sidecar without publishing replayed pages.
    let db = Db::open(&temp, config)?;
    let integrity = db.execute("PRAGMA integrity_check")?;
    ensure_integrity(&integrity)?;
    db.checkpoint()?;
    drop(db);
    let staged_wal = wal_path(&temp);
    if let Err(error) = fs::rename(&temp, dest) {
        let _ = fs::remove_file(&temp);
        let _ = fs::remove_file(&staged_wal);
        return Err(DbError::io(
            format!("publish restored database {}", dest.display()),
            error,
        ));
    }
    if staged_wal.exists() {
        let _ = fs::rename(&staged_wal, wal_path(dest));
    }
    Ok(BackupRestoreReport {
        verified: true,
        ..report
    })
}

/// Read-only backup verification.
pub fn verify_backup(dir: &Path) -> Result<BackupManifest> {
    let manifest = read_manifest(dir)?;
    verify_manifest(dir, &manifest)?;
    Ok(manifest)
}

pub fn read_manifest(dir: &Path) -> Result<BackupManifest> {
    let path = dir.join(MANIFEST_FILE);
    let bytes = fs::read(&path)
        .map_err(|error| DbError::io(format!("read backup manifest {}", path.display()), error))?;
    serde_json::from_slice(&bytes)
        .map_err(|error| DbError::transaction(format!("parse backup manifest: {error}")))
}

fn verify_manifest(dir: &Path, manifest: &BackupManifest) -> Result<()> {
    if manifest.backup_format != BACKUP_FORMAT_VERSION {
        return Err(DbError::transaction(format!(
            "unsupported backup format {}",
            manifest.backup_format
        )));
    }
    verify_file(dir, &manifest.base)?;
    for increment in &manifest.incrementals {
        verify_file(dir, &increment.file)?;
    }
    Ok(())
}

fn verify_file(dir: &Path, file: &BackupFile) -> Result<()> {
    let path = dir.join(&file.name);
    let bytes = fs::read(&path)
        .map_err(|error| DbError::io(format!("read backup file {}", path.display()), error))?;
    if bytes.len() as u64 != file.bytes || sha256(&bytes) != file.sha256 {
        return Err(DbError::transaction(format!(
            "backup integrity check failed for {}",
            file.name
        )));
    }
    Ok(())
}

fn copy_verified(dir: &Path, file: &BackupFile, dest: &Path) -> Result<()> {
    let source = dir.join(&file.name);
    fs::copy(&source, dest).map_err(|error| {
        DbError::io(
            format!("copy {} to {}", source.display(), dest.display()),
            error,
        )
    })?;
    Ok(())
}

fn select_increment<'a>(
    manifest: &'a BackupManifest,
    target: &BackupRestoreTarget,
) -> Result<Option<&'a BackupIncrement>> {
    if manifest.incrementals.is_empty() {
        return Ok(None);
    }
    let selected = match target {
        BackupRestoreTarget::Latest => manifest.incrementals.last(),
        BackupRestoreTarget::Lsn(lsn) => manifest
            .incrementals
            .iter()
            .rev()
            .find(|increment| increment.wal_lsn <= *lsn),
        BackupRestoreTarget::TimestampMicros(micros) => manifest
            .incrementals
            .iter()
            .rev()
            .find(|increment| increment.created_at_unix_micros <= *micros),
        BackupRestoreTarget::Marker(marker) => manifest
            .incrementals
            .iter()
            .rev()
            .find(|increment| increment.marker.as_deref() == Some(marker.as_str())),
    };
    selected
        .map(Some)
        .ok_or_else(|| DbError::transaction("no backup restore point matches the requested target"))
}

fn ensure_integrity(result: &QueryResult) -> Result<()> {
    let ok = result.rows().iter().any(|row| {
        row.values()
            .iter()
            .any(|value| matches!(value, Value::Text(text) if text.eq_ignore_ascii_case("ok")))
    });
    if ok {
        Ok(())
    } else {
        Err(DbError::transaction(
            "restored database failed PRAGMA integrity_check",
        ))
    }
}

fn file_entry(path: &Path, name: &str) -> Result<BackupFile> {
    let mut file = fs::File::open(path)
        .map_err(|error| DbError::io(format!("open {}", path.display()), error))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut bytes = 0u64;
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| DbError::io(format!("read {}", path.display()), error))?;
        if read == 0 {
            break;
        }
        bytes += read as u64;
        hasher.update(&buffer[..read]);
    }
    Ok(BackupFile {
        name: name.to_string(),
        bytes,
        sha256: hex(&hasher.finalize()),
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sha256(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn is_encrypted_file(path: &Path) -> Result<bool> {
    let mut file = fs::File::open(path)
        .map_err(|error| DbError::io(format!("open {}", path.display()), error))?;
    let mut header = [0u8; 8];
    let read = file
        .read(&mut header)
        .map_err(|error| DbError::io(format!("read {}", path.display()), error))?;
    Ok(read == 8 && (&header == b"DDBTDE1\0" || &header == b"DDBTDE2\0"))
}

fn write_manifest(dir: &Path, manifest: &BackupManifest) -> Result<()> {
    let path = dir.join(MANIFEST_FILE);
    let temp = dir.join("manifest.json.tmp");
    let bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|error| DbError::transaction(format!("serialize backup manifest: {error}")))?;
    fs::write(&temp, bytes)
        .map_err(|error| DbError::io(format!("write {}", temp.display()), error))?;
    fs::rename(&temp, &path)
        .map_err(|error| DbError::io(format!("publish {}", path.display()), error))
}

fn wal_path(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}.wal", db.display()))
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_micros()).ok())
        .unwrap_or(0)
}
