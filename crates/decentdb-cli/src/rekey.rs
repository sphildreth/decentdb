//! Staged TDE key rotation and plaintext/encrypted migration.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use decentdb::{Db, DbConfig, DbEncryptionConfig};

pub struct RekeyOptions<'a> {
    pub db: &'a Path,
    pub old_key_hex: Option<&'a str>,
    pub old_passphrase: Option<&'a str>,
    pub new_key_hex: Option<&'a str>,
    pub new_passphrase: Option<&'a str>,
    pub to_plaintext: bool,
}

pub struct RekeyReport {
    pub resumed: bool,
    pub old_encrypted: bool,
    pub new_encrypted: bool,
}

pub fn rekey(options: RekeyOptions<'_>) -> Result<RekeyReport> {
    let old_config = config(
        options.old_key_hex,
        options.old_passphrase,
        "old-key-hex",
        "old-passphrase",
    )?;
    let new_config = if options.to_plaintext {
        config(None, None, "new-key-hex", "new-passphrase")?
    } else {
        let config = config(
            options.new_key_hex,
            options.new_passphrase,
            "new-key-hex",
            "new-passphrase",
        )?;
        if config.encryption.is_none() {
            bail!("rotation requires --new-key-hex, --new-passphrase, or --to-plaintext");
        }
        config
    };
    let db = options.db;
    if !db.exists() {
        bail!("database {} does not exist", db.display());
    }
    let temp = sidecar(db, ".rekey.tmp");
    let old = sidecar(db, ".rekey.old");
    let wal = sidecar(db, ".wal");
    let wal_old = sidecar(&wal, ".rekey.old");

    cleanup_temp_sidecars(&temp);
    if temp.exists() {
        if verify(&temp, &new_config).is_ok() {
            replace(db, &temp, &old, &wal, &wal_old)?;
            cleanup_temp_sidecars(&temp);
            return Ok(RekeyReport {
                resumed: true,
                old_encrypted: old_config.encryption.is_some(),
                new_encrypted: new_config.encryption.is_some(),
            });
        }
        std::fs::remove_file(&temp)
            .with_context(|| format!("removing incomplete rekey file {}", temp.display()))?;
        cleanup_temp_sidecars(&temp);
    }
    if !temp.exists() && old.exists() && db.exists() {
        let new_ok = Db::open(db, new_config.clone()).is_ok();
        let old_ok = Db::open(db, old_config.clone()).is_ok();
        if new_ok || old_ok {
            let _ = std::fs::remove_file(&old);
            let _ = std::fs::remove_file(&wal_old);
        } else if Db::open(&old, old_config.clone()).is_ok() {
            let _ = std::fs::remove_file(db);
            std::fs::rename(&old, db)
                .with_context(|| format!("restoring previous database {}", old.display()))?;
            let _ = std::fs::remove_file(&wal_old);
        }
    }
    if !db.exists() && old.exists() {
        std::fs::rename(&old, db)
            .with_context(|| format!("restoring previous database {}", old.display()))?;
    }
    if !db.exists() {
        bail!("database {} does not exist", db.display());
    }

    let source = Db::open(db, old_config.clone())
        .with_context(|| "opening source database with the supplied old key")?;
    source
        .save_as_with_config(&temp, &new_config)
        .with_context(|| "writing re-encrypted staging copy")?;
    drop(source);
    verify(&temp, &new_config)?;
    replace(db, &temp, &old, &wal, &wal_old)?;
    cleanup_temp_sidecars(&temp);
    Ok(RekeyReport {
        resumed: false,
        old_encrypted: old_config.encryption.is_some(),
        new_encrypted: new_config.encryption.is_some(),
    })
}

fn config(
    key_hex: Option<&str>,
    passphrase: Option<&str>,
    key_flag: &str,
    passphrase_flag: &str,
) -> Result<DbConfig> {
    if key_hex.is_some() && passphrase.is_some() {
        bail!("--{key_flag} and --{passphrase_flag} are mutually exclusive");
    }
    let mut config = DbConfig::default();
    if let Some(key_hex) = key_hex {
        config.encryption = Some(DbEncryptionConfig::from_key_bytes(hex_to_bytes(key_hex)?)?);
    } else if let Some(passphrase) = passphrase {
        config.encryption = Some(DbEncryptionConfig::from_passphrase(passphrase)?);
    }
    Ok(config)
}

fn verify(path: &Path, config: &DbConfig) -> Result<()> {
    let db = Db::open(path, config.clone())
        .with_context(|| format!("opening staged database {}", path.display()))?;
    let report = db
        .execute("PRAGMA integrity_check")
        .with_context(|| "checking staged database integrity")?;
    let value = report
        .rows()
        .first()
        .and_then(|row| row.values().first())
        .map(|value| format!("{value:?}"))
        .unwrap_or_default();
    if !value.contains("ok") {
        bail!("staged database integrity check failed: {value}");
    }
    Ok(())
}

fn replace(db: &Path, temp: &Path, old: &Path, wal: &Path, wal_old: &Path) -> Result<()> {
    if db.exists() {
        if old.exists() {
            std::fs::remove_file(old)
                .with_context(|| format!("removing previous backup {}", old.display()))?;
        }
        std::fs::rename(db, old)
            .with_context(|| format!("staging previous database {}", db.display()))?;
    }
    if wal.exists() {
        if wal_old.exists() {
            std::fs::remove_file(wal_old)
                .with_context(|| format!("removing previous WAL backup {}", wal_old.display()))?;
        }
        std::fs::rename(wal, wal_old)
            .with_context(|| format!("staging previous WAL {}", wal.display()))?;
    }
    std::fs::rename(temp, db)
        .with_context(|| format!("publishing re-encrypted database {}", db.display()))?;
    let _ = std::fs::remove_file(wal_old);
    let _ = std::fs::remove_file(old);
    Ok(())
}

fn cleanup_temp_sidecars(temp: &Path) {
    for suffix in [".wal", ".coord"] {
        let path = sidecar(temp, suffix);
        let _ = std::fs::remove_file(path);
    }
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn hex_to_bytes(value: &str) -> Result<Vec<u8>> {
    let compact = value.trim();
    if !compact.len().is_multiple_of(2) {
        return Err(anyhow!("key hex must have an even number of digits"));
    }
    let mut bytes = Vec::with_capacity(compact.len() / 2);
    for chunk in compact.as_bytes().as_chunks::<2>().0 {
        let text = std::str::from_utf8(chunk).map_err(|_| anyhow!("key hex must be ASCII"))?;
        bytes.push(
            u8::from_str_radix(text, 16).map_err(|_| anyhow!("key hex contains non-hex digits"))?,
        );
    }
    Ok(bytes)
}
