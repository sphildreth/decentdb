use std::path::Path;
use std::process::Command;

use decentdb::{Db, DbConfig, DbEncryptionConfig};
use tempfile::TempDir;

const KEY1: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
const KEY2: &str = "1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100";

fn run(args: &[&str]) -> (bool, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_decentdb"))
        .args(args)
        .output()
        .unwrap();
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn hex(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|chunk| u8::from_str_radix(std::str::from_utf8(chunk).unwrap(), 16).unwrap())
        .collect()
}

fn seed(dir: &TempDir) -> String {
    let path = dir.path().join("app.ddb");
    let path = path.to_string_lossy().into_owned();
    let (ok, _, stderr) = run(&[
        "exec",
        "--db",
        &path,
        "--sql",
        "CREATE TABLE t(id INT64 PRIMARY KEY, a TEXT); INSERT INTO t VALUES(1,'x');",
    ]);
    assert!(ok, "{stderr}");
    path
}

#[test]
fn rekey_encrypts_rotates_and_decrypts() {
    let dir = TempDir::new().unwrap();
    let path = seed(&dir);
    let (ok, stdout, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--new-key-hex",
        KEY1,
        "--format",
        "json",
    ]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("\"new_encrypted\":true"), "{stdout}");
    let (ok, _, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--old-key-hex",
        KEY1,
        "--new-key-hex",
        KEY2,
    ]);
    assert!(ok, "{stderr}");
    let (ok, _, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--old-key-hex",
        KEY2,
        "--to-plaintext",
    ]);
    assert!(ok, "{stderr}");
    let (ok, stdout, stderr) = run(&["exec", "--db", &path, "--sql", "SELECT a FROM t"]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("\"x\""), "{stdout}");
}

#[test]
fn rekey_wrong_key_fails_and_does_not_leak_key_material() {
    let dir = TempDir::new().unwrap();
    let path = seed(&dir);
    assert!(run(&["rekey", "--db", &path, "--new-key-hex", KEY1]).0);
    let (ok, _, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--old-key-hex",
        KEY2,
        "--new-key-hex",
        KEY2,
    ]);
    assert!(!ok);
    assert!(!stderr.contains(KEY1) && !stderr.contains(KEY2), "{stderr}");
    assert!(
        run(&[
            "rekey",
            "--db",
            &path,
            "--old-key-hex",
            KEY1,
            "--to-plaintext"
        ])
        .0
    );
}

#[test]
fn rekey_resumes_a_valid_staged_copy() {
    let dir = TempDir::new().unwrap();
    let path = seed(&dir);
    assert!(run(&["rekey", "--db", &path, "--new-key-hex", KEY1]).0);
    let temp = format!("{path}.rekey.tmp");
    let new_config = DbConfig {
        encryption: Some(DbEncryptionConfig::from_key_bytes(hex(KEY2)).unwrap()),
        ..DbConfig::default()
    };
    let source = Db::open(
        Path::new(&path),
        DbConfig {
            encryption: Some(DbEncryptionConfig::from_key_bytes(hex(KEY1)).unwrap()),
            ..DbConfig::default()
        },
    )
    .unwrap();
    source
        .save_as_with_config(Path::new(&temp), &new_config)
        .unwrap();
    drop(source);
    let (ok, stdout, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--old-key-hex",
        KEY1,
        "--new-key-hex",
        KEY2,
        "--format",
        "json",
    ]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("\"resumed\":true"), "{stdout}");
    assert!(
        run(&[
            "rekey",
            "--db",
            &path,
            "--old-key-hex",
            KEY2,
            "--to-plaintext"
        ])
        .0
    );
}

#[test]
fn rekey_discards_an_incomplete_staged_copy() {
    let dir = TempDir::new().unwrap();
    let path = seed(&dir);
    assert!(run(&["rekey", "--db", &path, "--new-key-hex", KEY1]).0);
    std::fs::write(format!("{path}.rekey.tmp"), b"partial").unwrap();
    let (ok, _, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--old-key-hex",
        KEY1,
        "--new-key-hex",
        KEY2,
    ]);
    assert!(ok, "{stderr}");
    assert!(
        run(&[
            "rekey",
            "--db",
            &path,
            "--old-key-hex",
            KEY2,
            "--to-plaintext"
        ])
        .0
    );
}

#[test]
fn rekey_accepts_key_files_instead_of_argv() {
    let dir = TempDir::new().unwrap();
    let path = seed(&dir);
    let key_file = dir.path().join("new.key");
    std::fs::write(&key_file, KEY1).unwrap();
    let key_file = key_file.to_string_lossy().into_owned();
    let (ok, _, stderr) = run(&["rekey", "--db", &path, "--new-key-file", &key_file]);
    assert!(ok, "{stderr}");
    let (ok, _, stderr) = run(&[
        "rekey",
        "--db",
        &path,
        "--old-key-file",
        &key_file,
        "--to-plaintext",
    ]);
    assert!(ok, "{stderr}");
    assert!(run(&["exec", "--db", &path, "--sql", "SELECT a FROM t"]).0);
}
