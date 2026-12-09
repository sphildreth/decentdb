# TDE Key Management and Rotation

DecentDB TDE v2 uses authenticated XChaCha20-Poly1305 blocks and HKDF/Argon2id
key derivation. This page covers adding encryption, rotating keys, decrypting,
and keeping key material outside the database.

## Rotate or migrate

```bash
# Plaintext -> encrypted
decentdb rekey --db app.ddb --new-key-file new.key

# Encrypted -> new key
decentdb rekey --db app.ddb --old-key-file old.key --new-key-file new.key

# Encrypted -> plaintext
decentdb rekey --db app.ddb --old-key-file old.key --to-plaintext
```

`--new-passphrase`/`--old-passphrase` use Argon2id instead of a raw key.
Prefer key files over `--*-key-hex` so keys do not appear in shell history or
process arguments.

The staged protocol writes `<db>.rekey.tmp`, verifies it with the new key and
`PRAGMA integrity_check`, then renames it into place with the previous database
kept as `.rekey.old` until the swap completes. Re-running the command resumes a
valid staging file, discards an incomplete one, and restores a previous backup
if a crash happened between renames.

## Preconditions

- **Quiesce writers** for the final snapshot/rename. Open readers keep their
  current snapshot; new connections see the rotated file.
- **Take a backup** first: `decentdb backup create --db app.ddb --dir backups \
  --key-hex ...`.
- **Free disk space** for a full copy of the database plus the old file/WAL.
- Verify the new key can open the database before removing the old key from
  your key store.
- If the command fails, the source database is left in place; retry after
  checking the key and free space.

Key rotation reuses the TDE v2 format, so the database page format and TDE
prefix version do not change. TDE v1 files remain readable and are upgraded to
v2 by the same operation.

## Key-store recipes

### Windows DPAPI

```powershell
# Encrypt a key file for the current user
$key = [IO.File]::ReadAllBytes("raw.key")
$protected = [Security.Cryptography.ProtectedData]::Protect(
  $key, $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
[IO.File]::WriteAllBytes("app.key.dpapi", $protected)

# Decrypt to a short-lived file, rotate, then remove it
$protected = [IO.File]::ReadAllBytes("app.key.dpapi")
$key = [Security.Cryptography.ProtectedData]::Unprotect(
  $protected, $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
[IO.File]::WriteAllBytes("app.key.tmp", $key)
decentdb rekey --db app.ddb --old-key-file app.key.tmp --new-key-file new.key
Remove-Item app.key.tmp
```

Use `LocalMachine` scope only when the service account boundary is acceptable.

### macOS Keychain

```bash
security add-generic-password -a decentdb -s app-tde -w "$(xxd -p -c 64 raw.key)" -U
security find-generic-password -a decentdb -s app-tde -w | xxd -r -p > app.key.tmp
decentdb rekey --db app.ddb --old-key-file app.key.tmp --new-key-file new.key
rm app.key.tmp
```

The Keychain access prompt is the authorization boundary; do not store the key
in a world-readable file.

### Linux secret stores

```bash
secret-tool store --label='DecentDB app key' service decentdb account app-tde < raw.key
secret-tool lookup service decentdb account app-tde | xxd -r -p > app.key.tmp
decentdb rekey --db app.ddb --old-key-file app.key.tmp --new-key-file new.key
rm app.key.tmp
```

Equivalent adapters exist for GNOME Keyring, KWallet, and `pass`; run them under
the application user, not root.

### iOS and Android

Use the platform keychain/Keystore to unlock key bytes in memory and pass them
to `DbEncryptionConfig::from_key_bytes` (Rust) or the C ABI open options. Do not
write the key to app documents or SQLite/shared preferences. The mobile
adapters are documented at the binding layer; losing the keychain entry loses
the database.

### Browser CryptoKey/OPFS

Browser TDE is not enabled yet (DDB-50 follow-up). The browser binding must
report an explicit unsupported capability/error rather than silently writing
plaintext. When enabled, the key must be a non-extractable `CryptoKey` held by
the owner worker and never placed in OPFS, IndexedDB, URLs, or logs. Until then,
apply application-layer encryption before storing sensitive payloads in the
browser database.

## Redaction

Rekey/Doctor/support-bundle output reports only encryption state, paths, and
resume status. It never echoes key hex or passphrases. Treat any tool that does
as a bug.

See ADR 0232 (`design/adr/0232-tde-key-rotation.md`) and ADR 0228.
