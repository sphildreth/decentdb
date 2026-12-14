# ADR 0232: Staged TDE Key Rotation and Key Management

**Date:** 2026-12-09
**Status:** Accepted

## Context

TDE v2 (ADR 0228) provides authenticated encryption and HKDF/Argon2id key
derivation, but deployments also need to add encryption, rotate keys, decrypt,
and recover safely. A naive in-place rewrite would risk losing committed data
and would make interruption unrecoverable.

## Decision

### Rotation primitive

- Add `Db::save_as_with_config(dest, target_config)`: the source is
  checkpointed, pages are read through the source VFS (decrypting when needed)
  and written through a destination VFS configured with the target encryption
  settings. The source is never mutated.
- The CLI operation is `decentdb rekey`:
  - plaintext → encrypted (`--new-key-hex|--new-key-file|--new-passphrase`);
  - encrypted → rotated key (`--old-*` plus `--new-*`);
  - encrypted → plaintext (`--old-* --to-plaintext`).
- Key material can be passed as hex or read from a file so it does not appear
  in shell history/process arguments. Passphrases use Argon2id v2 parameters.

### Staged/resumable protocol

Deterministic paths:

- staging database: `<db>.rekey.tmp`;
- previous database backup: `<db>.rekey.old`;
- previous WAL backup: `<db>.wal.rekey.old`.

Protocol:

1. If a staging database exists, open it with the new configuration and run
   `PRAGMA integrity_check`. If valid, publish it; otherwise delete it and start
   over.
2. Open the source with the old configuration and write the staging database
   through `save_as_with_config`.
3. Verify the staging database with the new configuration and integrity check.
4. Rename the source database and WAL aside, rename the staging database into
   place, remove the backups, and remove staging sidecars.
5. A crash before/after any rename leaves a recoverable combination: a valid
   staging file is resumed; an incomplete staging file is discarded; a missing
   source with a previous backup is restored.

The source must be quiesced for writers while the final snapshot is taken and
the rename is published. Readers using an already-open handle keep their
snapshot; new handles open the rotated file. The CLI does not claim online
writer cutover.

### Key stores

Recipes, not bundled SDKs, cover Windows DPAPI, macOS Keychain, Linux secret
stores, iOS/Android keychains, and browser CryptoKey/OPFS. The engine and C ABI
accept raw key bytes; platform adapters decrypt/unlock a key and pass it in
memory. Key material is never stored in database pages, WAL, sync journals,
audit rows, or diagnostics.

### Format and compatibility

Key rotation reuses the TDE v2 physical format; it does not change the database
page format or TDE prefix version, so no format bump is required. TDE v1 files
remain readable and can be rotated to v2 in the same operation. Wrong keys and
tampered files fail authentication before publishing.

### Redaction

Errors and the rekey report expose only `old_encrypted`/`new_encrypted`, paths,
and resume status. Key hex/passphrases are never echoed; support bundles,
Doctor, tracing, and structured errors must not include them.

## Consequences

- Rotation temporarily needs free space for a full database copy plus the old
  file/WAL.
- Interrupted rotation is retryable, but a final backup is still recommended
  before starting.
- Browser TDE/key providers remain a DDB-50 follow-up; the browser recipe
  documents the unsupported capability until then.

## Validation

- Encrypt → rotate → decrypt round-trip, wrong old key, valid staged resume,
  and incomplete staged cleanup are covered by CLI tests.
- `save_as_with_config` has a core rotation test.
- Docs cover preconditions, disk space, rollback, key-store recipes, and
  redaction.
