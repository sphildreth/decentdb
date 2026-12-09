# ADR 0228: Authenticated TDE v2

**Date:** 2026-12-09
**Status:** Accepted

## Context

ADR 0174 introduced transparent local-file encryption with raw ChaCha20 stream
cipher, `SHA-256(label || key)` key derivation, deterministic file nonces, and a
plaintext SHA-256 key verifier. The docs correctly describe confidentiality but
not tamper detection; the verifier is an offline guessing oracle. DDB-16 requires
authenticated encryption, a standard KDF, explicit threat-model boundaries, and
a readable/migratable v1 format.

## Threat model

In scope:

- Confidentiality of database, WAL, coordination, and sync-journal files at rest.
- Detection of ciphertext bit flips, block swaps, truncation within a file,
  and page/block splices between files.
- Wrong-key detection without a plaintext verifier.
- Rollback to an older *valid* file: **out of scope** for the encryption layer;
  callers must use external monotonic state or authenticated backup manifests.

Out of scope:

- A compromised running process, key extraction from memory, or traffic analysis.
- Hiding file sizes, access patterns, or the existence of a database.
- Post-compromise re-encryption.

## Format

- New files use magic `DDBTDE2\0`, TDE prefix version 2.
- Prefix (plaintext): magic, version, algorithm id, KDF id, salt (32 bytes),
  random file nonce (24 bytes), KDF parameters, plaintext length (u64), reserved.
- File identity for AAD: file kind + a stable 16-byte file id derived from a
  random per-file id stored in the prefix. AAD = file_id || file_kind || block
  index.
- Cipher: XChaCha20-Poly1305 per fixed 4 KiB plaintext block. The last block is
  zero-padded to the fixed size; the prefix records the plaintext length.
- Block physical size = 4 KiB plaintext + 16-byte tag. Random reads/writes
  map plaintext offsets to block indexes; partial writes read/decrypt the block,
  modify, re-encrypt, and write.
- Nonces are per-file random base + block index, never reused within a file.
- Prefix/header itself is authenticated by an initial metadata tag (or a
  dedicated authenticated header block) bound to the same file id.
- Wrong keys and tampering fail authentication; the plaintext verifier is
  removed.

## Key derivation

- Raw high-entropy keys: HKDF-SHA256 with domain separation
  `decentdb tde v2 file key` + file salt + file id.
- Passphrases: Argon2id with versioned parameters stored in the prefix; defaults
  target at least 64 MiB memory and 3 iterations, configurable within documented
  bounds. `DbEncryptionConfig` gains a passphrase constructor distinct from raw
  `from_key_bytes`.

## Compatibility and migration

- v1 (`DDBTDE1`) files remain readable through the legacy stream-cipher path.
- New files default to v2. `decentdb-migrate --tde-key-hex` (and
  `decentdb save-as --key-hex`) migrate v1 to v2 logically, requiring the key;
  they decrypt v1 and write v2 without changing logical pages.
- The database page format version is not bumped by TDE itself; the TDE prefix
  version is an independent on-disk format. The migration parser must still be
  covered by ADR 0131 because it rewrites physical encrypted files.
- WAL/checkpoint behavior must preserve block framing and fail closed on auth
  errors.

## Performance and validation

- Measured release-mode fixture (`tde_performance_measurements`): 5,000-row
  prepared transaction and full scan; encrypted/plain ratios were 1.148x writes
  and 1.426x reads (within the 25% write target, reads faster in this run).
- Tests: bit flip, block swap, truncation, cross-file splice, wrong key,
  passphrase round-trip, WAL reopen, v1 readability, and v1→v2 `save_as`
  migration.
- Internal review checklist:
  - nonce = random 24-byte file nonce XOR block index; no reuse within a file.
  - AAD = file id + file kind + block index; file id is random per file.
  - header tag binds the prefix and plaintext length; wrong key fails before
    block reads.
  - KDF id/parameters are stored in the authenticated prefix; Argon2id defaults
    are 64 MiB / 3 iterations / 1 lane.
  - `decentdb-migrate` opens TDE sources with `--tde-key-hex` and re-encrypts
    to v2 via `save_as`; failure leaves the source untouched.

## Consequences

- On-disk TDE prefix and file layout change; no compatibility break for standard
  unencrypted databases.
- v1 remains readable, but v1 tamper detection remains absent until migrated.
- Failure to authenticate is a hard corruption/error, never plaintext fallback.
