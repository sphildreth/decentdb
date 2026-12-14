# ADR 0226: Backup Manifests and WAL-Snapshot Restore

**Date:** 2026-12-09
**Status:** Accepted

## Context

`Db::save_as` provides a consistent checkpointed copy, but recovery needs
retained restore points, integrity metadata, and a documented PITR target
model. Incremental page diffs and a WAL archive segmenter are larger changes.

## Decision

- A backup directory contains `manifest.json`, `base.ddb`, and ordered
  `wal-NNNN.ddb.wal` snapshots.
- The base is created with `save_as` (checkpoint + copy). Each incremental
  copies the current WAL sidecar and records its latest LSN, capture time,
  optional marker, byte size, and SHA-256.
- Restore stages the base, copies the selected WAL snapshot, opens the staged
  database to recover it, checkpoints, runs `PRAGMA integrity_check`, and
  atomically renames the result. The destination must not exist.
- Target selection: latest, `wal_lsn <= lsn`, `created_at <= timestamp`, or
  exact marker. Timestamp tolerance is the incremental capture interval.
- TDE files are copied as ciphertext; `encrypted` is recorded in the manifest
  and the caller must supply the key to restore/open.
- `backup retention` removes the oldest incrementals beyond `--keep`, always
  retains the base, and rewrites the manifest atomically.
- This is not a WAL archive/streaming feature: a single incremental contains
  the WAL since the base checkpoint, not page-level deltas.

## Consequences

- No database format bump: backup artifacts are normal database files plus a
  JSON manifest.
- Restore verification catches truncation, hash mismatches, and integrity
  failures before publishing.
- Large WALs produce large incrementals; a future WAL segmenter can extend the
  manifest without changing the restore contract.
- C ABI/binding exposure is additive and documented separately.
