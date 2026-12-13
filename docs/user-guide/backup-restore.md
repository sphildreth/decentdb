# Backup and Point-in-Time Restore

!!! note "Unreleased"
    This feature is on `main` and is not part of the latest published 3.0.0
    release; it will ship in the next release.

`decentdb backup` creates a consistent base copy plus retained WAL snapshots
and restores to the latest, a marker, an LSN, or a timestamp. Backup files are
ordinary DecentDB database files plus JSON manifests; restore verifies every
hash and runs `PRAGMA integrity_check` before publishing the destination.

## Create and increment

```bash
# Consistent base (checkpoints the source, then copies it)
decentdb backup create --db app.ddb --dir backups

# Capture the WAL after subsequent writes
decentdb backup incremental --db app.ddb --dir backups --marker before-upgrade

# Inspect and verify
decentdb backup list --dir backups --format json
decentdb backup verify --dir backups

# Keep only the newest 3 incremental restore points
decentdb backup retention --dir backups --keep 3
```

Each incremental copies the current WAL sidecar, which contains changes since
the base checkpoint. Incrementals are therefore bounded by WAL size, not by the
full database size. The manifest stores sizes, SHA-256 hashes, timestamps,
WAL LSNs, optional markers, and encryption metadata.

## Restore

```bash
decentdb backup restore --dir backups --dest restored.ddb --to latest
decentdb backup restore --dir backups --dest restored.ddb --to marker:before-upgrade
decentdb backup restore --dir backups --dest restored.ddb --to lsn:3208
decentdb backup restore --dir backups --dest restored.ddb --to timestamp:1765000000000000
```

Restore copies the base to a staging file, recovers the selected WAL snapshot,
checkpoints it, verifies `PRAGMA integrity_check`, then atomically renames the
result into place. The destination must not already exist. Timestamp restore
chooses the newest retained snapshot at or before the requested microsecond;
the tolerance is the interval between incremental captures. LSN restore chooses
the newest snapshot with `wal_lsn <= requested`.

## Encrypted databases

Backup copies encrypted physical files without decrypting them. The manifest
records `encrypted: true`. Restore and open require the same key:

```bash
decentdb backup create --db secrets.ddb --dir backups --key-hex "$DDB_KEY_HEX"
decentdb backup restore --dir backups --dest restored.ddb --key-hex "$DDB_KEY_HEX"
```

A missing or wrong key is rejected while opening the staged restore, before the
destination is published.

## Integrity and retention

`backup verify` re-hashes every base/incremental file and checks the manifest
format. Truncation, corruption, or a missing piece fails verification. Retention
removes the oldest incrementals beyond `--keep`, always retains the base, and
rewrites the manifest atomically. It never deletes the last viable restore
point.

With `--db`, retention also prunes named snapshots, non-`main` branches, and
(optionally) the sync journal through an explicit sequence. The sync prune keeps
using `sync_prune_journal_through`'s existing peer/shape safety checks, so it
cannot delete the last viable restore record. Backups are not a replacement for
WAL streaming replication. For conversion/import workflows, use
[Decent Bench](https://github.com/sphildreth/decent-bench).

## Current limits

- Incrementals are WAL-sidecar snapshots, not page-level deltas. A long-running
  writer with a large WAL produces a correspondingly large incremental.
- Restore targets are the retained capture points. Continuous timestamp/LSN
  restore within an unarchived WAL requires a future WAL-archive segmenter.
- Without `--db`, retention applies to backup incrementals only. Supplying
  `--db` composes snapshot/branch/sync pruning; each underlying operation keeps
  its own last-restore-point guard.
