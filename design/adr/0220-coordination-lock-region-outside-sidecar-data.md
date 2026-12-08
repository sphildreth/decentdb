# ADR 0220: Coordination Lock Region Outside Sidecar Data

**Date:** 2026-12-08
**Status:** Accepted

## Context

The coordination sidecar stores a 256-byte header followed by 64 reader-slot
records of 128 bytes each. ADR 0208 placed coordination lock bytes 0-3 inside
the header and reader-slot ownership locks at byte 4096, which overlaps slot
payload bytes.

POSIX record locks are advisory: a write that overlaps a held lock still
succeeds. Windows `LockFileEx` locks are mandatory. When a reader holds a
shared admission or slot lock, a writer publishing the header or clearing slots
can fail with `ERROR_LOCK_VIOLATION`. The Windows shared-WAL churn test exposed
this as `I/O error: write coordination file at ...`.

## Decision

Move the complete coordination lock namespace after the header and reader-slot
payloads:

```text
header              [0, 256)
reader slots        [256, 8448)
init lock           byte 8448
writer lock         byte 8449
metadata lock       byte 8450
admission lock      byte 8451
reader slot locks   bytes 8452..=8515
sidecar length      8516
```

The sidecar format version becomes 2. An existing version-1 sidecar is rebuilt
on open. The file is extended to the full sidecar length before the
initialization lock is acquired, so resizing never happens under a Windows
range lock.

Lock acquisition order and the reader-admission protocol from ADR 0208 are
unchanged; only the byte offsets and sidecar length move.

## Consequences

- Header and reader-slot writes never overlap an OS range lock on Windows.
- The sidecar grows by 68 bytes; no database, WAL, or page format changes.
- Version-1 sidecars are rebuilt. A version-1 and version-2 binary must not
  coordinate the same database concurrently; this is an ephemeral coordination
  format, not a persistent database format.
- ADR 0208's lock-byte positions are superseded by this ADR. Its admission,
  ordering, and retention decisions remain in force.
- The Windows shared-WAL churn test is re-enabled as the regression guard.
