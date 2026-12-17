# ADR 0241: Write-Path Scope for the Python Benchmark — Adopt the Page-Native Redo-WAL Program, Retire ADR 0136

**Date:** 2026-12-17
**Status:** Accepted (2026-12-17, after Hamstik DDB-147 evidence verification)

## Context

The final validated Round 5 benchmark (commit `6bbaabd`) is 45 wins / 18 losses,
with two near-tie metrics treated as ties. Real remaining write-path losses are:

| metric | baseline ratio | final ratio |
|---|---:|---:|
| complex.update_p50_ms | 5.466 | 2.971 |
| complex.update_p95_ms | 10.479 | 14.282 |
| complex.delete_p50_ms | 1.841 | 1.619 |
| complex.delete_p95_ms | 1.688 | 1.775 |
| movie.movie_delete_cascade_s | 4.306 | 1.044 |

Other durable-write losses (`catalog_insert_s`, `orders_insert_rps`, bulk
update/delete, INSERT/UPDATE RETURNING, checkpoint) have mixed execution and
sync causes and are covered by the DDB-138/DDB-147 write-path program and
existing Proposed ADRs 0196-0199.

### The update-p95 ratio did not regress because of a mission change

The `complex.update_p95_ms` ratio moved from 10.5x at baseline to 14.3x at the
end, but DecentDB's absolute median improved:

| benchmark point | DecentDB update p95 | SQLite update p95 | ratio |
|---|---:|---:|---:|
| baseline (Iteration 0) | 0.205801 ms | 0.01964 ms | 10.479 |
| clean-base (rerun, no complex-engine change) | 0.200991 ms | 0.01620 ms | 12.416 |
| fts-index (Iteration 5) | 0.186070 ms | 0.01348 ms | 14.065 |
| final-round5e | 0.144101 ms | 0.01009 ms | 14.282 |

DecentDB's absolute update p95 improved by about 30%; SQLite's independently
measured denominator improved by about 49%. The clean-base rerun already moved
the ratio to 12.4x without a complex-workload code change, and the first
sustained ~14x tag (`fts-index`) changed only full-text/ANALYZE/CREATE-INDEX
paths, which do not participate in complex updates or SQLite's updates. No
mission code change caused a DecentDB update-path regression. The only
update-specific experiment was Iteration 27's early paged promotion, which
reduced DecentDB p95 to approximately 0.0269 ms but regressed update p50 and was
reverted; it is not in the final code.

The real remaining absolute gap is DecentDB update p95 ~0.144 ms versus
SQLite's ~0.010 ms. The current resident first-write COW deep clone is the
identified cause (ADR 0136's evidence; Iteration 27's p95 behavior).

### The architecture has moved on

The repository's newer refs/tag v3.1.1 contain Proposed ADR 0239, "Page-Native
Clustered Tables and Redo WAL", tracked by DDB-147 (in progress). ADR 0239
replaces the chunk-manifest row storage with clustered table B+trees and a
physical redo WAL, and makes commits, update/delete, checkpoint and close
proportional to touched pages/rows. It explicitly evaluates and rejects the
chunked/retention alternatives:

- keeping chunked tables with larger retention violated the low-memory default
  and still missed the 1.25x target and was reverted;
- a row-id locator-only path did not close point/commit because rows still live
  in chunks;
- columnar tables do not solve point/commit/checkpoint/close.

DDB-147 says not to proceed with a second representation if the page-native
prototype cannot demonstrate the result. DDB-138's write-path targets depend on
DDB-147.

### Hamstik evidence verified (2026-12-17)

I re-read DDB-147's description and all eight comments in Hamstik on 2026-12-17.
The following evidence supports retiring ADR 0136 and the early
paged-promotion/retention workarounds for this mission:

- **DDB-147 description (status in_progress, updated 2026-12-15):** required work
  #2 says to "Replace chunk/manifest rows with a clustered B+tree keyed by a
  stable internal row identifier"; #8 requires removing the old hot path after
  migration "so there are not two performance implementations"; #9 says "Do
  not proceed with a second representation if the prototype cannot demonstrate
  the result." This directly supersedes implementing ADR 0136's chunked rows
  alongside the page-native format.
- **DDB-147 comment, 2026-12-15T16:43:47Z:** "read-hot retention across writes
  improved 100k single commit/update/delete but violated the low-memory default
  and the 'point miss without materialization' contract, so it was reverted.
  The ADR records why locator-only and retention-only approaches did not close
  the point/commit/close gaps." This is the Hamstik record for rejecting the
  retention/early-paged-promotion class of workaround.
- **DDB-147 comment, 2026-12-15T15:12:54Z:** the persistent locator measurements
  showed effectively no hidden gain for 500 point lookups and slower single-row
  commits, and concluded that "the page-native per-row table layout and the
  native Python hot path are still required before enabling it by default."
- **ADR 0239 context** records the same retention experiment and the rejection
  of chunked tables plus locator-only/retention-only alternatives.

No DDB-147 comment explicitly names ADR 0136, but its required work and
acceptance criteria remove the chunk/manifest direction and forbid a second
representation. Separately, bench_complex Iteration 27's early paged promotion
was reverted in the mission ledger because it regressed update p50; it is not in
the final code. ADR 0241 therefore records the scope decision to retire ADR 0136
for this mission and defer write-path work to ADR 0239/DDB-147.

## Decision

For the bench_complex mission, **adopt the existing page-native/redo-WAL
program and retire the competing chunked-row direction**:

1. Do not implement ADR 0136's chunked resident rows, a transaction-local
   overlay, early paged promotion, retained paged row sources, or any other
   second COW representation as a bench_complex-specific path. The design
   authority is ADR 0239; implementation is tracked by DDB-147.
2. Treat Proposed ADR 0136 as superseded for this scope once ADR 0239 is
   accepted. It should not be implemented as a parallel optimization.
3. Add the bench_complex update/delete/cascade scenarios as additional
   acceptance evidence alongside the 1M-row reporter fixtures in DDB-138/
   DDB-147. The page-native prototype gates remain in force before migration is
   enabled by default.
4. Keep the update-p95 attribution above in the record: the ratio shift is a
   SQLite-denominator/p95-noise artifact, not a regression to fix in isolation.
   The absolute write gap is real and is addressed by the page-native path.
5. No new file format, WAL format, or C ABI is authorized by this ADR beyond the
   format-v17/redo-WAL work in ADR 0239. ADR 0131 migration obligations remain.

## Review recommendation

Advance ADR 0239 and DDB-147 rather than implementing a new chunked-COW design.
If the reviewers want an interim benchmark-specific write optimization, it must
be a separate decision with its own evidence and must not become a second
permanent representation or change the low-memory/durability defaults.

## Alternatives considered

1. **Implement ADR 0136 chunked resident rows now.** Rejected: conflicts with
   the approved page-native/redo-WAL plan, duplicates storage representations,
   and does not satisfy the full update/delete/commit/checkpoint/close targets.
2. **Early paged promotion plus retained sources.** Rejected by the DDB-147
   evidence: p50 regressed, low-memory defaults were violated, and the target
   was not reached.
3. **Transaction-local row delta overlay.** ADR 0136 rejected it as an initial
   direction because reads, foreign keys, triggers, savepoints and rollback
   would all need to understand it; no second overlay path should be added
   before the storage foundation.
4. **Tune caches or WAL sync modes.** Does not address the chunk/manifest
   representation and conflicts with durability defaults.

## Consequences

- The resident COW and durable-write metrics remain losses until DDB-147 lands.
  That is the expected dependency, not a bench_complex-specific workaround.
- The repository avoids two competing write representations and formally
  retires the older chunked-row proposal for this mission.
- No new on-disk or C ABI change is introduced by this ADR. ADR 0239 owns the
  page layout, redo WAL, reader epochs, format version and migration.

## Validation required for implementation

- All DDB-147 prototype and acceptance gates, including point hit/miss,
  indexed range, index build, 30-row update/delete, single commit, checkpoint
  and close on the 1M fixture under Full sync and required coordination.
- Crash/recovery, snapshot-reader, checkpoint, writer-kill and migration tests.
- The 3-run frozen bench_complex run with equivalence `ok`; compare the
  update/delete/cascade metrics alongside the 1M fixtures.
- Full `python scripts/do-pre-commit-checks.py --mode paranoid` with zero skips.

## Open questions for review

- Should the bench_complex scenarios live in DDB-138, DDB-147 or DDB-137 so
  they are not lost while the page-native work proceeds?
- How should this branch be reconciled with the newer refs containing
  ADR 0237-0239 and DDB-147? Rebasing/merging is outside this ADR.
- Should ADR 0136 be marked Rejected/Superseded formally once ADR 0239 is
  accepted, or left Proposed as historical context?

## References

- ADR 0136 (chunked row storage), ADR 0134, ADR 0143, ADR 0145, ADR 0195,
  ADR 0196, ADR 0199, ADR 0238 (order-preserving composite index keys),
  ADR 0239 (page-native clustered tables and redo WAL), ADR 0237.
- DDB-138, DDB-147, DDB-137, DDB-139.
- Commit `6bbaabd`; `.tmp/perf-iterate/final-report.md`;
  `.tmp/perf-iterate/ledger.md`.

## Numbering note

This branch's latest committed ADR is 0236. ADRs 0237-0239 are already used by
in-flight/newer work in the repository, so this draft uses 0241 to avoid a
future merge collision.
