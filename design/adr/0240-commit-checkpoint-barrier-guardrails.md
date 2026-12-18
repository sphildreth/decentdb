# ADR 0240: Commit and Checkpoint Barrier Guardrails Under the Page-Native Write Path

**Date:** 2026-12-17
**Status:** Accepted (guardrail/scope document; 2026-12-17)

## Context

The final validated Round 5 benchmark on branch `sph.2026-12-16.01` (commit
`6bbaabd`) is 45 wins / 18 losses, with two near-tie metrics treated as ties.
Thirteen remaining losses are durable-write or checkpoint families:

- complex `update_p50_ms`, `update_p95_ms`, `delete_p50_ms`, `delete_p95_ms`,
  `catalog_insert_s`, `orders_insert_rps`;
- movie `movie_checkpoint_s`, `movie_delete_cascade_s`;
- showdown `showdown_checkpoint_s`, `showdown_bulk_delete_s`,
  `showdown_bulk_update_s`, `showdown_insert_returning_s`,
  `showdown_update_returning_s`.

Those metrics have mixed root causes: resident COW and DDL/executor work,
foreign-key cascade, full-text index maintenance, and durability barriers. The
repository already has a broader, in-progress write-path program that this
branch predates:

- Proposed ADR 0239 (`0239-page-native-clustered-tables-and-redo-wal.md`)
  replaces chunked tables and snapshot indexes with page-native clustered
  tables and a physical redo WAL. Its commit path writes redo records and one
  WAL sync; checkpoints materialize only WAL-backed pages; close does not walk
  or rewrite tables. It is tracked by DDB-147.
- Accepted ADR 0237 (`0237-cross-process-writer-serialization-and-mandatory-wal-refresh.md`)
  defines the cross-process writer serialization and mandatory WAL-refresh
  invariant. A redo WAL must preserve that rule.
- DDB-138 requires a phase-level profile of BEGIN, statement, commit
  persistence, WAL append/sync/publication, checkpoint copy-back and close. Its
  acceptance criteria require exactly **one required WAL sync** for every
  successful commit under `WalSyncMode::Full`, unchanged durability, and
  zero-skip full pre-commit validation. DDB-147's acceptance criteria likewise
  require one required WAL sync and bounded checkpoint copy-back.

A controlled 500-update transaction in `WalSyncMode::Full` under `strace`
showed one `fdatasync` on the WAL file (approximately 3.0 ms) before `COMMIT`
returned. An earlier unisolated observation of two `fdatasync` calls in a
benchmark commit was not reproduced with an isolated commit and likely included
close or checkpoint-tail activity. The one-required-sync contract is the
target; the two-sync note must not be used as evidence to add or remove
barriers.

## Decision

This ADR is a **guardrail and scope decision**, not a new storage or WAL design.
The design authority remains Proposed ADR 0239 and the DDB-147 program; the
cross-process invariant remains ADR 0237. For the bench_complex work:

1. **Do not create a separate bench_complex commit/checkpoint implementation.**
   Any write-path or checkpoint work must align with ADR 0239/DDB-147 and
   ADR 0237. This branch must not add a second representation or a benchmark-only
   barrier path.

2. **Preserve the Full-sync contract.** `WalSyncMode::Full` remains the default.
   A successful commit requires exactly one required WAL sync; do not weaken
   it, and do not add a second required sync. Cross-process writers must
   continue to refresh and serialize per ADR 0237. Any perceived redundant sync
   must be identified with a barrier inventory and a crash-recovery proof
   before it is changed.

3. **Preserve checkpoint ordering and bounded copy-back.** Main-database pages
   must be durable before WAL reset/truncation. Use the ADR 0209/0210 ordering
   rules and the ADR 0239 page-native checkpoint direction; copy only
   WAL-backed pages in bounded batches. Do not return from a truncating
   checkpoint with an un-synced reset tail.

4. **No durability relaxation to win a metric.** Do not default to
   `AsyncCommit`/`Normal`, do not remove a required `fdatasync`, and do not
   change benchmark options or profiles. Strict group commit remains opt-in and
   is not a general fix for the single-connection benchmark; any extension to
   ordinary connections requires a separate caller-visible contract. If a
   durable-default metric cannot be won without weakening the contract, record
   it as a loss or pursue a separate opt-in relaxation ADR.

5. **Keep execution work separate.** The update/delete and COW execution side
   is governed by ADR 0239/DDB-147 and the scope decision in ADR 0241. This ADR
   does not authorize resurrecting ADR 0136 chunked rows, early paged promotion,
   retained paged sources, or any other second representation.

6. **No new format or WAL change here.** ADR 0239 already owns the format-v17
   page format, redo WAL, reader epochs and migration; any change beyond this
   guardrail must go through that ADR and ADR 0131 migration requirements.

## Review recommendation

Review and advance ADR 0239 + DDB-147 as the primary write-path plan. Use this
ADR only to keep the bench_complex mission from proposing a competing
commit/checkpoint implementation or weakening the one-required-sync contract.
No code should be written under this ADR until the lead plan is accepted.

## Alternatives considered

1. **Remove the commit or checkpoint-tail sync to close benchmark gaps.**
   Rejected: loses acknowledged durability and conflicts with DDB-138/DDB-147
   acceptance criteria.
2. **Default to async/normal sync or a benchmark-only profile.** Rejected:
   outside the approved performance plan and task ground rules.
3. **Build a separate chunk/paged write path for bench_complex.** Rejected:
   ADR 0239/DDB-147 explicitly reject a second representation when the
   page-native prototype must first prove the result.
4. **Group-commit the sequential benchmark transactions.** Not useful: the
   benchmark has one commit per transaction; group commit requires concurrent
   commits and an explicit contract.

## Consequences

- The 13 durable metrics remain losses until the page-native redo-WAL program
  lands. This is expected under the approved plan; it is not grounds for a
  bench_complex-specific shortcut.
- The mission avoids duplicating or conflicting with ADR 0237/0239, DDB-138
  and DDB-147.
- No file-format, WAL-format, durability-default or C ABI change is introduced
  by this ADR.

## Validation required for any future implementation

- The DDB-138 phase-level profile and DDB-147 prototype gates must pass first.
- Barrier inventory and `strace`/VFS evidence; exactly one required WAL sync
  per Full commit; no new required sync without a separate decision.
- Crash/fault-injection and recovery tests, cross-process writer tests, and
  checkpoint truncation crash tests.
- Full `python scripts/do-pre-commit-checks.py --mode paranoid` plus the 3-run
  frozen benchmark with equivalence `ok`.

## Open questions for review

- Should the bench_complex write metrics be added explicitly as acceptance
  scenarios in DDB-138/DDB-147 alongside the 1M-row reporter fixtures?
- How should this older branch be reconciled with the newer refs/tag containing
  ADR 0237-0239 and DDB-147? Merging or rebasing is outside this ADR.
- Does the user want a separate opt-in relaxed-durability profile? It would be
  its own ADR and would not change the durable-default benchmark.

## References

- ADR 0237, ADR 0239 (present in the repository's newer refs/tag v3.1.1;
  not present in this branch's `design/adr` directory), DDB-138, DDB-147,
  DDB-137, DDB-139.
- ADR 0037, ADR 0135, ADR 0162, ADR 0184, ADR 0209, ADR 0210.
- ADR 0241 (write-path scope decision for this mission).
- Commit `6bbaabd`; `.tmp/perf-iterate/final-report.md`;
  `.tmp/perf-iterate/ledger.md`; controlled sync probes under `.tmp/perf-iterate/`.

## Numbering note

This branch's latest committed ADR is 0236. ADRs 0237-0239 are already used by
in-flight/newer work in the repository (cross-process writer serialization,
order-preserving composite index keys, and page-native clustered tables/redo
WAL). This draft uses 0240 to avoid a future merge collision.
