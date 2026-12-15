#!/usr/bin/env python3
"""Evaluate compare_databases.py results against the approved scorecard.

A case is a win only when DecentDB's median is at least 1.25x faster than
SQLite and the 95% bootstrap interval for the matched-pair ratio excludes 1.0.
The gate is intentionally stricter than the harness's "faster" labels: the
benchmark's job is to report, the gate's job is to block a release claim.

This command reads a results.json produced by compare_databases.py. It does
not run benchmarks or modify them.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
from collections import defaultdict
from pathlib import Path

# Every case in the reporter's standard profile. Do not remove a case because
# it is slow. New scorecard cases should be added here as they are measured.
SCORECARD_CASES = (
    "create and configure",
    "bulk insert",
    "build B-tree",
    "point hit",
    "point miss",
    "indexed range",
    "full aggregate",
    "join and group",
    "window",
    "JSON filter",
    "substring scan",
    "single commit",
    "update batch",
    "delete batch",
    "checkpoint",
    "close",
    "reopen and configure",
    "fulltext",
    "build fulltext",
    "trigram",
    "build trigram",
    "NumPy ingest",
    "NumPy fetch",
    "readers + writer",
    "competing writers",
)

MIN_RATIO = 1.25
MIN_TRIALS = 9
BOOTSTRAP_SAMPLES = 5000


def paired_ratios(report: dict, case: str) -> list[float]:
    """Return SQLite/DecentDB latency ratios for matched trial numbers."""
    by_trial: dict[tuple[int, str], float] = {}
    for sample in report.get("samples", ()):
        if sample.get("case") != case:
            continue
        key = (int(sample["trial"]), str(sample["engine"]))
        if key in by_trial:
            raise ValueError(f"duplicate sample for {case!r}, trial {key[0]}, {key[1]}")
        by_trial[key] = float(sample["ns"])
    trials = sorted({trial for trial, _ in by_trial})
    ratios = []
    for trial in trials:
        sqlite_ns = by_trial.get((trial, "sqlite"))
        decent_ns = by_trial.get((trial, "decentdb"))
        if sqlite_ns is None or decent_ns is None:
            raise ValueError(f"unpaired trial {trial} for {case!r}")
        if decent_ns <= 0:
            raise ValueError(f"non-positive DecentDB time for {case!r}")
        ratios.append(sqlite_ns / decent_ns)
    return ratios


def bootstrap_interval(values: list[float], seed: int = 42) -> tuple[float, float]:
    """Percentile bootstrap for the median of paired ratios."""
    if not values:
        raise ValueError("bootstrap needs at least one ratio")
    if len(values) == 1:
        return values[0], values[0]
    rng = random.Random(seed)
    medians = []
    for _ in range(BOOTSTRAP_SAMPLES):
        sample = [values[rng.randrange(len(values))] for _ in values]
        medians.append(statistics.median(sample))
    medians.sort()
    lo_index = int(0.025 * (len(medians) - 1))
    hi_index = int(0.975 * (len(medians) - 1))
    return medians[lo_index], medians[hi_index]


def evaluate(
    report: dict,
    *,
    min_ratio: float = MIN_RATIO,
    min_trials: int = MIN_TRIALS,
    min_rows: int = 1_000_000,
    cases: tuple[str, ...] = SCORECARD_CASES,
    enforce_profile: bool = True,
) -> dict:
    """Return a structured verdict and a list of failures."""
    failures: list[str] = []
    config = report.get("config", {})
    if enforce_profile:
        if config.get("profile") not in {"standard", "large"}:
            failures.append(
                f"profile is {config.get('profile')!r}; the scorecard requires standard or large"
            )
        if int(config.get("rows", 0)) < min_rows:
            failures.append(
                f"{config.get('rows')} rows is below the {min_rows}-row scorecard fixture"
            )
    if int(config.get("repeats", 0)) < min_trials:
        failures.append(
            f"{config.get('repeats')} paired trials; the scorecard requires at least {min_trials}"
        )
    if report.get("errors"):
        failures.append(f"{len(report['errors'])} harness error(s) recorded")

    summary = report.get("summary", {})
    rows = []
    for case in cases:
        entry = summary.get(case)
        if not entry:
            failures.append(f"missing scorecard case: {case!r}")
            continue
        ratio = entry.get("ratio")
        if ratio is None:
            failures.append(f"no complete SQLite/DecentDB ratio for {case!r}")
            rows.append({"case": case, "ratio": None, "verdict": "incomplete"})
            continue
        try:
            ratios = paired_ratios(report, case)
        except ValueError as exc:
            failures.append(str(exc))
            ratios = []
        lo, hi = bootstrap_interval(ratios) if ratios else (None, None)
        ok = float(ratio) >= min_ratio and lo is not None and lo > 1.0
        if not ok:
            failures.append(
                f"{case}: median ratio {float(ratio):.3f}x, 95% CI "
                f"{lo:.3f}-{hi:.3f}x; need median >= {min_ratio:.2f}x and CI > 1.0"
            )
        rows.append(
            {
                "case": case,
                "ratio": float(ratio),
                "ci_low": lo,
                "ci_high": hi,
                "verdict": "win" if ok else "not a win",
            }
        )

    rows.sort(key=lambda row: (row["ratio"] is None, row["ratio"] if row["ratio"] is not None else 0))
    return {
        "ok": not failures,
        "failures": failures,
        "rows": rows,
        "config": {
            "profile": config.get("profile"),
            "rows": config.get("rows"),
            "repeats": config.get("repeats"),
        },
    }


def print_verdict(verdict: dict) -> None:
    rows = verdict["rows"]
    if rows:
        print(f"{'case':32} {'ratio':>9} {'95% CI':>17}  verdict")
        print("-" * 78)
        for row in rows:
            if row["ratio"] is None:
                print(f"{row['case']:32} {'-':>9} {'-':>17}  {row['verdict']}")
                continue
            ci = (
                f"{row['ci_low']:.3f}-{row['ci_high']:.3f}"
                if row["ci_low"] is not None
                else "-"
            )
            print(
                f"{row['case']:32} {row['ratio']:8.3f}x {ci:>17}  {row['verdict']}"
            )
    print()
    if verdict["ok"]:
        print("PASS: every scorecard case is a win at this threshold.")
    else:
        print(f"FAIL: {len(verdict['failures'])} scorecard failure(s).")
        for failure in verdict["failures"]:
            print(f"  - {failure}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path, help="results.json from compare_databases.py")
    parser.add_argument("--min-ratio", type=float, default=MIN_RATIO)
    parser.add_argument("--min-trials", type=int, default=MIN_TRIALS)
    parser.add_argument("--min-rows", type=int, default=1_000_000)
    parser.add_argument(
        "--allow-any-profile",
        action="store_true",
        help="Skip the standard/large profile and 1M-row checks (for triage only)",
    )
    parser.add_argument("--json", action="store_true", help="Emit the verdict as JSON")
    args = parser.parse_args(argv)

    try:
        report = json.loads(args.report.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        print(f"cannot read {args.report}: {exc}", file=sys.stderr)
        return 2
    verdict = evaluate(
        report,
        min_ratio=args.min_ratio,
        min_trials=args.min_trials,
        min_rows=args.min_rows,
        enforce_profile=not args.allow_any_profile,
    )
    if args.json:
        print(json.dumps(verdict, indent=2, sort_keys=True))
    else:
        print_verdict(verdict)
    return 0 if verdict["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
