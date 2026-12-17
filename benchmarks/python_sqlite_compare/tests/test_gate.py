import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gate import evaluate, paired_ratios  # noqa: E402


def make_report(*, ratio=2.0, repeats=9, rows=1_000_000):
    samples = []
    for trial in range(1, repeats + 1):
        samples.append(
            {"engine": "sqlite", "trial": trial, "case": "case", "ns": 200 * ratio}
        )
        samples.append(
            {"engine": "decentdb", "trial": trial, "case": "case", "ns": 200}
        )
    return {
        "config": {
            "profile": "standard",
            "rows": rows,
            "repeats": repeats,
        },
        "errors": [],
        "samples": samples,
        "summary": {"case": {"ratio": ratio}},
    }


def test_paired_ratios_are_matched_by_trial():
    report = make_report(ratio=2.0, repeats=3)
    assert paired_ratios(report, "case") == [2.0, 2.0, 2.0]


def test_duplicate_samples_are_rejected():
    report = make_report(repeats=1)
    report["samples"].append(report["samples"][0])
    with pytest.raises(ValueError, match="duplicate sample"):
        paired_ratios(report, "case")


def test_win_requires_margin_and_interval():
    verdict = evaluate(make_report(), cases=("case",))
    assert verdict["ok"]
    assert verdict["rows"][0]["verdict"] == "win"


def test_slower_case_fails():
    verdict = evaluate(make_report(ratio=1.2), cases=("case",))
    assert not verdict["ok"]
    assert any("median ratio" in failure for failure in verdict["failures"])


def test_missing_case_is_not_silently_ignored():
    verdict = evaluate(make_report(), cases=("case", "never measured"))
    assert not verdict["ok"]
    assert any("missing scorecard case" in failure for failure in verdict["failures"])


def test_too_few_trials_fails():
    verdict = evaluate(make_report(repeats=5), cases=("case",))
    assert not verdict["ok"]
    assert any("paired trials" in failure for failure in verdict["failures"])


def test_high_variance_cannot_claim_a_win():
    report = make_report(ratio=1.5, repeats=2)
    report["samples"][0]["ns"] = 100
    report["samples"][2]["ns"] = 1000
    report["summary"]["case"]["ratio"] = 1.5
    verdict = evaluate(report, cases=("case",), min_trials=2)
    assert not verdict["ok"]
    assert any("95% CI" in failure for failure in verdict["failures"])
