#!/usr/bin/env python3
"""Validate the checked-in ORM/framework certification matrix."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATRIX = ROOT / "bindings" / "orm-certification.json"
CI = ROOT / "scripts" / "do-pre-commit-checks.py"


def main() -> int:
    matrix = json.loads(MATRIX.read_text())
    if matrix.get("schema") != 1:
        print("unsupported ORM certification schema", file=sys.stderr)
        return 1
    ci_text = CI.read_text()
    errors = []
    seen = set()
    for entry in matrix.get("frameworks", []):
        key = (entry.get("language"), entry.get("framework"))
        if key in seen:
            errors.append(f"duplicate framework {key}")
        seen.add(key)
        suite = ROOT / entry["suite"]
        if not suite.exists():
            errors.append(f"{key}: missing suite {entry['suite']}")
        for supporting in entry.get("supporting", []):
            if not (ROOT / supporting).exists():
                errors.append(f"{key}: missing supporting suite {supporting}")
        if entry["ci"] not in ci_text:
            errors.append(f"{key}: CI check {entry['ci']} is not referenced in ci.yml")
        if entry.get("tier") not in {"certified", "experimental"}:
            errors.append(f"{key}: invalid tier {entry.get('tier')}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"ORM certification matrix OK: {len(seen)} frameworks")
    return 0


if __name__ == "__main__":
    sys.exit(main())
