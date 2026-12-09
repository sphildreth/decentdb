#!/usr/bin/env python3
"""Fail when generated or oversized artifacts are tracked in git."""

from __future__ import annotations

import fnmatch
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MAX_BYTES = 5 * 1024 * 1024
GENERATED_PATTERNS = (
    "*/TestResults/*",
    "*.coverage",
    "build/bench/*",
    "benchmarks/rust-baseline/results/*",
    ".kilo/*",
    ".kilocode/*",
    "kilo.jsonc",
    "memories/*",
)
ASSET_ALLOWLIST = (
    "assets/*.png",
    "assets/*.svg",
    "docs/assets/*.png",
    "docs/assets/*.svg",
    "docs/assets/**/*.png",
    "docs/assets/**/*.svg",
    "graphics/*.png",
    "graphics/*.svg",
)


def tracked_files() -> list[str]:
    output = subprocess.check_output(
        ["git", "ls-files", "-z"], cwd=REPO_ROOT
    )
    return [path.decode("utf-8") for path in output.split(b"\0") if path]


def matches(path: str, patterns: tuple[str, ...]) -> bool:
    return any(fnmatch.fnmatch(path, pattern) for pattern in patterns)


def main() -> int:
    failures: list[str] = []
    for relative in tracked_files():
        path = REPO_ROOT / relative
        if not path.is_file():
            continue
        size = path.stat().st_size
        if matches(relative, GENERATED_PATTERNS):
            failures.append(f"generated artifact tracked: {relative}")
        elif size > MAX_BYTES and not matches(relative, ASSET_ALLOWLIST):
            failures.append(f"tracked file exceeds 5 MiB: {relative} ({size} bytes)")
    if failures:
        for failure in failures:
            print(failure)
        return 1
    print("tracked artifact check ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
