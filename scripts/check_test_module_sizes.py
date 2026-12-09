#!/usr/bin/env python3
"""Fail when a Rust test module grows beyond the maintainable size limit."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
LIMIT = 2000
TARGETS = [
    REPO_ROOT / "crates/decentdb/src/db/tests",
    REPO_ROOT / "crates/decentdb/src/exec/tests",
    REPO_ROOT / "crates/decentdb/src/db/tests.rs",
    REPO_ROOT / "crates/decentdb/src/exec/tests.rs",
]


def rust_files() -> list[Path]:
    files: list[Path] = []
    for target in TARGETS:
        if target.is_dir():
            files.extend(target.rglob("*.rs"))
        elif target.is_file():
            files.append(target)
    return sorted(files)


def main() -> int:
    failures = []
    for path in rust_files():
        lines = sum(1 for _ in path.read_text(encoding="utf-8", errors="replace").splitlines())
        if lines > LIMIT:
            failures.append((path, lines))
    if failures:
        for path, lines in failures:
            print(f"{path.relative_to(REPO_ROOT)} has {lines} lines (limit {LIMIT})")
        return 1
    print(f"test module size check ok ({len(rust_files())} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
