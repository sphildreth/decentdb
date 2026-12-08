#!/usr/bin/env python3
"""Reject production executor branches on benchmark-dataset identifiers.

DDB-4 removed hand-written fast paths gated on the project's own benchmark
schemas. This guard keeps them out: production Rust sources under
``crates/decentdb/src`` must not mention those table/column names. Test modules
(``#[cfg(test)]`` blocks and ``*tests*.rs`` files) are ignored.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "crates" / "decentdb" / "src"

# Table and column names used by DecentDB's benchmark datasets.
FORBIDDEN = (
    "companies",
    "invoices",
    "movies",
    "reviews",
    "watchlist",
    "billing_order",
    "showdown",
    "genres",
    "people",
    "movie_id",
    "company_id",
    "movietags",
    "releaseyear",
    "userhandle",
)
PATTERN = re.compile(r"\b(" + "|".join(map(re.escape, FORBIDDEN)) + r")\b")


def _strip_test_modules(text: str) -> str:
    """Blank ``#[cfg(test)]`` items, preserving line numbers for reporting."""
    out: list[str] = []
    index = 0
    while True:
        marker = text.find("#[cfg(test)]", index)
        if marker < 0:
            out.append(text[index:])
            break
        out.append(text[index:marker])
        brace = text.find("{", marker)
        if brace < 0:
            out.append(text[marker:])
            break
        depth = 0
        cursor = brace
        while cursor < len(text):
            char = text[cursor]
            if char == "{":
                depth += 1
            elif char == "}":
                depth -= 1
                if depth == 0:
                    cursor += 1
                    break
            cursor += 1
        blanked = text[marker:cursor]
        out.append("\n" * blanked.count("\n"))
        index = cursor
    return "".join(out)


def _strip_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    return re.sub(r"//[^\n]*", "", text)


def _is_test_file(path: Path) -> bool:
    name = path.name
    return (
        name == "tests.rs"
        or name.endswith("_tests.rs")
        or "tests" in path.parts
    )


def main() -> int:
    findings: list[tuple[Path, int, str]] = []
    for path in sorted(SRC.rglob("*.rs")):
        if _is_test_file(path):
            continue
        text = path.read_text(encoding="utf-8")
        text = _strip_comments(_strip_test_modules(text))
        for line_number, line in enumerate(text.splitlines(), 1):
            for match in PATTERN.finditer(line):
                findings.append((path, line_number, match.group(1)))

    if not findings:
        print("No benchmark-schema identifiers in production executor sources.")
        return 0

    print("Benchmark-schema identifiers found in production executor sources:", file=sys.stderr)
    for path, line_number, token in findings:
        rel = path.relative_to(ROOT)
        print(f"  {rel}:{line_number}: {token}", file=sys.stderr)
    print(
        "\nProduction paths must be gated by query shape, not benchmark table names. "
        "Add differential coverage instead (DDB-4/DDB-6).",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
