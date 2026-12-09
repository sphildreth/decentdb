#!/usr/bin/env python3
"""Generate the SQL capability matrix from the checked-in JSON manifest.

The manifest is the machine-readable source of truth consumed by
`crates/decentdb/tests/sql_capability_matrix_tests.rs`. The generated Markdown
is checked in so user-facing docs cannot drift independently.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST = REPO_ROOT / "crates/decentdb/tests/fixtures/sql_capabilities.json"
OUTPUT = REPO_ROOT / "docs/user-guide/sql-capability-matrix.md"

STATUS_LABELS = {
    "supported": "✅ supported",
    "partial": "⚠️ partial",
    "unsupported": "❌ unsupported",
}


def docs_link(target: str) -> str:
    if not target:
        return ""
    # The generated page lives in docs/user-guide/, so the manifest's
    # repository-relative docs paths must be rewritten to site-relative links.
    relative = target.removeprefix("docs/user-guide/")
    return f"[{relative}]({relative})"


def render(manifest: dict) -> str:
    lines = [
        "# SQL Capability Matrix",
        "",
        "This page is generated from `crates/decentdb/tests/fixtures/sql_capabilities.json`",
        "by `scripts/generate_sql_capabilities.py`. Do not edit it by hand.",
        "",
        f"Engine version: `{manifest.get('engine_version', 'unknown')}`",
        "",
        "The same manifest is executed by",
        "`cargo test -p decentdb --test sql_capability_matrix_tests`, so every",
        "`supported` example must actually run and every `unsupported` entry",
        "must fail with the documented error.",
        "",
        "| Category | Capability | Status | Documentation |",
        "|----------|------------|--------|---------------|",
    ]
    for feature in manifest["features"]:
        lines.append(
            "| {category} | `{id}` | {status} | {docs} |".format(
                category=feature["category"],
                id=feature["id"],
                status=STATUS_LABELS[feature["status"]],
                docs=docs_link(feature.get("docs", "")),
            )
        )
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    check = "--check" in sys.argv[1:]
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    rendered = render(manifest)
    if check:
        current = OUTPUT.read_text(encoding="utf-8") if OUTPUT.exists() else ""
        if current != rendered:
            print(f"{OUTPUT.relative_to(REPO_ROOT)} is out of date; run scripts/generate_sql_capabilities.py")
            return 1
        print("SQL capability matrix is up to date")
        return 0
    OUTPUT.write_text(rendered, encoding="utf-8")
    print(f"Wrote {OUTPUT.relative_to(REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
