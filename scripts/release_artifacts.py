#!/usr/bin/env python3
"""Generate/verify release checksums, provenance manifest, and size budgets."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

# Bytes. These are release guardrails, not target package sizes.
BUDGETS = {
    "native": 96 * 1024 * 1024,
    "dart-native": 96 * 1024 * 1024,
    "jdbc": 32 * 1024 * 1024,
    "dbeaver": 40 * 1024 * 1024,
}
MANIFEST = "release-manifest.json"
CHECKSUMS = "SHA256SUMS"


def category(name: str) -> str | None:
    if name.startswith("decentdb-dart-native-"):
        return "dart-native"
    if name.startswith("decentdb-jdbc-"):
        return "jdbc"
    if name.startswith("decentdb-dbeaver-"):
        return "dbeaver"
    if name.startswith("decentdb-") and (name.endswith(".tar.gz") or name.endswith(".zip")):
        return "native"
    return None


def artifacts(root: Path) -> list[Path]:
    return sorted(
        path
        for path in root.rglob("*")
        if path.is_file()
        and category(path.name) is not None
        and path.name not in {MANIFEST, CHECKSUMS}
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def generate(root: Path, version: str) -> None:
    entries = []
    for path in artifacts(root):
        kind = category(path.name)
        size = path.stat().st_size
        budget = BUDGETS[kind]
        if size > budget:
            raise SystemExit(
                f"{path.name}: {size} bytes exceeds the {kind} budget of {budget} bytes"
            )
        entries.append(
            {
                "name": path.name,
                "category": kind,
                "bytes": size,
                "sha256": sha256(path),
            }
        )
    if not entries:
        raise SystemExit(f"no release artifacts found under {root}")
    manifest = {
        "schema": 1,
        "version": version,
        "budgets": BUDGETS,
        "artifacts": entries,
    }
    (root / MANIFEST).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    (root / CHECKSUMS).write_text(
        "".join(f"{entry['sha256']}  {entry['name']}\n" for entry in entries)
    )
    total = sum(entry["bytes"] for entry in entries)
    print(f"wrote {MANIFEST} and {CHECKSUMS}: {len(entries)} artifacts, {total} bytes")


def verify(root: Path) -> None:
    manifest_path = root / MANIFEST
    if not manifest_path.exists():
        raise SystemExit(f"missing {manifest_path}")
    manifest = json.loads(manifest_path.read_text())
    for entry in manifest["artifacts"]:
        matches = list(root.rglob(entry["name"]))
        if not matches:
            raise SystemExit(f"missing artifact {entry['name']}")
        path = matches[0]
        if path.stat().st_size != entry["bytes"]:
            raise SystemExit(f"{entry['name']}: size mismatch")
        if sha256(path) != entry["sha256"]:
            raise SystemExit(f"{entry['name']}: sha256 mismatch")
    print(f"verified {len(manifest['artifacts'])} artifacts")


def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    gen = sub.add_parser("generate")
    gen.add_argument("--dir", type=Path, required=True)
    gen.add_argument("--version", required=True)
    chk = sub.add_parser("verify")
    chk.add_argument("--dir", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "generate":
        generate(args.dir, args.version)
    else:
        verify(args.dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
