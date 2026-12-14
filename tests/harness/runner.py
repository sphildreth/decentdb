#!/usr/bin/env python3
import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def default_db_filename(name: str) -> str:
    safe_name = "".join(
        ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in name
    )
    return f"{safe_name or 'scenario'}.ddb"


def run_scenario(repo_root: Path, scenario_file: Path, artifacts_dir: Path | None = None) -> int:
    with scenario_file.open("r", encoding="utf-8") as handle:
        scenario = json.load(handle)

    name = str(scenario.get("name", "scenario"))
    with tempfile.TemporaryDirectory(prefix=f"decentdb-harness-{name}-") as temp_dir:
        scenario.setdefault("path", str(Path(temp_dir) / default_db_filename(name)))

        with tempfile.NamedTemporaryFile(
            "w", suffix=".json", dir=temp_dir, delete=False, encoding="utf-8"
        ) as tmp:
            json.dump(scenario, tmp)
            tmp.flush()
            tmp_path = Path(tmp.name)

        command = [
            "cargo",
            "run",
            "--locked",
            "-q",
            "-p",
            "decentdb",
            "--bin",
            "decentdb-test-harness",
            "--",
            str(tmp_path),
        ]
        result = subprocess.run(command, cwd=repo_root, text=True, capture_output=True)
        if result.stdout:
            sys.stdout.write(result.stdout)
        if result.stderr:
            sys.stderr.write(result.stderr)
        if result.returncode != 0 and artifacts_dir is not None:
            failure_dir = artifacts_dir / name
            failure_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(scenario_file, failure_dir / "scenario.json")
            (failure_dir / "stdout.log").write_text(result.stdout, encoding="utf-8")
            (failure_dir / "stderr.log").write_text(result.stderr, encoding="utf-8")
            (failure_dir / "command.txt").write_text(" ".join(command), encoding="utf-8")
            shutil.copy2(tmp_path, failure_dir / "effective-scenario.json")
        return result.returncode


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a DecentDB storage harness scenario")
    parser.add_argument("scenario", type=Path, help="Path to the scenario JSON file")
    parser.add_argument(
        "--artifacts-dir",
        type=Path,
        default=None,
        help="Copy scenario and output here when the scenario fails",
    )
    args = parser.parse_args()
    repo_root = Path(__file__).resolve().parents[2]
    return run_scenario(repo_root, args.scenario, args.artifacts_dir)


if __name__ == "__main__":
    raise SystemExit(main())
