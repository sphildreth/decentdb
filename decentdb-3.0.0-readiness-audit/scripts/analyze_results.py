#!/usr/bin/env python3
"""Aggregate the audit harness JSONL results into benchmarks.json / benchmarks.csv.

Usage: python3 scripts/analyze_results.py
Run from the audit directory (or pass --dir).
"""
import argparse
import csv
import datetime
import json
import statistics
from pathlib import Path


def load_jsonl(path: Path):
    out = []
    if not path.exists():
        return out
    for line in path.read_text().splitlines():
        line = line.strip()
        if line:
            out.append(json.loads(line))
    return out


def phase_ms(record, name):
    for phase in record.get("phases", []):
        if phase.get("name") == name:
            return phase.get("ms")
    return None


def flatten(category, r):
    return {
        "category": category,
        "scenario": r.get("scenario"),
        "rows": r.get("rows"),
        "schema": r.get("schema"),
        "indexes": r.get("indexes"),
        "strategy": r.get("strategy"),
        "batch_size": r.get("batch_size"),
        "wall_ms": r.get("wall_ms"),
        "rows_per_sec": r.get("rows_per_sec"),
        "source_mb_s": r.get("source_mb_per_sec"),
        "peak_rss_mb": round(r["peak_rss_kb"] / 1024, 1) if r.get("peak_rss_kb") else None,
        "cpu_pct": r.get("cpu_pct"),
        "peak_wal_mb": round(r["peak_wal_bytes"] / 1048576, 1) if r.get("peak_wal_bytes") else None,
        "db_mb": round(r["final_db_bytes"] / 1048576, 1) if r.get("final_db_bytes") else None,
        "ingest_ms": phase_ms(r, "ingest"),
        "checkpoint_ms": phase_ms(r, "checkpoint"),
        "build_ms": phase_ms(r, "build"),
        "p50_ms": r.get("p50_ms"),
        "p95_ms": r.get("p95_ms"),
        "p99_ms": r.get("p99_ms"),
        "max_ms": r.get("max_ms"),
        "result_rows": r.get("result_rows"),
        "source": r.get("source_bytes"),
        "notes": " | ".join(str(n) for n in r.get("notes", [])),
    }


def median_summary(records):
    groups = {}
    for r in records:
        key = (
            r.get("schema"),
            r.get("indexes"),
            r.get("strategy"),
            r.get("batch_size"),
            r.get("rows"),
        )
        groups.setdefault(key, []).append(r)
    summary = []
    for key, rs in groups.items():
        summary.append(
            {
                "schema": key[0],
                "indexes": key[1],
                "strategy": key[2],
                "batch_size": key[3],
                "rows": key[4],
                "runs": len(rs),
                "wall_ms_median": statistics.median(r["wall_ms"] for r in rs),
                "rows_per_sec_median": statistics.median(r["rows_per_sec"] for r in rs),
                "peak_rss_mb_median": statistics.median(r["peak_rss_kb"] / 1024 for r in rs),
                "ingest_ms_median": statistics.median(
                    [phase_ms(r, "ingest") for r in rs if phase_ms(r, "ingest") is not None]
                )
                if any(phase_ms(r, "ingest") is not None for r in rs)
                else None,
            }
        )
    summary.sort(key=lambda x: (x["schema"] or "", x["strategy"] or "", x["batch_size"] or 0, x["rows"] or 0))
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", default=str(Path(__file__).resolve().parent.parent))
    args = parser.parse_args()
    root = Path(args.dir)
    results = root / "results"

    benchmarks = load_jsonl(results / "benchmarks.jsonl")
    queries = load_jsonl(results / "queries.jsonl")
    indexes = load_jsonl(results / "indexes.jsonl")
    lifecycle = load_jsonl(results / "lifecycle.jsonl")
    concurrency = load_jsonl(results / "concurrency.jsonl")
    crash = load_jsonl(results / "crash.jsonl")

    def optional_json(name):
        path = results / name
        return json.loads(path.read_text()) if path.exists() else None

    document = {
        "generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "engine_version": "3.0.0",
        "release_commit": "8290ddb3c265761dd4662d149fd49022d855fb7c",
        "audited_head": "5d7db4c5e1251489941fe9909ea4e114fae61ed6",
        "benchmarks": benchmarks,
        "queries": queries,
        "index_builds": indexes,
        "lifecycle": lifecycle,
        "concurrency": concurrency,
        "crash": crash,
        "cli_ingest": optional_json("cli_ingest.json"),
        "constrained_memory": optional_json("constrained_memory.json"),
        "constraint_under_read": optional_json("constraint_under_read.json"),
        "ingest_medians": median_summary(benchmarks),
    }
    (results / "benchmarks.json").write_text(json.dumps(document, indent=2))

    rows = []
    rows.extend(flatten("ingest", r) for r in benchmarks)
    rows.extend(flatten("query", r) for r in queries)
    rows.extend(flatten("index", r) for r in indexes)
    rows.extend(flatten("lifecycle", r) for r in lifecycle)
    with (results / "benchmarks.csv").open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        for row in rows:
            writer.writerow(row)

    print(f"benchmarks={len(benchmarks)} queries={len(queries)} indexes={len(indexes)} "
          f"lifecycle={len(lifecycle)} concurrency={len(concurrency)} crash={len(crash)}")
    print(f"wrote {results / 'benchmarks.json'} and {results / 'benchmarks.csv'}")


if __name__ == "__main__":
    main()
