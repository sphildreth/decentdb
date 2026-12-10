#!/usr/bin/env python3
"""Aggregate the two-engine audit JSONL files into results/benchmarks.json and .csv.

The runner writes one directory per engine:
  results/v3.0.0/{benchmarks,queries,indexes,lifecycle,concurrency,crash,cli}.jsonl
  results/head/{...}

This script preserves every raw record, then adds median summaries grouped by
(engine, schema, indexes, strategy, batch_size, rows). Throughput is computed
from the `ingest` phase, not from total process wall time (which includes
correctness verification and checkpointing).
"""
import csv
import datetime
import json
import statistics
from pathlib import Path

AUDIT = Path(__file__).resolve().parent.parent
RESULTS = AUDIT / "results"
ENGINES = ["v3.0.0", "head"]
CATEGORIES = ["benchmarks", "scale", "queries", "indexes", "lifecycle", "concurrency", "crash"]


def load(path):
    out = []
    if not path.exists():
        return out
    for line in path.read_text().splitlines():
        line = line.strip()
        if line:
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def phase_ms(record, name):
    for phase in record.get("phases", []):
        if phase.get("name") == name:
            return phase.get("ms")
    return None


def load_cli(engine):
    rows = {}
    for rec in load(RESULTS / engine / "cli.jsonl"):
        label = rec.get("label")
        if not label:
            continue
        rows.setdefault(label, {"engine": engine, "label": label}).update(rec)
    return list(rows.values())


def summarize_ingest(records):
    groups = {}
    for r in records:
        key = (r.get("schema"), r.get("indexes"), r.get("strategy"),
               r.get("batch_size"), r.get("rows"))
        groups.setdefault(key, []).append(r)
    out = []
    for key, rs in groups.items():
        ingest = [phase_ms(r, "ingest") for r in rs if phase_ms(r, "ingest") is not None]
        wall = [r["wall_ms"] for r in rs if r.get("wall_ms")]
        peak = [r["peak_rss_kb"] / 1024 for r in rs if r.get("peak_rss_kb")]
        wal = [r["peak_wal_bytes"] / 1048576 for r in rs if r.get("peak_wal_bytes")]
        db = [r["final_db_bytes"] / 1048576 for r in rs if r.get("final_db_bytes")]
        cpu = [r["cpu_pct"] for r in rs if r.get("cpu_pct") is not None]
        source = [r.get("source_bytes", 0) for r in rs]
        ing = statistics.median(ingest) if ingest else None
        rows = key[4]
        out.append({
            "schema": key[0], "indexes": key[1], "strategy": key[2],
            "batch_size": key[3], "rows": rows, "runs": len(rs),
            "ingest_ms_median": ing,
            "ingest_rows_per_sec": (rows / (ing / 1000.0)) if ing else None,
            "wall_ms_median": statistics.median(wall) if wall else None,
            "wall_rows_per_sec": (rows / (statistics.median(wall) / 1000.0)) if wall else None,
            "peak_rss_mb_median": statistics.median(peak) if peak else None,
            "peak_wal_mb_median": statistics.median(wal) if wal else None,
            "db_mb_median": statistics.median(db) if db else None,
            "cpu_pct_median": statistics.median(cpu) if cpu else None,
            "source_bytes_median": statistics.median(source) if source else None,
        })
    out.sort(key=lambda x: (x["schema"] or "", x["strategy"] or "",
                            x["batch_size"] or 0, x["rows"] or 0))
    return out


def flatten(engine, category, records):
    for r in records:
        yield {
            "engine": engine,
            "category": category,
            "scenario": r.get("scenario"),
            "rows": r.get("rows"),
            "schema": r.get("schema"),
            "indexes": r.get("indexes"),
            "strategy": r.get("strategy"),
            "batch_size": r.get("batch_size"),
            "wall_ms": r.get("wall_ms"),
            "ingest_ms": phase_ms(r, "ingest"),
            "build_ms": phase_ms(r, "build"),
            "checkpoint_ms": phase_ms(r, "checkpoint"),
            "peak_rss_mb": round(r["peak_rss_kb"] / 1024, 1) if r.get("peak_rss_kb") else None,
            "peak_wal_mb": round(r["peak_wal_bytes"] / 1048576, 1) if r.get("peak_wal_bytes") else None,
            "db_mb": round(r["final_db_bytes"] / 1048576, 1) if r.get("final_db_bytes") else None,
            "cpu_pct": r.get("cpu_pct"),
            "p50_ms": r.get("p50_ms"),
            "p95_ms": r.get("p95_ms"),
            "p99_ms": r.get("p99_ms"),
            "max_ms": r.get("max_ms"),
            "result_rows": r.get("result_rows"),
            "notes": " | ".join(str(n) for n in r.get("notes", [])),
        }


def main():
    document = {
        "generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "audit": "DecentDB 3.0.0 readiness audit",
        "engines": {
            "v3.0.0": {
                "commit": "8290ddb3c265761dd4662d149fd49022d855fb7c",
                "tag": "v3.0.0",
                "label": "released 3.0.0",
            },
            "head": {
                "commit": "e460f6dd4749e22ed5f1ce505705ac8e0581bfe1",
                "describe": "v3.0.0-12-ge460f6d",
                "label": "checked-out post-3.0.0 branch",
            },
        },
        "data": {},
        "ingest_medians": {},
        "cli": {},
    }
    csv_rows = []
    for engine in ENGINES:
        for category in CATEGORIES:
            records = load(RESULTS / engine / f"{category}.jsonl")
            document["data"].setdefault(engine, {})[category] = records
            if category == "concurrency":
                # Concurrency records are nested objects; keep them out of the flat CSV.
                continue
            csv_rows.extend(flatten(engine, category, records))
        ingest = load(RESULTS / engine / "benchmarks.jsonl") + load(RESULTS / engine / "scale.jsonl")
        document["ingest_medians"][engine] = summarize_ingest(ingest)
        document["cli"][engine] = load_cli(engine)

    (RESULTS / "benchmarks.json").write_text(json.dumps(document, indent=2))
    fields = list(csv_rows[0].keys()) if csv_rows else []
    with (RESULTS / "benchmarks.csv").open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(csv_rows)
    print(f"wrote {RESULTS/'benchmarks.json'} and {RESULTS/'benchmarks.csv'}")
    for engine in ENGINES:
        n = {c: len(document['data'].get(engine, {}).get(c, [])) for c in CATEGORIES}
        print(engine, n, "cli", len(document['cli'][engine]),
              "median groups", len(document['ingest_medians'][engine]))


if __name__ == "__main__":
    main()
