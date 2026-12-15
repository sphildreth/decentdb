# /// script
# requires-python = ">=3.12"
# dependencies = ["decentdb[numpy]", "numpy>=2.0"]
# ///
r"""Compare local DecentDB and SQLite using disposable synthetic data.

Vendored from the reporter's DECENTDB_BUG_REPORT.md harness. The workloads,
correctness checks and engine settings are intentionally preserved; see
README.md for provenance, local-building instructions and the gate.

    uv run .\compare_databases.py --profile smoke
    uv run .\compare_databases.py --profile standard --repeats 9
    uv run .\compare_databases.py --profile large

Use a local volume, not a network share. Reports persist; temporary databases do
not. Smoke is a functional check, not a basis for adoption. Status 1 means
at least one required check failed or a run was incomplete; inspect report.md.
"""

import argparse
import csv
import hashlib
import json
import multiprocessing as mp
import os
import platform
import random
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from threading import BrokenBarrierError
from uuid import UUID

if False:
    sys.exit(r"Use uv run --python 3.13 .\compare_databases.py")

try:
    import decentdb
    import numpy as np
except (ImportError, OSError) as exc:
    sys.exit(f"Cannot load the pinned Python/native dependencies: {exc}. Run with uv.")


PROFILES = {"smoke": 10_000, "standard": 1_000_000, "large": 10_000_000}
ENGINES = ("sqlite", "decentdb")
DB_ERRORS = (sqlite3.Error, decentdb.Error)
CLOCK = time.perf_counter_ns


class CheckError(RuntimeError):
    """A required invariant did not hold."""


def check(condition, message):
    if not condition:
        raise CheckError(message)


def positive(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return value


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", choices=PROFILES, default="smoke")
    parser.add_argument("--rows", type=positive, help="Override the main table row count")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeats", type=positive, help="Paired trials (smoke: 1, otherwise: 5)")
    parser.add_argument("--batch", type=positive, default=5000, help="Bound rows per input/output chunk")
    parser.add_argument("--lookups", type=positive, default=500)
    parser.add_argument("--commits", type=positive, default=30, help="Single-row durable transactions per trial")
    parser.add_argument("--workers", type=positive, default=3, help="Processes per contention case (2-16)")
    parser.add_argument("--transactions", type=positive, default=25, help="Transactions per contention worker")
    parser.add_argument("--timeout", type=positive, default=60, help="Worker deadline in seconds")
    parser.add_argument("--output", type=Path, default=Path(".tmp/python-sqlite-compare"), help="Parent of a new run directory")
    args = parser.parse_args(argv)
    args.rows = args.rows or PROFILES[args.profile]
    args.repeats = args.repeats or (1 if args.profile == "smoke" else 9)
    if args.rows < 100 or not 2 <= args.workers <= 16:
        parser.error("use at least 100 rows and 2-16 workers")
    return args


def environment(folder):
    with closing(sqlite3.connect(":memory:")) as db:
        options = [row[0] for row in db.execute("PRAGMA compile_options")]
    return {
        "python": sys.version,
        "platform": platform.platform(),
        "cpu": platform.processor() or platform.machine(),
        "logical_cpus": os.cpu_count(),
        "volume": folder.resolve().anchor,
        "free_bytes": shutil.disk_usage(folder).free,
        "sqlite": sqlite3.sqlite_version,
        "sqlite_compile_options": options,
        "decentdb_driver": version("decentdb"),
        "decentdb_engine": decentdb.engine_version(),
        "decentdb_abi": decentdb.abi_version(),
        "numpy": np.__version__,
    }


@contextmanager
def connect(engine, path, *, queued=False, timeout=5):
    if engine == "sqlite":
        db = sqlite3.connect(path, isolation_level=None, timeout=timeout)
    else:
        db = decentdb.connect(
            str(path), process_coordination="required",
            process_coordination_timeout_ms=timeout * 1000,
            write_queue_enabled=queued,
        )
    with closing(db):
        if engine == "sqlite":
            mode = db.execute("PRAGMA journal_mode=WAL").fetchone()
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            check(mode == ("wal",) and db.execute("PRAGMA synchronous").fetchone() == (2,)
                  and db.execute("PRAGMA foreign_keys").fetchone() == (1,),
                  "Could not verify SQLite WAL/FULL/foreign_keys")
        yield db


@contextmanager
def transaction(db):
    db.execute("BEGIN")
    committed = False
    try:
        yield
        db.commit()
        committed = True
    finally:
        if not committed and db.in_transaction:
            db.rollback()


SCHEMA = (
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, region INTEGER NOT NULL)",
    """CREATE TABLE orders (
        id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL REFERENCES customers(id),
        cents INTEGER NOT NULL CHECK(cents >= 0), created_at INTEGER NOT NULL,
        note TEXT, metadata TEXT NOT NULL)""",
)
INSERT = "INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?)"
INDEX = "CREATE INDEX orders_customer ON orders(customer_id, id)"
ALL_ROWS = "SELECT id, customer_id, cents, created_at, note, metadata FROM orders ORDER BY id"
LIMIT_NUMERIC = 100_000
LIMIT_RECOVERY = 1000
ERRORS = DB_ERRORS + (CheckError, OSError, ValueError, TimeoutError)


def chunks(count, size):
    for start in range(1, count + 1, size):
        yield range(start, min(count + 1, start + size))


def customer_count(args):
    return max(10, args.rows // 20)


def order(i, args):
    # An index-addressable data generator lets point checks avoid a second database.
    x = (i * 2654435761 + args.seed) & 0xFFFFFFFF
    customer = 1 if i % 10 == 0 else 1 + x % customer_count(args)
    note = None if i % 17 == 0 else ("priority shipment" if i % 37 == 0 else "routine shipment")
    return i, customer, x % 100_000, 1735689600 + i, note, '{"tier":%d}' % (x % 5)


def digest_rows(digest, rows):
    for row in rows:
        digest.update(repr(tuple(row)).encode("utf-8") + b"\n")


def reference(args):
    digest = hashlib.sha256()
    totals = Counter()
    counts = Counter()
    tier_count = 0
    hit_count = 0
    hit_digest = hashlib.sha256()
    for i in range(1, args.rows + 1):
        row = order(i, args)
        digest_rows(digest, (row,))
        region = row[1] % 8
        totals[region] += row[2]
        counts[region] += 1
        tier_count += row[5] == '{"tier":2}'
        if row[4] == "priority shipment":
            hit_count += 1
            digest_rows(hit_digest, [(i,)])
    return {
        "sha256": digest.hexdigest(),
        "summary": [(args.rows, sum(totals.values()))],
        "regions": [(r, counts[r], totals[r]) for r in sorted(counts)],
        "tiers": [(tier_count,)],
        "hits": (hit_count, hit_digest.hexdigest()),
    }


def verify_rows(db, args, expected):
    digest = hashlib.sha256()
    with closing(db.execute(ALL_ROWS)) as cursor:
        while rows := cursor.fetchmany(args.batch):
            digest_rows(digest, rows)
    check(digest.hexdigest() == expected["sha256"], "ordered orders SHA-256 differs from fixture")


def sizes(folder):
    files = {p.name: p.stat().st_size for p in folder.iterdir() if p.is_file()}
    return {"files": files, "total_bytes": sum(files.values())}


def describe(exc):
    return f"{type(exc).__name__}: {exc}"


@dataclass
class Trial:
    engine: str
    number: int
    report: dict

    def sample(self, case, elapsed_ns, count=1, unit="op", latencies=None, track="DB-API"):
        check(elapsed_ns > 0, f"Invalid timer for {case}")
        self.report["samples"].append({
            "engine": self.engine, "trial": self.number, "track": track, "case": case,
            "count": count, "unit": unit, "ns": elapsed_ns,
            "per_second": count * 1e9 / elapsed_ns, "latencies_ns": latencies or [],
        })

    def error(self, case, exc, required=True):
        self.report["errors"].append({
            "engine": self.engine, "trial": self.number, "case": case,
            "required": required, "error": describe(exc),
        })
        print(f"  {self.engine} {case}: {describe(exc)}", file=sys.stderr, flush=True)


def load(db, args, trial, expected):
    for sql in SCHEMA:
        db.execute(sql)
    with transaction(db), closing(db.cursor()) as cursor:
        for ids in chunks(customer_count(args), args.batch):
            cursor.executemany("INSERT INTO customers VALUES (?, ?)", [(i, i % 8) for i in ids])
    # Count BEGIN, binding, execution and durable COMMIT, but not data generation.
    started = CLOCK()
    with transaction(db), closing(db.cursor()) as cursor:
        elapsed = CLOCK() - started
        for ids in chunks(args.rows, args.batch):
            rows = [order(i, args) for i in ids]
            started = CLOCK()
            cursor.executemany(INSERT, rows)
            elapsed += CLOCK() - started
        started = CLOCK()
    elapsed += CLOCK() - started
    verify_rows(db, args, expected)
    trial.sample("bulk insert", elapsed, args.rows, "row")
    started = CLOCK()
    db.execute(INDEX)
    elapsed = CLOCK() - started
    trial.sample("build B-tree", elapsed, args.rows, "row")


def plan_for(db, trial, name, sql):
    if trial.number != 1:
        return
    prefix = "EXPLAIN QUERY PLAN " if trial.engine == "sqlite" else "EXPLAIN "
    try:
        rows = db.execute(prefix + sql).fetchall()
    except DB_ERRORS as exc:
        trial.error(f"explain {name}", exc, required=False)
        return
    trial.report["plans"].append({"engine": trial.engine, "case": name, "sql": sql, "plan": rows})


def query(db, trial, name, sql, expected, track="DB-API"):
    plan_for(db, trial, name, sql)
    check(db.execute(sql).fetchall() == expected, f"{name}: warm-up result mismatch")
    started = CLOCK()
    observed = db.execute(sql).fetchall()
    elapsed = CLOCK() - started
    check(observed == expected, f"{name}: timed result mismatch")
    trial.sample(name, elapsed, track=track)


def search_query(db, trial, args, name, sql, expected, track):
    plan_for(db, trial, name, sql)
    for _ in range(2):
        count = 0
        digest = hashlib.sha256()
        started = CLOCK()
        with closing(db.execute(sql)) as cursor:
            elapsed = CLOCK() - started
            while True:
                started = CLOCK()
                rows = cursor.fetchmany(args.batch)
                elapsed += CLOCK() - started
                if not rows:
                    break
                count += len(rows)
                digest_rows(digest, rows)
        check((count, digest.hexdigest()) == expected["hits"], f"{name}: matching ID digest mismatch")
    trial.sample(name, elapsed, track=track)


QUALIFIED_JOIN = """SELECT c.region, COUNT(*), SUM(o.cents) FROM orders o
    JOIN customers c ON c.id=o.customer_id GROUP BY c.region ORDER BY c.region"""


def qualified_join(db, trial, expected):
    plan_for(db, trial, "qualified join", QUALIFIED_JOIN)
    with closing(db.execute(QUALIFIED_JOIN)) as cursor:
        # An incorrect plan may return one group per customer instead of per region.
        observed = cursor.fetchmany(len(expected) + 1)
    result = {
        "engine": trial.engine, "trial": trial.number, "sql": QUALIFIED_JOIN,
        "expected": expected, "first_rows": observed, "passed": observed == expected,
    }
    trial.report["qualified_join"].append(result)
    if not result["passed"]:
        trial.error("qualified join", CheckError(
            f"expected {len(expected)} region groups, got {len(observed)}"
            f"{' or more' if len(observed) > len(expected) else ''}; first rows: {observed[:2]}"))


def reads(db, args, trial, expected):
    rng = random.Random(args.seed)
    lookup_sql = "SELECT cents FROM orders WHERE id = ?"
    plan_for(db, trial, "point hit", lookup_sql.replace("?", "1"))
    for miss in (False, True):
        name = "point miss" if miss else "point hit"
        ids = [rng.randint(1, args.rows) + miss * args.rows for _ in range(args.lookups)]
        timings = []
        with closing(db.cursor()) as cursor:
            cursor.execute(lookup_sql, (ids[0],)).fetchall()
            for i in ids:
                started = CLOCK()
                rows = cursor.execute(lookup_sql, (i,)).fetchall()
                timings.append(CLOCK() - started)
                check(rows == ([] if miss else [(order(i, args)[2],)]), f"{name}: id={i}")
        trial.sample(name, sum(timings), len(ids), latencies=timings)
    bound = min(args.rows, 1000)
    range_ids = [(i,) for i in range(1, bound + 1) if order(i, args)[1] == 1]
    query(db, trial, "indexed range",
          f"SELECT id FROM orders WHERE customer_id=1 AND id <= {bound} ORDER BY id",
          range_ids)
    query(db, trial, "full aggregate", "SELECT COUNT(*), SUM(cents) FROM orders", expected["summary"])
    qualified_join(db, trial, expected["regions"])
    query(db, trial, "join and group",
          """SELECT region, COUNT(*), SUM(cents) FROM orders
             JOIN customers ON customers.id=orders.customer_id GROUP BY region ORDER BY region""",
          expected["regions"])
    query(db, trial, "window",
          """SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders
             WHERE customer_id=1 AND id <= %d ORDER BY id""" % bound,
          [(i, n) for n, (i,) in enumerate(range_ids, 1)])
    query(db, trial, "JSON filter",
          "SELECT COUNT(*) FROM orders WHERE json_extract(metadata, '$.tier')=2", expected["tiers"])
    search_query(db, trial, args, "substring scan",
                 "SELECT id FROM orders WHERE note LIKE '%riori%' ORDER BY id", expected, "DB-API")


def writes(db, args, trial, expected):
    timings = []
    for i in range(args.rows + 1, args.rows + args.commits + 1):
        values = order(i, args)
        started = CLOCK()
        with transaction(db):
            db.execute(INSERT, values)
        timings.append(CLOCK() - started)
        check(db.execute("SELECT * FROM orders WHERE id=?", (i,)).fetchone() == values,
              f"committed insert {i} missing")
    trial.sample("single commit", sum(timings), args.commits, latencies=timings)
    for name, sql in (
        ("update batch", "UPDATE orders SET cents=cents+1 WHERE id>?"),
        ("delete batch", "DELETE FROM orders WHERE id>?"),
    ):
        started = CLOCK()
        with transaction(db):
            db.execute(sql, (args.rows,))
        elapsed = CLOCK() - started
        rows = db.execute("SELECT id,cents FROM orders WHERE id>? ORDER BY id", (args.rows,)).fetchall()
        target = [(i, order(i, args)[2] + 1) for i in range(args.rows + 1, args.rows + args.commits + 1)]
        check(rows == (target if name == "update batch" else []), f"{name}: changed rows mismatch")
        trial.sample(name, elapsed, args.commits, "row")
    verify_rows(db, args, expected)


@dataclass
class Probe:
    name: str
    statements: tuple
    expected: object
    note: str = ""
    required: bool = False
    reject: str = ""
    equivalent: bool = False


def sql_probes(engine):
    table = "CREATE TABLE p(id INTEGER PRIMARY KEY, n INTEGER NOT NULL UNIQUE CHECK(n>0))"
    add = "INSERT INTO p VALUES(1, 2)"
    read = "SELECT id,n FROM p ORDER BY id"
    for rule, bad in (("primary key", "(1,3)"), ("unique", "(2,2)"),
                      ("not null", "(2,NULL)"), ("check", "(2,-1)")):
        yield Probe(rule, (table, add, read), [(1, 2)], required=True,
                    reject=f"INSERT INTO p VALUES{bad}")
    fk = "CREATE TABLE child(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES p(id) ON DELETE CASCADE)"
    yield Probe("foreign key", (table, fk, "SELECT * FROM child"), [], required=True,
                reject="INSERT INTO child VALUES (1,99)")
    yield Probe("cascade", (table, fk, add, "INSERT INTO child VALUES(1,1)",
                            "DELETE FROM p", "SELECT * FROM child"), [], required=True)
    yield Probe("rollback", (table, "BEGIN", add, "ROLLBACK", read), [], required=True)
    yield Probe("qualified join (minimal)", (*SCHEMA,
                "INSERT INTO customers VALUES(1,1),(2,1),(3,2)",
                """INSERT INTO orders VALUES (1,1,10,0,NULL,'{}'),(2,2,10,0,NULL,'{}'),
                   (3,3,10,0,NULL,'{}')""", QUALIFIED_JOIN),
                [(1, 2, 20), (2, 1, 10)], "Different customers share a region.", required=True)
    yield Probe("savepoint", (table, "BEGIN", add, "SAVEPOINT s", "DELETE FROM p",
                              "ROLLBACK TO s", "RELEASE s", "COMMIT", read), [(1, 2)])
    yield Probe("recursive CTE", ("""WITH RECURSIVE seq(n) AS
                (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<4) SELECT sum(n) FROM seq""",), [(10,)])
    yield Probe("upsert returning", (table, add, """INSERT INTO p VALUES(1,3)
                ON CONFLICT(id) DO UPDATE SET n=excluded.n RETURNING id,n"""), [(1, 3)])
    yield Probe("view", (table, add, "CREATE VIEW v AS SELECT n FROM p", "SELECT * FROM v"), [(2,)])
    yield Probe("partial unique index", ("CREATE TABLE p(n INTEGER)",
                "CREATE UNIQUE INDEX pos ON p(n) WHERE n>0", "INSERT INTO p VALUES(-1),(-1),(1)",
                "SELECT COUNT(*) FROM p"), [(3,)], reject="INSERT INTO p VALUES(1)")
    yield Probe("generated column", ("CREATE TABLE g(n INTEGER, twice INTEGER GENERATED ALWAYS AS (n*2) STORED)",
                "INSERT INTO g(n) VALUES(3)", "SELECT twice FROM g"), [(6,)])
    trigger = ("CREATE TRIGGER tr AFTER INSERT ON p FOR EACH ROW "
               "EXECUTE FUNCTION decentdb_exec_sql('INSERT INTO logbook VALUES(1)')"
               if engine == "decentdb" else
               "CREATE TRIGGER tr AFTER INSERT ON p BEGIN INSERT INTO logbook VALUES(1); END")
    yield Probe("trigger", (table, "CREATE TABLE logbook(n INTEGER)", trigger, add,
                            "SELECT * FROM logbook"), [(1,)], "Different trigger DDL; test a constant action.")
    yield Probe("JSON extraction", ("""SELECT json_extract('{"n":2}', '$.n')""",), [(2,)])
    yield Probe("population stddev", (table, add, "INSERT INTO p VALUES(2,4)",
                "SELECT stddev_pop(n) FROM p"), [(1.0,)], "Alternative: Python statistics.pstdev.")
    yield Probe("rowid", (table, add, "SELECT rowid FROM p"), [(1,)], "Prefer an explicit primary key.")
    yield Probe("flexible affinity", ("CREATE TABLE p(n INTEGER)", "INSERT INTO p VALUES('abc')",
                "SELECT n FROM p"), [("abc",)], "Accepting text is flexible, not stricter validation.")
    yield Probe("STRICT table", ("CREATE TABLE p(n INTEGER) STRICT", "SELECT * FROM p"), [],
                "Check native typing separately.", reject="INSERT INTO p VALUES('abc')")
    yield Probe("attach", ("ATTACH DATABASE ':memory:' AS aux", "CREATE TABLE aux.t(n INTEGER)",
                "INSERT INTO aux.t VALUES(1)", "SELECT n FROM aux.t"), [(1,)])
    yield Probe("PRAGMA foreign_keys", ("PRAGMA foreign_keys",), [(1,)], "See actual invalid-write test.")
    yield Probe("FTS5", ("CREATE VIRTUAL TABLE docs USING fts5(body)",
                "INSERT INTO docs VALUES('priority shipment')",
                "SELECT body FROM docs WHERE docs MATCH 'priority'"), [("priority shipment",)],
                "SQLite build option. Compare native full-text paths separately.")
    yield Probe("FTS5 trigram", ("CREATE VIRTUAL TABLE docs USING fts5(body, tokenize='trigram')",
                "INSERT INTO docs VALUES('priority shipment')",
                "SELECT body FROM docs WHERE body LIKE '%riori%'"), [("priority shipment",)])
    if engine == "decentdb":
        yield Probe("typed values", ("CREATE TABLE typed(d DECIMAL(12,2), u UUID, t TIMESTAMPTZ)",
                    """INSERT INTO typed VALUES('12.34','12345678-1234-1234-1234-123456789abc',
                    '2025-01-01T00:00:00+00:00')""", "SELECT d,u,t FROM typed"),
                    [(Decimal("12.34"), UUID("12345678-1234-1234-1234-123456789abc"),
                      datetime(2025, 1, 1, tzinfo=timezone.utc))],
                    "Check Decimal and datetime; decode a binary UUID in Python when needed.")
    else:
        yield Probe("typed values", ("CREATE TABLE typed(d TEXT,u TEXT,t TEXT)",
                    """INSERT INTO typed VALUES('12.34','12345678-1234-1234-1234-123456789abc',
                    '2025-01-01T00:00:00+00:00')""", "SELECT d,u,t FROM typed"),
                    [(Decimal("12.34"), UUID("12345678-1234-1234-1234-123456789abc"),
                      datetime(2025, 1, 1, tzinfo=timezone.utc))],
                    "TEXT plus explicit Python conversions; not database-enforced types.", equivalent=True)


def execute_probe(db, probe):
    for sql in probe.statements[:-1]:
        db.execute(sql)
    if probe.reject:
        try:
            db.execute(probe.reject)
        except (sqlite3.IntegrityError, decentdb.IntegrityError):
            pass
        else:
            raise CheckError(f"Invalid write accepted: {probe.reject}")
    rows = db.execute(probe.statements[-1]).fetchall()
    observed = repr(rows)
    if probe.name == "typed values" and len(rows) == 1:
        amount, uid, stamp = rows[0]
        if probe.equivalent:
            rows = [(Decimal(amount), UUID(uid), datetime.fromisoformat(stamp))]
        elif isinstance(uid, bytes):
            rows = [(amount, UUID(bytes=uid), stamp)]
            probe.equivalent = True
    check(rows == probe.expected, f"expected {probe.expected!r}, got {observed}")
    return observed


def driver_probe(db, name):
    db.execute("CREATE TABLE event_log(id INTEGER PRIMARY KEY)")
    if name == "Python UDF":
        db.create_function("twice", 1, lambda n: n * 2)
        observed = db.execute("SELECT twice(3)").fetchone()
        check(observed == (6,), f"unexpected UDF result: {observed}")
    elif name == "write queue":
        db.execute_queued("INSERT INTO event_log VALUES (?)", (1,))
        observed = db.execute("SELECT * FROM event_log").fetchall()
        check(observed == [(1,)], f"queued write mismatch: {observed}")
    else:
        with closing(db.watch_query("SELECT * FROM event_log")) as watch:
            initial = watch.next(timeout_ms=2000)
            db.execute("INSERT INTO event_log VALUES(1)")
            observed = watch.next(timeout_ms=2000)
            check(initial and initial.get("type") == "initial" and observed
                  and observed.get("type") == "invalidate", f"unexpected notification: {observed}")
    return repr(observed)


def features(root, trial):
    engine = trial.engine
    probes = list(sql_probes(engine))
    apis = {"Python UDF": "create_function", "write queue": "execute_queued",
            "committed changes": "watch_query"}
    for name, api in apis.items():
        probes.append(Probe(name, (f"Connection.{api}(...)",), {
            "Python UDF": "twice(3) = 6", "write queue": "committed row (1,)",
            "committed changes": "initial then invalidate",
        }[name]))
    for probe in probes:
        row = {"engine": engine, "name": probe.name, "example": list(probe.statements),
               "expected": repr(probe.expected), "note": probe.note, "required": probe.required}
        if probe.reject:
            row["example"].insert(-1, "Expect rejection: " + probe.reject)
        trial.report["features"].append(row)
        with tempfile.TemporaryDirectory(dir=root) as folder, connect(
            engine, Path(folder) / "probe.db", queued=probe.name == "write queue"
        ) as db:
            if probe.name in apis and not hasattr(db, apis[probe.name]):
                row.update(status="unavailable", observed="No such Python API in this build")
                continue
            try:
                observed = (driver_probe(db, probe.name) if probe.name in apis
                            else execute_probe(db, probe))
                row.update(status="equivalent" if probe.equivalent else "native", observed=observed)
            except ERRORS as exc:
                message = describe(exc)
                status = "failed"
                if isinstance(exc, DB_ERRORS) and not probe.required:
                    if any(s in message.lower() for s in ("no such module", "no such tokenizer", "no such function")):
                        status = "unavailable"
                    elif isinstance(exc, (decentdb.ProgrammingError, sqlite3.OperationalError)) or (
                        probe.name == "flexible affinity"
                    ):
                        status = "unsupported"
                row.update(status=status, observed=message)
                if status == "failed":
                    trial.error(probe.name, exc, required=probe.required or isinstance(exc, CheckError))


def checkpoint(db, engine):
    if engine == "sqlite":
        result = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        check(result == (0, 0, 0), f"SQLite checkpoint incomplete: {result}")
    else:
        db.checkpoint()


def native_search(db, trial, folder, args, expected, kind):
    if trial.engine == "sqlite":
        tokenizer = ", tokenize='trigram'" if kind == "trigram" else ""
        build = [f"CREATE VIRTUAL TABLE docs_{kind} USING fts5(note{tokenizer})",
                 f"INSERT INTO docs_{kind}(rowid,note) SELECT id,note FROM orders"]
        select = ("SELECT rowid FROM docs_trigram WHERE note LIKE '%riori%' ORDER BY rowid"
                  if kind == "trigram" else
                  "SELECT rowid FROM docs_fulltext WHERE docs_fulltext MATCH 'priority' ORDER BY rowid")
        ranking = """SELECT rowid,bm25(docs_fulltext) AS score FROM docs_fulltext
                     WHERE docs_fulltext MATCH 'priority' ORDER BY score, rowid LIMIT 3"""
    else:
        build = [f"CREATE INDEX idx_{kind} ON orders USING {kind}(note)"]
        select = ("SELECT id FROM orders WHERE note LIKE '%riori%' ORDER BY id"
                  if kind == "trigram" else
                  "SELECT id FROM orders WHERE fulltext_match('idx_fulltext','priority') ORDER BY id")
        ranking = """SELECT id,bm25('idx_fulltext') AS score FROM orders
                     WHERE fulltext_match('idx_fulltext','priority') ORDER BY score DESC, id LIMIT 3"""
    checkpoint(db, trial.engine)
    before = sizes(folder)
    started = CLOCK()
    with transaction(db):
        for sql in build:
            db.execute(sql)
    build_ns = CLOCK() - started
    checkpoint(db, trial.engine)
    after = sizes(folder)
    matches = expected["hits"][0]
    evidence = {"engine": trial.engine, "trial": trial.number, "kind": kind, "build": build,
                "query": select, "matches": matches, "before": before, "after": after,
                "growth_bytes": after["total_bytes"] - before["total_bytes"]}
    if kind == "fulltext":
        scores = db.execute(ranking).fetchall()
        check(len(scores) == min(3, matches) and all(
            1 <= i <= args.rows and order(i, args)[4] == "priority shipment"
            and np.isfinite(score) for i, score in scores
        ), f"Invalid ranked matches: {scores}")
        evidence.update(ranking=ranking, scores=scores)
    search_query(db, trial, args, kind, select, expected, "specialized")
    trial.sample(f"build {kind}", build_ns, args.rows, "row", track="specialized")
    trial.report["search"].append(evidence)


def numpy_trial(folder, trial, args):
    count = min(args.rows, LIMIT_NUMERIC)
    ids = np.arange(count, dtype=np.int64)
    values = np.ma.array(ids * 0.25, mask=ids % 17 == 0)
    with connect(trial.engine, folder / "metrics.db") as db, closing(db.cursor()) as cursor:
        db.execute("CREATE TABLE metrics(id INTEGER PRIMARY KEY, v REAL)")
        started = CLOCK()
        with transaction(db):
            for offset in range(0, count, args.batch):
                batch = slice(offset, offset + args.batch)
                if trial.engine == "decentdb":
                    cursor.insert_columns("metrics", {"id": ids[batch], "v": values[batch]})
                else:
                    cursor.executemany("INSERT INTO metrics VALUES (?,?)",
                                       zip(ids[batch].tolist(), values[batch].tolist()))
        write_ns = CLOCK() - started
        sql = "SELECT id,v FROM metrics ORDER BY id"
        for _ in range(2):
            started = CLOCK()
            cursor.execute(sql)
            if trial.engine == "decentdb":
                result = cursor.fetchnumpy()
                keys, amounts = result["id"], result["v"]
            else:
                keys = np.empty(count, dtype=np.int64)
                data = np.empty(count, dtype=np.float64)
                offset = 0
                while rows := cursor.fetchmany(args.batch):
                    end = offset + len(rows)
                    keys[offset:end], data[offset:end] = zip(*rows)
                    offset = end
                check(offset == count, "SQLite columnar row count mismatch")
                amounts = np.ma.masked_invalid(data, copy=False)
            read_ns = CLOCK() - started
            check(keys.dtype == ids.dtype and amounts.dtype == values.dtype
                  and np.array_equal(keys, ids)
                  and np.array_equal(np.ma.getmaskarray(amounts), values.mask)
                  and np.array_equal(amounts.compressed(), values.compressed()),
                  "NumPy values, types or NULL mask differ")
        trial.sample("NumPy ingest", write_ns, count, "row", track="specialized")
        trial.sample("NumPy fetch", read_ns, count, "row", track="specialized")


def benchmark(root, args, trial, expected):
    with tempfile.TemporaryDirectory(dir=root) as directory:
        folder = Path(directory)
        path = folder / "orders.db"
        storage = {"engine": trial.engine, "trial": trial.number}
        trial.report["storage"].append(storage)
        started = CLOCK()
        with connect(trial.engine, path) as db:
            trial.sample("create and configure", CLOCK() - started)
            if trial.engine == "decentdb":
                coordination = db.execute("SELECT * FROM sys.process_coordination").fetchone()
                check(coordination and coordination[:3] == ("required", True, True),
                      f"Missing required cross-process coordination: {coordination}")
            load(db, args, trial, expected)
            reads(db, args, trial, expected)
            writes(db, args, trial, expected)
            storage["active"] = sizes(folder)
            started = CLOCK()
            checkpoint(db, trial.engine)
            trial.sample("checkpoint", CLOCK() - started)
            started = CLOCK()
        trial.sample("close", CLOCK() - started)
        storage["closed"] = sizes(folder)
        started = CLOCK()
        with connect(trial.engine, path) as db:
            reopened_ns = CLOCK() - started
            verify_rows(db, args, expected)
            trial.sample("reopen and configure", reopened_ns)
            for kind in ("fulltext", "trigram"):
                try:
                    native_search(db, trial, folder, args, expected, kind)
                except ERRORS as exc:
                    trial.error(kind, exc, required=isinstance(exc, CheckError))
    with tempfile.TemporaryDirectory(dir=root) as directory:
        numpy_trial(Path(directory), trial, args)


LEDGER = "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL CHECK(cents>=0))"
ENTRY = "INSERT INTO ledger VALUES(?, ?)"
BALANCES = "SELECT id,cents FROM ledger ORDER BY id"


def is_busy(exc):
    if isinstance(exc, sqlite3.Error):
        return getattr(exc, "sqlite_errorcode", 0) & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    return any(text in str(exc).lower() for text in ("busy", "lock timeout", "database is locked"))


def concurrent_worker(engine, path, index, count, pipe, start, barrier, timeout):
    with pipe:
        try:
            with connect(engine, path, timeout=min(timeout, 2)) as db:
                pipe.send("ready")
                check(start.wait(timeout), "workers failed to start together")
                result = run_transactions(db, index, count, barrier, timeout)
        except ERRORS + (BrokenBarrierError,) as exc:
            pipe.send({"worker_error": describe(exc)})
            return
        pipe.send(result)


def run_transactions(db, index, count, barrier, timeout):
    writer = index == 0 or barrier is None
    record = {"writer": writer, "acknowledged": [], "latencies_ns": [], "busy": 0,
              "retries": 0, "timeouts": 0}
    for i in range(count):
        key = 2 * (index * count + i) + 1
        started = CLOCK()
        for attempt in range(3):
            try:
                if writer:
                    with transaction(db):
                        db.execute(ENTRY, (key, 1))
                        if barrier and not i:
                            barrier.wait(timeout)
                            barrier.wait(timeout)
                        db.execute(ENTRY, (key + 1, 2))
                    record["acknowledged"].append(key)
                else:
                    if not i:
                        barrier.wait(timeout)
                    n, cents = db.execute("SELECT COUNT(*),SUM(cents) FROM ledger").fetchone()
                    check(n % 2 == 0 and (cents or 0) * 2 == 3 * n,
                          f"reader saw a partial transaction: {n}, {cents}")
                    if not i:
                        check(n == 0, "uncommitted entry visible")
                        barrier.wait(timeout)
                record["latencies_ns"].append(CLOCK() - started)
                break
            except DB_ERRORS as exc:
                if not is_busy(exc) or (barrier and not i):
                    raise
                record["busy"] += 1
                if attempt == 2:
                    record["timeouts"] += 1
                else:
                    record["retries"] += 1
    record["finished_ns"] = CLOCK()
    return record


def interrupted_writer(engine, path, pipe, stop, n):
    with pipe, connect(engine, path) as db:
        with transaction(db):
            db.cursor().executemany(ENTRY, [(i, i * 2) for i in range(1, n + 1)])
        pipe.send("committed")
        db.execute("BEGIN")
        db.execute("UPDATE ledger SET cents=0")
        db.execute(ENTRY, (n + 1, 99))
        pipe.send("uncommitted")
        stop.wait()


@contextmanager
def workers(target, params, timeout):
    ctx = mp.get_context("spawn")
    children = []
    pipes = []
    deadline = time.monotonic() + timeout

    def receive(index):
        pipe = pipes[index]
        if not pipe.poll(max(0, deadline - time.monotonic())):
            raise TimeoutError(f"{target.__name__} worker {index} exceeded deadline")
        try:
            result = pipe.recv()
        except EOFError as exc:
            raise CheckError(f"{target.__name__} worker {index} exited without a result") from exc
        if isinstance(result, dict) and "worker_error" in result:
            raise CheckError(f"{target.__name__} worker {index}: {result['worker_error']}")
        return result

    try:
        for prefix, suffix in params:
            receiver, sender = ctx.Pipe(duplex=False)
            proc = ctx.Process(target=target, args=(*prefix, sender, *suffix))
            with sender:
                proc.start()
            children.append(proc)
            pipes.append(receiver)
        yield children, receive
        for proc in children:
            proc.join(max(0, deadline - time.monotonic()))
            check(not proc.is_alive(), f"{target.__name__} did not exit")
            if target != interrupted_writer:
                check(proc.exitcode == 0, f"{target.__name__} exit code: {proc.exitcode}")
    finally:
        for proc in children:
            if proc.is_alive():
                proc.kill()
                proc.join()
            proc.close()
        for pipe in pipes:
            pipe.close()


def contention(folder, trial, args, mixed):
    ctx = mp.get_context("spawn")
    start = ctx.Event()
    barrier = ctx.Barrier(args.workers) if mixed else None
    name = "readers + writer" if mixed else "competing writers"
    path = folder / "shared.db"
    with connect(trial.engine, path) as db:
        db.execute(LEDGER)
    params = [((trial.engine, path, i, args.transactions), (start, barrier, args.timeout))
              for i in range(args.workers)]
    with workers(concurrent_worker, params, args.timeout) as (_, receive):
        for i in range(args.workers):
            check(receive(i) == "ready", "worker failed to initialize")
        started = CLOCK()
        start.set()
        results = [receive(i) for i in range(args.workers)]
    elapsed = max(r["finished_ns"] for r in results) - started
    keys = sorted(key for r in results for key in r["acknowledged"])
    evidence = {"engine": trial.engine, "trial": trial.number, "case": name,
                "commits": len(keys), "workers": results, "verified": False}
    for key in ("busy", "retries", "timeouts"):
        evidence[key] = sum(r[key] for r in results)
    trial.report["contention"].append(evidence)
    with connect(trial.engine, path) as db:
        observed = db.execute(BALANCES).fetchall()
    check(observed == [(k + v, v + 1) for k in keys for v in (0, 1)],
          f"{name}: final rows differ from acknowledged writes")
    evidence["verified"] = True
    latencies = [ns for r in results for ns in r["latencies_ns"]]
    check(len(latencies) == args.transactions * args.workers and keys,
          f"{name}: {evidence['timeouts']} operations timed out")
    trial.sample(name, elapsed, len(latencies), latencies=latencies, track="concurrency")


def verify_ledger(db, engine, n):
    rows = db.execute(BALANCES).fetchall()
    check(rows == [(i, 2 * i) for i in range(1, n + 1)], "ledger contents differ from committed state")
    digest = hashlib.sha256()
    digest_rows(digest, rows)
    if engine == "sqlite":
        check(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity_check failed")
        schema = db.execute("PRAGMA table_info(ledger)").fetchall()
        diagnostic = "integrity_check: ok"
    else:
        state = db.inspect_storage_state()
        check(state["warning_count"] == 0, f"storage warnings: {state['warning_count']}")
        schema = db.get_table_columns("ledger")
        diagnostic = "storage warnings: 0 (not an integrity_check equivalent)"
    for values in ((1, 1), (n + 1, -1)):
        try:
            db.execute(ENTRY, values)
        except (sqlite3.IntegrityError, decentdb.IntegrityError):
            continue
        raise CheckError(f"ledger constraint not enforced for {values}")
    return {"rows": n, "sha256": digest.hexdigest(), "schema": schema, "diagnostic": diagnostic}


def recovery(folder, trial, args):
    path = folder / "crash.db"
    engine = trial.engine
    n = min(LIMIT_RECOVERY, args.rows)
    with connect(engine, path) as db:
        db.execute(LEDGER)
    stop = mp.get_context("spawn").Event()
    with workers(interrupted_writer, [((engine, path), (stop, n))], args.timeout) as (procs, receive):
        check(receive(0) == "committed" and receive(0) == "uncommitted", "missing crash handshake")
        check(procs[0].is_alive(), "crash child exited before interruption")
        procs[0].kill()
    started = CLOCK()
    with connect(engine, path) as db:
        recovered = verify_ledger(db, engine, n)
        record = {"engine": engine, "recovery_check_ns": CLOCK() - started, **recovered}
        trial.report["recovery"].append(record)
        backup = folder / "backup"
        restored = folder / "restored.db"
        started = CLOCK()
        if engine == "sqlite":
            with connect(engine, backup) as target:
                db.backup(target)
        else:
            manifest = db.backup_create(str(backup))
            check(db.backup_verify(str(backup))["base"] == manifest["base"], "backup manifest mismatch")
        record["backup_ns"] = CLOCK() - started
        record["backup_bytes"] = (backup.stat().st_size if backup.is_file() else
                                  sum(p.stat().st_size for p in backup.rglob("*") if p.is_file()))
        db.execute(ENTRY, (n + 1, 10))
    started = CLOCK()
    if engine == "sqlite":
        with connect(engine, backup) as source, connect(engine, restored) as target:
            source.backup(target)
    else:
        restore = decentdb.Connection.backup_restore(str(backup), str(restored))
        check(restore["verified"], "restore verification failed")
    with connect(engine, restored) as db:
        check(verify_ledger(db, engine, n) == recovered, "schema or contents changed on restore")
    record["restore_check_ns"] = CLOCK() - started
    record["passed"] = True


WORKLOADS = {
    "Business transactions": ("point hit", "point miss", "indexed range", "single commit",
                              "update batch", "delete batch"),
    "Reporting and load": ("bulk insert", "build B-tree", "full aggregate", "join and group", "window"),
    "Text and JSON": ("JSON filter", "substring scan", "fulltext", "trigram", "build fulltext", "build trigram"),
    "Concurrent access": ("readers + writer", "competing writers"),
    "NumPy": ("NumPy ingest", "NumPy fetch"),
}


def summarize(samples, repeats):
    summary = {}
    for name in dict.fromkeys(s["case"] for s in samples):
        group = [s for s in samples if s["case"] == name]
        row = {"track": group[0]["track"], "unit": group[0]["unit"], "trend": "incomplete"}
        summary[name] = row
        paired = len({(s["count"], s["unit"], s["track"]) for s in group}) == 1
        for engine in ENGINES:
            trials = sorted((s for s in group if s["engine"] == engine), key=lambda s: s["trial"])
            if [s["trial"] for s in trials] != list(range(1, repeats + 1)):
                paired = False
            if not trials:
                continue
            times = [s["ns"] / 1e6 for s in trials]
            latencies = [v / 1e6 for s in trials for v in s["latencies_ns"]]
            row[engine] = {
                "median_ms": statistics.median(times), "min_ms": min(times), "max_ms": max(times),
                "rate": statistics.median(s["per_second"] for s in trials),
                "p95_ms": (statistics.quantiles(latencies, n=100, method="inclusive")[94]
                           if len(latencies) >= 100 else None),
            }
        if not paired:
            continue
        sqlite, decent = row["sqlite"], row["decentdb"]
        row["ratio"] = sqlite["median_ms"] / decent["median_ms"]
        if repeats < 3:
            row["trend"] = "exploratory"
        elif decent["max_ms"] < sqlite["min_ms"]:
            row["trend"] = "DecentDB faster"
        elif sqlite["max_ms"] < decent["min_ms"]:
            row["trend"] = "SQLite faster"
        else:
            row["trend"] = "overlap"
    return summary


def decisions(report):
    summary = report["summary"]
    blockers = [e for e in report["errors"] if e["required"]]
    integrity = sorted({e["case"] for e in blockers if e["engine"] == "decentdb" and (
        e["error"].startswith("CheckError:") or "database corruption" in e["error"].lower()
    )})
    operational = {r["engine"] for r in report["recovery"] if r.get("passed")} == set(ENGINES)
    complete = report["complete"] and operational and not blockers
    results = {}
    for workload, cases in WORKLOADS.items():
        trends = {case: summary.get(case, {}).get("trend", "incomplete") for case in cases}
        wins = [k for k, v in trends.items() if v == "DecentDB faster"]
        losses = [k for k, v in trends.items() if v == "SQLite faster"]
        if integrity:
            verdict, reason = "Retain SQLite", "DecentDB required check failed: " + ", ".join(integrity)
        elif not complete or "incomplete" in trends.values():
            verdict, reason = "Defer", "Missing or failed required evidence; see diagnostics."
        elif report["config"]["profile"] == "smoke" or "exploratory" in trends.values():
            verdict, reason = "Defer", "Exploratory run; use standard with at least three trials."
        elif wins and not losses:
            verdict, reason = "Pilot", "Repeatable advantage; confirm benefit with real application data."
        elif wins:
            verdict, reason = "Defer", "Mixed trade-offs; actual workload mix determines value."
        elif losses:
            verdict, reason = "Retain SQLite", "No repeatable speed gain to offset switching costs."
        else:
            verdict, reason = "Defer", "Overlapping timings; no clear winner."
        results[workload] = {"verdict": verdict, "reason": reason, "faster": wins, "slower": losses}
    return results


def run_checks(root, args, report):
    # One engine's main file at a time. This is a planning allowance, not a quota.
    allowance = 256 * 1024**2 + args.rows * 2048
    report["disk_allowance_bytes"] = allowance
    if report["environment"]["free_bytes"] < allowance:
        raise OSError(f"Need estimated {allowance:,} free bytes; no rows were dropped")
    expected = reference(args)
    report["reference"] = expected
    for engine in ENGINES:
        trial = Trial(engine, 0, report)
        print(f"{engine}: feature, crash and restore checks", flush=True)
        try:
            features(root, trial)
        except ERRORS as exc:
            trial.error("feature setup", exc)
        with tempfile.TemporaryDirectory(dir=root) as directory:
            try:
                recovery(Path(directory), trial, args)
            except ERRORS as exc:
                trial.error("interrupted write or backup/restore", exc)
    for number in range(1, args.repeats + 1):
        for engine in ENGINES if number % 2 else reversed(ENGINES):
            print(f"Trial {number}/{args.repeats}: {engine}, {args.rows:,} orders", flush=True)
            trial = Trial(engine, number, report)
            try:
                benchmark(root, args, trial, expected)
            except ERRORS as exc:
                trial.error("benchmark", exc)
            for mixed in (True, False):
                with tempfile.TemporaryDirectory(dir=root) as directory:
                    try:
                        contention(Path(directory), trial, args, mixed)
                    except ERRORS as exc:
                        trial.error("readers + writer" if mixed else "competing writers", exc)
    report["complete"] = True


def cell(value):
    return " ".join(str(value).split()).replace("|", r"\|")


def timing(stats):
    if not stats:
        return "-"
    return (f"{stats['median_ms']:.3f} [{stats['min_ms']:.3f}, {stats['max_ms']:.3f}]"
            f"; {stats['rate']:,.1f}/s")


def markdown(report):
    cfg = report["config"]
    env = report.get("environment", {})
    lines = [
        "# DecentDB vs. SQLite: embedded Python evaluation", "",
        f"**{cfg['profile']}** | {cfg['rows']:,} orders | {cfg['repeats']} paired trial(s) | "
        f"seed {cfg['seed']} | {report['started']}", "",
        f"SQLite {env.get('sqlite', 'unknown')} vs. DecentDB {env.get('decentdb_engine', 'unknown')} "
        f"on {env.get('platform', 'unknown platform')}.", "",
        "## Decision by workload", "",
    ]
    for engine in ENGINES:
        joins = [r for r in report.get("qualified_join", []) if r["engine"] == engine]
        writes = [r for r in report["contention"]
                  if r["engine"] == engine and r["case"] == "competing writers"]
        if joins:
            failed = sum(not r["passed"] for r in joins)
            lines.append(f"- {engine}: {failed}/{len(joins)} qualified GROUP BY results differed "
                         "from the Python reference. The timed join uses unqualified group columns.")
        if writes:
            failed = [r for r in writes if not r["verified"]]
            lines.append(f"- {engine}: {len(failed)}/{len(writes)} competing-writer runs could not "
                         f"verify final state after {sum(r['commits'] for r in writes)} total acknowledged "
                         "transactions. An unreadable database is a blocker, not proof of how many rows were lost.")
    lines += ["", "| Workload | Recommendation | DecentDB faster | DecentDB slower | Reason |",
              "|---|---|---|---|---|"]
    for name, outcome in report["decisions"].items():
        lines.append(f"| {name} | **{outcome['verdict']}** | {', '.join(outcome['faster']) or '-'} | "
                     f"{', '.join(outcome['slower']) or '-'} | {outcome['reason']} |")
    lines += ["", "A pilot is not production approval. Correctness takes priority over timing. "
              "A reproducible required-check failure blocks all DecentDB pilots. Missing evidence "
              "or mixed results call for a real workload replay, not a weighted score.", "",
              "## Diagnostics", ""]
    if not report["errors"]:
        lines.append("No errors recorded.")
    for error in report["errors"]:
        severity = "required" if error["required"] else "optional"
        lines.append(f"- {severity}, {error['engine']} #{error['trial']} {error['case']}: "
                     f"`{cell(error['error'])}`")
    lines += ["", "## Measured workloads", "",
              "Times: median [min, max] milliseconds per **whole trial case**, then throughput in the "
              "listed unit. Ratio = SQLite time / DecentDB time; above 1 favors DecentDB. "
              "Only validated, complete, equally sized pairs get ratios. With at least three trials, "
              "nonoverlapping ranges indicate direction, not statistical significance. "
              "Individual-operation p95 uses at least 100 observations; `-` means insufficient data.", "",
              "| Path | Case | Unit | SQLite ms; rate | DecentDB ms; rate | Ratio | Direction | p95 ms SQLite / DecentDB |",
              "|---|---|---|---|---|---|---|---|"]
    for name, stats in report["summary"].items():
        ratio = f"{stats['ratio']:.3g}x" if "ratio" in stats else "-"
        tails = [stats.get(e, {}).get("p95_ms") for e in ENGINES]
        p95 = " / ".join(f"{v:.3f}" if v is not None else "-" for v in tails)
        lines.append(f"| {stats['track']} | {name} | {stats['unit']} | {timing(stats.get('sqlite'))} | "
                     f"{timing(stats.get('decentdb'))} | {ratio} | {stats['trend']} | {p95} |")
    lines += ["", "## File footprint and recovery", "",
              "Logical file lengths (bytes) including sidecars, measured before adding search indexes. "
              "Active means after writes, not a peak. Closed means after explicit checkpoint and close. "
              "Growth compares checkpointed files before and after each index build. Zero file growth "
              "does not imply zero memory cost or persistence of the index across restarts.", "",
              "| Engine | Trial | Active | Closed | Full-text growth | Trigram growth |",
              "|---|---|---|---|---|---|"]
    for row in report["storage"]:
        deltas = {s["kind"]: s["growth_bytes"] for s in report["search"]
                  if s["engine"] == row["engine"] and s["trial"] == row["trial"]}
        lines.append(f"| {row['engine']} | {row['trial']} | {row.get('active', {}).get('total_bytes', '-')} | "
                     f"{row.get('closed', {}).get('total_bytes', '-')} | {deltas.get('fulltext','-')} | "
                     f"{deltas.get('trigram','-')} |")
    lines += ["", "A spawned child acknowledged a commit, then was stopped during an uncommitted "
              "update. Checked independent rows, constraints, schema and digest on reopen and restore. "
              "This is a process failure test, **not** a power-loss simulation.", ""]
    for row in report["recovery"]:
        status = "verified" if row.get("passed") else "incomplete"
        lines.append(f"- {row['engine']}: {status}; {row['rows']} rows, {row['diagnostic']}; "
                     f"reopen and check {row['recovery_check_ns']/1e6:.2f} ms.")
        if row.get("passed"):
            lines.append(f"- {row['engine']} backup: {row['backup_bytes']:,} bytes in "
                         f"{row['backup_ns']/1e6:.2f} ms; restore and check "
                         f"{row['restore_check_ns']/1e6:.2f} ms.")
    lines += ["", f"Concurrency: {cfg['workers']} spawned processes, {cfg['transactions']} operations each. "
              "Mixed readers synchronize on an uncommitted write. Each transaction inserts two rows. "
              "Rates include synchronization and retries, not worker startup.", ""]
    for row in report["contention"]:
        lines.append(f"- {row['engine']} #{row['trial']} {row['case']}: {row['commits']} commits, "
                     f"{row['busy']} busy errors, {row['retries']} retries, {row['timeouts']} exhausted attempts; "
                     f"final state {'verified' if row['verified'] else 'NOT verified'}.")
    lines += ["", "## Feature matrix", "",
              "Native = the tested example worked directly. Equivalent = explicit conversion. "
              "Unsupported refers to the tested syntax, unavailable to this build or driver. "
              "An absent probe is not tested, not proof of missing functionality.", "",
              "| Feature | SQLite | DecentDB | Interpretation |", "|---|---|---|---|"]
    probes = {(p["name"], p["engine"]): p for p in report["features"]}
    for name in dict.fromkeys(p["name"] for p in report["features"]):
        pair = [probes.get((name, e), {}) for e in ENGINES]
        notes = dict.fromkeys(p["note"] for p in pair if p.get("note"))
        lines.append(f"| {name} | {pair[0].get('status','not tested')} | "
                     f"{pair[1].get('status','not tested')} | {cell(' '.join(notes))} |")
    lines += ["", "## What these measurements mean", "",
              "- Both engines use the same seeded data, explicit transactions, and local files. "
              "SQLite WAL, synchronous=FULL and foreign keys are read back per connection. "
              "DecentDB uses direct writes with documented Full WAL sync (not independently measurable "
              "through the binding) and required process coordination. These are not identical durability proofs.",
              "- Engine order alternates. New files per trial; read queries warmed before timing. "
              "Input generation and validation are excluded. Writes include commit. Read results are consumed. "
              "Reopening is not a cold OS cache. The window and indexed range use the first 1,000 IDs.",
              f"- NumPy uses {min(LIMIT_NUMERIC, cfg['rows']):,} rows with NULL masks. "
              "DecentDB insert_columns/fetchnumpy versus SQLite Python tuple conversion including its cost. "
              "This measures end-to-end driver behavior, not just the storage engine.",
              "- Search uses identical matching IDs for a controlled vocabulary. SQLite FTS5 stores a "
              "separate copy; DecentDB indexes the base table. BM25 scores and tokenizer semantics "
              "are not equivalent. Check raw plans to see whether an index was used.",
              "- Both serialize writes. The queue probe is separate from direct-write timing. "
              "SQLite ships with Python and has mature tooling; a DecentDB deployment adds a native "
              "wheel and a beta-classified package. Confirm platform support, package provenance, "
              "upgrade and file compatibility, vendor support and maintenance before a pilot.",
              "- Review Apache-2.0 obligations versus SQLite public domain, encryption and key management, "
              "access controls, diagnostics, backup retention and operational ownership. Test application SQL, "
              "a reversible export/import and restore across versions before switching. No migration, "
              "security certification, network storage or hardware crash guarantee is implied.", "",
              "References: [DecentDB release](https://pypi.org/project/decentdb/3.1.0/), "
              "[write coordination](https://decentdb.org/user-guide/write-concurrency/), "
              "[Python driver](https://github.com/sphildreth/decentdb/blob/v3.1.0/docs/api/python.md), "
              "[SQLite WAL](https://sqlite.org/wal.html), [SQLite licensing](https://sqlite.org/copyright.html).",
              "", "## Reproduction", "", "```powershell", report["command"], "```", "",
              "```json", json.dumps(env, indent=2), "```", "",
              "See `samples.csv` for trial measurements and `results.json` for configuration, raw "
              "operation latencies, plans, checks, search ranking examples and worker records.", "",
              "## Executable examples and observed results", ""]
    for probe in report["features"]:
        lines += [f"### {probe['name']} ({probe['engine']})", "", "```text",
                  *probe["example"], f"Expected: {probe['expected']}",
                  f"Observed: {probe.get('observed','not tested')}", "```", ""]
    for item in report["plans"]:
        lines += [f"### {item['case']} ({item['engine']})", "", "```sql", item["sql"], "```",
                  "```text", *(" ".join(map(str, row)) for row in item["plan"]), "```", ""]
    return "\n".join(lines)


def save(folder, report):
    report["summary"] = summarize(report["samples"], report["config"]["repeats"])
    report["decisions"] = decisions(report)
    (folder / "results.json").write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    with (folder / "samples.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=("engine", "trial", "track", "case", "count",
                                                   "unit", "ns", "per_second"), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(report["samples"])
    (folder / "report.md").write_text(markdown(report), encoding="utf-8")


def main():
    args = arguments()
    args.output.mkdir(exist_ok=True, parents=True)
    folder = Path(tempfile.mkdtemp(prefix=f"{args.profile}-", dir=args.output))
    command = r"uv run --python 3.13 .\compare_databases.py " + " ".join(
        "'" + arg.replace("'", "''") + "'" for arg in sys.argv[1:])
    report = {
        "started": datetime.now(timezone.utc).isoformat(), "command": command, "complete": False,
        "config": {**vars(args), "output": str(args.output)},
        "samples": [], "errors": [], "features": [], "plans": [], "storage": [],
        "recovery": [], "contention": [], "qualified_join": [], "search": [],
    }
    try:
        report["environment"] = environment(folder)
        with tempfile.TemporaryDirectory(dir=folder) as root:
            run_checks(Path(root), args, report)
    except ERRORS + (KeyboardInterrupt,) as exc:
        Trial("runner", 0, report).error("run", exc)
    finally:
        save(folder, report)
    for workload, result in report["decisions"].items():
        print(f"{workload}: {result['verdict']}")
    print(f"Reports: {folder}")
    return int(not report["complete"] or any(e["required"] for e in report["errors"]))


if __name__ == "__main__":
    sys.exit(main())
