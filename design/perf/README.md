# Benchmark performance mission records

These are the durable tracked snapshots of the bench_complex optimization
mission records, copied from the gitignored `.tmp/perf-iterate/` directory so
the history survives a clean checkout. Raw benchmark JSON files, explain
artifacts, probes and logs remain under `.tmp/perf-iterate/` and are not tracked.

Current scope: the Option 2 native Python statement/result fast path (ADR 0242,
DDB-148) for the five binding-dominated metrics — movie tag search, movie
watchlist, showdown upsert, keyset pagination and substring LIKE. The 13
durable-write/checkpoint/COW losses are handed off to DDB-147 and ADR 0239.
The branch baseline includes the merge of tag `v3.1.1`.
