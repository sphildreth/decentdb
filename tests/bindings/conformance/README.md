# Cross-Binding Cursor Conformance

`cursor_conformance.sql` is the shared seed/query fixture used by the C, Python,
and Node streaming tests. It exercises a prepared join, ordered rows, and early
close.

- C: `tests/bindings/c/row_view_smoke.c`
- Python: `bindings/python/tests/test_cursor_streaming.py`
- Node.js: `bindings/node/decentdb/test/streaming.test.js`

Run them separately (the C test needs a built `libdecentdb`):

```bash
bash tests/bindings/c/run.sh
(cd bindings/python && python -m pytest tests/test_cursor_streaming.py -q)
(cd bindings/node/decentdb && node --test test/streaming.test.js)
```

The existing per-binding `bench_fetch` programs are the performance gate
inputs. Compare streaming/batch iteration against each binding's materialized
baseline on the same large fixture; the agreed tolerance is no more than 2x the
native C row-view fetch for the same row count, and no measurable regression on
small result sets (streaming setup must stay below 1 ms of added overhead).
Targets are tracked in `docs/api/binding-capability-matrix.md`; the matrix is the
compatibility source of truth, not a stable ABI contract.
