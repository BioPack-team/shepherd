# End-to-end: one ARAGORN creative query through the real stack

The other benchmarks time one worker's code in-process. This one runs the
whole pipeline: the API server, every worker of ARAGORN's inferred-query
workflow and a fake Retriever, natively (no Docker), on a real Redis and
Postgres. It measures what a client sees and where the time goes between
the hops.

- **`run.py`** generates the workload (`benchmarks/merge_message/gen_messages.py`:
  a "what treats T2D" query whose lookup fans out to the direct lookup plus
  one sub-query per AMIE rule). It also builds synthetic omnicorp stores for
  the workload's curies, starts the stack and sends queries to
  `/aragorn/query`. Then it reports:
  - each query's wall time;
  - every worker's task durations (the `monitor:task_durations:*` lists);
  - a per-query timeline from the query's own log entries
    (`out/logs/timeline_<i>.json`).
- **`fake_retriever.py`** acknowledges each lookup with 200. It then POSTs the
  canned callback whose query graph matches, after `--delay` + up to
  `--jitter` seconds.
- **`spy_report.py`** summarises `--py-spy` profiles (speedscope, one per
  process, pool children included): busy seconds, plus the top inclusive and
  self frames.

## Running it

You need a Redis on 6379 (password `supersecretpassword`, the settings
default) and a Postgres on 5432 (user `postgres`, trust auth) with
`shepherd_db/init_db.sql` applied. Then:

```sh
python benchmarks/e2e/run.py --queries 8                      # 20 rules x 1000 results
python benchmarks/e2e/run.py --rules 40 --results 2000 --queries 8
python benchmarks/e2e/run.py --delay 1 --jitter 4             # retrieval latency
python benchmarks/e2e/run.py --py-spy --queries 3             # + profiles (pip install py-spy)
python benchmarks/e2e/spy_report.py out/py-spy/*.speedscope.json
```

`--scorer rust` runs the Rust scorer if `aragorn_score_rs` is installed. The
run flushes Redis (`FLUSHALL`) first, so don't point it at a Redis you care
about.

## Results (2026-12-16, 4-core cloud VM, Python 3.12, localhost Redis/Postgres)

`--rules 40 --results 2000`: 11 callbacks (49 MB of JSON), merged into 20k
results; the delivered response is 10.7 MB (500 results, 12k edges). There is
no retrieval delay, so this is Shepherd's own overhead.

**Cold vs warm.** Over 8 queries in a row, wall times were 8.3, 7.1, 6.6,
6.3, 5.0, 4.5, 4.4 and 4.4 s. The first few queries are slow because each
pool slot spawns its child on its first task, and that child re-imports the
worker. That is ~0.7 s per child, half of it `translator_tom`'s pydantic
models (docstring extraction via `ast.parse`). A freed slot goes to the back
of the queue, so successive tasks land on different, still-cold slots.

Timeline of a warm query (4.4 s):

| span | s | what |
|---|---|---|
| intake → lookups submitted | 0.04 | server, `aragorn`, `aragorn.lookup` |
| callbacks arrive → merged | 0.15 → 1.41 | merge_message: one pass of 10 callbacks, 1.24 s |
| hand-off → omnicorp starts | 0.16 | lookup wakes, wraps up; omnicorp child loads |
| omnicorp overlay | 0.15 | + its save |
| omnicorp save → score done | 1.8 | score child load + Python scorer |
| score save → tail done | 0.7 | sort + top-n + orphans in one hop; mostly load/save |
| finish_query + sync reply | 0.1 | |

Task medians (8 queries): aragorn.score 2.75 s, merge 1.2-2.2 s,
aragorn.omnicorp 0.83 s, tail 0.52 s, finish_query 6 ms.

**Experiment: GC paused in the scorer and in `get_message`'s parse.** The
change was `@with_gc_paused` on `aragorn_score` plus `gc.disable()` around
`orjson.loads`. aragorn.score's median fell from 2.75 s to **1.85 s
(−32%)**. Warm wall times went from 4.4 to ~4.2 s. The experiment was
reverted; it is not in the tree.

**After prewarming every pool, zstd level 1 with threads, and Rust as the
default scorer (2026-12-17).** Same workload, both runs with
`--scorer rust`:

| | first query | warm queries | median | omnicorp task | score task |
|---|---|---|---|---|---|
| before | 6.3 s | 3.2-3.5 s | 4.17 s | 1.04 s | 0.67 s |
| after | 4.5 s | 2.9-3.2 s | 3.11 s | 0.58 s | 0.28 s |

The first query still costs about 1.5 s more than a warm one: the
long-lived worker processes warm their own caches and connections on it.
