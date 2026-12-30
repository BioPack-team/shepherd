# Where an ARAX query's time goes

Runs a set of real queries through the in-process ARAX port, one at a time,
and writes a report: per query, the wall time, CPU time and memory, and where
the time went, step by step. Each query also runs in the other Node
Normalizer modes, with what each saves and whether the answer is still the
baseline's.

The numbers in `docs/ARAX_PERFORMANCE.md` were measured with this benchmark
while each change there was still behind a switch, as one variant per switch.

## Running it

The benchmark needs what the `arax` worker needs: ARAX's data files and a
Retriever. Run it from a checkout, inside the worker's image, so it has the
worker's settings, CPU and memory limits:

```sh
cp benchmarks/arax/savings/queries.example.json queries.json   # then put your CURIEs in
docker compose run --rm -v "$PWD":/repo -w /repo -e PYTHONPATH=/repo arax \
    python benchmarks/arax/savings/run.py queries.json --out savings_results
docker compose run --rm -v "$PWD":/repo -w /repo arax \
    python benchmarks/arax/savings/report.py savings_results --csv savings_results/runs.csv \
    > savings_results/report.md
```

Stop the `arax` worker's own queries while it runs (or run on a quiet
machine): another query on the same cores or disk shows up in the times.

To try the scripts without any of that, on the synthetic data and mock
Retriever of `benchmarks/arax`:

```sh
PYTHONHASHSEED=0 python benchmarks/arax/savings/run.py --offline --out /tmp/savings
python benchmarks/arax/savings/report.py /tmp/savings
```

### The queries

`queries.json` gives one entry per query type and size:

```json
{
  "mvp1": {"small": "MONDO:...", "medium": "MONDO:...", "large": "MONDO:..."},
  "mvp2-increased": {"small": "NCBIGene:...", "...": "..."}
}
```

| Type | The CURIE is | Query |
|---|---|---|
| `lookup` | a disease | chemicals `treats_or_applied_or_studied_to_treat` it (one hop, not inferred) |
| `mvp1` | a disease | what treats it (inferred) |
| `mvp2-increased`, `mvp2-decreased` | a gene | chemicals that increase / decrease its activity or abundance (inferred) |
| `mvp2-chem-increased`, `mvp2-chem-decreased` | a chemical | genes whose activity or abundance it increases / decreases (inferred) |

The inferred queries are the ones `scripts/run_query.py` sends. An entry can
also be a whole TRAPI query, `{"file": "my_query.json"}` or `{"query": {...}}`,
under any type and size label.

### Options

| Option | |
|---|---|
| `--repeats N` | Counted runs per variant (default 3). More runs, less noise. |
| `--only mvp1 lookup/large` | Only these types or queries. |
| `--variants node_normalization=off` | Only these variants (and the baseline). |
| `--live` | No tape: every run asks Retriever itself. |
| `--retriever-latency 1` | Wait this many seconds before each taped Retriever answer, not the time it took when recorded. |
| `--keep-answers` | Keep every run's whole response (`runs/*.answer.json.gz`). |
| `--timeout S` | Give up on a run after this long (default 1800). |
| `--profile` | After the counted runs, one more run of the baseline per query under a profiler, for the time per function (`profiles/*.txt` and `.html`; `*.full.txt` is the same tree with the frames inside libraries such as xCRG kept). It uses pyinstrument, installing it into `deps/` under `--out` if the image doesn't have it (cProfile's table if that fails). Slower, so never counted. Can be added to a finished benchmark. |

A run already in `--out` is not repeated: an interrupted benchmark continues,
and queries or variants can be added to an existing result later.

## How it measures

- **One run, one process.** Each run starts a new process set up as the
  worker's prewarmed pool children are (ARAX imported and instrumented), then
  does what `arax_query_task` does for a query, except the database read and
  write (`child.py`).
- **Variants.** `baseline` is the worker as it is, the Node Normalizer on
  (`parameters.arax_node_normalization`). Then each other Node Normalizer
  mode: `query_nodes` and `off`. `xcrg_search_graph=off` is the worker without
  xCRG's search graph (`arax_xcrg_search_graph/`), so MVP2's two-hop queries
  are not narrowed; the baseline uses the graph when there is one, and each
  MVP2 run prints how many candidates it asked about.
- **Retriever on tape.** A recording proxy (`tape_proxy.py`) stands in front
  of Retriever. The first run of a query (a discarded warm-up, which also
  loads the databases' pages) records each answer and how long it took; every
  later run gets the same answer after the same wait. A variant that sends
  Retriever a request not yet on the tape is run again once it is. The Node
  Normalizer is called live: its cost is what the variants measure.
- **ARAX's cache bypassed.** ARAX keeps Retriever's answers, and whole xCRG
  answers, in Redis for days, so a repeated query skips most of its work.
  Every run sets `parameters.bypass_cache` (as a first-time query behaves);
  `--arax-cache` leaves the cache on, to measure a repeated query instead.
- **Rounds.** Each round runs every variant once, so drift over the
  benchmark's duration spreads over all of them.
- **What is kept per run** (`runs/*.json.gz`): wall and CPU time, peak
  memory and the other `process_usage` counters; every span (the ARAXi steps,
  each HTTP request) with its wall and CPU time; the query span's attributes;
  and a summary of the answer.

## The report

- **Summary**: per query, its results and the baseline's time and memory.
- **Where the time goes**: per query, the baseline's wall time split over the
  query's steps (Expand, xCRG's Connect, Resultify, the ranker, ...), with
  the wait on Retriever and the garbage collection after the query.
- **What each change saves**: per variant, the time saved summed over the
  queries of each size, and in how many queries the answer is unchanged.
- **Each query**: every variant's times, saving and answer check; and where
  the baseline's time went: every step and the steps inside it (per hop, per
  request, `xcrg.run_query`) with wall and CPU time, the functions inside
  xCRG that the worker replaces, and the time waiting on each host.

Wall time well above CPU time in a step is waiting (a service, the disk). A
step's CPU time is the whole process's while the step was open, so steps
that ran at the same time each include the others'.

For the time per function inside a step, run with `--profile`.

Times are medians. A saving no larger than the spread of the baseline's or
the variant's own runs is marked `~`.

The answer check compares, with the baseline's first run: the results (their
node bindings) and their order, each result's score, and the knowledge
graph's nodes and edges (subject, predicate, object). Timestamps are ignored.
When the baseline's own runs differ from each other, a variant's difference
says so.

## Limits

- One query at a time. What a change does for many concurrent queries (CPU
  seconds are the better guide there) is not measured.
- It measures Shepherd's port of ARAX, not the ARAX service.
- Every run is a new process, so it pays what a pool child pays only on its
  first query (building the Biolink toolkit, about 2-3 s).
- A query whose Retriever answers are replayed doesn't load Retriever, so
  Retriever's own behaviour under load is not part of the times.
