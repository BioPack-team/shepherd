# arax: where an in-process ARAX query spends its time

What limits the `arax` worker's throughput when it runs ARAX in-process
(`parameters.arax_internal: true`, DEC-14), and what would raise it without
giving the worker more CPU? This benchmark runs synthetic queries through the
real `ARAXQuery` pipeline against a mock Retriever, one at a time (for a
per-action breakdown and profiles) and as a pool of query processes (for
throughput).

**Short answer.** A query is single-threaded Python between Retriever calls,
so the worker is CPU-bound on anything but small answers. Three things stand
out:

1. **The cyclic garbage collector is 40-50% of a large query's CPU.** Turning
   it off for the query (as `merge_message` and `aragorn.omnicorp` already do)
   gave 1.6-1.9x on the larger cases, with byte-identical answers and the same
   peak memory.
2. **Four small code inefficiencies are another 15-30%** on top of that
   (repeated Resultify runs, a loop-invariant recomputed per result, the
   ranker building every result graph three times, `deepcopy` of plain sets).
3. **The pool is sized by CPU count, but small queries mostly wait.** With
   Retriever at 1 s per call, a 4-slot pool on 4 CPUs used 26% of its CPU on
   a light workload; 12 slots gave 2.2x the throughput on the same CPUs.

Together, on 4 CPUs with a mixed workload: 72 queries/min as the worker is
now, 204 queries/min with GC off, the four fixes and a 12-slot pool.

Nothing in `shepherd_utils/arax` or the worker is changed by this benchmark;
the fixes are prototyped as monkeypatches (`prototype_fixes.py`) so they can
be measured.

## What is measured

`run.py` does what a pool child's `arax_query_task` does between loading the
query and saving the response: `ARAXQuery(...).query_return_message(query)`,
`to_dict()`, and the worker's serialization passes. Not included: Redis,
Postgres and the task hand-off.

Replaced by fakes:

- **Retriever**: `mock_retriever_server.py`, in its own process. It answers
  from `universe.py` (11,000 nodes, 250,000 edges, hub-heavy) with the parity
  tests' matching rules, and can add a fixed delay per call. The single-query
  runs use no delay, to isolate ARAX's own time; the pool runs use **1 s per
  call**, the upper bound assumed for Retriever.
- **Node Normalizer**: answered in-process at the HTTP call (`harness.py`),
  so `NodeSynonymizer`'s own code runs but no time is spent waiting. Real
  calls add wait time that is not in the numbers below (see "Node Normalizer").
- **ARAX data files** (NGD, tier0 overlay, xDTD, COHD, FDA drugs): small
  synthetic files in the real layouts, written by the parity tests' writers.

The KP cache is off (`ARAX_KP_CACHE_ENABLED=false`), as with
`parameters.bypass_cache`.

### Cases (`cases.py`)

| case | query | Retriever answer | results | KG edges kept |
|---|---|---|---|---|
| `one_hop_small` | disease `MONDO:50` -- chemical | 0.2 MB | 149 | 322 |
| `one_hop_medium` | disease `MONDO:5` -- chemical | 0.9 MB | 500 | 1,194 |
| `one_hop_large` | disease `MONDO:1` -- chemical | 7.1 MB | 500 | 2,868 |
| `one_hop_all` | disease -- anything | 0.6 MB | 392 | 527 |
| `two_hop_small` | disease -- gene -- chemical | 6.6 MB | 500 | 2,754 |
| `two_hop_medium` | disease -- gene -- chemical | 9.1 MB | 500 | 2,634 |
| `two_hop_ends` | disease -- gene -- chemical, both ends pinned | 0.7 MB | 119 | 624 |
| `inferred_treats` | chemical treats disease, `knowledge_type: inferred` | 0.9 MB | 322 | 1,135 |
| `inferred_treats_hub` | the same, for a hub disease | 7.1 MB | 344 | 1,789 |

Each runs the plan ARAX's query graph interpreter picks for it (Expand, NGD /
Jaccard overlays, `filter_kg`, Resultify with the ranker, `limit_number_of_results`).

## Running

```bash
pip install -r test-requirements.txt pyinstrument   # plus Shepherd's own dependencies
cd benchmarks/arax
export PYTHONHASHSEED=0

python run.py                                  # every case, per-action times
python run.py two_hop_medium --profile profiles     # pyinstrument call tree (text + html)
python run.py --gc off --digest gc.json        # a variant; compare its digest with the baseline's
python run.py --tuning '{"gc_during_query": true}'  # run as the worker does, with its switches; prints each one's cost
python run.py --fixes essence,copy,ranker,ngd --gc off
python concurrency.py --k 8 --mix mixed --n 40 # pool of 8 query processes, Retriever at 1 s
python node_normalizer_calls.py two_hop_medium # who asks the Node Normalizer what
```

The first run writes the synthetic data files to `data/` (about a minute).
Numbers below are from Python 3.12 (the image's version) on a 4-CPU machine,
the `arax` container's CPU limit.

## Results: one query

CPU seconds per query (wall time is the same to within a few percent: with a
zero-latency Retriever nothing waits):

| case | as is | GC off | four fixes | GC off + four fixes |
|---|---|---|---|---|
| `one_hop_medium` | 0.49 | 0.43 | 0.41 | 0.31 |
| `one_hop_large` | 3.45 | 1.79 | 2.77 | 1.47 |
| `two_hop_small` | 7.96 | 4.16 | 6.55 | 3.32 |
| `two_hop_medium` | 11.52 | 6.09 | 9.45 | 4.41 |
| `inferred_treats` | 0.79 | 0.56 | 0.69 | 0.51 |
| `inferred_treats_hub` | 3.36 | 1.96 | 3.27 | 1.70 |

Every variant's answer is the same as the baseline's (`--digest`: the whole
`message`, with the NGD / FET timestamps masked). Peak RSS is the same with GC
on and off (532 MB vs 538 MB after all nine cases).

Where the baseline time goes, by ARAXi action, for `two_hop_medium` (11.5 s):
the three NGD overlays 4.7 s, the ranker 3.4 s, Expand 1.8 s, Resultify 1.3 s.
Retriever's own time would add at most 2 s to that (two hops).

### 1. The garbage collector

ARAX loads Retriever's answer into its generated TRAPI model classes (about
125,000 objects for a 9 MB answer) and then allocates heavily in Resultify and
the ranker. Each full collection walks all of it, and collects almost nothing:
597 objects in 51 full collections over the nine cases.

The cases above were run with `gc.disable()` for the query. A collection
between queries, or relying on `POOL_MAX_TASKS_PER_CHILD` recycling, deals
with what cycles there are. `workers/merge_message/worker.py` (`gc.disable()`
around the pass) is the precedent; the natural place here is
`arax_query_task` (`workers/arax/worker.py`).

Note the per-action times of a run with GC on are unreliable: a collection's
pause lands in whichever action happened to trigger it.

### 2. Code hot spots

In the order they show up in the profiles. The first four are what
`prototype_fixes.py` patches. Together they take `two_hop_medium` from about
6.2 s to about 4.4 s with GC off; run to run the timings vary by about 0.3 s,
so the per-fix figures (three runs each) are rough.

- **`ngd`: each NGD overlay runs Resultify over the whole KG**
  (`Overlay/overlay_utilities.py`, `get_node_pairs_to_overlay`) to find which
  node pairs share a result. The two-hop templates run three NGD overlays in a
  row, so that is three full Resultify runs (plus Expand's and the final one:
  seven in `two_hop_medium`). The KG's required part does not change between
  them, only the overlays' own optional virtual edges are added, so one run
  can serve all three. The largest of the four: about 0.7 s.
- **`ranker`: every result's networkx graph is built three times**
  (`ARAX_ranker.py`, the `map(lambda scorer_func: ...)` in
  `aggregate_scores_dmk`): once per scorer (max flow, longest path, Frobenius
  norm), each a `MultiDiGraph.copy()` per result. The scorers only read the
  graphs. About 0.2-0.4 s.
- **`essence`: `_get_essence_node_for_qg(qg)` is called once per result**
  in `_get_results_for_kg_by_qg` (`ARAX_resultify.py`), and depends only on
  the query graph. 24,000 calls in `two_hop_medium`. About 0.3 s.
- **`copy`: `_copy_result_graph` is `copy.deepcopy`** of two dicts of string
  sets (`ARAX_resultify.py`), called per candidate result. A two-level copy
  does the same. About 0.1 s with GC off; much more with GC on, where the
  deep copies are 3.3 of 27 seconds under cProfile.
- **Loading a KP answer into the model classes** (`Expand/trapi_querier.py`,
  `_load_kp_json_response` -> `Message.from_dict`): about 0.13 s per MB of
  answer, 1.1 s of `two_hop_medium`. The generic recursive `_deserialize`
  re-resolves each attribute's type on every object. Not prototyped; it is
  the largest part of Expand and of what is left after the fixes above.
- **Expand's `_prune_kg`** (`ARAX_expander.py`): `deepcopy` of the whole KG,
  then Resultify, FET and the ranker over it, whenever a hop returns more
  nodes than the prune threshold. Not prototyped.
- **xDTD edge mappings** (`Infer/scripts/infer_utilities.py`,
  `_parse_edge_extras`): `json.loads` per edge row; 1.7 of 8.9 profiled
  seconds in `inferred_treats_hub` under GC. Mostly GC pauses: it disappears
  from the profile with GC off.
- **Not hot at these sizes:** the worker's `json.dumps` / `json.loads` /
  orjson passes over the final response (`_save_and_summarize`, 0.04 s for a
  4 MB response; results are capped at 500), and `to_dict()`.

### 3. Cold start of a pool child

The first query in a process takes about 0.7 s longer than later ones:
`NodeSynonymizer.__init__` builds the shared `bmt.Toolkit` (1.0 s profiled),
and BiolinkHelper and the blocklist load. `prepare_pool_child` only imports
the library, so each child pays this on its first query, and again after
every recycle (`POOL_MAX_TASKS_PER_CHILD`) or slot rebuild. Calling
`get_bmt_toolkit()` and `get_biolink_helper()` in the warmup would move it
off the query.

### Node Normalizer

Not timed here (the calls are faked), but counted: `two_hop_medium` asks for
5,933 CURIEs in 12 HTTP calls, of which 2,963 are distinct. `NodeSynonymizer`
caches per instance, and the port creates a new instance at each of its 16
call sites, so the second and third NGD overlays ask again for CURIEs the
first one already resolved. Batches of 2,500 are sent one after another. A
per-query cache shared by the instances would halve the lookups in the
two-hop plans; `ARAX_NODE_NORMALIZATION=query_nodes` (DEC-34) removes these
call sites' lookups altogether.

## Results: a pool of query processes

`concurrency.py` starts K processes, each running one query at a time (a
`ProcessPoolManager` slot), submits 40 queries at once and reports queries
per minute. Retriever takes 1 s per call. All on 4 CPUs.

| workload | variant | K=4 (now) | K=8 | K=12 |
|---|---|---|---|---|
| `light` | as is | 155 (26% CPU) | 267 | 336 (57% CPU) |
| `mixed` | as is | 72 (51% CPU) | 104 | 104 |
| `mixed` | GC off | 98 | 151 | |
| `mixed` | GC off + fixes | 104 | 170 | 204 |
| `heavy` | as is | 29 (79% CPU) | 31 | 32 |
| `heavy` | GC off | 47 | 63 | |
| `heavy` | GC off + fixes | 52 | 69 | |

`light` is small and medium one-hops (about 0.2 s of CPU and 1-2 s of waiting
each), `heavy` is the four large cases, `mixed` is 60% light. The mixes are
assumptions, not a measured production mix.

What this says about parallelism:

- **The pool is sized to the CPU count** (`resolve_pool_workers`), which is
  right only when every query is CPU-bound. A slot waiting on Retriever (or
  the Node Normalizer) holds a whole process and no CPU. On the light mix the
  4 CPUs sit 74% idle with a full pool.
- **More slots than CPUs helps as far as the workload waits**: 2.2x on
  `light`, 1.4x on `mixed`, nothing on `heavy` as is. `POOL_MAX_WORKERS`
  already allows it (it also sets how many tasks the worker takes at once).
- **The cost is memory, not CPU**: each slot is a process with ARAX loaded
  (about 280 MB after one small query here) plus its query's KG. The container's 12 GB assumes
  3 GB per child for the largest answers, so more slots need either a lower
  per-child ceiling or accepting that several very large answers at once can
  hit the limit.
- **Cutting CPU per query is what raises the heavy end**, and it makes
  over-subscribing pay there too: with GC off the heavy mix goes from 29 to
  47 queries/min at K=4, and to 63 at K=8, because less of each query's time
  is CPU.
- **Inside one query there is little to run in parallel.** Hops are
  sequential by design (each hop's ids come from the one before), and with
  Retriever as the only KP (DEC-4) each hop is one request. The overlays
  after Expand are independent of each other in principle, but they are pure
  Python on shared objects, so threads would not help and processes would
  have to copy the KG.

## Checked against real traces

Three OTEL traces of real `knowledge_type: inferred` treats queries through the
worker (small 1.4 s, medium 12.1 s, large 30.5 s) agree with the shape above
and correct it in four places. Where each query's wall time went:

| | small | medium | large |
|---|---|---|---|
| Retriever answer from Gandalf | 109 edges, 0.6 MB | 2,591 edges, 12 MB | 8,994 edges, 113 MB |
| waiting on Retriever | 0.08 s (6%) | 1.9 s (16%) | 6.7 s (22%) |
| waiting on the Node Normalizer | 0.57 s (41%) | 1.6 s (13%) | 4.0 s (13%) |
| waiting on SmartAPI / GitHub (first query in the child) | | 1.4 s (12%) | |
| reading and loading Retriever's answer | 0.02 s | 0.5 s (4%) | 7.2 s (24%) |
| NGD overlay, own work | 0.35 s (25%) | 1.7 s (14%) | 5.5 s (18%) |
| Resultify (all runs) + ranker | 0.2 s | 1.4 s (12%) | 3.6 s (12%) |
| xDTD | 0.05 s | 2.4 s (20%) | 0.8 s |

- **Retriever is not within 1 s on large answers.** Gandalf answered the large
  query in 0.86 s; Retriever took 6.7 s around it, handling a 113 MB result.
  That is outside this worker, but it is the largest single item.
- **Real edges are far heavier than the synthetic ones** (about 12 KB each from
  Gandalf, against under 1 KB here), so reading and loading the answer into
  the model classes is 7.2 s of the large query, not the 1 s measured here:
  1.9 s between the HTTP response and the end of `arax.kp.request` (reading
  and parsing the body), then 5.3 s in `arax.expand.kp`. This is the largest
  ARAX-side cost and moves to the top of the code list.
- **NGD's own work is 5.5 s on the large query** after its Node Normalizer
  calls return, against 0.3 s here for as many node pairs. The real
  `curie_to_pmids` / `curie_ngd` files are what differ; it needs a profile
  against them.
- **The Node Normalizer wait is real**: 41% of the small query, 13% of the
  others, in up to five sequential calls. NGD's lookups are most of it (3.5 s
  on the large query, two 2,500-CURIE batches sent one after the other).
- **The cold first query costs more than estimated**: the medium trace is a
  child's first task, and spends 1.3 s fetching the KP list from
  smart-api.info and about 1.6 s more in xDTD than the large query does.
- The four prototyped fixes address Resultify and the ranker, about 12% of
  these queries, so they matter less on single-hop inferred queries than on
  the two-hop cases above.
- NGD's Resultify run logs a warning for every edge with a support graph
  (12,583 on the large query), because the sub-message it builds carries no
  auxiliary graphs.

Waiting is 35-47% of all three queries, which supports a pool larger than the
CPU count. The traces cannot show garbage-collection time; a `gc.callbacks`
timer reported as a span attribute on `arax.query` would.

## xCRG

`connect(action=xcrg)` runs the `catrax-xcrg` package (1.0.1.dev2, DEC-25). A
real inferred MVP2 query under load spent 112 s in it after its seven
Retriever calls had returned (6 s), all CPU. `xcrg_bench.py` reproduces the
shape: 487 TFs in 6 batches, about 68,000 two-hop results in, 500 answers over
21,000 edges out (39 MB). The Retriever answers and the NGD / PMID databases
are synthetic.

```bash
python xcrg_bench.py --profile profiles                 # baseline, with a call tree
python xcrg_bench.py --fixes filter,merge,copy,ngd,bindings --digest fixed.json
python xcrg_bench.py --patched --digest patched.json    # the worker's own patches (xcrg_unpatched off)
```

Where the 42 CPU-seconds go, by what removing each cost alone saves (the
profiler inflates deep copies, so these are from unprofiled runs):

| Saved alone | What | Why |
|---|---|---|
| 12-13 s | `get_ngd_score` | Parses a chemical's whole NGD adjacency list into a dict of floats to read one entry, for every candidate answer (9,000 here). |
| 8-13 s | `_filter_inferred_response` | Deep-copies a whole Retriever message to drop a few results from it. |
| 5-7 s | `merge_filtered_responses` | Deep-copies every node and edge of every answer, twice: once merging the TF batches, again merging that with the direct answer. |
| 0-1 s | `copy_retriever_edge_and_nodes` | Deep-copies each supporting edge every time a result references it. |
| none measurable | `get_edge_bindings` | Deep-copies each edge binding it reads. |

Together they save 32 s. What is left (10 s) is parsing the answers
(pydantic), de-duplicating results by their JSON text, and scoring.

`xcrg_fixes.py` holds five prototype fixes as monkeypatches on the package.
The answer is byte-identical with all five (apart from the NGD edges'
creation timestamp, which differs between any two runs):

| Fixes | CPU | Wall | Peak RSS |
|---|---|---|---|
| none | 42 s | 45 s | 2.5 GB |
| `filter` | 29-34 s | | |
| `merge` | 35-37 s | | |
| `ngd` | 29-30 s | | |
| `copy` | 41-42 s | | |
| `bindings` | no measurable change alone | | |
| all five | 10 s | 13-14 s | 1.4-1.5 GB |

About 3.5 s of each wall time is the mock Retriever building its answers.
The collector is off in these runs, as in the worker.

`--no-reverse` turns the `xcrg_ngd_reverse_lookup` switch off (one NGD row per
pair). The synthetic NGD database is not symmetric (only the answers' rows name
the pinned gene), so the digest differs with it here; it measures the time, and
says nothing about the real database.

The five fixes now ship behind the `xcrg_unpatched` tuning switch
(`shepherd_utils/arax_xcrg_patches.py`, DEC-36, `docs/ARAX_TUNING.md`);
`--patched` runs those and gives the same answer and times as `--fixes` with
all five. `xcrg_fixes.py` stays for timing one fix at a time.

Limits: the real query took 112 s on 37,000 results, the benchmark 42 s on
68,000, so real edges are several times heavier than the synthetic ones. Deep
copies scale with edge size, so the copy fixes should gain at least as much on
real data, but that is not measured. The NGD share depends on the real
adjacency lists' length, which this benchmark guesses (2,000 neighbors on
average).

## Savings report on real queries

`savings/` runs real queries (lookup, MVP1, MVP2 in each direction; small,
medium and large) through every tuning change on its own and all together, and
writes the table of what each one saves and whether the answer changes. See
`savings/README.md`.

## Suggested order

1. **Done** (DEC-35, `docs/ARAX_TUNING.md`): the collector is off during a
   query in a pool child (`ARAX_GC_DURING_QUERY`), with a collection after the
   response is saved, and GC time is on the `arax.query` span so real traces
   can confirm the gain.
2. Raise the pool above the CPU count (`POOL_MAX_WORKERS`, e.g. 8 on 4 CPUs)
   once memory per child is confirmed on real traffic.
3. Node Normalizer: `ARAX_NODE_NORMALIZATION=query_nodes` if its parity run
   (docs/ARAX_PARITY_RUN.md, section 4) allows, otherwise a per-query cache
   and concurrent batches.
4. Reading and loading Retriever's answer: a faster JSON parser for the body
   and a faster `Message.from_dict`.
5. Profile NGD against the real data files.
6. Warm xDTD, `bmt` and BiolinkHelper in `_warm_pool_child`. The KP list is
   **done** differently: it is no longer fetched (`ARAX_SMARTAPI_KP_LIST`,
   DEC-35).
7. The four prototyped fixes. They touch files kept diffable against upstream
   ARAX (`shepherd_utils/arax/README.md`), so each needs a line in its file's
   header; answers were identical on all nine cases, and the parity tests
   should confirm it.

## Limits of this benchmark

- The graph is synthetic. Real Retriever answers have more attributes per
  edge and more support graphs, which makes deserialization and GC cost more,
  not less.
- Retriever's and the Node Normalizer's real latencies are not measured;
  Retriever is fixed at 1 s for the pool runs. The real traces above show
  both taking longer on large answers.
- Pathfinder queries are not covered; xCRG has its own benchmark (above).
- Throughput runs are a saturating burst of 40 queries, one run each;
  expect a few percent of noise.
