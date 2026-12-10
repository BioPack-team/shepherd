# ARAX tuning switches

Things upstream ARAX does on every query that Shepherd's in-process port can
run without. Each is a switch: `true` keeps the upstream behaviour, `false`
turns it off. The aim is a list to take to the ARAX team: what can be turned
off with no regression, and what each one saves.

- Code: `shepherd_utils/arax_tuning.py` (the switches), `workers/arax/worker.py`
  (`arax_query_task` applies and records them).
- Decision record: DEC-35 in `docs/ARAX_PORT_BASELINE.md`.
- The Node Normalizer switch (DEC-34) predates this registry and has four
  modes rather than two; it is listed here so the list is complete.

## The switches

| Switch | Setting (env) | Default | On = upstream behaviour | Off changes | Measured saving when off |
|---|---|---|---|---|---|
| `smartapi_kp_list` | `ARAX_SMARTAPI_KP_LIST` | `false` | Expand asks smart-api.info for the TRAPI 2.0 KPs at this maturity (cached an hour per pool child) and lists each one as "Skipped" in the query plan (DEC-12). | The query plan lists only `infores:retriever`. Nothing else: no KP but Retriever is ever queried either way (DEC-4), and results, scores and the knowledge graph don't depend on the list. `expand()`'s auto-documentation lists only Retriever as a KP. | 1.28 s on the first query of a pool child and once an hour after (real trace, medium query). One outbound dependency fewer: with the switch on, a slow smart-api.info delays the query. |
| `gc_during_query` | `ARAX_GC_DURING_QUERY` | `false` | Python's cyclic garbage collector runs while the query does. | The collector is disabled in the pool child from the start of ARAX's work until the response is saved, then one collection runs and what survives is frozen (`gc.freeze`). Reference counting still frees everything that isn't a cycle. Answers are byte-identical. | 30-45% of a large query's time (benchmark, below). |
| `xcrg_unpatched` | `ARAX_XCRG_UNPATCHED` | `true` | xCRG (`connect(action=xcrg)`) runs as the `catrax-xcrg` package ships it: it deep-copies the Retriever answers when filtering and merging them and when building the final graph, and parses a whole NGD adjacency list per candidate answer. | Five of the package's functions are replaced by ones that copy shallowly, merge by reference and read the NGD score from the row's text (`shepherd_utils/arax_xcrg_patches.py`, DEC-36). The answer is the same in the unit test and the benchmark. **On by default**: not yet confirmed on real queries. | 45 CPU-seconds become 11 and peak memory 2.5 GB becomes 1.4 GB on the synthetic trace-sized query (below). |
| `xcrg_ngd_reverse_lookup` | `ARAX_XCRG_NGD_REVERSE_LOOKUP` | `true` | To rank an answer xCRG looks up its NGD with the pinned node in one node's adjacency row and, finding none, in the other node's row ("cheap insurance" for a database "expected to be symmetric", in the package's words). | One row is read per pair: the pinned node's once the patch can tell which it is (the node in every pair), which the package then serves from its cache. Works with `xcrg_unpatched` on or off (DEC-37). **The database is not fully symmetric**: in the savings benchmark the second row had a score the first lacked in up to 12% of a query's pairs, always the pinned node's row, which is the one this reads. A score that only the other node's row has would be missed. **On by default.** | 12 real MVP2 queries: 25–38% of wall time (mostly disk reads), 12–20% of CPU; the answers identical in all 12. |
| Node Normalizer (DEC-34) | `ARAX_NODE_NORMALIZATION` | `on` | The port asks the Node Normalizer for every CURIE. | `off` / `query_nodes` take CURIEs as already normalized. Can change answers; see `docs/ARAX_PARITY_RUN.md` section 4. | Not settled: 0.57 / 1.6 / 4.0 s of waiting on the small / medium / large real traces. |

`xcrg_unpatched` only goes off with `catrax-xcrg` 1.0.1.dev2 installed, the
release the replacements are written against. With any other version the
package runs as it is, a warning is logged, and the span shows the switch as
on. A test fails if the pin moves without the patches being revisited.

`gc_during_query` only goes off in a pool child, which runs one query at a
time. A worker without a pool runs queries on threads of its own process and
leaves the collector on; the span then shows the switch as on.

## Setting a switch

- For the worker: the env variable on the `arax` service (`compose.yml`).
- For one query: `parameters.arax_tuning`, an object of switch name to
  boolean. Anything that isn't a boolean is ignored.

```json
{"parameters": {"arax_internal": true, "arax_tuning": {"gc_during_query": true}}}
```

So the same query can be run both ways against one deployment, e.g. with
`scripts/arax_compare.py --port-params '{"arax_tuning": {"smartapi_kp_list": true}}'`.

## What is recorded

On every in-process query's `arax.query` span:

| Attribute | Meaning |
|---|---|
| `arax.tuning.<switch>` | Whether the switch was on for this query. |
| `arax.tuning.<switch>.cost_ms` | Time the behaviour took in this query. 0 when off, and 0 when on but idle (a cached KP list). |
| `arax.tuning.<switch>.remaining_ms` | With the switch off, time its replacement took: the catch-up collection for `gc_during_query`, the patched functions for `xcrg_unpatched`. 0 otherwise. |
| `arax.xcrg.<function>.calls`, `.ms` | For an xCRG query, in either mode: calls of and time in each of the five functions (`filter`, `merge`, `copy_edge`, `edge_bindings`, `ngd_score`). They add up to the switch's `cost_ms` or `remaining_ms`. |
| `arax.xcrg.ngd.*` | With `xcrg_unpatched` off: what the NGD lookups met. Rows read as text and their size (`rows`, `row_chars`); how each row lookup was answered (`from_text`, `not_named`, `no_row`, `from_cache`, `parsed_once` for the pinned node's row, `package_parse` for an unexpected layout); time in SQLite for the text reads (`sql_ms`) and in the package's parse (`parsed_once_ms`, `package_parse_ms`); pairs that went on to the second node's row (`reverse_lookups`, `reverse_ms`) and how many found a score there (`reverse_found`: rows that lack a score the other row has). |
| `arax.gc.collections`, `arax.gc.pause_ms` | Collector passes during the query and their total time (`pause_ms` is `gc_during_query`'s cost). |
| `arax.gc.deferred_collect_ms` | With the collector off: the one collection after the response is saved. Inside the span, so it is part of the query's recorded time. |

Every in-process query also records whether it was computing or waiting
(`shepherd_utils/process_usage.py`), from the start of ARAX's work to the
saved response:

| Attribute | Meaning |
|---|---|
| `arax.process.cpu_ms`, `wall_ms`, `cpu_share` | CPU time the pool child used against the time that passed. A share near 1 is a query that was computing; well under 1, one that was waiting. |
| `arax.process.involuntary_switches`, `voluntary_switches` | Times the kernel took the CPU away from the child, and times the child gave it up (blocking I/O). |
| `arax.process.major_faults`, `block_reads` | Pages read back from disk, and disk blocks read. |
| `arax.process.max_rss_mb` | The child's peak memory so far. |
| `arax.process.cgroup.throttled_ms`, `throttled_periods` | Time the container was stopped for using up its CPU limit. |
| `arax.process.cgroup.cpu_stalled_ms`, `io_stalled_ms`, `memory_stalled_ms` | Time some process in the container was stalled waiting for a core, for I/O, or for memory. |
| `arax.process.cgroup.memory_mb`, `memory_limit_mb` | The container's memory at the end, and its limit if it has one. |

The container's counters cover all of its processes, so concurrent queries
share them.

The saving of a switch is therefore the `cost_ms` of queries run with it on,
less the `remaining_ms` of queries run with it off. For `xcrg_unpatched`,
`cost_ms` is the time in the five functions as the package has them, and
`remaining_ms` the time in their replacements.
To size one on real traffic, turn it on for a sample of queries (the
parameter) and read the attribute; no before/after comparison is needed. A
failed query records the same attributes.

## Measurements

Synthetic benchmark (`benchmarks/arax`, Python 3.12, 4 CPUs, both runs of each
case, time from query start to a response ready to save):

| Case | GC on | of which GC | GC off | Catch-up collection |
|---|---|---|---|---|
| one_hop_medium | 0.61 s | 0.17 s | 0.42 s | 10 ms |
| one_hop_large | 3.07-3.22 s | 1.0-1.2 s | 2.13-2.28 s | 20 ms |
| two_hop_small | 8.1-8.9 s | 3.3-3.9 s | 4.5 s | 20-26 ms |
| two_hop_medium | 11.6-12.5 s | 5.0-5.3 s | 6.4-6.5 s | 29-33 ms |
| inferred_treats_hub | 3.8-4.5 s | 1.3-1.5 s | 2.6-3.3 s | 15-19 ms |
| one_hop_small, one_hop_all, two_hop_ends | 0.1-0.4 s | 6-170 ms | 0.1-0.3 s | 2-5 ms |

- Answers: the message of all nine cases hashes the same with both switches on
  and both off.
- Memory: peak RSS is the same or slightly lower with the collector off
  (510 MB against 520 MB after all cases). ARAX's garbage is almost all freed
  by reference counting; the collector was walking live objects.
- The first catch-up collection in a child takes about 0.1 s (it walks
  everything imported); later ones only walk what the query left.
- `smartapi_kp_list` costs nothing in the benchmark, which fakes the KP list.
  Its number is from a real trace.

Not yet confirmed on real traffic: the GC share. The three real traces taken
before this change don't show the collector at all. The span attributes above
are there to confirm it: run real queries with
`{"arax_tuning": {"gc_during_query": true}}` and read
`arax.tuning.gc_during_query.cost_ms`.

### xCRG

`benchmarks/arax/xcrg_bench.py`: a synthetic inferred MVP2 query the size of a
real one that spent 112 s in xCRG (487 TFs in 6 batches, 68,000 two-hop
results in, 500 answers over 21,000 edges out).

| | CPU | In the five functions | Peak RSS |
|---|---|---|---|
| `xcrg_unpatched: true` | 45 s | 37 s | 2.5 GB |
| `xcrg_unpatched: false` | 11 s | 2.4 s | 1.4 GB |

The answer is byte-identical apart from the NGD edges' creation timestamp.
Real Retriever edges are heavier than the synthetic ones, and the real NGD
adjacency lists' length is a guess here, so the real saving is to be read from
traces: run the same xCRG query with the switch on and off and compare
`cost_ms` with `remaining_ms`, and the answers.

## Measuring the savings

`benchmarks/arax/savings` runs a set of real queries with each switch off on
its own and all together, and reports the time, CPU and memory each saves and
whether the answer is still the baseline's (`benchmarks/arax/savings/README.md`).
A switch added to `SWITCHES` is included without further work.

## Adding a switch

1. A `Switch` in `SWITCHES` (`shepherd_utils/arax_tuning.py`) and its boolean
   in `shepherd_utils/config.py`, named `arax_<switch>`.
2. At the behaviour: `if arax_tuning.enabled("<switch>")`, and
   `with arax_tuning.timed("<switch>")` around the work it does when on, so its
   cost is recorded.
3. A line in the changed file's header if it is under `shepherd_utils/arax/`,
   a row in the table above, and a DEC entry if the default departs from
   upstream.
4. The parity runners (`tests/unit/arax/*/run_port.py`) turn the switch on if
   the goldens need the upstream behaviour.
