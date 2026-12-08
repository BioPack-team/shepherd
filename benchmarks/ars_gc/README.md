# ars_gc: the cyclic garbage collector vs. the ARS pool children

Relay PR #909 raises the collector's thresholds to `100000,50,100` by
default in its web and Celery processes (`ARS_GC_THRESHOLD`), reporting that
parsing and merging large TRAPI responses spends much of its time in the
collector. Should Shepherd's ARS workers do the same, turn the collector off,
or something else?

**Short answer: turn it off for the duration of each pool call and back on
after** (`shepherd_utils.process_pool.with_gc_paused`, now on
`ars_premerge`'s `intake_in_child` and `ars_merge`'s
`merge_and_postprocess_in_child`; `merge_message` and `aragorn.omnicorp`
already pause it the same way). That gives the whole of the win, about
15-20% per query here. Upstream's thresholds give only part of it, and
leaving the collector off for the life of the process gains nothing more
while giving up the safety net.

## What is measured

`bench.py` runs the workers' real pool-child code, in one long-lived process
(as a pool child is), against an in-memory Redis: for each query, three ARA
responses (two real ~15 MB ARAX TRAPI 2.0 responses from `scripts/responses/`,
421 results, 3000 edges, 855 auxiliary graphs; the first one again as the
third ARA) each go through the intake (decode, null strip, TOM validation,
save) and then the fold + post-process (merge, blocklist, confidence,
ranker fusion, stats, finalize, encode, save). Annotation is off: it is
network-bound and not what the collector slows. One process per
configuration; the first query is a warm-up and not in the medians.

```console
$ python benchmarks/ars_gc/bench.py --gc default --queries 12
$ python benchmarks/ars_gc/bench.py --gc 100000,50,100 --queries 12
$ python benchmarks/ars_gc/bench.py --gc call --queries 12
$ python benchmarks/ars_gc/bench.py --gc off --queries 12
```

## Results

Python 3.12 (the images' version), 2026-12-08, a shared cloud VM (run-to-run
noise is about ±0.1 s). Median seconds per query of three responses, two
interleaved rounds of 12 queries; collector time and garbage from the same
runs; a 25-query run per mode for the leak check.

| collector | per query | collector time per query | cyclic garbage left (25 queries) | RSS after each query |
|---|---|---|---|---|
| default (`700,10,10`) | 1.51 / 1.67 | ~0.32 s (about 20%) | 0 | flat, 318-321 MB |
| Relay's `100000,50,100` | 1.50 / 1.63 | ~0.19 s (young generation only) | 0 | flat |
| **off during each call** | **1.37 / 1.26** | ~0 (6 tiny collections in 25 queries) | **0** | flat |
| off for the process | 1.48 / 1.47 | 0 | 15 objects | flat |

- The work is essentially acyclic: 75 pool calls with the collector never
  running left 15 objects in cycles, and RSS did not grow. Reference
  counting frees the decoded messages and everything built from them, so
  every collection is pure overhead: it rescans millions of live dicts and
  lists only to find nothing.
- Relay's thresholds remove the old-generation passes but the young
  generation still runs, and with a 100000-object threshold each of those
  passes is large: about half of the cost remains.
- Off-during-call and off-for-good are equally fast (the difference is
  within the noise). The difference is what is not measured here. A pool
  child lives for days; error paths (an exception's traceback and frames
  form a cycle) and the annotator's asyncio and httpx machinery (off in this
  benchmark) do make cycles, and with the collector off for good each one
  is kept until the process restarts. With it back on between calls, the
  collections that do run happen after the big message has been freed, so
  they are cheap: 6 in 25 queries, taking about a millisecond in all.
