# ARAX in Shepherd: performance changes and what each saves

Shepherd runs ARAX's query plan in-process (the `arax` worker, one query per
pool child). This page lists the changes made to that port for speed, what
each was measured to save, and what each changes in an answer. The decisions
are DEC-35 to DEC-37 in `docs/ARAX_PORT_BASELINE.md`.

## The changes

| Change | What it saves | Answer |
|---|---|---|
| The SmartAPI KP list is not fetched for the query plan (DEC-35) | 1.1-2.0 s of wall time on the query that meets the fetch: a pool child's first query, and one an hour after | The query plan names only Retriever; nothing else changes |
| No cyclic garbage collection while a query runs (DEC-36) | 7-33% of wall time, 26-46% of CPU time, on every query | Identical |
| xCRG filters Retriever's answers without deep-copying them (DEC-37) | 0.6-15.9 s per MVP2 query | Identical |
| xCRG merges Retriever's graphs by reference (DEC-37) | 0.9-14.8 s per MVP2 query | Identical |
| xCRG builds its final graph with shallow copies (DEC-37) | 0.2-6.1 s per MVP2 query; with the two above, 18-39% less peak memory | Identical |
| xCRG reads one NGD row per pair of nodes (DEC-37) | 6.0-21.4 s per MVP2 query, most of it waiting on the disk | Identical in all 12 MVP2 queries, and on any query with the current NGD database: see below |

The xCRG rows are the time the query spent inside the replaced functions
before, less the time after. Those timers ran with the garbage collector on,
so they include the collector's passes that fell inside them: the rows
overlap with the garbage-collection row, and the savings do not add up.

### One NGD row per pair

To rank an answer, xCRG looks up the NGD of the answer node and the query's
pinned node. The package reads the first node's row of the NGD database and,
when that row has no score for the pair, the second node's. The port reads
one row: the pinned node's.

The package expects the database to be symmetric (a comment in
`get_ngd_score` says so) and the `tier0-20260928` file is not. A scan of the
whole file:

| | |
|---|---|
| Rows | 759,178, of which 70% are empty |
| Pairs of nodes with a score | 6,948,766 |
| Score in both rows | 6,095,033, never with different values |
| Score in one row only | 853,733 (12%) |
| Rows those scores are missing from | 497,330, **every one of them empty, every one a node with `pmid_length` 1** |

So the database's build leaves the row of a node with a single PMID empty,
while the rows of the nodes it shares that PMID with still name it. Nothing
else is asymmetric: no row with entries lacks a score that another row holds
for it. (The largest holders show it too: `NCBIGene:760` holds 6,662
one-sided scores, all 0.359535, which is what NGD gives against any node
whose only PMID is shared.) This looks like a fault in the build, and it
means a query that pins a single-PMID node gets its NGD scores only through
the package's second lookup.

**The fix is a symmetric database.** `scripts/arax_ngd_symmetrise.py` writes
a copy of the file in which each one-sided score is also in the other node's
row, and checks the result:

```
python scripts/arax_ngd_symmetrise.py curie_ngd_v1.0_tier0-20260928.sqlite fixed.sqlite
python scripts/arax_ngd_symmetrise.py --check fixed.sqlite
```

On the `tier0-20260928` file it adds 853,733 entries to 497,330 rows in about
two minutes; the file grows by 40 MB (1,499 to 1,539 MB) and has no one-sided
score left. With that file one row per pair is exact, and the package's
second lookup, which is where the 6-21 s per query went, has nothing left to
find. The better fix is in the database's build, so that the published file
is symmetric; the script is for the files already built.

Until the published file is symmetric, the port also reads the other node's
row when the first row is empty. On the published file that finds every score
the package finds, and it costs nothing unless the pinned node's row is
empty. A score missing from a row that has other entries would not be found
(`test_a_score_missing_from_a_row_with_other_entries_is_not_found`); neither
file has one.

## Lookups and MVP1 (DEC-44 to DEC-47)

Later changes for the queries that don't go through xCRG, measured on top of
the garbage collector change, so "before" here is "after" in the second table
below.

| Change | Answer |
|---|---|
| The response is serialized once, not three times (DEC-44; MVP2 too) | Identical |
| ARAX's generated models share one schema per class, and an edge's attributes stay dicts until they are read (DEC-45) | Identical |
| One Node Normalizer cache per query, general concepts looked for once per node, two-node results ranked without networkx, no pruning in NGD's own Resultify run (DEC-46) | Identical |
| The Node Normalizer isn't asked about knowledge-graph nodes (`query_nodes`, DEC-47) | Identical in every query measured |
| Pool children load the Biolink model's qualifiers and toolkits before their first query, not during it: 2-3 s for an MVP2 query, under a second for the others | Identical |

| Query | Results | Wall time: before | After | CPU time: before | After |
|---|---:|---:|---:|---:|---:|
| `lookup-small` | 359 | 2.3 s | 1.7 s | 0.8 s | 0.6 s |
| `lookup-medium` | 500 | 4.0 s | 2.2 s | 2.4 s | 1.1 s |
| `lookup-large` | 500 | 4.5 s | 3.3 s | 2.8 s | 2.2 s |
| `mvp1-small` | 370 | 3.3 s | 2.5 s | 1.9 s | 1.3 s |
| `mvp1-medium` | 459 | 5.0 s | 4.0 s | 3.7 s | 2.9 s |
| `mvp1-large` | 495 | 7.1 s | 4.5 s | 5.6 s | 3.3 s |

Six real queries, each run in a new process, two at a time on 4 CPUs, medians
of 3, with Retriever's answers replayed after the time each took when it was
recorded. "Before" had the Biolink model loaded in advance too, so the last row
of the first table isn't counted. The Node Normalizer was a local stand-in that
answers at once, so neither is most of what `query_nodes` saves: against the
real one, that mode alone made queries 22-47% faster in an earlier test.

All six answers were identical to those from before, down to the order of every
list, apart from timestamps.

## All together

Inferred MVP2 queries, before and after every change. The gene-pinned ones
are the largest queries ARAX answers.

| Query | Results | KG edges | Wall before (s) | Wall after (s) | CPU before (s) | CPU after (s) | Memory before (MB) | Memory after (MB) |
|---|---|---|---|---|---|---|---|---|
| Gene, increased, small | 500 | 9,371 | 39.4 | 10.9 | 26.0 | 6.5 | 1,764 | 1,292 |
| Gene, increased, medium | 500 | 16,215 | 72.9 | 15.9 | 53.8 | 10.1 | 3,003 | 1,879 |
| Gene, increased, large | 500 | 12,254 | 55.0 | 12.5 | 39.8 | 8.3 | 2,411 | 1,594 |
| Gene, decreased, small | 500 | 7,353 | 34.2 | 9.1 | 22.8 | 5.6 | 1,525 | 1,101 |
| Gene, decreased, medium | 500 | 17,758 | 70.7 | 15.5 | 50.8 | 10.1 | 2,880 | 1,766 |
| Gene, decreased, large | 500 | 13,295 | 50.3 | 11.6 | 37.0 | 7.9 | 2,175 | 1,430 |
| Chemical, increased, small | 500 | 2,465 | 12.2 | 3.7 | 6.7 | 2.1 | 540 | 450 |
| Chemical, increased, medium | 500 | 7,250 | 34.6 | 7.1 | 25.1 | 4.7 | 1,422 | 892 |
| Chemical, increased, large | 500 | 6,611 | 31.9 | 7.1 | 23.2 | 4.6 | 1,367 | 887 |
| Chemical, decreased, small | 500 | 2,518 | 12.4 | 3.7 | 6.7 | 2.1 | 541 | 451 |
| Chemical, decreased, medium | 500 | 9,014 | 35.3 | 7.6 | 25.6 | 5.2 | 1,403 | 869 |
| Chemical, decreased, large | 500 | 8,609 | 32.8 | 7.5 | 24.1 | 5.1 | 1,402 | 897 |

"After" here also had the Node Normalizer in `query_nodes` mode (DEC-34),
which is not the default; on its own that mode changed these queries by less
than their run-to-run spread.

One-hop lookups and inferred MVP1 queries don't go through xCRG. The garbage
collector change alone:

| Query | Results | KG edges | Wall before (s) | Wall after (s) | CPU before (s) | CPU after (s) |
|---|---|---|---|---|---|---|
| Lookup, small | 486 | 1,099 | 4.1 | 3.8 | 1.3 | 0.9 |
| Lookup, medium | 500 | 2,443 | 7.2 | 6.1 | 2.9 | 2.0 |
| Lookup, large | 500 | 4,454 | 28.7 | 21.5 | 16.1 | 8.7 |
| MVP1, small | 497 | 3,676 | 6.7 | 5.9 | 2.8 | 1.8 |
| MVP1, medium | 460 | 3,500 | 9.7 | 8.8 | 4.5 | 3.1 |
| MVP1, large | 500 | 5,370 | 32.2 | 23.3 | 18.6 | 10.2 |

## How it was measured

`benchmarks/arax/savings` (2026-12-10, 14 CPUs, catrax-xcrg 1.0.1.dev2), on
18 real queries: a one-hop lookup, inferred MVP1 and the four inferred MVP2
forms, each at three sizes.

- Each change was behind a switch at the time. A query ran with every switch
  set to the earlier behaviour ("before"), with each change on its own, and
  with all of them.
- One query at a time, each run in a new process set up as a prewarmed pool
  child. A new process also pays what a pool child pays only on its first
  query (the SmartAPI fetch then; building the Biolink toolkit, 2-3 s), so
  the times are those of a child's first query.
- Retriever's answers were recorded once per query and replayed to every
  run after the same wait, so the runs differ only in the change. ARAX's own
  cache of earlier answers was bypassed.
- Times are the median of 3 runs after a discarded warm-up.
- "Identical" compares the results and their order, every score, and the
  knowledge graph's nodes and edges, with the run before the change.
- "Before" is Shepherd's port of ARAX without these changes, not the ARAX
  service.

The switches are gone, so the benchmark now measures the port as it is:
where each query's time goes, step by step. `benchmarks/arax/xcrg_bench.py`
still runs xCRG both ways on a synthetic query (43.0 s as released, 11.2 s
with the replacements, the same answer).

## What a query records

On its `arax.query` span:

| Attribute | |
|---|---|
| `arax.gc.deferred_collect_ms` | The one garbage collection after the query |
| `arax.xcrg.<function>.calls`, `.ms` | Calls of, and time in, each xCRG function the port replaces: `filter`, `merge`, `copy_edge`, `edge_bindings`, `ngd_score` |
| `arax.process.wall_ms`, `cpu_ms`, `cpu_share` | The process's CPU time against the wall time: computing or waiting |
| `arax.process.max_rss_mb` | Peak memory of the process so far |
| `arax.process.involuntary_switches`, `voluntary_switches` | Times the kernel took the CPU away, and times the process gave it up |
| `arax.process.major_faults`, `block_reads` | Pages and blocks read from disk |
| `arax.process.cgroup.*` | Where the container has cgroup v2 files: time throttled at its CPU limit, time stalled on CPU, IO or memory, and its memory use and limit |

## Where the time goes now

In the largest MVP2 query after the changes (15.9 s), about 5 s is waiting
on Retriever and most of the rest is still inside xCRG, chiefly building its
final response. In the large lookup and MVP1 queries, about 8 s is waiting
on Retriever, 3-4 s is turning Retriever's answer into ARAX's objects, and
about 3 s is the NGD overlay.
