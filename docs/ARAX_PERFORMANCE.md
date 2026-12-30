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
| xCRG asks Retriever only about the candidates that can reach the top 500 | About 6% of the wall time and 8% of the CPU time of a gene-pinned MVP2 query, where a search graph is built; nothing measurable of a chemical-pinned one | Identical in all 12 MVP2 queries: see below |
| xCRG finds the PMIDs two nodes share in arrays, not sets of strings | 1.3-6.3 s of each MVP2 query under the profiler; not yet measured without it | Identical: see below |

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

ARAX's own NGD overlay reads the same database, and it had the same problem
the other way round: `_lookup_precomputed_ngd` tried the pair's subject first,
which in a creative-mode query is the *answer* node, so a query read and
parsed one row per answer (each with its shared-PMID lists, and each kept in
the overlay's cache) when one row -- the pinned node's -- answers every pair.
It now reads whichever of the pair's two curies it has already read, or failing
that has seen in more pairs, which after the first pair is the shared one. The
NGD is the same whichever row answers, for the same reason as above: where both
rows hold a pair, they hold the same NGD. The PMIDs stored with it, which become
the edge's publications, have not been compared between the two rows.

Until the published file is symmetric, the port also reads the other node's
row when the first row is empty. On the published file that finds every score
the package finds, and it costs nothing unless the pinned node's row is
empty. A score missing from a row that has other entries would not be found
(`test_a_score_missing_from_a_row_with_other_entries_is_not_found`); neither
file has one.

### Narrowing xCRG's two-hop queries

An inferred MVP2 query ("which chemicals increase this gene's activity?")
asks Retriever for every chemical with a direct `affects` edge to the pinned
gene, and for every chemical that reaches it through one of 487
transcription factors. The second part is the expensive one: six Retriever
queries whose answers hold tens of thousands of chemicals, every one of which
is parsed, merged and scored, before `filter_results` keeps 500.

A candidate's score is a sum over the edges that support it
(`ranking.Custom_Ranker`), and each edge's term depends only on that edge:
its publication, study and evidence counts, its knowledge level, agent type
and confidence score. None of it depends on the query. So
`scripts/build_arax_xcrg_graph.py` scores every qualified `affects` edge of
the knowledge graph once per release, into the memory-mapped search graph
`shepherd_utils/arax_xcrg_graph.py` reads, and the worker pins the
candidates that can reach the top 500 in the queries it sends
(`shepherd_utils/arax_xcrg_candidates.py`). Retriever then answers a query
with every end pinned, and xCRG parses, merges and ranks a fraction of what
it does now. Without a search graph the queries go out as the package sends
them.

**The answer is the same one.** What makes that so:

- the kept set is far larger than the 500 results a query returns (2000 by
  rank, `ARAX_XCRG_CANDIDATE_LIMIT`), and every candidate dropped scores
  below every candidate kept, by xCRG's own formula;
- a candidate's score carries one term the search graph does not know, the
  NGD of the pair, which adds at most `ngd_score_factor` (10,000). The kept
  set is extended by that much again, so a dropped candidate cannot reach
  the top 500 however its NGD turns out -- without reading the NGD database
  at all. Ties fall out of the same rule;
- the direct query is not narrowed, so every chemical with a direct edge is
  in the answer whatever the search graph says, and the halving xCRG applies
  to a candidate without direct edges is applied here to every candidate,
  which can only understate the ones that have them;
- Retriever expands a pinned node by one subclass hop, which would fold a
  candidate's subclass children into the candidate and give it support edges
  it does not have today, so the queries carry gandalf's `subclass_qnodes`,
  which holds the expansion to the nodes the package pins itself. The
  pinned node's own children and the factors' are followed by the search
  graph, with the score of the composite edge Retriever binds for them;
- a search graph built from another knowledge graph release, or by another
  version of `catrax-xcrg`, scores the wrong edges. The worker compares both
  (the release against what Retriever says it answered from) and leaves the
  queries alone rather than narrowing with stale scores.

`tests/unit/test_arax_xcrg_graph.py` builds a gandalf graph of the shape an
MVP2 query walks -- subclass children at both ends, chemicals that are
subclasses of other chemicals, edges whose qualifiers or predicates a query
does not match -- and compares the whole answer, result for result and score
for score, with and without the narrowing, for a pinned gene in both
directions and for a pinned chemical. It also checks each edge's stored
score against the package's own `get_qualified_stmt`, and that nothing the
package's own queries find is missing from the candidates.

What it does not cover: a subclass chain deeper than one hop, and an
attribute a future `catrax-xcrg` scores and the builder does not (hence the
version check). An edge whose knowledge level or agent type the package's
enums do not hold -- `not_provided`, which is what gandalf stores for an
edge that carries neither -- makes the package raise today, so a query that
meets one fails; the builder counts those and scores them without the term
it cannot read.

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

The narrowing was measured on the same 12 MVP2 queries (2026-12-30, medians of
3, Retriever's answers replayed). Every answer was identical.

| Query | Candidates | Asked about | Wall without (s) | Wall with (s) | CPU without (s) | CPU with (s) | Memory without (MB) | Memory with (MB) |
|---|---|---|---|---|---|---|---|---|
| Gene, increased, small | 8,185 | 3,302 | 9.5 | 9.2 | 6.5 | 6.3 | 1,292 | 1,267 |
| Gene, increased, medium | 14,025 | 2,412 | 14.1 | 13.5 | 10.2 | 8.8 | 1,881 | 1,614 |
| Gene, increased, large | 10,704 | 2,356 | 10.9 | 10.1 | 8.3 | 7.5 | 1,595 | 1,444 |
| Gene, decreased, small | 6,044 | 3,907 | 7.7 | 7.8 | 5.5 | 5.5 | 1,103 | 1,135 |
| Gene, decreased, medium | 13,437 | 4,634 | 13.4 | 12.2 | 10.1 | 9.2 | 1,768 | 1,580 |
| Gene, decreased, large | 7,562 | 2,708 | 10.7 | 9.8 | 8.1 | 7.6 | 1,432 | 1,380 |

The six chemical-pinned queries took as long with it as without. A synthetic
benchmark had promised 2.5-4x. It counted gandalf's own work as the query's,
and its nodes had next to no PMIDs. In a real query the work the narrowing
removes is small once the replacements above are in place, and most of the
rest is spent on the 500 results that are kept whatever is asked.

The largest part of that rest was the list of up to 30 shared PMIDs each
result carries. xCRG decoded every PMID of all 500 answers, one integer at a
time, into sets of strings. On 501 made-up nodes with 7.5 million PMIDs
between them, that took 3.9 s and 782 MB; as arrays it takes 0.1 s and 31 MB,
for the same lists.

## What a query records

On its `arax.query` span:

| Attribute | |
|---|---|
| `arax.gc.deferred_collect_ms` | The one garbage collection after the query |
| `arax.xcrg.<function>.calls`, `.ms` | Calls of, and time in, each xCRG function the port replaces: `filter`, `merge`, `copy_edge`, `edge_bindings`, `ngd_score`, `ngd_publications` |
| `arax.xcrg.candidates.*` | The narrowing: how many candidates the search graph `considered` and `kept`, how many came from the direct query (`direct`), how many were `pinned` in the two-hop queries, the `ms` it took, whether it `narrowed` anything and the `reason` when it did not |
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

One large MVP1 query, from its trace (23.9 s wall, 11.2 s of CPU in the pool
child, 500 results over 5,261 nodes):

| | Wall (s) | |
|---|---|---|
| Retriever | 9.9 | 6.3 s inside its `tier0_execute` after gandalf answered in 1.3 s, and 2.3 s serving the response |
| xDTD's drug_treatment_graph_expansion | 1.2 | the candidate drugs and their paths, from the ExplainableDTD database |
| Turning Retriever's answer into ARAX objects | 3.5 | the self time of `arax.expand.kp` and `arax.kp.request` |
| The NGD overlay | 5.1 | 4.3 s of its own and a 0.8 s resultify to find the pairs |
| Resultify, rank, filter_kg, the rest | 3.0 | |

So about 10 s of it is Retriever's and 14 s is the port's, and the port's half
is dominated by two things: the NGD overlay and parsing Retriever's answer.
