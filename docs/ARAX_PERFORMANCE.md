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

## MVP2 on plain dicts, and the TF edge file (DEC-42, DEC-43)

Two later changes, on top of all of the above. They were measured against it,
so "before" here is "after" in the table above.

- **Plain dicts (DEC-42).** After the changes above, most of an MVP2 query's CPU
  time was still spent turning Retriever's answers into the package's objects,
  and those into ARAX's. `shepherd_utils/arax_xcrg_compact.py` follows the
  package's steps on the parsed JSON itself and copies only what the 500 kept
  answers need. It also sends xCRG's 7 lookups at once.
- **The TF edge file (DEC-43).** Of the 7 lookups, the 6 through transcription
  factors fetch the same half of their edges for every query. With those on
  disk, a query makes 3 small lookups.

| Query | Edges in the answer | Wall time: before | Plain dicts | With the TF file | CPU time: before | Plain dicts | With the TF file | Memory: before | Plain dicts | With the TF file |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `mvp2-chem-decreased-medium` | 14,979 | 14.2 s | 5.0 s | 4.1 s | 10.2 s | 3.4 s | 2.8 s | 1,280 MB | 1,052 MB | 693 MB |
| `mvp2-chem-increased-small` | 7,239 | 10.2 s | 3.8 s | 3.1 s | 6.2 s | 2.3 s | 1.7 s | 919 MB | 765 MB | 491 MB |
| `mvp2-chem-increased-large` | 14,460 | 14.2 s | 4.9 s | 4.0 s | 10.3 s | 3.4 s | 2.6 s | 1,253 MB | 1,089 MB | 657 MB |
| `mvp2-decreased-large` | 23,187 | 20.5 s | 6.0 s | 4.8 s | 16.3 s | 4.5 s | 3.3 s | 2,016 MB | 1,371 MB | 847 MB |
| `mvp2-increased-small` | 1,633 | 9.0 s | 2.8 s | 2.7 s | 5.3 s | 1.4 s | 1.3 s | 861 MB | 355 MB | 355 MB |
| `mvp2-increased-medium` | 16,120 | 22.1 s | 5.6 s | 4.1 s | 18.2 s | 4.0 s | 2.8 s | 1,845 MB | 1,252 MB | 698 MB |
| `mvp2-increased-large` | 29,174 | 24.7 s | 7.6 s | 5.3 s | 20.6 s | 5.9 s | 3.9 s | 2,477 MB | 1,661 MB | 917 MB |

Seven real queries, each run in a new process, two at a time on 4 CPUs, medians
of 3, with Retriever's answers replayed after the time each took when it was
recorded. A new process adds about 2 s to every run that a worker's child pays
only on its first query.

What changes in an answer:

- Tied answers are now ordered by CURIE. xCRG gives many answers the same score,
  so tied ones can change places, also across the cut at 500 results. The score
  an answer ends up with is its rank, so that changes with its place. Of the
  seven queries, one (`mvp2-increased-small`) had answers that moved: 39 of its
  500, each among answers tied with it.
- With the TF file, generated ids of edges and support graphs differ, because
  they hash the order of an answer's evidence. The answers, their order, their
  scores and their evidence don't.

The TF file needs Gandalf v1.0.0 or later behind Retriever, both for building
it and for the queries. Earlier versions dropped the edges found through a
subclass when a direct edge joined the same two nodes
(ranking-agent/gandalf@92ee82b5d), so an answer could differ by a supporting
edge.

### Shipping the TF file

It is one of ARAX's data files, `xcrg_tf_edges_v1.0_<tier>.sqlite` in
`ARAX_DBS_DIR`, about 220 MB. The `arax` worker fetches it at startup from
`ARAX_DBS_BASE_URL` (or `ARAX_XCRG_TF_EDGES_URL`). If it isn't there, the worker
logs a warning and MVP2 queries make all 7 lookups. **It is not published
yet.** Build it for each release of the graph, against the Retriever that
serves it:

```
python -m shepherd_utils.arax_xcrg_tf_store build \
    xcrg_tf_edges_v1.0_tier0-20260928.sqlite --retriever URL
```

or, with Compose, before the worker starts:

```
docker compose run --rm arax python -m shepherd_utils.arax_xcrg_tf_store build arax_dbs/xcrg_tf_edges_v1.0_tier0-20260928.sqlite --retriever URL
```

The build fails, and leaves no file, if any lookup is incomplete, if Retriever
doesn't say which graph it answered from, or if that changes during the build.

A file from another graph would give wrong answers, so it records what it was
built from and every query compares:

| Recorded | Compared with |
|---|---|
| Graph version | `data_release_versions.translator_kg` in each of the query's Retriever responses |
| `catrax-xcrg` version, which decides an edge's score | The installed one |
| TF list | The query's, which has to be covered |

If anything differs, the query makes all of its lookups and a warning says why.
That process then leaves the file alone for 10 minutes, so that not every query
spends three lookups finding out. A graph update without a new file therefore
makes MVP2 slower, not wrong. One gap is Retriever's: it caches the version it
reports, so for a short time after the graph is replaced it can name the old
one.

Queries read the file in thousands of small pieces, which is slow over a
network drive or a Windows drive mounted in WSL2. So at startup the worker
copies it to the container's own disk and reads it through once. If copying
fails, queries read the file in `ARAX_DBS_DIR`.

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

(Measured before DEC-42 and DEC-43.)

In the largest MVP2 query after the changes (15.9 s), about 5 s is waiting
on Retriever and most of the rest is still inside xCRG, chiefly building its
final response. In the large lookup and MVP1 queries, about 8 s is waiting
on Retriever, 3-4 s is turning Retriever's answer into ARAX's objects, and
about 3 s is the NGD overlay.
