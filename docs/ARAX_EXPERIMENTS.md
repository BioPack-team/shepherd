# ARAX performance experiments

Switches that make the in-process ARAX port faster, on top of the changes in
`docs/ARAX_PERFORMANCE.md`. **All are off by default.** They exist to be
measured; each one that is kept should move to its long-term home (last
column) and lose its switch.

```
ARAX_EXPERIMENTS=xcrg_compact,raw_message,fast_save,xcrg_parallel   # MVP2
ARAX_EXPERIMENTS=xcrg_tf_store,raw_message,fast_save                # MVP2, with the TF file
ARAX_XCRG_TF_STORE=/path/tf_edges.sqlite                            # ... if not in ARAX_DBS_DIR
ARAX_EXPERIMENTS=fast_save,lite_models,lazy_attributes,shared_normalizer,filter_once,fast_ranker,fast_ngd,fast_pairs  # lookup, MVP1
```

One worker serves every query type, so in production they go together:

```
ARAX_EXPERIMENTS=xcrg_tf_store,xcrg_compact,xcrg_parallel,raw_message,fast_save,lite_models,lazy_attributes,shared_normalizer,filter_once,fast_ranker,fast_ngd,fast_pairs
```

Measured that way on 13 queries, each is as fast as with its own set and gives
the same answer as with it. In a pool of 4 processes given all 13 mixed, every
answer matches the query run alone, and the pool finishes 89 queries a minute
instead of 25, with 2.9 GB of memory at most instead of 8.7 GB.

Some existing tests replace `xcrg.run_query` or `save_message_sync`, which
these switches go around, so 27 of them fail when the suite is run with the
switches on. They pass once the replacements are redirected. When a switch
becomes the default, its tests have to replace the new function.

| Switch | What it does | Answer | Long-term home |
|---|---|---|---|
| `xcrg_compact` | xCRG on plain dicts instead of pydantic objects (`shepherd_utils/arax_xcrg_compact.py`) | Identical, but equal scores are ordered by CURIE | `catrax-xcrg` |
| `xcrg_parallel` | With `xcrg_compact`: all 7 of xCRG's lookups at once, not 1, then 3, then 3. Retriever can take it (2026-12-31) | Identical | `catrax-xcrg` |
| `xcrg_tf_store` | xCRG with its fixed TF edges on disk (`shepherd_utils/arax_xcrg_tf_store.py`) | Not always identical: see below | A file shipped with each ARAX release (decided 2026-12-31) |
| `raw_message` | xCRG's finished answer is not converted to ARAX objects and back | Identical | ARAX port |
| `lite_models` | ARAX's generated models share one schema per class | Identical | ARAX port |
| `lazy_attributes` | With `lite_models`: an edge's attributes stay dicts until they are read | Identical | ARAX port |
| `fast_save` | The response, and the KP cache entry, are encoded once with orjson | Identical | Shepherd |
| `shared_normalizer` | One Node Normalizer cache per query, not per `NodeSynonymizer` | Identical | ARAX port |
| `filter_once` | General concepts are looked for once per node, not per edge | Identical | ARAX upstream |
| `fast_ranker` | Two-node results are scored from their edge weights, without networkx | Identical | ARAX upstream |
| `fast_pairs` | NGD's own Resultify run stops at the results; about 0.4 s on the largest MVP1 query, nothing on smaller ones | Identical | ARAX upstream |
| `fast_ngd` | NGD neighbor lists are parsed with orjson, PMID sets made on demand; about 30 MB less memory, no measurable time | Identical | ARAX upstream |
| `fast_resultify` | Result graphs are copied without `deepcopy`; no measurable gain | Identical | None: drop it |

One change has no switch: pool children load the Biolink model's qualifiers
and the two Biolink toolkits ahead of their first query (`warm_query_checks`
in `workers/arax/worker.py`). It takes about two seconds off that query.

"Identical" means the whole stored response is the same, with timestamps
masked, for every query measured. The package sums an answer's score in the
order of a Python set, so the measurements fix `PYTHONHASHSEED`; without it
the last digits of a score differ between two runs of the same code.

## What the TF store changes in an answer

It was compared by content on seven MVP2 queries, 500 answers each. Generated
ids differ in all of them, because support graph ids hash the order of their
edges.

- Six queries: the same answers in the same places with the same evidence.
- `NCBIGene:2645`: four answers at the 500 cut-off are replaced by four others
  with exactly the same xCRG score, and tied answers also change places within
  the list: 218 of them, by at most 40 places, none in the first 100. The final
  score follows the place in the list, so theirs moves by up to 0.08. (500
  answers share 218 distinct xCRG scores.)

That is with Gandalf v1.0.0 or later behind Retriever, both for the queries and
for building the file. Before that, Gandalf dropped the edges it found through
a subclass whenever a direct edge joined the same two nodes (fixed in
ranking-agent/gandalf@92ee82b5d). The stand-in used for the measurements was
v0.4.0, so there one answer each on `NCBIGene:1956` and `NCBIGene:7124` lacked
one supporting edge. The comparison was repeated on that fix commit.

Swapping answers whose scores are exactly equal was accepted on 2026-12-31.
Since then `xcrg_compact` and `xcrg_tf_store` both order equal scores by CURIE,
so the file no longer changes an answer: with and without it, all seven queries
gave the same list, order and scores. Against the package, which leaves equal
scores in the order Retriever's answers brought them, `NCBIGene:2645` has other
tied answers in 39 places and the other six queries are unchanged.

## On a second machine and another Retriever

The same 13 queries were run on 2026-12-31 by the project's maintainer, against
their own Retriever and a TF file built from it, in the `arax` image (Docker on
WSL2, 14 CPUs, data in a Docker volume). Medians of 3 runs; Retriever's own
recorded waits, Node Normalizer live.

| Query | Off, wall (s) | On, wall (s) | Off, CPU (s) | On, CPU (s) | Off, peak (MB) | On, peak (MB) |
|---|---|---|---|---|---|---|
| MVP2 `NCBIGene:7124` increased | 16.3 | 2.5 | 14.2 | 2.1 | 2,441 | 703 |
| MVP2 `NCBIGene:5468` decreased | 12.4 | 1.8 | 10.9 | 1.6 | 2,000 | 660 |
| MVP2 `NCBIGene:1956` increased | 10.4 | 1.4 | 9.2 | 1.2 | 1,882 | 564 |
| MVP2 `CHEBI:41774` decreased | 8.5 | 1.6 | 6.6 | 1.3 | 1,229 | 575 |
| MVP2 `CHEBI:27881` increased | 7.7 | 1.5 | 6.6 | 1.2 | 1,281 | 567 |
| MVP2 `CHEBI:45783` increased | 4.7 | 0.8 | 3.7 | 0.7 | 907 | 440 |
| MVP2 `NCBIGene:2645` increased | 2.7 | 0.5 | 2.5 | 0.4 | 845 | 331 |
| MVP1 `MONDO:0005148` | 6.1 | 4.8 | 2.6 | 1.5 | 743 | 699 |
| MVP1 `MONDO:0004979` | 3.9 | 3.4 | 1.8 | 1.1 | 624 | 590 |
| MVP1 `MONDO:0011849` | 1.7 | 1.3 | 0.7 | 0.5 | 507 | 466 |
| Lookup `MONDO:0005148` | 6.4 | 5.3 | 2.6 | 1.5 | 741 | 701 |
| Lookup `MONDO:0004979` | 4.8 | 3.3 | 1.7 | 1.0 | 631 | 596 |
| Lookup `MONDO:0011849` | 2.1 | 1.4 | 0.7 | 0.4 | 504 | 464 |

The TF file was used in every MVP2 run. MVP1 and lookup answers were identical.
Six MVP2 queries gave the same results, scores and graph; on `NCBIGene:2645`
the same 491 answers came back, 79 of them, all ties, in other places.

What is left of MVP1 and lookups is mostly waiting. NGD's Node Normalizer
requests alone took 0.4-3.0 s, 30-55% of each query with everything on.
`ARAX_NODE_NORMALIZATION=query_nodes` (DEC-34) skips them. On the same machine,
with the other switches off, it took 22-47% off the six MVP1 and lookup queries
(1.7-6.6 s to 1.4-3.8 s) with identical answers.

## Shipping the TF file

The file is one of ARAX's release files, `xcrg_tf_edges_v1.0_<tier>.sqlite` in
`ARAX_DBS_DIR`. The `arax` worker fetches it at startup from
`ARAX_DBS_BASE_URL` (or `ARAX_XCRG_TF_EDGES_URL`) when `xcrg_tf_store` is on.
It is about 220 MB. At startup the worker copies it to the container's own disk
and reads it through once, because queries read it in thousands of small
pieces: that is slow over a network drive, and on a disk that has gone cold. If
copying fails, queries read the file in `ARAX_DBS_DIR`. Build it against the Retriever that serves the release's
graph:

```
python -m shepherd_utils.arax_xcrg_tf_store build \
    xcrg_tf_edges_v1.0_tier0-20260928.sqlite --retriever URL
```

The build fails, and leaves no file, if any lookup is incomplete, if Retriever
doesn't say which graph it answered from, or if that changes during the build.

It has to describe the graph being queried, so it records what it was built
from, and every query compares:

| Recorded | Compared with |
|---|---|
| Graph version | `data_release_versions.translator_kg` in each of the query's Retriever responses |
| `catrax-xcrg` version, which decides an edge's score | The installed one |
| TF list | The query's, which has to be covered (it leaves out TP53, and the pinned gene when that is a TF) |

If anything differs, or the file is missing or unreadable, the query makes all
of its lookups as if there were no file, and a warning says why. That process
then leaves the file alone for 10 minutes, so the check doesn't cost each query
three lookups. So a graph update without a new file makes MVP2 slower, not
wrong. On seven queries a file from another graph gave answers identical to
having no file, and the query that found out took about a second longer. The tier in the file's name is not part of the check: Retriever's
version and ARAX's tier are set separately.

One gap is Retriever's: it reports the version from metadata it caches, so for
a short time after the graph is replaced it can name the old one.

## Running it all

1. In `.env` (Compose passes `ARAX_EXPERIMENTS` on to the `arax` worker):

   ```
   SYNC_KG_RETRIEVAL_URL=https://<retriever>/query
   ARAX_INTERNAL_DEFAULT=true
   ARAX_EXPERIMENTS=xcrg_tf_store,xcrg_compact,xcrg_parallel,raw_message,fast_save,lite_models,lazy_attributes,shared_normalizer,filter_once,fast_ranker,fast_ngd,fast_pairs
   ```

2. Build the images, then the TF file, with the same Retriever URL:

   ```
   docker compose build
   docker compose run --rm arax python -m shepherd_utils.arax_xcrg_tf_store build \
       arax_dbs/xcrg_tf_edges_v1.0_tier0-20260928.sqlite --retriever https://<retriever>/query
   ```

   The name carries `ARAX_TIER_VERSION`. Build it before starting the worker,
   which would otherwise try to download it.

3. `docker compose up -d`, and wait for ARAX's other data files to download.

4. Send queries, past the caches:

   ```
   python scripts/run_query.py arax-local --bypass-cache -t mvp2-increased -c NCBIGene:7124
   docker compose logs arax | grep "TF edge file"
   ```

   A line from the second command says why the file was not used. No line is
   not proof that it was: the switches could be off, or the query could have
   gone to the remote ARAX. This says which:

   ```
   docker compose exec arax python -c "from shepherd_utils.config import settings; from shepherd_utils import arax_experiments as e; print('in-process:', settings.arax_internal_default, 'switches:', sorted(e._enabled))"
   ```

5. Measure against the same code with the switches off, with the queries used
   for the report:

   ```
   docker compose stop arax
   docker compose run --rm -v .:/repo -w /repo -e PYTHONPATH=/repo arax python benchmarks/arax/savings/run.py benchmarks/arax/savings/queries.arax_experiments.json --out savings_results --keep-answers --experiments xcrg_tf_store,xcrg_compact,xcrg_parallel,raw_message,fast_save,lite_models,lazy_attributes,shared_normalizer,filter_once,fast_ranker,fast_ngd,fast_pairs
   docker compose run --rm -v .:/repo -w /repo -e PYTHONPATH=/repo arax python benchmarks/arax/savings/report.py savings_results > savings_report.md
   docker compose start arax
   ```

   Each command is one line, and nothing in it depends on the shell. On Linux,
   first make `savings_results` a directory that the container's user can write
   to (`mkdir -p savings_results && chmod 777 savings_results`). An interrupted
   run continues where it stopped when it is started again.

**On Docker Desktop for Windows**, a checkout on the Windows drive is mounted
over 9p, where the TF file is slower than asking Retriever: 5,000 of its edges
took 18-26 s to read, against 0.03 s, nothing stayed cached, and an MVP2 query
reads up to about 29,000. Keep the checkout, or at least the data, on a Linux
filesystem. (The worker's copy of the TF file covers that file only, and the
benchmark doesn't start the worker.) For the benchmark, a Docker volume does:

```
docker compose run --rm --user root -v .:/repo -v arax_fast:/fast arax sh -c "cp -r /repo/arax_dbs /repo/arax_pathfinder_dbs /fast/ && chmod -R 777 /fast"
```

and add `-v arax_fast:/fast -e ARAX_DBS_DIR=/fast/arax_dbs -e
ARAX_PATHFINDER_DBS_DIR=/fast/arax_pathfinder_dbs` to its commands.
`benchmarks/arax/savings/where.py` checks how fast the file reads.

To go back, empty `ARAX_EXPERIMENTS` and run `docker compose up -d arax`.

## Measuring

```
python benchmarks/arax/savings/run.py queries.json --out DIR --repeats 3 \
    --retriever-latency 1 --keep-answers --experiments A,B A,B,C
python benchmarks/arax/savings/load.py --queries DIR/queries --tape DIR/tape \
    --only mvp2-increased-large --copies 5 --workers 4
```

`run.py` alternates the versions, each in a new, warmed process, and compares
every answer with the first version's. Compare only within one invocation: the
same code has differed by up to 20% between two of them. `load.py` gives a pool of
processes a queue of queries and reports queries per minute.

## Tried, and not worth pursuing

- **Rust, or edges kept as bytes.** On a 71.5 MB answer with 29,174 edges,
  parsing the edges takes 0.22 s and splicing their bytes into the response
  saves 0.03 s more. With the provenance edits, at most about 0.4 s of 3.6 s.
- **The TF store joined on the TF alone.** Edges found on a gene were paired
  with edges found on one of its isoforms, which gave 19-25 answers per query
  evidence that a two-hop lookup doesn't. It joins on the node actually used.

Results and recommendations: the report "Making the ARAX worker faster"
(https://claude.ai/artifact/JGabykY6rmq8qbG6TTDaZ4; private to its owner
unless shared).
