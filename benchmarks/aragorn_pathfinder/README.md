# Aragorn pathfinder, stage by stage

`run.sh` takes one pathfinder query through the code each service runs for it
and times every stage: the path search, Gandalf's four lookups, Retriever's
relay, the merge, path building, scoring, the filters and the rehydration.

```
redis-server --port 6399 --save '' --appendonly no --requirepass supersecretpassword &
cd ../retriever    # Retriever reads its config from its own directory
GRAPH=.../synthetic_medium_s42/graph \
SHEPHERD_PY=... GANDALF_PY=... RETRIEVER_PY=... \
    ../shepherd/benchmarks/aragorn_pathfinder/run.sh /tmp/hub CHEBI:1 MONDO:0000001
```

- The Redis is **emptied**. Each `*_PY` is a Python with that service
  installed; Shepherd's also needs `workers/score_paths/requirements.txt`.
- `GRAPH` is a built Gandalf graph. Gandalf's
  `scripts/benchmarks/bench_lookup.py run --synthetic medium` builds and caches one.
- Each stage writes a `*.report` (JSON, median ms) into the output directory,
  which is **cleared** at the start.

## What is not real

- **The graph**: 57k nodes and 0.5M edges, with no node of more than 56
  outgoing edges. It hides the cost of rehydration (below).
- **The search graph**: made from that graph, with weights of our own.
- **The reranker**: an untrained transformer of about the real one's file size.
  Its time says little about the real one's; the worker logs that
  ("Scored ... in Xs (Ys in the reranker)").
- **The embeddings**: a dict-like stand-in, so no LMDB page faults.
- Left out: the network, stream hand-offs, queueing and Retriever's metakg check.

## Results (2026-12-28, Python 3.12; Retriever 3.13)

Median ms, one query at a time. The machine was noisy, so read these to about 30%.

| Stage | hub `CHEBI:1`-`MONDO:0000001` | mid `CHEBI:200`-`MONDO:0000010` | gene `NCBIGene:1`-`MONDO:0000100` |
|---|---|---|---|
| paths | 12,000 | 12,000 | 11,292 |
| search, and encoding the lookups | 252 | 184 | 216 |
| Gandalf, slowest lookup (the paired one) | 860 | 896 | 866 |
| Retriever, same lookup | 256 | 231 | 129 |
| merge, one pass | 293 | 133 | 136 |
| build paths | 1,157 | 804 | 592 |
| score paths, without the model | 2,927 | 4,605 | 2,480 |
| score paths, stand-in model | 13,676 | 14,430 | 12,301 |
| sort, top 500, orphans | 346 | 195 | 184 |
| rehydrate, all services | 268 | 151 | 221 |

Hot spots, with each fix tried outside the repositories:

- **Rehydration is linear in a node's outgoing degree, per edge.** Gandalf's
  `_find_fwd_edge_idx` walks the subject's whole row in Python. 200 edges out
  of a node of degree 10,000 take 0.5 s, and of degree 100,000 4.7 s. The row
  is sorted by object, so a binary search does it in under 10 ms.
- **Scoring's features** are about 3 s of Python for 12,000 paths, over half of
  it `path_scalars`' numpy reductions over 2 to 5 values. Plain Python
  arithmetic there halves the total, with features equal to 1e-6.
- **Gandalf's paired lookup** spends over half its time in `index_of`, looking
  up the same CURIEs again and again. Remembering them within the request
  takes it from about 850 to 420 ms, with the same response.
- **Path building** drops from about 750 to 510 ms with the garbage collector
  off. Scoring gains nothing from that.
- **The search** is bound by the endpoints' two-hop neighborhoods, which
  `SEARCH_BUDGET_SEC` does not cover. On a random graph of 3M nodes and 60M
  directed pairs: 0.2 s for ordinary endpoints, 0.8 s for hubs of degree 6,000,
  4.6 s for the two largest (206,000 and 59,000).
