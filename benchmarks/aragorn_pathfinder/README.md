# aragorn.pathfinder: scoring paths before looking up their edges

An Aragorn pathfinder query finds up to 12,000 paths, looks up the edges of all
of them, scores them all with the reranker, keeps 500 and looks those up again
in full. This benchmark times that route against one that scores the paths from
a precomputed file, the *path graph*, and only then looks up the 500 it keeps.

**Short answer: the same answer 5 times sooner, about 10.5 s to 1.9 s, with the
256-wide reranker. Under a second needs a smaller reranker or fewer paths as
well:** 0.93 s with a 128-wide one.

Everything here is synthetic: the graph is the size of the real one, but its
edges and the rerankers' weights are random. The times are meaningful, and so
is whether two routes give the same answer from the same reranker. Nothing here
says whether a different reranker, or fewer paths, gives *good* answers.

## Why it works

All the reranker reads about a path is settled when the graph is released: a
vector per node, one per hop for how its edges read in the direction walked, and
a few counts. The path graph (`shepherd_utils/aragorn_path_graph.py`, built by
`scripts/build_aragorn_path_graph.py`) holds these per node and per hop, so:

- no edge is needed to score a path, and about 2 MB is looked up instead of 20;
- the kept paths are looked up in full once, so nothing is rehydrated;
- one worker does it all, where the query passed through six steps.

ARAX's shortcut, a precomputed score per edge, does not carry over: the reranker
scores a path as a whole.

The search is faster too, and finds the same paths. Each node's edges are sorted
cheapest first, and a quick first pass bounds what the 12,000th path can cost, so
most of a hub's edges are never read.

## Results

4 CPUs, no GPU, 12,000 paths. Through the whole stack (`stack.py`): API server,
Redis, Postgres and every worker, with a stand-in Retriever that waits 0.2 s per
lookup:

| | one user, median | slowest | 4 users, median | queries/s |
|---|---|---|---|---|
| today, width 256 | 10.53 s | 11.68 s | 12.47 s | 0.31 |
| path graph, width 256 | 1.90 s | 2.02 s | 6.07 s | 0.62 |
| path graph, width 128 | 0.93 s | 1.10 s | 2.27 s | 1.65 |

With 8 users, width 128: median 4.02 s, 1.84 queries/s. The 4 CPUs are shared by
the whole stack, the stand-in Retriever included. At width 256 both routes keep
the same 500 paths, with scores within 1e-7 and the same edges, on all six
queries.

The path graph route alone, without Retriever or the stack (`proposed.py
--paths`), as the range over the six queries:

| paths scored | width 256 | width 128 |
|---|---|---|
| 12,000 | 1.28-1.60 s | 0.54-0.81 s |
| 6,000 | 0.60-1.10 s | 0.30-0.49 s |
| 3,000 | 0.40-0.61 s | 0.18-0.38 s |

The builder took 3.5 minutes and about 6 GB for 31 million edges, not counting
the time to parse the KGX files or read the LMDB. The path graph is 2.0 GB at
width 128 and 2.4 GB at 256. The worker uses about 5 GB, page cache included.

## What was tried

- **Threads.** With 4 threads inside torch, a query that shared the CPUs with
  others took up to 18 s: its threads wait for each other at every step. Chunks
  scored side by side on a thread each don't, and are faster alone as well.
- **ONNX Runtime and int8** were slower than torch or changed the top 500.
- **bfloat16** halves the model's time at width 256 on a CPU with AMX and changes
  about 2 of the top 500; without AMX it may well be slower. Not used.
- **Smaller rerankers**, 12,000 paths on 4 threads: 128 wide with 2 layers
  0.25 s, 64 with 4 layers 0.28 s, 64 with 2 layers 0.13 s.

## On ARM

The reranker's attention is one tiny matrix product per path and head. On ARM
CPUs without bf16, torch hands each to oneDNN and the Arm Compute Library, where
paths of 3 hops or more hit a far slower routine: on an emulated Cortex-A76, 1.1 ms
a product against 0.06 ms at 2 hops. `keep_small_matmuls_off_onednn` in
`shepherd_utils/cpu.py` sets `TORCH_MKLDNN_MATMUL_MIN_DIM` so that torch multiplies
them itself; scores agree to 1e-7. `diagnose.py` shows the cost per path length.

## Running it

```sh
python benchmarks/aragorn_pathfinder/gen_data.py --out DATA
python benchmarks/aragorn_pathfinder/build_graph.py DATA --width 128
python benchmarks/aragorn_pathfinder/proposed.py DATA --width 128 --threads 4
python benchmarks/aragorn_pathfinder/current.py DATA --width 256 --out CURRENT
python benchmarks/aragorn_pathfinder/proposed.py DATA --width 256 --against CURRENT
python benchmarks/aragorn_pathfinder/stack.py DATA --route proposed --width 128 --out OUT
```

They need the workers' requirements and torch. `stack.py` also needs a Redis and
a Postgres of its own; see its docstring. No other service is contacted.

`reranker.py` is the architecture from ranking-agent/ranking-distillation.
