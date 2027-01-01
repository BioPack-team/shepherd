# The bake-off: ranking paths by a stored score per hop

Scoring is most of what is left of a query's time once paths are scored before
their edges are looked up ([README](README.md)). A reranker that reads a whole
path cannot be worked out ahead of time; a sum over its hops can. Here a small
model is trained to imitate the reranker with such a sum, every hop in the graph
is scored with it, and the ways to use those scores are compared:

| `PATHFINDER_RANKING` | finds its paths by | ranks them by |
|---|---|---|
| `reranker` (default) | cheapest 12,000 | the reranker |
| `hybrid` | cheapest 12,000, cut to 1,000 by hop scores | the reranker |
| `additive` | cheapest 12,000 | hop scores |
| `additive_search` | best sums of hop scores | hop scores |
| `additive_search_reranked` | best 1,000 sums of hop scores | the reranker |

`PATHFINDER_SURVIVORS` is the 1,000. Scoring fewer paths with the reranker,
`PATHFINDER_MAX_PATHS=3000`, is the control: it needs no new model.

## Running it

`bakeoff.py --help` has the commands: `collect` has the reranker score the paths
of many pairs, `train` fits the hop scorer, `build` scores every hop, and a
second round of all three adds the paths the search by hop scores finds. Then
`compare`. All of it needs only a path graph, and pairs of nodes to train on:
real ones, like those users ask about, **and none from the benchmark that will
judge the result** (`--exclude`). On 4 CPUs with 120 pairs, both rounds took
about 7 minutes at full size with the 128-wide reranker.

`build` writes `hop_scores/` into the path graph's directory (1.3 GB), where the
worker finds it. Set `PATHFINDER_RANKING` and restart the worker to have real
queries answered by one of these.

## On synthetic data

The full-size synthetic graph, a reranker with random weights, 11 pairs that were
not trained on, 4 threads; search and scoring only. "Same" is how much of the
current top N it also has.

| | median | slowest | same top 10 | same top 500 |
|---|---|---|---|---|
| reranker, 12,000 paths | 0.53 s | 0.85 s | | |
| reranker, 3,000 paths | 0.16 s | 0.40 s | 47% | 47% |
| hybrid, 1,000 | 0.08 s | 0.36 s | 96% | 75% |
| hybrid, 2,000 | 0.12 s | 0.41 s | 99% | 91% |
| additive | 0.03 s | 0.28 s | 25% | 53% |
| additive search | 0.02 s | 0.09 s | 5% | 16% |
| additive search, 1,000 reranked | 0.08 s | 0.18 s | 21% | 22% |

**Only the times carry over to real data.** How well a sum imitates a reranker
with random weights says nothing about the real one, and here a path's cost has
nothing to do with its score, which makes the control look worse than it may be.
The searches differ from the current answer because they look beyond the cheapest
12,000 paths. On average the reranker scored the 500 that `additive_search_reranked`
kept higher than the current 500. Whether such paths are better answers, or only
ones the reranker was never trained to doubt, is for a benchmark with known
answers to say.

What is checked is that it does what it says: the search finds the same paths as
trying every one, and the training recovers a reranker that really is a sum
(`tests/unit/test_aragorn_hop_scores.py`).

With a required intermediate category, a path is found if the node in its middle
has the category; where only another node does, it may be missed. The search for
the cheapest paths does the same.
