"""Search and score paths from one precomputed graph, before any lookup.

A path's score depends on its nodes, on how each hop's edges read and on two
context tables. All of that is fixed for a graph release, so
``scripts/build_aragorn_path_graph.py`` works it out beforehand, and a query
costs one search, one gather from memory-mapped arrays and one run of the
reranker. Edges are then looked up for the paths that are kept, not for every
path that was scored.

The directory holds, for N nodes and S slots (each pair of nodes is two slots,
one from either end)::

    nodes.txt           node CURIE per index
    offsets.npy         int64   (N + 1)  one past each node's last slot
    neighbors.npy       int32   (S)      a row's neighbours, cheapest first
    weights.npy         float32 (S)      the search graph's weights
    slot_phrases.npy    int32   (S, 2)   the hop read from the row's node, and
                                         to it; -1 where it cannot be walked
    slot_context.npy    float32 (S, 5)   edge context
    phrase_tokens.npy   float32 (P, D)
    node_tokens.npy     float16 (N, D)   node plus category
    node_context.npy    float32 (N, 4)
    node_categories.npy int32   (N)      row of categories.json
    categories.json     each distinct list of categories
    model.pt            the reranker as TorchScript
    config.json         its config, and what the graph was built from
"""

import json
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

# Where numba keeps what it compiles. Its default is beside this file, which
# the images' non-root user cannot write to, and it refuses to load without one.
os.environ.setdefault(
    "NUMBA_CACHE_DIR", os.path.join(tempfile.gettempdir(), "shepherd-numba")
)

import numba  # noqa: E402
import numpy as np  # noqa: E402

from shepherd_utils.cpu import keep_small_matmuls_off_onednn  # noqa: E402

ARRAYS = (
    "offsets",
    "neighbors",
    "weights",
    "slot_phrases",
    "slot_context",
    "phrase_tokens",
    "node_tokens",
    "node_context",
    "node_categories",
)
FILES = (
    *(f"{name}.npy" for name in ARRAYS),
    "nodes.txt",
    "categories.json",
    "model.pt",
    "config.json",
)
# Of what the files hold; 2 reads a node's category as Retriever serves it
FORMAT = 2
N_HOPS_SCALE = 8.0
# First hops looked at to estimate how much a bound would read
SAMPLED_HOPS = 2000
# (scalar, column of node_context, how it is reduced over the path)
NODE_SCALARS = (
    ("deg_out_max", 0, np.max),
    ("deg_out_mean", 0, np.mean),
    ("deg_in_max", 1, np.max),
    ("deg_in_mean", 1, np.mean),
    ("ic_mean", 2, np.mean),
    ("ic_present_frac", 3, np.mean),
)
EDGE_SCALARS = (
    "edge_count",
    "pubs",
    "primary_sources",
    "distinct_sources",
    "attributes_seen",
)
# Two-hop entries the first pass of a search reads from each end
FIRST_PASS = 400_000
GROWTH = 4


class PathGraph:
    """The precomputed arrays, memory-mapped so every process shares them."""

    def __init__(self, directory):
        self.directory = Path(directory)
        for name in ARRAYS:
            array = np.load(self.directory / f"{name}.npy", mmap_mode="r")
            setattr(self, name, np.asarray(array))
        self.config = json.loads((self.directory / "config.json").read_text())
        if self.config.get("format") != FORMAT:
            raise RuntimeError(
                f"{self.directory} was built by another version of "
                "scripts/build_aragorn_path_graph.py, which read some nodes "
                "differently; build it again"
            )
        self.config["length_scale"] = {
            int(length): tuple(scale)
            for length, scale in self.config["length_scale"].items()
        }
        self.categories = json.loads((self.directory / "categories.json").read_text())

    def read_through(self) -> None:
        """Read every array once, so the page cache holds them before the
        first query needs them."""
        for name in ARRAYS:
            with open(self.directory / f"{name}.npy", "rb") as f:
                while f.read(1 << 24):
                    pass

    def curies(self) -> list[str]:
        """Node CURIEs in index order."""
        found = (self.directory / "nodes.txt").read_text().splitlines()
        if len(found) != len(self.offsets) - 1:
            raise RuntimeError(
                f"{self.directory} holds {len(self.offsets) - 1} nodes in its "
                f"arrays but {len(found)} in nodes.txt"
            )
        return found

    def load_model(self):
        import torch

        keep_small_matmuls_off_onednn()
        model = torch.jit.load(str(self.directory / "model.pt"), map_location="cpu")
        model.eval()
        return model

    def in_category(self, category: str):
        """Whether each node is in ``category``; None where every node is."""
        if category in (None, "biolink:NamedThing"):
            return None
        holds = np.array([category in found for found in self.categories], dtype=bool)
        return holds[self.node_categories]


# --- search ------------------------------------------------------------------


@numba.njit(nogil=True, cache=True)
def _work(offsets, neighbors, weights, start, cap):
    """About how many two-hop entries are within ``cap`` of ``start``: a large
    row is sampled, evenly, so cheap and dear hops alike."""
    total = 0
    step = max(1, (offsets[start + 1] - offsets[start]) // SAMPLED_HOPS)
    for slot in range(offsets[start], offsets[start + 1], step):
        rest = cap - weights[slot]
        if rest < 0:
            break
        node = neighbors[slot]
        lo, hi = offsets[node], offsets[node + 1]
        total += np.searchsorted(weights[lo:hi], rest, side="right")
    return total * step


@numba.njit(nogil=True, cache=True)
def _legs(offsets, neighbors, weights, start, far, cap):
    """The one-hop leg and the two cheapest two-hop legs, through different
    intermediates, from ``start`` to every node, no leg over ``cap``.

    Rows are cheapest first, so each is left at its first entry that is too
    dear. ``via`` and ``slot`` are a two-hop leg's intermediate and last hop.
    """
    n = len(offsets) - 1
    one = np.full(n, np.inf, np.float32)
    one_slot = np.full(n, -1, np.int32)
    two = np.full((n, 2), np.inf, np.float32)
    via = np.full((n, 2), -1, np.int32)
    slot = np.full((n, 2), -1, np.int32)
    lo, hi = offsets[start], offsets[start + 1]
    for first in range(lo, hi):
        w = weights[first]
        if w > cap:
            break
        node = neighbors[first]
        if node == start or node == far:
            continue
        one[node] = w
        one_slot[node] = first
        rest = cap - w
        for last in range(offsets[node], offsets[node + 1]):
            x = weights[last]
            if x > rest:
                break
            m = neighbors[last]
            cost = w + x
            if cost >= two[m, 1] or m == start or m == far or m == node:
                continue
            if cost < two[m, 0]:
                two[m, 1], via[m, 1], slot[m, 1] = two[m, 0], via[m, 0], slot[m, 0]
                two[m, 0], via[m, 0], slot[m, 0] = cost, node, last
            else:
                two[m, 1], via[m, 1], slot[m, 1] = cost, node, last
    return one, one_slot, two, via, slot


@numba.njit(nogil=True, cache=True)
def _combine(one_s, two_s, via_s, one_t, two_t, via_t):
    """Each node's cheapest loopless path with it in the middle: the node, the
    cost and which legs (3 * source's + target's; 0 one hop, 1 and 2 two)."""
    n = len(one_s)
    middle = np.empty(n, np.int32)
    cost = np.empty(n, np.float32)
    pick = np.empty(n, np.int8)
    found = 0
    for m in range(n):
        if min(one_s[m], two_s[m, 0]) + min(one_t[m], two_t[m, 0]) == np.inf:
            continue
        best, chosen = np.float32(np.inf), -1
        for i in range(3):
            leg = one_s[m] if i == 0 else two_s[m, i - 1]
            if leg >= best:
                continue
            for j in range(3):
                total = leg + (one_t[m] if j == 0 else two_t[m, j - 1])
                if total < best and not (
                    i > 0 and j > 0 and via_s[m, i - 1] == via_t[m, j - 1]
                ):
                    best, chosen = total, 3 * i + j
        if chosen < 0:
            continue
        middle[found], cost[found], pick[found] = m, best, chosen
        found += 1
    return middle[:found], cost[:found], pick[:found]


@dataclass
class Paths:
    """Paths as node indexes and the slot of every hop, padded with -1,
    cheapest first. ``backward`` marks a slot from the row of the hop's far
    end."""

    nodes: np.ndarray  # (n, 5)
    slots: np.ndarray  # (n, 4)
    backward: np.ndarray  # (n, 4)
    hops: np.ndarray  # (n,)
    cost: np.ndarray  # (n,)

    def __len__(self) -> int:
        return len(self.nodes)

    def take(self, rows) -> "Paths":
        return Paths(
            self.nodes[rows],
            self.slots[rows],
            self.backward[rows],
            self.hops[rows],
            self.cost[rows],
        )


def no_paths() -> Paths:
    return Paths(
        np.zeros((0, 5), np.int64),
        np.zeros((0, 4), np.int64),
        np.zeros((0, 4), bool),
        np.zeros(0, np.int64),
        np.zeros(0, np.float32),
    )


def _assemble(source, target, middle, cost, pick, from_s, from_t) -> Paths:
    """The chosen middles' paths, a three-hop one once though it is centred
    on both its intermediates."""
    _, slot1_s, _, via_s, slot_s = from_s
    _, slot1_t, _, via_t, slot_t = from_t
    n = len(middle)
    if not n:
        return no_paths()
    nodes = np.full((n, 5), -1, np.int64)
    slots = np.full((n, 4), -1, np.int64)
    backward = np.zeros((n, 4), bool)
    i, j = pick // 3, pick % 3
    a = np.where(i > 0, via_s[middle, np.maximum(i - 1, 0)], -1)
    b = np.where(j > 0, via_t[middle, np.maximum(j - 1, 0)], -1)
    rows = np.arange(n)
    nodes[:, 0] = source
    at = np.ones(n, np.int64)

    def step(where, node, slot, back):
        r = rows[where]
        nodes[r, at[r]] = node[where]
        slots[r, at[r] - 1] = slot[where]
        backward[r, at[r] - 1] = back
        at[r] += 1

    everywhere = np.ones(n, bool)
    step(i > 0, a, slot1_s[a], False)
    into = np.where(i > 0, slot_s[middle, np.maximum(i - 1, 0)], slot1_s[middle])
    step(everywhere, middle, into, False)
    step(j > 0, b, slot_t[middle, np.maximum(j - 1, 0)], True)
    last = np.where(j > 0, slot1_t[b], slot1_t[middle])
    step(everywhere, np.full(n, target), last, True)
    hops = at - 1

    key = nodes[:, 1] * (nodes.max() + 1) + nodes[:, 2]
    key = np.where(hops == 3, key, -1 - rows)
    _, first = np.unique(key, return_index=True)
    return Paths(nodes, slots, backward, hops, cost).take(np.sort(first))


def search(graph: PathGraph, source: int, target: int, max_paths: int):
    """The ``max_paths`` cheapest paths, one for each node they are centred on.

    The same paths as searching every two-hop leg, for less reading. A first
    pass over the cheap legs alone finds enough paths to bound what the last
    one kept can cost; no leg over that bound, less the cheapest the other end
    can add, is in a path worth keeping, and the second pass reads up to it.
    """
    offsets, neighbors, weights = graph.offsets, graph.neighbors, graph.weights
    ends = (source, target)
    if source == target or any(offsets[end] == offsets[end + 1] for end in ends):
        return no_paths()
    cheapest = [float(weights[offsets[end]]) for end in ends]
    everything = [_work(offsets, neighbors, weights, end, np.inf) for end in ends]

    def bound_for(work):
        """About the largest path cost whose legs are at most ``work``
        entries. It decides how much is read, never what is found."""
        lo, hi = 0.0, 256.0
        for _ in range(14):
            mid = (lo + hi) / 2
            over = any(
                _work(offsets, neighbors, weights, end, mid - other) > work
                for end, other in zip(ends, reversed(cheapest))
            )
            lo, hi = (lo, mid) if over else (mid, hi)
        return lo

    def within(bound):
        caps = [np.float32(bound - other) for other in reversed(cheapest)]
        with ThreadPoolExecutor(2) as threads:
            from_s, from_t = threads.map(
                lambda end, far, cap: _legs(offsets, neighbors, weights, end, far, cap),
                ends,
                reversed(ends),
                caps,
            )
        middle, cost, pick = _combine(
            from_s[0], from_s[2], from_s[3], from_t[0], from_t[2], from_t[3]
        )
        # Three-hop paths come up twice
        keep = min(len(cost), 2 * max_paths)
        if keep < len(cost):
            nearest = np.argpartition(cost, keep - 1)[:keep]
            middle, cost, pick = middle[nearest], cost[nearest], pick[nearest]
        order = np.argsort(cost, kind="stable")
        return _assemble(
            source, target, middle[order], cost[order], pick[order], from_s, from_t
        )

    work = FIRST_PASS
    while max(everything) > work * GROWTH:
        paths = within(bound_for(work))
        if len(paths) >= max_paths:
            # A little over, for sums taken in another order
            paths = within(float(paths.cost[max_paths - 1]) + 1e-3)
            return paths.take(slice(max_paths))
        work *= GROWTH
    return within(np.inf).take(slice(max_paths))


def through(paths: Paths, allowed) -> Paths:
    """The paths with an ``allowed`` node between their ends; all of them where
    it is None."""
    if allowed is None:
        return paths
    between = paths.nodes[:, 1:4]
    inside = np.arange(1, 4) < paths.hops[:, None]
    return paths.take((allowed[between] & inside).any(axis=1))


def search_and_score(
    graph: PathGraph, model, source, target, max_paths, category, keep, threads=1
):
    """The ``keep`` best-scoring of the ``max_paths`` cheapest paths, best
    first, less those without a node of ``category``, their scores, how many were scored, and the seconds the search took.
    """
    started = time.monotonic()
    paths = search(graph, source, target, max_paths)
    paths = through(paths, graph.in_category(category))
    searched = time.monotonic() - started
    if len(paths):
        paths = paths.take(walkable(graph, paths))
    scores = score(graph, paths, model, threads)
    best = np.argsort(-scores, kind="stable")[:keep]
    return paths.take(best), scores[best], len(paths), searched


# --- score -------------------------------------------------------------------


def features(graph: PathGraph, paths: Paths):
    """``(node tokens, hop tokens, scalars)`` of paths of one length whose
    every hop can be walked."""
    hops = int(paths.hops[0])
    nodes, slots = paths.nodes[:, : hops + 1], paths.slots[:, :hops]
    phrases = graph.slot_phrases[slots, paths.backward[:, :hops].astype(np.int64)]
    names = graph.config["scalar_names"]
    column = {name: i for i, name in enumerate(names)}
    scalars = np.zeros((len(nodes), len(names)), np.float32)
    scalars[:, column["n_hops_scaled"]] = hops / N_HOPS_SCALE
    if graph.config["node_context"]:
        context = graph.node_context[nodes]
        for name, i, reduce in NODE_SCALARS:
            scalars[:, column[name]] = reduce(context[:, :, i], axis=1)
    if graph.config["edge_context"]:
        context = graph.slot_context[slots]
        for i, name in enumerate(EDGE_SCALARS):
            scalars[:, column[f"{name}_mean"]] = context[:, :, i].mean(axis=1)
            scalars[:, column[f"{name}_min"]] = context[:, :, i].min(axis=1)
    return (
        graph.node_tokens[nodes].astype(np.float32),
        graph.phrase_tokens[phrases],
        scalars,
    )


def walkable(graph: PathGraph, paths: Paths) -> np.ndarray:
    """Which paths the reranker can read: every hop has a wording in the
    direction walked, and the length has a scale."""
    phrases = graph.slot_phrases[paths.slots, paths.backward.astype(np.int64)]
    return ((phrases >= 0) | (paths.slots < 0)).all(axis=1) & np.isin(
        paths.hops, list(graph.config["length_scale"])
    )


def score(
    graph: PathGraph, paths: Paths, model, threads: int = 1, chunk_size: int = 256
) -> np.ndarray:
    """Every path's score in (0, 1), as score_paths gives it.

    Chunks are scored side by side, each on one thread. Giving torch the threads
    instead has them all wait for each other at every step of the model, and
    with other queries on the same CPUs a run can take ten times as long.
    """
    import torch

    scores = np.zeros(len(paths), np.float64)

    def score_chunk(chunk):
        hops = int(paths.hops[chunk[0]])
        mean, spread = graph.config["length_scale"][hops]
        node_t, edge_t, scalars = features(graph, paths.take(chunk))
        with torch.inference_mode():
            raw = model.score_tokens(
                torch.from_numpy(node_t),
                torch.from_numpy(edge_t),
                torch.full((len(chunk),), hops, dtype=torch.int64),
                torch.from_numpy(scalars),
                torch.zeros(len(chunk), dtype=torch.int64),
            )
        z = (raw.float().numpy().astype(np.float64) - mean) / spread
        scores[chunk] = 1.0 / (1.0 + np.exp(-z))

    chunks = []
    for hops in np.unique(paths.hops):
        rows = np.flatnonzero(paths.hops == hops)
        chunks += [rows[lo : lo + chunk_size] for lo in range(0, len(rows), chunk_size)]
    if threads == 1:
        for chunk in chunks:
            score_chunk(chunk)
    else:
        with ThreadPoolExecutor(
            threads, initializer=torch.set_num_threads, initargs=(1,)
        ) as pool:
            list(pool.map(score_chunk, chunks))
    return scores
