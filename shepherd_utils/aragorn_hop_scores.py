"""Ranking Aragorn's pathfinder paths by a stored score per hop: experimental.

A small model is trained to imitate the reranker with a sum: each hop of a path
adds a number that depends on that hop alone, and each length adds a constant.
So the numbers can be worked out for the whole graph ahead of time, and a path
is scored by adding up to four of them. ``RANKINGS`` are the ways to use that,
which benchmarks/aragorn_pathfinder/bakeoff.py trains, builds and compares. The
worker takes one from ``PATHFINDER_RANKING``; by default it uses none of this.

A hop scores by the direction it is walked. ``hop_scores.npy`` holds both for
each slot of the path graph (shepherd_utils/aragorn_path_graph.py), and the
``forward_*`` and ``backward_*`` arrays hold each node's hops out and hops in,
best first, which is what lets a search for the best sums skip most of them.
Costs are scores negated, so as in the path graph the cheapest comes first.
"""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numba
import numpy as np

from shepherd_utils import aragorn_path_graph as path_graph
from shepherd_utils.aragorn_path_graph import PathGraph, Paths, no_paths

# What ranks the paths, and where they come from
RANKINGS = (
    "reranker",  # the cheapest, by the reranker: no hop scores
    "hybrid",  # the cheapest, cut by hop scores, by the reranker
    "additive",  # the cheapest, by hop scores
    "additive_search",  # the best by hop scores, by hop scores
    "additive_search_reranked",  # the best by hop scores, by the reranker
)
DIRECTIONS = ("forward", "backward")
LENGTHS = (2, 3, 4)


@dataclass
class Hops:
    """Each node's hops in one direction, cheapest first, without those the
    reranker cannot read."""

    offsets: np.ndarray
    neighbors: np.ndarray
    costs: np.ndarray
    slots: np.ndarray  # in the path graph


class HopScores:
    def __init__(self, directory, graph: PathGraph):
        self.directory = Path(directory)
        self.config = json.loads((self.directory / "config.json").read_text())
        slots = len(graph.neighbors)
        if self.config["slots"] != slots or self.config["release"] != graph.config.get(
            "release"
        ):
            raise RuntimeError(
                f"The hop scores in {directory} were made for another path graph: "
                f"{self.config['slots']} slots of release {self.config['release']}, "
                f"not {slots} of {graph.config.get('release')}"
            )

        def load(name):
            return np.load(self.directory / f"{name}.npy", mmap_mode="r")

        self.scores = load("hop_scores")
        self.forward, self.backward = (
            Hops(
                *(
                    load(f"{direction}_{part}")
                    for part in ("offsets", "neighbors", "costs", "slots")
                )
            )
            for direction in DIRECTIONS
        )
        # By number of hops
        self.length_scores = np.zeros(5, np.float32)
        for length in LENGTHS:
            self.length_scores[length] = self.config["length_scores"][str(length)]

    def read_through(self) -> None:
        """Read every array once, into the page cache."""
        for file in self.directory.glob("*.npy"):
            with open(file, "rb") as f:
                while f.read(1 << 24):
                    pass

    def sums(self, paths: Paths) -> np.ndarray:
        """Each path's score: its hops' and its length's, on the scale of the
        reranker's before the sigmoid."""
        each = self.scores[paths.slots, paths.backward.astype(np.int64)]
        each = np.where(paths.slots >= 0, each, 0.0)
        return each.sum(axis=1) + self.length_scores[paths.hops]


def write_hop_scores(graph: PathGraph, scores, length_scores: dict, out: Path):
    """Write the directory ``HopScores`` reads. ``scores`` is ``(slots, 2)``:
    the hop walked from the row's node, and to it."""
    offsets = np.asarray(graph.offsets)
    row = np.repeat(np.arange(len(offsets) - 1, dtype=np.int32), np.diff(offsets))
    np.save(out / "hop_scores.npy", scores.astype(np.float32))
    for side, direction in enumerate(DIRECTIONS):
        kept = np.flatnonzero(graph.slot_phrases[:, side] >= 0)
        costs = -scores[kept, side].astype(np.float32)
        order = np.lexsort((costs, row[kept]))
        slots = kept[order]
        starts = np.zeros(len(offsets), np.int64)
        np.cumsum(np.bincount(row[slots], minlength=len(offsets) - 1), out=starts[1:])
        np.save(out / f"{direction}_offsets.npy", starts)
        np.save(out / f"{direction}_neighbors.npy", graph.neighbors[slots])
        np.save(out / f"{direction}_costs.npy", costs[order])
        np.save(out / f"{direction}_slots.npy", slots.astype(np.int32))
    (out / "config.json").write_text(
        json.dumps(
            {
                "slots": len(row),
                "release": graph.config.get("release"),
                "length_scores": {str(k): float(v) for k, v in length_scores.items()},
            }
        )
    )


# --- search ------------------------------------------------------------------


@numba.njit(nogil=True, cache=True)
def _cheapest_two_hops(offsets, neighbors, costs, start):
    """No two-hop leg from ``start`` costs less."""
    best = np.inf
    for first in range(offsets[start], offsets[start + 1]):
        node = neighbors[first]
        if offsets[node] < offsets[node + 1]:
            best = min(best, costs[first] + costs[offsets[node]])
    return best


@numba.njit(nogil=True, cache=True)
def _work(offsets, neighbors, costs, start, cap, sampled):
    """About how many two-hop legs from ``start`` cost at most ``cap``."""
    total = 0
    step = max(1, (offsets[start + 1] - offsets[start]) // sampled)
    for first in range(offsets[start], offsets[start + 1], step):
        node = neighbors[first]
        lo, hi = offsets[node], offsets[node + 1]
        total += np.searchsorted(costs[lo:hi], cap - costs[first], side="right")
    return total * step


@numba.njit(nogil=True, cache=True)
def _legs(offsets, neighbors, costs, start, far, cap_one, cap_two):
    """As the path graph's ``_legs``, for costs of either sign: a dear first
    hop can be made up for by the second, so no first hop ends the search."""
    n = len(offsets) - 1
    one = np.full(n, np.inf, np.float32)
    one_slot = np.full(n, -1, np.int32)
    two = np.full((n, 2), np.inf, np.float32)
    via = np.full((n, 2), -1, np.int32)
    slot = np.full((n, 2), -1, np.int32)
    for first in range(offsets[start], offsets[start + 1]):
        w = costs[first]
        node = neighbors[first]
        if node == start or node == far:
            continue
        # Kept whatever it costs: a two-hop leg through here needs its slot
        one_slot[node] = first
        if w <= cap_one:
            one[node] = w
        rest = cap_two - w
        for last in range(offsets[node], offsets[node + 1]):
            x = costs[last]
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
def _combine(one_s, two_s, via_s, one_t, two_t, via_t, length_costs, allowed):
    """As the path graph's ``_combine``, with a cost for each length."""
    n = len(one_s)
    middle = np.empty(n, np.int32)
    cost = np.empty(n, np.float32)
    pick = np.empty(n, np.int8)
    found = 0
    for m in range(n):
        best, chosen = np.float32(np.inf), -1
        for i in range(3):
            leg = one_s[m] if i == 0 else two_s[m, i - 1]
            if leg == np.inf:
                continue
            for j in range(3):
                total = leg + (one_t[m] if j == 0 else two_t[m, j - 1])
                total += length_costs[2 + (i > 0) + (j > 0)]
                if total >= best or (
                    i > 0 and j > 0 and via_s[m, i - 1] == via_t[m, j - 1]
                ):
                    continue
                if len(allowed) and not (
                    allowed[m]
                    or (i > 0 and allowed[via_s[m, i - 1]])
                    or (j > 0 and allowed[via_t[m, j - 1]])
                ):
                    continue
                best, chosen = total, 3 * i + j
        if chosen >= 0:
            middle[found], cost[found], pick[found] = m, best, chosen
            found += 1
    return middle[:found], cost[:found], pick[:found]


def search(hops: HopScores, source: int, target: int, max_paths: int, allowed=None):
    """The ``max_paths`` best-scoring paths, one for each node they are centred
    on, best first: ``path_graph.search`` with the hop scores for weights.

    With ``allowed``, a path whose only allowed node is off centre is found
    only if its legs are among the two best there, as in that search."""
    sides = ((hops.forward, source, target), (hops.backward, target, source))
    if source == target or any(
        side.offsets[start] == side.offsets[start + 1] for side, start, _ in sides
    ):
        return no_paths()
    allowed = np.zeros(0, bool) if allowed is None else allowed
    extra = -hops.length_scores
    arrays = [(side.offsets, side.neighbors, side.costs) for side, _, _ in sides]
    # The least a leg of one hop, and of two, can cost from each end
    least = [
        (float(side.costs[side.offsets[start]]), _cheapest_two_hops(*array, start))
        for array, (side, start, _) in zip(arrays, sides)
    ]

    def caps(bound, other):
        """What a leg of one hop, and of two, may cost in a path within
        ``bound``, given the least the other end adds."""
        one, two = other
        return (
            bound - min(one + extra[2], two + extra[3]),
            bound - min(one + extra[3], two + extra[4]),
        )

    def work(bound):
        return max(
            _work(
                *array, start, caps(bound, least[1 - end])[1], path_graph.SAMPLED_HOPS
            )
            for end, (array, (_, start, _)) in enumerate(zip(arrays, sides))
        )

    lowest = min(
        a + b + extra[2 + i + j]
        for i, a in enumerate(least[0])
        for j, b in enumerate(least[1])
    )

    def bound_for(entries):
        """About the largest bound that reads at most ``entries`` legs. It
        decides how much is read, never what is found."""
        reach = 1.0
        while work(lowest + reach) <= entries:
            reach *= 2
        lo, hi = 0.0, reach
        for _ in range(12):
            mid = (lo + hi) / 2
            lo, hi = (lo, mid) if work(lowest + mid) > entries else (mid, hi)
        return lowest + lo

    def within(bound):
        def legs(end):
            _, start, far = sides[end]
            return _legs(*arrays[end], start, far, *caps(bound, least[1 - end]))

        with ThreadPoolExecutor(2) as threads:
            from_s, from_t = threads.map(legs, (0, 1))
        middle, cost, pick = _combine(
            *(from_s[i] for i in (0, 2, 3)),
            *(from_t[i] for i in (0, 2, 3)),
            extra,
            allowed,
        )
        keep = min(len(cost), 2 * max_paths)  # three-hop paths come up twice
        if keep < len(cost):
            nearest = np.argpartition(cost, keep - 1)[:keep]
            middle, cost, pick = middle[nearest], cost[nearest], pick[nearest]
        order = np.argsort(cost, kind="stable")
        paths = path_graph._assemble(
            source, target, middle[order], cost[order], pick[order], from_s, from_t
        )
        # From places in each direction's arrays to slots of the path graph
        walked = paths.slots >= 0
        for side, where in (
            (hops.forward, walked & ~paths.backward),
            (hops.backward, walked & paths.backward),
        ):
            paths.slots[where] = side.slots[paths.slots[where]]
        return paths

    everything, entries = work(np.inf), path_graph.FIRST_PASS
    while everything > entries * path_graph.GROWTH:
        paths = within(bound_for(entries))
        if len(paths) >= max_paths:
            # A little over, for sums taken in another order
            paths = within(float(paths.cost[max_paths - 1]) + 1e-3)
            return paths.take(slice(max_paths))
        entries *= path_graph.GROWTH
    return within(np.inf).take(slice(max_paths))


# --- the rankings ------------------------------------------------------------


def rank(
    ranking: str,
    graph: PathGraph,
    model,
    hops: HopScores | None,
    source: int,
    target: int,
    max_paths: int,
    survivors: int,
    category: str | None,
    keep: int,
    threads: int = 1,
):
    """``path_graph.search_and_score`` by any of ``RANKINGS``: the ``keep``
    best paths, their scores, how many were considered, and the seconds the
    search took. ``survivors`` is how many the reranker sees after hop scores
    have chosen."""
    if ranking == "reranker":
        return path_graph.search_and_score(
            graph, model, source, target, max_paths, category, keep, threads
        )
    if ranking not in RANKINGS:
        raise ValueError(f"{ranking!r} is not one of {RANKINGS}")
    allowed = graph.in_category(category)
    reranked = ranking in ("hybrid", "additive_search_reranked")
    chosen = max(survivors, keep) if reranked else keep
    started = time.monotonic()
    if ranking.startswith("additive_search"):
        paths = search(hops, source, target, chosen, allowed)
        searched = time.monotonic() - started
        considered = len(paths)
        scores = -paths.cost
    else:
        paths = path_graph.search(graph, source, target, max_paths)
        paths = path_graph.through(paths, allowed)
        searched = time.monotonic() - started
        if len(paths):
            paths = paths.take(path_graph.walkable(graph, paths))
        considered = len(paths)
        scores = hops.sums(paths)
        best = np.argsort(-scores, kind="stable")[:chosen]
        paths, scores = paths.take(best), scores[best]
    if not reranked:
        scores = 1.0 / (1.0 + np.exp(-scores.astype(np.float64)))
        return paths, scores, considered, searched
    scores = path_graph.score(graph, paths, model, threads)
    best = np.argsort(-scores, kind="stable")[:keep]
    return paths.take(best), scores[best], considered, searched
