"""ARAX's pathfinder over a graph whose edges are scored already.

catrax-pathfinder ranks a node's neighbours with an XGBoost model and expands
the best 75, from each end of the query; joins the two sides at every node
both reach; and keeps the 500 paths whose edge scores have the highest
geometric mean. An edge's score depends on its two nodes, the knowledge
graph, the NGD and degree databases and the model, not on the query, yet the
package fetches and scores every edge again for each one: 152 Retriever
queries and tens of seconds of CPU.

``scripts/build_arax_pathfinder_graph.py`` scores every edge once for a
graph release, with the package's own model and features, and writes the
search graph this module reads:

    offsets.npy         int64, each node's first slot, and one past the last
    neighbors.npy       int32, the neighbour in each slot, best score first
    weights.npy         float32, the score of the slot's edge
    categories.npy      each node's category, an index into meta.json's list
    ids.bin             the nodes' CURIEs, one after another
    id_offsets.npy      int64, where each CURIE starts, and the end
    id_order.npy        int32, the nodes in the order of their CURIEs
    names.bin           the nodes' names, as the CURIEs
    name_offsets.npy
    meta.json           what it was built from

The files are memory-mapped, so the pool's processes share one copy.
``search`` then does what the package does after scoring. It returns the
package's paths, including two things the package does that may not be meant:

- a required intermediate category is only looked for at the node where the
  two sides meet: the package drops the ``biolink:`` prefix from the category
  of a node it expands, so its comparison never matches the others;
- given categories, paths with fewer than two intermediates are dropped. The
  worker always gives some (NamedThing's descendants when the query has none).

Paths with exactly equal scores come out in the order of their nodes here,
and in no fixed order from the package.
"""

import json
import os
from collections import defaultdict
from itertools import pairwise

import numpy as np

VERSION = 1
# As the worker asks of the package
TOP_K = 75
MAX_PATHS = 500
MAX_NODE_DEGREE = 10000
# As the package asks of Retriever
MIN_INFORMATION_CONTENT = 69

ARRAYS = (
    "offsets",
    "neighbors",
    "weights",
    "categories",
    "id_offsets",
    "id_order",
    "name_offsets",
)
BLOBS = ("ids", "names")
FILES = (*(f"{a}.npy" for a in ARRAYS), *(f"{b}.bin" for b in BLOBS), "meta.json")

_graphs: dict = {}


class SearchGraph:
    """The files of a search graph, memory-mapped."""

    def __init__(self, directory: str):
        with open(os.path.join(directory, "meta.json"), encoding="utf-8") as file:
            self.meta = json.load(file)
        if self.meta.get("version") != VERSION:
            raise ValueError(
                f"{directory} is search graph version {self.meta.get('version')}; "
                f"this code reads version {VERSION}. Build it again."
            )
        self.directory = directory
        for name in ARRAYS:
            path = os.path.join(directory, f"{name}.npy")
            setattr(self, name, np.load(path, mmap_mode="r"))
        for name in BLOBS:
            path = os.path.join(directory, f"{name}.bin")
            empty = os.path.getsize(path) == 0
            blob = b"" if empty else np.memmap(path, dtype=np.uint8, mode="r")
            setattr(self, name, blob)
        self.category_names = self.meta["categories"]
        # The release of the knowledge graph it was built from, None if that
        # graph did not say
        self.release = (self.meta.get("graph_metadata") or {}).get("version")

    def __len__(self) -> int:
        return len(self.offsets) - 1

    def _id_bytes(self, node: int) -> bytes:
        return bytes(self.ids[self.id_offsets[node] : self.id_offsets[node + 1]])

    def index(self, curie: str) -> int | None:
        """The node with a CURIE, or None."""
        wanted = curie.encode()
        low, high = 0, len(self)
        while low < high:
            middle = (low + high) // 2
            if self._id_bytes(int(self.id_order[middle])) < wanted:
                low = middle + 1
            else:
                high = middle
        if low == len(self):
            return None
        node = int(self.id_order[low])
        return node if self._id_bytes(node) == wanted else None

    def curie(self, node: int) -> str:
        return self._id_bytes(node).decode()

    def name(self, node: int) -> str:
        """A node's name, empty when the graph has none for it."""
        start, end = self.name_offsets[node], self.name_offsets[node + 1]
        return bytes(self.names[start:end]).decode()

    def read_through(self) -> int:
        """Read every file once, so the page cache holds them before the first
        search. Returns the bytes read."""
        total = 0
        for name in FILES:
            with open(os.path.join(self.directory, name), "rb") as file:
                while block := file.read(1 << 24):
                    total += len(block)
        return total


def is_present(directory: str) -> bool:
    return bool(directory) and all(
        os.path.isfile(os.path.join(directory, name)) for name in FILES
    )


def open_graph(directory: str) -> SearchGraph | None:
    """The search graph in a directory, opened once per process; None when
    the directory does not hold one."""
    if directory not in _graphs:
        if not is_present(directory):
            return None
        _graphs[directory] = SearchGraph(directory)
    return _graphs[directory]


def _log(weights):
    """What an edge adds to its path's log score, and to the number of edges
    that score is the mean over: the package leaves out an edge scored 1."""
    weights = np.asarray(weights, dtype=np.float64)
    counted = weights < 1
    logs = np.zeros(len(weights))
    np.log(weights, out=logs, where=counted)
    return logs, counted.astype(np.int64)


def _side(graph: SearchGraph, start: int):
    """Every path of up to two edges out of ``start``, as the package's
    search leaves them, sorted by the node they end at: that node, the
    intermediate (-1 when there is none), the edges, and the log score with
    the number of edges in it."""
    offsets, neighbors, weights = graph.offsets, graph.neighbors, graph.weights
    slots = slice(int(offsets[start]), int(offsets[start + 1]))
    near = np.asarray(neighbors[slots], dtype=np.int64)
    logs, counted = _log(weights[slots])
    # An edge from the node to itself takes a place among the best but leads
    # to no path without a repeated node.
    direct = near != start
    count = int(direct.sum())
    ends = [np.array([start]), near[direct]]
    vias = [np.array([-1]), np.full(count, -1)]
    hops = [np.array([0]), np.ones(count, dtype=np.int64)]
    scores = [np.zeros(1), logs[direct]]
    counts = [np.zeros(1, dtype=np.int64), counted[direct]]
    for place, via in enumerate(near[:TOP_K].tolist()):
        if via == start:
            continue
        slots = slice(int(offsets[via]), int(offsets[via + 1]))
        far = np.asarray(neighbors[slots], dtype=np.int64)
        kept = (far != start) & (far != via)
        far_logs, far_counted = _log(weights[slots])
        count = int(kept.sum())
        ends.append(far[kept])
        vias.append(np.full(count, via))
        hops.append(np.full(count, 2))
        scores.append(logs[place] + far_logs[kept])
        counts.append(counted[place] + far_counted[kept])
    ends = np.concatenate(ends)
    order = np.argsort(ends, kind="stable")
    rest = (np.concatenate(part)[order] for part in (vias, hops, scores, counts))
    return ends[order], *rest


def _join(left, right):
    """The positions in two sorted arrays of every pair of equal entries."""
    first = np.searchsorted(right, left, side="left")
    per_left = np.searchsorted(right, left, side="right") - first
    i = np.repeat(np.arange(len(left)), per_left)
    if not len(i):
        return i, i
    ends = np.cumsum(per_left)
    j = np.arange(len(i)) + np.repeat(first - (ends - per_left), per_left)
    return i, j


def _path_nodes(source, target, before, middle, after) -> tuple[int, ...]:
    """The nodes of a joined path. ``before`` and ``after`` are -1 where a
    side has no intermediate, and ``middle`` is an end of the query where a
    side has no edge."""
    inner = (before, middle, after)
    ends = (source, target, -1)
    return (source, *(node for node in inner if node not in ends), target)


def search(
    graph: SearchGraph,
    source: int,
    target: int,
    categories=frozenset(),
    blocked_curies=frozenset(),
    blocked_synonyms=frozenset(),
    limit: int = MAX_PATHS,
) -> tuple[list[tuple[tuple[int, ...], float]], int]:
    """The best paths of up to four edges between two nodes, best first, each
    with its score, and how many were joined to choose them from."""
    if source == target:
        return [], 0
    end_1, via_1, hops_1, log_1, count_1 = _side(graph, source)
    end_2, via_2, hops_2, log_2, count_2 = _side(graph, target)
    i, j = _join(end_1, end_2)
    middle, before, after = end_1[i], via_1[i], via_2[j]
    hops = hops_1[i] + hops_2[j]
    kept = (
        (before != target)
        & (after != source)
        & ((before != after) | (before < 0))
        # A side reaches the far end of the query only as a whole path
        & ((middle != source) | (hops_1[i] == 0))
        & ((middle != target) | (hops_2[j] == 0))
    )
    joined = int(kept.sum())
    if categories:
        wanted = np.array([name in categories for name in graph.category_names], bool)
        kept &= (hops >= 3) & wanted[graph.categories[middle]]
    at = np.flatnonzero(kept)
    i, j, middle, before, after = i[at], j[at], middle[at], before[at], after[at]
    hops, count = hops[at], count_1[i] + count_2[j]
    scores = np.exp((log_1[i] + log_2[j]) / np.maximum(count, 1))
    scores[hops == 1] = 1.0  # as the package scores a single edge

    verdicts: dict[int, bool] = {}

    def blocked(node):
        if node not in verdicts:
            verdicts[node] = graph.curie(node) in blocked_curies or (
                graph.name(node).lower() in blocked_synonyms
            )
        return verdicts[node]

    # Best first, as few as it takes: a path can be joined at up to three of
    # its nodes, and the block list takes some.
    take = min(4 * limit, len(at))
    while True:
        best = np.arange(len(at))
        if take < len(at):
            best = np.argpartition(-scores, take - 1)[:take]
        best = best[
            np.lexsort((after[best], middle[best], before[best], -scores[best]))
        ]
        paths: dict[tuple[int, ...], float] = {}
        for k in best.tolist():
            nodes = _path_nodes(
                source, target, int(before[k]), int(middle[k]), int(after[k])
            )
            # The package's block list leaves out paths of two edges too
            if nodes in paths or (hops[k] >= 3 and any(map(blocked, nodes[1:-1]))):
                continue
            paths[nodes] = float(scores[k])
            if len(paths) == limit:
                break
        if len(paths) == limit or take == len(at):
            return list(paths.items()), joined
        take = min(4 * take, len(at))


def edge_lookup(paths, submitter: str, timeout) -> dict:
    """One Retriever query for every edge between the neighbouring nodes of
    paths given as CURIEs: gandalf's ``pairs`` hold it to those."""
    pairs = sorted({tuple(sorted(hop)) for path in paths for hop in pairwise(path)})
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"ids": sorted({pair[0] for pair in pairs})},
                    "n1": {"ids": sorted({pair[1] for pair in pairs})},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            }
        },
        "parameters": {
            "tiers": [0],
            "subclass": False,
            "pairs": [list(pair) for pair in pairs],
            "exclude_results": True,
            "timeout": timeout,
        },
        "submitter": submitter,
    }


def other_release(graph: SearchGraph, response: dict) -> str | None:
    """The release of the knowledge graph a Retriever response came from,
    when it is not the one the search graph was built from. None when they
    are the same, or when either does not say."""
    served = (response.get("data_release_versions") or {}).get("translator_kg")
    if served and graph.release and served != graph.release:
        return served
    return None


def package_result(paths, pinned_keys, knowledge_graph):
    """``(result, aux_graphs, knowledge_graph)`` as the package's
    ``get_paths`` returns them, from ``(CURIEs, score)`` paths, best first,
    and the edges looked up for them; and how many paths were dropped because
    Retriever has no edge for one of their hops."""
    by_pair = defaultdict(list)
    nodes, edges = knowledge_graph["nodes"], knowledge_graph["edges"]
    for edge_id, edge in edges.items():
        by_pair[frozenset((edge["subject"], edge["object"]))].append(edge_id)
    analyses, aux_graphs, dropped = [], {}, 0
    kept_nodes, kept_edges = {}, {}
    for curies, score in paths:
        hops = [by_pair.get(frozenset(hop)) for hop in pairwise(curies)]
        if not all(hops):
            dropped += 1
            continue
        aux_id = f"aux_{len(analyses) + 1}"
        edge_ids = [edge_id for hop in hops for edge_id in hop]
        aux_graphs[aux_id] = {"edges": edge_ids, "attributes": []}
        analyses.append(
            {
                "resource_id": "infores:arax",
                "path_bindings": {"p0": [{"id": aux_id}]},
                "score": score,
            }
        )
        kept_nodes.update((curie, nodes[curie]) for curie in curies)
        kept_edges.update((edge_id, edges[edge_id]) for edge_id in edge_ids)
    result = {
        "id": "result",
        "analyses": analyses,
        "node_bindings": {
            key: [{"id": curie, "attributes": []}] for key, curie in pinned_keys
        },
        "essence": "result",
        "resource_id": "infores:arax",
    }
    return result, aux_graphs, {"nodes": kept_nodes, "edges": kept_edges}, dropped
