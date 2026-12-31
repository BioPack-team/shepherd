"""EXPERIMENT: the lookup plan's steps without their repeated work
(docs/ARAX_EXPERIMENTS.md).

- ``shared_normalizer``: every step makes its own NodeSynonymizer, and each one
  starts with an empty cache, so a query asks the Node Normalizer for the same
  CURIEs again and again. Here a query keeps the answers it has had.
- ``filter_once``: ``remove_general_concept_nodes`` looked at both nodes of
  every edge, as dicts, rather than at every node once
  (``shepherd_utils/arax/Filter_KG/remove_nodes.py``).
- ``fast_ranker``: ``graph_scores`` below.
"""

import contextlib
import math
from typing import Callable, Iterator, Optional

import numpy as np

from shepherd_utils import arax_experiments

_normalized: Optional[dict] = None


@contextlib.contextmanager
def query_cache() -> Iterator[None]:
    """One query's Node Normalizer answers, forgotten when it ends."""
    global _normalized
    _normalized = {} if arax_experiments.on("shared_normalizer") else None
    try:
        yield
    finally:
        _normalized = None


def normalized() -> Optional[dict]:
    """CURIE -> what the Node Normalizer answered during this query (failed
    requests are left out), or None outside a query or with this off."""
    return _normalized


def graph_scores(edges: dict, query_graph, results: list, ranker) -> list[list[float]]:
    """The ranker's three lists of scores (max flow, longest path, Frobenius
    norm), one score per result in each.

    The ranker builds each result's weighted graph three times and hands it to
    networkx. With two nodes, as in every one-hop query, the paths and the flow
    between them are the edge weights themselves. Any other graph goes to the
    ranker's own functions, built once.
    """
    scorers: list[Callable] = [
        ranker._score_networkx_graphs_by_max_flow,
        ranker._score_networkx_graphs_by_longest_path,
        ranker._score_networkx_graphs_by_frobenius_norm,
    ]
    template = ranker._get_query_graph_networkx_from_query_graph(query_graph)
    qedges = list(template.edges(keys=True, data=True))
    nodes = list(template.nodes)
    simple = len(nodes) == 2 and bool(qedges) and all(u != v for u, v, _, _ in qedges)
    scores: list[list[float]] = [[], [], []]
    for result in results:
        weights = _weights(edges, qedges, result, ranker) if simple else None
        if weights is None:
            graph = ranker._get_weighted_graph_networkx_from_result_graph(
                edges, template, result
            )
            for out, scorer in zip(scores, scorers):
                out.extend(scorer([graph]))
            continue
        # Total weight in each direction, adding in networkx's order
        matrix = np.zeros((2, 2))
        totals: dict = {}
        for u, v, key, _ in qedges:
            totals[u, v] = totals.get((u, v), 0.0) + weights[key]
        for (u, v), total in totals.items():
            matrix[nodes.index(u), nodes.index(v)] = total
        one = ranker._calculate_final_individual_edge_confidence(0, totals.values())
        scores[0].append(one)
        scores[1].append(one)
        scores[2].append(float(np.linalg.norm(matrix, ord="fro")))
    return scores


def _weights(edges: dict, qedges: list, result, ranker) -> Optional[dict]:
    """Query edge -> its weight in this result, or None when a weight isn't
    one a flow can have (networkx decides what happens then)."""
    weights = {key: data["weight"] for _, _, key, data in qedges}
    bound = {
        qedge_key: {"edge_tuple": None, "edge_binding": binding}
        for analysis in result.analyses
        for qedge_key, binding in analysis.edge_bindings.items()
        if "creative_" not in qedge_key
    }
    for key, info in ranker._process_valid_edge_ids(bound, edges).items():
        if key not in weights:
            return None
        weights[key] = ranker._calculate_final_result_score(info["scores"])
    if all(math.isfinite(w) and w >= 0 for w in weights.values()):
        return weights
    return None
