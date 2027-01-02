"""Aragorn ARA scoring module."""

import asyncio
import json
import logging
import math
import os
import time
import uuid
from collections import defaultdict
from itertools import combinations

import numpy as np

from shepherd_utils.config import settings
from shepherd_utils.cpu import resolve_pool_workers
from shepherd_utils.db import (
    get_blob_sync,
    get_message_sync,
    save_blob_sync,
    save_response_sync,
)
from shepherd_utils.logger import (
    get_worker_logger,
    ingest_query_logs,
    pool_task_logger,
)
from shepherd_utils.omnicorp_order import scores_before_overlay
from shepherd_utils.otel import setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager, prewarm
from shepherd_utils.shared import run_task_lifecycle, run_poll_loop
from shepherd_utils.trapi import binding_ids, edge_support_graphs

# Queue name
STREAM = "aragorn.score"
# Consumer group, most likely you don't need to change this.
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)

try:
    # The Rust port of the Ranker below (workers/aragorn_score/rust), built
    # into the worker image. See ARAGORN_SCORER in shepherd_utils/config.py.
    import aragorn_score_rs
except ImportError:  # not built here (a plain local checkout, say)
    aragorn_score_rs = None

SCORERS = ("python", "rust", "shadow")
SOLVERS = ("cholesky", "svd")
# Relative tolerance for the shadow comparison. The scorers sum and factorise
# in different orders, so they agree only as far as the Laplacians' condition
# allows: about 1e-13 on well-conditioned ones, and about 1e-9 when capped
# high-evidence edges (admittance ~1e7) sit beside ordinary ones (~0.1). A
# real disagreement -- a missing edge, a different closure -- is orders of
# magnitude past this.
SHADOW_TOL = 1e-6
_warned = set()


def _warn_once(message: str) -> None:
    if message not in _warned:
        _warned.add(message)
        LOGGER.warning(message)


def scorer_mode() -> str:
    """The scorer to run (``settings.aragorn_scorer``): "rust" (the default),
    "python" or "shadow". Falls back to "python" for a value it doesn't know,
    or when the Rust module isn't installed."""
    mode = str(settings.aragorn_scorer or "rust").strip().lower()
    if mode not in SCORERS:
        _warn_once(
            f"Unknown ARAGORN_SCORER {settings.aragorn_scorer!r} (expected one of "
            f"{', '.join(SCORERS)}); using the Python scorer."
        )
        return "python"
    if mode != "python" and aragorn_score_rs is None:
        _warn_once(
            f"ARAGORN_SCORER={mode}, but the Rust scorer (the aragorn_score_rs "
            "module) isn't installed; using the Python scorer."
        )
        return "python"
    return mode


def scorer_solver() -> str:
    solver = str(settings.aragorn_scorer_solver or "cholesky").strip().lower()
    if solver not in SOLVERS:
        _warn_once(
            f"Unknown ARAGORN_SCORER_SOLVER {settings.aragorn_scorer_solver!r}; "
            "using cholesky."
        )
        return "cholesky"
    return solver


DEFAULT_WEIGHT = 1e-2
# The largest edge weight scored: an admittance of -1/ln(0.9999999) ~ 1e7.
MAX_EDGE_WEIGHT = 0.9999999

BLENDED_PROFILE = {
    "source_weights": {
        "infores:omnicorp": {
            "literature_co-occurrence": 1,
        },
        "infores:text-mining-provider-targeted": {
            "publications": 0.5,
            "confidence_score": 1,
        },
        "infores:genetics-data-provider": {"p_value": 1},
        "infores:icees-kg": {"p_value": 1},
        "infores:gwas-catalog": {"p_value": 1},
    },
    "source_transformation": {
        "infores:omnicorp": {
            "literature_co-occurrence": {
                "lower": -1,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.00033,
            }
        },
        "infores:text-mining-provider-targeted": {
            "publications": {"lower": -1, "upper": 1, "midpoint": 0, "rate": 4e-4},
            "confidence_score": {"lower": -1, "upper": 1, "midpoint": 0, "rate": 3},
        },
        "infores:genetics-data-provider": {
            "p_value": {"lower": 0, "upper": 1, "midpoint": 0.05, "rate": -150}
        },
        "infores:icees-kg": {
            "p_value": {"lower": 0, "upper": 1, "midpoint": 0.05, "rate": -150}
        },
        "infores:gwas-catalog": {
            "p_value": {"lower": 0, "upper": 1, "midpoint": 0.05, "rate": -150}
        },
    },
    "unknown_source_weight": {
        "publications": 1,
        "literature_co-occurrence": 1,
        "affinity": 1,
        "unknown_property": 0,
    },
    "unknown_source_transformation": {
        "publications": {"lower": -1, "upper": 1, "midpoint": 0, "rate": 0.574213221},
        "literature_co-occurrence": {
            "lower": -1,
            "upper": 1,
            "midpoint": 0,
            "rate": 0.001373265360835,
        },
        "affinity": {"lower": -1, "upper": 1, "midpoint": 0, "rate": 0.4},
        "unknown_property": {"lower": 0, "upper": 0, "midpoint": 0, "rate": 0},
    },
    "base_weights": {
        "default_weight": 1e-2,
        "infores:omnicorp": 0,
        "infores:drugcentral": 5e-2,
        "infores:hetionet": 3e-2,
        "infores:text-mining-provider-targeted": 5e-3,
        "infores:icees-kg": 3e-2,
        "infores:gwas-catalog": 3e-2,
    },
    "omnicorp_relevence": 0.0025,
}

CURATED_PROFILE = {
    "source_weights": {
        "infores:automat-pharos": {
            "publications": 0.7,
        },
        "infores:aragorn-ranker-ara": {
            "publications": 0.25,
        },
        "infores:semmeddb": {
            "publications": 0.05,
        },
    },
    "source_transformation": {
        "infores:automat-pharos": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
        "infores:aragorn-ranker-ara": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
        "infores:semmeddb": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
    },
    "unknown_source_weight": {"publications": 1, "unknown_property": 0},
    "unknown_source_transformation": {
        "publications": {"lower": 0, "upper": 1, "midpoint": 0, "rate": 0.574213221},
        "p_value": {"lower": 1, "upper": 0, "midpoint": 0.055, "rate": 200.574213221},
        "unknown_property": {
            "lower": 0,
            "upper": 1,
            "midpoint": 0,
            "rate": 0.574213221,
        },
    },
    "base_weights": {"default_weight": 1e-2},
    "omnicorp_relevence": 0.0025,
}

CORRELATED_PROFILE = {
    "source_weights": {
        "infores:automat-pharos": {
            "publications": 0.7,
        },
        "infores:aragorn-ranker-ara": {
            "publications": 0.25,
        },
        "infores:semmeddb": {
            "publications": 0.05,
        },
    },
    "source_transformation": {
        "infores:automat-pharos": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
        "infores:aragorn-ranker-ara": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
        "infores:semmeddb": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
    },
    "unknown_source_weight": {"publications": 1, "unknown_property": 0},
    "unknown_source_transformation": {
        "publications": {"lower": 0, "upper": 1, "midpoint": 0, "rate": 0.574213221},
        "p_value": {"lower": 1, "upper": 0, "midpoint": 0.055, "rate": 200.574213221},
        "unknown_property": {
            "lower": 0,
            "upper": 1,
            "midpoint": 0,
            "rate": 0.574213221,
        },
    },
    "base_weights": {"default_weight": 1e-2},
    "omnicorp_relevence": 0.0025,
}

CLINICAL_PROFILE = {
    "source_weights": {
        "infores:automat-pharos": {
            "publications": 0.7,
        },
        "infores:aragorn-ranker-ara": {
            "publications": 0.25,
        },
        "infores:semmeddb": {
            "publications": 0.05,
        },
    },
    "source_transformation": {
        "infores:automat-pharos": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
        "infores:aragorn-ranker-ara": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
        "infores:semmeddb": {
            "publications": {
                "lower": 0,
                "upper": 1,
                "midpoint": 0,
                "rate": 0.574213221,
            },
            "p_value": {
                "lower": 1,
                "upper": 0,
                "midpoint": 0.055,
                "rate": 200.574213221,
            },
        },
    },
    "unknown_source_weight": {"publications": 1, "unknown_property": 0},
    "unknown_source_transformation": {
        "publications": {"lower": 0, "upper": 1, "midpoint": 0, "rate": 0.574213221},
        "p_value": {"lower": 1, "upper": 0, "midpoint": 0.055, "rate": 200.574213221},
        "unknown_property": {
            "lower": 0,
            "upper": 1,
            "midpoint": 0,
            "rate": 0.574213221,
        },
    },
    "base_weights": {"default_weight": 1e-2},
    "omnicorp_relevence": 0.0025,
}


def get_base_weight(source, base_weights=BLENDED_PROFILE["base_weights"]):
    return base_weights.get(source, base_weights.get("default_weight", DEFAULT_WEIGHT))


def get_source_weight(
    source,
    property,
    source_weights=BLENDED_PROFILE["source_weights"],
    unknown_source_weight=BLENDED_PROFILE["unknown_source_weight"],
):
    return source_weights.get(source, unknown_source_weight).get(
        property, unknown_source_weight["unknown_property"]
    )


def get_source_sigmoid(
    value,
    source="unknown",
    property="unknown",
    source_transformation=BLENDED_PROFILE["source_transformation"],
    unknown_source_transformation=BLENDED_PROFILE["unknown_source_transformation"],
):
    """
    0-centered sigmoid used to map the number of publications found by a source
    to its weight. For all unknown sources, this function evaluates to 0.

    Args:
        num_pubs (int): Number of publications from source.
        steepness (float): Parameter in [0, inf) that specifies the steepness
            of the sigmoid.

    Returns:
        Weight associated with `effective_pubs` publications (using sigmoid)
    """
    parameters = source_transformation.get(source, unknown_source_transformation).get(
        property, unknown_source_transformation["unknown_property"]
    )
    upper = parameters["upper"]
    lower = parameters["lower"]
    midpoint = parameters["midpoint"]
    rate = parameters["rate"]
    return lower + ((upper - lower) / (1 + math.exp(-1 * rate * (value - midpoint))))


def get_profile(profile="blended"):
    if profile == "clinical":
        source_weights = CLINICAL_PROFILE["source_weights"]
        unknown_source_weight = CLINICAL_PROFILE["unknown_source_weight"]
        source_transformation = CLINICAL_PROFILE["source_transformation"]
        unknown_source_transformation = CLINICAL_PROFILE[
            "unknown_source_transformation"
        ]
        base_weights = CLINICAL_PROFILE["base_weights"]
    elif profile == "correlated":
        source_weights = CORRELATED_PROFILE["source_weights"]
        unknown_source_weight = CORRELATED_PROFILE["unknown_source_weight"]
        source_transformation = CORRELATED_PROFILE["source_transformation"]
        unknown_source_transformation = CORRELATED_PROFILE[
            "unknown_source_transformation"
        ]
        base_weights = CORRELATED_PROFILE["base_weights"]

    elif profile == "curated":
        source_weights = CURATED_PROFILE["source_weights"]
        unknown_source_weight = CURATED_PROFILE["unknown_source_weight"]
        source_transformation = CURATED_PROFILE["source_transformation"]
        unknown_source_transformation = CURATED_PROFILE["unknown_source_transformation"]
        base_weights = CURATED_PROFILE["base_weights"]

    else:
        source_weights = BLENDED_PROFILE["source_weights"]
        unknown_source_weight = BLENDED_PROFILE["unknown_source_weight"]
        source_transformation = BLENDED_PROFILE["source_transformation"]
        unknown_source_transformation = BLENDED_PROFILE["unknown_source_transformation"]
        base_weights = BLENDED_PROFILE["base_weights"]

    return (
        source_weights,
        unknown_source_weight,
        source_transformation,
        unknown_source_transformation,
        base_weights,
    )


class Ranker:
    """
    Aragorn Ranker.
    """

    DEFAULT_WEIGHT = -1 / np.log(1e-3)

    def __init__(self, message, logger: logging.Logger, profile="blended"):
        """Create ranker."""
        self.logger = logger

        # Decompose message
        self.kgraph = message.get("knowledge_graph", {"nodes": {}, "edges": {}})
        self.qgraph = message.get("query_graph", {"nodes": {}, "edges": {}})
        self.agraphs = message.get("auxiliary_graphs") or {}

        # Apply profile
        (
            source_weights,
            unknown_source_weight,
            source_transformation,
            unknown_source_transformation,
            base_weights,
        ) = get_profile(profile)

        self.source_weights = source_weights
        self.unknown_source_weight = unknown_source_weight
        self.source_transformation = source_transformation
        self.unknown_source_transformation = unknown_source_transformation
        self.base_weights = base_weights

        # Initialize the caches for nodes and edges
        # These are used to find numeric values of edges
        self.node_pubs = dict()
        self.edge_values = dict()
        # The probes depend only on the query graph: computed once per ranker
        # rather than once per answer (#220).
        self._probes = None
        # Per-edge admittances (-1/log(weight) of each weighted property), so
        # each k_edge's logs are taken once per message instead of once per
        # (analysis, direction) it appears in.
        self._admittances = dict()
        # Per-edge support closure (nodes and edges reachable through
        # biolink:support_graphs), shared by every analysis that uses the edge.
        self._support_closures = dict()
        # The size (in edges) of each support-graph cycle found.
        self.support_cycles = []
        # The q_node pairs joined by a q_edge (depends only on the qgraph).
        self._qedge_qnode_ids = None

    def rank(self, answers, jaccard_like=False):
        """Generate a sorted list and scores for a set of subgraphs."""

        # get subgraph statistics
        answers_ = []
        scores_for_sort = []

        failed = 0
        for answer in answers:
            try:
                scored_answer, _ = self.score(
                    answer, jaccard_like=jaccard_like, details=False
                )
            except Exception as e:
                # One answer the ranker can't handle (a probe qnode with no
                # binding, an edge whose node isn't in the KG, an attribute of
                # an unexpected type) used to abort the loop, leaving every
                # later answer unscored. Score this one 0 and carry on;
                # analyses it did score before failing keep their score.
                failed += 1
                self.logger.warning(f"Could not score an answer, scoring it 0: {e}")
                for analysis in answer.get("analyses") or []:
                    analysis.setdefault("score", 0)
                scored_answer = answer
            answers_.append(scored_answer)
            # get the highest scored analysis for this answer
            scores_for_sort.append(
                max(
                    analysis["score"]
                    for analysis in answer.get("analyses") or [{"score": 0}]
                )
            )
        if failed:
            self.logger.warning(
                f"{failed} of {len(answers)} answer(s) could not be scored and "
                "were given a score of 0."
            )
        # order the answers by score (rank)
        answers = [
            answer
            for score, answer in sorted(
                zip(scores_for_sort, answers),
                key=lambda score_answer_pair: score_answer_pair[0],
            )
        ]
        return answers

    def probes(self):
        """The q_node pairs scoring measures between (cached per ranker)."""
        if self._probes is None:
            self._probes = self._find_probes()
        return list(self._probes)

    def _find_probes(self):

        # Identify Probes
        #################
        # Q Graph Connectivity Matrix
        # put IDs in list to maintain order
        q_node_ids = list(self.qgraph["nodes"].keys())
        n_q_nodes = len(q_node_ids)
        # initialize and fill connectivity matrix
        q_conn = np.full((n_q_nodes, n_q_nodes), 0)
        for e in self.qgraph["edges"].values():
            e_sub = q_node_ids.index(e["subject"])
            e_obj = q_node_ids.index(e["object"])
            if e_sub is not None and e_obj is not None:
                q_conn[e_sub, e_obj] = 1

        # Determine probes based on connectivity
        node_conn = np.sum(q_conn, 0) + np.sum(q_conn, 1).T
        probe_nodes = []
        for conn in range(np.max(node_conn)):
            is_this_conn = node_conn == (conn + 1)
            probe_nodes += list(np.where(is_this_conn)[0])
            if len(probe_nodes) > 1:
                break
        q_probes = list(combinations(probe_nodes, 2))

        # Convert probes back to q_node_ids
        probes = [(q_node_ids[p[0]], q_node_ids[p[1]]) for p in q_probes]

        return probes

    def score(self, answer, jaccard_like=False, details=True):
        """Compute answer score.

        ``details=False`` skips packaging the per-analysis debugging details
        (r_graph, edges, laplacian, ...): ``rank`` discards them, and building
        them cost a dict of full k_edges per analysis.
        """

        # Probes used for scoring are based on the q_graph
        # This will be a list of q_node_id tuples
        probes = self.probes()

        # The r_graph is all of the information we need to score each analysis
        # This includes walking through all of the support graphs
        # And organizing nodes and edges into a more manageable form scoring
        # There is some repeated work accross analyses so we calculate all r_graphs
        # at once
        r_graphs = self.get_rgraph(answer)

        # For each analysis we have a unique r_graph to score
        analysis_details = []
        for i_analysis, r_graph in enumerate(r_graphs):
            # First we calculate the graph laplacian
            # The probes are needed to make sure we don't remove anything
            # that we actually wanted to use for scoring
            laplacian, probe_inds, laplacian_details = self.graph_laplacian(
                r_graph, probes
            )

            # For various reasons (malformed responses typical), we might have
            # a weird laplacian. We already checked and tried to clean up above
            # If this still happens at this point it is because a probe has a
            # problem (q_node got pruned out)
            if np.any(np.all(np.abs(laplacian) == 0, axis=0)):
                answer["analyses"][i_analysis]["score"] = 0
                continue

            # Once we have the graph laplacian we can find the effective
            # resistance between all of the probes
            # The exp(-1 * .) here converts us back to normalized space

            score = float(np.exp(-kirchhoff(laplacian, probe_inds)))

            # Fail safe to get rid of NaNs.
            score = score if np.isfinite(score) and score >= 0 else -1

            if jaccard_like:
                answer["analyses"][i_analysis]["score"] = score / (1 - score)
            else:
                answer["analyses"][i_analysis]["score"] = score

            if not details:
                continue

            # Package up details
            this_analysis_details = {
                "score": score,
                "r_graph": r_graph,
                "probes": probes,
                # edge_id: full edge
                "edges": {
                    e_info[2]: self.kgraph["edges"][e_info[2]]
                    for e_info in r_graph["edges"]
                },
                "laplacian": laplacian,
                "probe_inds": probe_inds,
            }
            this_analysis_details.update(laplacian_details)

            analysis_details.append(this_analysis_details)

        return answer, analysis_details

    def graph_laplacian(self, r_graph, probes):
        """Generate graph Laplacian."""

        nodes = list(r_graph["nodes"])  # Must convert to list
        edges = list(r_graph["edges"])  # Must have consistent order

        # The graph laplacian will be a square matrix
        # If all goes well it will be len(nodes) by len(nodes)
        num_nodes = len(nodes)

        # For each edge in the answer graph
        # Make a dictionary of edge subject, predicate, source , properties.

        # We will also keep track of a weighted version of the edge values
        # these are influenced by the profile
        edge_values_mat = defaultdict(lambda: defaultdict(lambda: defaultdict(dict)))
        for edge in edges:
            # Recall that edge is a tuple
            # This will contain
            # (r_node_subject_id, r_node_subject_id, k_edge_id)
            r_subject = edge[0]
            r_object = edge[1]
            k_edge_id = edge[2]

            # The edge weight can be found via lookup
            edge_vals = self.get_edge_values(k_edge_id)

            edge_values_mat[r_subject][r_object][k_edge_id] = edge_vals
            # This enforces symmetry in edges/wires
            edge_values_mat[r_object][r_subject][k_edge_id] = edge_vals

        # Make a set of all subject object q_node_ids that have q_edges
        qedge_qnode_ids = self._qedge_pairs()

        # Turn each value into an edge weight and fill the weight matrix.
        # Only node pairs joined by a q_edge or a k_edge carry a weight, so
        # only those are visited: the loop used to go over every node pair in
        # Python, and indexing edge_values_mat for each one created an entry
        # per pair -- n**2 time and memory per analysis (#220). Each pair's
        # weight is summed exactly as before, so scores are unchanged.
        admittances = self._admittances
        self._prime_admittances(
            {edge[2]: None for edge in edges if edge[2] not in admittances}
        )
        index = {node: i for i, node in enumerate(nodes)}
        weight_mat = np.zeros((num_nodes, num_nodes))  # For debugging
        pairs = set()
        for sub_r_node_id, by_object in edge_values_mat.items():
            for obj_r_node_id in by_object:
                pairs.add((sub_r_node_id, obj_r_node_id))
        for qnode_pair in qedge_qnode_ids:
            members = list(qnode_pair)
            if len(members) == 1:
                pairs.add((members[0], members[0]))
            else:
                pairs.add((members[0], members[1]))
                pairs.add((members[1], members[0]))

        for sub_r_node_id, obj_r_node_id in pairs:
            i = index.get(sub_r_node_id)
            j = index.get(obj_r_node_id)
            if i is None or j is None:
                continue
            # If these r_nodes correspond to q_nodes and there is a q_edge
            # between then we set a default weight for this weight
            # Otherwise we set the default weight to 0
            # This ensures that bound q_edges (which match to provided
            # k_edges) get a weight
            edge_qnode_ids = frozenset((sub_r_node_id, obj_r_node_id))

            weight = self.DEFAULT_WEIGHT if edge_qnode_ids in qedge_qnode_ids else 0.0

            by_object = edge_values_mat.get(sub_r_node_id)
            edges_here = by_object.get(obj_r_node_id) if by_object else None
            for edge_id in edges_here or ():
                # These admittances just add since they are all in parallel
                # which is equivalent to a noisy or. Added one at a time, in
                # the same order as before, so the sum is bit-for-bit equal.
                for admittance in admittances[edge_id]:
                    weight = weight + admittance

            weight_mat[i, j] += weight  # For debugging

        # Using weight_mat you can calculate the laplacian
        # We could do this in the loop above, but let's be explicit
        weight_row_sums = np.sum(weight_mat, axis=1)
        laplacian = -1 * weight_mat
        laplacian[np.diag_indices(num_nodes)] = weight_row_sums

        # Clean up Laplacian (remove extra nodes etc.)
        # Sometimes, mostly because of a bug of some kind,
        # There will be rows of all zeros in the laplacian.
        # This will cause numerical issues.
        # We can remove these, as long as they aren't probes.
        removal_candidate = np.all(np.abs(laplacian) == 0, axis=0)
        # Don't permit removing probes
        for p in probes:
            p_i = (nodes.index(p[0]), nodes.index(p[1]))
            removal_candidate[p_i[0]] = False
            removal_candidate[p_i[1]] = False

        keep = np.logical_not(removal_candidate)
        kept_nodes = [n for i, n in enumerate(nodes) if keep[i]]

        # Convert probes to new laplacian inds
        probe_inds = [(kept_nodes.index(p[0]), kept_nodes.index(p[1])) for p in probes]
        details = {"edge_values": edge_values_mat, "weight_mat": weight_mat}

        # remove row and col for nodes not kept
        return laplacian[keep, :][:, keep], probe_inds, details

    def _qedge_pairs(self):
        """The set of {subject, object} q_node pairs joined by a q_edge."""
        if self._qedge_qnode_ids is None:
            self._qedge_qnode_ids = set(
                frozenset((e["subject"], e["object"]))
                for e in self.qgraph["edges"].values()
            )
        return self._qedge_qnode_ids

    def _prime_admittances(self, k_edge_ids):
        """Cache the admittance of each weighted property of these k_edges, in
        ``get_edge_values`` order, for every one not cached yet.

        -1 / np.log(weight) is our mapping from a [0,1] weight to an
        admittance. The logs used to be taken one scalar np.log at a time, for
        every (analysis, direction) an edge appeared in. Now they are taken
        once per edge, in one vectorised np.log call per batch -- which gives
        the same bits as scalar np.log (math.log does not, in the last bit,
        for ~0.3% of inputs).
        """
        cache = self._admittances
        todo, weights, counts = [], [], []
        for k_edge_id in k_edge_ids:
            if k_edge_id in cache:
                continue
            n = 0
            for properties in self.get_edge_values(k_edge_id).values():
                for values in properties.values():
                    w = values["weight"]
                    # Cap the weight at MAX_EDGE_WEIGHT. It used to be capped
                    # only at 1 (whose log is 0), but a weight just below 1
                    # is as bad: 1 - 2e-15 (a publications sigmoid at ~60
                    # papers) is an admittance of ~5e14. Entries that large
                    # carry rounding errors the size of the graph's real
                    # conductances, and lstsq's cutoff then discards real
                    # singular values, so the score is numerical noise.
                    if w > MAX_EDGE_WEIGHT:
                        w = MAX_EDGE_WEIGHT
                    weights.append(w)
                    n += 1
            todo.append(k_edge_id)
            counts.append(n)
            cache[k_edge_id] = ()  # placeholder: an id may repeat in the batch
        if not todo:
            return
        # A weight of 0 (e.g. omnicorp's base weight) is an admittance of 0:
        # -1 / log(0) = -1 / -inf. Don't warn about it on every edge.
        with np.errstate(divide="ignore", invalid="ignore"):
            admittances = (-1 / np.log(np.array(weights, dtype=float))).tolist()
        # Python floats add exactly as np.float64s do (both IEEE doubles), and
        # faster.
        start = 0
        for k_edge_id, n in zip(todo, counts):
            cache[k_edge_id] = admittances[start : start + n]
            start += n

    def _support_closure(self, edge_id):
        """Every node and edge reachable from ``edge_id`` through support
        graphs (the edge and its endpoints included), as two insertion-
        ordered dicts (cached per message).

        ``get_edge_support_kg`` re-walked a support graph each time an edge
        reached it: once per analysis, and once per path to it within one
        (exponential in diamond-shaped support, and a RecursionError on a
        cycle). Here each edge's closure is computed once.

        Support graphs can form cycles (A's support holds B, B's holds A).
        Every edge in a cycle reaches everything the others reach, so they
        all have the same closure. Tarjan's strongly-connected-components
        walk finds the cycles: an edge whose walk only finished because a
        cycle led back to an edge still being walked is not complete yet,
        and gets the closure of that cycle's first edge once that one
        finishes. Caching each edge as soon as its own walk ended, as this
        used to, left the edges inside a cycle with partial closures that
        depended on the order they were reached in.
        """
        cached = self._support_closures.get(edge_id)
        if cached is not None:
            return cached
        state = {"index": {}, "low": {}, "stack": [], "on_stack": set(), "found": {}}
        return self._closure_walk(edge_id, state)

    def _closure_walk(self, edge_id, state):
        """One step of the walk in ``_support_closure``: the closure found
        for ``edge_id`` (final when cached; partial for a cycle member until
        its cycle completes)."""
        cached = self._support_closures.get(edge_id)
        if cached is not None:
            return cached
        index, low = state["index"], state["low"]
        my_index = len(index)
        index[edge_id] = low[edge_id] = my_index
        state["stack"].append(edge_id)
        state["on_stack"].add(edge_id)
        # dicts as insertion-ordered sets: assigning a key that is already
        # there doesn't move it, and dict.update appends only new keys.
        nodes, edges = {}, {}
        state["found"][edge_id] = (nodes, edges)

        kg_edges = self.kgraph["edges"]
        edge = kg_edges.get(edge_id, None)
        if edge:
            edges[edge_id] = None
            sub = edge.get("subject", None)
            if sub:
                nodes[sub] = None
            obj = edge.get("object", None)
            if obj:
                nodes[obj] = None
            for sg_id in edge_support_graphs(edge):
                sg = self.agraphs.get(sg_id, None)
                if not sg:
                    continue
                for sgn in sg.get("nodes", []):
                    nodes[sgn] = None
                for add_edge_id in sg.get("edges", []):
                    if add_edge_id not in kg_edges:
                        continue
                    # Added even when the k_edge is empty, as the recursive
                    # walk does (the closure of an empty edge is itself empty).
                    edges[add_edge_id] = None
                    if add_edge_id in state["on_stack"]:
                        # Back to an edge of a cycle still being walked: what
                        # it has found so far (the rest reaches this edge's
                        # cycle through that edge).
                        low[edge_id] = min(low[edge_id], index[add_edge_id])
                        add_nodes, add_edges = state["found"][add_edge_id]
                    else:
                        # Not reached yet (or cached, from an earlier walk:
                        # _closure_walk returns that).
                        add_nodes, add_edges = self._closure_walk(add_edge_id, state)
                        if add_edge_id in state["on_stack"]:
                            low[edge_id] = min(low[edge_id], low[add_edge_id])
                    edges.update(add_edges)
                    nodes.update(add_nodes)

        if low[edge_id] == my_index:
            # This edge closes its cycle (or is in none): its closure is
            # complete, and is every member's.
            members = 0
            while True:
                member = state["stack"].pop()
                state["on_stack"].discard(member)
                self._support_closures[member] = (nodes, edges)
                members += 1
                if member == edge_id:
                    break
            if members > 1:
                self.support_cycles.append(members)
        return nodes, edges

    def get_rgraph(self, result):
        """Get "ranker" subgraph.

        Built from local sets and lists: the whole result used to be deep-
        copied, per answer, only so the scratch keys below didn't land on it
        (#220). ``result`` is read, never written.
        """
        answer = result

        # All analyses share some common r_graph nodes. We can make those now
        r_graph_shared = dict()
        r_graph_shared["nodes"] = set()
        r_graph_shared["nodes_map"] = defaultdict(list)
        # TRAPI 2.0: one binding {"ids": [...]} per qnode / qedge.
        for nb_id, nb in (answer.get("node_bindings") or {}).items():
            r_graph_shared["nodes"].add(nb_id)
            for n_id in binding_ids(nb):
                r_graph_shared["nodes_map"][n_id].append(nb_id)

        # Build the results KG for each analysis:
        # The nodes for the results KG are the same for all analyses
        # We can populate these node_ids by walking through all node bindings
        result_kg_shared = {"node_ids": set(), "edge_ids": set()}
        for nb_id, nb in (answer.get("node_bindings") or {}).items():
            for n_id in binding_ids(nb):
                result_kg_shared["node_ids"].add(n_id)

        # For each analysis we need to build a KG of all nodes and edges
        analysis_r_graphs = []
        # Result.analyses is optional in TRAPI 2.0.
        for anal in answer.get("analyses") or []:
            # Copy this list of globally bound nodes
            anal_kg = {
                "node_ids": _copy_set(result_kg_shared["node_ids"]),
                "edge_ids": _copy_set(result_kg_shared["edge_ids"]),
            }

            # Walk and find all edges in this analysis
            for eb_id, eb in (anal.get("edge_bindings") or {}).items():
                for e_id in binding_ids(eb):
                    anal_kg["edge_ids"].add(e_id)

            # Parse through all support graphs used in this analysis
            # If there are support graphs on/for this analysis (not edge)
            # Does this happen anymore?
            sg_ids = anal.get("support_graphs") or []
            for sg_id in sg_ids:
                sg = self.agraphs.get(sg_id, None)
                if sg:
                    # We found the referenced support graph
                    # Add in the corresponding nodes
                    sg_nodes = sg.get("nodes", [])
                    for sgn in sg_nodes:
                        anal_kg["node_ids"].add(sgn)

                    # Add in the corresponding edges
                    sg_edges = sg.get("edges", [])
                    for sge in sg_edges:
                        anal_kg["edge_ids"].add(sge)

            # Now we need to go through all of the edges we have found thus far
            # We need to find any additional support graphs
            # We will do that with this recursive function call
            # Since results_kg uses sets, things will not get duplicated
            current_edge_ids = _copy_set(anal_kg["edge_ids"])
            for edge_id in current_edge_ids:
                closure_nodes, closure_edges = self._support_closure(edge_id)
                # Interleaving within one edge's walk doesn't matter: nodes
                # and edges go into separate sets. Pass .keys(), not the dicts:
                # set.update(dict) pre-sizes the table, which changes the
                # set's iteration order (and so the Laplacian's row order).
                anal_kg["edge_ids"].update(closure_edges.keys())
                anal_kg["node_ids"].update(closure_nodes.keys())

            # At this point each analysis now has a complete anal_kg
            # This is the complete picture of all nodes and edges used by this
            # analysis and includes everything from all support graphs
            # (recursively)

            # To make things simpler below it is helpful if will build a
            # complete list of additional nodes and edges that have been added
            # as part of support
            support_nodes = _copy_set(anal_kg["node_ids"])
            support_edges = _copy_set(anal_kg["edge_ids"])

            # remove support graph edges which are already in edge bindings
            # so they are not double-counted
            for eb_id, eb in (anal.get("edge_bindings") or {}).items():
                for e_id in binding_ids(eb):
                    support_edges.discard(e_id)

            # same for nodes
            for nb_id, nb in (answer.get("node_bindings") or {}).items():
                for n_id in binding_ids(nb):
                    support_nodes.discard(n_id)

            # It is also convenient to have a list of all edges that were bound
            bound_edges = anal_kg["edge_ids"] - support_edges

            # We need to build the r_graph which is a little different than the
            # analysis graph. In the list of nodes in the analysis we need to
            # consider the specific node bindings. For example, it is possible
            # to use a k_node in multiple bindings to different q_nodes
            # the r_graph makes "r_nodes" for each q_node

            # Any additional support nodes are added accordingly to the r_graph
            # as individual r_nodes

            # Then we need to include all edges but have them point at the
            # correct r_nodes. We need to reroute them accordingly by looking
            # up the origin k_node ids in the nodes_map

            # First we copy over the shared nodes
            anal_r_graph = {
                "nodes": _copy_set(r_graph_shared["nodes"]),
                "nodes_map": defaultdict(
                    list,
                    {k: list(v) for k, v in r_graph_shared["nodes_map"].items()},
                ),
            }

            # Add in support nodes to the r_graph
            # We will make an r_graph node
            # And a mapping to that r_graph node
            for sn in support_nodes:
                r_graph_node_id = f"support_node_{sn}"
                anal_r_graph["nodes"].add(r_graph_node_id)
                anal_r_graph["nodes_map"][sn].append(r_graph_node_id)

            # For each edge we need to find the corresponding r_nodes
            # for the subject and object
            # We will use a tuple for these as a sparse matrix type of thing
            # Bound edges will go between non support nodes
            anal_r_graph["edges"] = set()
            for e_id in bound_edges | support_edges:
                e = self.kgraph["edges"].get(e_id)
                if not e:
                    self.logger.warning(f"Edge {e_id} not found in knowledge graph")
                    continue
                subject_id = e["subject"]
                subject_r_ids = anal_r_graph["nodes_map"][subject_id]

                object_id = e["object"]
                object_r_ids = anal_r_graph["nodes_map"][object_id]

                for r_sub in subject_r_ids:
                    for r_obj in object_r_ids:
                        anal_r_graph["edges"].add((r_sub, r_obj, e_id))

            # Build a list of these for each analysis
            analysis_r_graphs.append(anal_r_graph)

        return analysis_r_graphs

    def get_omnicorp_node_pubs(self, node_id):
        """
        Find and return the omnicorp publication counts attached to each node.
        This method will also cache the result for this message
        """

        # Check cache
        if node_id in self.node_pubs:
            return self.node_pubs[node_id]

        # Not in the cache, make sure it's a valid node
        node = self.kgraph["nodes"].get(node_id)
        if not node:
            # Should we error here or just cache 0?
            # I think error
            raise KeyError(f"Invalid node ID {node_id}")

        # Extract the node information we are interested in

        # Parse the node attributes to find the publication count
        omnicorp_article_count = 0
        attributes = node.get("attributes", [])

        # Look through attributes and check for the omnicorp edges
        for p in attributes:
            # is this what we are looking for
            # Over time this has changed it's name
            # num_publications is currently in use (2024-03)
            # but for historical sake we keep the old name
            if p.get("original_attribute_name", "") in [
                "omnicorp_article_count",
                "num_publications",
            ]:
                omnicorp_article_count = p["value"]
                break  # There can be only one

        # Safely parse
        try:
            omnicorp_article_count = int(omnicorp_article_count)
        except ValueError:
            omnicorp_article_count = 0

        # Cache it
        self.node_pubs[node_id] = omnicorp_article_count

        return omnicorp_article_count

    def get_edge_values(self, edge_id):
        """
        This transforms all edge attributes into values that can be used for
        ranking. This does not consider all attributes, just the ones that we
        can currently handle. If we want to handle more things we need to add
        more cases here. This will also cache the result for this message
        """

        # literature co-occurrence assumes a global number of pubs
        # This is a constant but could potentially be included in a profile
        TOTAL_PUBS = 27840000

        # Check cache
        if edge_id in self.edge_values:
            return self.edge_values[edge_id]

        # Not in the cache, make sure it's a valid node
        edge = self.kgraph["edges"].get(edge_id)
        if not edge:
            # Should we error here or just cache empty?
            # I think error
            raise KeyError(f"Invalid edge ID {edge_id}")

        # Extract the edge information we are interested in

        # Get edge source information this is looking for primary_knowledge_source
        edge_source = "unspecified"
        for source in edge.get("sources", []):
            if "primary_knowledge_source" == source.get("resource_role", None):
                edge_source = source.get("resource_id", "unspecified")
                break  # There can be only one

        # We find literature co-occurance edges via predicate
        edge_pred = edge.get("predicate", "")

        # Currently we use three types of information
        # Init storage for the values we may find
        usable_edge_attr = {
            "publications": [],
            "num_publications": 0,
            "literature_coocurrence": None,
            "p_value": None,
            "affinity": None,
        }

        # Look through attributes and
        for attribute in edge.get("attributes", []):
            orig_attr_name = attribute.get("original_attribute_name", "")
            if not orig_attr_name:
                orig_attr_name = ""

            attr_type_id = attribute.get("attribute_type_id", "")
            if not attr_type_id:
                attr_type_id = ""

            # We will look at both the original_attribute_name and the
            # attribute_type_id. The attribute_type_id is the real method
            # But we should maintain some degree of backwards compatibility

            # Publications
            if (
                orig_attr_name == "publications"
                or attr_type_id == "biolink:supporting_document"
                or attr_type_id == "biolink:publications"
            ):

                # Parse pubs to handle all the cases we have observed
                pubs = attribute.get("value", [])

                if isinstance(pubs, str):
                    pubs = [pubs]

                # Attempt to parse pubs incase it has string lists
                if len(pubs) == 1:
                    if "|" in pubs[0]:
                        # "publications": ['PMID:1234|2345|83984']
                        pubs = pubs[0].split("|")
                    elif "," in pubs[0]:
                        # "publications": ['PMID:1234,2345,83984']
                        pubs = pubs[0].split(",")

                usable_edge_attr["publications"] = pubs
                usable_edge_attr["num_publications"] = len(pubs)

            if attr_type_id == "biolink:evidence_count":
                usable_edge_attr["num_publications"] = attribute.get("value", 0)

            # P-Values
            # first 4 probably never happen
            if (
                "p_value" in orig_attr_name
                or "p-value" in orig_attr_name
                or "p_value" in attr_type_id
                or "p-value" in attr_type_id
                or "pValue" in orig_attr_name
                or "fisher_exact_p" in orig_attr_name
                or "gwas_pvalue" in orig_attr_name
            ):

                p_value = attribute.get("value", None)

                # Some times the reported p_value is a list like [p_value]
                if isinstance(p_value, list):
                    p_value = p_value[0] if len(p_value) > 0 else None

                if isinstance(p_value, str):
                    # Parse strings safely
                    try:
                        p_value = float(p_value)
                    except ValueError:
                        p_value = None

                usable_edge_attr["p_value"] = p_value

            # Literature Co-occurrence actually uses the num_publications found
            # above so we make sure we do it last.
            if (
                edge_pred == "biolink:occurs_together_in_literature_with"
                and attr_type_id == "biolink:has_count"
            ):

                # We assume this is from a literature co-occurrence source
                # (like omnicorp)
                num_pubs = attribute.get("value", 0)
                # Parse strings safely
                try:
                    num_pubs = int(num_pubs)
                except ValueError:
                    num_pubs = 0

                subject_pubs = self.get_omnicorp_node_pubs(edge["subject"])
                object_pubs = self.get_omnicorp_node_pubs(edge["object"])

                # Literature co-occurrence score
                cov = (num_pubs / TOTAL_PUBS) - (subject_pubs / TOTAL_PUBS) * (
                    object_pubs / TOTAL_PUBS
                )
                cov = max((cov, 0.0))
                usable_edge_attr["literature_coocurrence"] = cov * TOTAL_PUBS
            # else:
            #     # Every other edge has an assumed publication of 1
            #     usable_edge_attr['num_publications'] += 1

            # affinities
            if orig_attr_name == "affinity":
                usable_edge_attr["affinity"] = attribute.get("value", 0)

            # confidence score
            if orig_attr_name == "biolink:tmkp_confidence_score":
                usable_edge_attr["confidence_score"] = attribute.get("value", 0)

        # At this point we have all of the information extracted from the edge
        # We have have looked through all attributes and updated
        # usable_edge_attr. Now we can construct the edge values using these
        # attributes and the base weight

        this_edge_vals = defaultdict(dict)
        base_weight = get_base_weight(edge_source, self.base_weights)
        this_edge_vals[edge_source]["base_weight"] = {"weight": base_weight}
        if usable_edge_attr["p_value"] is not None:
            property_w = get_source_sigmoid(
                usable_edge_attr["p_value"],
                edge_source,
                "p_value",
                self.source_transformation,
                self.unknown_source_transformation,
            )
            source_w = get_source_weight(
                edge_source, "p_value", self.source_weights, self.unknown_source_weight
            )

            this_edge_vals[edge_source]["p_value"] = {
                "value": usable_edge_attr["p_value"],
                "property_weight": property_w,
                "source_weight": source_w,
                "weight": property_w * source_w,
            }

        if usable_edge_attr["num_publications"]:
            property_w = get_source_sigmoid(
                usable_edge_attr["num_publications"],
                edge_source,
                "publications",
                self.source_transformation,
                self.unknown_source_transformation,
            )

            source_w = get_source_weight(
                edge_source,
                "publications",
                self.source_weights,
                self.unknown_source_weight,
            )

            this_edge_vals[edge_source]["publications"] = {
                "value": usable_edge_attr["num_publications"],
                "property_weight": property_w,
                "source_weight": source_w,
                "weight": property_w * source_w,
            }

        if usable_edge_attr["literature_coocurrence"] is not None:
            property_w = get_source_sigmoid(
                usable_edge_attr["literature_coocurrence"],
                edge_source,
                "literature_co-occurrence",
                self.source_transformation,
                self.unknown_source_transformation,
            )

            source_w = get_source_weight(
                edge_source,
                "literature_co-occurrence",
                self.source_weights,
                self.unknown_source_weight,
            )
            this_edge_vals[edge_source]["literature_coocurrence"] = {
                "value": usable_edge_attr["literature_coocurrence"],
                "property_weight": property_w,
                "source_weight": source_w,
                "weight": property_w * source_w,
            }

        if usable_edge_attr["affinity"] is not None:

            property_w = get_source_sigmoid(
                usable_edge_attr["affinity"],
                edge_source,
                "affinity",
                self.source_transformation,
                self.unknown_source_transformation,
            )

            source_w = get_source_weight(
                edge_source, "affinity", self.source_weights, self.unknown_source_weight
            )

            this_edge_vals[edge_source]["affinity"] = {
                "value": usable_edge_attr["affinity"],
                "property_weight": property_w,
                "source_weight": source_w,
                "weight": property_w * source_w,
            }

        # Cache it
        self.edge_values[edge_id] = this_edge_vals
        return this_edge_vals


def _copy_set(items: set) -> set:
    """A copy of ``items`` built as ``copy.deepcopy`` built it (from a list),
    so it iterates in the same order: the r_graph's node order is the
    Laplacian's row order, and a different one changes scores in the last
    bit."""
    return set(list(items))


def kirchhoff(L, probes):
    """Compute Kirchhoff index, including only specific nodes."""
    try:
        num_nodes = L.shape[0]
        cols = []
        for x, y in probes:
            d = np.zeros(num_nodes)
            d[x] = -1
            d[y] = 1
            cols.append(d)
        x = np.stack(cols, axis=1)
    except:
        # print(cols)
        return -np.inf

    return np.trace(x.T @ np.linalg.lstsq(L, x, rcond=None)[0])


def get_edge_support_kg(edge_id, kg, aux_graphs, edge_kg=None):
    if edge_kg is None:
        edge_kg = {"node_ids": set(), "edge_ids": set()}

    edge = kg["edges"].get(edge_id, None)
    if not edge:
        return edge_kg

    # No early return for an edge without attributes: under TRAPI 1.x every
    # edge carried at least the biolink:knowledge_level / agent_type
    # attributes, so the old "no attributes -> skip" check never skipped a real
    # edge. In 2.0 those are top-level properties and attribute-less edges are
    # normal, so skipping them would silently drop their endpoints.
    edge_kg["edge_ids"].add(edge_id)

    # If we have edge attrs we might be adding new nodes
    sub = edge.get("subject", None)
    if sub:
        edge_kg["node_ids"].add(sub)

    obj = edge.get("object", None)
    if obj:
        edge_kg["node_ids"].add(obj)

    # We might actually have biolink support graphs
    for sg_id in edge_support_graphs(edge):
        sg = (aux_graphs or {}).get(sg_id, None)
        if not sg:
            continue

        sg_edges = sg.get("edges", [])
        # Not part of the TRAPI AuxiliaryGraph schema, but tolerated if present.
        for sgn in sg.get("nodes", []):
            edge_kg["node_ids"].add(sgn)

        for add_edge_id in sg_edges:
            try:
                add_edge = kg["edges"][add_edge_id]
            except KeyError:
                # This shouldn't happen, but it's defending against
                # some malformed TRAPI
                continue

            # Get this edge and add it to the edge_kg
            edge_kg["edge_ids"].add(add_edge_id)

            add_edge_sub = add_edge.get("subject", None)
            if add_edge_sub:
                edge_kg["node_ids"].add(add_edge_sub)

            add_edge_object = add_edge.get("object", None)
            if add_edge_object:
                edge_kg["node_ids"].add(add_edge_object)

            edge_kg = get_edge_support_kg(add_edge_id, kg, aux_graphs, edge_kg)

    return edge_kg


def aragorn_score(
    response_id: str, log_level: int = logging.INFO, count_literature: bool = False
) -> list[dict]:
    """Process-pool entrypoint: load, score, and save entirely in the child.

    Only the small ``response_id`` string crosses the process-pool boundary; the
    (potentially very large) message is read from Redis, scored in place, and
    written back inside the child process. Previously the whole message was
    pickled into the child and the scored copy pickled back out, so a single big
    query was resident several times over -- across the parent event loop, the
    pickle buffers, and the child. Reading and writing here keeps the payload
    off the parent's heap entirely. When there are no results to score the
    message is saved back unchanged.

    The task's logger can't cross the boundary either (it isn't picklable), so
    the child logs at the task's ``log_level`` through its own logger and
    returns the formatted records, oldest-first, for the parent to fold into
    the query's logs.

    Which scorer runs is ``ARAGORN_SCORER`` (see ``scorer_mode``): the Python
    Ranker, the Rust port (falling back to the Ranker for a message it can't
    score), or both, with the Rust one in the shadow of the Python one.

    ``count_literature``: aragorn.omnicorp has not run yet, so read the
    literature counts here. Only the Rust scorer can.
    """
    with pool_task_logger(STREAM, log_level) as (logger, query_log_handler):
        mode = scorer_mode()
        if count_literature:
            # No fallback to the Ranker: it would score without the counts,
            # and the query's scores would be quietly different.
            if mode != "rust" or not score_with_rust(
                response_id, get_blob_sync(response_id), logger, count_literature=True
            ):
                raise RuntimeError(
                    "OMNICORP_SCORE_FIRST needs the Rust scorer and the omnicorp "
                    "stores, and could not score this response with them."
                )
            return query_log_handler.drain()
        if mode == "rust":
            if score_with_rust(response_id, get_blob_sync(response_id), logger):
                return query_log_handler.drain()
        # The stored input, for the shadow run: read before the Python scorer
        # overwrites it with its scored copy.
        blob = get_blob_sync(response_id) if mode == "shadow" else None
        python_run = score_with_python(response_id, logger)
        if blob is not None and python_run is not None:
            shadow_compare(response_id, blob, python_run)
        return query_log_handler.drain()


def score_with_python(response_id: str, logger: logging.Logger):
    """Score and save a response with the Python Ranker.

    Returns what the shadow comparison needs -- each result's analysis scores
    in input order, the ranked order (input indices) and timings -- or None
    when there were no results to score.
    """
    t0 = time.perf_counter()
    in_message = get_message_sync(response_id)

    # these timestamps are causing json serialization issues so here we
    # convert them to strings. Response.logs has minItems 1 in TRAPI 2.0, so an
    # empty list is never created.
    for log in in_message.get("logs") or []:
        log["timestamp"] = str(log["timestamp"])

    message = in_message["message"]
    if ("results" not in message) or (message["results"] is None):
        # No results to weight; save unchanged and abort.
        logger.info("No results to score. Saving unscored.")
        save_response_sync(response_id, in_message)
        return None

    # get a reference to the results
    answers = message["results"]
    originals = list(answers) if isinstance(answers, list) else []

    t1 = time.perf_counter()
    pr = None
    try:
        # resistance distance ranking
        pr = Ranker(message, logger)

        # rank the answers. there should be a score for each bound result after this
        # TODO: is this right?
        jaccard_like = False
        answers = pr.rank(answers, jaccard_like=jaccard_like)

        # save the results
        message["results"] = answers
    except Exception as e:
        # put the error in the response
        logger.exception(f"Aragorn-ranker/score exception {e}")
        # save any log entries
        # in_message['logs'].append(create_log_entry(f'Exception: {str(e)}', 'ERROR'))
    rank_ms = (time.perf_counter() - t1) * 1e3

    logger.info("Score complete. Saving.")
    save_response_sync(response_id, in_message)
    total_ms = (time.perf_counter() - t0) * 1e3

    position = {id(a): i for i, a in enumerate(originals)}
    return {
        "scores": [
            (
                [
                    a.get("score") if isinstance(a, dict) else None
                    for a in (r.get("analyses") or [])
                ]
                if isinstance(r, dict)
                else []
            )
            for r in originals
        ],
        "order": [position.get(id(a)) for a in message.get("results") or []],
        "rank_ms": rank_ms,
        "total_ms": total_ms,
        "support_cycles": list(pr.support_cycles) if pr is not None else [],
    }


def score_with_rust(
    response_id: str,
    blob: bytes,
    logger: logging.Logger,
    count_literature: bool = False,
) -> bool:
    """Score and save a response with the Rust scorer.

    The stored blob goes in and the scored blob comes out: the message is
    never decoded in Python. Returns False, having saved nothing, when the
    Rust scorer can't score the message, so the caller can fall back to the
    Python one.
    """
    try:
        stores = (
            {
                "omnicorp_curies": settings.omnicorp_curies_lmdb_path,
                "omnicorp_counts": settings.omnicorp_shared_counts_csr_path,
            }
            if count_literature
            else {}
        )
        scored, info = aragorn_score_rs.score_blob(
            blob, solver=scorer_solver(), **stores
        )
    except Exception as e:
        logger.warning(
            f"The Rust scorer could not score this response ({e})"
            + (
                "."
                if count_literature
                else "; scoring it with the Python scorer instead."
            )
        )
        LOGGER.warning(f"Rust scorer failed on {response_id}: {e}")
        return False
    if info.get("note"):
        LOGGER.info(f"Rust scorer, {response_id}: {info['note']}")

    # The same log lines the Python Ranker writes.
    if info["n_results"] == 0:
        logger.info("No results to score.")
    failures = info["failures"]
    for _, reason in failures:
        logger.warning(f"Could not score an answer, scoring it 0: {reason}")
    if failures:
        logger.warning(
            f"{len(failures)} of {info['n_results']} answer(s) could not be scored "
            "and were given a score of 0."
        )
    logger.info(
        f"Score complete (Rust scorer, {info['timings_ms']['total']:.0f} ms). Saving."
    )
    # The input was in stored form (prepare_stored_response), and scoring only
    # adds scores and reorders results, so the output is too.
    save_blob_sync(response_id, scored)
    return True


def compare_scores(py_scores, py_order, rs_scores, rs_order, tol=SHADOW_TOL) -> dict:
    """How far apart two scorers' results are: per-analysis scores (relative
    difference, with ``tol`` as the floor near zero) and the ranked order."""
    out = {
        "agree": True,
        "results": len(py_scores),
        "analyses": 0,
        "beyond_tol": 0,
        "max_abs_diff": 0.0,
        "max_rel_diff": 0.0,
        "worst": None,
        "shape_mismatch": 0,
    }
    if len(py_scores) != len(rs_scores):
        out["shape_mismatch"] = abs(len(py_scores) - len(rs_scores))
    worst_rel = -1.0
    for i, (a, b) in enumerate(zip(py_scores, rs_scores)):
        if len(a) != len(b):
            out["shape_mismatch"] += 1
            continue
        for j, (x, y) in enumerate(zip(a, b)):
            out["analyses"] += 1
            numeric = all(
                isinstance(v, (int, float)) and not isinstance(v, bool) for v in (x, y)
            )
            if not numeric:
                if x != y:
                    out["beyond_tol"] += 1
                    out["worst"] = {"result": i, "analysis": j, "python": x, "rust": y}
                    worst_rel = math.inf
                continue
            diff = abs(float(x) - float(y))
            rel = diff / max(abs(float(x)), abs(float(y)), tol)
            out["max_abs_diff"] = max(out["max_abs_diff"], diff)
            out["max_rel_diff"] = max(out["max_rel_diff"], rel)
            if rel > tol:
                out["beyond_tol"] += 1
            if rel > worst_rel and rel > tol:
                worst_rel = rel
                out["worst"] = {"result": i, "analysis": j, "python": x, "rust": y}
    out["results_moved"] = sum(1 for p, q in zip(py_order, rs_order) if p != q)
    # Ranked ascending: the best answers are last.
    k = min(10, len(py_order), len(rs_order))
    out["top10_overlap"] = len(set(py_order[-k:]) & set(rs_order[-k:])) if k else 0
    out["top10_of"] = k
    out["agree"] = (
        out["beyond_tol"] == 0
        and out["shape_mismatch"] == 0
        and len(py_order) == len(rs_order)
    )
    return out


def shadow_compare(response_id: str, blob: bytes, python_run: dict) -> None:
    """Score the stored input with the Rust scorer too, and log how its
    scores, ranking and time compare with the Python scorer's. Nothing is
    saved; a failure is logged, never raised."""
    try:
        _, info = aragorn_score_rs.score_blob(blob, solver=scorer_solver())
    except Exception as e:
        LOGGER.warning(
            f"aragorn.score shadow {response_id}: the Rust scorer failed: {e}"
        )
        return
    summary = {"response_id": response_id}
    summary.update(
        compare_scores(
            python_run["scores"], python_run["order"], info["scores"], info["order"]
        )
    )
    rust_ms = info["timings_ms"]
    summary.update(
        {
            "rust_failures": len(info["failures"]),
            # Support-graph cycles (edges whose support graphs reach each
            # other): how many, and the largest, in edges.
            "support_cycles": len(python_run.get("support_cycles", [])),
            "largest_support_cycle": max(python_run.get("support_cycles") or [0]),
            # Python: Redis read + decode + Ranker + encode + Redis write.
            "python_total_ms": round(python_run["total_ms"], 1),
            # Python's Ranker.rank alone.
            "python_rank_ms": round(python_run["rank_ms"], 1),
            # Rust: decompress + parse + score + write + compress (no Redis).
            "rust_total_ms": round(rust_ms["total"], 1),
            "rust_score_ms": round(rust_ms["score"], 1),
            "rank_speedup": round(
                python_run["rank_ms"] / max(rust_ms["score"], 1e-3), 1
            ),
            "note": info.get("note"),
        }
    )
    if not summary["agree"]:
        summary["saved_input"] = save_shadow_input(response_id, blob)
    LOGGER.log(
        logging.INFO if summary["agree"] else logging.WARNING,
        "aragorn.score shadow " + json.dumps(summary, default=str),
    )


_shadow_dumps = 0


def save_shadow_input(response_id: str, blob: bytes):
    """Save the stored input of a query the scorers disagreed on, when
    ``ARAGORN_SHADOW_DUMP_DIR`` is set, so it can be reproduced offline.
    Returns the file's path, or None."""
    global _shadow_dumps
    directory = settings.aragorn_shadow_dump_dir
    if not directory or _shadow_dumps >= settings.aragorn_shadow_dump_max:
        return None
    try:
        os.makedirs(directory, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in response_id)
        path = os.path.join(directory, f"{safe}.json.zst")
        with open(path, "wb") as f:
            f.write(blob)
        _shadow_dumps += 1
        return path
    except OSError as e:
        LOGGER.warning(f"Could not save the shadow input for {response_id}: {e}")
        return None


async def process_task(task, parent_ctx, logger, limiter, loop, pool):
    """Process a given task and ACK in redis.

    Scoring is CPU-bound, so it is dispatched to a process pool while the
    span, wrap-up, and error handling are shared with every worker. Only the
    ``response_id`` is handed to the child; the message load/save happen there
    (see ``aragorn_score``) so the payload never crosses the process boundary.

    Dispatch goes through ``pool`` (a ProcessPoolManager) so a child dying on an
    oversized message replaces the pool instead of poisoning it for good.
    """

    async def _run(task, logger):
        response_id = task[1]["response_id"]
        workflow = json.loads(task[1].get("workflow") or "null") or []
        literature = (True,) if scores_before_overlay(workflow) else ()
        # Held no longer than the query can use the answer (#245).
        entries = await pool.run_within_budget(
            loop,
            task[1],
            "ARAGORN's scoring",
            aragorn_score,
            response_id,
            logger.getEffectiveLevel(),
            *literature,
        )
        ingest_query_logs(logger, entries)

    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, _run)


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    loop = asyncio.get_running_loop()
    # Size the pool by the pod's actual CPU allocation (cgroup limit), not
    # os.cpu_count() -- see aragorn_omnicorp.poll_for_tasks. Each child loads a
    # full message, so this also bounds peak memory. POOL_MAX_WORKERS overrides.
    max_workers = resolve_pool_workers(TASK_LIMIT, LOGGER)
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    mode = scorer_mode()
    LOGGER.info(
        f"{STREAM}: scoring with the {mode} scorer"
        + (f" (solver {scorer_solver()})" if mode != "python" else "")
        + "; set by ARAGORN_SCORER."
    )
    pool = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="aragorn.score process pool",
        task_timeout=settings.pool_task_timeout_sec,
        warmup=prewarm(),
    )
    await run_poll_loop(
        STREAM,
        GROUP,
        CONSUMER,
        max_workers,
        lambda *task_args: process_task(*task_args, loop, pool),
        on_stop=pool.shutdown,
    )


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
