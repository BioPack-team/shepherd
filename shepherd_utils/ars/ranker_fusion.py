"""Weighted Reciprocal Rank Fusion of the hosted ARAs' rankings.

Ported from NCATSTranslator/Relay @ 4d38cd2 tr_sys/tr_ars/ranker_fusion.py
(Relay PR #897, keyed per query node since PR #922). The ARS post-process
reorders a merged message's results by how highly each ranker (an ARA whose
answer has a weight here) placed the same answer: each match contributes ``weight / (c + rank)``. Results gain
``rrf_score``, ``rrf_rank``, ``rrf_ranker_ranks`` and
``rrf_ranker_contributions`` (TRAPI allows extra members on a Result).

Configuration is read from the environment on every call, with upstream's
variable names, defaults and fall-backs (an invalid value is logged and the
default used):

- ``ARS_RRF_ENABLED`` (default ``true``)
- ``ARS_RRF_ARAGORN_WEIGHT`` (default 0.9; ARAX gets ``1 - weight``)
- ``ARS_RRF_C`` (default 40)

A result's key is the ids it binds to each query node, per query node
(``bindings.result_key``): two results match only when every query node is
bound to the same set of ids, and a result with a binding that names no id
matches nothing. Both TRAPI 2.0's ``{"ids": [...]}`` bindings and 1.x's
lists of ``{"id": ...}`` are read.
"""

import copy
import logging
import math
import os

from .bindings import result_key

logger = logging.getLogger(__name__)


def _get_enabled():
    return os.getenv("ARS_RRF_ENABLED", "true").strip().lower() == "true"


def _parse_ranker_weights():
    default_weights = {
        "infores:shepherd-aragorn": 0.9,
        "infores:shepherd-arax": 0.1,
    }

    try:
        aragorn_weight = float(
            os.getenv(
                "ARS_RRF_ARAGORN_WEIGHT", default_weights["infores:shepherd-aragorn"]
            )
        )
        if (
            not math.isfinite(aragorn_weight)
            or aragorn_weight < 0
            or aragorn_weight > 1
        ):
            raise ValueError("ARAGORN weight must be between 0 and 1")

        return {
            "infores:shepherd-aragorn": aragorn_weight,
            "infores:shepherd-arax": round(1.0 - aragorn_weight, 8),
        }

    except ValueError as e:
        logger.warning(
            "Invalid environment variable ARS_RRF_ARAGORN_WEIGHT set; using "
            f"default weights 0.9 and 0.1, respectively: {e}"
        )
        return default_weights


def _get_c_value():
    default_c = 40
    rrf_c = str(os.getenv("ARS_RRF_C", default_c))
    try:
        c_value = int(rrf_c)
        if c_value < 0:
            raise ValueError("C must be non-negative")

        return c_value

    except Exception as e:
        logger.warning(
            f"Invalid environment variable ARS_RRF_C set; using default {default_c}: {e}"
        )
        return default_c


def get_config():
    return {
        "enabled": _get_enabled(),
        "weights": _parse_ranker_weights(),
        "c_value": _get_c_value(),
    }


def configured_source(inforesid, agent_name, weights):
    """The weighted source an ARA stands for, from its infores or its agent
    name (``ara-shepherd-aragorn`` -> ``infores:shepherd-aragorn``), or
    None when it has no weight."""
    if inforesid:
        source = str(inforesid).strip().lower()
        if source in weights:
            return source

    if agent_name:
        source = str(agent_name).strip().lower()
        if source in weights:
            return source
        if source.startswith("ara-"):
            source = "infores:" + source[4:]
            if source in weights:
                return source

    return None


def _result_key(result):
    """What a merged result is matched to a ranker's answer on: the ids it
    binds to each query node (``bindings.result_key``, Relay PR #922), or
    None when a binding names no usable id."""
    return result_key(result)


def ranking_snapshot(results, copy_bindings=True):
    """The part of a ranker's results the fusion reads -- each result's node
    bindings, in the ranker's order -- as a ``{"results": [...]}`` document.

    A fraction of the response it comes from, so the merge can rank against
    it without decoding the ARA's whole response on every fold. Deep-copied
    from ``results``, so later in-place edits (the fold unions bindings)
    cannot change it -- unless ``copy_bindings`` is False, for a caller that
    serializes the snapshot before anything can edit ``results`` (premerge
    saves it straight away), where the copy is wasted work.
    """
    return {
        "results": [
            {
                "node_bindings": (
                    copy.deepcopy(result.get("node_bindings"))
                    if copy_bindings
                    else result.get("node_bindings")
                )
            }
            for result in results or []
            if isinstance(result, dict)
        ]
    }


def _rank_map_from_results(results):
    """Map each result key in a ranker's ordered results to its 1-based rank.

    If two results produce the same key, only the first (best) rank is kept.
    """
    rank_map = {}
    for index, result in enumerate(results or [], start=1):
        key = _result_key(result)
        if key is not None and key not in rank_map:
            rank_map[key] = index
    return rank_map


def apply_weighted_rrf(data, ranker_results_by_source, weights, c_value):
    """Sort ``data["message"]["results"]`` in place with weighted RRF.

    ``ranker_results_by_source`` maps each ranker's source (an infores in
    ``weights``) to its own results, in its own order. Each result matched
    in a ranker's list scores ``weights[source] / (c_value + rank)``; the
    results are reordered by total score (ties keep their order) and tied
    scores share a rank. Returns a summary dict for logging.
    """
    message = data.get("message") if isinstance(data, dict) else None
    if not isinstance(message, dict):
        return {"applied": False, "reason": "missing_message"}

    results = message.get("results")
    if not results:
        return {"applied": False, "reason": "missing_results"}

    rank_maps = {}
    for source, source_results in ranker_results_by_source.items():
        source_key = str(source).strip().lower()
        if source_key in weights:
            rank_map = _rank_map_from_results(source_results)
            if rank_map:
                rank_maps[source_key] = rank_map

    if not rank_maps:
        return {"applied": False, "reason": "missing_ranker_results"}

    scored = []
    matched = 0
    for original_index, result in enumerate(results):
        key = _result_key(result)
        score = 0.0
        source_ranks = {}
        source_contributions = {}
        if key is not None:
            for source, rank_map in rank_maps.items():
                rank = rank_map.get(key)
                if rank is None:
                    continue
                contribution = weights[source] / (c_value + rank)
                score += contribution
                source_ranks[source] = rank
                source_contributions[source] = contribution

        if source_ranks:
            matched += 1
        scored.append(
            (score, original_index, result, source_ranks, source_contributions)
        )

    if matched == 0:
        return {"applied": False, "reason": "no_matching_results"}

    scored.sort(key=lambda item: (-item[0], item[1]))

    previous_score = None
    previous_rank = None
    for rank, (score, _, result, source_ranks, source_contributions) in enumerate(
        scored, start=1
    ):
        result["rrf_score"] = score
        result["rrf_ranker_ranks"] = source_ranks
        result["rrf_ranker_contributions"] = source_contributions

        if score != previous_score:
            previous_score = score
            previous_rank = rank
            result["rrf_rank"] = rank
        else:
            # tied score, hence tied rank
            result["rrf_rank"] = previous_rank

    message["results"] = [result for _, _, result, _, _ in scored]
    return {
        "applied": True,
        "ranker_sources": sorted(rank_maps.keys()),
        "matched_results": matched,
        "result_count": len(results),
        "c_value": c_value,
        "weights": {source: weights[source] for source in sorted(rank_maps.keys())},
    }
