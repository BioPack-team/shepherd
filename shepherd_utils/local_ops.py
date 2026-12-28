"""Workflow operations cheap enough to run back to back in one pass (#219).

Every default ARAGORN/BTE workflow ends ``sort_results_score`` ->
``filter_results_top_n`` -> ``filter_kgraph_orphans`` (the pathfinder one
``sort_results_score`` -> ``filter_analyses_top_n`` ->
``filter_kgraph_orphans``). Run as three workers,
that was three broker hops, and three full load (decompress, parse) / save
(serialize, compress) cycles of the whole response, for work that takes
milliseconds. Now whichever of these workers gets the task applies its own
operation and every consecutive local one after it, on one loaded message,
and advances the workflow past all of them.

Each operation applied gets a span of its own, named after it, under the
task span of the worker that ran it, so a batched run still shows every
operation (and how long it took) in the query's trace.
"""

import json
import logging
from typing import Any, Callable, Dict, List

from opentelemetry import trace

from .shared import filter_kgraph_orphans
from .trapi import operation_parameters


def _score(analysis: Dict[str, Any]):
    return analysis.get("score")


def _scored_first(score, reverse: bool):
    """Sort key putting scored items first in either direction (C5-8).

    An unscored item used to sort as 0, so with negative scores it ranked
    above every scored one.
    """
    if score is None:
        # Last in both directions: the key is reversed for descending.
        return (0, 0) if reverse else (1, 0)
    return (1, score) if reverse else (0, score)


def sort_results(message: Dict[str, Any], operation: Dict[str, Any], logger) -> None:
    """``sort_results_score``: order each result's analyses and the results
    by score, in place."""
    results = message["message"].get("results") or []
    aord = operation_parameters(operation).get("ascending_or_descending", "descending")
    reverse = aord == "descending"
    # Sort in place (list.sort, not sorted()) throughout: the decoded response
    # is by far the largest object in memory, so a second copy of the results
    # list -- and of every result's analyses -- is wasted peak memory.
    # TRAPI 2.0: ``Result.analyses`` is optional (minItems 1 when present).
    for result in results:
        if result.get("analyses"):
            result["analyses"].sort(
                key=lambda a: _scored_first(_score(a), reverse), reverse=reverse
            )

    def _result_key(result):
        analyses = result.get("analyses")
        # After the sort above, the best analysis is first either way.
        return _scored_first(_score(analyses[0]) if analyses else None, reverse)

    results.sort(key=_result_key, reverse=reverse)
    # Reattach so the key exists even when the response had no ``results``.
    message["message"]["results"] = results
    logger.info("Returning sorted results.")


def filter_top_n(message: Dict[str, Any], operation: Dict[str, Any], logger) -> None:
    """``filter_results_top_n``: keep the first ``max_results`` results, and
    drop the knowledge-graph nodes and edges only the dropped ones used (C5-7)."""
    results = message["message"].get("results") or []
    n = operation_parameters(operation).get("max_results", 500)
    dropped = len(results) > n
    # Truncate in place (del results[n:]) rather than slicing: a slice would
    # keep the dropped results alive until the save.
    del results[n:]
    message["message"]["results"] = results
    if dropped:
        filter_kgraph_orphans(message, logger)
    logger.info("Returning filtered results.")


def filter_analyses(message: Dict[str, Any], operation: Dict[str, Any], logger) -> None:
    """``filter_analyses_top_n``: keep each result's first ``max_analyses``
    analyses. Run after ``sort_results_score``, those are its best ones.

    Leaves the knowledge graph alone: the workflows follow it with
    ``filter_kgraph_orphans``.
    """
    results = message["message"].get("results") or []
    n = operation_parameters(operation).get("max_analyses", 500)
    logger.info(f"Filtering top {n} analyses.")
    # Truncate each analyses list in place (del ...[n:]) instead of binding an
    # ``analyses[:n]`` slice, so the dropped analyses are freed now rather than
    # allocating a parallel list and holding the originals until save.
    for result in results:
        analyses = result.get("analyses")
        if analyses is None:
            continue
        del analyses[n:]
        if not analyses:
            # TRAPI 2.0: Result.analyses has minItems 1, so omit it when empty.
            del result["analyses"]
    logger.info("Returning filtered analyses.")


def remove_orphans(message: Dict[str, Any], operation: Dict[str, Any], logger) -> None:
    """``filter_kgraph_orphans``: drop knowledge-graph elements no result uses."""
    filter_kgraph_orphans(message, logger)


# Proxy tracer: resolves to the worker's provider (setup_tracer) when a span
# is started, so these spans carry the worker's service.name.
_tracer = trace.get_tracer(__name__)


def _run_operation(
    stream: str,
    operation: Dict[str, Any],
    message: Dict[str, Any],
    logger: logging.Logger,
    index: int,
    count: int,
) -> None:
    """Apply one local operation inside a span of its own.

    The span is a child of the current one (the worker's task span from
    run_task_lifecycle). An operation that raises has the exception recorded
    and its span set to ERROR by start_as_current_span before it propagates.
    """
    op_id = operation["id"]
    with _tracer.start_as_current_span(op_id) as span:
        span.set_attribute("shepherd.operation", op_id)
        span.set_attribute("shepherd.local_ops.run_by", stream)
        span.set_attribute("shepherd.local_ops.index", index)
        span.set_attribute("shepherd.local_ops.count", count)
        results = message.get("message", {}).get("results") or []
        span.set_attribute("shepherd.results.before", len(results))
        LOCAL_OPERATIONS[op_id](message, operation, logger)
        results = message.get("message", {}).get("results") or []
        span.set_attribute("shepherd.results.after", len(results))


LOCAL_OPERATIONS: Dict[str, Callable[[Dict[str, Any], Dict[str, Any], Any], None]] = {
    "sort_results_score": sort_results,
    "filter_results_top_n": filter_top_n,
    "filter_analyses_top_n": filter_analyses,
    "filter_kgraph_orphans": remove_orphans,
}


def apply_local_steps(
    stream: str, task, message: Dict[str, Any], logger: logging.Logger
) -> List[str]:
    """Apply ``stream``'s operation and the local ones that follow it.

    ``task``'s workflow is rewritten so that ``wrap_up_task`` hands the query
    to the first step after the run. Returns the operations applied, in order.
    """
    workflow = json.loads(task[1].get("workflow") or "null") or []
    if not workflow or workflow[0].get("id") != stream:
        # Not at the head of the workflow (e.g. called as an entry worker):
        # just this operation, as before.
        _run_operation(stream, {"id": stream}, message, logger, 0, 1)
        return [stream]
    end = 1
    while end < len(workflow) and workflow[end].get("id") in LOCAL_OPERATIONS:
        end += 1
    applied = []
    for index, operation in enumerate(workflow[:end]):
        _run_operation(stream, operation, message, logger, index, end)
        applied.append(operation["id"])
    if end > 1:
        logger.info(f"Ran {', '.join(applied)} in one pass.")
        # wrap_up_task drops the head of the workflow (this stream) and sends
        # the query to what follows, so the ones run here go with it.
        task[1]["workflow"] = json.dumps([workflow[0]] + workflow[end:])
    return applied
