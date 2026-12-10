"""Faster versions of the hot functions of xCRG (the ``catrax-xcrg`` package).

A real inferred MVP2 query spent most of its time in the package after
Retriever had answered, much of it deep-copying objects that are then only
read. ``install`` replaces those functions with ones that give the same
answer:

- ``retriever._filter_inferred_response`` / ``_filter_direct_response``: the
  package deep-copies a whole Retriever message to give it a shorter result
  list. Here the message is copied shallowly.
- ``runner.merge_retriever_nodes`` / ``merge_retriever_edges``: the package
  deep-copies every node and edge into the merged graph (twice over: the TF
  batches, then those with the direct answer). The merged graph is only read,
  so here it holds the same objects.
- ``runner.copy_retriever_edge_and_nodes``: the package deep-copies an edge
  into the final graph each time a result references it. Only the copy's
  attribute *list* is replaced afterwards, so here the copy is shallow (as
  are the support graph and the trimmed attribute it copies on the way, which
  likewise only get a new ``edges`` / ``value``).
- ``trapi.get_edge_bindings``: the package deep-copies each edge binding it
  returns; they are only read.

The replacements wrap the package's own functions where they can (running
them with ``copy.copy`` in place of ``deepcopy``), so the package's logic
stays the package's. They are written against one release: with any other
version installed nothing is replaced, and a warning says so.

The time a query spends in each replaced function is counted (``stats``) for
its span. A pool child runs one query at a time, so the counts are per
process.
"""

import copy
import logging
import time
from importlib import metadata

PACKAGE = "catrax-xcrg"
PATCHED_VERSION = "1.0.1.dev2"

logger = logging.getLogger(__name__)

_installed = False
# (module, name, the package's function) of everything replaced
_replaced: list[tuple[object, str, object]] = []
# This query's calls and seconds per replaced function
_stats: dict[str, list] = {}
_depth = 0


def install() -> bool:
    """Put the replacements in place (once per process). Returns whether they
    are; False leaves the package as it is."""
    global _installed
    if _installed:
        return True
    try:
        version = metadata.version(PACKAGE)
    except metadata.PackageNotFoundError:
        version = None
    if version != PATCHED_VERSION:
        logger.warning(
            "xCRG's faster functions are written for %s %s, not %s: the package "
            "runs unpatched",
            PACKAGE,
            PATCHED_VERSION,
            version,
        )
        return False
    from xcrg import retriever, runner, trapi

    for name in ("_filter_inferred_response", "_filter_direct_response"):
        _replace(retriever, name, "filter", _shallow(retriever, name))
    for name in ("merge_retriever_nodes", "merge_retriever_edges"):
        _replace(runner, name, "merge", _merge_by_reference(runner))
    name = "copy_retriever_edge_and_nodes"
    _replace(runner, name, "copy_edge", _shallow(runner, name))
    name = "get_edge_bindings"
    _replace(trapi, name, "edge_bindings", _shallow(trapi, name))
    _installed = True
    return True


def replaced() -> list[tuple[object, str, object]]:
    """(module, name, the package's own function) for each replacement, so a
    test or benchmark can put the package's back."""
    return list(_replaced)


def reset() -> None:
    """Start a query's counts from zero."""
    _stats.clear()


def stats() -> dict[str, float]:
    """This query's time in the replaced functions, as span attributes:
    ``arax.xcrg.<function>.calls`` and ``.ms``."""
    out: dict[str, float] = {}
    for label, (calls, seconds) in _stats.items():
        out[f"arax.xcrg.{label}.calls"] = calls
        out[f"arax.xcrg.{label}.ms"] = seconds * 1000
    return out


def _replace(module, name: str, label: str, replacement) -> None:
    """Replace ``module.name``, counting the outermost calls and their time
    under ``label``."""

    def function(*args, **kwargs):
        global _depth
        if _depth:  # called from inside another replaced function
            return replacement(*args, **kwargs)
        _depth += 1
        started = time.perf_counter()
        try:
            return replacement(*args, **kwargs)
        finally:
            _depth -= 1
            entry = _stats.setdefault(label, [0, 0.0])
            entry[0] += 1
            entry[1] += time.perf_counter() - started

    _replaced.append((module, name, getattr(module, name)))
    setattr(module, name, function)


def _shallow(module, name: str):
    """The package's ``module.name``, run with the module's ``deepcopy``
    making shallow copies."""
    original = getattr(module, name)

    def function(*args, **kwargs):
        if module.deepcopy is copy.copy:  # already inside one (it recurses)
            return original(*args, **kwargs)
        deep = module.deepcopy
        module.deepcopy = copy.copy
        try:
            return original(*args, **kwargs)
        finally:
            module.deepcopy = deep

    return function


def _merge_by_reference(runner):
    """The package's merge, keeping the incoming object instead of a deep
    copy of it."""

    def merge(merged: dict, incoming: dict) -> None:
        for key, item in incoming.items():
            existing = merged.get(key)
            if existing is None or runner.metadata_weight(
                item
            ) > runner.metadata_weight(existing):
                merged[key] = item

    return merge
