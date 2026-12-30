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
- ``ngd.get_ngd_score``: for a pair of nodes the package reads the first
  node's row of the NGD database (a whole adjacency list, parsed from JSON)
  and, when that has no score for the pair, the second node's. Every pair of
  a query holds its pinned node, so here one row is read per pair: the
  pinned node's, which the package's cache then serves for the whole query.
  The other node's row is still read when the first is empty: in the
  tier0-20260928 database the row of a node with a single PMID is empty,
  though other rows name it, and every score that only one row holds
  (853,733 of them) is missing from such an empty row. So on that database
  the scores are the package's. On another, a score that a row with other
  entries lacks, and only the other node's row holds, would not be found.
- ``ngd.get_ngd_publications``: for each of the 500 results the package lists
  up to 30 PMIDs its two nodes share. To find them it decodes each node's
  whole PMID list one integer at a time into a set of strings, which for a
  gene's best-known chemicals is millions of strings, and it keeps 512 such
  sets. Here the lists stay the arrays of integers they are stored as.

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
from collections import OrderedDict
from importlib import metadata

import numpy as np

PACKAGE = "catrax-xcrg"
PATCHED_VERSION = "1.0.1.dev2"

logger = logging.getLogger(__name__)

_installed = False
# (module, name, the package's function) of everything replaced
_replaced: list[tuple[object, str, object]] = []
# (database file, curie) -> its PMIDs, sorted; as many as the package keeps
_pmids: OrderedDict = OrderedDict()
# This query's calls and seconds per replaced function
_stats: dict[str, list] = {}
# How many of this query's scored pairs each CURIE has been in
_pairs: dict[str, int] = {}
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
    from xcrg import ngd, ranking, retriever, runner, trapi

    for name in ("_filter_inferred_response", "_filter_direct_response"):
        _replace(retriever, name, "filter", _shallow(retriever, name))
    for name in ("merge_retriever_nodes", "merge_retriever_edges"):
        _replace(runner, name, "merge", _merge_by_reference(runner))
    name = "copy_retriever_edge_and_nodes"
    _replace(runner, name, "copy_edge", _shallow(runner, name))
    name = "get_edge_bindings"
    _replace(trapi, name, "edge_bindings", _shallow(trapi, name))
    _replace(ngd, "get_ngd_score", "ngd_score", _one_row_per_pair(ngd))
    _replace(ngd, "get_ngd_publications", "ngd_publications", _publications(ngd))
    # ranking imported it by name
    _replaced.append((ranking, "get_ngd_score", ranking.get_ngd_score))
    ranking.get_ngd_score = ngd.get_ngd_score
    _installed = True
    return True


def replaced() -> list[tuple[object, str, object]]:
    """(module, name, the package's own function) for each replacement, so a
    test or benchmark can put the package's back."""
    return list(_replaced)


def reset() -> None:
    """Start a query's counts from zero."""
    _stats.clear()
    _pairs.clear()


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


def _one_row_per_pair(ngd):
    def get_ngd_score(ctx, curie_a, curie_b):
        """The pair's NGD from one node's row: the one the package has
        already parsed, else the node seen in more pairs (the query's pinned
        node is in every pair), else the first. From the other node's row
        when that one is empty."""
        if not curie_a or not curie_b or curie_a == curie_b:
            return None
        for curie in (curie_a, curie_b):
            _pairs[curie] = _pairs.get(curie, 0) + 1
        parsed = ngd._NGD_NEIGHBOR_CACHE
        if curie_a not in parsed and (
            curie_b in parsed or _pairs[curie_b] > _pairs[curie_a]
        ):
            curie_a, curie_b = curie_b, curie_a
        neighbors = ngd.get_ngd_neighbors(ctx.ngd_db_file, ctx.reporter, curie_a)
        if not neighbors:
            curie_a, curie_b = curie_b, curie_a
            neighbors = ngd.get_ngd_neighbors(ctx.ngd_db_file, ctx.reporter, curie_a)
        return (neighbors or {}).get(curie_b)

    return get_ngd_score


def _publications(ngd):
    from xcrg import pmid

    def pmids_of(ctx, curie):
        """A node's PMIDs as a sorted array without repeats: empty when it has
        no row or one that can't be read, None when there is no database."""
        if not curie:
            return None
        key = (ctx.curie_to_pmids_db_file, curie)
        if key in _pmids:
            _pmids.move_to_end(key)
            return _pmids[key]
        connection = pmid.get_pmid_connection(ctx.curie_to_pmids_db_file, ctx.reporter)
        if connection is None:
            return None
        found = np.empty(0, dtype="<u4")
        try:
            row = connection.execute(
                "SELECT pmids FROM curie_to_pmids WHERE curie = ?", (curie,)
            ).fetchone()
            if row:
                found = np.frombuffer(row[0], dtype="<u4")
                if len(found) and not (found[1:] > found[:-1]).all():
                    found = np.unique(found)
        except Exception as e:
            ctx.reporter.warning("An error occurred while selecting PMIDs: %s", e)
        _pmids[key] = found
        while len(_pmids) > pmid._PMID_CACHE_MAX_ROWS:
            _pmids.popitem(last=False)
        return found

    def get_ngd_publications(ctx, curie_a, curie_b):
        """The first PMIDs, in number order, that both nodes have."""
        few, many = pmids_of(ctx, curie_a), pmids_of(ctx, curie_b)
        if few is None or many is None:
            return None
        if len(few) > len(many):
            few, many = many, few
        if not len(few):
            return []
        at = np.searchsorted(many, few)
        at[at == len(many)] = 0
        shared = few[many[at] == few][: ngd.MAX_NGD_PUBLICATIONS]
        return [f"PMID:{number}" for number in shared.tolist()]

    return get_ngd_publications
