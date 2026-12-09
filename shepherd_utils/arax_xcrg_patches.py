"""Faster versions of the hot functions of xCRG (the ``catrax-xcrg`` package),
behind the ``xcrg_unpatched`` tuning switch (``shepherd_utils/arax_tuning.py``).

A real inferred MVP2 query spent 112 s of CPU in the package after Retriever
had answered. Most of it is deep copies of objects that are then only read,
and a full parse of an NGD adjacency list to read one entry
(``benchmarks/arax/README.md``, "xCRG"). With the switch off, five functions
are replaced; the answer is the same:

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
- ``ngd.get_ngd_score``: the package parses a CURIE's whole adjacency list
  into a dict of floats to look one neighbor up, for each answer's row (its
  cache keeps the pinned node's). Here a row asked for once is read as text,
  in either direction; a row asked for again (the pinned node's) is parsed by
  the package once and kept in its cache; a row that isn't laid out as
  expected goes to the package's own parse.

The replacements wrap the package's own functions where they can (running
them with ``copy.copy`` in place of ``deepcopy``), so the package's logic
stays the package's. They are written against one release: with any other
version installed nothing is replaced, the switch counts as on, and a warning
says so.

Each call checks the switch, so a query can run either way
(``parameters.arax_tuning.xcrg_unpatched``). The time spent in these
functions is recorded either way: as the switch's ``cost_ms`` when the
package's run, as its ``remaining_ms`` when the replacements do.

A pool child runs one query at a time. In a worker without a pool, queries
share the process: a replacement swaps a module global while it runs, so two
queries in different modes could briefly run in each other's -- with the same
answer either way.
"""

import contextlib
import copy
import logging
import math
import re
import time
from importlib import metadata

from shepherd_utils import arax_tuning

SWITCH = "xcrg_unpatched"
# Its own switch: whether a pair's NGD is looked for in both nodes' rows
REVERSE = "xcrg_ngd_reverse_lookup"
PACKAGE = "catrax-xcrg"
PATCHED_VERSION = "1.0.1.dev2"

logger = logging.getLogger(__name__)

_installed = False
_depth = 0
# This query's calls and seconds per replaced function (in either mode), and
# what the NGD reader met: for the query's span (``stats``)
_stats: dict[str, list] = {}
_ngd: dict[str, float] = {}
# How often this query has asked for each CURIE's NGD row
_seen: dict[str, int] = {}
# How often each CURIE has been one of a scored pair
_asked: dict[str, int] = {}

_NUMBER = r"-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?"


def install() -> bool:
    """Put the switchable replacements in place (once per process). Returns
    whether they are; False leaves the package as it is."""
    global _installed
    if _installed:
        return True
    try:
        version = metadata.version(PACKAGE)
    except metadata.PackageNotFoundError:
        version = None
    if version != PATCHED_VERSION:
        arax_tuning.mark_unavailable(SWITCH)
        arax_tuning.mark_unavailable(REVERSE)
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
        original = getattr(retriever, name)
        setattr(
            retriever,
            name,
            _switched("filter", original, _shallow(retriever, original)),
        )

    for name in ("merge_retriever_nodes", "merge_retriever_edges"):
        original = getattr(runner, name)
        setattr(runner, name, _switched("merge", original, _merge_by_reference(runner)))

    original = runner.copy_retriever_edge_and_nodes
    runner.copy_retriever_edge_and_nodes = _switched(
        "copy_edge", original, _shallow(runner, original)
    )

    original = trapi.get_edge_bindings
    trapi.get_edge_bindings = _switched(
        "edge_bindings", original, _shallow(trapi, original)
    )

    original = ngd.get_ngd_score
    switched = _switched(
        "ngd_score",
        _one_row_unless_reverse(ngd, original),
        _ngd_score_from_text(ngd, original),
    )
    ngd.get_ngd_score = switched
    ranking.get_ngd_score = switched  # imported by name there
    _installed = True
    return True


def reset() -> None:
    """Start a query's counts from zero."""
    _stats.clear()
    _ngd.clear()
    _seen.clear()
    _asked.clear()


def stats() -> dict[str, float]:
    """Where the time in the replaced functions went in this query, as span
    attributes: per function ``arax.xcrg.<function>.calls`` / ``.ms`` (in
    either mode), and with the replacements running, ``arax.xcrg.ngd.*``:
    rows read as text and their size (``rows``, ``row_chars``), how each row
    lookup was answered (``from_text``, ``not_named``, ``no_row``,
    ``from_cache``, ``parsed_once`` for a row asked for a second time,
    ``package_parse`` for one not laid out as expected) and the time in
    SQLite for the text reads (``sql_ms``) and in the package's own parse
    (``parsed_once_ms``, ``package_parse_ms``); and how many pairs went on
    to the second node's row (``reverse_lookups``, ``reverse_ms``) and how
    many of those found a score there (``reverse_found``)."""
    out: dict[str, float] = {}
    if "reverse_lookups" in _ngd:
        _ngd.setdefault("reverse_found", 0)
    for label, (calls, seconds) in _stats.items():
        out[f"arax.xcrg.{label}.calls"] = calls
        out[f"arax.xcrg.{label}.ms"] = seconds * 1000
    for key, value in _ngd.items():
        out[f"arax.xcrg.ngd.{key}"] = value * 1000 if key.endswith("_ms") else value
    return out


def _count(key: str, amount: float = 1) -> None:
    _ngd[key] = _ngd.get(key, 0) + amount


def _switched(label: str, original, replacement):
    """The package's function while the switch is on, the replacement while
    it is off; the outermost call's time goes to the switch either way, and
    to the function's own count (``stats``)."""

    def function(*args, **kwargs):
        global _depth
        on = arax_tuning.enabled(SWITCH)
        if _depth:
            return (original if on else replacement)(*args, **kwargs)
        _depth += 1
        started = time.perf_counter()
        try:
            return (original if on else replacement)(*args, **kwargs)
        finally:
            _depth -= 1
            elapsed = time.perf_counter() - started
            entry = _stats.setdefault(label, [0, 0.0])
            entry[0] += 1
            entry[1] += elapsed
            if on:
                arax_tuning.add_cost(SWITCH, elapsed)
            else:
                arax_tuning.add_remaining(SWITCH, elapsed)

    function.__wrapped__ = original
    return function


@contextlib.contextmanager
def _copy_for_deepcopy(module):
    deep = module.deepcopy
    module.deepcopy = copy.copy
    try:
        yield
    finally:
        module.deepcopy = deep


def _shallow(module, original):
    """``original``, run with the module's ``deepcopy`` making shallow copies."""

    def function(*args, **kwargs):
        if module.deepcopy is copy.copy:  # already inside one (it recurses)
            return original(*args, **kwargs)
        with _copy_for_deepcopy(module):
            return original(*args, **kwargs)

    return function


def _merge_by_reference(runner):
    def merge(merged: dict, incoming: dict) -> None:
        for key, item in incoming.items():
            existing = merged.get(key)
            if existing is None or runner.metadata_weight(
                item
            ) > runner.metadata_weight(existing):
                merged[key] = item

    return merge


def _row_to_read(ngd, curie_a: str, curie_b: str) -> tuple[str, str]:
    """With one row read per pair: (the node whose row, the other). The
    query's pinned node is in every pair, so its row is the one already
    parsed, or the node seen in more pairs; otherwise the first node's."""
    for curie in (curie_a, curie_b):
        _asked[curie] = _asked.get(curie, 0) + 1
    cached = ngd._NGD_NEIGHBOR_CACHE
    if curie_b in cached and curie_a not in cached:
        return curie_b, curie_a
    if curie_a not in cached and _asked[curie_b] > _asked[curie_a]:
        return curie_b, curie_a
    return curie_a, curie_b


def _one_row_unless_reverse(ngd, original):
    """The package's own lookup, reading one row per pair while the reverse
    lookup is switched off."""

    def get_ngd_score(ctx, curie_a, curie_b):
        if arax_tuning.enabled(REVERSE):
            return original(ctx, curie_a, curie_b)
        if not curie_a or not curie_b or curie_a == curie_b:
            return None
        curie, other = _row_to_read(ngd, curie_a, curie_b)
        neighbors = ngd.get_ngd_neighbors(ctx.ngd_db_file, ctx.reporter, curie)
        return (neighbors or {}).get(other)

    return get_ngd_score


def _ngd_score_from_text(ngd, original):
    def score_in_row(ctx, curie: str, other: str):
        """``curie``'s NGD to ``other``: (True, score or None), or (False,
        None) when the package has to work it out.

        A row asked for once is read as text. A row asked for again is the
        query's pinned node's (every answer is scored against it): the
        package parses it, once, and keeps it in its cache.
        """
        if curie in ngd._NGD_NEIGHBOR_CACHE:
            _count("from_cache")
            ngd._NGD_NEIGHBOR_CACHE.move_to_end(curie)
            return True, ngd._NGD_NEIGHBOR_CACHE[curie].get(other)
        _seen[curie] = _seen.get(curie, 0) + 1
        if _seen[curie] > 1:
            _count("parsed_once")
            started = time.perf_counter()
            try:
                neighbors = ngd.get_ngd_neighbors(ctx.ngd_db_file, ctx.reporter, curie)
            finally:
                _count("parsed_once_ms", time.perf_counter() - started)
            return True, (neighbors or {}).get(other)
        if not other.isascii() or '"' in other or "\\" in other:
            return False, None
        connection = ngd.get_ngd_connection(ctx.ngd_db_file, ctx.reporter)
        if connection is None:
            return False, None
        started = time.perf_counter()
        try:
            row = connection.execute(
                "SELECT ngd FROM curie_ngd WHERE curie = ?", (curie,)
            ).fetchone()
        except Exception:
            return False, None
        finally:
            _count("sql_ms", time.perf_counter() - started)
        if row is None:
            _count("no_row")
            return True, None
        text = row[0]
        if not isinstance(text, str):
            return False, None
        _count("rows")
        _count("row_chars", len(text))
        named = text.count(f'"{other}"')
        if not named:
            _count("not_named")
            return True, None
        # ["<neighbor>", <score>, ...], in either JSON spacing
        scores = re.findall(
            r'\[\s*"%s"\s*,\s*(%s)\s*[,\]]' % (re.escape(other), _NUMBER), text
        )
        if len(scores) != named:
            return False, None  # named, but not in the layout expected
        found = None
        for value in map(float, scores):
            # The package keeps the last valid entry for a neighbor
            if math.isfinite(value) and value > 0.0:
                found = value
        _count("from_text")
        return True, found

    def package_parse(ctx, curie: str, other: str):
        _count("package_parse")
        started = time.perf_counter()
        try:
            neighbors = ngd.get_ngd_neighbors(ctx.ngd_db_file, ctx.reporter, curie)
        finally:
            _count("package_parse_ms", time.perf_counter() - started)
        return (neighbors or {}).get(other)

    def get_ngd_score(ctx, curie_a, curie_b):
        # As the package: a's row, then b's (the database is meant to be
        # symmetric, but either row may lack the other)
        if not curie_a or not curie_b or curie_a == curie_b:
            return None

        def lookup(curie, other):
            known, score = score_in_row(ctx, curie, other)
            return score if known else package_parse(ctx, curie, other)

        if not arax_tuning.enabled(REVERSE):
            return lookup(*_row_to_read(ngd, curie_a, curie_b))
        score = lookup(curie_a, curie_b)
        if score is not None:
            return score
        _count("reverse_lookups")
        started = time.perf_counter()
        try:
            score = lookup(curie_b, curie_a)
        finally:
            elapsed = time.perf_counter() - started
            _count("reverse_ms", elapsed)
            arax_tuning.add_cost(REVERSE, elapsed)
        if score is not None:
            _count("reverse_found")
        return score

    return get_ngd_score
