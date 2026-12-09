"""Prototype fixes for xCRG's hot spots, as monkeypatches on catrax-xcrg
1.0.1.dev2, so each can be timed alone and the answer compared with the
package's own (xcrg_bench.py --fixes ... --digest). None changes the answer.

- filter: filtering a Retriever answer deep-copied the whole message to drop
  some results. A shallow copy with the new result list is the same message.
- merge:  merging the answers deep-copied every node and edge, twice (the TF
  batches, then those with the direct answer). The merged KG is only read, so
  it can hold the same objects.
- copy:   building the final KG deep-copied every supporting edge each time a
  result referenced it. Only the edge's attribute list is replaced afterwards,
  so a shallow copy is enough.
- ngd:    the NGD score of (chemical, gene) parsed the chemical's whole
  adjacency list into a dict of floats to read one entry. Most lists don't
  name the gene at all, and when one does the score sits right after the
  name: both are read from the row's text. Anything unexpected in the row
  falls back to the package's own parse.
- bindings: grouping results deep-copied each edge binding it only reads.
"""

import copy
import math
import re

from xcrg import ngd, ranking, retriever, runner, trapi


def _filter(original_name):
    original = getattr(retriever, original_name)

    def filtered(ctx, response):
        real_deepcopy = retriever.deepcopy
        retriever.deepcopy = copy.copy
        try:
            return original(ctx, response)
        finally:
            retriever.deepcopy = real_deepcopy

    return filtered


def fix_filter():
    for name in ("_filter_inferred_response", "_filter_direct_response"):
        setattr(retriever, name, _filter(name))


def fix_merge():
    def merge(merged, incoming):
        for key, item in incoming.items():
            existing = merged.get(key)
            if existing is None or runner.metadata_weight(
                item
            ) > runner.metadata_weight(existing):
                merged[key] = item

    runner.merge_retriever_nodes = merge
    runner.merge_retriever_edges = merge


def fix_copy():
    original = runner.copy_retriever_edge_and_nodes

    def copy_edge(edge_id, retriever_edges, *args, **kwargs):
        # The one deepcopy in this function is of the edge; trim/remove then
        # replace edge.attributes on the copy (never an attribute in place)
        real_deepcopy = runner.deepcopy
        runner.deepcopy = copy.copy
        try:
            return original(edge_id, retriever_edges, *args, **kwargs)
        finally:
            runner.deepcopy = real_deepcopy

    # It recurses (edge -> support graph -> edges) through the module global
    def outer(edge_id, retriever_edges, *args, **kwargs):
        if runner.deepcopy is copy.copy:
            return original(edge_id, retriever_edges, *args, **kwargs)
        return copy_edge(edge_id, retriever_edges, *args, **kwargs)

    runner.copy_retriever_edge_and_nodes = outer
    # ...but a copied auxiliary graph and a trimmed attribute are still deep
    # copies in the package; under the patch they are shallow ones. Both are
    # then given a new .edges / .value, never changed in place.


def fix_ngd():
    original_score = ngd.get_ngd_score
    NUMBER = r"-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?"

    def score_in_row(ctx, curie, other):
        """``curie``'s NGD to ``other``, read from the row's text: (True,
        score or None), or (False, None) when the package has to parse it."""
        if curie in ngd._NGD_NEIGHBOR_CACHE:
            return True, ngd._NGD_NEIGHBOR_CACHE[curie].get(other)
        if not other.isascii() or '"' in other or "\\" in other:
            return False, None
        connection = ngd.get_ngd_connection(ctx.ngd_db_file, ctx.reporter)
        if connection is None:
            return False, None
        try:
            row = connection.execute(
                "SELECT ngd FROM curie_ngd WHERE curie = ?", (curie,)
            ).fetchone()
        except Exception:
            return False, None
        if row is None:
            return True, None
        text = row[0]
        named = text.count(f'"{other}"')
        if not named:
            return True, None
        # ["<neighbor>", <score>, ...] in either JSON spacing
        scores = re.findall(
            r'\[\s*"%s"\s*,\s*(%s)\s*[,\]]' % (re.escape(other), NUMBER), text
        )
        if len(scores) != named:
            return False, None  # named, but not in the layout expected
        found = None
        for value in map(float, scores):
            # The package keeps the last valid entry for a neighbor
            if math.isfinite(value) and value > 0.0:
                found = value
        return True, found

    def get_ngd_score(ctx, curie_a, curie_b):
        if not curie_a or not curie_b or curie_a == curie_b:
            return None
        known, score = score_in_row(ctx, curie_a, curie_b)
        if not known:
            return original_score(ctx, curie_a, curie_b)
        if score is not None:
            return score
        # the reverse row is the pinned node's: parsed once, kept in the
        # package's cache
        reverse = ngd.get_ngd_neighbors(ctx.ngd_db_file, ctx.reporter, curie_b)
        if reverse:
            return reverse.get(curie_a)
        return None

    ngd.get_ngd_score = get_ngd_score
    ranking.get_ngd_score = get_ngd_score


def fix_bindings():
    original = trapi.get_edge_bindings

    def get_edge_bindings(result, qedge_id):
        # the copies are only read
        real_deepcopy = trapi.deepcopy
        trapi.deepcopy = copy.copy
        try:
            return original(result, qedge_id)
        finally:
            trapi.deepcopy = real_deepcopy

    trapi.get_edge_bindings = get_edge_bindings


FIXES = {
    "filter": fix_filter,
    "merge": fix_merge,
    "copy": fix_copy,
    "ngd": fix_ngd,
    "bindings": fix_bindings,
}


def apply(names):
    for name in names:
        FIXES[name]()
