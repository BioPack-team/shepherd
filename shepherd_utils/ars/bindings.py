"""Read query bindings and identify results by them.

Ported from NCATSTranslator/Relay @ 4d38cd2 tr_sys/tr_ars/bindings.py
(Relay PR #922, upstream's move to TRAPI 2.0). Both binding shapes are
read: TRAPI 2.0's ``{"ids": [...]}`` object and 1.x's list of
``{"id": ...}`` objects.

``result_key`` is what the merge matches two results on (``getResultMap``)
and what the ranker fusion matches a merged result to each ranker's answer
on: the set of ids bound to each query node, per query node. A result with
a binding that names no usable id has no key; such a result is never
combined with another one, and the fusion never matches it.
"""


def binding_ids(binding):
    """The ids one query node's (or edge's, or path's) binding names, as a
    list (2.0) or tuple (1.x), or ``()`` when it names none. A 1.x entry
    without an ``id`` yields None in its place, which ``result_key``
    rejects."""
    if isinstance(binding, dict):
        ids = binding.get("ids")
        return ids if isinstance(ids, list) else ()
    if isinstance(binding, list):
        return tuple(
            entry.get("id") if isinstance(entry, dict) else None for entry in binding
        )
    return ()


def result_key(result):
    """Identify a result by the IDs assigned to each query node, or None."""
    node_bindings = result.get("node_bindings")
    if not isinstance(node_bindings, dict) or not node_bindings:
        return None

    key = []
    for query_node, binding in sorted(node_bindings.items()):
        ids = binding_ids(binding)
        if not ids or any(
            not isinstance(identifier, str) or not identifier for identifier in ids
        ):
            return None
        key.append((query_node, frozenset(ids)))
    return tuple(key)
