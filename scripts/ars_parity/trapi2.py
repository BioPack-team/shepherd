"""TRAPI 1.5 -> 2.0 translation of the ARS parity corpus.

``build_corpus.py`` authors the corpus in TRAPI 1.5 (Relay's input until it
moved to 2.0 in PR #922) and writes its 2.0 form with ``corpus_file``. The
translation is TOM's own 1.6 -> 2.0 dict transform
(``translator_tom.model_dicts.dict_up_version``, the converter the rest of
the Translator uses): bindings collapse to one ``{"ids": [...]}`` per query
node / edge, knowledge level / agent type become required top-level Edge
members (``not_provided`` when an edge had no such attribute), auxiliary
graphs lose ``attributes``, and nulls and empty optional arrays are dropped.

Hand rules on top, for what 2.0 allows but TOM's pruning removes, or what
TOM does not own:

  - ``results: []``, an empty ``knowledge_graph.edges`` and a node's /
    edge's ``attributes: []`` are kept (2.0 allows them, the ports emit
    them);
  - an empty ``query_graph`` / ``auxiliary_graphs`` is dropped from a
    response (2.0 forbids both);
  - mergeDicts cases are bare dicts, so only their ``node_bindings`` member
    is converted; decorate cases convert their ``data`` response;
  - the score / ordering cases (bare result lists exercising odd input such
    as a null score) are left as they are.

Needs translator_tom, i.e. the Shepherd venv. Reconstructed 2026-12-08: the
original never reached the repository (``scripts/`` was git-ignored), and
this version reproduces the committed 2.0 corpus byte for byte.
"""

import copy

from translator_tom import v1_6
from translator_tom.model_dicts import dict_up_version


def _restore_permitted_empties(original, translated):
    """Put back the empties 2.0 allows that TOM's pruning removed."""
    message = translated.setdefault("message", {})
    source = original.get("message") or {}
    if source.get("results") == [] and "results" not in message:
        message["results"] = []
    kg_source = source.get("knowledge_graph") or {}
    kg = message.get("knowledge_graph")
    if kg is not None:
        if kg_source.get("edges") == {} and "edges" not in kg:
            kg["edges"] = {}
        for section in ("nodes", "edges"):
            for key, element in (kg_source.get(section) or {}).items():
                target = (kg.get(section) or {}).get(key)
                if (
                    target is not None
                    and element.get("attributes") == []
                    and "attributes" not in target
                ):
                    target["attributes"] = []
    for member in ("query_graph", "auxiliary_graphs"):
        value = message.get(member)
        if value is not None and not any(
            value.values() if isinstance(value, dict) else value
        ):
            del message[member]
    return translated


def response(data):
    """A TRAPI 1.5 Response (or ``{"message": ...}`` fragment) in 2.0."""
    translated = dict_up_version(copy.deepcopy(data), v1_6.Response)
    return _restore_permitted_empties(data, translated)


def node_bindings(bindings):
    """1.5 node bindings (``{qnode: [{"id": ...}]}``) as 2.0 ``{"ids"}``."""
    return {
        qnode: {"ids": [entry["id"] for entry in entries]}
        for qnode, entries in bindings.items()
    }


def _mergedicts_side(side):
    if isinstance(side, dict) and isinstance(side.get("node_bindings"), dict):
        side = dict(side, node_bindings=node_bindings(side["node_bindings"]))
    return side


def corpus_file(name, data):
    """The 2.0 form of one corpus file."""
    if name.startswith("response_"):
        return response(data)
    if name == "decorate_cases.json":
        return [dict(case, data=response(case["data"])) for case in data]
    if name == "mergedicts_cases.json":
        return [
            dict(
                case,
                dcurrent=_mergedicts_side(case["dcurrent"]),
                dmerged=_mergedicts_side(case["dmerged"]),
            )
            for case in data
        ]
    return data
