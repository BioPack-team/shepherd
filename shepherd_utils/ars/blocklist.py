"""Blocklist-based node/edge/result removal.

Ported from NCATSTranslator/Relay @ 4d38cd2 tr_sys/tr_ars/utils.py
remove_blocked / prune_bindings, restructured to operate purely on the data
dict (the Django Message save side effects are hoisted to the ars_merge
worker; upstream too stopped saving inside remove_blocked, Relay PR #914).
The removal cascade -- nodes, their edges, aux graphs whose edges vanished,
support_graph attribute pruning (an edge losing its last support graph is
itself removed), and result/analysis/binding pruning -- follows upstream. A
result bound to a removed node is removed without its analyses being pruned
or counted.

Upstream fixed, with its move to TRAPI 2.0 (Relay PR #922), the bugs the
port used to diverge on: accumulators bound only inside the branches that
populate them (an UnboundLocalError on any response without
``auxiliary_graphs``), pathfinder ``path_bindings`` pruned for the last path
id only, and analysis ``support_graphs`` matched against removed EDGE ids.

TRAPI 2.0: bindings are one ``{"ids": [...]}`` object per query node / edge
/ path, pruned by id. Where the port still differs: no container 2.0
requires to be non-empty is left empty -- an analysis that loses its last
support graph drops ``support_graphs`` (upstream leaves ``[]``), and a
message that loses its last auxiliary graph drops ``auxiliary_graphs``
(upstream leaves ``{}``) -- and a null ``edges`` map or an aux graph
without ``edges`` is tolerated.

The bundled blocklist.json is the upstream config/blocklist.json copied
verbatim from the pinned commit.
"""

import functools
import json
import logging
import pathlib

from shepherd_utils.trapi import binding_ids

from .premerge import add_log_entry, get_safe, log_timestamp

logger = logging.getLogger(__name__)

BLOCKLIST_PATH = pathlib.Path(__file__).resolve().parent / "blocklist.json"


@functools.lru_cache(maxsize=1)
def load_blocklist() -> dict:
    with open(BLOCKLIST_PATH) as f:
        return json.load(f)


class _IdSet:
    """Membership in a list of ids at set speed: ``x in`` answers exactly
    as ``x in the_list`` would (an unhashable ``x`` equals no id)."""

    __slots__ = ("_ids",)

    def __init__(self, ids):
        self._ids = set(ids)

    def __contains__(self, value):
        try:
            return value in self._ids
        except TypeError:
            return False


def _nothing_to_cascade(aux_graphs, results) -> bool:
    """With no blocked node in the message, whether the removal cascade
    would change nothing either -- so its walks over every edge, aux graph
    and analysis can be skipped.

    With no node removed, no edge is, and the cascade still acts on only
    two shapes: an aux graph whose ``edges`` is ``[]`` (all zero of its
    edges "were removed", so it goes, and what referenced it), and a result
    whose ``analyses`` is ``[]`` (it is removed). Neither is valid TRAPI 2.0
    (minItems 1), so a validated message never has them; when one is
    present the full pass runs as before."""
    for aux_graph in (aux_graphs or {}).values():
        if isinstance(aux_graph, dict) and aux_graph.get("edges") == []:
            return False
    for result in results or ():
        if isinstance(result, dict) and result.get("analyses") == []:
            return False
    return True


def remove_blocked(data, blocklist=None, mesg_id=""):
    """Mutates ``data`` in place; returns (mesg_id, removed_nodes,
    results_to_remove) exactly like the upstream report tuple."""
    try:
        if blocklist is None:
            blocklist = load_blocklist()
        results = get_safe(data, "message", "results")
        nodes = get_safe(data, "message", "knowledge_graph", "nodes")
        edges = get_safe(data, "message", "knowledge_graph", "edges")
        aux_graphs = get_safe(data, "message", "auxiliary_graphs")
        analyses_count = 0
        removed_nodes = []
        # Bound up front: upstream declared these inside the branches that
        # populate them and then read them unconditionally, so a response
        # with no knowledge graph -- or, far more common, one with no
        # auxiliary_graphs -- died on an UnboundLocalError.
        nodes_to_remove = []
        edges_to_remove = []
        aux_graphs_to_remove = []
        results_to_remove = []
        if nodes:
            nodes_to_remove = list(set(blocklist.keys()) & set(nodes.keys()))
            for node in nodes_to_remove:
                removed_nodes.append(nodes[node])
                del nodes[node]
            blocked = _IdSet(nodes_to_remove)

            if not nodes_to_remove and _nothing_to_cascade(aux_graphs, results):
                # Nothing is blocked (the common case, and the merge runs
                # this over the whole merged message on every fold): skip
                # the walks, which would find nothing to remove.
                pass
            else:
                (
                    edges_to_remove,
                    aux_graphs_to_remove,
                    results_to_remove,
                    analyses_count,
                ) = _cascade(nodes_to_remove, blocked, edges, aux_graphs, results)

            # Message.auxiliary_graphs has minProperties 1 in TRAPI 2.0
            if aux_graphs is not None and not aux_graphs:
                del data["message"]["auxiliary_graphs"]

        list_of_names = []
        for node in removed_nodes:
            if "name" in node.keys():
                list_of_names.append(node["name"])

        add_log_entry(
            data,
            [
                "Removed the following bad nodes: " + str(list_of_names),
                log_timestamp(),
                "DEBUG",
            ],
        )

        log_json = {
            "nodes": len(nodes_to_remove),
            "edges": len(edges_to_remove),
            "results": len(results_to_remove),
            "auxiliary_graphs": len(aux_graphs_to_remove),
            "analyses": analyses_count,
        }
        add_log_entry(
            data,
            [
                "Removed the following counts: " + str(log_json),
                log_timestamp(),
                "DEBUG",
            ],
        )

        return (str(mesg_id), removed_nodes, results_to_remove)
    except Exception as e:
        logger.error(f"Problem with removing results from block list: {e}")
        raise e


def _cascade(nodes_to_remove, blocked, edges, aux_graphs, results):
    """remove_blocked's removal cascade, in place: the blocked nodes' edges,
    the aux graphs those emptied, support-graph attributes (an edge losing
    its last support graph goes too), then results / analyses / bindings.
    Returns (edges_to_remove, aux_graphs_to_remove, results_to_remove,
    analyses_count).

    The id lists are checked through ``_IdSet`` mirrors, so each lookup is
    a set probe rather than a scan of the list (same answers)."""
    edges_to_remove = []
    aux_graphs_to_remove = []
    results_to_remove = []
    analyses_count = 0
    if edges:
        for edge_id, edge in edges.items():
            if edge.get("subject") in blocked or edge.get("object") in blocked:
                edges_to_remove.append(edge_id)
    removed_edges = _IdSet(edges_to_remove)

    if aux_graphs:
        for aux_id, aux_graph in aux_graphs.items():
            aux_edges = get_safe(aux_graph, "edges")
            if aux_edges is None:
                continue
            overlap = list(set(aux_edges) & set(edges_to_remove))
            if len(overlap) == len(aux_edges):
                aux_graphs_to_remove.append(aux_id)
            for edge_id in overlap:
                aux_edges.remove(edge_id)
        for aux_id in aux_graphs_to_remove:
            del aux_graphs[aux_id]

        # an edge whose last support graph just vanished goes too
        removed_aux = set(aux_graphs_to_remove)
        for edge_id, edge in (edges or {}).items():
            attributes = get_safe(edge, "attributes")
            if attributes is None:
                continue
            for attribute in attributes:
                if attribute.get("attribute_type_id") != "biolink:support_graphs":
                    continue
                value = attribute.get("value")
                if not isinstance(value, list):
                    continue
                overlap = list(set(value) & removed_aux)
                if not overlap:
                    continue
                for graph in overlap:
                    value.remove(graph)
                if not value and edge_id not in removed_edges:
                    edges_to_remove.append(edge_id)
                    removed_edges = _IdSet(edges_to_remove)
    for edge_id in edges_to_remove:
        del edges[edge_id]
    removed_aux_ids = _IdSet(aux_graphs_to_remove)

    if results is not None:
        for result in results:
            node_bindings = get_safe(result, "node_bindings")
            if node_bindings is not None and any(
                i in blocked for nb in node_bindings.values() for i in binding_ids(nb)
            ):
                # The result goes; as upstream since Relay PR #922, its
                # analyses are neither pruned nor counted.
                results_to_remove.append(result)
                continue

            analyses = get_safe(result, "analyses")
            if analyses is not None:
                analyses_to_remove = []
                for analysis in analyses:
                    # TRAPI 2.0: one {"ids": [...]} binding per qedge / qpath.
                    # Removed ids are pruned; a binding left with no ids
                    # (minItems 1) takes its analysis with it -- upstream's
                    # rule, which removed the analysis when its only binding
                    # went and pruned otherwise.
                    for bindings_key, removed_ids in (
                        ("edge_bindings", removed_edges),
                        # pathfinder path bindings, pruned per path id
                        ("path_bindings", removed_aux_ids),
                    ):
                        bindings = get_safe(analysis, bindings_key)
                        if not bindings:
                            continue
                        for binding in bindings.values():
                            ids = binding_ids(binding)
                            kept = [i for i in ids if i not in removed_ids]
                            if len(kept) == len(ids):
                                continue
                            if kept:
                                binding["ids"] = kept
                            elif analysis not in analyses_to_remove:
                                analyses_to_remove.append(analysis)

                    # analysis-level support_graphs are AUX GRAPH ids
                    support_graphs = get_safe(analysis, "support_graphs")
                    if support_graphs:
                        for sg in [
                            sg for sg in support_graphs if sg in removed_aux_ids
                        ]:
                            support_graphs.remove(sg)
                        if not support_graphs:
                            # minItems 1 in TRAPI 2.0
                            del analysis["support_graphs"]
                for analysis in analyses_to_remove:
                    analyses_count += 1
                    analyses.remove(analysis)
                if len(analyses) == 0 and result not in results_to_remove:
                    results_to_remove.append(result)
        for result in results_to_remove:
            results.remove(result)
    return edges_to_remove, aux_graphs_to_remove, results_to_remove, analyses_count
