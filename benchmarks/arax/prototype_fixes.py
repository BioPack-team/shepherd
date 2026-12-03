"""Prototypes of four fixes to the ARAX port's hot spots, applied by monkeypatch
so the benchmark can measure them without changing ``shepherd_utils/arax``.

``apply(names)`` takes any of ``essence``, ``copy``, ``ranker``, ``ngd``; README.md
says what each one is and what it saves. They are measurements, not the final
form of the changes.
"""

import collections


def apply(names):
    import shepherd_utils.arax.ARAX_resultify as R
    import shepherd_utils.arax.ARAX_ranker as K
    import shepherd_utils.arax.Overlay.overlay_utilities as OU

    if "essence" in names:
        orig = R._get_essence_node_for_qg
        last = {}

        def essence(qg):  # loop-invariant: computed once per query graph object
            if last.get("qg") is not qg:
                last["qg"] = qg
                last["v"] = orig(qg)
            return last["v"]

        R._get_essence_node_for_qg = essence

    if "copy" in names:

        def _copy_result_graph(
            rg,
        ):  # {'nodes'|'edges': defaultdict(set) of str sets}: no deepcopy needed
            return {
                part: collections.defaultdict(set, {k: set(v) for k, v in d.items()})
                for part, d in rg.items()
            }

        R._copy_result_graph = _copy_result_graph

    if "ranker" in names:
        build = K._get_weighted_graphs_networkx_from_result_graphs
        cache = {}

        def scorer(kg_edge_id_to_edge, qg_nx, results, nx_graph_scorer):
            # the three scorers read the same per-result graphs: build them once per ranking
            if cache.get("results") is not results or cache.get("qg") is not qg_nx:
                cache.clear()
                cache.update(
                    results=results,
                    qg=qg_nx,
                    graphs=build(kg_edge_id_to_edge, qg_nx, results),
                )
            out = nx_graph_scorer(cache["graphs"])
            if nx_graph_scorer is K._score_networkx_graphs_by_frobenius_norm:
                cache.clear()
            return out

        K._score_result_graphs_by_networkx_graph_scorer = scorer

    if "ngd" in names:
        import itertools
        from shepherd_utils.arax.ARAX_resultify import ARAXResultify
        from shepherd_utils.arax.ARAX_response import ARAXResponse
        from shepherd_utils.arax.openapi_server.models.response import Response
        from shepherd_utils.arax.openapi_server.models.message import Message
        from shepherd_utils.arax.openapi_server.models.knowledge_graph import (
            KnowledgeGraph,
        )
        from shepherd_utils.arax.openapi_server.models.query_graph import QueryGraph

        memo = {}

        def get_node_pairs_to_overlay(
            subject_qnode_key, object_qnode_key, query_graph, knowledge_graph, log
        ):
            log.debug(
                f"Narrowing down {subject_qnode_key}--{object_qnode_key} node pairs to overlay"
            )
            kg_nodes_by_qg_id = OU.get_node_ids_by_qg_id(knowledge_graph)
            kg_edges_by_qg_id = OU.get_edge_ids_by_qg_id(knowledge_graph)
            # Resultify over the required (non-optional) part only: overlays' own virtual
            # qedges are optional and don't change which nodes share a result
            req_edges = {
                k: q
                for k, q in query_graph.edges.items()
                if k in kg_edges_by_qg_id and not q.option_group_id
            }
            key = (
                id(knowledge_graph),
                len(knowledge_graph.nodes),
                tuple(sorted(req_edges)),
                sum(len(kg_edges_by_qg_id[k]) for k in req_edges),
            )
            if memo.get("key") != key:
                sub_qg = QueryGraph(
                    nodes={
                        k: q
                        for k, q in query_graph.nodes.items()
                        if k in kg_nodes_by_qg_id
                    },
                    edges={
                        k: q
                        for k, q in query_graph.edges.items()
                        if k in kg_edges_by_qg_id
                    },
                )
                sub_response = ARAXResponse()
                sub_response.envelope = Response()
                sub_response.envelope.message = Message()
                sub_message = sub_response.envelope.message
                sub_message.query_graph = sub_qg
                sub_message.knowledge_graph = KnowledgeGraph(
                    nodes=knowledge_graph.nodes.copy(),
                    edges=knowledge_graph.edges.copy(),
                )
                rr = ARAXResultify().apply(sub_response, {})
                memo.clear()
                memo.update(
                    key=key,
                    kg=knowledge_graph,
                    ok=rr.status == "OK",
                    bindings=[r.node_bindings for r in sub_message.results],
                )
            if memo["ok"]:
                node_pairs = set()
                for nb in memo["bindings"]:
                    s, o = nb.get(subject_qnode_key), nb.get(object_qnode_key)
                    node_pairs.update(
                        itertools.product(
                            set(s.ids) if s else (), set(o.ids) if o else ()
                        )
                    )
                log.debug(
                    f"Identified {len(node_pairs)} node pairs to overlay (with help of resultify)"
                )
                if node_pairs:
                    return node_pairs
            log.warning(
                "Failed to narrow down node pairs to overlay; defaulting to all possible combinations"
            )
            return set(
                itertools.product(
                    kg_nodes_by_qg_id[subject_qnode_key],
                    kg_nodes_by_qg_id[object_qnode_key],
                )
            )

        OU.get_node_pairs_to_overlay = get_node_pairs_to_overlay
