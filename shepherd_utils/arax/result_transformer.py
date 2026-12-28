# Ported from RTXteam/RTX @ 9485431, code/ARAX/ARAXQuery/result_transformer.py.
# Changes from upstream:
#   - import paths / sys.path hacks only
#   - TRAPI 2.0 bindings: one NodeBinding / EdgeBinding per qnode / qedge, read and
#     rebuilt through their `ids`;
#     AuxiliaryGraph has no `attributes` in 2.0; an Analysis left with no support graphs
#     has none (2.0 forbids an empty support_graphs list)
#   - from upstream trapi2.0 (74768823, #2937): the creative_DTD support-graph attribute's source
#     is infores:arax, as for the other creative groups (was infores:arax-xdtd)
#   - from upstream trapi2.0 (b5d02852, #2904): _prune_orphan_node_bindings skips a qnode with
#     no binding (was a KeyError) and deletes a binding pruned to no ids; the NGD-inf filter
#     leaves out a qedge with no surviving edges
#   - from upstream trapi2.0 (2f78aa95): the final KG cleanup passes
#     apply_both_endpoints_rule=False, so a KG edge that no result or support graph references
#     is dropped even when both its nodes are referenced (DEC-31)
#   - from upstream master (7efb2b457): _prune_orphan_node_bindings ignores a bound edge that a KG
#     filter removed from the KG (was a KeyError)
# See docs/ARAX_PORT_BASELINE.md and shepherd_utils/arax/README.md.
import os
import sys
from collections import defaultdict

from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.ARAX_resultify import analyze_message_get_referenced_IDs

from shepherd_utils.arax.openapi_server.models.auxiliary_graph import AuxiliaryGraph
from shepherd_utils.arax.openapi_server.models.attribute import Attribute
from shepherd_utils.arax.openapi_server.models.edge import Edge
from shepherd_utils.arax.openapi_server.models.edge_binding import EdgeBinding
from shepherd_utils.arax.openapi_server.models.node_binding import NodeBinding
from shepherd_utils.arax.openapi_server.models.knowledge_graph import KnowledgeGraph


def _prune_orphan_node_bindings(node_bindings: dict, edge_bindings: dict, qnode_keys: set[str], kg_edges: dict[str, Edge]) -> None:
    """
    For each of the given qnode keys, removes node ids that are not the subject or object of any edge bound in
    edge_bindings. In TRAPI 2.0 a NodeBinding's 'ids' may not be empty, so a binding left with no ids is deleted.
    """
    node_keys_used_by_result_edges = {node_key for edge_binding in edge_bindings.values()
                                      for edge_key in edge_binding.ids
                                      if edge_key in kg_edges  # a KG filter can remove edges results still bind
                                      for node_key in (kg_edges[edge_key].subject, kg_edges[edge_key].object)}
    for qnode_key in qnode_keys:
        node_binding = node_bindings.get(qnode_key)
        if node_binding is None:
            continue
        non_orphan_node_keys = [node_key for node_key in node_binding.ids if node_key in node_keys_used_by_result_edges]
        if non_orphan_node_keys:
            node_binding.ids = non_orphan_node_keys
        else:
            del node_bindings[qnode_key]


def _support_graph_breaks_without_inf_ngd(
        aux: AuxiliaryGraph,
        kg_edges: dict[str, Edge],
        src: str,
        dst: str,
) -> bool:
    """Return True if removing every inf-NGD edge from `aux` leaves `dst`
    unreachable from `src` over the remaining edges (treated as undirected).
    Used to decide whether an inferred edge's support graph is "critically
    dependent" on inf-NGD virtual edges; if so, the inferred edge is
    excludable under the creative-mode result filter."""
    if src == dst:
        return False
    adj: dict[str, list[str]] = defaultdict(list)
    for eid in (getattr(aux, 'edges', None) or []):
        e = kg_edges.get(eid)
        if e is None:
            continue
        is_inf_ngd = False
        for attr in (getattr(e, 'attributes', None) or []):
            if getattr(attr, 'original_attribute_name', None) == 'normalized_google_distance' \
               and getattr(attr, 'value', None) == 'inf':
                is_inf_ngd = True
                break
        if is_inf_ngd:
            continue
        adj[e.subject].append(e.object)
        adj[e.object].append(e.subject)
    seen = {src}
    stack = [src]
    while stack:
        n = stack.pop()
        if n == dst:
            return False
        for m in adj[n]:
            if m not in seen:
                seen.add(m)
                stack.append(m)
    return True

class ResultTransformer:

    @staticmethod
    def transform(response: ARAXResponse):
        message = response.envelope.message
        if not message.results:
            return
        if ( #Bypassing pathfinder queries
                message.query_graph
                and hasattr(message.query_graph, "paths")
                and message.query_graph.paths
                and len(message.query_graph.paths) > 0
        ):
            return #This would need to be changed if you wanted to mix connect with other DSL commands (like overlaying NGD and the like)
        if response.data.get("xcrg_connect"):
            return  # xCRG package output is already final TRAPI with support graphs.

        if not hasattr(response, "original_query_graph") or not response.original_query_graph.nodes:
            response.error("The original QG was never saved before ARAX edited it! So we can't transform results "
                           "to TRAPI 1.4 format (i.e., support_graphs).", error_code="NoOriginalQG")
            return

        response.info("Transforming results to TRAPI 1.5 format (moving 'virtual' nodes/edges to support graphs)")

        original_qedge_keys = {qedge_key for qedge_key, qedge in response.original_query_graph.edges.items()
                               if not qedge.exclude}  # 'Exclude'/'kryptonite' edges shouldn't appear in results
        original_qnode_keys = set(response.original_query_graph.nodes)
        non_orphan_qnode_keys = {qnode_key for qedge_key in original_qedge_keys
                                 for qnode_key in {response.original_query_graph.edges[qedge_key].subject,
                                                   response.original_query_graph.edges[qedge_key].object}}
        response.debug(f"Original input QG contained qnodes {original_qnode_keys} and qedges {original_qedge_keys}")
        response.debug(f"Non-orphan qnodes in original QG are: {non_orphan_qnode_keys}")
        all_virtual_qedge_keys: set[str] = set()

        # A "creative-mode" QG has at least one inferred qedge (e.g. xDTD,
        # xCRG). The NGD-inf filter applied below only touches results from
        # creative-mode QGs; ordinary lookup-style QGs are passed through.
        inferred_qedge_keys = [qk for qk, q in response.original_query_graph.edges.items()
                               if q.knowledge_type == "inferred"]
        is_creative_qg = bool(inferred_qedge_keys)

        new_results = []

        kg = message.knowledge_graph
        kg_edges = kg.edges
        aux_graphs = message.auxiliary_graphs
        if aux_graphs is None:
            aux_graphs = {}
            message.auxiliary_graphs = aux_graphs

        for result in message.results:
            if not result.analyses:
                response.error(f"For result {result.essence}, there is no analysis support graph; "
                               "cannot transform this result")
                return
            analyses = result.analyses
            first_analysis = analyses[0]
            # First figure out which edges in this result are 'virtual' and what option groups they belong to
            edge_bindings = first_analysis.edge_bindings
            qedge_keys_in_result = set(edge_bindings)
            virtual_qedge_keys = qedge_keys_in_result.difference(original_qedge_keys)
            all_virtual_qedge_keys = all_virtual_qedge_keys.union(virtual_qedge_keys)  # Record these for log info
            virtual_edge_groups_dict: defaultdict[str | None, set[str]] = defaultdict(set)
            for virtual_qedge_key in virtual_qedge_keys:
                virtual_qedge = message.query_graph.edges[virtual_qedge_key]
                option_group_id = virtual_qedge.option_group_id
                virtual_edge_keys = set(edge_bindings[virtual_qedge_key].ids)
                virtual_edge_groups_dict[option_group_id] = \
                    virtual_edge_groups_dict[option_group_id].union(virtual_edge_keys)
                # Note: All edges not belonging to an option group are lumped together under 'None' key

            # Create a support graph for each group
            if virtual_edge_groups_dict:
                if first_analysis.support_graphs is None:
                    first_analysis.support_graphs = []
            for group_id, group_edge_keys in virtual_edge_groups_dict.items():
                group_id_str = f"_{group_id}" if group_id else ""
                ordered_edge_keys = sorted(list(group_edge_keys))
                aux_graph_id_str = ";".join(ordered_edge_keys) \
                    if len(ordered_edge_keys) < 5 \
                    else f"{len(message.auxiliary_graphs)}"
                aux_graph_key = f"aux_graph_{aux_graph_id_str}{group_id_str}"
                # Create and save the aux graph in the central location (on Message), if it doesn't yet exist
                if aux_graph_key not in message.auxiliary_graphs:
                    message.auxiliary_graphs[aux_graph_key] = AuxiliaryGraph(edges=list(group_edge_keys))

                # Refer to this aux graph from the current Result or Edge (if this is an Infer support graph)
                if group_id and group_id.startswith("creative_"):
                    # Figure out which creative tool/method we're dealing with (e.g. creative_DTD, creative_expand)
                    group_id_prefix = "_".join(group_id.split("_")[:2])

                    # Create an attribute for the support graph that we'll tack onto the treats edge for this result
                    support_graph_attribute = Attribute(attribute_type_id="biolink:support_graphs",
                                                        value=[aux_graph_key],
                                                        attribute_source="infores:arax")
                    # Find the 'treats' edge that this result is all about
                    inferred_qedge_keys = [qedge_key for qedge_key, qedge in response.original_query_graph.edges.items()
                                           if qedge.knowledge_type == "inferred"]
                    if not len(inferred_qedge_keys):
                        response.error(f"Result contains a {group_id} option group, but the query graph has no "
                                       f"inferred qedge! {result}", error_code="InvalidResult")
                        return
                    elif len(inferred_qedge_keys) > 1:
                        response.error("Query graph contains multiple 'inferred' qedges; don't know how to "
                                       "properly form support graphs!", error_code="UnsupportedQG")
                        return
                    else:
                        inferred_qedge_key = inferred_qedge_keys[0]
                        inferred_edge_keys = {edge_id for edge_id in
                                              first_analysis.edge_bindings[inferred_qedge_key].ids
                                              if group_id_prefix in edge_id}
                        # Refer to the support graph from the proper edge(s)
                        for inferred_edge_key in inferred_edge_keys:
                            inferred_edge = kg_edges[inferred_edge_key]
                            if inferred_edge.attributes:
                                existing_sg_attributes = [attribute for attribute in inferred_edge.attributes
                                                            if attribute.attribute_type_id == "biolink:support_graphs"]
                                if existing_sg_attributes:
                                    # Refer to this support graph from the first existing support graph attribute
                                    existing_sg_attribute = existing_sg_attributes[0]
                                    if aux_graph_key not in existing_sg_attribute.value:
                                        existing_sg_attribute.value.append(aux_graph_key)
                                else:
                                    inferred_edge.attributes.append(support_graph_attribute)
                            else:
                                inferred_edge.attributes = [support_graph_attribute]
                else:
                    # Tack the support graph onto the result
                    first_analysis.support_graphs.append(aux_graph_key)

            # TRAPI 2.0: no empty support_graphs (e.g. when every group went onto an inferred edge)
            if not first_analysis.support_graphs:
                first_analysis.support_graphs = None

            # Delete virtual edges (since we moved them to supporting_graphs)
            for virtual_qedge_key in virtual_qedge_keys:
                del edge_bindings[virtual_qedge_key]

            # Delete any virtual node bindings (strangely, nodes aren't allowed in AuxGraphs; only live in KG)
            node_bindings = result.node_bindings
            qnode_keys_in_result = set(node_bindings)
            virtual_qnode_keys = qnode_keys_in_result.difference(original_qnode_keys)
            for virtual_qnode_key in virtual_qnode_keys:
                del node_bindings[virtual_qnode_key]

            # Delete bindings for any subclass parent nodes that are now orphans (they'll still be in the KG)
            # (edge_bindings may not include 'optional' edges in QG)
            _prune_orphan_node_bindings(node_bindings, first_analysis.edge_bindings, non_orphan_qnode_keys, kg_edges)


            # Creative-mode-only NGD-inf filter.
            #
            # An inferred-edge binding is "excludable" when either:
            #   (a) the inferred KG edge has no `biolink:support_graphs`
            #       attribute (or the value list is empty), or
            #   (b) the inferred edge has at least one support graph and
            #       removing every inf-NGD virtual edge from that support
            #       graph leaves the inferred edge's `subject` unable to
            #       reach its `object` (i.e. the support graph is critically
            #       dependent on those inf-NGD edges).
            #
            # We tentatively drop all excludable bindings; if doing so leaves
            # any original-QG qedge with no bindings, the result no longer
            # covers the QG and is dropped entirely. Otherwise the result is
            # kept with the excludable bindings removed and any orphaned node
            # bindings pruned.
            #
            # Non-creative-mode QGs (no inferred qedge) skip this filter
            # altogether.
            if is_creative_qg:
                excludable_edge_ids: set[str] = set()
                for inferred_qedge_key in inferred_qedge_keys:
                    inferred_qedge_binding = first_analysis.edge_bindings.get(inferred_qedge_key)
                    for binding_id in (inferred_qedge_binding.ids if inferred_qedge_binding else []):
                        inferred_edge = kg_edges.get(binding_id)
                        if inferred_edge is None:
                            continue
                        sg_keys: list[str] = []
                        for attr in (inferred_edge.attributes or []):
                            if getattr(attr, 'attribute_type_id', None) == "biolink:support_graphs":
                                for v in (attr.value or []):
                                    sg_keys.append(str(v))
                        if not sg_keys:
                            # case (a): inferred edge has no support graph at all
                            excludable_edge_ids.add(binding_id)
                            continue
                        # case (b): a support graph breaks under inf-NGD removal
                        for sg_key in sg_keys:
                            aux = aux_graphs.get(sg_key)
                            if aux is None:
                                continue
                            if _support_graph_breaks_without_inf_ngd(
                                    aux, kg_edges,
                                    src=inferred_edge.subject,
                                    dst=inferred_edge.object):
                                excludable_edge_ids.add(binding_id)
                                break

                # Tentatively prune excludable bindings from every qedge (TRAPI 2.0 EdgeBinding 'ids' may not
                # be empty, so a qedge with no surviving edges is left out)
                surviving_bindings = {}
                for qk, edge_binding in first_analysis.edge_bindings.items():
                    surviving_edge_ids = [edge_id for edge_id in edge_binding.ids
                                          if edge_id not in excludable_edge_ids]
                    if surviving_edge_ids:
                        surviving_bindings[qk] = EdgeBinding(ids=surviving_edge_ids)

                # Cover check: drop the result if any original qedge has no
                # surviving binding (then it no longer answers the user's QG)
                if not all(surviving_bindings.get(qk) and surviving_bindings[qk].ids for qk in original_qedge_keys):
                    continue

                first_analysis.edge_bindings = surviving_bindings

                # Re-prune any node bindings that no surviving edge references
                _prune_orphan_node_bindings(node_bindings, surviving_bindings, non_orphan_qnode_keys, kg_edges)

                new_results.append(result)
            else:
                # Not a creative-mode QG: pass through unchanged
                new_results.append(result)

        # Report how many results were dropped by the creative-mode NGD-inf filter
        num_removed_results = len(message.results) - len(new_results)
        response.debug(f"Number of results eliminated by the creative-mode "
                       f"NGD-inf cover filter: {num_removed_results}")
        message.results = new_results
        if not message.results:
            response.warning("After creative-mode NGD-inf filtering, no results remain")

        # Update response's `total_results_count` field
        response.total_results_count = len(message.results)

        # Clean up the knowledge graph and auxiliary_graphs: with results
        # filtered (and inferred edges potentially removed from bindings),
        # some KG nodes/edges and aux graphs may now be unreferenced. Use the
        # shared resultify helper to compute the live reference closure
        # (following both `biolink:support_graphs` attributes on KG edges and
        # `Analysis.support_graphs` on results), then rebuild the KG and aux
        # graphs to contain only what is reachable. The "both-endpoints rule" is
        # turned off here: TRAPI 2.0 forbids KG edges that no result or support
        # graph references, even if both of their nodes are referenced.
        ref_nodes, ref_edges, ref_aux_graphs, _ref_results = \
            analyze_message_get_referenced_IDs(message, response, apply_both_endpoints_rule=False)
        message.knowledge_graph = KnowledgeGraph(
            {nid: n for nid, n in message.knowledge_graph.nodes.items()
             if nid in ref_nodes},
            {eid: e for eid, e in message.knowledge_graph.edges.items()
             if eid in ref_edges})
        message.auxiliary_graphs = {aid: a
                                    for aid, a in message.auxiliary_graphs.items()
                                    if aid in ref_aux_graphs}

        # Return the original query graph in the response, rather than our edited version
        response.debug("Replacing ARAX's internal edited QG with the original input QG..")
        message.query_graph = response.original_query_graph

        # Log some final stats about result transformation
        response.debug(f"Virtual qedge keys moved to support_graphs were: {all_virtual_qedge_keys}")
        response.debug(f"There are a total of {len(message.auxiliary_graphs) if message.auxiliary_graphs else 0} AuxiliaryGraphs.")
        response.info("Done transforming results to TRAPI 1.5 format (i.e., using support_graphs)")
