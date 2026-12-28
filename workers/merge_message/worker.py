"""Merge two TRAPI messages together."""

import asyncio
import gc
import logging
import os
import time
import traceback
import uuid
from collections import defaultdict
from concurrent.futures.process import BrokenProcessPool
from itertools import combinations
from typing import Any, Optional, Union

import orjson
import zstandard

from shepherd_utils.broker import (
    add_task,
    mark_task_as_complete,
    refresh_lock,
    remove_lock,
    try_lock,
)
from shepherd_utils.config import settings
from shepherd_utils.cpu import resolve_pool_workers
from shepherd_utils.db import (
    ResponseSealedError,
    bump_merge_crashes,
    clear_merge_crashes,
    clear_ready_callback,
    get_existing_callback_ids,
    get_merge_crashes,
    delete_messages,
    get_message_sync,
    get_ready_callbacks,
    get_response_size,
    get_response_sizes,
    is_response_sealed,
    message_exists,
    remove_callback_id,
    save_logs,
    save_response_sync,
)
from shepherd_utils.logger import (
    LOG_LEVELS,
    QueryLogger,
    get_query_handler,
    get_worker_logger,
    resolve_log_level,
)
from shepherd_utils.otel import setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager, prewarm
from shepherd_utils.response_limit import (
    fail_response_too_large,
    get_too_large_reason,
)
from shepherd_utils.shared import (
    run_poll_loop,
    filter_kgraph_orphans,
    merge_kgraph,
    on_graceful_shutdown,
)
from shepherd_utils.trapi import (
    add_binding_ids,
    binding_ids,
    edge_binding_ids,
    make_binding,
    node_binding_ids,
    qedge_qualifier_sets,
    query_log_level,
    summarize_query_graph,
)

# Queue name
STREAM = "merge_message"
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
# In-flight wake tasks per pool child. Enough that one child's next pass is
# queued while its current one runs, and lock losers can ack without waiting
# behind merges; few enough that, with several replicas, one pod doesn't pull
# backlog it can't start on while another pod sits idle.
TASKS_PER_POOL_CHILD = 2
# Task field carrying how many times this wake task's merge has failed in a
# row. See _reenqueue_wake_task.
MERGE_ATTEMPT_FIELD = "merge_attempt"
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)


def get_edgeset(result):
    """Given a result, return a frozenset of any knowledge edges in it"""
    edgeset = set()
    for analysis in result.get("analyses") or []:
        edgeset.update(edge_binding_ids(analysis))
    return frozenset(edgeset)


def create_aux_graph(analysis):
    """Given an analysis, create an auxiliary graph.
    Look through the analysis edge bindings, get all the knowledge edges, and put them in an aux graph.
    Give it a random uuid as an id."""
    aux_graph_id = str(uuid.uuid4())
    aux_graph = {"edges": edge_binding_ids(analysis)}
    return aux_graph_id, aux_graph


def _inferred_edge(target, result_message, aux_graph_ids, answer):
    """The knowledge edge Shepherd infers for ``answer``: the original query
    edge's statement, supported by ``aux_graph_ids``."""
    # Find the subject, object, and predicate of the original query
    query_graph = result_message["message"]["query_graph"]
    # get the first key and value from the edges
    qedge_id, qedge = next(iter(query_graph["edges"].items()))
    # For the nodes, if there is an id, then use it in the knowledge edge. If there is not, then use the answer
    qnode_subject_id = qedge["subject"]
    qnode_object_id = qedge["object"]
    if (
        "ids" in query_graph["nodes"][qnode_subject_id]
        and query_graph["nodes"][qnode_subject_id]["ids"] is not None
    ):
        qnode_subject = query_graph["nodes"][qnode_subject_id]["ids"][0]
        qnode_object = answer
    else:
        qnode_subject = answer
        qnode_object = query_graph["nodes"][qnode_object_id]["ids"][0]
    predicate = qedge["predicates"][0]
    # TRAPI 2.0: the queried qualifiers are a list of {type_id: value}
    # mappings under ``constraints.qualifiers``; the inferred edge asserts the
    # first set, as a KG edge's ``[{qualifier_type_id, qualifier_value}]``.
    qualifier_sets = qedge_qualifier_sets(qedge)
    qualifiers = qualifier_sets[0] if qualifier_sets else None
    source = f"infores:shepherd-{target}"
    new_edge = {
        "subject": qnode_subject,
        "object": qnode_object,
        "predicate": predicate,
        # Shepherd inferred this edge from the support graphs, so it is a
        # prediction made by a computational model.
        "knowledge_level": "prediction",
        "agent_type": "computational_model",
        "attributes": [
            {"attribute_type_id": "biolink:support_graphs", "value": aux_graph_ids},
        ],
        # Shepherd is the primary ks because shepherd inferred the existence of this edge.
        "sources": [
            {
                "resource_id": source,
                "resource_role": "primary_knowledge_source",
            }
        ],
    }
    if qualifiers:
        new_edge["qualifiers"] = qualifiers
    return new_edge


def add_knowledge_edge(target, result_message, aux_graph_ids, answer):
    """Create a new knowledge edge in the result message, with the aux graph ids as support."""
    new_edge_id = str(uuid.uuid4())
    result_message["message"]["knowledge_graph"]["edges"][new_edge_id] = _inferred_edge(
        target, result_message, aux_graph_ids, answer
    )
    return new_edge_id


def _statement(edge) -> tuple:
    """What an edge asserts: subject, predicate, object and qualifiers."""
    return (
        edge.get("subject"),
        edge.get("predicate"),
        edge.get("object"),
        orjson.dumps(edge.get("qualifiers") or [], option=orjson.OPT_SORT_KEYS),
    )


def _support_attribute(edge) -> Optional[dict]:
    for attribute in edge.get("attributes") or []:
        if attribute.get("attribute_type_id") == "biolink:support_graphs":
            return attribute
    return None


def _earlier_inferred_edges(target, result_message, lookup_results) -> dict:
    """The edges Shepherd already inferred for this answer in an earlier fold,
    by the statement they make.

    They are bound in the accumulated result for the answer, which reaches
    ``merge_answer`` among the ``lookup`` results. Reusing one -- rather than
    minting another edge with the same statement on every fold -- is what
    makes the merged answer the same however its rule callbacks happened to
    be batched, as in ARAGORN's reference merge, which folds them all at once
    (#218, C4-5).
    """
    kg_edges = result_message["message"]["knowledge_graph"]["edges"]
    source = f"infores:shepherd-{target}"
    found = {}
    for result in lookup_results:
        for analysis in result.get("analyses") or []:
            for edge_id in edge_binding_ids(analysis):
                edge = kg_edges.get(edge_id)
                if edge is None or _support_attribute(edge) is None:
                    continue
                if not any(
                    s.get("resource_id") == source
                    and s.get("resource_role") == "primary_knowledge_source"
                    for s in edge.get("sources") or []
                ):
                    continue
                found.setdefault(_statement(edge), edge_id)
    return found


def merge_answer(target, result_message, answer, results, qnode_ids):
    """Given a set of results and the node identifiers of the original qgraph,
    create a single message.
    result_message has to contain the original query graph
    The original qgraph is a creative mode query, which has been expanded into a set of
    rules and run as straight queries using either strider or robokopkg.
    results contains both the lookup results and the creative results, separated out by keys
    Each result coming in is now structured like this:
    result
        node_bindings: Binding to the rule qnodes. includes bindings to original qnode ids
        analysis:
            edge_bindings: Binding to the rule edges.
    To merge the answer, we need to
    0) Filter out any creative results that exactly replicate a lookup result
    1) create node bindings for the original creative qnodes
    2) convert the analysis of each input result into an auxiliary graph
    3) Create a knowledge edge corresponding to the original creative query edge
    4) add the aux graphs as support for this knowledge edge
    5) create an analysis with an edge binding from the original creative query edge to the new knowledge edge
    6) add any lookup edges to the analysis directly
    """
    # 0. Filter out any creative results that exactly replicate a lookup result
    # How does this happen?   Suppose it's an inferred treats.  Lookup will find a direct treats
    # But a rule that ameliorates implies treats will also return a direct treats because treats
    # is a subprop of ameliorates. We assert that the two answers are the same if the set of their
    # kgraph edges are the same.
    # There are also cases where subpredicates in rules can lead to the same answer.  So here we
    # also unify that.   If we decide to pass rules along with the answers, we'll have to be a bit
    # more careful.
    kg_edges = result_message["message"]["knowledge_graph"]["edges"]
    # Everything in steps 0 and 3 serves new rule results. An answer this
    # pass brought none for -- most of them, once a query's results have
    # accumulated over several passes -- skips it: otherwise every pass
    # rebuilt each answer's support sets just to compare nothing against them.
    earlier: dict = {}
    if results["creative"]:
        lookup_edgesets = [get_edgeset(result) for result in results["lookup"]]
        earlier = _earlier_inferred_edges(target, result_message, results["lookup"])
        aux_graphs = result_message["message"].get("auxiliary_graphs") or {}
        # A rule result an earlier fold already turned into support for this
        # answer is a repeat, as it would be within one fold.
        creative_edgesets = {
            frozenset((aux_graphs.get(aux_id) or {}).get("edges") or [])
            for edge_id in earlier.values()
            for aux_id in _support_attribute(kg_edges[edge_id]).get("value") or []
        }
        creative_results = []
        for result in results["creative"]:
            creative_edges = get_edgeset(result)
            if creative_edges in lookup_edgesets:
                continue
            elif creative_edges in creative_edgesets:
                continue
            else:
                creative_edgesets.add(creative_edges)
                creative_results.append(result)
        results["creative"] = creative_results
    # 1. Create node bindings for the original creative qnodes and lookup qnodes
    mergedresult = {"node_bindings": {}}
    for q in qnode_ids:
        ids = []
        for result in results["creative"] + results["lookup"]:
            ids.extend(node_binding_ids(result, q))
        if ids:
            mergedresult["node_bindings"][q] = make_binding(ids)

    # 2. convert the analysis of each input result into an auxiliary graph
    aux_graph_ids = []
    for result in results["creative"]:
        for analysis in result.get("analyses") or []:
            aux_graph_id, aux_graph = create_aux_graph(analysis)
            if not aux_graph["edges"]:
                continue
            result_message["message"].setdefault("auxiliary_graphs", {})
            if result_message["message"]["auxiliary_graphs"] is None:
                result_message["message"]["auxiliary_graphs"] = {}
            result_message["message"]["auxiliary_graphs"][aux_graph_id] = aux_graph
            aux_graph_ids.append(aux_graph_id)

    # 3. Create a knowledge edge corresponding to the original creative query edge
    # 4. and add the aux graphs as support for this knowledge edge
    knowledge_edge_ids = []
    if len(aux_graph_ids) > 0:
        # only do this if there are creative results.  There could just be a lookup
        for nid in answer:
            statement = _statement(
                _inferred_edge(target, result_message, aux_graph_ids, nid)
            )
            existing_id = earlier.get(statement)
            if existing_id is not None:
                # Already inferred in an earlier fold (and bound through the
                # lookup results below): add the new support to it.
                support = _support_attribute(kg_edges[existing_id])
                support["value"] = list(support.get("value") or []) + aux_graph_ids
                continue
            knowledge_edge_id = add_knowledge_edge(
                target, result_message, aux_graph_ids, nid
            )
            knowledge_edge_ids.append(knowledge_edge_id)

    # 5. create an analysis with an edge binding from the original creative query edge to the new knowledge edge
    qedge_id = list(result_message["message"]["query_graph"]["edges"].keys())[0]
    edge_bindings = {}
    if knowledge_edge_ids:
        add_binding_ids(edge_bindings, qedge_id, knowledge_edge_ids)

    # 6. add any lookup edges to the analysis directly
    for result in results["lookup"]:
        for lookup_analysis in result.get("analyses") or []:
            for qedge, binding in (lookup_analysis.get("edge_bindings") or {}).items():
                add_binding_ids(edge_bindings, qedge, binding_ids(binding))

    # TRAPI 2.0: an Analysis must bind something, and Result.analyses may be
    # absent but not empty.
    if edge_bindings:
        mergedresult["analyses"] = [
            {
                "resource_id": f"infores:shepherd-{target}",
                "edge_bindings": edge_bindings,
            }
        ]

    # result_message["message"]["results"].append(mergedresult)
    return mergedresult


def _normalize_query(query):
    """Build a normalized copy of a query graph for equivalence comparison.

    Returns shallow-copied node/edge dicts so we never mutate the caller's
    data; avoids the full ``copy.deepcopy`` the previous implementation paid
    on every call.
    """
    nq_nodes = {}
    for nid, node in query["nodes"].items():
        n = dict(node)
        if n.get("is_set") is False:
            n.pop("is_set", None)
        si = n.get("set_interpretation")
        if si == "BATCH" or si is None:
            n.pop("set_interpretation", None)
        if "constraints" in n and len(n["constraints"]) == 0:
            del n["constraints"]
        if "member_ids" in n and len(n["member_ids"]) == 0:
            del n["member_ids"]
        if n.get("ids") is None:
            n.pop("ids", None)
        if n.get("categories") is None:
            n.pop("categories", None)
        nq_nodes[nid] = n

    nq_edges = {}
    for eid, edge in (query.get("edges") or {}).items():
        e = dict(edge)
        # TRAPI 2.0's constraints object: an empty or null member is the same
        # as an absent one, and so is a constraints object with nothing left.
        constraints = e.get("constraints")
        if isinstance(constraints, dict):
            constraints = {k: v for k, v in constraints.items() if v}
            if constraints:
                e["constraints"] = constraints
            else:
                del e["constraints"]
        elif constraints is None:
            e.pop("constraints", None)
        e.pop("knowledge_type", None)
        preds = e.get("predicates")
        if preds and any(p == "biolink:treats" for p in preds):
            e["predicates"] = [
                (
                    "biolink:treats_or_applied_or_studied_to_treat"
                    if p == "biolink:treats"
                    else p
                )
                for p in preds
            ]
        nq_edges[eid] = e

    return {"nodes": nq_nodes, "edges": nq_edges}


def queries_equivalent(query1, query2):
    """Compare 2 query graphs.  The nuisance is that there is flexiblity in e.g. whether there is a qualifier constraint
    as none or it's not in there or its an empty list.  And similar for is_set and is_set is False.
    """
    return _normalize_query(query1) == _normalize_query(query2)


def group_results_by_qnode(merge_qnode, result_message, lookup_results):
    """merge_qnode is the qnode_id of the node that we want to group by
    result_message is the response message, and its results element  contains all of the creative mode results
    lookup_results is just a results element from the lookup mode query.
    """
    original_results = result_message["message"].get("results", [])
    # group results
    grouped_results = defaultdict(lambda: {"creative": [], "lookup": []})
    # Group results by the merge_qnode
    for result_set, result_key in [
        (original_results, "creative"),
        (lookup_results, "lookup"),
    ]:
        for result in result_set:
            bound = frozenset(node_binding_ids(result, merge_qnode))
            grouped_results[bound][result_key].append(result)
    return grouped_results


def merge_results_by_node(target, result_message, merge_qnode, lookup_results):
    """This assumes a single result message, with a single merged KG.  The goal is to take all results that share a
    binding for merge_qnode and combine them into a single result.
    Assumes that the results are not scored."""
    grouped_results = group_results_by_qnode(
        merge_qnode, result_message, lookup_results
    )
    original_qnodes = result_message["message"]["query_graph"]["nodes"].keys()
    new_results = []
    for r in grouped_results:
        new_result = merge_answer(
            target, result_message, r, grouped_results[r], original_qnodes
        )
        new_results.append(new_result)
    result_message["message"]["results"] = new_results
    return result_message


def get_answer_node(query_graph: dict[str, Any]) -> Union[str, None]:
    """From the original query graph, get the answer node id."""
    answer_node = None
    qnodes = query_graph.get("nodes", {})
    for qnode_id, qnode in qnodes.items():
        if qnode.get("ids") is None:
            if answer_node is not None:
                # if there are multiple unpinned nodes
                return None
            answer_node = qnode_id
    return answer_node


def has_unique_nodes(result):
    """Given a result, return True if all nodes are unique, False otherwise"""
    seen = set()
    for binding in result["node_bindings"].values():
        knode_ids = frozenset(binding_ids(binding))
        if knode_ids in seen:
            return False
        seen.add(knode_ids)
    return True


def filter_repeated_nodes(response, logger: logging.Logger):
    """We have some rules that include e.g. 2 chemicals.
    We don't want responses in which those two are the same.
    If you have A-B-A-C then what shows up in the ui is B-A-C which makes no sense.
    """
    original_result_count = len(response["message"].get("results", []))
    if original_result_count == 0:
        return
    results = list(
        filter(lambda x: has_unique_nodes(x), response["message"]["results"])
    )
    response["message"]["results"] = results
    if len(results) != original_result_count:
        filter_kgraph_orphans(response, logger)


def get_promiscuous_qnodes(response):
    """We have some rules like A<-treats-B-part_of->C<-part_of-D.  Figure out if this
    qgraph is like that and return C if it is"""
    qgraph = response["message"]["query_graph"]
    if len(qgraph["edges"]) < 3:
        return []
    # for this to be a problem, we need 2 edges that share a subject or an object,
    # and have the same predicates and qualifiers.
    subjects = defaultdict(list)
    objects = defaultdict(list)
    for qedge_id, qedge in qgraph["edges"].items():
        subjects[qedge["subject"]].append(qedge_id)
        objects[qedge["object"]].append(qedge_id)
    center_nodes = []
    for nodelist in (subjects, objects):
        for node, edges in nodelist.items():
            if len(edges) < 2:
                continue
            for eid1, eid2 in combinations(edges, 2):
                e1 = qgraph["edges"][eid1]
                e2 = qgraph["edges"][eid2]
                if e1.get("predicates") == e2.get("predicates"):
                    # Same qualifier constraints too (TRAPI 2.0 keeps them in
                    # the QEdge's ``constraints`` object).
                    if (e1.get("constraints") or {}).get("qualifiers") == (
                        e2.get("constraints") or {}
                    ).get("qualifiers"):
                        center_nodes.append(node)
    return center_nodes


def remove_promiscuous_knode_results(MAX_C, qnode, response):
    """Given a response and a qnode, look at all the results and count how many of the
    results have the same knode bound to that qnode.
    If that number is greater than MAX_C, remove those results."""
    still_going = True
    # This is written as a loop with the idea that once we've removed one
    # promiscuous node, it might require recalculating everything since the results
    # change. In retrospect, that might not be true because we are specifiying the
    # qnode. I'm still think it's possible (but perhaps unlikely) if there are
    # multiple knodes bound to the same qnode.
    while still_going:
        still_going = False
        # How many distinct results have the same bozo in this spot?
        prom_counter = defaultdict(list)
        for result_i, result in enumerate(response["message"]["results"]):
            for knode in node_binding_ids(result, qnode):
                prom_counter[knode].append(result_i)
        # now figure out the most common knode
        max_knode = None
        max_count = 0
        for knode, mapped_result_indices in prom_counter.items():
            if len(mapped_result_indices) > max_count:
                max_knode = knode
                max_count = len(mapped_result_indices)
        # Now remove all the results with that knode (if it occurs in more than
        # MAX_C results)
        if max_count > MAX_C:
            still_going = True
            # Rebuild the list without those results: deleting them one index
            # at a time shifted the rest of the list on every delete (#218).
            drop = set(prom_counter[max_knode])
            response["message"]["results"] = [
                result
                for result_i, result in enumerate(response["message"]["results"])
                if result_i not in drop
            ]


def filter_promiscuous_results(response, logger: logging.Logger):
    """We have some rules like A<-treats-B-part_of->C<-part_of-D.
    This is saying B treats A, and D is like B (because they are both part of C).
    This isn't the worst rule in the world, we find it statistically useful.  But,
    there are Cs that contain lllllooooootttttssss of stuff, and it creates a lot of
    bad results. Not only are they bad, but they are basically the same in terms of
    score, so we create a lot of ties. We are taking some approaches to fixing this
    in ranking, but really the results are just terrible, let's get rid of them,
    but distinguish cases where the rule is doing something interesting from when
    it is not. And note that "part_of" is not the only rule that follows this
    similarity-style pattern.   The difference is basically how many times C occurs.
    What we'd really like to do is not use promiscuous nodes in the C spot (or other
    places really).  But we don't have a promiscuity score for the nodes, and can't
    really get one.
    """
    # First, we need to know if we have too many results, and if it's the right
    # kind of query
    MAX_C = 10
    if len(response["message"]["results"]) < MAX_C:
        return
    prom_qnodes = get_promiscuous_qnodes(response)
    # This is a dictionary from bound knodes to the index of their result
    # There should only be one such node
    for qnode in prom_qnodes:
        # It's possible that there are multiple knodes that could be filtered.  But
        # when we filter out the first one then the indices of the rest will change.
        # So we need to do this one at a time.
        remove_promiscuous_knode_results(MAX_C, qnode, response)


def merge_messages(
    target: str,
    original_query_graph: dict[str, Any],
    response: dict[str, Any],
    new_response: dict[str, Any],
    logger: logging.Logger,
):
    """Fold one callback's response into the accumulated ``response``."""
    return merge_pass(target, original_query_graph, response, [new_response], logger)


def _merge_aux_graphs(merged_aux: dict, src_aux: Optional[dict], logger) -> None:
    """Fold ``src_aux`` into ``merged_aux`` in place. Reference adoption is
    safe: the input messages are discarded after merging."""
    if not src_aux:
        return
    for aux_id, aux_dict in src_aux.items():
        existing = merged_aux.get(aux_id)
        if existing is None:
            merged_aux[aux_id] = aux_dict
            continue
        for key, val in aux_dict.items():
            if key in existing:
                if isinstance(existing[key], list):
                    # combine both lists and then list/set it for uniqueness
                    existing[key] = list(set(existing[key] + val))
                else:
                    logger.warning(f"Message had an invalid aux graph property: {key}")
            else:
                existing[key] = val


def merge_pass(
    target: str,
    original_query_graph: dict[str, Any],
    response: dict[str, Any],
    new_responses: list[dict[str, Any]],
    logger: logging.Logger,
):
    """Fold every callback of a merge pass into the accumulated ``response``.

    Each fold used to rebuild the knowledge graph from scratch and regroup
    and re-merge every accumulated result, so a query whose rule callbacks
    arrived over many passes cost roughly callbacks x response size (#218,
    C4-4). The knowledge graphs and aux graphs of the pass are now merged
    into the accumulator in place, and the results are grouped and merged
    once, at the end -- as ARAGORN's reference merge does with all of a
    query's rule results.
    """
    source = f"infores:shepherd-{target}"
    # Re-adopting the accumulated graph once a pass is what folding into a
    # fresh one did: edges stored without the aggregator source gain it.
    kgraph = merge_kgraph(
        {"nodes": {}, "edges": {}},
        response["message"].get("knowledge_graph") or {"nodes": {}, "edges": {}},
        source,
        logger,
    )
    merged_aux: dict = {}
    _merge_aux_graphs(merged_aux, response["message"].get("auxiliary_graphs"), logger)

    is_creative = "edges" in original_query_graph
    answer_node_id = get_answer_node(original_query_graph) if is_creative else None
    lookup_results = response["message"].get("results") or []
    creative_results: list = []
    last_response = None
    for new_response in new_responses:
        filter_repeated_nodes(new_response, logger)
        filter_promiscuous_results(new_response, logger)
        kgraph = merge_kgraph(
            kgraph,
            new_response["message"].get("knowledge_graph")
            or {"nodes": {}, "edges": {}},
            source,
            logger,
        )
        _merge_aux_graphs(
            merged_aux, new_response["message"].get("auxiliary_graphs"), logger
        )
        if is_creative:
            # The result with the direct lookup needs to be handled
            # specially. It's the one with the lookup query graph.
            if queries_equivalent(
                new_response["message"]["query_graph"], original_query_graph
            ):
                lookup_results.extend(new_response["message"]["results"])
            else:
                creative_results.extend(new_response["message"].get("results") or [])
        last_response = new_response

    # Construct the final result message. There is no "logs" here: the
    # query's logs live in the log store and are added when the response is
    # delivered.
    result = {
        "message": {
            "query_graph": original_query_graph,
            "knowledge_graph": kgraph,
            "results": creative_results,
        },
    }
    if merged_aux:
        result["message"]["auxiliary_graphs"] = merged_aux

    if is_creative:
        if answer_node_id is None:
            # A direct lookup outside of a creative query: the latest
            # callback is the answer, as folding one at a time left it.
            return last_response if last_response is not None else response
        return merge_results_by_node(target, result, answer_node_id, lookup_results)
    elif "paths" in original_query_graph:
        # Pathfinder query: each callback is one of aragorn.pathfinder's edge
        # lookups, so only the knowledge graph accumulates here. The paths are
        # built from it once every lookup is in.
        _, og_path = next(iter(original_query_graph["paths"].items()))
        if og_path.get("subject") is None or og_path.get("object") is None:
            raise KeyError("Missing either subject or object from path.")
        result["message"]["results"] = lookup_results
        return result

    raise TypeError("Unsupported query type.")


def take_callback_logs(
    callback_response: dict[str, Any],
    callback_id: str,
    log_level: int,
    logger: logging.Logger,
) -> list[dict]:
    """Take the log entries a subservice returned with its callback message.

    The KG retrieval services report what they did -- which KPs they called,
    what timed out, why an edge came back empty -- in the TRAPI ``logs`` list of
    the response they post back to ``/callback``. Merging only ever builds a
    fresh message, so those entries used to be dropped on the floor and never
    reached the query's log list. Lift them out here so the caller can fold them
    in alongside the merge's own records.

    Each entry is tagged with the callback id it arrived under, the same
    ``[callback_id]`` prefix the lookup worker and the callback handler use.
    One query fans out into many retrievals whose logs all land in one list, so
    the tag is what ties a line back to the retrieval that emitted it -- and
    joins it to the dispatch and merge lines on either side.

    The field is removed from the callback message itself: the merged
    response's logs are added from the log store when the query finishes, so a
    leftover list here would show up twice in that payload (the direct-lookup
    path returns the callback message as the accumulator verbatim).

    Entries below the query's requested ``log_level`` are dropped, matching what
    the rest of the pipeline persists.
    """
    logs = callback_response.pop("logs", None)
    if not logs:
        return []
    if not isinstance(logs, list):
        logger.warning(
            f"Callback {callback_id} returned a non-list 'logs' field; ignoring it."
        )
        return []
    entries = []
    for log in logs:
        if not isinstance(log, dict):
            # Not a TRAPI LogEntry, but there's still something a human wrote in
            # there -- keep it rather than silently dropping it.
            entries.append({"message": f"[{callback_id}] {log}", "level": "INFO"})
            continue
        # An entry whose level we don't recognize (or that has none) isn't
        # filtered -- we can't tell how loud it is, so we keep it.
        level = LOG_LEVELS.get(str(log.get("level", "")).upper())
        if level is not None and level < log_level:
            continue
        message = log.get("message")
        log["message"] = f"[{callback_id}] {message}" if message else f"[{callback_id}]"
        entries.append(log)
    max_logs = settings.merge_max_callback_logs
    if max_logs > 0 and len(entries) > max_logs:
        dropped = len(entries) - max_logs
        entries = entries[:max_logs]
        logger.warning(
            f"Callback {callback_id} returned {dropped} log entries beyond the "
            f"{max_logs}-entry cap; the rest were dropped."
        )
    return entries


# ---------------------------------------------------------------------------
# Worker entry point
#
# Runs in a ProcessPoolExecutor worker. Fetches the three messages directly
# from Redis using the sync client, performs the merge, and writes the result
# back. Nothing large crosses the process boundary in either direction.
# ---------------------------------------------------------------------------


def read_callback_response(
    callback_id: str, logger: logging.Logger
) -> Optional[dict[str, Any]]:
    """A callback's stored payload as a TRAPI response, or None when it is
    gone or can't be read.

    The callback route stores what was posted without parsing it (a large one
    would stall the server), so this is where a body that isn't a TRAPI
    response is found, and where a response missing its results or knowledge
    graph is given empty ones.
    """
    try:
        response = get_message_sync(callback_id)
    except KeyError:
        logger.error(f"Missing callback {callback_id} while folding; skipping.")
        return None
    except (orjson.JSONDecodeError, zstandard.ZstdError) as e:
        logger.error(f"Callback {callback_id} is not valid JSON; skipping. {e}")
        return None
    if not isinstance(response, dict):
        logger.error(f"Callback {callback_id} is not a JSON object; skipping.")
        return None
    if not isinstance(response.get("message"), dict):
        response["message"] = {}
    message = response["message"]
    if message.get("results") is None:
        message["results"] = []
    if message.get("knowledge_graph") is None:
        message["knowledge_graph"] = {"nodes": {}, "edges": {}}
    kgraph = message["knowledge_graph"]
    logger.info(
        f"[{callback_id}] Got back {len(message['results'])} results, "
        f"{len(kgraph.get('nodes') or {})} nodes and "
        f"{len(kgraph.get('edges') or {})} edges."
    )
    logger.debug(
        f"[{callback_id}] for query graph: "
        f"{summarize_query_graph(message.get('query_graph'))}"
    )
    return response


def merge_messages_by_ids(
    target: str,
    query_id: str,
    response_id: str,
    callback_ids: list[str],
    log_level: int = logging.INFO,
) -> tuple[list[str], list[dict]]:
    """Worker-side batched merge: fetch by id, fold every callback into the
    accumulating response, write back once. No payloads cross IPC.

    The query and the accumulating response are loaded a single time; each
    callback is folded into the in-memory accumulator, and the result is saved
    once. Folding sequentially is equivalent to merging the callbacks one at a
    time (which is how they were processed before), but avoids re-loading and
    re-saving the ever-growing response blob per callback.

    Returns a ``(merged, log_entries)`` tuple. ``merged`` is the list of
    callback ids that were actually folded in, so the caller knows which to
    clear from the ready index and the callbacks table (a single missing
    callback is skipped rather than aborting the whole batch). ``log_entries``
    is the list of log records to add to the query's log list, oldest first:
    the ones each callback carried back from the KG retrieval that produced it
    (see ``take_callback_logs``), followed by the ones this merge emitted
    itself. This runs in a ProcessPoolExecutor child, so its logger can't be
    the parent's query logger; instead we attach a fresh ``QueryLogHandler``
    here and hand its contents back across the process boundary for the parent
    to fold in.
    """
    # A logger.getLogger call in a child returns the same object for the whole
    # process life, so attach a call-scoped handler and remove it in finally --
    # otherwise handlers would accumulate across the child's successive tasks
    # and leak one query's logs into the next.
    query_log_handler = QueryLogger().log_handler
    worker_logger = get_worker_logger(f"merge_message.worker.{os.getpid()}")
    worker_logger.setLevel(log_level)
    worker_logger.addHandler(query_log_handler)
    # The cyclic GC is off for the pass, as in aragorn.omnicorp: the loaded
    # messages are millions of dicts and lists, and every collection rescans
    # them all -- about 40% of a pass's time
    # (benchmarks/merge_message/README.md). What the merge builds is
    # acyclic, so reference counting frees it all without the GC.
    gc_was_enabled = gc.isenabled()
    gc.disable()
    try:
        try:
            original_query = get_message_sync(query_id)
            accumulator = get_message_sync(response_id)
        except KeyError as e:
            worker_logger.error(f"Missing message in worker: {e}")
            raise

        original_query_graph = original_query["message"]["query_graph"]
        # The level the client asked for. The task carries it too, but the
        # stored query is where it comes from and it's already loaded here.
        query_level = resolve_log_level(query_log_level(original_query), log_level)
        worker_logger.setLevel(query_level)
        merged: list[str] = []
        callback_log_entries: list[dict] = []
        callback_responses: list[dict] = []
        for callback_id in callback_ids:
            callback_response = read_callback_response(callback_id, worker_logger)
            if callback_response is None:
                continue
            callback_log_entries.extend(
                take_callback_logs(
                    callback_response, callback_id, query_level, worker_logger
                )
            )
            callback_responses.append(callback_response)
            merged.append(callback_id)

        if merged:
            # One fold for the whole pass (C4-4).
            accumulator = merge_pass(
                target,
                original_query_graph,
                accumulator,
                callback_responses,
                worker_logger,
            )
            del callback_responses
            save_response_sync(response_id, accumulator)
        # drain() hands back oldest-first, which is the order the parent's
        # handler.ingest wants. The retrieval logs describe work that happened
        # before this merge, so they lead.
        return merged, callback_log_entries + query_log_handler.drain()
    finally:
        if gc_was_enabled:
            gc.enable()
        worker_logger.removeHandler(query_log_handler)


def merge_messages_by_id(
    target: str,
    query_id: str,
    response_id: str,
    callback_id: str,
    log_level: int = logging.INFO,
) -> bool:
    """Worker-side merge of a single callback (thin delegate to the batched
    path). Retained for callers/tests that merge one callback at a time."""
    merged, _ = merge_messages_by_ids(
        target, query_id, response_id, [callback_id], log_level
    )
    return bool(merged)


async def _clear_batch(response_id, callback_ids, logger, keep_payloads=False):
    """Drop a processed batch from the ready index and callbacks table, and
    delete its payloads.

    Every callback we attempted is removed (not just the ones that merged)
    so a callback whose payload has vanished can't wedge the drain loop.
    ``keep_payloads`` leaves the payloads in the data store (until their
    TTL) for a batch being given up on as unmergeable: they are the evidence
    of what could not be merged.
    """
    await asyncio.gather(
        *(clear_ready_callback(response_id, cb, logger) for cb in callback_ids)
    )
    await asyncio.gather(*(remove_callback_id(cb, logger) for cb in callback_ids))
    # A callback's payload is read once, by the fold that just ran; what it
    # carried is in the response now. Deleted last, so a crash before this
    # leaves a payload nobody reads rather than an index entry with nothing
    # behind it.
    if not keep_payloads:
        await delete_messages(callback_ids, logger)


async def _drop_callbacks_of_finished_query(
    callback_id: str, error: ResponseSealedError, logger
) -> None:
    """Stand down for a query that finished while its callbacks waited.

    Its response is sealed (``seal_response``): it was delivered as it stood,
    and nothing merged now could change that. The ready callbacks are
    dropped, payloads and all, rather than retried: a retry would only be
    refused again, and as a merge failure it would back off, re-enqueue and
    finally log the batch as unmergeable. One WARNING, in this worker's
    output.

    Usually nothing is left to drop. Every callback enqueues its own wake
    task, and the first one to take the lock merges the whole ready set, so
    the rest find their callbacks already in the response. When this worker
    is behind, those spare wake tasks are only read after the query has
    finished, and then they find it sealed with an empty ready set. That is
    normal, so it's logged at DEBUG.
    """
    try:
        orphans = await get_ready_callbacks(error.response_id, logger)
    except Exception as e:
        # They age out of the ready index with the query's other keys.
        logger.error(
            f"[{callback_id}] Failed to read the ready callbacks of "
            f"{error.response_id}: {e}"
        )
        return
    if not orphans:
        logger.debug(
            f"[{callback_id}] {STREAM}: {error}; its callbacks were already "
            "merged, so there is nothing to drop."
        )
        return
    logger.warning(
        f"[{callback_id}] {STREAM}: {error}; dropping {len(orphans)} ready "
        "callback(s) that were never merged."
    )
    try:
        await _clear_batch(error.response_id, orphans, logger)
    except Exception as e:
        # They age out of the ready index with the query's other keys.
        logger.error(
            f"[{callback_id}] Failed to drop the ready callbacks of "
            f"{error.response_id}: {e}"
        )


async def _handle_merge_failure(task, response_id, ready, logger):
    """Back off and retry a failed merge, giving up on a batch that can't merge.

    A merge failure re-enqueues the wake task and leaves the batch in the
    ready index so nothing is dropped on a transient error. But a batch that
    fails *deterministically* (a malformed callback the merge chokes on)
    then fails again on every retry, and because the re-enqueue was
    immediate and unbounded the query spun in a hot loop -- re-merging,
    raising, re-enqueueing many times a second for as long as the query
    lived, burning a pool slot and flooding the logs.

    So: back off exponentially between retries, and once the same wake task
    has failed ``merge_max_attempts`` times in a row, drop the batch it
    keeps failing on (clearing it from the ready index and callbacks table)
    and re-enqueue with the counter reset. The query loses those callbacks
    -- which it was never going to merge anyway -- and goes on to merge the
    rest and finish, instead of spinning until it times out.
    """
    try:
        attempt = int(task[1].get(MERGE_ATTEMPT_FIELD, 0) or 0) + 1
    except (TypeError, ValueError):
        attempt = 1
    max_attempts = settings.merge_max_attempts
    if max_attempts > 0 and attempt >= max_attempts and ready:
        logger.error(
            f"Merge failed {attempt} times in a row for {response_id}; "
            f"discarding {len(ready)} unmergeable callback(s): "
            f"{', '.join(ready)}"
        )
        await _clear_batch(response_id, ready, logger, keep_payloads=True)
        # Counter reset: the poison batch is gone, so whatever else is
        # ready deserves a clean run of attempts.
        await _reenqueue_wake_task(task, logger)
        return
    backoff = min(
        settings.merge_retry_backoff * (2 ** (attempt - 1)),
        settings.merge_retry_backoff_max,
    )
    if backoff > 0:
        await asyncio.sleep(backoff)
    await _reenqueue_wake_task(task, logger, attempt)


def _too_many_crashes(crashes: int) -> bool:
    """Whether a merge that has crashed ``crashes`` times gets another try.

    Bounded by ``max_task_deliveries``, the same number the reclaim breaker
    uses for a stream message; 0 disables it.
    """
    limit = int(settings.max_task_deliveries)
    return 0 < limit <= crashes


def _crash_reason(crashes: int) -> str:
    return (
        f"merging this response has crashed the merge worker {crashes} time(s) "
        f"in a row (max_task_deliveries={settings.max_task_deliveries}); that "
        "is almost always an out-of-memory kill from a response too large to "
        "hold in memory"
    )


def _over_cap_reason(what: str, size: int, max_bytes: int) -> str:
    return (
        f"{what} is {size} uncompressed bytes, over the {max_bytes}-byte "
        f"max_response_size ({settings.max_response_size})"
    )


async def _fit_batch_to_budget(
    response_id: str,
    ready: list[str],
    logger: logging.Logger,
) -> tuple[list[str], Optional[str]]:
    """Size a merge pass to ``max_response_size``, or say why it can't be run.

    Sizes are read from each blob's zstd frame header (``get_response_size``:
    a few bytes, no load), so this costs one pipelined round trip for the batch and never
    materializes anything. Returns ``(batch, None)`` with the longest prefix
    of ``ready`` whose uncompressed sizes fit alongside the accumulator within
    the cap -- always at least one callback, so a pass can only overshoot by a
    single callback and the merge always makes progress -- or ``([], reason)``
    when the query has to be failed instead: the accumulator is already over
    the cap, or a single callback is (a callback bigger than the whole allowed
    response can never fit). A cap of 0 disables all of this.
    """
    max_bytes = settings.max_response_size_bytes
    if max_bytes <= 0:
        return ready, None
    accumulated = await get_response_size(response_id)
    if accumulated > max_bytes:
        return [], _over_cap_reason("the accumulated response", accumulated, max_bytes)
    batch: list[str] = []
    total = accumulated
    for callback_id, size in zip(ready, await get_response_sizes(ready)):
        if size > max_bytes:
            return [], _over_cap_reason(f"callback {callback_id}", size, max_bytes)
        if batch and total + size > max_bytes:
            logger.debug(
                f"Folding {len(batch)} of {len(ready)} ready callback(s) this "
                f"pass to stay within max_response_size; the rest wait."
            )
            break
        batch.append(callback_id)
        total += size
    return batch, None


async def _next_batch(
    response_id: str, logger: logging.Logger
) -> tuple[list[str], Optional[str]]:
    """The callbacks for this query's next merge pass.

    Returns ``(batch, None)`` -- an empty batch when nothing (wanted) is ready
    -- or ``([], reason)`` when the query has to be failed as too large. Read
    with a pool child already claimed, so the batch is as fresh as it can be.
    """
    ready = await get_ready_callbacks(response_id, logger)
    if not ready:
        return [], None
    if settings.merge_max_fold > 0:
        ready = ready[: settings.merge_max_fold]
    ready = await _drop_unwanted_callbacks(response_id, ready, logger)
    if not ready:
        # Nothing wanted in this slice. Stop rather than re-read: if clearing
        # the stale entries failed they would come straight back and the drain
        # would spin. The post-drain check kicks one wake for anything still
        # ready.
        return [], None
    # Size the pass to the response budget; a batch that can't fit means the
    # query is failed, not trimmed.
    return await _fit_batch_to_budget(response_id, ready, logger)


async def _drop_unwanted_callbacks(
    response_id: str,
    ready: list[str],
    logger: logging.Logger,
) -> list[str]:
    """Keep only the ready callbacks the query is still waiting for.

    A callback's row in the callbacks table is what says someone is waiting
    for it. The lookup worker deletes every row for the query when it times
    out waiting, and finish_query deletes them when the query ends -- but
    neither tells this worker, whose ready index and wake tasks live in Redis.
    So a merge that failed and was retried kept retrying after the query had
    finished: the four callbacks that had arrived in time were scored,
    filtered and delivered, while the fifth was merged into, and appended
    logs to, a response nobody would read again -- and a late merge that
    succeeds overwrites the delivered response with an unscored, unfiltered
    one. Anything without a row is cleared from the ready index here instead.
    A table that can't be read fails open: everything is kept.
    """
    existing = await get_existing_callback_ids(ready, logger)
    if existing is None:
        return ready
    stale = [cb for cb in ready if cb not in existing]
    if not stale:
        return ready
    logger.warning(
        f"Dropping {len(stale)} callback(s) the query is no longer waiting for "
        f"(the lookup timed out or the query finished): {', '.join(stale)}"
    )
    await _clear_batch(response_id, stale, logger)
    return [cb for cb in ready if cb in existing]


async def _check_response_budget(response_id: str) -> Optional[str]:
    """After a pass: the reason the merged response is over the cap, or None."""
    max_bytes = settings.max_response_size_bytes
    if max_bytes <= 0:
        return None
    accumulated = await get_response_size(response_id)
    if accumulated > max_bytes:
        return _over_cap_reason(
            "after merging, the accumulated response", accumulated, max_bytes
        )
    return None


async def _reenqueue_wake_task(task, logger, attempt: int = 0):
    """Put a fresh merge_message wake task back on the stream.

    Used when this worker can't make progress on a callback right now (the
    query's lock is held by someone else, or a merge failed). The callback's
    entry in the ready index is left intact; the new wake task simply drives
    another drain attempt later, so callbacks are retried rather than dropped.

    ``attempt`` carries the consecutive-failure count forward on the retry
    path. Re-enqueueing mints a brand new stream message, so Redis'
    ``times_delivered`` (what the reclaim poison-pill breaker reads) resets to
    1 every time and can never trip here -- the count has to ride in the task
    fields instead. It is dropped when 0 so the normal path enqueues exactly
    the fields it always did.
    """
    fields = {k: v for k, v in task[1].items() if k != "_started_at"}
    if attempt:
        fields[MERGE_ATTEMPT_FIELD] = str(attempt)
    else:
        fields.pop(MERGE_ATTEMPT_FIELD, None)
    await add_task(STREAM, fields, logger)


# The per-query merge lock's TTL. A single merge pass can run for up to
# ``pool_task_timeout_sec`` -- far longer than this -- so the lock is kept
# alive by ``_keep_lock_alive`` for as long as it is held, rather than by a
# TTL long enough for the slowest pass (which would leave a crashed holder's
# query blocked for that long).
LOCK_TTL_SEC = 45


async def _keep_lock_alive(
    response_id: str, lost: asyncio.Event, logger: logging.Logger
) -> None:
    """Refresh our lock every third of its TTL until cancelled.

    A pass that outlived the lock let another worker take it and merge the
    same response from the same stored accumulator: whichever save landed
    last won, and the other batch's callbacks -- already cleared from the
    ready set -- were gone. If a refresh finds the lock gone anyway (this
    process stalled past the TTL), ``lost`` is set and the drain stops.
    """
    while True:
        await asyncio.sleep(LOCK_TTL_SEC / 3)
        try:
            held = await refresh_lock(
                response_id, CONSUMER, int(LOCK_TTL_SEC * 1000), logger
            )
        except Exception as e:  # a failed refresh is retried next tick
            logger.debug(f"Lock refresh for {response_id} failed: {e}")
            continue
        if not held:
            logger.error(f"Lost the merge lock for {response_id} mid-drain")
            lost.set()
            return


async def _stop_keepalive(keepalive: "asyncio.Task | None") -> None:
    if keepalive is None or keepalive.done():
        return
    keepalive.cancel()
    try:
        await keepalive
    except asyncio.CancelledError:
        pass


# Responses with a merge pass running in this process right now. A pass is
# counted as a crash before it starts and uncounted when it returns, so a pass
# a rollout cuts short (SIGTERM, then the drain timeout) would otherwise read
# as a crash next time -- and three rollouts during a long merge failed a
# healthy query as RESPONSE_TOO_LARGE. The graceful-shutdown hook below
# uncounts them; a process that really dies never runs it.
_PASSES_IN_FLIGHT: set = set()


async def _uncount_interrupted_passes() -> None:
    for response_id in list(_PASSES_IN_FLIGHT):
        try:
            await clear_merge_crashes(response_id)
        except Exception as e:
            LOGGER.warning(
                f"Couldn't uncount the interrupted merge of {response_id}: {e}"
            )


async def poll_for_tasks():
    loop = asyncio.get_running_loop()
    # Size the pool by the pod's actual CPU allocation (cgroup limit), not
    # os.cpu_count() which reports the whole node's cores. Each merge runs a
    # child that loads the growing response blob, so the pool size is what
    # bounds CPU and peak memory. POOL_MAX_WORKERS overrides.
    max_workers = resolve_pool_workers(TASK_LIMIT, LOGGER)
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    on_graceful_shutdown(_uncount_interrupted_passes)
    # Shared self-healing pool: spawn-context executor that replaces itself in
    # place on a BrokenProcessPool (same implementation the aragorn.omnicorp /
    # aragorn.score / arax.rank workers use). run() swaps the dead pool before
    # re-raising, so the except block below just does the merge-specific cleanup.
    pool = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="merge_message process pool",
        task_timeout=settings.pool_task_timeout_sec,
        warmup=prewarm(),
    )

    def _ingest_merge_logs(logger, entries):
        """Fold the merge child's log records into this task's query logger.

        The child formatted them into an isolated handler; drop them into this
        logger's query handler so the ``save_logs`` in ``finally`` flushes them
        to the query's log list alongside the parent's own lines.
        """
        if not entries:
            return
        handler = get_query_handler(logger)
        if handler is not None:
            handler.ingest(entries)

    async def process_query(task, parent_ctx, logger, limiter):
        start = time.time()
        query_id = task[1]["query_id"]
        response_id = task[1]["response_id"]
        callback_id = task[1]["callback_id"]
        target = task[1]["target"]
        log_level = int(task[1].get("log_level", logging.INFO))
        drained = 0
        keepalive = None
        lock_lost = asyncio.Event()
        # Whether this task holds the query's lock and hasn't released it yet;
        # the catch-all below uses it to clean up after an unexpected error.
        holding = False
        # Whether the query turned out to be finished already (its response
        # sealed). Its logs were delivered and archived; nothing is added.
        finished = False

        async def _release_lock() -> None:
            nonlocal holding
            holding = False
            # Stop refreshing before deleting, so the keep-alive doesn't
            # find its own lock gone and report it lost.
            await _stop_keepalive(keepalive)
            await remove_lock(response_id, CONSUMER, logger)

        try:
            # A sealed response is caught inside the span, not by the handler
            # below: an exception that leaves the span is recorded on it with
            # its traceback and ERROR status, and this is not a failure -- the
            # query (for an ARS child, that ARA's query) finished and was
            # delivered before these callbacks could be merged.
            sealed: ResponseSealedError | None = None
            with tracer.start_as_current_span(STREAM, context=parent_ctx) as span:
                try:
                    span.set_attribute("callback.id", callback_id)
                    span.set_attribute("response.id", response_id)

                    # Non-blocking: never wait on the lock. The worker that holds it
                    # drains the whole query, so a loser has nothing useful to add.
                    got_lock = await try_lock(
                        response_id, CONSUMER, logger, ttl_sec=LOCK_TTL_SEC
                    )
                    if not got_lock:
                        # Someone else holds this query's lock and drains its ready
                        # set to empty, so our callback (added to the set before this
                        # wake task was enqueued) will be merged by them. Just ack and
                        # move on -- no re-enqueue. The holder does one final ready-set
                        # check after releasing the lock (below) to catch a callback
                        # that lands in the narrow window past its last drain pass, so
                        # nothing is stranded. This replaces the old per-loser
                        # re-enqueue, which spun a wake task per contended callback
                        # every merge_contention_backoff and flooded the logs with
                        # near-identical "Doing task" lines during a single merge.
                        logger.debug(
                            f"[{callback_id}] Lock busy; holder will drain it. Acking."
                        )
                        return

                    holding = True
                    logger.debug(f"[{callback_id}] Obtained lock for {response_id}.")
                    keepalive = asyncio.create_task(
                        _keep_lock_alive(response_id, lock_lost, logger)
                    )
                    # The query may have finished already (failed, timed out, or
                    # finished by its lookup while these callbacks waited): its
                    # response is then sealed, and a pass would load it, fold
                    # into it and have the save refused. Stop before all that.
                    # The seal check on the save covers a query that finishes
                    # during the pass.
                    if await is_response_sealed(response_id):
                        raise ResponseSealedError(response_id)
                    # Sanity check: if the original query or the response it
                    # accumulates into is gone (e.g. lost when Redis restarted and
                    # reloaded an older snapshot), every ready callback for it is
                    # unmergeable -- each pass would raise and retry until the
                    # batch aged out, while the lookup waited on the callbacks'
                    # rows. Clean them all up, rows included, so the lookup stops
                    # waiting. Use a cheap EXISTS rather than loading a whole blob
                    # just to learn whether it's present.
                    missing = [
                        f"{kind} {message_id}"
                        for kind, message_id in (
                            ("original query", query_id),
                            ("response", response_id),
                        )
                        if not await message_exists(message_id)
                    ]
                    if missing:
                        logger.error(
                            f"Failed to get {' and '.join(missing)}. "
                            "Discarding ready callbacks."
                        )
                        orphans = await get_ready_callbacks(response_id, logger)
                        await _clear_batch(response_id, orphans, logger)
                        await _release_lock()
                        return

                    async def _give_up(reason: str) -> None:
                        """Fail the query as too large and release the lock.

                        ``fail_response_too_large`` replaces the stored response
                        with an empty message saying why, marks it so no later
                        callback is merged, and clears the query's callbacks so
                        the workflow runs on to ``finish_query``.
                        """
                        span.set_attribute("merge.drained_callbacks", drained)
                        span.set_attribute("merge.too_large", True)
                        await fail_response_too_large(
                            query_id, response_id, reason, logger
                        )
                        await clear_merge_crashes(response_id)
                        await _release_lock()

                    # A query already discarded as too large keeps nothing that
                    # arrives afterwards: drop the ready callbacks instead of
                    # growing the discarded response again.
                    already = await get_too_large_reason(response_id)
                    if already is not None:
                        logger.warning(
                            f"[{callback_id}] Response {response_id} was discarded as "
                            f"too large ({already}); dropping its ready callbacks."
                        )
                        orphans = await get_ready_callbacks(response_id, logger)
                        await _clear_batch(response_id, orphans, logger)
                        await _release_lock()
                        return

                    # Durable crash breaker. A pass is counted in Redis before it
                    # starts and cleared when it returns, so a pass that took the
                    # process down -- the pool child, or this whole container --
                    # is still on the books when the next attempt gets here. A
                    # merge that keeps doing that is not going to succeed; stop
                    # feeding it pods.
                    crashes = await get_merge_crashes(response_id)
                    if _too_many_crashes(crashes):
                        await _give_up(_crash_reason(crashes))
                        return

                    lock_time = time.time()
                    # Bound before the try: the failure handler reports the batch
                    # that failed, and get_ready_callbacks itself can raise.
                    ready: list[str] = []
                    # Drain the query to empty: one load + one save per iteration.
                    # Re-reading the set each pass sweeps up callbacks that arrived
                    # while we were merging, so the holder does all of this query's
                    # ready work. Nothing waits for more callbacks: each pass first
                    # claims a pool child and only then reads its batch, so
                    # whatever landed while the previous pass ran, or while this
                    # task queued for a free child, joins it. Batching comes from
                    # time the worker spends busy, never from time it idles.
                    try:
                        while True:
                            too_large = None
                            async with pool.slot() as slot:
                                ready, too_large = await _next_batch(
                                    response_id, logger
                                )
                                if ready and too_large is None:
                                    await bump_merge_crashes(response_id)
                                    _PASSES_IN_FLIGHT.add(response_id)
                                    try:
                                        merged, merge_logs = await slot.run(
                                            loop,
                                            merge_messages_by_ids,
                                            target,
                                            query_id,
                                            response_id,
                                            ready,
                                            log_level,
                                        )
                                    except (BrokenProcessPool, asyncio.TimeoutError):
                                        # The child died or was killed: leave the
                                        # crash count in place for the next
                                        # attempt to read.
                                        raise
                                    except Exception:
                                        # The child came back with a Python error.
                                        # That isn't a crash; the task-field retry
                                        # counter in _handle_merge_failure owns
                                        # that case.
                                        await clear_merge_crashes(response_id)
                                        raise
                                    finally:
                                        _PASSES_IN_FLIGHT.discard(response_id)
                            # Out of the slot before any follow-up Redis work.
                            if too_large is not None:
                                await _give_up(too_large)
                                return
                            if not ready:
                                break
                            await clear_merge_crashes(response_id)
                            _ingest_merge_logs(logger, merge_logs)
                            await _clear_batch(response_id, ready, logger)
                            drained += len(merged)
                            too_large = await _check_response_budget(response_id)
                            if too_large is not None:
                                await _give_up(too_large)
                                return
                            if lock_lost.is_set():
                                # Someone else may hold the lock now; they drain
                                # whatever is left. Don't start another pass.
                                logger.error(
                                    f"[{callback_id}] Stopping the drain of "
                                    f"{response_id}: its merge lock was lost"
                                )
                                break
                    except BrokenProcessPool:
                        # The slot already swapped in a fresh executor. If this
                        # response has now crashed the merge too many times, fail
                        # it here rather than handing it to yet another pod;
                        # otherwise release the lock and retry the batch. Counted
                        # like any other failure too: a child that is OOM-killed
                        # (or timed out) by one particular batch is killed by it
                        # again on every retry, so that batch has to age out.
                        logger.error(
                            f"[{callback_id}] Process pool broken; re-enqueuing."
                        )
                        crashes = await get_merge_crashes(response_id)
                        if _too_many_crashes(crashes):
                            await _give_up(_crash_reason(crashes))
                            return
                        await _release_lock()
                        span.set_attribute("merge.drained_callbacks", drained)
                        await _handle_merge_failure(task, response_id, ready, logger)
                        return
                    except ResponseSealedError:
                        # The query finished during the pass and the save was
                        # refused; handled below, not retried as a failure.
                        raise
                    except Exception:
                        logger.error(
                            f"[{callback_id}] Error merging messages: "
                            f"{traceback.format_exc()}"
                        )
                        await _release_lock()
                        span.set_attribute("merge.drained_callbacks", drained)
                        await _handle_merge_failure(task, response_id, ready, logger)
                        return

                    span.set_attribute("merge.drained_callbacks", drained)
                    logger.info(
                        f"[{callback_id}] Merged {drained} callback(s) in "
                        f"{time.time() - lock_time:.2f}s"
                    )
                    await _release_lock()
                    # Close the race where a callback landed in the ready set after
                    # our final drain pass read it empty but before we released the
                    # lock: that callback's own wake task would have found the lock
                    # held and dropped (losers no longer re-enqueue). Now that the
                    # lock is free, re-check and kick exactly one wake if anything
                    # remains so the late arrival still gets merged. One conditional
                    # re-enqueue replaces the old storm of per-loser re-enqueues.
                    try:
                        leftover = await get_ready_callbacks(response_id, logger)
                    except Exception:
                        leftover = []
                    if leftover:
                        logger.debug(
                            f"[{callback_id}] {len(leftover)} callback(s) arrived "
                            "post-drain; kicking one wake task."
                        )
                        await _reenqueue_wake_task(task, logger)
                except ResponseSealedError as e:
                    span.set_attribute("query.already_finished", True)
                    sealed = e
            if sealed is not None:
                raise sealed
        except ResponseSealedError as e:
            finished = True
            if holding:
                try:
                    await _release_lock()
                except Exception as release_error:
                    logger.error(
                        f"[{callback_id}] Failed to release the merge lock: "
                        f"{release_error}"
                    )
            await _drop_callbacks_of_finished_query(callback_id, e, logger)
        except Exception as e:
            logger.error(
                f"Task {task[0]} failed with unhandled error: {e}", exc_info=True
            )
            if holding:
                # Failed while holding the lock, outside the drain's own
                # handling: one of the checks before it (a Redis blip in
                # message_exists, say) or giving up as too large. The wake
                # tasks that lost the race for this lock were acked on the
                # promise that the holder drains the query, so unless this
                # one retries, the ready callbacks wait unmerged until the
                # lookup times out. Free the lock now rather than at its TTL,
                # and retry like any other failed merge.
                try:
                    await _release_lock()
                except Exception as release_error:
                    logger.error(
                        f"[{callback_id}] Failed to release the merge lock: "
                        f"{release_error}"
                    )
                try:
                    await _handle_merge_failure(task, response_id, [], logger)
                except Exception as retry_error:
                    logger.error(
                        f"[{callback_id}] Failed to re-enqueue the merge: "
                        f"{retry_error}"
                    )
        finally:
            # Whatever path got here, never leave a keep-alive refreshing a
            # lock this task has stopped working under.
            await _stop_keepalive(keepalive)
            try:
                await mark_task_as_complete(
                    STREAM,
                    GROUP,
                    task[0],
                    logger,
                    started_at=task[1].get("_started_at", ""),
                )
            except Exception as e:
                logger.error(f"Task {task[0]}: Failed to wrap up task: {e}")
            logger.debug(f"Finished task {task[0]} in {time.time() - start:.2f}s")
            # Unlike normal workers, this worker hand-rolls its lifecycle and
            # never calls wrap_up_task, so nothing else persists its logs. Flush
            # them here (keyed by response_id, the key finish_query reads) so the
            # parent's own lines *and* the folded-in merge-child logs make it
            # into the query's log list.
            if not finished:
                await save_logs(response_id, logger)
            limiter.release()

    # Each wake task runs concurrently. Distinct queries never share a lock,
    # so their merges run in parallel on the process pool, which alone bounds
    # the CPU- and memory-heavy work (pool.slot waits for a free child). The
    # in-flight task limit is deliberately larger than the pool: part of a
    # task's life is not pool work -- Redis round trips, and lock losers that
    # just ack. Capping in-flight tasks at the pool size let those hold the
    # slots while the pool sat idle. The parent only handles callback ids, so
    # the extra tasks cost no memory. It stays a small multiple of the pool,
    # though: every task in flight here is one other replicas can't take.
    # The TASK_LIMIT env var overrides.
    await run_poll_loop(
        STREAM,
        GROUP,
        CONSUMER,
        max_workers * TASKS_PER_POOL_CHILD,
        process_query,
        on_stop=pool.shutdown,
    )


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
