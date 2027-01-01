"""Aragorn ARA Pathfinder module."""

import asyncio
import contextlib
import json
import logging
import os
import platform
import resource
import time
import uuid
from collections import Counter, defaultdict
from itertools import pairwise
from math import isfinite
from pathlib import Path
from typing import Optional

import httpx
import orjson
import numpy as np

from shepherd_utils.config import settings
from shepherd_utils.cpu import available_cpu_count, resolve_pool_workers
from shepherd_utils.data_download import (
    ensure_pathfinder_path_graph,
    ensure_pathfinder_search_graph,
)
from shepherd_utils.db import (
    get_message,
    get_message_sync,
    save_response,
    save_response_sync,
)
from shepherd_utils.lookups import submit_lookups, wait_for_callbacks
from shepherd_utils.logger import (
    QueryLogger,
    get_query_handler,
    get_worker_logger,
    ingest_query_logs,
    pool_task_logger,
    take_callback_logs,
)
from shepherd_utils.otel import setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager, prewarm
from shepherd_utils.query_errors import QueryError
from shepherd_utils.shared import (
    run_poll_loop,
    filter_kgraph_orphans,
    lookup_wait_seconds,
    merge_kgraph,
    run_task_lifecycle,
)
from shepherd_utils.trapi import make_binding, operation_parameters

# Queue name
STREAM = "aragorn.pathfinder"
# Consumer group, most likely you don't need to change this.
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)

# The backbone's pair graph as a CSR (offsets, neighbors, weights) plus its node
# CURIEs in index order, written by generate_pathfinder_resources_from_graph.py.
SEARCH_GRAPH_DIR = settings.pathfinder_search_graph_dir
MAX_PATHS = settings.pathfinder_max_paths
SEARCH_BUDGET_SEC = 5.0
MIDDLE_CHUNK = 4096
SOURCE = "infores:shepherd-aragorn"
ONTOLOGY_PREDICATES = {"biolink:subclass_of", "biolink:superclass_of"}

# The search graph with everything the reranker reads beside it
# (shepherd_utils/aragorn_path_graph.py). With one, a query scores its paths
# before looking anything up, and looks up only the ones it keeps.
PATH_GRAPH_DIR = settings.pathfinder_path_graph_dir
# The workflow the aragorn worker gives a pathfinder query, which the path graph
# answers in one step. Any other one runs its steps one by one, as without it.
WHOLE_WORKFLOW = [
    "aragorn.pathfinder",
    "score_paths",
    "sort_results_score",
    "filter_analyses_top_n",
    "filter_kgraph_orphans",
    "aragorn.pathfinder",
]
# Paths looked up beyond the ones kept, in case a hop has lost its edges since
# the path graph was built
SPARE_PATHS = 50
# The most CPUs one scoring run uses; more gain little.
MAX_SCORE_THREADS = 4

# Set up in poll_for_tasks.
NODE_CURIES: list[str] = []
NODE_INDEX: dict[str, int] = {}
POOL: Optional[ProcessPoolManager] = None
# Searches and scores on the path graph; None without one.
SCORE_POOL: Optional[ProcessPoolManager] = None
# Queries searching and scoring, or waiting to
_scoring = 0
# Per-child: the path graph, its reranker and, for the rankings that use them,
# its hop scores, loaded on first use.
_path_graph = None
# Per-child CSR, memory-mapped on first use so the pool children share one copy.
_search_graphs: dict = {}


def load_search_graph(graph_dir: str):
    """The search graph's CSR arrays, memory-mapped read-only."""
    if graph_dir not in _search_graphs:
        _search_graphs[graph_dir] = tuple(
            np.load(Path(graph_dir) / f"{name}.npy", mmap_mode="r")
            for name in ("offsets", "neighbors", "weights")
        )
    return _search_graphs[graph_dir]


def read_search_graph(graph_dir: str) -> float:
    """Read the search graph's arrays through once and return the seconds it
    took, so the page cache holds them before the first search: a search
    that finds them on disk spends its budget reading them instead."""
    started = time.monotonic()
    for name in ("offsets", "neighbors", "weights"):
        with open(Path(graph_dir) / f"{name}.npy", "rb") as f:
            while f.read(1 << 24):
                pass
    return time.monotonic() - started


def cheapest_legs(graph, start, far):
    """The one-hop leg and the two cheapest two-hop legs, through different
    intermediates, from ``start`` to every node.

    A leg never passes through or ends at ``start`` or ``far``. ``via`` is
    each two-hop leg's intermediate.
    """
    offsets, neighbors, weights = graph
    num_nodes = len(offsets) - 1

    def gather(rows):
        lo = np.asarray(offsets[rows], dtype=np.int64)
        counts = np.asarray(offsets[rows + 1], dtype=np.int64) - lo
        ends = np.cumsum(counts)
        slots = np.arange(int(counts.sum())) + np.repeat(lo - (ends - counts), counts)
        return slots, counts

    slots, _ = gather(np.array([start]))
    heads = np.asarray(neighbors[slots], dtype=np.int64)
    cost = np.asarray(weights[slots], dtype=np.float64)
    kept = np.isfinite(cost) & (heads != far) & (heads != start)
    heads, cost = heads[kept], cost[kept]
    one = np.full(num_nodes, np.inf)
    np.minimum.at(one, heads, cost)

    first = np.unique(heads)
    slots, counts = gather(first)
    via_all = np.repeat(first, counts)
    heads = np.asarray(neighbors[slots], dtype=np.int64)
    cost = np.repeat(one[first], counts) + np.asarray(weights[slots], dtype=np.float64)
    kept = (heads != start) & (heads != far) & (heads != via_all) & np.isfinite(cost)
    via_all, heads, cost = via_all[kept], heads[kept], cost[kept]

    two = np.full((2, num_nodes), np.inf)
    via = np.full((2, num_nodes), -1, dtype=np.int64)
    for rank in range(2):
        np.minimum.at(two[rank], heads, cost)
        at = np.flatnonzero(np.isfinite(cost) & (cost == two[rank][heads]))
        if not len(at):
            break
        _, first_at = np.unique(heads[at], return_index=True)
        chosen = at[first_at]
        via[rank][heads[chosen]] = via_all[chosen]
        cost[chosen] = np.inf
    return one, two, via


def search_paths(graph_dir, source, target, max_paths):
    """Process-pool entrypoint: middle-first paths between two backbone nodes.

    Every node within two hops of both ends is priced at its cheapest loopless
    path with that node at the centre, and the middles come out in that order,
    each with that one path. A three-hop path is centred on both its
    intermediates and comes out once.
    """
    deadline = time.monotonic() + SEARCH_BUDGET_SEC
    graph = load_search_graph(graph_dir)
    one_s, two_s, via_s = cheapest_legs(graph, source, target)
    one_t, two_t, via_t = cheapest_legs(graph, target, source)
    # The cheapest leg out and back can share their intermediate; the runner-up
    # on either side prices the middle loopless.
    both_two = np.where(
        via_s[0] != via_t[0],
        two_s[0] + two_t[0],
        np.minimum(two_s[0] + two_t[1], two_s[1] + two_t[0]),
    )
    score = np.minimum.reduce(
        [one_s + one_t, one_s + two_t[0], two_s[0] + one_t, both_two]
    )
    middles = np.flatnonzero(np.isfinite(score))
    order = middles[np.argsort(score[middles], kind="stable")]

    paths = []
    seen = set()
    for chunk in range(0, len(order), MIDDLE_CHUNK):
        if time.monotonic() > deadline:
            break
        ms = order[chunk : chunk + MIDDLE_CHUNK]
        no_via = np.full(len(ms), -1)
        f_cost = np.column_stack([one_s[ms], two_s[0][ms], two_s[1][ms]])
        f_via = np.column_stack([no_via, via_s[0][ms], via_s[1][ms]])
        b_cost = np.column_stack([one_t[ms], two_t[0][ms], two_t[1][ms]])
        b_via = np.column_stack([no_via, via_t[0][ms], via_t[1][ms]])
        pairs = f_cost[:, :, None] + b_cost[:, None, :]
        pairs[(f_via[:, :, None] == b_via[:, None, :]) & (f_via[:, :, None] >= 0)] = (
            np.inf
        )
        pairs = pairs.reshape(len(ms), 9)
        picks = pairs.argmin(axis=1)
        costs = pairs[np.arange(len(ms)), picks]
        for i, m in enumerate(ms.tolist()):
            if not isfinite(costs[i]):
                continue
            a = int(f_via[i, picks[i] // 3])
            b = int(b_via[i, picks[i] % 3])
            nodes = (
                source,
                *((a,) if a >= 0 else ()),
                m,
                *((b,) if b >= 0 else ()),
                target,
            )
            if len(nodes) == 4:
                if nodes in seen:
                    continue
                seen.add(nodes)
            paths.append(nodes)
            if len(paths) >= max_paths:
                return paths, len(order)
    return paths, len(order)


def one_hop(left, right, parameters, subclass):
    """A one-hop lookup between two query nodes, each pinned to ids or open."""
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {} if left is None else {"ids": list(left)},
                    "n1": {} if right is None else {"ids": list(right)},
                },
                "edges": {
                    "e0": {
                        "subject": "n0",
                        "object": "n1",
                        "predicates": ["biolink:related_to"],
                    }
                },
            }
        },
        "parameters": {**parameters, "subclass": subclass},
    }


def edge_lookups(node_paths, source, target, parameters):
    """One-hop lookups for every hop the paths take, and for the direct edge.

    Gandalf expands the endpoints to their subclass children: the direct edge,
    and each endpoint against the nodes the paths take next to it, with
    ``subclass_qnodes`` keeping those nodes exact. Against anything, a hub
    endpoint returns every edge of it and its children. The hops between
    intermediates are exact, pinned in one
    lookup with every near node on one side and every far node on the other:
    one lookup per hop would be thousands of lookups, each with its callback
    to register and merge. Its ``pairs`` hold gandalf to the hops themselves
    rather than the edges between every near and every far node; a server
    that ignores them returns those too, which no path uses and the orphan
    filter drops.
    """
    lookups = [one_hop([source], [target], parameters, True)]
    if node_paths:
        first = sorted({path[1] for path in node_paths})
        last = sorted({path[-2] for path in node_paths})
        lookups.append(
            one_hop([source], first, {**parameters, "subclass_qnodes": ["n0"]}, True)
        )
        lookups.append(
            one_hop(last, [target], {**parameters, "subclass_qnodes": ["n1"]}, True)
        )
    hops = set()
    for path in node_paths:
        if len(path) > 3:
            hops.add((path[1], path[2]))
        if len(path) > 4:
            hops.add((path[-2], path[-3]))
    if hops:
        near = sorted({u for u, _ in hops})
        far = sorted({v for _, v in hops})
        pairs = [list(hop) for hop in sorted(hops)]
        lookups.append(one_hop(near, far, {**parameters, "pairs": pairs}, False))
    return lookups


def build_paths(message, plan, logger: logging.Logger):
    """Turn the search's node paths into TRAPI paths over the looked-up edges.

    A hop is every edge between its two nodes. At an endpoint that includes
    gandalf's inferred edges from the endpoint's subclass children, each
    supported by the child's edge and its subclass_of edge. A path with a hop
    that came back empty is dropped.
    """
    kgraph = message.get("knowledge_graph") or {"nodes": {}, "edges": {}}
    nodes, edges = kgraph["nodes"], kgraph["edges"]
    aux_graphs = message.get("auxiliary_graphs") or {}
    source, target = plan["source"], plan["target"]

    by_pair = defaultdict(list)
    for edge_id, edge in edges.items():
        if edge["predicate"] not in ONTOLOGY_PREDICATES:
            by_pair[frozenset((edge["subject"], edge["object"]))].append(edge_id)

    def path_edges(path):
        """The path's edges, or None and the first hop that has none."""
        found = []
        for hop, (u, v) in enumerate(pairwise(path)):
            hop_edges = by_pair.get(frozenset((u, v)))
            if not hop_edges:
                return None, hop
            found.extend(hop_edges)
        return list(dict.fromkeys(found)), None

    category = plan["intermediate_category"]
    # The node paths' scores, where the path graph gave them
    scores = plan.get("scores")
    analyses = []
    seen = set()
    dropped = Counter()
    first_missing = None
    # The direct edge is the one-hop path, first.
    for index, path in enumerate([[source, target], *plan["node_paths"]]):
        intermediates = tuple(path[1:-1])
        if intermediates in seen:
            continue
        seen.add(intermediates)
        if category is not None and category != "biolink:NamedThing":
            if not any(
                category in (nodes.get(node, {}).get("categories") or [])
                for node in intermediates
            ):
                continue
        edge_ids, missing = path_edges(path)
        if edge_ids is None:
            if len(path) == 2:
                dropped["direct"] += 1
            elif missing == 0:
                dropped["at the source"] += 1
            elif missing == len(path) - 2:
                dropped["at the target"] += 1
            else:
                dropped["between intermediates"] += 1
            first_missing = first_missing or (path[missing], path[missing + 1])
            continue
        aux_id = f"p_{index}"
        aux_graphs[aux_id] = {"edges": edge_ids}
        analysis = {
            "resource_id": SOURCE,
            "path_bindings": {plan["path_key"]: make_binding([aux_id])},
        }
        if scores is not None:
            # The direct edge scores 1, as in score_paths
            analysis["score"] = scores[index - 1] if index else 1.0
        analyses.append(analysis)
    logger.info(
        f"Built {len(analyses)} paths from {len(edges)} edges; dropped "
        f"{dropped.total()} with a hop that has no edges {dict(dropped)}."
    )
    if first_missing:
        # Whether the hop's nodes are in the graph at all tells ids that do not
        # match it apart from a pair it holds no edge between.
        linked = set().union(*by_pair)
        u, v = first_missing
        logger.info(
            f"First hop with no edges: {u} ({'in' if u in linked else 'not in'} "
            f"the edges) - {v} ({'in' if v in linked else 'not in'} the edges)."
        )

    message["knowledge_graph"] = kgraph
    message["results"] = []
    if analyses:
        message["auxiliary_graphs"] = aux_graphs
        message["results"] = [
            {
                "node_bindings": {
                    plan["subject_key"]: make_binding([source]),
                    plan["object_key"]: make_binding([target]),
                },
                "analyses": analyses,
            }
        ]


def build_paths_task(response_id: str, plan: dict, log_level: int) -> list[dict]:
    """Process-pool entrypoint: build the paths into the merged response and
    save it, returning this child's log records for the parent."""
    query_log_handler = QueryLogger().log_handler
    logger = get_worker_logger(f"{STREAM}.worker.{os.getpid()}")
    logger.setLevel(log_level)
    logger.addHandler(query_log_handler)
    try:
        response = get_message_sync(response_id)
        build_paths(response["message"], plan, logger)
        filter_kgraph_orphans(response, logger)
        save_response_sync(response_id, response)
        return query_log_handler.drain()
    finally:
        logger.removeHandler(query_log_handler)


# --- answering from the path graph -------------------------------------------


def _load_path_graph():
    """This child's path graph, reranker and hop scores (None for a ranking
    that uses none), loaded once."""
    global _path_graph
    if _path_graph is None:
        import torch

        from shepherd_utils.aragorn_path_graph import PathGraph

        torch.set_num_threads(1)
        graph = PathGraph(PATH_GRAPH_DIR)
        hops = None
        if settings.pathfinder_ranking != "reranker":
            from shepherd_utils.aragorn_hop_scores import HopScores

            hops = HopScores(graph.directory / "hop_scores", graph)
        _path_graph = graph, graph.load_model(), hops
    return _path_graph


def _warm_path_graph() -> None:
    """Pool warmup: load the path graph, and search and score once so that
    everything is compiled before the first query."""
    graph, _, _ = _load_path_graph()
    busiest = np.argsort(-np.diff(graph.offsets))[:2].tolist()
    if len(busiest) == 2:
        path_graph_answer(*busiest, 1000, None, 1, 1)


def path_graph_search(source, target, max_paths):
    """Process-pool entrypoint: ``search_paths`` on the path graph, for a
    workflow that scores its paths itself."""
    from shepherd_utils.aragorn_path_graph import search

    graph, _, _ = _load_path_graph()
    paths = search(graph, source, target, max_paths)
    found = [
        nodes[: hops + 1]
        for nodes, hops in zip(paths.nodes.tolist(), paths.hops.tolist())
    ]
    return found, len(found)


def path_graph_answer(source, target, max_paths, category, keep, threads):
    """Process-pool entrypoint: the best paths as node indexes, their scores,
    how many were scored, and for the log the seconds the run took, those of
    the search, and the pages read from disk. Any number of those means the path graph was not
    in memory, which makes a run many times slower."""
    from shepherd_utils.aragorn_hop_scores import rank

    graph, model, hops = _load_path_graph()
    started = time.monotonic()
    reads = resource.getrusage(resource.RUSAGE_SELF).ru_majflt
    paths, scores, scored, searched = rank(
        settings.pathfinder_ranking,
        graph,
        model,
        hops,
        source,
        target,
        max_paths,
        settings.pathfinder_survivors,
        category,
        keep,
        threads,
    )
    found = [
        nodes[: hops + 1]
        for nodes, hops in zip(paths.nodes.tolist(), paths.hops.tolist())
    ]
    reads = resource.getrusage(resource.RUSAGE_SELF).ru_majflt - reads
    ran = time.monotonic() - started
    return found, scores.tolist(), scored, (ran, searched, reads)


@contextlib.contextmanager
def score_threads():
    """How many threads this query's scoring should use: all of them while it
    is alone, and its share of them otherwise. Four queries on a thread each
    take fewer CPU-seconds than one after another on four."""
    global _scoring
    _scoring += 1
    try:
        yield max(1, min(MAX_SCORE_THREADS, available_cpu_count() // _scoring))
    finally:
        _scoring -= 1


def analyses_wanted(task) -> Optional[int]:
    """How many paths the query's workflow keeps, or None where it is not the
    one the path graph answers whole."""
    workflow = json.loads(task[1].get("workflow") or "null") or []
    if [operation.get("id") for operation in workflow] != WHOLE_WORKFLOW:
        return None
    if operation_parameters(workflow[2]).get("ascending_or_descending") == "ascending":
        return None
    return operation_parameters(workflow[3]).get("max_analyses", 500)


async def fetch_edges(lookups: list[dict], timeout: float) -> list[bytes]:
    """Every lookup's answer, as Retriever sent it. A lookup that fails fails
    the query: without its edges every path would be dropped."""

    async def fetch(client, lookup):
        response = await client.post(
            settings.sync_kg_retrieval_url,
            content=orjson.dumps(lookup),
            headers={"Content-Type": "application/json"},
        )
        response.raise_for_status()
        return response.content

    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            return await asyncio.gather(*(fetch(client, each) for each in lookups))
    except httpx.HTTPError as e:
        raise QueryError(
            f"A lookup to the retrieval service failed: {type(e).__name__}",
            status_code=502,
        ) from e


def merge_answers(answers: list[bytes], query_graph: dict, logger):
    """One message holding every lookup's edges, nodes and support graphs, and
    the log entries that came with them."""
    logs: list[dict] = []
    kgraph = {"nodes": {}, "edges": {}}
    aux_graphs: dict = {}
    for number, answer in enumerate(answers, 1):
        response = orjson.loads(answer)
        logs += take_callback_logs(
            response, f"lookup {number}", logger.getEffectiveLevel(), logger
        )
        message = response.get("message") or {}
        found = message.get("knowledge_graph") or {}
        merge_kgraph(
            kgraph,
            {"nodes": found.get("nodes") or {}, "edges": found.get("edges") or {}},
            SOURCE,
            logger,
        )
        for aux_id, aux_graph in (message.get("auxiliary_graphs") or {}).items():
            held = aux_graphs.setdefault(aux_id, aux_graph)
            if held is not aux_graph:
                held["edges"] = list(dict.fromkeys(held["edges"] + aux_graph["edges"]))
    message = {
        "query_graph": query_graph,
        "knowledge_graph": kgraph,
        "auxiliary_graphs": aux_graphs,
    }
    return message, logs


def build_answer_task(
    response_id: str, answers: list[bytes], query_graph, plan, keep, log_level
) -> list[dict]:
    """Process-pool entrypoint: the finished answer from the lookups' answers,
    saved. Returns Retriever's log records and this child's for the parent."""
    with pool_task_logger(STREAM, log_level) as (logger, handler):
        message, logs = merge_answers(answers, query_graph, logger)
        build_paths(message, plan, logger)
        for result in message["results"]:
            # Best first already: the direct edge, then by score
            del result["analyses"][keep:]
        response = {"message": message}
        filter_kgraph_orphans(response, logger)
        save_response_sync(response_id, response)
        return logs + handler.drain()


async def answer_from_path_graph(
    task, query_graph, plan, parameters, keep, logger: logging.Logger
) -> str:
    """The whole answer in one step: search and score, look up the kept paths'
    edges in full, build and save. The workflow ends here."""
    response_id = task[1]["response_id"]
    loop = asyncio.get_running_loop()
    source, target = plan["source"], plan["target"]
    plan["node_paths"], plan["scores"] = [], []
    if source in NODE_INDEX and target in NODE_INDEX:
        with tracer.start_as_current_span("aragorn.pathfinder.search") as span:
            started = time.monotonic()
            with score_threads() as threads:
                found, plan["scores"], scored, spent = await SCORE_POOL.run(
                    loop,
                    path_graph_answer,
                    NODE_INDEX[source],
                    NODE_INDEX[target],
                    MAX_PATHS,
                    plan["intermediate_category"],
                    keep + SPARE_PATHS,
                    threads,
                )
            took = time.monotonic() - started
            ran, searched, reads = spent
            span.set_attribute("paths", scored)
            span.set_attribute("waited_seconds", took - ran)
            span.set_attribute("searched_seconds", searched)
            span.set_attribute("disk_reads", reads)
        plan["node_paths"] = [[NODE_CURIES[node] for node in path] for path in found]
        logger.info(
            f"Scored {scored} paths and kept {len(found)} in {took:.2f}s: waited "
            f"{took - ran:.2f}s, searched for {searched:.2f}s, then scored for "
            f"{ran - searched:.2f}s on {threads} thread(s), with {reads} reads "
            "from disk."
        )
    else:
        logger.warning(
            f"{source} or {target} is not in the path graph; "
            "looking up the direct edge only."
        )
    lookups = edge_lookups(
        plan["node_paths"],
        source,
        target,
        {
            "timeout": parameters["timeout"],
            "tiers": [settings.default_data_tier],
            "tier_fallback": False,
            "exclude_results": True,
        },
    )
    with tracer.start_as_current_span("aragorn.pathfinder.lookup"):
        started = time.monotonic()
        answers = await fetch_edges(lookups, lookup_wait_seconds(parameters))
        logger.info(
            f"{len(lookups)} edge lookups took {time.monotonic() - started:.2f}s."
        )
    with tracer.start_as_current_span("aragorn.pathfinder.build_paths"):
        entries = await POOL.run(
            loop,
            build_answer_task,
            response_id,
            answers,
            query_graph,
            plan,
            keep,
            logger.getEffectiveLevel(),
        )
    ingest_query_logs(logger, entries)
    # Everything after this step is done too.
    task[1]["workflow"] = json.dumps([{"id": STREAM}])
    return json.dumps({})


async def shadowfax(task, logger: logging.Logger) -> str:
    """Processes pathfinder queries. Middle-first search over the backbone
    finds the paths as nodes, retriever returns the edges for every hop they
    take, and once all of those lookups are merged the paths are built from
    them."""
    # given a task, get the message from the db
    query_id = task[1]["query_id"]
    response_id = task[1]["response_id"]
    metadata = json.loads(task[1]["metadata"])
    message = await get_message(query_id, logger)
    parameters = message.get("parameters") or {}
    parameters["timeout"] = parameters.get("timeout", settings.lookup_timeout)

    if metadata.get("rehydrate"):
        # do rehydration
        response = await get_message(response_id, logger)
        parameters["rehydrate"] = parameters.get("rehydrate", True)
        response["parameters"] = parameters
        logger.debug(
            f"""Sending pathfinder rehydration to {settings.kg_rehydrate_url}."""
        )
        with tracer.start_as_current_span("aragorn.pathfinder.rehydrate") as span:
            span.set_attribute("query.id", query_id)
            async with httpx.AsyncClient(timeout=210) as client:
                # send a sync rehydrate query that "should" be very quick
                # orjson both ways: httpx's ``json=`` and ``.json()`` are the
                # stdlib's, several times slower on a response this size.
                rehydrated_response = await client.post(
                    settings.kg_rehydrate_url,
                    content=orjson.dumps(response),
                    headers={"Content-Type": "application/json"},
                )
                del response
                rehydrated_response.raise_for_status()
                response_json = orjson.loads(rehydrated_response.content)
                await save_response(response_id, response_json, logger)
                return json.dumps({})

    qgraph = message["message"]["query_graph"]
    pinned_node_ids = [
        node["ids"][0] for node in qgraph["nodes"].values() if node.get("ids")
    ]
    if len(set(pinned_node_ids)) != 2:
        raise Exception("Pathfinder queries require two pinned nodes.")
    path_key, qpath = next(iter(qgraph["paths"].items()))
    constraints = qpath.get("constraints") or []
    if len(constraints) > 1:
        raise Exception("Pathfinder queries do not support multiple constraints.")
    intermediate_categories = (
        (constraints[0].get("required_intermediate_categories") or [])
        if constraints
        else []
    )
    if len(intermediate_categories) > 1:
        raise Exception(
            "Pathfinder queries do not support multiple intermediate categories"
        )
    source = qgraph["nodes"][qpath["subject"]]["ids"][0]
    target = qgraph["nodes"][qpath["object"]]["ids"][0]

    plan = {
        "source": source,
        "target": target,
        "path_key": path_key,
        "subject_key": qpath["subject"],
        "object_key": qpath["object"],
        "intermediate_category": (
            intermediate_categories[0] if intermediate_categories else None
        ),
    }
    if SCORE_POOL is not None:
        keep = analyses_wanted(task)
        if keep is not None:
            return await answer_from_path_graph(
                task, qgraph, plan, parameters, keep, logger
            )

    lookup_parameters = {
        "timeout": parameters["timeout"],
        "tiers": [settings.default_data_tier],
        # tier 1 would expand every pinned node and cannot dehydrate
        "tier_fallback": False,
        "dehydrated": True,
        # the paths are built from the knowledge graph alone, and merging
        # drops a lookup's results anyway
        "exclude_results": True,
    }

    node_paths = []
    if source in NODE_INDEX and target in NODE_INDEX:
        with tracer.start_as_current_span("aragorn.pathfinder.search") as span:
            ends = NODE_INDEX[source], NODE_INDEX[target]
            if SCORE_POOL is not None:
                paths, middles = await SCORE_POOL.run(
                    asyncio.get_running_loop(), path_graph_search, *ends, MAX_PATHS
                )
            else:
                paths, middles = await POOL.run(
                    asyncio.get_running_loop(),
                    search_paths,
                    SEARCH_GRAPH_DIR,
                    *ends,
                    MAX_PATHS,
                )
            span.set_attribute("paths", len(paths))
        node_paths = [[NODE_CURIES[node] for node in path] for path in paths]
        logger.info(
            f"Backbone search found {len(node_paths)} paths over {middles} middles."
        )
    else:
        logger.warning(
            f"{source} or {target} is not on the backbone; "
            "looking up the direct edge only."
        )

    lookups = edge_lookups(node_paths, source, target, lookup_parameters)
    logger.info(f"Sending {len(lookups)} edge lookups to {settings.kg_retrieval_url}")
    await submit_lookups(
        lookups,
        query_id,
        "aragorn",
        logger,
        span_name="aragorn.pathfinder.lookup",
        log_level=logging.DEBUG,
    )
    await wait_for_callbacks(
        query_id, response_id, lookup_wait_seconds(parameters), logger
    )

    plan["node_paths"] = node_paths
    with tracer.start_as_current_span("aragorn.pathfinder.build_paths"):
        entries = await POOL.run(
            asyncio.get_running_loop(),
            build_paths_task,
            response_id,
            plan,
            logger.getEffectiveLevel(),
        )
    handler = get_query_handler(logger)
    if handler is not None and entries:
        handler.ingest(entries)

    return json.dumps({"rehydrate": True})


async def process_task(task, parent_ctx, logger: logging.Logger, limiter):
    """Process a given task and ACK in redis."""

    async def _run(task, logger):
        metadata = await shadowfax(task, logger)
        task[1]["metadata"] = metadata

    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, _run)


def load_nodes_from_path_graph() -> None:
    """The path graph's nodes, its arrays read into the page cache, and the
    pool that searches it."""
    global NODE_CURIES, NODE_INDEX, SCORE_POOL
    from shepherd_utils.aragorn_path_graph import PathGraph

    graph = PathGraph(PATH_GRAPH_DIR)
    NODE_CURIES = graph.curies()
    NODE_INDEX = {curie: index for index, curie in enumerate(NODE_CURIES)}
    started = time.monotonic()
    graph.read_through()
    if settings.pathfinder_ranking != "reranker":
        from shepherd_utils.aragorn_hop_scores import HopScores

        HopScores(graph.directory / "hop_scores", graph).read_through()
        LOGGER.info(f"{STREAM}: ranking paths by {settings.pathfinder_ranking}.")
    LOGGER.info(
        f"{STREAM}: path graph over {len(NODE_CURIES)} nodes (release "
        f"{graph.config.get('release')}), read in {time.monotonic() - started:.1f}s; "
        f"{available_cpu_count()} CPU(s), {platform.machine()}."
    )
    # A run for each CPU at most, on fewer threads the more there are
    # (score_threads).
    SCORE_POOL = ProcessPoolManager(
        max(1, available_cpu_count()),
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="aragorn.pathfinder scoring pool",
        task_timeout=settings.pool_task_timeout_sec,
        warmup=prewarm(_warm_path_graph),
    )


def load_nodes_from_search_graph() -> None:
    """The search graph's nodes, and its arrays read into the page cache."""
    global NODE_CURIES, NODE_INDEX
    # In the parent, before any pool child maps the files.
    ensure_pathfinder_search_graph(LOGGER)
    NODE_CURIES = (Path(SEARCH_GRAPH_DIR) / "nodes.txt").read_text().splitlines()
    NODE_INDEX = {curie: index for index, curie in enumerate(NODE_CURIES)}
    offsets, _, _ = load_search_graph(SEARCH_GRAPH_DIR)
    if len(offsets) != len(NODE_CURIES) + 1:
        raise RuntimeError(
            f"{SEARCH_GRAPH_DIR} holds {len(offsets) - 1} nodes in its CSR but "
            f"{len(NODE_CURIES)} in nodes.txt"
        )
    seconds = read_search_graph(SEARCH_GRAPH_DIR)
    LOGGER.info(
        f"{STREAM}: search graph over {len(NODE_CURIES)} nodes, read in "
        f"{seconds:.1f}s."
    )


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    global POOL
    if ensure_pathfinder_path_graph(LOGGER):
        load_nodes_from_path_graph()
    else:
        load_nodes_from_search_graph()
    # The search and the path building are CPU-bound; the waits between them
    # are not, so more tasks run than there are pool workers.
    max_workers = resolve_pool_workers(TASK_LIMIT, LOGGER)
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    POOL = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="aragorn.pathfinder process pool",
        task_timeout=settings.pool_task_timeout_sec,
        warmup=prewarm(),
    )
    await run_poll_loop(STREAM, GROUP, CONSUMER, TASK_LIMIT, process_task)


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
