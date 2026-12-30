"""Arax ARA Pathfinder module."""

import asyncio
import json
import logging
import os
import resource
import tempfile
import time
import uuid
from pathlib import Path

import httpx
import orjson
from biolink_helper_pkg import BiolinkHelper
from opentelemetry import context as otel_context
from pathfinder.Pathfinder import Pathfinder
from pathfinder.telemetry import child_bootstrap, flush_child, inject_context

from shepherd_utils import (
    arax_pathfinder_graph,
    arax_pathfinder_patches,
    process_usage,
)
from shepherd_utils.config import settings
from shepherd_utils.cpu import resolve_pool_workers
from shepherd_utils.data_download import (
    arax_blocked_list_path,
    arax_pathfinder_sqlite_paths,
    ensure_arax_blocked_list,
    ensure_arax_pathfinder_dbs,
    ensure_arax_pathfinder_search_graph,
)
from shepherd_utils.db import (
    get_message_sync,
    save_response_sync,
)
from shepherd_utils.trapi import BIOLINK_VERSION
from shepherd_utils.inject_shepherd_arax_provenance import (
    add_shepherd_arax_to_edge_sources,
)
from shepherd_utils.logger import (
    get_worker_logger,
    ingest_query_logs,
    pool_task_logger,
)
from shepherd_utils.otel import setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager
from shepherd_utils.shared import run_task_lifecycle, run_poll_loop

# Queue name
STREAM = "arax.pathfinder"
# Consumer group, most likely you don't need to change this.
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
# With a search graph, a query holds its pool child mostly to wait for Retriever
# (about 0.4 s, for 0.1-0.2 s of CPU), so one child per CPU would leave the CPUs
# idle. Without one, a query keeps more than a CPU busy.
SEARCHES_PER_CPU = 3
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)

# pathfinder.telemetry.child_bootstrap() (run inside the process-pool child, and
# again inside pathfinder's own nested BFS-leg pool) reads this raw env var
# directly -- it has no visibility into shepherd_utils.config. Derive it here
# from the same jaeger_host/jaeger_port settings.setup_tracer() uses instead of
# duplicating the endpoint as a literal in compose.yml, and gate it on
# otel_enabled so that switch controls pathfinder's tracing too, not just
# shepherd's. os.environ set here (in the parent, before ProcessPoolManager
# spawns children) is inherited by every child spawn -- including the nested
# one pathfinder's own BidirectionalPathFinder spins up -- so this one line
# covers both child_bootstrap() call sites. setdefault leaves room for an
# operator to point pathfinder at a different collector via a real
# OTEL_EXPORTER_OTLP_ENDPOINT env var.
if settings.otel_enabled:
    os.environ.setdefault(
        "OTEL_EXPORTER_OTLP_ENDPOINT", f"{settings.jaeger_host}:{settings.jaeger_port}"
    )

NUM_TOTAL_HOPS = 4
MAX_HOPS_TO_EXPLORE = 4
MAX_PATHFINDER_PATHS = 500
PRUNE_TOP_K = 75
NODE_DEGREE_THRESHOLD = 10000

BIOLINK_CACHE_DIR = "/tmp/biolink"

REHYDRATE_TIMEOUT_SEC = 30.0

# Per-child caches. Children are spawned once and reused for up to
# ``settings.pool_max_tasks_per_child`` tasks, so the blocked list and the
# Biolink model are parsed once per child instead of once per task (previously
# every task re-read the JSON and rebuilt the BiolinkHelper, and re-fetched the
# blocked list over HTTP). Only ``Pathfinder`` is still built per task, because
# it takes the task's logger.
_blocked_list_cache = None
_biolink_helper = None
_descendants_cache: dict = {}


def get_blocked_list(logger: logging.Logger):
    """``(blocked_curies, blocked_synonyms)``, parsed once per pool child."""
    global _blocked_list_cache
    if _blocked_list_cache is None:
        blocked_list_path = Path(arax_blocked_list_path())
        if not blocked_list_path.exists():
            # Startup fetch failed, or the volume was replaced under a
            # long-lived child.
            ensure_arax_blocked_list(logger)
        with open(blocked_list_path, "r") as file:
            json_block_list = json.load(file)
        synonyms = set(s.lower() for s in json_block_list["synonyms"])
        _blocked_list_cache = (set(json_block_list["curies"]), synonyms)
    return _blocked_list_cache


def load_biolink() -> BiolinkHelper:
    """The Biolink model, from the files cached in ``BIOLINK_CACHE_DIR``.

    ``BiolinkHelper`` writes those files in place when they are missing, so
    pool children starting together read each other's half-written ones. Here
    they are built in a directory of their own and moved in once whole.
    """
    cache = Path(BIOLINK_CACHE_DIR)
    if any(cache.glob(f"biolink_lookup_map_{BIOLINK_VERSION}_*.pickle")):
        return BiolinkHelper(BIOLINK_VERSION, BIOLINK_CACHE_DIR)
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache) as own:
        helper = BiolinkHelper(BIOLINK_VERSION, own)
        for path in Path(own).iterdir():
            path.replace(cache / path.name)
    return helper


def get_descendants(category: str):
    """Biolink descendants of ``category``, memoized per pool child."""
    global _biolink_helper
    if category not in _descendants_cache:
        if _biolink_helper is None:
            _biolink_helper = load_biolink()
        _descendants_cache[category] = set(_biolink_helper.get_descendants(category))
    return _descendants_cache[category]


def rehydrate(kg, rehydrate_url, logger):
    """POST the knowledge graph to the retriever and return the rehydrated one.

    Synchronous because it runs inside the process-pool child alongside the
    pathfinding, so the (potentially very large) knowledge graph never has to
    be pickled back to the parent or re-encoded on its event loop.
    """
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    payload = {
        "message": {"knowledge_graph": kg},
        "parameters": {"rehydrate": True, "tier": 0},
        "submitter": f"arax-pathfinder@{settings.server_maturity}",
    }

    try:
        with httpx.Client(timeout=REHYDRATE_TIMEOUT_SEC) as client:
            res = client.post(rehydrate_url, headers=headers, json=payload)
        res.raise_for_status()
        return res.json()["message"]["knowledge_graph"]

    except httpx.HTTPStatusError as http_err:
        logger.error(f"HTTP error occurred: {http_err}")
        if http_err.response.text:
            logger.error(f"Error details: {http_err.response.text}")
        raise
    except httpx.ConnectError as conn_err:
        logger.error(f"Connection error occurred: {conn_err}")
        raise
    except httpx.TimeoutException as timeout_err:
        logger.error(f"Timeout error occurred: {timeout_err}")
        raise
    except httpx.RequestError as req_err:
        logger.error(f"An unexpected error occurred: {req_err}")
        raise
    except json.JSONDecodeError:
        logger.error("Failed to parse the rehydrate response as JSON.")
        raise
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
        raise e


def parse_query_graph(qgraph):
    """Pull the pinned nodes and intermediate category out of the query graph.

    Raises ``ValueError`` on anything Pathfinder can't answer. Raising (rather
    than returning a status code, which the old caller discarded) lets
    ``run_task_lifecycle`` record the failure on the span and route the query to
    ``finish_query`` with an ERROR status, instead of continuing the workflow
    with no response message ever written.
    """
    pinned_node_keys = []
    pinned_node_ids = []
    for node_key, node in qgraph["nodes"].items():
        # Only pinned qnodes, so the keys line up with the ids.
        if node.get("ids", None) is not None:
            pinned_node_keys.append(node_key)
            pinned_node_ids.append(node["ids"][0])
    if len(set(pinned_node_ids)) != 2:
        raise ValueError("Pathfinder queries require two pinned nodes.")

    intermediate_categories = ["biolink:NamedThing"]
    path_key = next(iter(qgraph["paths"].keys()))
    qpath = qgraph["paths"][path_key]
    constraints = qpath.get("constraints", None) or []
    if len(constraints) > 1:
        raise ValueError("Pathfinder queries do not support multiple constraints.")
    if len(constraints) > 0:
        # TRAPI 2.0 renamed PathConstraint.intermediate_categories. It is
        # optional on a PathConstraint, so one without it constrains nothing.
        categories = constraints[0].get("required_intermediate_categories", None) or []
        if len(categories) > 1:
            raise ValueError(
                "Pathfinder queries do not support multiple intermediate categories"
            )
        if categories:
            intermediate_categories = categories

    return pinned_node_keys, pinned_node_ids, intermediate_categories


def lookup_edges(graph, paths, timeout, logger) -> dict:
    """The knowledge graph of every edge between the paths' neighbouring
    nodes, whole, from one Retriever query."""
    query = arax_pathfinder_graph.edge_lookup(
        paths, f"arax-pathfinder@{settings.server_maturity}", timeout
    )
    logger.info(f"Looking up the edges of {len(query['parameters']['pairs'])} pairs")
    with httpx.Client(timeout=timeout) as client:
        response = client.post(
            settings.sync_kg_retrieval_url,
            content=orjson.dumps(query),
            headers={"Content-Type": "application/json"},
        )
    response.raise_for_status()
    body = orjson.loads(response.content)
    served = arax_pathfinder_graph.other_release(graph, body)
    if served:
        logger.warning(
            f"The search graph was built from knowledge graph release {graph.release}, "
            f"and Retriever is serving {served}: paths through anything new in it are "
            "missing. Build the search graph again."
        )
    message = body["message"]
    return message.get("knowledge_graph") or {"nodes": {}, "edges": {}}


def search_scored_graph(
    graph, pinned_node_ids, pinned_node_keys, intermediate_categories, timeout, logger
):
    """What ``execute_pathfinding`` and ``rehydrate`` return, from the graph
    scored beforehand and one lookup of the edges its paths take."""
    source, target = (graph.index(curie) for curie in pinned_node_ids)
    paths = []
    with tracer.start_as_current_span("arax_pathfinder.search") as span:
        if source is None or target is None:
            missing = [c for c in pinned_node_ids if graph.index(c) is None]
            logger.warning(f"Not in the search graph, so no paths: {missing}")
        else:
            blocked_curies, blocked_synonyms = get_blocked_list(logger)
            found, joined = arax_pathfinder_graph.search(
                graph,
                source,
                target,
                get_descendants(intermediate_categories[0]),
                blocked_curies,
                blocked_synonyms,
                MAX_PATHFINDER_PATHS,
            )
            paths = [([graph.curie(n) for n in nodes], score) for nodes, score in found]
            span.set_attribute("arax_pathfinder.paths_joined", joined)
            logger.info(f"Kept {len(paths)} of {joined} paths")
        span.set_attribute("arax_pathfinder.paths", len(paths))
    knowledge_graph = {"nodes": {}, "edges": {}}
    if paths:
        with tracer.start_as_current_span("arax_pathfinder.lookup"):
            knowledge_graph = lookup_edges(
                graph, [p for p, _ in paths], timeout, logger
            )
    result, aux_graphs, knowledge_graph, dropped = arax_pathfinder_graph.package_result(
        paths, list(zip(pinned_node_keys, pinned_node_ids)), knowledge_graph
    )
    if dropped:
        logger.warning(
            f"Dropped {dropped} of {len(paths)} paths: Retriever has no edge for one "
            "of their hops. The search graph may be from another graph release."
        )
    return result, aux_graphs, knowledge_graph


def execute_pathfinding(
    pinned_node_ids, pinned_node_keys, intermediate_categories, logger
):
    blocked_curies, blocked_synonyms = get_blocked_list(logger)

    curie_ngd_path, node_degree_path = arax_pathfinder_sqlite_paths()
    # The neighbours' pmid_length and degrees from memory instead of a slow
    # read per neighbour; loaded here, before the pathfinder forks its two
    # search processes, so they share them.
    if arax_pathfinder_patches.install():
        arax_pathfinder_patches.load_pmid_lengths(curie_ngd_path)
        arax_pathfinder_patches.load_degrees(node_degree_path)
    pathfinder_instance = Pathfinder(
        f"retriever:{settings.sync_kg_retrieval_url}",
        f"sqlite:{curie_ngd_path}",
        f"sqlite:{node_degree_path}",
        blocked_curies,
        blocked_synonyms,
        logger,
        settings.server_maturity,
    )

    descendants = get_descendants(intermediate_categories[0])

    start = time.perf_counter()
    logger.info("Starting pathfinder.get_paths()")

    result, aux_graphs, knowledge_graph = pathfinder_instance.get_paths(
        pinned_node_ids[0],
        pinned_node_ids[1],
        pinned_node_keys[0],
        pinned_node_keys[1],
        NUM_TOTAL_HOPS,
        MAX_HOPS_TO_EXPLORE,
        MAX_PATHFINDER_PATHS,
        PRUNE_TOP_K,
        NODE_DEGREE_THRESHOLD,
        descendants,
    )

    elapsed = time.perf_counter() - start
    logger.info(f"pathfinder.get_paths() finished in {elapsed:.3f} seconds")

    return result, aux_graphs, knowledge_graph


def search_with_package(
    pinned_node_ids, pinned_node_keys, intermediate_categories, logger
):
    """The package's own search, which asks Retriever for each node it
    expands and scores its edges, and its edges in full."""
    with tracer.start_as_current_span("arax_pathfinder.search") as span:
        usage = process_usage.snapshot()
        children = resource.getrusage(resource.RUSAGE_CHILDREN)
        try:
            result, aux_graphs, knowledge_graph = execute_pathfinding(
                pinned_node_ids,
                pinned_node_keys,
                intermediate_categories,
                logger,
            )
        finally:
            for key, value in search_usage(usage, children).items():
                span.set_attribute(f"arax_pathfinder.process.{key}", value)
    with tracer.start_as_current_span("arax_pathfinder.rehydrate"):
        logger.info("Rehydrating knowledge graph with retriever")
        knowledge_graph = rehydrate(knowledge_graph, settings.kg_rehydrate_url, logger)
    return result, aux_graphs, knowledge_graph


def search_usage(usage: dict, children) -> dict[str, float]:
    """What the search cost, as span attributes without their prefix: this
    pool child's own counters and its container's (``process_usage``), and
    the CPU time of the two search processes the pathfinder ran and waited
    for. The pool child itself mostly waits; ``search_cpu_ms`` well under
    twice the wall time means the search processes were waiting too -- for a
    core, for Retriever, or for the disk."""
    out = process_usage.since(usage)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = (after.ru_utime + after.ru_stime) - (children.ru_utime + children.ru_stime)
    out["search_cpu_ms"] = cpu * 1000
    out["search_block_reads"] = after.ru_inblock - children.ru_inblock
    out["search_voluntary_switches"] = after.ru_nvcsw - children.ru_nvcsw
    out["search_involuntary_switches"] = after.ru_nivcsw - children.ru_nivcsw
    return out


def pathfinder_results(result, aux_graphs, qpath_key=None) -> tuple[list, dict]:
    """TRAPI 2.0 results and auxiliary graphs from what ``get_paths`` returns.

    catrax-pathfinder builds its result in its own (TRAPI 1.x-like) shape:
    node bindings as ``[{"id", "attributes"}]`` per qnode, an analysis's path
    bindings as ``[{"id"}]`` per qpath, aux graphs as ``{"edges",
    "attributes"}``. They are built here as 2.0 objects from those fields, as
    ``ARAX_connect.convert_to_trapi`` does for ARAX's ``connect``:

    - a NodeBinding / PathBinding is one ``{"ids": [...]}`` per qnode / qpath;
    - an AuxiliaryGraph is ``{"edges"}`` only, and one without edges is left
      out (2.0 requires edges), with the path bindings to it; an analysis left
      without path bindings is dropped, and a result left without analyses;
    - ARAX's ``id`` and ``essence`` stay on the Result (additional properties
      are allowed there, and ARAX's UI reads them);
    - path bindings are keyed by ``qpath_key``, the query's QPath: PathFinder
      always binds to a hard-coded ``"p0"``, which a query whose path has
      another key does not have;
    - a result without node bindings is dropped (2.0 requires at least one).
    """
    aux_graphs = aux_graphs or {}
    kept_aux_graphs = {
        key: {"edges": list(aux_graph["edges"])}
        for key, aux_graph in aux_graphs.items()
        if (aux_graph or {}).get("edges")
    }
    if result is None:
        return [], kept_aux_graphs
    analyses = []
    for analysis in result.get("analyses") or []:
        path_bindings = {}
        for key, bindings in (analysis.get("path_bindings") or {}).items():
            ids = [b["id"] for b in bindings or [] if b["id"] in kept_aux_graphs]
            if ids:
                key = qpath_key or key
                prior = path_bindings.get(key, {}).get("ids", [])
                path_bindings[key] = {"ids": list(dict.fromkeys(prior + ids))}
        if not path_bindings:
            continue
        trapi_analysis = {
            "resource_id": analysis["resource_id"],
            "path_bindings": path_bindings,
        }
        if analysis.get("score") is not None:
            trapi_analysis["score"] = analysis["score"]
        analyses.append(trapi_analysis)
    node_bindings = {
        qnode_key: {"ids": list(dict.fromkeys(b["id"] for b in bindings))}
        for qnode_key, bindings in (result.get("node_bindings") or {}).items()
        if bindings
    }
    if not analyses or not node_bindings:
        return [], kept_aux_graphs
    trapi_result = {"node_bindings": node_bindings, "analyses": analyses}
    if result.get("id") is not None:
        trapi_result = {"id": result["id"], **trapi_result}
    trapi_result["essence"] = "result"
    return [trapi_result], kept_aux_graphs


def arax_pathfinder_task(
    query_id: str,
    response_id: str,
    otel_carrier: dict,
    log_level: int = logging.INFO,
) -> list[dict]:
    """Process-pool entrypoint: load, search, rehydrate, and save in the child.

    Only the two small ids cross the process-pool boundary; the (potentially
    very large) message is read from Redis, searched over, and written back
    inside the child. That keeps the payload off the parent's heap and, more
    importantly, keeps the graph search off the parent's event loop -- it used
    to run via ``asyncio.to_thread``, where the GIL meant a handful of
    concurrent searches could starve the heartbeat past HEARTBEAT_TTL_SEC and
    get a live worker's tasks reclaimed out from under it (matching
    aragorn_score / arax_rank).

    The task's logger can't cross the boundary either (it isn't picklable), so
    the child logs at the task's ``log_level`` through its own logger and
    returns the formatted records, oldest-first, for the parent to fold into
    the query's logs.
    """
    start = time.time()
    _, parent_ctx = child_bootstrap(otel_carrier)
    otel_token = otel_context.attach(parent_ctx)
    try:
        with pool_task_logger(STREAM, log_level) as (logger, query_log_handler):
            _arax_pathfinder_task(query_id, response_id, logger, start)
            return query_log_handler.drain()
    finally:
        otel_context.detach(otel_token)
        flush_child()


def _arax_pathfinder_task(
    query_id: str, response_id: str, logger: logging.Logger, start: float
) -> None:
    with tracer.start_as_current_span("arax_pathfinder.load_message"):
        message = get_message_sync(query_id)
        parameters = message.get("parameters") or {}
        parameters["timeout"] = parameters.get("timeout", settings.lookup_timeout)
        parameters["tiers"] = parameters.get("tiers") or [0]
        message["parameters"] = parameters

        pinned_node_keys, pinned_node_ids, intermediate_categories = parse_query_graph(
            message["message"]["query_graph"]
        )

    try:
        graph = arax_pathfinder_graph.open_graph(
            settings.arax_pathfinder_search_graph_dir
        )
        if graph is not None:
            result, aux_graphs, knowledge_graph = search_scored_graph(
                graph,
                pinned_node_ids,
                pinned_node_keys,
                intermediate_categories,
                parameters["timeout"],
                logger,
            )
        else:
            result, aux_graphs, knowledge_graph = search_with_package(
                pinned_node_ids, pinned_node_keys, intermediate_categories, logger
            )
    except Exception as e:
        # Let the failure reach run_task_lifecycle, which records it on the span
        # and routes the query to finish_query with an ERROR status. Previously
        # this saved a non-TRAPI {"status": "error"} blob and reported success,
        # so the bogus payload flowed on down the workflow.
        logger.error(
            f"PathFinder failed to find paths between {pinned_node_keys[0]} and "
            f"{pinned_node_keys[1]}. Error message is: {e}"
        )
        raise

    with tracer.start_as_current_span("arax_pathfinder.save_response"):
        qpath_key = next(iter(message["message"]["query_graph"]["paths"]))
        res, aux_graphs = pathfinder_results(result, aux_graphs, qpath_key)
        if not isinstance(knowledge_graph, dict):
            knowledge_graph = {}
        knowledge_graph.setdefault("nodes", {})
        knowledge_graph.setdefault("edges", {})
        message["message"]["knowledge_graph"] = knowledge_graph
        if aux_graphs:
            message["message"]["auxiliary_graphs"] = aux_graphs
        else:
            message["message"].pop("auxiliary_graphs", None)
        message["message"]["results"] = res

        message = add_shepherd_arax_to_edge_sources(message)

        save_response_sync(response_id, message)
    logger.info(f"Task took {time.time() - start}")


async def process_task(task, parent_ctx, logger, limiter, loop, pool):
    """Process a given task and ACK in redis.

    Pathfinding is CPU-bound, so it is dispatched to a process pool while the
    span, wrap-up, and error handling are shared with every worker. Only the
    ids are handed to the child; the message load/save happen there (see
    ``arax_pathfinder_task``) so the payload never crosses the process boundary.

    Dispatch goes through ``pool`` (a ProcessPoolManager) so a child dying on an
    oversized message replaces the pool instead of poisoning it for good, and a
    search that runs away is time-bounded rather than holding its slot forever.
    """

    async def _run(task, logger):
        otel_carrier = inject_context()
        # Held no longer than the query can use the answer (#245).
        entries = await pool.run_within_budget(
            loop,
            task[1],
            "ARAX's pathfinder",
            arax_pathfinder_task,
            task[1]["query_id"],
            task[1]["response_id"],
            otel_carrier,
            logger.getEffectiveLevel(),
        )
        ingest_query_logs(logger, entries)

    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, _run)


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    # Ensure the two sqlite databases exist before any task tries to open them
    # (a first-run local `docker compose up` starts with the volume-mounted
    # directory empty). No-op once present -- which is the case in production,
    # where the data is mounted out of band. Note the "already present" check is
    # an exact match on ARAX_PATHFINDER_DBS_DIR plus the tier-versioned
    # filenames, so a deployment whose mount path or ARAX_PATHFINDER_TIER_VERSION
    # disagrees with those settings downloads the databases again rather than
    # using the mounted copies.
    ensure_arax_pathfinder_search_graph(LOGGER)
    graph = arax_pathfinder_graph.open_graph(settings.arax_pathfinder_search_graph_dir)
    if graph is None:
        LOGGER.warning(
            f"No search graph in {settings.arax_pathfinder_search_graph_dir}: scoring "
            "every query's edges as it runs, which is much slower. See the README."
        )
        ensure_arax_pathfinder_dbs(LOGGER)
    # Fetch the blocked-concept list once here rather than per task, so the pool
    # children only ever read it. It lives on the same volume as the sqlite dbs,
    # so this is a no-op after the first run.
    ensure_arax_blocked_list(LOGGER)
    if graph is None:
        # The files the pool children answer the pathfinder's neighbour lookups
        # from: written once per database file, which takes one pass over each.
        curie_ngd_path, node_degree_path = arax_pathfinder_sqlite_paths()
        arax_pathfinder_patches.ensure_pmid_lengths(curie_ngd_path, LOGGER)
        arax_pathfinder_patches.ensure_degrees(node_degree_path, LOGGER)
        arax_pathfinder_patches.ensure_mapped(curie_ngd_path, node_degree_path, LOGGER)
    else:
        started = time.perf_counter()
        size = graph.read_through()
        LOGGER.info(
            f"Searching {settings.arax_pathfinder_search_graph_dir}, built from "
            f"knowledge graph release {graph.release or 'unknown'}: {len(graph):,} "
            f"nodes, {len(graph.neighbors):,} scored neighbours; read {size / 1e9:.1f} "
            f"GB in {time.perf_counter() - started:.1f} s"
        )
    # Fetch the blocked-concept list once here rather than per task, so the pool
    # children only ever read it. It lives on the same volume as the sqlite dbs,
    # so this is a no-op after the first run.
    ensure_arax_blocked_list(LOGGER)
    # The same for the Biolink model, which every query needs.
    try:
        load_biolink()
    except Exception as e:
        LOGGER.warning(
            f"Could not load the Biolink model ({type(e).__name__}: {e}); "
            "the first queries will try again"
        )
    loop = asyncio.get_running_loop()
    # Size the pool by the pod's actual CPU allocation (cgroup limit), not
    # os.cpu_count() -- see aragorn_score.poll_for_tasks. Each child loads a full
    # message, so this also bounds peak memory. POOL_MAX_WORKERS overrides.
    max_workers = resolve_pool_workers(
        TASK_LIMIT, LOGGER, per_cpu=1 if graph is None else SEARCHES_PER_CPU
    )
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    pool = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="arax.pathfinder process pool",
        task_timeout=settings.pool_task_timeout_sec,
    )
    await run_poll_loop(
        STREAM,
        GROUP,
        CONSUMER,
        max_workers,
        lambda *task_args: process_task(*task_args, loop, pool),
        on_stop=pool.shutdown,
    )


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
