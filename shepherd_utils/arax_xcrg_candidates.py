"""Narrow xCRG's two-hop queries to the candidates that can reach the top 500.

An inferred MVP2 query asks Retriever for every chemical that reaches the
pinned gene through one of 487 transcription factors, then scores the tens of
thousands it gets back and keeps 500. The score of each is a sum over the
edges that support it, and an edge's term depends only on that edge, so
``shepherd_utils/arax_xcrg_graph.py`` can score the graph's edges once per
release and say which chemicals those queries need to ask about.

``install`` puts that in the package's way: the direct (one-hop) query is sent
as it is, and each two-hop query is sent with its open end pinned to the
candidates -- the chemicals the direct query answered with, which are in the
answer whatever the search graph says, and the best of those the search graph
found. The package then parses, merges and ranks a fraction of what it does
now, and Retriever gets a query with every end pinned.

The answer is meant to be the same one; ``arax_xcrg_graph`` says what makes it
so, and what would not. One thing is this module's: pinning a query node makes
Retriever expand it by one subclass hop, which would fold a candidate's
subclass children into the candidate and give it support edges it does not
have today. So the queries carry gandalf's ``subclass_qnodes``, which holds
the expansion to the nodes the package itself pins. Retriever echoes the
parameters it was given; when the echo comes back without them, and some
candidate does have a child with a path of its own, ``stats`` says so and the
worker logs it.
"""

import logging
import time

from shepherd_utils import arax_xcrg_graph

logger = logging.getLogger(__name__)

# What the package names its middle node (xcrg.constants.TF_QNODE_ID)
TF_QNODE_ID = "tf"

_installed = False
# (module, name, the package's own function) of everything replaced
_replaced: list[tuple[object, str, object]] = []
_settings: dict = {}
# This query's narrowing
_state: dict = {}


def install(directory: str, limit: int) -> bool:
    """Put the narrowing in place (once per process). Returns whether it is;
    False leaves the package as it is, which it also does when the directory
    holds no search graph."""
    global _installed
    if _installed:
        return True
    graph = arax_xcrg_graph.open_graph(directory)
    if graph is None:
        return False
    problems = arax_xcrg_graph.check_release(graph, _package_version())
    if problems:
        for problem in problems:
            logger.warning("xCRG's candidates are not narrowed: %s", problem)
        return False
    from xcrg import retriever

    _settings.update(graph=graph, limit=limit)
    _replaced.append((retriever, "run_sync_lookup", retriever.run_sync_lookup))
    retriever.run_sync_lookup = _narrowing(retriever.run_sync_lookup)
    _replaced.append(
        (
            retriever,
            "_get_trapi_response_from_retriever",
            retriever._get_trapi_response_from_retriever,
        )
    )
    retriever._get_trapi_response_from_retriever = _watching(
        retriever._get_trapi_response_from_retriever
    )
    logger.info(
        "xCRG's two-hop queries are narrowed with %s (%s nodes, %s qualified "
        "edges, release %s), keeping %s candidates",
        directory,
        f"{graph.meta['nodes']:,}",
        f"{graph.meta['qualified_edges']:,}",
        graph.release,
        limit,
    )
    _installed = True
    return True


def replaced() -> list[tuple[object, str, object]]:
    """(module, name, the package's own function) for each replacement, so a
    test or benchmark can put the package's back."""
    return list(_replaced)


def reset() -> None:
    """Start a query's narrowing from nothing."""
    _state.clear()


def stats() -> dict:
    """What this query's narrowing did, as span attributes."""
    if not _state.get("asked"):
        return {}
    out = {
        "arax.xcrg.candidates.considered": _state.get("considered", 0),
        "arax.xcrg.candidates.kept": _state.get("kept", 0),
        "arax.xcrg.candidates.direct": _state.get("direct", 0),
        "arax.xcrg.candidates.pinned": len(_state.get("ids") or ()),
        "arax.xcrg.candidates.ms": _state.get("seconds", 0.0) * 1000,
        "arax.xcrg.candidates.narrowed": bool(_state.get("narrowed")),
    }
    if _state.get("reason"):
        out["arax.xcrg.candidates.reason"] = _state["reason"]
    if _state.get("unexpanded_children"):
        out["arax.xcrg.candidates.unexpanded_children"] = _state["unexpanded_children"]
    return out


def _package_version() -> str | None:
    from importlib import metadata

    try:
        return metadata.version("catrax-xcrg")
    except metadata.PackageNotFoundError:
        return None


def _narrowing(original):
    """The package's ``run_sync_lookup``, sending a two-hop query with its
    open end pinned to this query's candidates."""

    async def run_sync_lookup(ctx, progress, query):
        from xcrg import trapi

        qgraph = query.message.query_graph
        two_hop = bool(qgraph) and trapi.is_two_hop_query(qgraph)
        if two_hop:
            _narrow(ctx, query, qgraph)
        response = await original(ctx, progress, query)
        if not two_hop:
            _remember_direct(ctx, response)
        return response

    return run_sync_lookup


def _watching(original):
    """The package's own call to Retriever, watched for what the answer says
    about itself. The response ``run_sync_lookup`` returns is the package's
    own, rebuilt from the results it kept, so the release and the echoed
    parameters are read here, where the answer arrives."""

    async def get_trapi_response_from_retriever(ctx, progress, cache, query):
        status, response = await original(ctx, progress, cache, query)
        if "release" not in _state:
            _state["release"] = _release_of(response)
        _check_echo(response)
        return status, response

    return get_trapi_response_from_retriever


def _remember_direct(ctx, response) -> None:
    """The answers of the direct query, which are in the final answer whatever
    the search graph says -- and the knowledge graph release they came from,
    which the scores have to be of."""
    from xcrg import trapi

    answer_qid = ctx.get_answer_qid()
    found = {
        curie
        for result in response.message.results_list
        if (curie := trapi.get_bound_node_curie(result, answer_qid))
    }
    _state["from_direct"] = found


def _release_of(response) -> str | None:
    """The knowledge graph release a Retriever answer says it is of, when it is
    not the one the search graph was built from."""
    versions = getattr(response, "data_release_versions", None) or {}
    if not isinstance(versions, dict):
        versions = getattr(versions, "__dict__", {}) or {}
    release = arax_xcrg_graph.other_release(
        _settings["graph"], {"data_release_versions": versions}
    )
    if release:
        graph = _settings["graph"]
        logger.warning(
            "Retriever answered from the %s release of the knowledge graph and "
            "the search graph in %s was built from %s; xCRG's queries are not "
            "narrowed until it is built again",
            release,
            graph.directory,
            graph.release,
        )
    return release


def _narrow(ctx, query, qgraph) -> None:
    """Pin the open end of a two-hop query to this query's candidates."""
    if "ids" not in _state:
        _state["asked"] = True
        started = time.perf_counter()
        try:
            _find(ctx)
        except Exception as error:  # a query answered unnarrowed is still right
            logger.warning("xCRG's candidates could not be found: %s", error)
            _state["ids"] = []
            _state["reason"] = f"{type(error).__name__}: {error}"
        _state["seconds"] = time.perf_counter() - started
    ids = _state.get("ids")
    if not ids:
        return
    answer_qid = ctx.get_answer_qid()
    qnode = qgraph.nodes.get(answer_qid)
    if qnode is None:
        return
    qnode.ids = list(ids)
    # Retriever expands every pinned node by a subclass hop; these are the
    # ones the package pins itself (see this module's docstring)
    pinned_qid = ctx.object_qid if answer_qid == ctx.subject_qid else ctx.subject_qid
    if query.parameters is not None:
        query.parameters.subclass_qnodes = [pinned_qid, TF_QNODE_ID]


def _find(ctx) -> None:
    """This query's candidates: the direct query's answers and the best the
    search graph found."""
    from xcrg import trapi

    graph = _settings["graph"]
    if _state.get("release"):
        _state["ids"] = []
        _state["reason"] = f"Retriever answered from the {_state['release']} release"
        return
    answer_qid = ctx.get_answer_qid()
    pinned_qid = ctx.object_qid if answer_qid == ctx.subject_qid else ctx.subject_qid
    pinned_qnode = ctx.query_graph.nodes[pinned_qid]

    def qualifier(name):
        return (
            trapi.get_qualifier_value(ctx.query_edge, f"biolink:{name}") or ""
        ).lower()

    found = arax_xcrg_graph.candidates(
        graph,
        pinned=pinned_qnode.ids_list[0],
        pinned_is_subject=pinned_qid == ctx.subject_qid,
        aspect=qualifier("object_aspect_qualifier"),
        direction=qualifier("object_direction_qualifier"),
        answer_categories=ctx.query_graph.nodes[answer_qid].categories_list,
        factor_curies=ctx.tf_list,
        limit=_settings["limit"],
    )
    from_direct = _state.get("from_direct") or set()
    _state.update(
        considered=found.considered,
        kept=found.kept,
        direct=len(from_direct),
        narrowed=found.narrowed,
    )
    if found.reason:
        _state["reason"] = found.reason
    if not found.narrowed:
        _state["ids"] = []
        return
    ids = list(found.curies)
    ids.extend(sorted(from_direct.difference(ids)))
    _state["ids"] = ids
    _state["unexpanded_children"] = _foldable(graph, ids)


def _foldable(graph, ids) -> int:
    """How many of the pinned candidates have a subclass child that is a
    candidate too. Those are the ones whose answer would change if Retriever
    expanded the node we pin (see this module's docstring)."""
    pinned = set(ids)
    count = 0
    for curie in ids:
        node = graph.index(curie)
        if node is None:
            continue
        for child in graph.children(node).tolist():
            if graph.curie(child) in pinned:
                count += 1
                break
    return count


def _check_echo(response) -> None:
    """Whether Retriever answered a query it expanded by subclass after all."""
    if _state.get("echo_checked") or not _state.get("ids"):
        return
    _state["echo_checked"] = True
    parameters = getattr(response, "parameters", None)
    if isinstance(parameters, dict):
        honoured = bool(parameters.get("subclass_qnodes"))
    else:
        honoured = bool(getattr(parameters, "subclass_qnodes", None))
    if honoured:
        _state["unexpanded_children"] = 0
        return
    children = _state.get("unexpanded_children") or 0
    if children:
        logger.warning(
            "Retriever did not echo subclass_qnodes, and %s of the pinned "
            "candidates have a candidate subclass child: their results may "
            "carry support edges an unnarrowed query would not give them",
            children,
        )
