"""EXPERIMENT: xCRG's inferred lookup on plain dicts (docs/ARAX_EXPERIMENTS.md).

The ``catrax-xcrg`` package parses every Retriever answer into pydantic
objects, joins and ranks all of it, keeps the best ``max_results`` answers and
turns the result back into dicts. Here the answers stay the dicts orjson
parses, an edge is scored once, and only what the kept answers reference is
copied into the final graph.

The algorithm is the package's, step for step (the functions named in the
comments are its ``runner`` / ``ranking`` / ``ngd`` functions), and so is the
answer. Queries, scoring weights, stable ids and the NGD edge come from the
package itself. Sets are filled in the package's order: their iteration order
decides the order of edges in the answer.

``concurrency``: ``"package"`` sends Retriever the direct lookup, then one
sign template's TF batches, then the other's, as the package does; ``"all"``
sends every lookup at once.
"""

import asyncio
import copy
import json
import logging
import time
import uuid
from datetime import UTC, datetime
from operator import itemgetter

import httpx
import orjson
from translator_tom import Query
from xcrg import biolink, ngd, trapi
from xcrg.config import Config
from xcrg.constants import DIRECT_QEDGE_ID, TF_QNODE_ID, TP53_CURIE
from xcrg.context import Run_Context
from xcrg.pmid import get_pmid_connection
from xcrg.queries import build_one_hop_query, build_two_hop_query, validate_query
from xcrg.ranking import DEFAULT_SCORING_PARAMS, Evidence_Category
from xcrg.utilities import make_stable_id

SUPPORT_GRAPHS = "biolink:support_graphs"
SUBCLASS_OF = "biolink:subclass_of"

#: Seconds per phase of this process's last query
timings: dict[str, float] = {}


RETRY_DELAY = 1.0  # seconds before a failed lookup is asked again


class _Clock:
    def __init__(self):
        timings.clear()

    def __call__(self, phase: str, started: float) -> None:
        timings[phase] = timings.get(phase, 0.0) + time.perf_counter() - started


def supports(query: dict) -> bool:
    edges = ((query.get("message") or {}).get("query_graph") or {}).get("edges") or {}
    return any(e.get("knowledge_type") == "inferred" for e in edges.values())


def run_query(query: dict, config: Config, reporter, concurrency="package") -> dict:
    """``xcrg.run_query`` for an inferred query: a TRAPI response as a dict."""
    return asyncio.run(_run(query, config, reporter, concurrency))


async def post(client, url: str, body: dict, reporter) -> httpx.Response:
    """One lookup, asked again once if the connection drops or Retriever is
    briefly unavailable: an xCRG query fails when any of its lookups does. A
    timeout isn't retried."""
    try:
        reply = await client.post(url, json=body)
        if reply.status_code not in (502, 503):
            return reply
        problem = f"HTTP {reply.status_code}"
    except httpx.TimeoutException:
        raise
    except httpx.TransportError as e:
        problem = f"{type(e).__name__}: {e}"
    reporter.warning("xCRG is repeating a Retriever lookup that failed: %s", problem)
    await asyncio.sleep(RETRY_DELAY)
    return await client.post(url, json=body)


async def _run(query: dict, config: Config, reporter, concurrency: str) -> dict:
    clock = _Clock()
    parsed = Query.from_dict(query)
    parsed.submitter = parsed.submitter or config.resource_id
    validate_query(parsed)
    ctx = Run_Context.new(
        query_id=uuid.uuid4().hex[:8], query=parsed, config=config, reporter=reporter
    )
    subject, obj = ctx.subject_qid, ctx.object_qid
    timeout = httpx.Timeout(timeout=ctx.timeout.total_seconds())

    async with httpx.AsyncClient(timeout=timeout) as client:

        async def lookup(request: Query, keep) -> dict:
            started = time.perf_counter()
            reply = await post(
                client, config.retriever_url, request.to_dict(), reporter
            )
            if reply.is_error:
                reporter.error(
                    "xCRG Retriever HTTP error %s from %s: %s",
                    reply.status_code,
                    config.retriever_url,
                    reply.text[:2000],
                )
                reply.raise_for_status()
            clock("retriever (summed over calls)", started)
            started = time.perf_counter()
            response = orjson.loads(reply.content)
            clock("parse", started)
            message = response.get("message")
            if not message:
                raise ValueError("Retriever response did not contain a TRAPI message.")
            _report(reporter, reply.status_code, response)
            started = time.perf_counter()
            edges = (message.get("knowledge_graph") or {}).get("edges") or {}
            message["results"] = [
                r for r in message.get("results") or [] if keep(r, edges)
            ]
            clock("filter", started)
            return response

        def keep_direct(result, edges):
            return _direct_ok(result, edges, subject, obj)

        def keep_two_hop(result, edges):
            return _two_hop_ok(result, edges, subject, obj)

        batches = ctx.inferred_batches
        requests = [
            (b.template, build_two_hop_query(ctx, b.tf_ids, *b.template))
            for b in batches
        ]
        reporter.info(
            "Running inferred xCRG lookup with %s TFs across %s batches of up to %s IDs.",
            len(ctx.tf_list),
            len(batches),
            config.tf_batch_size,
        )
        waiting = time.perf_counter()
        if concurrency == "all":
            responses = await asyncio.gather(
                lookup(build_one_hop_query(ctx), keep_direct),
                *(lookup(r, keep_two_hop) for _, r in requests),
            )
        else:
            responses = [await lookup(build_one_hop_query(ctx), keep_direct)]
            for template in dict.fromkeys(t for t, _ in requests):
                responses += await asyncio.gather(
                    *(lookup(r, keep_two_hop) for t, r in requests if t == template)
                )
        clock("retriever, parse and filter (wall)", waiting)
    return _build(ctx, responses, clock)


def _report(reporter, status_code: int, response: dict) -> None:
    """``run_sync_lookup``'s log lines."""
    message = response["message"]
    graph = message.get("knowledge_graph") or {}
    results = message.get("results") or []
    status = response.get("status")
    reporter.info(
        "xCRG Retriever response HTTP %s; status=%s; results=%s; nodes=%s; edges=%s; description=%s",
        status_code,
        status,
        len(results),
        len(graph.get("nodes") or {}),
        len(graph.get("edges") or {}),
        response.get("description"),
    )
    if status != "Success":
        reporter.warning(
            "xCRG Retriever returned non-complete status %s: %s",
            status,
            response.get("description"),
        )
    if not results or status != "Success":
        for entry in (response.get("logs") or [])[:5]:
            reporter.info(
                "xCRG Retriever log [%s] %s",
                entry.get("level") or "INFO",
                entry.get("message"),
            )


def _first_id(result: dict, qnode: str):
    binding = result["node_bindings"].get(qnode)
    return binding["ids"][0] if binding else None


def _binds_subclass(result: dict, edges: dict) -> bool:
    for analysis in result.get("analyses") or ():
        for binding in (analysis.get("edge_bindings") or {}).values():
            edge = edges.get(binding["ids"][0])
            if edge and edge["predicate"] == SUBCLASS_OF:
                return True
    return False


def _direct_ok(result: dict, edges: dict, subject: str, obj: str) -> bool:
    """``_filter_direct_response``: no subclass edge, and every edge runs from
    the bound subject to the bound object."""
    if _binds_subclass(result, edges):
        return False
    source, target = _first_id(result, subject), _first_id(result, obj)
    if not source or not target:
        return False
    for analysis in result.get("analyses") or ():
        binding = (analysis.get("edge_bindings") or {}).get(DIRECT_QEDGE_ID)
        if not binding:
            return False
        for edge_id in binding["ids"]:
            edge = edges.get(edge_id)
            if not edge or edge["subject"] != source or edge["object"] != target:
                return False
    return True


def _two_hop_ok(result: dict, edges: dict, subject: str, obj: str) -> bool:
    """``_filter_inferred_response``: the same for both hops, and not TP53."""
    tf = _first_id(result, TF_QNODE_ID)
    if tf == TP53_CURIE or _binds_subclass(result, edges):
        return False
    source, target = _first_id(result, subject), _first_id(result, obj)
    if not source or not tf or not target:
        return False
    for analysis in result.get("analyses") or ():
        bindings = analysis.get("edge_bindings") or {}
        first, second = bindings.get("e0"), bindings.get("e1")
        if not first or not second:
            return False
        for edge_id in first["ids"]:
            edge = edges.get(edge_id)
            if not edge or edge["subject"] != source or edge["object"] != tf:
                return False
        for edge_id in second["ids"]:
            edge = edges.get(edge_id)
            if not edge or edge["subject"] != tf or edge["object"] != target:
                return False
    return True


def _edge_weight(edge: dict) -> int:
    """``metadata_weight`` of an edge."""
    return (
        1
        + len(edge.get("sources") or ())
        + len(edge.get("attributes") or ())
        + len(edge.get("qualifiers") or ())
    )


def _node_weight(node: dict) -> int:
    return (
        1
        + len(node.get("attributes") or ())
        + len(node.get("categories") or ())
        + bool(node.get("name"))
    )


def _merge(merged: dict, incoming: dict, weight) -> None:
    """``merge_retriever_nodes`` / ``_edges``: the richest copy, else the first."""
    for key, item in incoming.items():
        existing = merged.get(key)
        if existing is None:
            merged[key] = item
        elif existing is not item and weight(item) > weight(existing):
            merged[key] = item


class _Answer:
    """One answer's evidence (``XCRG_Result``)."""

    __slots__ = ("source", "target", "direct", "support", "ngd", "score")

    def __init__(self, source, target):
        self.source = source
        self.target = target
        self.direct: set = set()
        self.support: set = set()
        self.ngd = None
        self.score = 0.0


def _group(results, subject: str, obj: str) -> list[_Answer]:
    """The first half of ``build_trapi_clean_response``: results to answers."""
    answers: dict = {}
    for result in results:
        source, target = _first_id(result, subject), _first_id(result, obj)
        if not source or not target:
            continue
        answer = answers.get((source, target))
        if answer is None:
            answer = answers[source, target] = _Answer(source, target)
        analyses = result.get("analyses") or ()
        bound = set()
        for analysis in analyses:
            bound.update(analysis.get("edge_bindings") or ())
        if "e0" in bound and "e1" in bound:
            into, qedges = answer.support, ("e0", "e1")
        else:
            into, qedges = answer.direct, (DIRECT_QEDGE_ID,)
        for qedge in qedges:
            for analysis in analyses:
                binding = (analysis.get("edge_bindings") or {}).get(qedge)
                if binding:
                    for edge_id in binding["ids"]:
                        into.add(edge_id)
    return list(answers.values())


class _EdgeScores(dict):
    """``score_qualified_stmt(get_qualified_stmt(edge))`` per edge id, worked
    out once: an edge is evidence for many answers."""

    def __init__(self, edges: dict, params=DEFAULT_SCORING_PARAMS):
        super().__init__()
        self.edges = edges
        self.params = params
        self.agents = {k.value: v for k, v in params.agent_type_weights.items()}
        self.levels = {k.value: v for k, v in params.knowledge_level_weights.items()}
        weights = params.category_weights
        self.studies = weights[Evidence_Category.NUM_STUDIES]
        self.publications = weights[Evidence_Category.NUM_PUBLICATIONS]
        self.evidence = weights[Evidence_Category.EVIDENCE_COUNT]

    def __missing__(self, edge_id):
        edge = self.edges[edge_id]
        publications = studies = evidence = 0
        confidence = None
        for attribute in edge.get("attributes") or ():
            kind = attribute["attribute_type_id"]
            value = attribute.get("value")
            if kind == "biolink:publications":
                if isinstance(value, list) and value:
                    publications = len(value)
            elif kind == "biolink:has_supporting_studies":
                if isinstance(value, dict):
                    for study in value.values():
                        studies = len(study.get("has_study_results") or [])
            elif kind == "biolink:evidence_count":
                evidence = (value if isinstance(value, int) else None) or 0
            elif kind == "biolink:has_confidence_score":
                confidence = value if isinstance(value, float) else None
        agent, level = edge.get("agent_type"), edge.get("knowledge_level")
        # An unknown type fails the query, as in the package (#273)
        agent_factor = self.agents[agent] if agent else 1
        level_factor = self.levels[level] if level else 1
        x = confidence or 0
        if 0 < x < 1:
            confidence_factor = 1 + x
        elif 0 < x < 10:
            confidence_factor = 1 + (x / 10)
        elif 0 < x < 100:
            confidence_factor = 1 + (x / 100)
        else:
            confidence_factor = 1
        score = 0
        for category, count in (
            (self.studies, studies),
            (self.publications, publications),
            (self.evidence, evidence),
        ):
            score += category.log_function(count + 1) * category.factor
        score *= sum([agent_factor, level_factor, confidence_factor]) / 3
        self[edge_id] = score
        return score


def rank_key(answer: _Answer) -> tuple:
    """Best score first, equal scores by CURIE. The package leaves equal scores
    in the order Retriever's answers brought them, so another way of asking
    (the TF edge file) put them in other places. Rounded, because summing an
    answer's edges in another order changes its score's last digits."""
    return -round(answer.score, 6), answer.source, answer.target


def _rank(ctx: Run_Context, answers: list[_Answer], edges: dict) -> list[_Answer]:
    """``rank_results`` with ``Custom_Ranker``."""
    answer_is_subject = ctx.get_answer_qid() == ctx.subject_qid
    by_curie = {}
    for answer in answers:
        by_curie[answer.source if answer_is_subject else answer.target] = answer
    scores = _EdgeScores(edges)
    direct_weight = scores.params.direct_evidence_weight
    ngd_factor = scores.params.ngd_score_factor
    for answer in by_curie.values():
        # ngd.get_ngd_score is arax_xcrg_patches' one-row-per-pair version
        # when that is installed
        answer.ngd = ngd.get_ngd_score(ctx, answer.source, answer.target)
        total = 0
        for edge_id in answer.direct:
            total += scores[edge_id] * direct_weight
        for edge_id in answer.support:
            total += scores[edge_id]
        if answer.ngd:
            total += (1 - answer.ngd) * ngd_factor
        if not answer.direct:
            total *= 0.5
        answer.score = total
    ranked = sorted(by_curie.values(), key=rank_key)
    return ranked[: ctx.num_max_results]


def _support_graph_ids(edge: dict) -> list:
    out = []
    for attribute in edge.get("attributes") or ():
        if attribute["attribute_type_id"] == SUPPORT_GRAPHS:
            value = attribute.get("value")
            if isinstance(value, list):
                out.extend(v for v in value if isinstance(v, str))
            elif isinstance(value, str):
                out.append(value)
    return out


class _Final:
    """The final graph, filled by reference from the merged one."""

    def __init__(self, nodes: dict, edges: dict, aux: dict):
        self.from_nodes, self.from_edges, self.from_aux = nodes, edges, aux
        self.nodes: dict = {}
        self.edges: dict = {}
        self.aux: dict = {}

    def copy_node(self, node_id) -> None:
        if node_id and node_id not in self.nodes and node_id in self.from_nodes:
            self.nodes[node_id] = self.from_nodes[node_id]

    def copy_query_node(self, node_id, qnode) -> None:
        """``copy_query_bound_node``: a pinned node Retriever said nothing about."""
        if not node_id or node_id in self.nodes:
            return
        known = self.from_nodes.get(node_id)
        if known and known.get("categories"):
            return
        if qnode and node_id in qnode.ids_list and qnode.categories:
            self.nodes[node_id] = {
                "categories": list(qnode.categories_list),
                "attributes": [],
            }

    def copy_edge(self, edge_id, tried: set | None = None) -> bool:
        """``copy_retriever_edge_and_nodes``."""
        source = self.from_edges.get(edge_id) if edge_id else None
        if source is None:
            return False
        done = self.edges.get(edge_id)
        support_ids = _support_graph_ids(source)
        if done is not None and not support_ids:
            return True  # a second copy would be the same
        for node_id in (source["subject"], source["object"]):
            if node_id not in self.nodes and node_id not in self.from_nodes:
                return False
        edge = dict(source)
        self.edges[edge_id] = edge
        self.copy_node(edge["subject"])
        self.copy_node(edge["object"])
        if not support_ids:
            edge.setdefault("attributes", [])
            return True
        if self.from_aux:
            tried = set() if tried is None else tried
            for graph_id in support_ids:
                self.copy_aux(graph_id, tried)
        kept = []
        for attribute in edge["attributes"]:
            if attribute["attribute_type_id"] == SUPPORT_GRAPHS:
                value = attribute.get("value")
                if isinstance(value, list):
                    value = [v for v in value if v in self.aux]
                    if value and self.from_aux:
                        kept.append({**attribute, "value": value})
                elif isinstance(value, str) and value in self.aux and self.from_aux:
                    kept.append(attribute)
            else:
                kept.append(attribute)
        edge["attributes"] = kept
        return True

    def copy_aux(self, graph_id, tried: set) -> bool:
        """``copy_retriever_auxiliary_graph``."""
        if graph_id in self.aux:
            return True
        if graph_id in tried:
            return False
        graph = self.from_aux.get(graph_id)
        if not graph:
            return False
        tried.add(graph_id)
        copied = [
            edge_id
            for edge_id in graph["edges"]
            if edge_id in self.edges or self.copy_edge(edge_id, tried)
        ]
        if not copied:
            return False
        self.aux[graph_id] = {**graph, "edges": copied}
        return True


class _SharedPmids:
    """``get_ngd_publications`` with the PMIDs kept as numpy arrays."""

    def __init__(self, ctx: Run_Context):
        self.connection = get_pmid_connection(ctx.curie_to_pmids_db_file, ctx.reporter)
        self.arrays: dict = {}

    def pmids(self, curie):
        import numpy as np

        found = self.arrays.get(curie)
        if found is None:
            row = self.connection.execute(
                "SELECT pmids FROM curie_to_pmids WHERE curie = ?", (curie,)
            ).fetchone()
            found = np.unique(np.frombuffer(row[0], dtype="<u4")) if row else ()
            self.arrays[curie] = found
        return found

    def __call__(self, a, b) -> list[str] | None:
        import numpy as np

        if self.connection is None or not a or not b:
            return None
        pmids_a, pmids_b = self.pmids(a), self.pmids(b)
        if not len(pmids_a) or not len(pmids_b):
            return []
        shared = np.intersect1d(pmids_a, pmids_b, assume_unique=True)
        return [f"PMID:{p}" for p in shared[: ngd.MAX_NGD_PUBLICATIONS].tolist()]


def _inferred_edge_template(ctx: Run_Context) -> dict:
    """``make_xcrg_inferred_edge`` without the parts that differ per answer."""
    from xcrg.runner import make_xcrg_inferred_edge

    _, edge = make_xcrg_inferred_edge(ctx, "x:s", "x:o", ctx.query_edge, ["graph"])
    return edge.to_dict()


def _build(ctx: Run_Context, responses: list[dict], clock) -> dict:
    """``merge_filtered_responses`` and ``build_trapi_clean_response``."""
    started = time.perf_counter()
    nodes: dict = {}
    edges: dict = {}
    aux: dict = {}
    for response in responses:
        graph = response["message"].get("knowledge_graph") or {}
        _merge(nodes, graph.get("nodes") or {}, _node_weight)
        _merge(edges, graph.get("edges") or {}, _edge_weight)
    # The package merges the TF batches, then those into the direct answer's
    aux.update(responses[0]["message"].get("auxiliary_graphs") or {})
    for response in responses[1:]:
        aux.update(response["message"].get("auxiliary_graphs") or {})
    clock("merge", started)

    started = time.perf_counter()
    subject, obj = ctx.subject_qid, ctx.object_qid
    answers = _group(
        (r for response in responses for r in response["message"]["results"]),
        subject,
        obj,
    )
    clock("group", started)
    started = time.perf_counter()
    ranked = _rank(ctx, answers, edges)
    clock("rank", started)
    return _finish(ctx, ranked, nodes, edges, aux, responses[0], clock)


def _finish(ctx, ranked, nodes, edges, aux, first: dict, clock) -> dict:
    """The second half of ``build_trapi_clean_response``: the ranked answers as
    a TRAPI response, with only what they reference."""
    started = time.perf_counter()
    subject, obj = ctx.subject_qid, ctx.object_qid
    final = _Final(nodes, edges, aux)
    pmids = _SharedPmids(ctx)
    template = _inferred_edge_template(ctx)
    predicate = template["predicate"]
    qedge_id, resource = ctx.query_edge_id, ctx.config.resource_id
    total = len(ranked)
    results = []
    for i, answer in enumerate(ranked):
        source, target = answer.source, answer.target
        final.copy_query_node(source, ctx.subject_qnode)
        final.copy_query_node(target, ctx.object_qnode)
        bound = [e for e in answer.direct if final.copy_edge(e)]
        support = [e for e in answer.support if final.copy_edge(e)]
        if support:
            graph_id = make_stable_id(
                "xcrg_support", {"source": source, "target": target, "edges": support}
            )
            final.aux[graph_id] = {"edges": support}
            final.copy_node(source)
            final.copy_node(target)
            edge_id = make_stable_id(
                "xcrg_inferred_edge",
                {
                    "source": source,
                    "target": target,
                    "predicate": predicate,
                    "support_graphs": [graph_id],
                },
            )
            edge = {**template, "subject": source, "object": target}
            edge["attributes"] = [
                (
                    {**a, "value": [graph_id]}
                    if a["attribute_type_id"] == SUPPORT_GRAPHS
                    else dict(a)
                )
                for a in template["attributes"]
            ]
            edge["sources"] = [dict(s) for s in template["sources"]]
            final.edges[edge_id] = edge
            bound.append(edge_id)
        analyses = []
        if bound:
            analysis = {
                "resource_id": resource,
                "edge_bindings": {qedge_id: {"ids": bound}},
            }
            _add_ngd(ctx, analysis, answer, final, pmids)
            analysis["score"] = float(total - i) / total
            analysis["scoring_method"] = ctx.scoring_method
            analyses.append(analysis)
        results.append(
            {
                "node_bindings": {
                    subject: {"ids": [source]},
                    obj: {"ids": [target]},
                },
                "analyses": analyses,
            }
        )
    message = {
        "query_graph": ctx.query_graph.to_dict(),
        "knowledge_graph": {"nodes": final.nodes, "edges": final.edges},
        "results": results,
    }
    if final.aux:
        message["auxiliary_graphs"] = final.aux
    clock("finalize", started)
    return {
        "schema_version": first.get("schema_version") or ctx.trapi_schema_version,
        "biolink_version": first.get("biolink_version") or ctx.config.biolink_version,
        "message": message,
    }


def _add_ngd(ctx, analysis: dict, answer: _Answer, final: _Final, pmids) -> None:
    """``add_ngd_analysis_support_graph``."""
    source, target = answer.source, answer.target
    value = answer.ngd if answer.ngd is not None else "inf"
    edge_id, edge = ngd.make_xcrg_ngd_edge(
        ctx, source, target, value, pmids(source, target)
    )
    final.copy_node(source)
    final.copy_node(target)
    final.edges[edge_id] = edge.to_dict()
    graph_id = make_stable_id(
        "xcrg_ngd_support", {"source": source, "target": target, "edge": edge_id}
    )
    final.aux[graph_id] = {"edges": [edge_id]}
    analysis["support_graphs"] = [graph_id]
