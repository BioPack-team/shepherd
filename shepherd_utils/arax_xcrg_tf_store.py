"""EXPERIMENT ``xcrg_tf_store``: xCRG with the half of its two-hop lookups that
is the same for every query kept on disk (docs/ARAX_EXPERIMENTS.md).

An inferred MVP2 query asks Retriever for chemical -> TF -> gene paths through
a fixed list of 487 transcription factors. When the gene is pinned, the
chemical -> TF edges don't depend on the query; when the chemical is pinned,
the TF -> gene edges don't. xCRG downloads them, in full, every time.

``build`` asks for both sets once and writes, per (hop, direction, TF), the
other end of each edge and the edge's score, with the edges themselves in a
file of their own. A query then makes three small one-hop lookups (direct, and
the pinned node's TF edges in each direction), adds up scores in numpy, and
reads from disk only the edges of the answers it keeps.

The file ships with each ARAX release and records what it was built from: the
graph version Retriever reports with every answer, the xCRG version (it scores
the edges) and the TF list. ``try_query`` compares them with the query's and
returns None when any differs or there is no file; the query then asks for all
of its lookups (``arax_xcrg_compact``).

    python -m shepherd_utils.arax_xcrg_tf_store build PATH --retriever URL
"""

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import time
import uuid
from copy import deepcopy
from importlib import metadata, resources

import httpx
import numpy as np
import orjson
import zstandard
from xcrg import ngd
from xcrg.constants import DEFAULT_TF_FILE, TF_QNODE_ID
from xcrg.context import Run_Context
from xcrg.models import DIRECTION_TEMPLATES, Direction
from xcrg.queries import build_one_hop_query
from xcrg.trapi import get_qualifier_value

from shepherd_utils import arax_experiments
from shepherd_utils import arax_xcrg_compact as compact
from shepherd_utils.data_download import (
    ARAX_XCRG_TF_EDGES,
    arax_db_path,
    arax_local_path,
)

HOPS = ("chem_tf", "tf_gene")
DIRECTIONS = ("increased", "decreased")
CATEGORY = {"chem_tf": "biolink:ChemicalEntity", "tf_gene": "biolink:Gene"}
FORMAT = "1"
#: How long a process leaves a file alone after finding it was built for
#: something else, rather than make three lookups to find out again
RECHECK_SECONDS = 600

LOGGER = logging.getLogger(__name__)


class Unusable(Exception):
    """The file is missing, or doesn't describe the graph being queried."""


def graph_version(response: dict) -> str | None:
    """The version of the graph a Retriever response was answered from."""
    return (response.get("data_release_versions") or {}).get("translator_kg")


def _built_with() -> dict:
    """What, besides the graph, a file has to have been built with."""
    return {"format": FORMAT, "xcrg_version": metadata.version("catrax-xcrg")}


def package_tfs() -> list[str]:
    """The TFs xCRG goes through. A query's list is shorter: it leaves out TP53,
    and the pinned gene when that is a TF."""
    with resources.files("xcrg.resources").joinpath(DEFAULT_TF_FILE).open() as f:
        return json.load(f)["tf"]


def _hop_query(hop, direction, tf_ids, other: dict, submitter="infores:arax") -> dict:
    """One hop of ``build_two_hop_query``, as a query of its own."""
    ends = ("other", TF_QNODE_ID) if hop == "chem_tf" else (TF_QNODE_ID, "other")
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "other": other,
                    TF_QNODE_ID: {"ids": tf_ids, "categories": ["biolink:Gene"]},
                },
                "edges": {
                    compact.DIRECT_QEDGE_ID: {
                        "subject": ends[0],
                        "object": ends[1],
                        "predicates": ["biolink:affects"],
                        "constraints": {
                            "qualifiers": [
                                {
                                    "biolink:object_aspect_qualifier": "activity_or_abundance",
                                    "biolink:object_direction_qualifier": direction,
                                }
                            ]
                        },
                    }
                },
            }
        },
        "parameters": {"bypass_cache": True},
        "submitter": submitter,
    }


def _pairs(message: dict, hop: str):
    """(TF, other end, its edge ids) of each result the package would keep."""
    edges = (message.get("knowledge_graph") or {}).get("edges") or {}
    ends = ("other", TF_QNODE_ID) if hop == "chem_tf" else (TF_QNODE_ID, "other")
    for result in message.get("results") or ():
        if compact._direct_ok(result, edges, *ends):
            ids = [
                edge_id
                for analysis in result["analyses"]
                for edge_id in analysis["edge_bindings"][compact.DIRECT_QEDGE_ID]["ids"]
            ]
            yield (
                compact._first_id(result, TF_QNODE_ID),
                compact._first_id(result, "other"),
                ids,
            )


def _node_used(edge_id, tf: str, edges, aux) -> str:
    """The node an edge bound to ``tf`` really touches: ``tf``, or the subclass
    of it (a protein isoform, say) Retriever found the edge on. A two-hop path
    has to go through one node, not into a gene and out of its isoform."""
    for graph_id in compact._support_graph_ids(edges[edge_id]):
        for support in (aux.get(graph_id) or {}).get("edges") or ():
            edge = edges.get(support)
            if (
                edge
                and edge["predicate"] == compact.SUBCLASS_OF
                and edge["object"] == tf
            ):
                return edge["subject"]
    return tf


# --------------------------------------------------------------------- build
SCHEMA = """
CREATE TABLE pairs (hop TEXT, direction TEXT, tf TEXT, used TEXT, other BLOB,
                    edge BLOB, score BLOB,
                    PRIMARY KEY (hop, direction, tf, used)) WITHOUT ROWID;
CREATE TABLE edges (id INTEGER PRIMARY KEY, key TEXT, json BLOB);
CREATE TABLE edge_keys (key TEXT PRIMARY KEY, id INTEGER) WITHOUT ROWID;
CREATE TABLE nodes (id INTEGER PRIMARY KEY, key TEXT, json BLOB);
CREATE TABLE node_keys (key TEXT PRIMARY KEY, id INTEGER) WITHOUT ROWID;
CREATE TABLE aux (key TEXT PRIMARY KEY, json BLOB) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID;
"""


async def build(path: str, retriever_url: str, tf_ids, batch=20, at_once=2) -> dict:
    if os.path.exists(path):
        raise FileExistsError(path)
    part = f"{path}.part"  # an interrupted build never looks like a whole one
    if os.path.exists(part):
        os.remove(part)
    con = sqlite3.connect(part)
    con.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;" + SCHEMA)
    edge_ids: dict = {}
    node_ids: dict = {}
    gate = asyncio.Semaphore(at_once)
    counts = {"requests": 0, "pairs": 0}
    versions = set()
    pack = zstandard.ZstdCompressor(level=3).compress
    jobs = [
        (hop, direction, tf_ids[i : i + batch])
        for hop in HOPS
        for direction in DIRECTIONS
        for i in range(0, len(tf_ids), batch)
    ]

    def add(table: str, ids: dict, key: str, item: dict) -> int:
        if key not in ids:
            ids[key] = len(ids)
            con.execute(
                f"INSERT INTO {table} VALUES (?, ?, ?)",
                (ids[key], key, pack(orjson.dumps(item))),
            )
        return ids[key]

    async with httpx.AsyncClient(timeout=600) as client:

        async def one(hop, direction, tfs):
            async with gate:
                query = _hop_query(hop, direction, tfs, {"categories": [CATEGORY[hop]]})
                reply = await client.post(retriever_url, json=query)
                reply.raise_for_status()
                response = orjson.loads(reply.content)
                if response.get("status") != "Success":  # a partial answer, say
                    raise RuntimeError(
                        f"Retriever answered {response.get('status')!r} for {hop}"
                        f" {direction} {tfs[0]}...: {response.get('description')}"
                    )
                message = response["message"]
                versions.add(graph_version(response))
                counts["requests"] += 1
                graph = message.get("knowledge_graph") or {}
                edges, nodes = graph.get("edges") or {}, graph.get("nodes") or {}
                scores = compact._EdgeScores(edges)
                support = message.get("auxiliary_graphs") or {}
                rows: dict = {}
                for tf, other, bound in _pairs(message, hop):
                    for key in bound:
                        used = _node_used(key, tf, edges, support)
                        row = rows.setdefault((tf, used), ([], [], []))
                        row[0].append(add("nodes", node_ids, other, nodes[other]))
                        row[1].append(add("edges", edge_ids, key, edges[key]))
                        row[2].append(scores[key])
                    counts["pairs"] += 1
                for key, edge in edges.items():  # and support graphs' edges
                    add("edges", edge_ids, key, edge)
                for key, node in nodes.items():
                    add("nodes", node_ids, key, node)
                con.executemany(
                    "INSERT OR IGNORE INTO aux VALUES (?, ?)",
                    [(k, pack(orjson.dumps(v))) for k, v in support.items()],
                )
                for (tf, used), (other, edge, score) in rows.items():
                    con.execute(
                        "INSERT INTO pairs VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            hop,
                            direction,
                            tf,
                            used,
                            np.array(other, np.int32).tobytes(),
                            np.array(edge, np.int32).tobytes(),
                            np.array(score, np.float64).tobytes(),
                        ),
                    )

        await asyncio.gather(*(one(*job) for job in jobs))
    if len(versions) != 1 or None in versions:
        con.close()
        os.remove(part)
        raise Unusable(
            f"Retriever reported graph versions {versions}; a file needs exactly one"
        )
    [version] = versions
    facts = {
        "graph_version": version,
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "tf_list": json.dumps(sorted(tf_ids)),
        **_built_with(),
    }
    con.executemany("INSERT INTO meta VALUES (?, ?)", facts.items())
    con.execute("INSERT INTO edge_keys SELECT key, id FROM edges")
    con.execute("INSERT INTO node_keys SELECT key, id FROM nodes")
    con.commit()
    con.close()
    os.replace(part, path)
    return {
        **counts,
        "graph_version": version,
        "edges": len(edge_ids),
        "nodes": len(node_ids),
    }


# --------------------------------------------------------------------- query
class _Lazy(dict):
    """The items one table holds, read when asked for; Retriever's answers to
    this query's own lookups are laid over them."""

    def __init__(self, con, table: str):
        super().__init__()
        self.con = con
        keys = {"edges": "edge_keys", "nodes": "node_keys"}.get(table)
        self.sql = (
            f"SELECT json FROM {table} WHERE id = (SELECT id FROM {keys} WHERE key = ?)"
            if keys
            else f"SELECT json FROM {table} WHERE key = ?"
        )

    def __missing__(self, key):
        row = self.con.execute(self.sql, (key,)).fetchone()
        if row is None:
            raise KeyError(key)
        self[key] = item = orjson.loads(_unpack(row[0]))
        return item

    def get(self, key, default=None):
        try:
            return self[key]
        except KeyError:
            return default

    def __contains__(self, key):
        return self.get(key) is not None


_unpack = zstandard.ZstdDecompressor().decompress


def pinned_hop(query: dict) -> str | None:
    """The hop to read from the store, or None when it can't answer: the open
    node has to be the one the store was built for."""
    if not compact.supports(query):
        return None
    graph = query["message"]["query_graph"]
    edge = next(iter(graph["edges"].values()))
    subject, obj = graph["nodes"][edge["subject"]], graph["nodes"][edge["object"]]
    if obj.get("ids") and not subject.get("ids"):
        hop, open_node = "chem_tf", subject
    elif subject.get("ids") and not obj.get("ids"):
        hop, open_node = "tf_gene", obj
    else:
        return None
    return hop if open_node.get("categories") == [CATEGORY[hop]] else None


def file_path() -> str:
    """The file queries read: the copy the worker made on its own disk
    (``ensure_tf_edges``) when there is one, else the one in ``arax_dbs_dir``."""
    if arax_experiments.TF_STORE:
        return arax_experiments.TF_STORE
    local = arax_local_path(ARAX_XCRG_TF_EDGES)
    return local if os.path.exists(local) else arax_db_path(ARAX_XCRG_TF_EDGES)


def _open(path: str, tf_ids) -> tuple[sqlite3.Connection, str]:
    """The file and the graph version it describes."""
    if not os.path.exists(path):
        raise Unusable(f"there is no file at {path}")
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        facts = dict(con.execute("SELECT key, value FROM meta"))
        for name, value in _built_with().items():
            if facts.get(name) != value:
                raise Unusable(f"it was built with another {name}: {facts.get(name)}")
        if missing := set(tf_ids) - set(json.loads(facts["tf_list"])):
            raise Unusable(f"it lacks {len(missing)} TFs: {sorted(missing)[:3]}")
        return con, facts["graph_version"]
    except (sqlite3.Error, KeyError, ValueError) as e:
        con.close()
        raise Unusable(f"it can't be read: {type(e).__name__}: {e}") from e
    except Unusable:
        con.close()
        raise


_leave_until: dict = {}  # path -> when to look at an unusable file again


def try_query(query: dict, config, reporter, path: str) -> dict | None:
    """``run_query``, or None when the file can't answer this query."""
    if pinned_hop(query) is None:
        return None
    if time.monotonic() < _leave_until.get(path, 0):
        return None
    try:
        return run_query(query, config, reporter, path)
    except Unusable as e:
        _leave_until[path] = time.monotonic() + RECHECK_SECONDS
        LOGGER.warning("xCRG's TF edge file is not used: %s", e)
        reporter.warning("xCRG's TF edge file is not used: %s", e)
        return None


def run_query(query: dict, config, reporter, path: str) -> dict:
    return asyncio.run(_run(query, config, reporter, path))


async def _run(query: dict, config, reporter, path: str) -> dict:
    clock = compact._Clock()
    hop = pinned_hop(query)
    parsed = compact.Query.from_dict(query)
    parsed.submitter = parsed.submitter or config.resource_id
    compact.validate_query(parsed)
    ctx = Run_Context.new(
        query_id=uuid.uuid4().hex[:8], query=parsed, config=config, reporter=reporter
    )
    pinned = ctx.object_qnode if hop == "chem_tf" else ctx.subject_qnode
    final = Direction(
        (
            get_qualifier_value(ctx.query_edge, "biolink:object_direction_qualifier")
            or ""
        ).lower()
    )
    # (direction of chem -> TF, direction of TF -> gene) of each path
    templates = [(a.value, b.value) for a, b in DIRECTION_TEMPLATES[final]]
    con, built_for = _open(path, ctx.tf_list)
    try:
        return await _answer(
            ctx, config, reporter, clock, con, built_for, hop, templates, pinned
        )
    finally:
        con.close()


async def _answer(ctx, config, reporter, clock, con, built_for, hop, templates, pinned):
    pinned_hop_name = "tf_gene" if hop == "chem_tf" else "chem_tf"
    mine = 1 if hop == "chem_tf" else 0  # the pinned node's hop
    started = time.perf_counter()
    async with httpx.AsyncClient(timeout=ctx.timeout.total_seconds()) as client:

        async def lookup(body: dict) -> dict:
            reply = await compact.post(client, config.retriever_url, body, reporter)
            reply.raise_for_status()
            response = orjson.loads(reply.content)
            if not response.get("message"):
                raise ValueError("Retriever response did not contain a TRAPI message.")
            compact._report(reporter, reply.status_code, response)
            return response

        direct, *hops = await asyncio.gather(
            lookup(build_one_hop_query(ctx).to_dict()),
            *(
                lookup(
                    _hop_query(
                        pinned_hop_name,
                        template[mine],
                        ctx.tf_list,
                        deepcopy(pinned.to_dict()),
                        ctx.query.submitter,
                    )
                )
                for template in templates
            ),
        )
    clock("retriever and parse (wall)", started)
    for response in (direct, *hops):
        if graph_version(response) != built_for:
            raise Unusable(
                f"it describes graph {built_for} and Retriever answered from"
                f" {graph_version(response)}"
            )

    started = time.perf_counter()
    con.execute("PRAGMA mmap_size=8589934592")
    nodes, edges, aux = (_Lazy(con, t) for t in ("nodes", "edges", "aux"))
    for response in (direct, *hops):
        message = response["message"]
        graph = message.get("knowledge_graph") or {}
        compact._merge(nodes, graph.get("nodes") or {}, compact._node_weight)
        compact._merge(edges, graph.get("edges") or {}, compact._edge_weight)
        aux.update(message.get("auxiliary_graphs") or {})
    clock("open and merge", started)

    # Each path's score is its two edges'; an edge counts once per answer
    started = time.perf_counter()
    scores = compact._EdgeScores(edges)
    n_nodes = con.execute("SELECT max(id) + 1 FROM nodes").fetchone()[0]
    totals = np.zeros(n_nodes)
    found = np.zeros(n_nodes, bool)
    evidence = []  # (others, their edges, the pinned node's edges) per TF
    pinned_id = None
    for template, response in zip(templates, hops):
        for tf, other, bound in _pairs(response["message"], pinned_hop_name):
            if tf == compact.TP53_CURIE:
                continue
            pinned_id = pinned_id or other
            by_node: dict = {}
            for edge_id in bound:
                used = _node_used(edge_id, tf, edges, aux)
                by_node.setdefault(used, []).append(edge_id)
            for used, bound in by_node.items():
                row = con.execute(
                    "SELECT other, edge, score FROM pairs WHERE hop = ?"
                    " AND direction = ? AND tf = ? AND used = ?",
                    (hop, template[1 - mine], tf, used),
                ).fetchone()
                if row is None:
                    continue
                others = np.frombuffer(row[0], np.int32)
                stored = np.frombuffer(row[1], np.int32)
                np.add.at(totals, others, np.frombuffer(row[2], np.float64))
                unique = np.unique(others)
                totals[unique] += sum(scores[e] for e in set(bound))
                found[unique] = True
                evidence.append((others, stored, bound))
    clock("score paths", started)

    started = time.perf_counter()
    subject, obj = ctx.subject_qid, ctx.object_qid
    answers: dict = {}
    for result in direct["message"].get("results") or ():
        if compact._direct_ok(result, edges, subject, obj):
            ends = compact._first_id(result, subject), compact._first_id(result, obj)
            answer = answers.setdefault(
                ends[0] if hop == "chem_tf" else ends[1], compact._Answer(*ends)
            )
            for analysis in result["analyses"]:
                answer.direct.update(
                    analysis["edge_bindings"][compact.DIRECT_QEDGE_ID]["ids"]
                )
    known: dict = {}
    for curie in answers:
        row = con.execute("SELECT id FROM node_keys WHERE key = ?", (curie,)).fetchone()
        if row:
            known[curie] = row[0]
    pinned_id = pinned_id or pinned.ids_list[0]
    indirect = np.nonzero(found)[0]
    names = {
        i: con.execute("SELECT key FROM nodes WHERE id = ?", (i,)).fetchone()[0]
        for i in indirect.tolist()
    }
    for i, curie in names.items():
        if curie not in answers:
            ends = (curie, pinned_id) if hop == "chem_tf" else (pinned_id, curie)
            answers[curie] = compact._Answer(*ends)
            known[curie] = i
    params = scores.params
    for curie, answer in answers.items():
        answer.ngd = ngd.get_ngd_score(ctx, answer.source, answer.target)
        total = sum(scores[e] for e in answer.direct) * params.direct_evidence_weight
        if curie in known:
            total += float(totals[known[curie]])
        if answer.ngd:
            total += (1 - answer.ngd) * params.ngd_score_factor
        if not answer.direct:
            total *= 0.5
        answer.score = total
    ranked = sorted(answers.values(), key=compact.rank_key)
    ranked = ranked[: ctx.num_max_results]
    clock("rank", started)

    started = time.perf_counter()
    kept = {
        known[curie]: answer
        for answer in ranked
        if (curie := answer.source if hop == "chem_tf" else answer.target) in known
    }
    wanted = np.zeros(n_nodes, bool)
    wanted[list(kept)] = True
    needed: dict = {}
    for others, stored, bound in evidence:
        mask = wanted[others]
        for other, edge in zip(others[mask].tolist(), stored[mask].tolist()):
            needed.setdefault(edge, []).append(kept[other])
        for other in set(others[mask].tolist()):
            kept[other].support.update(bound)
    for edge in sorted(needed):  # in the order they lie on disk
        key, item = con.execute(
            "SELECT key, json FROM edges WHERE id = ?", (edge,)
        ).fetchone()
        if key not in edges.keys():
            edges[key] = orjson.loads(_unpack(item))
        for answer in needed[edge]:
            answer.support.add(key)
    clock("read kept edges", started)
    return compact._finish(ctx, ranked, nodes, edges, aux, direct, clock)


def _main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["build"])
    parser.add_argument("path")
    parser.add_argument("--retriever", required=True)
    args = parser.parse_args()
    started = time.perf_counter()
    built = asyncio.run(build(args.path, args.retriever, package_tfs()))
    print(built, f"{time.perf_counter() - started:.0f} s", os.path.getsize(args.path))


if __name__ == "__main__":
    _main()
