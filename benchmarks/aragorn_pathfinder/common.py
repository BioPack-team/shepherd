"""What both routes of the aragorn.pathfinder benchmark run against: the
synthetic data gen_data.py wrote, a stand-in Retriever, and a stage timer.

Nothing here opens a connection: the biolink model is translator_tom's copy.
"""

import json
import logging
import os
import sys
import time
from collections import OrderedDict
from contextlib import contextmanager
from pathlib import Path

import numpy as np
import orjson

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "workers" / "score_paths")]

os.environ.setdefault("OTEL_ENABLED", "false")
logger = logging.getLogger("bench")
BIOLINK = "4.4.4"


def load_toolkit():
    """bmt over the biolink model translator_tom ships, so without a download."""
    import translator_tom
    from bmt import Toolkit

    data = Path(translator_tom.__file__).parent / "data/biolink" / BIOLINK
    return Toolkit(
        schema=str(data / "biolink-model.yaml"),
        predicate_map=str(data / "predicate_mapping.yaml"),
    )


class Stages:
    """Seconds per named stage, in the order they ran."""

    def __init__(self):
        self.seconds = OrderedDict()

    @contextmanager
    def __call__(self, name):
        started = time.perf_counter()
        yield
        self.seconds[name] = self.seconds.get(name, 0.0) + time.perf_counter() - started


class Retriever:
    """Answers one-hop lookups from the synthetic graph, as TRAPI JSON bytes.

    Its own time is not Retriever's, so callers leave it out of theirs.
    """

    def __init__(self, data: Path):
        graph, kg = data / "search_graph", data / "kg"
        self.offsets = np.load(graph / "offsets.npy", mmap_mode="r")
        self.neighbors = np.load(graph / "neighbors.npy", mmap_mode="r")
        self.curies = (graph / "nodes.txt").read_text().splitlines()
        self.index = {curie: i for i, curie in enumerate(self.curies)}
        self.count = np.load(kg / "count.npy", mmap_mode="r")
        self.says = np.load(kg / "says.npy", mmap_mode="r")
        self.slot_pair = np.load(kg / "slot_pair.npy", mmap_mode="r")
        self.slot_backward = np.load(kg / "slot_backward.npy", mmap_mode="r")
        schema = json.loads((kg / "schema.json").read_text())
        self.statements, self.categories = schema["statements"], schema["categories"]

    def slots(self, u: int, others) -> np.ndarray:
        """The CSR slots of ``u``'s row that reach any of ``others``."""
        lo, hi = int(self.offsets[u]), int(self.offsets[u + 1])
        return lo + np.flatnonzero(np.isin(self.neighbors[lo:hi], others))

    def edges(self, slot: int, u: str, v: str, dehydrated: bool) -> dict:
        pair = int(self.slot_pair[slot])
        a, b = (v, u) if self.slot_backward[slot] else (u, v)
        found = {}
        for j in range(int(self.count[pair])):
            says = int(self.says[pair, j])
            predicate, qualifiers = self.statements[says // 2]
            subject, obj = (b, a) if says % 2 else (a, b)
            edge = {
                "subject": subject,
                "object": obj,
                "predicate": predicate,
                "sources": [
                    {
                        "resource_id": "infores:synthetic",
                        "resource_role": "primary_knowledge_source",
                    },
                    {
                        "resource_id": "infores:retriever",
                        "resource_role": "aggregator_knowledge_source",
                        "upstream_resource_ids": ["infores:synthetic"],
                    },
                ],
                "knowledge_level": "knowledge_assertion",
                "agent_type": "manual_agent",
            }
            if qualifiers:
                edge["qualifiers"] = [
                    {"qualifier_type_id": f"biolink:{k}", "qualifier_value": v}
                    for k, v in qualifiers.items()
                ]
            if not dehydrated:
                edge["attributes"] = [
                    {
                        "attribute_type_id": "biolink:publications",
                        "value": [f"PMID:{pair + k}" for k in range(5)],
                        "value_type_id": "linkml:Uriorcurie",
                    },
                    {
                        "attribute_type_id": "biolink:supporting_text",
                        "value": "a sentence of supporting text from a paper " * 4,
                    },
                    {"attribute_type_id": "biolink:has_count", "value": pair % 97},
                ]
            found[f"e{pair}_{j}"] = edge
        return found

    def node(self, curie: str, dehydrated: bool) -> dict:
        index = self.index[curie]
        node = {
            "name": f"name of {curie}",
            "categories": self.categories[index % len(self.categories)],
        }
        if not dehydrated:
            node["attributes"] = [
                {
                    "attribute_type_id": "biolink:xref",
                    "value": [f"XREF:{index + k}" for k in range(6)],
                }
            ]
        return node

    def answer(self, query: dict) -> bytes:
        ends = query["message"]["query_graph"]["nodes"]
        left, right = ends["n0"]["ids"], ends["n1"]["ids"]
        parameters = query.get("parameters") or {}
        dehydrated = bool(parameters.get("dehydrated"))
        wanted = {}
        if parameters.get("pairs"):
            for u, v in parameters["pairs"]:
                wanted.setdefault(u, []).append(v)
        elif len(left) <= len(right):
            wanted = {u: right for u in left}
        else:
            wanted = {v: left for v in right}
        nodes, edges = {}, {}
        for u, others in wanted.items():
            ids = [self.index[v] for v in others]
            for slot in self.slots(self.index[u], ids).tolist():
                v = self.curies[int(self.neighbors[slot])]
                edges.update(self.edges(slot, u, v, dehydrated))
                for curie in (u, v):
                    if curie not in nodes:
                        nodes[curie] = self.node(curie, dehydrated)
        return orjson.dumps(
            {
                "message": {
                    "query_graph": query["message"]["query_graph"],
                    "knowledge_graph": {"nodes": nodes, "edges": edges},
                    "results": [],
                }
            }
        )

    def rehydrate(self, response: dict) -> bytes:
        """The same response with every edge and node in full."""
        kgraph = response["message"]["knowledge_graph"]
        full = {}
        for edge_id, edge in kgraph["edges"].items():
            if edge_id not in full:
                u, v = edge["subject"], edge["object"]
                for slot in self.slots(self.index[u], [self.index[v]]).tolist():
                    full.update(self.edges(slot, u, v, False))
        for edge_id, edge in kgraph["edges"].items():
            edge["attributes"] = full[edge_id]["attributes"]
        for curie in kgraph["nodes"]:
            kgraph["nodes"][curie] = self.node(curie, False)
        return orjson.dumps(response)


def pathfinder_query(source: str, target: str) -> dict:
    return {
        "message": {
            "query_graph": {
                "nodes": {"sn": {"ids": [source]}, "on": {"ids": [target]}},
                "paths": {"p0": {"subject": "sn", "object": "on"}},
            }
        }
    }


def ranked_paths(message: dict) -> list:
    """``(the path's nodes in no order, score)``, best first."""
    body = message["message"]
    edges = body["knowledge_graph"]["edges"]
    out = []
    for result in body["results"]:
        for analysis in result.get("analyses") or []:
            aux = analysis["path_bindings"]["p0"]["ids"][0]
            nodes = set()
            for edge_id in body["auxiliary_graphs"][aux]["edges"]:
                nodes |= {edges[edge_id]["subject"], edges[edge_id]["object"]}
            out.append((frozenset(nodes), analysis["score"]))
    return out
