"""xCRG with its fixed TF edges on disk (shepherd_utils/arax_xcrg_tf_store.py)
gives the answers its two-hop lookups do."""

import asyncio
import functools
import json
import random

import httpx
import pytest
import xcrg
from xcrg import ngd, pmid

from shepherd_utils import arax_xcrg_compact, arax_xcrg_tf_store
from tests.unit import test_arax_xcrg_patches as package_case
from tests.unit.test_arax_xcrg_patches import (  # noqa: F401 (fixtures)
    GENE,
    databases,
    installed,
)

ASPECT = "biolink:object_aspect_qualifier"
DIRECTION = "biolink:object_direction_qualifier"
ISOFORM = "UniProtKB:ISO-1"
CHEMICAL = "CHEBI:3"


def _tfs() -> list[str]:
    ctx = package_case._query()
    parsed = arax_xcrg_compact.Query.from_dict(ctx)
    return arax_xcrg_compact.Run_Context.new(
        query_id="q",
        query=parsed,
        config=xcrg.Config(
            retriever_url="http://r",
            curie_ngd_db_file="x",
            curie_to_pmids_db_file="x",
        ),
        reporter=xcrg.Stub_Reporter(),
    ).tf_list


class Graph:
    """A Retriever over a small random graph. One TF has an isoform: edges
    found on it are bound to the TF through a support graph, and a two-hop path
    has to use the isoform on both sides."""

    def __init__(self):
        rng = random.Random(7)
        self.tfs = _tfs()
        self.parent = {ISOFORM: self.tfs[0]}
        self.edges = {}
        chemicals = [f"CHEBI:{c}" for c in range(40)]
        genes = [GENE, "NCBIGene:5", "NCBIGene:6"]
        for tf in [ISOFORM, *self.tfs[:25]]:
            for direction in ("increased", "decreased"):
                for source, target in [
                    *((c, tf) for c in rng.sample(chemicals, 6)),
                    *((tf, g) for g in genes if rng.random() < 0.6),
                ]:
                    self._add(rng, source, target, direction)
        for chemical in chemicals[::4]:
            self._add(rng, chemical, GENE, "decreased")
        self.requests = []

    def _add(self, rng, source, target, direction):
        edge = package_case._edge(rng, source, target, direction)
        self.edges[f"e{len(self.edges)}"] = edge

    def _found(self, qedge, nodes):
        """(edge id, subject, object, node used for the TF) for one hop."""
        want = qedge["constraints"]["qualifiers"][0][DIRECTION]
        for key, edge in self.edges.items():
            if edge["qualifiers"][0]["qualifier_value"] != want:
                continue
            ends = []
            for side in ("subject", "object"):
                node, curie = nodes[qedge[side]], edge[side]
                prefix = "CHEBI" if "Chemical" in node["categories"][0] else "NCBIGene"
                bound = self.parent.get(curie, curie) if node.get("ids") else curie
                if node.get("ids"):
                    ends.append(bound if bound in node["ids"] else None)
                else:
                    ends.append(curie if curie.startswith(prefix) else None)
            if all(ends):
                yield key, edge, ends[0], ends[1]

    def answer(self, query: dict) -> dict:
        self.requests.append(query)
        graph = query["message"]["query_graph"]
        nodes, edges, aux, results = {}, {}, {}, []

        def bind(key, edge, source, target) -> str:
            for curie in (edge["subject"], edge["object"], source, target):
                chemical = curie.startswith("CHEBI")
                nodes[curie] = package_case._node(
                    curie, "biolink:SmallMolecule" if chemical else "biolink:Gene"
                )
            edges[key] = edge
            if (edge["subject"], edge["object"]) == (source, target):
                return key
            edges["sub"] = {
                **edge,
                "subject": ISOFORM,
                "object": self.parent[ISOFORM],
                "predicate": "biolink:subclass_of",
                "attributes": [],
            }
            aux[f"aux_{key}"] = {"edges": [key, "sub"]}
            edges[f"{key}_sub"] = {
                **edge,
                "subject": source,
                "object": target,
                "attributes": [
                    {
                        "attribute_type_id": "biolink:support_graphs",
                        "value": [f"aux_{key}"],
                    }
                ],
            }
            return f"{key}_sub"

        def result(bindings, bound):
            return {
                "node_bindings": {q: {"ids": [c]} for q, c in bindings.items()},
                "analyses": [
                    {
                        "resource_id": "infores:retriever",
                        "edge_bindings": {q: {"ids": ids} for q, ids in bound.items()},
                    }
                ],
            }

        groups: dict = {}
        if len(graph["edges"]) == 1:
            [(qkey, qedge)] = graph["edges"].items()
            for key, edge, source, target in self._found(qedge, graph["nodes"]):
                ids = groups.setdefault((source, target), {qkey: []})
                ids[qkey].append(bind(key, edge, source, target))
            for (source, target), ids in groups.items():
                results.append(
                    result({qedge["subject"]: source, qedge["object"]: target}, ids)
                )
        else:
            e0, e1 = graph["edges"]["e0"], graph["edges"]["e1"]
            second = list(self._found(e1, graph["nodes"]))
            for key, edge, source, tf in self._found(e0, graph["nodes"]):
                for key2, edge2, _, target in second:
                    if edge["object"] == edge2["subject"]:  # the same real node
                        ids = groups.setdefault(
                            (source, tf, target), {"e0": [], "e1": []}
                        )
                        for qkey, one in (
                            ("e0", bind(key, edge, source, tf)),
                            ("e1", bind(key2, edge2, tf, target)),
                        ):
                            if one not in ids[qkey]:
                                ids[qkey].append(one)
            for (source, tf, target), ids in groups.items():
                results.append(
                    result({e0["subject"]: source, "tf": tf, e1["object"]: target}, ids)
                )
        message = {
            "query_graph": graph,
            "knowledge_graph": {"nodes": nodes, "edges": edges},
            "results": results,
        }
        if aux:
            message["auxiliary_graphs"] = aux
        return json.loads(json.dumps({"message": message, "status": "Success"}))


@pytest.fixture
def graph(mocker):
    graph = Graph()
    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, json=graph.answer(json.loads(request.read()))
        )
    )
    mocker.patch.object(
        httpx, "AsyncClient", functools.partial(httpx.AsyncClient, transport=transport)
    )
    return graph


@pytest.fixture
def store(graph, tmp_path):
    path = str(tmp_path / "tf.sqlite")
    built = asyncio.run(
        arax_xcrg_tf_store.build(path, "http://retriever.test/query", graph.tfs)
    )
    assert built["pairs"] > 100
    graph.requests.clear()
    return path


def _by_answer(response: dict) -> list:
    """Each answer, in order, with what supports it. Support graph ids hash the
    order of their edges, which the two ways of joining don't share."""
    message = response["message"]
    edges = message["knowledge_graph"]["edges"]
    out = []
    for result in message["results"]:
        direct, support = set(), set()
        for analysis in result["analyses"]:
            for binding in analysis["edge_bindings"].values():
                for key in binding["ids"]:
                    if key.startswith("xcrg_inferred_edge"):
                        [graphs] = [
                            a["value"]
                            for a in edges[key]["attributes"]
                            if a["attribute_type_id"] == "biolink:support_graphs"
                        ]
                        for graph_id in graphs:
                            support.update(
                                message["auxiliary_graphs"][graph_id]["edges"]
                            )
                    else:
                        direct.add(key)
        assert (direct | support) <= edges.keys()
        out.append((json.dumps(result["node_bindings"]), direct, support))
    return out


def _queries():
    pinned_gene = package_case._query()
    pinned_chemical = package_case._query()
    nodes = pinned_chemical["message"]["query_graph"]["nodes"]
    nodes["chem"]["ids"] = [CHEMICAL]
    del nodes["gene"]["ids"]
    return {"gene": pinned_gene, "chemical": pinned_chemical}


@pytest.mark.parametrize("pinned", ["gene", "chemical"])
def test_the_store_gives_the_two_hop_lookups_answer(
    databases, graph, store, pinned
):  # noqa: F811
    query, config = _queries()[pinned], package_case._config(databases)
    reporter = xcrg.Stub_Reporter()
    ngd._NGD_NEIGHBOR_CACHE.clear()
    pmid._PMID_CACHE.clear()
    expected = _by_answer(arax_xcrg_compact.run_query(query, config, reporter))
    graph.requests.clear()

    answer = _by_answer(arax_xcrg_tf_store.run_query(query, config, reporter, store))

    assert len(expected) > (20 if pinned == "gene" else 1)
    assert any(support for _, _, support in expected)
    assert sorted(answer, key=lambda a: a[0]) == sorted(expected, key=lambda a: a[0])
    assert len(graph.requests) == 3
    # The isoform's edges are part of what is compared
    if pinned == "gene":
        assert any(k.endswith("_sub") for _, _, s in expected for k in s)


def test_the_store_is_only_for_the_queries_it_was_built_for():
    queries = _queries()
    assert arax_xcrg_tf_store.pinned_hop(queries["gene"]) == "chem_tf"
    assert arax_xcrg_tf_store.pinned_hop(queries["chemical"]) == "tf_gene"
    narrower = queries["gene"]
    narrower["message"]["query_graph"]["nodes"]["chem"]["categories"] = ["biolink:Drug"]
    assert arax_xcrg_tf_store.pinned_hop(narrower) is None
