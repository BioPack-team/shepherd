"""The lookup plan's steps without repeated work (shepherd_utils/arax_fast_steps.py)
give what the steps they replace give."""

import copy
import json
import random
import sqlite3
from types import SimpleNamespace

import pytest

from shepherd_utils import arax_experiments, arax_fast_steps, arax_normalization
from shepherd_utils.arax import ARAX_ranker, ARAX_resultify
from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.Filter_KG.remove_nodes import RemoveNodes
from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import NodeSynonymizer
from shepherd_utils.arax.Overlay.compute_ngd import ComputeNGD
from shepherd_utils.arax.openapi_server.models.message import Message
from shepherd_utils.arax.openapi_server.models.response import Response


@pytest.fixture
def enable(monkeypatch):
    def enable(*names):
        monkeypatch.setattr(arax_experiments, "_enabled", frozenset(names))

    return enable


def _networkx_scores(edges, query_graph, results):
    template = ARAX_ranker._get_query_graph_networkx_from_query_graph(query_graph)
    return [
        ARAX_ranker._score_result_graphs_by_networkx_graph_scorer(
            edges, template, results, scorer
        )
        for scorer in (
            ARAX_ranker._score_networkx_graphs_by_max_flow,
            ARAX_ranker._score_networkx_graphs_by_longest_path,
            ARAX_ranker._score_networkx_graphs_by_frobenius_norm,
        )
    ]


SHAPES = {
    "one hop": [("a", "b")],
    "one hop and an overlay edge": [("a", "b"), ("a", "b")],
    "both directions": [("a", "b"), ("b", "a"), ("a", "b")],
    "self loop": [("a", "b"), ("a", "a")],
    "two hops": [("a", "b"), ("b", "c")],
    "triangle": [("a", "b"), ("b", "c"), ("a", "c")],
}


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("seed", range(5))
def test_graph_scores_are_networkx_s_to_the_last_bit(shape, seed):
    rng = random.Random(seed)
    pairs = SHAPES[shape]
    qedges = {
        f"e{i}": SimpleNamespace(subject=s, object=o) for i, (s, o) in enumerate(pairs)
    }
    qedges["creative_e"] = SimpleNamespace(subject="a", object="creative_n")
    query_graph = SimpleNamespace(
        nodes={n: None for n in sorted({n for p in pairs for n in p})}
        | {"creative_n": None},
        edges=qedges,
    )
    edges = {
        f"{rng.choice('xyz')}:{rng.choice('pq')}:{i}": SimpleNamespace(
            confidence=rng.choice([0, 0.0, 1.0, 0.9, rng.random(), rng.random()])
        )
        for i in range(60)
    }
    results = []
    for _ in range(80):
        bindings = {
            key: SimpleNamespace(ids=rng.sample(sorted(edges), rng.randint(1, 6)))
            for key in qedges
            if rng.random() < 0.85
        }
        results.append(
            SimpleNamespace(analyses=[SimpleNamespace(edge_bindings=bindings)])
        )

    scores = arax_fast_steps.graph_scores(edges, query_graph, results, ARAX_ranker)

    assert scores == _networkx_scores(edges, query_graph, results)


@pytest.mark.parametrize("odd", [-0.5, float("nan"), 1.5])
def test_a_weight_that_is_not_a_capacity_is_left_to_networkx(odd):
    query_graph = SimpleNamespace(
        nodes={"a": None, "b": None},
        edges={"e": SimpleNamespace(subject="a", object="b")},
    )
    edges = {
        "k:1": SimpleNamespace(confidence=odd),
        "k:2": SimpleNamespace(confidence=0.3),
    }
    results = [
        SimpleNamespace(
            analyses=[SimpleNamespace(edge_bindings={"e": SimpleNamespace(ids=ids)})]
        )
        for ids in (["k:1"], ["k:2"], ["k:1", "k:2"])
    ]
    try:
        expected = _networkx_scores(edges, query_graph, results)
    except Exception as error:
        with pytest.raises(type(error)):
            arax_fast_steps.graph_scores(edges, query_graph, results, ARAX_ranker)
    else:
        assert repr(
            arax_fast_steps.graph_scores(edges, query_graph, results, ARAX_ranker)
        ) == repr(expected)


def _message(seed: int) -> dict:
    rng = random.Random(seed)
    names = [
        "Disease",
        "Metformin",
        "Gene",
        "protein",
        "TP53",
        "Pharmaceutical Preparations",
    ]
    nodes = {
        f"X:{i}": {
            "name": rng.choice(names),
            "categories": ["biolink:NamedThing"],
            "attributes": [
                {
                    "attribute_type_id": "biolink:synonym",
                    "value": rng.sample(names, 2) if rng.random() < 0.4 else ["odd"],
                }
            ],
        }
        for i in range(30)
    }
    edges = {
        f"e{i}": {
            "subject": f"X:{rng.randrange(30)}",
            "object": f"X:{rng.randrange(30)}",
            "predicate": "biolink:related_to",
            "sources": [],
            "attributes": [],
        }
        for i in range(120)
    }
    return {
        "query_graph": {"nodes": {}, "edges": {}},
        "knowledge_graph": {"nodes": nodes, "edges": edges},
        "results": [],
    }


@pytest.mark.parametrize("seed", range(4))
def test_filter_once_removes_the_same_nodes_and_edges(enable, seed):
    def filtered(*experiments):
        enable(*experiments)
        response = ARAXResponse()
        response.envelope = Response()
        message = Message.from_dict(copy.deepcopy(_message(seed)))
        remover = RemoveNodes(
            response, message, {"action": "remove_general_concept_nodes"}
        )
        remover.remove_general_concept_nodes()
        assert response.status == "OK"
        graph = message.knowledge_graph
        return list(graph.nodes), list(graph.edges)

    expected = filtered()
    assert 0 < len(expected[1]) < 120
    assert filtered("filter_once") == expected


def _normalizer(requests: list, fail: list):
    def post(url, json, timeout):
        requests.append(json["curies"])
        if fail:
            import requests as http

            fail.pop()
            raise http.exceptions.ConnectionError("down")
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {c: {"id": {"identifier": c}} for c in json["curies"]},
        )

    synonymizer = NodeSynonymizer()
    synonymizer._session = SimpleNamespace(post=post)
    return synonymizer


@pytest.mark.parametrize("shared", [True, False])
def test_a_query_asks_the_node_normalizer_once_per_curie(enable, mocker, shared):
    mocker.patch("shepherd_utils.arax.NodeSynonymizer.node_synonymizer.get_bmt_toolkit")
    enable(*(["shared_normalizer"] if shared else []))
    requests: list = []
    for _ in range(2):  # the second query starts afresh
        with arax_normalization.query_mode({}):
            first = _normalizer(requests, [])._call_normalizer_api(["A:1", "A:2"])
            again = _normalizer(requests, [])._call_normalizer_api(["A:2", "A:3"])
        assert first["A:2"] == again["A:2"] and again.keys() == {"A:2", "A:3"}
    once = [["A:1", "A:2"], ["A:3"] if shared else ["A:2", "A:3"]]
    assert requests == once * 2


def test_a_failed_request_is_asked_again(enable, mocker):
    mocker.patch("shepherd_utils.arax.NodeSynonymizer.node_synonymizer.get_bmt_toolkit")
    enable("shared_normalizer")
    requests: list = []
    with arax_normalization.query_mode({}):
        assert _normalizer(requests, [1])._call_normalizer_api(["A:1"]) == {"A:1": None}
        assert _normalizer(requests, [])._call_normalizer_api(["A:1"])["A:1"]
    assert requests == [["A:1"], ["A:1"]]


def test_fast_ngd_reads_the_same_values_and_papers(enable):
    rng = random.Random(3)
    curies = [f"C:{i}" for i in range(12)]
    database = sqlite3.connect(":memory:")
    database.execute("create table curie_ngd (curie text, ngd text)")
    for curie in curies[:8]:  # the others have no row
        neighbors = [
            [n, rng.random(), rng.sample(range(10**7), rng.randint(0, 30))]
            for n in rng.sample(curies, 5)
        ]
        neighbors[0] = neighbors[0][:2]  # an old row, without papers
        database.execute(
            "insert into curie_ngd values (?, ?)", (curie, json.dumps(neighbors))
        )

    def looked_up(*experiments):
        enable(*experiments)
        ngd = ComputeNGD.__new__(ComputeNGD)
        ngd.curie_ngd_cursor, ngd.precomputed_ngd_cache = database.cursor(), {}
        found = [ngd._lookup_precomputed_ngd(a, b) for a in curies for b in curies]
        # In order: the papers are listed on the edge in the set's order
        return [(value, None if p is None else list(p)) for value, p in found]

    expected = looked_up()
    assert len({value for value, _ in expected}) > 20
    assert looked_up("fast_ngd") == expected


@pytest.mark.parametrize("seed", range(5))
def test_a_result_graph_s_copy_is_what_deepcopy_makes(enable, seed):
    rng = random.Random(seed)
    graph = ARAX_resultify._create_new_empty_result_graph()
    for part, key in [("nodes", "n0"), ("nodes", "n1"), ("edges", "e0")]:
        ids = {f"X:{rng.randrange(10**6)}" for _ in range(rng.randrange(1, 200))}
        for gone in rng.sample(sorted(ids), len(ids) // 2):
            ids.remove(gone)  # a set that has shrunk iterates in another order
        graph[part][key] = ids

    enable()
    expected = ARAX_resultify._copy_result_graph(graph)
    enable("fast_resultify")
    copied = ARAX_resultify._copy_result_graph(graph)

    def in_order(g):
        return {p: {k: list(v) for k, v in members.items()} for p, members in g.items()}

    assert copied == graph and in_order(copied) == in_order(expected)
    assert copied["nodes"]["missing"] == set() and "missing" not in graph["nodes"]
    assert copied["nodes"]["n0"] is not graph["nodes"]["n0"]


@pytest.mark.parametrize("seed", range(5))
def test_ngd_s_node_pairs_do_not_need_resultify_s_pruning(enable, seed):
    from shepherd_utils.arax.Overlay import overlay_utilities
    from shepherd_utils.arax.openapi_server.models.edge import Edge
    from shepherd_utils.arax.openapi_server.models.knowledge_graph import KnowledgeGraph
    from shepherd_utils.arax.openapi_server.models.node import Node
    from shepherd_utils.arax.openapi_server.models.q_edge import QEdge
    from shepherd_utils.arax.openapi_server.models.q_node import QNode
    from shepherd_utils.arax.openapi_server.models.query_graph import QueryGraph

    rng = random.Random(seed)
    qg = QueryGraph(
        nodes={
            "n0": QNode(),
            "n1": QNode(set_interpretation="COLLATE" if seed % 2 else None),
            "n2": QNode(),
        },
        edges={
            "e0": QEdge(subject="n0", object="n1"),
            "e1": QEdge(subject="n1", object="n2"),
        },
    )
    kg = KnowledgeGraph(nodes={}, edges={})
    for q in qg.nodes:
        for i in range(12):
            kg.nodes[f"{q}:{i}"] = Node(name=f"{q} {i}")
            kg.nodes[f"{q}:{i}"].qnode_keys = [q]
    for i in range(40):  # some nodes end up in no result
        key = rng.choice(["e0", "e1"])
        ends = [qg.edges[key].subject, qg.edges[key].object]
        ends = [f"{q}:{rng.randrange(12)}" for q in ends]
        if rng.random() < 0.3:
            ends.reverse()
        kg.edges[f"edge{i}"] = Edge(
            subject=ends[0], object=ends[1], predicate="biolink:related_to"
        )
        kg.edges[f"edge{i}"].qedge_keys = [key]

    def pairs():
        return overlay_utilities.get_node_pairs_to_overlay(
            "n0", "n2", qg, kg, ARAXResponse()
        )

    enable()
    expected = pairs()
    enable("fast_pairs")
    fast = pairs()
    assert list(fast) == list(expected)  # NGD adds its edges in this order
    assert 0 < len(fast) < 12 * 12  # not the "all combinations" fallback
