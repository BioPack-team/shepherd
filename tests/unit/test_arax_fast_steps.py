"""The lookup plan's steps without repeated work (shepherd_utils/arax_fast_steps.py)
give what the steps they replace give."""

import copy
import random
from types import SimpleNamespace

import pytest

from shepherd_utils import arax_fast_steps, arax_normalization
from shepherd_utils.arax import ARAX_ranker
from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.Filter_KG.remove_nodes import RemoveNodes
from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import NodeSynonymizer
from shepherd_utils.arax.openapi_server.models.message import Message
from shepherd_utils.arax.openapi_server.models.response import Response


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
def test_general_concepts_are_removed_as_when_every_edge_asked(mocker, seed):
    response = ARAXResponse()
    response.envelope = Response()
    message = Message.from_dict(copy.deepcopy(_message(seed)))
    remover = RemoveNodes(response, message, {"action": "remove_general_concept_nodes"})
    asked = mocker.spy(remover, "_is_general_concept")
    before = copy.deepcopy(message.knowledge_graph)
    remover.remove_general_concept_nodes()
    assert response.status == "OK"
    graph = message.knowledge_graph
    assert asked.call_count <= len(before.nodes)

    # Upstream's loop, which asks about both nodes of every edge
    removed, kept = set(), []
    for key, edge in before.edges.items():
        ends = (edge.subject, edge.object)
        if not removed.isdisjoint(ends):
            continue
        general = [
            n for n in ends if remover._is_general_concept(before.nodes[n].to_dict())
        ]
        if general:
            removed.add(general[0])
        else:
            kept.append(key)
    assert list(graph.edges) == kept and 0 < len(kept) < 120
    used = {n for k in kept for n in (before.edges[k].subject, before.edges[k].object)}
    assert list(graph.nodes) == [n for n in before.nodes if n in used]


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


def test_a_query_asks_the_node_normalizer_once_per_curie(mocker):
    mocker.patch("shepherd_utils.arax.NodeSynonymizer.node_synonymizer.get_bmt_toolkit")
    requests: list = []
    for _ in range(2):  # the second query starts afresh
        with arax_normalization.query_mode({}):
            first = _normalizer(requests, [])._call_normalizer_api(["A:1", "A:2"])
            again = _normalizer(requests, [])._call_normalizer_api(["A:2", "A:3"])
        assert first["A:2"] == again["A:2"] and again.keys() == {"A:2", "A:3"}
    assert requests == [["A:1", "A:2"], ["A:3"]] * 2


def test_a_failed_request_is_asked_again(mocker):
    mocker.patch("shepherd_utils.arax.NodeSynonymizer.node_synonymizer.get_bmt_toolkit")
    requests: list = []
    with arax_normalization.query_mode({}):
        assert _normalizer(requests, [1])._call_normalizer_api(["A:1"]) == {"A:1": None}
        assert _normalizer(requests, [])._call_normalizer_api(["A:1"])["A:1"]
    assert requests == [["A:1"], ["A:1"]]


@pytest.mark.parametrize("seed", range(5))
def test_ngd_s_node_pairs_do_not_need_resultify_s_pruning(mocker, seed):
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

    fast = pairs()

    class Pruning(overlay_utilities.ARAXResultify):  # upstream's: it always prunes
        results_only = property(lambda self: False, lambda self, value: None)

    mocker.patch.object(overlay_utilities, "ARAXResultify", Pruning)
    expected = pairs()
    assert list(fast) == list(expected)  # NGD adds its edges in this order
    assert 0 < len(fast) < 12 * 12  # not the "all combinations" fallback
