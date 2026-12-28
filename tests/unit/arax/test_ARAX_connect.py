"""Shepherd-specific behavior of the ported ARAX Connect (DEC-4, DEC-7, DEC-18).

Upstream parity for the pathfinder is not a target (DEC-7), and xCRG is upstream's
catrax-xcrg package (DEC-25, ARAX's side tested in test_xcrg.py), so these check the port's wiring: which
Retriever, data files and limits it uses, and how the results land in the
envelope.
"""

import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
import translator_tom
from translator_tom.validation import semantic_validate

import shepherd_utils.arax.ARAX_connect as connect_module
from shepherd_utils.arax.ARAX_connect import ARAXConnect
from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.Expand import expand_utilities
from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import NodeSynonymizer
from shepherd_utils.arax.openapi_server.models.analysis import Analysis
from shepherd_utils.arax.openapi_server.models.knowledge_graph import KnowledgeGraph
from shepherd_utils.arax.RTXConfiguration import RTXConfiguration
from shepherd_utils.config import settings

RETRIEVER = "http://retriever.test/query"
REHYDRATE = "http://retriever.test/rehydrate"


class PreferredAlready:
    """A Node Normalizer that knows every id, as its own preferred one."""

    def __init__(self, drug_chemical_conflate=False):
        pass

    def get_canonical_curies(self, curies):
        return {curie: {"preferred_curie": curie} for curie in curies}


@pytest.fixture(autouse=True)
def _settings(monkeypatch):
    monkeypatch.setattr(expand_utilities, "NodeSynonymizer", PreferredAlready)
    monkeypatch.setattr(settings, "sync_kg_retrieval_url", RETRIEVER)
    monkeypatch.setattr(settings, "kg_rehydrate_url", REHYDRATE)
    monkeypatch.delenv("ARAX_XCRG_RETRIEVER_URL", raising=False)


def _response(query_graph):
    response = ARAXResponse()
    messenger = ARAXMessenger()
    messenger.create_envelope(response)
    response.envelope.message = messenger.from_dict({"query_graph": query_graph})
    return response


PATHFINDER_QG = {
    "nodes": {"n0": {"ids": ["CHEBI:1"]}, "n1": {"ids": ["MONDO:1"]}},
    "paths": {"p0": {"subject": "n0", "object": "n1"}},
}


class FakeSynonymizer:
    """Finds another preferred id only when it is asked for conflated ones."""

    def __init__(self, drug_chemical_conflate=False):
        self.suffix = ".conflated" if drug_chemical_conflate else ""

    def get_canonical_curies(self, curies=None, **kw):
        return {curies: {"preferred_curie": f"{curies}{self.suffix}"}}


class FakePathfinder:
    instances = []

    def __init__(self, *args):
        self.args = args
        self.calls = []
        FakePathfinder.instances.append(self)

    def get_paths(self, **kwargs):
        # the shapes catrax-pathfinder 3.1.0 returns (ResultPerPathConverter /
        # PathConverter): TRAPI 1.x-style binding lists and aux graphs
        self.calls.append(kwargs)
        result = {
            "id": "result",
            "analyses": [
                {
                    "resource_id": "infores:arax",
                    "path_bindings": {"p0": [{"id": "aux_1"}]},
                    "score": 0.7,
                }
            ],
            "node_bindings": {
                "n0": [{"id": "CHEBI:1", "attributes": []}],
                "n1": [{"id": "MONDO:1", "attributes": []}],
            },
            "essence": "result",
            "resource_id": "infores:arax",
        }
        aux_graphs = {"aux_1": {"edges": ["e1"], "attributes": []}}
        kg = {"nodes": {}, "edges": {"e1": {"subject": "CHEBI:1", "object": "MONDO:1"}}}
        return result, aux_graphs, kg


class FakeHTTPResponse:
    text = ""

    def raise_for_status(self):
        pass

    def json(self):
        return {
            "data_release_versions": {"translator_kg": "1.0.2"},
            "message": {
                "knowledge_graph": {
                    "nodes": {
                        "CHEBI:1": {"categories": ["biolink:SmallMolecule"]},
                        "MONDO:1": {"categories": ["biolink:Disease"]},
                    },
                    "edges": {
                        "e1": {
                            "subject": "CHEBI:1",
                            "object": "MONDO:1",
                            "predicate": "biolink:treats",
                            "sources": [
                                {
                                    "resource_id": "infores:ctd",
                                    "resource_role": "primary_knowledge_source",
                                }
                            ],
                            "knowledge_level": "knowledge_assertion",
                            "agent_type": "manual_agent",
                        }
                    },
                }
            },
        }


@pytest.fixture
def pathfinder(monkeypatch):
    FakePathfinder.instances = []
    posts = []

    def fake_post(url, **kwargs):
        posts.append((url, kwargs))
        return FakeHTTPResponse()

    monkeypatch.setattr(connect_module, "Pathfinder", FakePathfinder)
    monkeypatch.setattr(connect_module, "NodeSynonymizer", FakeSynonymizer)
    monkeypatch.setattr(connect_module.requests, "post", fake_post)
    return posts


def test_connect_nodes_uses_shepherds_pathfinder_setup(pathfinder):
    response = _response(PATHFINDER_QG)
    ARAXConnect().apply(
        response,
        {
            "action": "connect_nodes",
            "max_path_length": "2",
            "max_pathfinder_paths": "10",
        },
    )
    assert response.status == "OK", response.show()
    (instance,) = FakePathfinder.instances
    config = RTXConfiguration()
    assert instance.args[:3] == (
        f"retriever:{RETRIEVER}",
        f"sqlite:{config.curie_ngd_path}",
        f"sqlite:{config.info_for_overlay_sqlite_path}",
    )
    # catrax-pathfinder 3.x (upstream trapi2.0 7667278f): the response, then the maturity
    assert instance.args[5] is response
    assert instance.args[6] == config.maturity == settings.server_maturity
    (call,) = instance.calls
    # DEC-7: Shepherd's limits, whatever max_path_length / max_pathfinder_paths say
    assert call["hops_numbers"] == call["max_hops_to_explore"] == 4
    assert call["limit"] == 500
    assert call["src_node_id"] == "CHEBI:1.conflated"
    assert call["dst_node_id"] == "MONDO:1.conflated"
    assert call["category_constraints"] == []
    ((url, kwargs),) = pathfinder
    assert url == REHYDRATE
    assert kwargs["json"]["parameters"] == {"rehydrate": True, "tier": 0}
    assert kwargs["json"]["submitter"] == f"arax-pathfinder@{config.maturity}"
    # RTX 9e2320ff2: the rehydrate answer's data release joins ARAX's own
    assert response.envelope.data_release_versions["translator_kg"] == "1.0.2"

    message = response.envelope.message
    (result,) = message.results
    assert result.essence == "result"
    # TRAPI 2.0: one binding per qnode / path, a plain Analysis, aux graph edges only
    assert {k: b.ids for k, b in result.node_bindings.items()} == {
        "n0": ["CHEBI:1"],
        "n1": ["MONDO:1"],
    }
    (analysis,) = result.analyses
    assert type(analysis) is Analysis
    assert analysis.path_bindings["p0"].ids == ["aux_1"]
    assert analysis.edge_bindings is None
    assert analysis.score == 0.7
    assert message.auxiliary_graphs["aux_1"].to_dict() == {"edges": ["e1"]}
    assert set(message.knowledge_graph.edges) == {"e1"}
    assert hasattr(response, "original_query_graph")
    _assert_valid_trapi_2_0(message)


def _assert_valid_trapi_2_0(message):
    """What Connect adds (KG, results, aux graphs) is valid TRAPI 2.0. The
    query graph is the messenger's, not Connect's, so it is not checked here."""
    as_dict = message.to_dict()
    kg = translator_tom.KnowledgeGraph.from_dict(as_dict["knowledge_graph"])
    _, errors = semantic_validate(kg)
    assert [e.message for e in errors] == []
    for result in as_dict["results"]:
        translator_tom.Result.from_dict(result)
    for aux_graph in (as_dict.get("auxiliary_graphs") or {}).values():
        translator_tom.AuxiliaryGraph.from_dict(aux_graph)
    for edge in as_dict["knowledge_graph"]["edges"].values():
        assert edge["knowledge_level"] and edge["agent_type"]
        assert not {a["attribute_type_id"] for a in edge.get("attributes") or []} & {
            "biolink:knowledge_level",
            "biolink:agent_type",
        }


def test_convert_to_trapi_starts_a_missing_or_edgeless_kg(pathfinder):
    """upstream trapi2.0 (01740b70): a missing KG starts as a KnowledgeGraph, not
    a dict, and a KG whose edges are None gets an edges dict."""
    fake = FakePathfinder()
    result, aux_graphs, kg = fake.get_paths()
    for edges in ("missing", None):
        response = _response(PATHFINDER_QG)
        connect = ARAXConnect()
        connect.response = response
        if edges == "missing":
            response.envelope.message.knowledge_graph = None
        else:
            response.envelope.message.knowledge_graph = KnowledgeGraph(
                nodes={}, edges=None
            )
        connect.convert_to_trapi(
            json.loads(json.dumps(result)), aux_graphs, kg, RETRIEVER, "testing"
        )
        assert set(response.envelope.message.knowledge_graph.edges) == {"e1"}
        assert set(response.envelope.message.knowledge_graph.nodes) == {
            "CHEBI:1",
            "MONDO:1",
        }
    assert pathfinder[-1][1]["json"]["submitter"] == "arax-pathfinder@testing"


def test_connect_nodes_reads_required_intermediate_categories(pathfinder):
    qg = json.loads(json.dumps(PATHFINDER_QG))
    qg["paths"]["p0"]["constraints"] = [
        {"required_intermediate_categories": ["biolink:Gene"]}
    ]
    response = _response(qg)
    ARAXConnect().apply(response, {"action": "connect_nodes"})
    assert response.status == "OK", response.show()
    (call,) = FakePathfinder.instances[0].calls
    assert "biolink:Gene" in call["category_constraints"]


def test_connect_nodes_rejects_a_second_intermediate_category(pathfinder):
    qg = json.loads(json.dumps(PATHFINDER_QG))
    qg["paths"]["p0"]["constraints"] = [
        {"required_intermediate_categories": ["biolink:Gene", "biolink:Disease"]}
    ]
    response = _response(qg)
    ARAXConnect().apply(response, {"action": "connect_nodes"})
    assert response.status == "ERROR"
    assert "Number of constraint nodes: 2" in response.show()


def test_connect_nodes_leaves_out_aux_graphs_without_edges(pathfinder, monkeypatch):
    """TRAPI 2.0 forbids an aux graph without edges and a binding without ids:
    a path whose edges PathFinder could not extract is dropped with its
    binding, and so is an analysis (and the result) left without any."""
    fake_get_paths = FakePathfinder.get_paths

    def with_empty_paths(self, **kwargs):
        result, aux_graphs, kg = fake_get_paths(self, **kwargs)
        result["analyses"].append(
            {
                "resource_id": "infores:arax",
                "path_bindings": {"p0": [{"id": "aux_2"}]},
                "score": 0.5,
            }
        )
        aux_graphs["aux_2"] = {"edges": [], "attributes": []}
        return result, aux_graphs, kg

    monkeypatch.setattr(FakePathfinder, "get_paths", with_empty_paths)
    response = _response(PATHFINDER_QG)
    ARAXConnect().apply(response, {"action": "connect_nodes"})
    assert response.status == "OK", response.show()
    message = response.envelope.message
    (result,) = message.results
    assert [a.path_bindings["p0"].ids for a in result.analyses] == [["aux_1"]]
    assert set(message.auxiliary_graphs) == {"aux_1"}
    _assert_valid_trapi_2_0(message)

    def only_empty_paths(self, **kwargs):
        result, aux_graphs, kg = fake_get_paths(self, **kwargs)
        aux_graphs["aux_1"]["edges"] = []
        return result, aux_graphs, kg

    monkeypatch.setattr(FakePathfinder, "get_paths", only_empty_paths)
    response = _response(PATHFINDER_QG)
    ARAXConnect().apply(response, {"action": "connect_nodes"})
    assert response.status == "OK", response.show()
    assert response.envelope.message.results == []
    assert not response.envelope.message.auxiliary_graphs


def test_connect_nodes_still_validates_max_path_length(pathfinder):
    response = _response(PATHFINDER_QG)
    ARAXConnect().apply(response, {"action": "connect_nodes", "max_path_length": "7"})
    assert response.status == "ERROR"
    assert response.error_code == "ValueError"
    assert FakePathfinder.instances == []


def test_connect_nodes_with_no_paths_warns_and_adds_no_results(pathfinder, monkeypatch):
    def no_paths(self, **kwargs):
        return {"id": "result", "node_bindings": {}, "analyses": []}, {}, {}

    monkeypatch.setattr(FakePathfinder, "get_paths", no_paths)
    response = _response(PATHFINDER_QG)
    ARAXConnect().apply(response, {"action": "connect_nodes"})
    assert response.status == "OK"
    assert not response.envelope.message.results
    assert any(
        m["level"] == "WARNING" and "Could not connect the nodes" in m["message"]
        for m in response.messages
    )


def _cached_kp_curies(store):
    return sorted(
        json.loads(store.get(key))["kp_curie"]
        for key in store.scan_iter(match="arax_kp_cache:record:*")
    )


def test_connect_nodes_stores_its_result_but_does_not_read_it_back(
    pathfinder, arax_kp_cache_store
):
    """As upstream (CON-05): the PathFinder result is stored, but a cached one
    is only used when the incoming message already has results."""
    for _ in range(2):
        response = _response(PATHFINDER_QG)
        ARAXConnect().apply(response, {"action": "connect_nodes"})
        assert response.status == "OK", response.show()
        assert any(
            m["message"] == "Storing resulting dict in the cache"
            for m in response.messages
        )
    assert len(FakePathfinder.instances) == 2
    assert _cached_kp_curies(arax_kp_cache_store) == ["PathFinder"]


def test_connect_nodes_does_not_cache_an_empty_or_failed_answer(
    pathfinder, monkeypatch, arax_kp_cache_store
):
    """upstream trapi2.0 (a9665495, #2939): only a 200 with results is stored."""

    def no_paths(self, **kwargs):
        return {"id": "result", "node_bindings": {}, "analyses": []}, {}, {}

    def boom(self, **kwargs):
        raise RuntimeError("retriever down")

    for get_paths, message in (
        (no_paths, "Not caching PathFinder result (http_status=200, n_results=0)"),
        (boom, "Not caching PathFinder result (http_status=500, n_results=0)"),
    ):
        monkeypatch.setattr(FakePathfinder, "get_paths", get_paths)
        response = _response(PATHFINDER_QG)
        ARAXConnect().apply(response, {"action": "connect_nodes"})
        assert any(m["message"] == message for m in response.messages)
    assert _cached_kp_curies(arax_kp_cache_store) == []


XCRG_QG = {
    "nodes": {
        "chem": {"categories": ["biolink:ChemicalEntity"]},
        "gene": {"ids": ["NCBIGene:1"], "categories": ["biolink:Gene"]},
    },
    "edges": {
        "t": {
            "subject": "chem",
            "object": "gene",
            "predicates": ["biolink:affects"],
            "knowledge_type": "inferred",
        }
    },
}


@pytest.fixture
def xcrg(monkeypatch):
    calls = []

    def fake_run_query(query, config, reporter):
        # A TRAPI 2.0 answer, as catrax-xcrg gives
        calls.append((query, config))
        reporter.info("xcrg ran with %s TFs", 3)
        return {
            "schema_version": "2.0.0",
            "biolink_version": "4.2.5",
            "data_release_versions": {"translator_kg": "1.0.2"},
            "message": {
                "query_graph": query["message"]["query_graph"],
                "knowledge_graph": {"nodes": {}, "edges": {}},
                "results": [
                    {"node_bindings": {"gene": {"ids": ["NCBIGene:1"]}}},
                    {"node_bindings": {"gene": {"ids": ["NCBIGene:1"]}}},
                ],
            },
        }

    monkeypatch.setattr(connect_module.xcrg, "run_query", fake_run_query)
    return calls


def test_xcrg_uses_shepherds_retriever_and_data(xcrg):
    response = _response(XCRG_QG)
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert response.status == "OK", response.show()
    ((query, config),) = xcrg
    # DEC-25: the query graph (and the query's parameters, here none) only
    assert query == {"message": {"query_graph": XCRG_QG}}
    rtx = RTXConfiguration()
    assert config.retriever_url == RETRIEVER
    assert str(config.curie_ngd_db_file) == rtx.curie_ngd_path
    assert str(config.curie_to_pmids_db_file) == rtx.curie_to_pmids_path
    assert config.timeout == timedelta(seconds=210)
    assert config.tf_batch_size == 200
    assert list(config.tiers) == [0]
    assert config.resource_id == "infores:arax"
    assert config.trapi_schema_version == rtx.trapi_version
    assert config.biolink_version == "4.4.4"

    assert response.total_results_count == 2
    assert response.data["xcrg_connect"] is True
    assert len(response.envelope.message.results) == 2
    plan = response.query_plan["qedge_keys"]["t"]["arax-xcrg"]
    assert plan["status"] == "Done"
    assert any(m["message"] == "xcrg ran with 3 TFs" for m in response.messages)


def test_xcrg_result_is_read_back_from_the_cache(xcrg, arax_kp_cache_store):
    first = _response(XCRG_QG)
    ARAXConnect().apply(first, {"action": "xcrg"})
    second = _response(XCRG_QG)
    ARAXConnect().apply(second, {"action": "xcrg"})

    assert len(xcrg) == 1  # the second query did not run xCRG
    assert second.status == "OK", second.show()
    assert any(
        m["message"].startswith(
            "Found a cached result with response_code=200, n_results=2"
        )
        for m in second.messages
    )
    assert second.data["xcrg_connect"] is True
    assert second.total_results_count == 2
    assert len(second.envelope.message.results) == 2
    assert _cached_kp_curies(arax_kp_cache_store) == ["xCRG"]
    # RTX 9e2320ff2: ARAX's data releases and the answer's, fresh and cached
    versions = {"infores:arax": settings.arax_tier_version, "translator_kg": "1.0.2"}
    assert first.envelope.data_release_versions == versions
    assert second.envelope.data_release_versions == versions


def test_xcrg_answer_without_versions_keeps_araxs(monkeypatch):
    """RTX 9e2320ff2: TRAPI 2.0 requires a schema_version."""
    monkeypatch.setattr(
        connect_module.xcrg,
        "run_query",
        lambda query, config, reporter: {"message": query["message"]},
    )
    response = _response(XCRG_QG)
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert response.status == "OK", response.show()
    assert response.envelope.schema_version == "2.0.0"
    assert response.envelope.biolink_version == "4.4.4"


def test_xcrg_bypass_cache_runs_it_again(xcrg):
    ARAXConnect().apply(_response(XCRG_QG), {"action": "xcrg"})
    response = _response(XCRG_QG)
    response.envelope.query_options = {"bypass_cache": True}
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert len(xcrg) == 2
    assert any(
        m["message"] == "bypass_cache is set; skipping cache lookup for xCRG"
        for m in response.messages
    )


def test_xcrg_bypass_cache_from_trapi_parameters(xcrg):
    ARAXConnect().apply(_response(XCRG_QG), {"action": "xcrg"})
    response = _response(XCRG_QG)
    response.envelope.parameters = {"bypass_cache": True}
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert len(xcrg) == 2


def test_an_empty_xcrg_answer_is_neither_stored_nor_reused(
    xcrg, monkeypatch, arax_kp_cache_store
):
    """upstream trapi2.0 (a9665495, #2939): an empty xCRG answer is most likely a
    transient failure, so it is not cached, and an empty one already in the
    cache (stored before this change) is not reused."""

    def empty(query, config, reporter):
        xcrg.append((query, config))
        return {"message": {"query_graph": query["message"]["query_graph"]}}

    monkeypatch.setattr(connect_module.xcrg, "run_query", empty)
    response = _response(XCRG_QG)
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert any(
        m["message"] == "Not caching xCRG result (http_status=200, n_results=0)"
        for m in response.messages
    )
    assert _cached_kp_curies(arax_kp_cache_store) == []

    # an empty answer stored under the same key is a miss
    connect = ARAXConnect()
    seeded = _response(XCRG_QG)
    seeded.envelope.message.results = []
    connect_module.KPQueryCacher().store_response(
        "xCRG",
        "xCRG",
        {
            "query_graph": seeded.envelope.to_dict()["message"]["query_graph"],
            "parameters": connect._clean_parameters({"action": "xcrg"}),
        },
        seeded.envelope.to_dict(),
        200,
        1.0,
    )
    response = _response(XCRG_QG)
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert len(xcrg) == 2
    assert not any(
        m["message"].startswith("Found a cached result") for m in response.messages
    )


def test_xcrg_asks_retriever_with_preferred_ids(xcrg, monkeypatch):
    """Retriever matches preferred ids only: docetaxel's CHEBI:4672 finds nothing
    there, its preferred id finds hundreds of genes. The Node Normalizer gives
    that id only when it is asked for conflated ones. An id that it does not know
    is sent as it came, and the answer repeats the user's query."""

    def nodenorm(self, url, json, timeout):
        assert json.pop("drug_chemical_conflate") is True
        known = {"CHEBI:4672": {"id": {"identifier": "CHEBI:59809"}}}
        answer = {curie: known.get(curie) for curie in json["curies"]}
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: answer)

    monkeypatch.setattr("requests.Session.post", nodenorm)
    monkeypatch.setattr(expand_utilities, "NodeSynonymizer", NodeSynonymizer)
    for curie, sent in (("CHEBI:4672", "CHEBI:59809"), ("X:1", "X:1")):
        query_graph = json.loads(json.dumps(XCRG_QG))
        query_graph["nodes"]["gene"]["ids"] = [curie]
        response = _response(query_graph)
        ARAXConnect().apply(response, {"action": "xcrg"})
        assert response.status == "OK", response.show()
        query, _ = xcrg[-1]
        assert query["message"]["query_graph"]["nodes"]["gene"]["ids"] == [sent]
        assert response.envelope.message.to_dict()["query_graph"] == query_graph


def test_xcrg_env_overrides(xcrg, monkeypatch):
    monkeypatch.setenv("ARAX_XCRG_RETRIEVER_URL", "http://other.test/query")
    monkeypatch.setenv("ARAX_XCRG_TIMEOUT", "30")
    monkeypatch.setenv("ARAX_XCRG_TF_BATCH_SIZE", "not a number")
    ARAXConnect().apply(_response(XCRG_QG), {"action": "xcrg"})
    ((_, config),) = xcrg
    assert config.retriever_url == "http://other.test/query"
    assert config.timeout == timedelta(seconds=30)
    assert config.tf_batch_size == 200


def test_xcrg_failure_is_a_500(monkeypatch):
    def boom(query, config, reporter):
        raise RuntimeError("no TFs")

    monkeypatch.setattr(connect_module.xcrg, "run_query", boom)
    response = _response(XCRG_QG)
    ARAXConnect().apply(response, {"action": "xcrg"})
    assert response.status == "ERROR"
    assert response.http_status == 500
    assert response.query_plan["qedge_keys"]["t"]["arax-xcrg"]["status"] == "Error"
