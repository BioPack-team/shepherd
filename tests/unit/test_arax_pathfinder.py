"""Tests for the arax_pathfinder process-pool entrypoint.

The worker imports ``pathfinder.Pathfinder`` and ``biolink_helper_pkg``, which
are installed only inside its container (see
``workers/arax_pathfinder/requirements.txt``) and are not in
``test-requirements.txt``. We stub both into ``sys.modules`` before importing
the worker, the same trick ``tests/conftest.py`` uses for ``shepherd_utils.otel``.
"""

import copy
import json
import logging
import sys
import types
from unittest.mock import MagicMock

import pytest

if "pathfinder" not in sys.modules:
    _pathfinder_pkg = types.ModuleType("pathfinder")
    _pathfinder_mod = types.ModuleType("pathfinder.Pathfinder")
    _pathfinder_mod.Pathfinder = MagicMock(name="Pathfinder")
    _pathfinder_pkg.Pathfinder = _pathfinder_mod
    sys.modules["pathfinder"] = _pathfinder_pkg
    sys.modules["pathfinder.Pathfinder"] = _pathfinder_mod

if "pathfinder.telemetry" not in sys.modules:
    # child_bootstrap()'s return value is unpacked as (tracer, ctx) and ctx is
    # attached/detached via the real opentelemetry.context API, so it has to be
    # a real Context -- an arbitrary Mock would raise inside otel_context.attach.
    import opentelemetry.context as _otel_context

    _pathfinder_telemetry_mod = types.ModuleType("pathfinder.telemetry")
    _pathfinder_telemetry_mod.inject_context = MagicMock(
        name="inject_context", return_value={}
    )
    _pathfinder_telemetry_mod.child_bootstrap = MagicMock(
        name="child_bootstrap",
        return_value=(MagicMock(name="child_tracer"), _otel_context.get_current()),
    )
    _pathfinder_telemetry_mod.flush_child = MagicMock(name="flush_child")
    sys.modules["pathfinder"].telemetry = _pathfinder_telemetry_mod
    sys.modules["pathfinder.telemetry"] = _pathfinder_telemetry_mod

if "biolink_helper_pkg" not in sys.modules:
    _biolink_mod = types.ModuleType("biolink_helper_pkg")
    _biolink_mod.BiolinkHelper = MagicMock(name="BiolinkHelper")
    sys.modules["biolink_helper_pkg"] = _biolink_mod

from translator_tom import Message  # noqa: E402

from tests.helpers.trapi import check_undelivered_response  # noqa: E402
from workers.arax_pathfinder import worker as pf_worker  # noqa: E402

LOGGER = logging.getLogger(__name__)

QUERY = {
    "message": {
        "query_graph": {
            "nodes": {
                "n0": {"ids": ["MONDO:0005148"]},
                "n1": {"ids": ["CHEBI:15365"]},
            },
            # No "constraints": [] -- an empty list is invalid TRAPI 2.0 and
            # is stripped from incoming queries by normalize_query_graph.
            "paths": {"p0": {"subject": "n0", "object": "n1"}},
        }
    }
}

# What catrax-pathfinder 2.5.0's get_paths() returns: its own (TRAPI 1.x-like)
# result shape, which the worker builds 2.0 objects from; the KG is
# Retriever's, passed through.
PATHS_RESULT = (
    {
        "id": "r0",
        "resource_id": "infores:arax",
        "essence": "MONDO:0005148 - CHEBI:15365",
        "analyses": [
            {
                "resource_id": "infores:arax",
                "score": 1.0,
                "path_bindings": {"p0": [{"id": "aux0"}]},
            }
        ],
        "node_bindings": {
            "n0": [{"id": "MONDO:0005148", "attributes": []}],
            "n1": [{"id": "CHEBI:15365", "attributes": []}],
        },
    },
    {"aux0": {"edges": ["e0"], "attributes": []}},
    {
        "nodes": {"MONDO:0005148": {}},
        "edges": {"e0": {"predicate": "biolink:related_to"}},
    },
)

# What Retriever's rehydrate endpoint returns (TRAPI 2.0).
REHYDRATED_KG = {
    "nodes": {
        "MONDO:0005148": {"categories": ["biolink:Disease"]},
        "CHEBI:15365": {"categories": ["biolink:SmallMolecule"]},
    },
    "edges": {
        "e0": {
            "subject": "CHEBI:15365",
            "predicate": "biolink:treats",
            "object": "MONDO:0005148",
            "knowledge_level": "knowledge_assertion",
            "agent_type": "manual_agent",
            "sources": [
                {
                    "resource_id": "infores:x",
                    "resource_role": "primary_knowledge_source",
                }
            ],
        }
    },
}


def _patch_query(mocker, query=None):
    return mocker.patch(
        "workers.arax_pathfinder.worker.get_message_sync",
        return_value=copy.deepcopy(query if query is not None else QUERY),
    )


def test_pathfinder_task_searches_rehydrates_and_saves(mocker):
    """The process-pool entrypoint reads by id, searches, and writes back.

    Only the two ids cross into the child: the message is loaded with
    ``get_message_sync``, assembled, and persisted with ``save_response_sync`` --
    the knowledge graph never has to be pickled back to the parent.
    """
    _patch_query(mocker)
    search = mocker.patch(
        "workers.arax_pathfinder.worker.execute_pathfinding",
        return_value=copy.deepcopy(PATHS_RESULT),
    )
    rehydrate = mocker.patch(
        "workers.arax_pathfinder.worker.rehydrate",
        return_value=(
            copy.deepcopy(REHYDRATED_KG),
            {"infores:dogpark-tier0": "1.0.2"},
        ),
    )
    save = mocker.patch("workers.arax_pathfinder.worker.save_response_sync")
    mocker.patch.object(pf_worker.settings, "arax_pathfinder_tier_version", "tier0-PF")

    pf_worker.arax_pathfinder_task("query-1", "resp-1", {}, logging.INFO)

    search.assert_called_once()
    rehydrate.assert_called_once()
    save.assert_called_once()
    saved_id, message = save.call_args.args
    assert saved_id == "resp-1"
    kg = message["message"]["knowledge_graph"]
    assert kg["nodes"] == REHYDRATED_KG["nodes"]
    # The 2.0 edge from Retriever keeps its knowledge_level / agent_type.
    assert kg["edges"]["e0"]["knowledge_level"] == "knowledge_assertion"
    assert kg["edges"]["e0"]["agent_type"] == "manual_agent"
    # Results and aux graphs are built as TRAPI 2.0 objects from the
    # library's own fields.
    assert message["message"]["auxiliary_graphs"] == {"aux0": {"edges": ["e0"]}}
    assert message["message"]["results"] == [
        {
            "id": "r0",
            "node_bindings": {
                "n0": {"ids": ["MONDO:0005148"]},
                "n1": {"ids": ["CHEBI:15365"]},
            },
            "analyses": [
                {
                    "resource_id": "infores:arax",
                    "path_bindings": {"p0": {"ids": ["aux0"]}},
                    "score": 1.0,
                }
            ],
            "essence": "result",
        }
    ]
    # Provenance is injected before saving.
    assert kg["edges"]["e0"]["sources"][-1] == {
        "resource_id": "infores:shepherd-arax",
        "resource_role": "aggregator_knowledge_source",
        "upstream_resource_ids": ["infores:arax"],
    }
    Message.from_dict(message["message"])
    check_undelivered_response(message)
    assert message["data_release_versions"] == {
        "infores:arax": "tier0-PF",
        "infores:dogpark-tier0": "1.0.2",
    }
    # Defaults are filled in on the message that gets saved.
    assert message["parameters"]["tiers"] == [0]


def test_pathfinder_task_saves_empty_graphs_when_no_paths_found(mocker):
    """A search that finds nothing still writes a well-formed TRAPI message."""
    _patch_query(mocker)
    mocker.patch(
        "workers.arax_pathfinder.worker.execute_pathfinding",
        return_value=(None, None, None),
    )
    mocker.patch("workers.arax_pathfinder.worker.rehydrate", return_value=(None, {}))
    save = mocker.patch("workers.arax_pathfinder.worker.save_response_sync")

    pf_worker.arax_pathfinder_task("query-2", "resp-2", {}, logging.INFO)

    _, message = save.call_args.args
    assert message["message"]["results"] == []
    # An empty auxiliary_graphs object is invalid in TRAPI 2.0: omitted.
    assert "auxiliary_graphs" not in message["message"]
    assert message["message"]["knowledge_graph"] == {"nodes": {}, "edges": {}}


def test_aux_graph_without_edges_is_left_out_with_its_bindings():
    """2.0 requires an aux graph's edges; one PathFinder could not fill is
    dropped, with the path bindings to it, the analyses left without any, and
    a result left without analyses (as ARAX_connect.convert_to_trapi does)."""
    result, _, _ = copy.deepcopy(PATHS_RESULT)
    result["analyses"][0]["path_bindings"]["p0"].append({"id": "aux1"})
    result["analyses"].append(
        {"resource_id": "infores:arax", "path_bindings": {"p0": [{"id": "aux1"}]}}
    )
    aux_graphs = {
        "aux0": {"edges": ["e0"], "attributes": []},
        "aux1": {"edges": [], "attributes": []},
    }
    results, kept = pf_worker.pathfinder_results(result, aux_graphs)
    assert kept == {"aux0": {"edges": ["e0"]}}
    assert [a["path_bindings"] for a in results[0]["analyses"]] == [
        {"p0": {"ids": ["aux0"]}}
    ]

    results, kept = pf_worker.pathfinder_results(
        result, {"aux1": {"edges": [], "attributes": []}}
    )
    assert results == [] and kept == {}


def test_kg_without_edges_is_saved_with_an_empty_edges_map(mocker):
    _patch_query(mocker)
    mocker.patch(
        "workers.arax_pathfinder.worker.execute_pathfinding",
        return_value=(None, {}, {"nodes": {}}),
    )
    mocker.patch(
        "workers.arax_pathfinder.worker.rehydrate",
        return_value=(
            {"nodes": {"MONDO:0005148": {"categories": ["biolink:Disease"]}}},
            {},
        ),
    )
    save = mocker.patch("workers.arax_pathfinder.worker.save_response_sync")

    pf_worker.arax_pathfinder_task("query-6", "resp-6", {}, logging.INFO)

    _, message = save.call_args.args
    assert message["message"]["knowledge_graph"]["edges"] == {}
    Message.from_dict(message["message"])


def test_parse_query_graph_reads_required_intermediate_categories():
    qgraph = copy.deepcopy(QUERY["message"]["query_graph"])
    qgraph["paths"]["p0"]["constraints"] = [
        {"required_intermediate_categories": ["biolink:Gene"]}
    ]
    _, pinned_ids, categories = pf_worker.parse_query_graph(qgraph)
    assert pinned_ids == ["MONDO:0005148", "CHEBI:15365"]
    assert categories == ["biolink:Gene"]


@pytest.mark.parametrize(
    "qgraph, expected",
    [
        pytest.param(
            {
                "nodes": {"n0": {"ids": ["MONDO:0005148"]}, "n1": {}},
                "paths": {"p0": {"constraints": []}},
            },
            "two pinned nodes",
            id="one_pinned_node",
        ),
        pytest.param(
            {
                "nodes": {
                    "n0": {"ids": ["MONDO:0005148"]},
                    "n1": {"ids": ["CHEBI:15365"]},
                },
                "paths": {
                    "p0": {
                        "constraints": [
                            {"required_intermediate_categories": ["biolink:Gene"]},
                            {"required_intermediate_categories": ["biolink:Drug"]},
                        ]
                    }
                },
            },
            "multiple constraints",
            id="multiple_constraints",
        ),
        pytest.param(
            {
                "nodes": {
                    "n0": {"ids": ["MONDO:0005148"]},
                    "n1": {"ids": ["CHEBI:15365"]},
                },
                "paths": {
                    "p0": {
                        "constraints": [
                            {
                                "required_intermediate_categories": [
                                    "biolink:Gene",
                                    "biolink:Drug",
                                ]
                            }
                        ]
                    }
                },
            },
            "multiple intermediate categories",
            id="multiple_intermediate_categories",
        ),
    ],
)
def test_unanswerable_query_graph_raises(mocker, qgraph, expected):
    """Validation failures raise so run_task_lifecycle can fail the query.

    They used to ``return message, 500``, a value the caller discarded -- so the
    task was wrapped up as a success and no message was ever written to
    ``response_id``, leaving the next worker to ``KeyError`` on it. Raising
    routes the query to ``finish_query`` with an ERROR status instead.
    """
    _patch_query(mocker, {"message": {"query_graph": qgraph}})
    save = mocker.patch("workers.arax_pathfinder.worker.save_response_sync")
    search = mocker.patch("workers.arax_pathfinder.worker.execute_pathfinding")

    with pytest.raises(ValueError, match=expected):
        pf_worker.arax_pathfinder_task("query-3", "resp-3", {}, logging.INFO)

    search.assert_not_called()
    save.assert_not_called()


def test_paths_are_searched_between_preferred_ids(mocker):
    """Retriever and the data files know a node by its preferred id only."""
    synonymizer = "shepherd_utils.arax.NodeSynonymizer.node_synonymizer.NodeSynonymizer"
    mocker.patch(f"{synonymizer}.__init__", return_value=None)
    mocker.patch(
        f"{synonymizer}.get_canonical_curies",
        return_value={"CHEBI:31690": {"preferred_curie": "CHEBI:45783"}, "X:1": None},
    )
    mocker.patch.object(pf_worker, "get_blocked_list", return_value=(set(), set()))
    mocker.patch.object(pf_worker, "get_descendants", return_value=[])
    pathfinder = mocker.patch.object(pf_worker, "Pathfinder").return_value
    pathfinder.get_paths.return_value = (None, {}, {})

    pf_worker.execute_pathfinding(
        ["CHEBI:31690", "X:1"], ["n0", "n1"], ["biolink:Protein"], mocker.Mock()
    )

    assert pathfinder.get_paths.call_args.args[:4] == (
        "CHEBI:45783",
        "X:1",
        "n0",
        "n1",
    )

    # GitHub, where the synonymizer gets the Biolink model, does not answer
    mocker.patch(f"{synonymizer}.__init__", side_effect=RuntimeError("no BMT"))
    pf_worker.execute_pathfinding(
        ["CHEBI:31690", "X:1"], ["n0", "n1"], ["biolink:Protein"], mocker.Mock()
    )
    assert pathfinder.get_paths.call_args.args[:2] == ("CHEBI:31690", "X:1")


@pytest.mark.parametrize(
    "setting, parameter, searched_id, logged_mode",
    [
        ("on", None, "CHEBI:45783", None),
        ("off", None, "CHEBI:31690", "off"),
        ("on", "off", "CHEBI:31690", "off"),
        ("off", "on", "CHEBI:45783", None),
        # The two ids are the query's own, so query_nodes asks for them
        ("on", "query_nodes", "CHEBI:45783", "query_nodes"),
        ("on", "compare", "CHEBI:45783", "compare"),
        ("off", "nonsense", "CHEBI:31690", "off"),
        ("nonsense", None, "CHEBI:45783", None),
    ],
)
def test_the_search_follows_the_node_normalization_mode(
    mocker, setting, parameter, searched_id, logged_mode
):
    mocker.patch.object(pf_worker.settings, "arax_node_normalization", setting)
    query = copy.deepcopy(QUERY)
    query["message"]["query_graph"]["nodes"]["n0"]["ids"] = ["CHEBI:31690"]
    if parameter:
        query["parameters"] = {"arax_node_normalization": parameter}
    _patch_query(mocker, query)
    ask = mocker.patch.object(
        pf_worker.NodeSynonymizer,
        "_call_normalizer_api_uncompared",
        return_value={
            "CHEBI:31690": {
                "id": {"identifier": "CHEBI:45783", "label": "imatinib"},
                "type": ["biolink:SmallMolecule"],
            },
            "CHEBI:15365": None,
        },
    )
    mocker.patch.object(pf_worker, "get_blocked_list", return_value=(set(), set()))
    mocker.patch.object(pf_worker, "get_descendants", return_value=[])
    pathfinder = mocker.patch.object(pf_worker, "Pathfinder").return_value
    pathfinder.get_paths.return_value = (None, {}, {})
    mocker.patch.object(pf_worker, "rehydrate", return_value=({}, {}))
    mocker.patch.object(pf_worker, "save_response_sync")

    logs = pf_worker.arax_pathfinder_task("query-7", "resp-7", {}, logging.INFO)

    assert pathfinder.get_paths.call_args.args[:2] == (searched_id, "CHEBI:15365")
    assert ask.called is (searched_id == "CHEBI:45783")
    reports = [
        json.loads(entry["message"].partition(": ")[2])
        for entry in logs
        if entry.get("code") == "NodeNormalizationComparison"
    ]
    assert [report["mode"] for report in reports] == [logged_mode] * bool(logged_mode)


def test_two_ids_of_one_node_are_an_error(mocker):
    synonymizer = "shepherd_utils.arax.NodeSynonymizer.node_synonymizer.NodeSynonymizer"
    mocker.patch(f"{synonymizer}.__init__", return_value=None)
    mocker.patch(
        f"{synonymizer}.get_canonical_curies",
        return_value={
            "CHEBI:4672": {"preferred_curie": "CHEBI:59809"},
            "CHEBI:59809": {"preferred_curie": "CHEBI:59809"},
        },
    )
    with pytest.raises(ValueError, match="Both pinned nodes are CHEBI:59809"):
        pf_worker.execute_pathfinding(
            ["CHEBI:4672", "CHEBI:59809"], ["n0", "n1"], ["biolink:Gene"], mocker.Mock()
        )


def test_search_failure_propagates_instead_of_saving_error_blob(mocker):
    """A failed search raises rather than persisting a non-TRAPI error blob.

    The old code caught everything and saved ``{"status": "error", ...}`` to the
    response id, then reported success -- so that blob flowed on through the
    workflow. Now the exception reaches ``run_task_lifecycle``.
    """
    _patch_query(mocker)
    mocker.patch(
        "workers.arax_pathfinder.worker.execute_pathfinding",
        side_effect=RuntimeError("sqlite is on fire"),
    )
    save = mocker.patch("workers.arax_pathfinder.worker.save_response_sync")

    with pytest.raises(RuntimeError, match="sqlite is on fire"):
        pf_worker.arax_pathfinder_task("query-4", "resp-4", {}, logging.INFO)

    save.assert_not_called()


@pytest.mark.parametrize(
    "versions, kept",
    [
        ({"infores:dogpark-tier0": "1.0.2"}, {"infores:dogpark-tier0": "1.0.2"}),
        (None, {}),
        ("1.0.2", {}),
    ],
)
def test_rehydrate_returns_the_graph_and_retrievers_data_versions(
    mocker, versions, kept
):
    client = mocker.patch("workers.arax_pathfinder.worker.httpx.Client")
    client.return_value.__enter__.return_value.post.return_value.json.return_value = {
        "message": {"knowledge_graph": REHYDRATED_KG},
        "data_release_versions": versions,
    }
    assert pf_worker.rehydrate({}, "http://retriever.test/rehydrate", logging) == (
        REHYDRATED_KG,
        kept,
    )


def test_rehydrate_failure_propagates(mocker):
    """A rehydrate failure fails the task too, rather than saving a partial KG."""
    _patch_query(mocker)
    mocker.patch(
        "workers.arax_pathfinder.worker.execute_pathfinding",
        return_value=copy.deepcopy(PATHS_RESULT),
    )
    mocker.patch(
        "workers.arax_pathfinder.worker.rehydrate",
        side_effect=RuntimeError("retriever unreachable"),
    )
    save = mocker.patch("workers.arax_pathfinder.worker.save_response_sync")

    with pytest.raises(RuntimeError, match="retriever unreachable"):
        pf_worker.arax_pathfinder_task("query-5", "resp-5", {}, logging.INFO)

    save.assert_not_called()


def test_descendants_are_memoized_per_child(mocker):
    """The Biolink model is built once per pool child, not once per task.

    ``BiolinkHelper`` construction parses the model, and the old code did it
    inside every task alongside a fresh blocked-list HTTP fetch.
    """
    mocker.patch.object(pf_worker, "_biolink_helper", None)
    mocker.patch.object(pf_worker, "_descendants_cache", {})
    helper = MagicMock()
    helper.get_descendants.return_value = ["biolink:Gene", "biolink:Protein"]
    helper_cls = mocker.patch(
        "workers.arax_pathfinder.worker.BiolinkHelper", return_value=helper
    )

    first = pf_worker.get_descendants("biolink:NamedThing")
    second = pf_worker.get_descendants("biolink:NamedThing")

    assert first == second == {"biolink:Gene", "biolink:Protein"}
    helper_cls.assert_called_once()
    helper.get_descendants.assert_called_once_with("biolink:NamedThing")
