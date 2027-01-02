"""Tests for the local aragorn_omnicorp worker.

Builds two on-disk LMDB files matching the real schema (json-encoded curie
records, ASCII-decimal shared counts) and exercises both the leaf
LMDB shims and the full overlay on a small TRAPI message.
"""

import copy
import json
import logging

import lmdb
import numpy as np
import orjson
import pytest

from shepherd_utils.config import settings
from shepherd_utils.db import decode_message, encode_message
from tests.helpers.trapi import check_undelivered_response
from workers.aragorn_omnicorp import worker


def _overlay(message, logger, response_id=None):
    """``worker.omnicorp_overlay`` on a decoded message."""
    return orjson.loads(
        worker.omnicorp_overlay(orjson.dumps(message), logger, response_id)
    )


def _build_curies_lmdb(path, entries):
    """Write ``{curie: {"pmc": int, "index": int}}`` entries to a single-file LMDB."""
    env = lmdb.open(str(path), subdir=False, map_size=10 * 1024 * 1024)
    with env.begin(write=True) as txn:
        for curie, payload in entries.items():
            txn.put(curie.encode("utf-8"), json.dumps(payload).encode("utf-8"))
    env.close()


def _build_shared_counts_lmdb(path, entries):
    """Write ``{"<i1>_<i2>": int}`` entries as ASCII decimal text, the format
    the production artifact uses."""
    env = lmdb.open(str(path), subdir=False, map_size=10 * 1024 * 1024)
    with env.begin(write=True) as txn:
        for key, count in entries.items():
            txn.put(key.encode("utf-8"), str(int(count)).encode("ascii"))
    env.close()


@pytest.fixture
def lmdb_envs(tmp_path, monkeypatch):
    """Build fresh curie + shared-count LMDBs and point the worker at them.

    The fixture also resets the worker's cached env handles so each test
    gets a clean open against its own data; the worker normally caches one
    env handle per process.
    """
    curies_path = tmp_path / "curies.db"
    shared_counts_path = tmp_path / "shared_counts.db"

    curie_entries = {
        # CURIE -> {pmc: publication_count, index: int used to key shared counts}
        "MONDO:0001": {"pmc": 100, "index": 1},
        "CHEBI:0001": {"pmc": 50, "index": 2},
        "HP:0001": {"pmc": 25, "index": 3},
    }
    # Shared counts keyed by sorted "i1_i2" pairs (matches make_key).
    shared_count_entries = {
        "1_2": 10,  # MONDO:0001 vs CHEBI:0001
        "2_3": 5,  # CHEBI:0001 vs HP:0001
        # MONDO:0001 vs HP:0001 deliberately omitted to test the missing-key path
    }

    _build_curies_lmdb(curies_path, curie_entries)
    _build_shared_counts_lmdb(shared_counts_path, shared_count_entries)

    monkeypatch.setattr(settings, "omnicorp_curies_lmdb_path", str(curies_path))
    monkeypatch.setattr(
        settings, "omnicorp_shared_counts_lmdb_path", str(shared_counts_path)
    )
    monkeypatch.setattr(worker, "_curies_env", None)
    monkeypatch.setattr(worker, "_shared_counts_env", None)

    yield {
        "curies_path": curies_path,
        "shared_counts_path": shared_counts_path,
        "curie_entries": curie_entries,
        "shared_count_entries": shared_count_entries,
    }

    # Close any envs the worker opened during the test so the next test
    # opens its own copy against a fresh tmp_path.
    if worker._curies_env is not None:
        worker._curies_env.close()
    if worker._shared_counts_env is not None:
        worker._shared_counts_env.close()


def test_curie_query_decodes_present_and_missing(lmdb_envs):
    result = worker.curie_query(["MONDO:0001", "CHEBI:0001", "DOES:NOT_EXIST"])

    assert result["MONDO:0001"] == {"pmc": 100, "index": 1}
    assert result["CHEBI:0001"] == {"pmc": 50, "index": 2}
    # Missing curies return {} so the upstream `if len(result) == 0` check works.
    assert result["DOES:NOT_EXIST"] == {}


def test_shared_count_query_decodes_decimal_text_and_missing(lmdb_envs):
    result = worker.shared_count_query(["1_2", "2_3", "9_99"])

    assert result["1_2"] == 10
    assert result["2_3"] == 5
    # Missing pair keys come back as None so the caller can skip them.
    assert result["9_99"] is None


def _put_shared_counts(path, entries):
    """Write raw ``{key: bytes}`` values straight into an existing shared-counts LMDB."""
    env = lmdb.open(str(path), subdir=False, map_size=10 * 1024 * 1024)
    with env.begin(write=True) as txn:
        for key, raw in entries.items():
            txn.put(key, raw)
    env.close()
    worker._shared_counts_env = None


def test_shared_count_query_matches_production_artifact(lmdb_envs):
    """Raw key/value bytes read from the deployed shared_counts.lmdb.

    "267_25657" is Diabetes Mellitus (index 267) vs Metformin (index 25657).
    Decoding these as little-endian ints instead yields e.g. 224281309233 for
    b"10584" (issue #192).
    """
    real = {
        b"267_25657": b"10584",
        b"0_1": b"80",
        b"0_10": b"2293",
        b"0_100": b"27082",
        b"0_10000": b"1",
    }
    _put_shared_counts(lmdb_envs["shared_counts_path"], real)

    result = worker.shared_count_query([k.decode() for k in real])

    assert result == {
        "267_25657": 10584,
        "0_1": 80,
        "0_10": 2293,
        "0_100": 27082,
        "0_10000": 1,
    }


@pytest.mark.parametrize(
    "raw",
    [
        (10).to_bytes(8, "little", signed=False),  # binary, not decimal text
        b"-1",
        b" 12",
        b"1_000",
        b"",
    ],
)
def test_shared_count_query_rejects_non_decimal_values(lmdb_envs, raw):
    _put_shared_counts(lmdb_envs["shared_counts_path"], {b"1_2": raw})

    with pytest.raises(ValueError, match="not ASCII decimal"):
        worker.shared_count_query(["1_2"])


def test_shared_count_keys_sort_indices():
    keys = worker.shared_count_keys(np.array([5, 2, 10]), np.array([2, 5, 9]))
    assert keys == [b"2_5", b"2_5", b"9_10"]


def test_batches_handles_partial_final_batch():
    chunks = list(worker.batches(["a", "b", "c", "d", "e"], 2))
    assert chunks == [["a", "b"], ["c", "d"], ["e"]]


def test_omnicorp_overlay_full_path(lmdb_envs):
    """End-to-end: node counts annotated, support edges + auxgraph wired up.

    The query graph has all-BATCH set_interpretations (so no setnode logic
    fires), three nodes, and one analysis. Two of the three pairs have
    non-zero shared counts in the LMDB; one is missing.
    """
    in_message = {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"set_interpretation": "BATCH"},
                    "n1": {"set_interpretation": "BATCH"},
                    "n2": {"set_interpretation": "BATCH"},
                },
                "edges": {
                    "e0": {"subject": "n0", "object": "n1"},
                },
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0001": {"attributes": []},
                    "CHEBI:0001": {"attributes": []},
                    "HP:0001": {"attributes": []},
                },
                "edges": {
                    "kedge_0": {
                        "subject": "MONDO:0001",
                        "object": "CHEBI:0001",
                        "attributes": [],
                    },
                },
            },
            "results": [
                {
                    "node_bindings": {
                        "n0": {"ids": ["MONDO:0001"]},
                        "n1": {"ids": ["CHEBI:0001"]},
                        "n2": {"ids": ["HP:0001"]},
                    },
                    "analyses": [
                        {
                            "edge_bindings": {"e0": {"ids": ["kedge_0"]}},
                        }
                    ],
                }
            ],
        }
    }

    logger = logging.getLogger(__name__)
    out = _overlay(copy.deepcopy(in_message), logger)

    nodes = out["message"]["knowledge_graph"]["nodes"]

    # Every kgraph node gets an omnicorp_article_count attribute.
    def article_count(node_id):
        attrs = nodes[node_id]["attributes"]
        article_attrs = [
            a
            for a in attrs
            if a.get("original_attribute_name") == "omnicorp_article_count"
        ]
        assert len(article_attrs) == 1
        return article_attrs[0]["value"]

    assert article_count("MONDO:0001") == 100
    assert article_count("CHEBI:0001") == 50
    assert article_count("HP:0001") == 25

    # Two pairs have non-zero shared counts, so two new
    # biolink:occurs_together_in_literature_with edges should land in the kg.
    edges = out["message"]["knowledge_graph"]["edges"]
    co_occurrence_edges = [
        e
        for e in edges.values()
        if e.get("predicate") == "biolink:occurs_together_in_literature_with"
    ]
    assert len(co_occurrence_edges) == 2

    pair_to_count = {}
    for e in co_occurrence_edges:
        pair = tuple(sorted((e["subject"], e["object"])))
        for attr in e["attributes"]:
            if attr["attribute_type_id"] == "biolink:has_count":
                pair_to_count[pair] = attr["value"]

    assert pair_to_count == {
        ("CHEBI:0001", "MONDO:0001"): 10,
        ("CHEBI:0001", "HP:0001"): 5,
    }

    # Each new edge should attribute itself to omnicorp.
    for e in co_occurrence_edges:
        sources = e["sources"]
        assert sources == [
            {
                "resource_id": "infores:omnicorp",
                "resource_role": "primary_knowledge_source",
            }
        ]

    # The single analysis should have one OMNICORP support graph attached
    # that bundles both new edges.
    analysis = out["message"]["results"][0]["analyses"][0]
    omnicorp_sg_ids = [
        sg
        for sg in analysis.get("support_graphs", [])
        if sg.startswith("OMNICORP_support_graph")
    ]
    # The analysis is referenced by every curie pair, but its OMNICORP support
    # graph must only be attached once — no matter how many pairs contribute
    # co-occurrence edges to it.
    assert len(omnicorp_sg_ids) == 1
    # And it must not appear more than once in the support_graphs list.
    assert analysis["support_graphs"].count(omnicorp_sg_ids[0]) == 1

    aux_graphs = out["message"]["auxiliary_graphs"]
    referenced = {sg for sg in omnicorp_sg_ids if sg in aux_graphs}
    assert referenced  # at least one referenced auxgraph exists

    aux_edge_ids = []
    for sg_id in referenced:
        aux_edge_ids.extend(aux_graphs[sg_id]["edges"])

    co_occurrence_edge_ids = {
        eid
        for eid, e in edges.items()
        if e.get("predicate") == "biolink:occurs_together_in_literature_with"
    }
    # Every co-occurrence edge ends up in an OMNICORP support graph.
    assert co_occurrence_edge_ids.issubset(set(aux_edge_ids))


def test_omnicorp_overlay_has_no_pair_count_cutoff(lmdb_envs, monkeypatch):
    """There is no curie-pair threshold above which the overlay is silently
    skipped (#220): a query gets the whole overlay, or -- when it can't finish
    within its time budget -- fails as TIMEOUT. This message yields 3 pairs;
    the old cap, lowered to 2, would have returned it without the overlay.
    """
    assert not hasattr(worker, "OMNICORP_MAX_CURIE_PAIRS")

    in_message = {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"set_interpretation": "BATCH"},
                    "n1": {"set_interpretation": "BATCH"},
                    "n2": {"set_interpretation": "BATCH"},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0001": {"attributes": []},
                    "CHEBI:0001": {"attributes": []},
                    "HP:0001": {"attributes": []},
                },
                "edges": {
                    "kedge_0": {
                        "subject": "MONDO:0001",
                        "object": "CHEBI:0001",
                        "attributes": [],
                    },
                },
            },
            "results": [
                {
                    "node_bindings": {
                        "n0": {"ids": ["MONDO:0001"]},
                        "n1": {"ids": ["CHEBI:0001"]},
                        "n2": {"ids": ["HP:0001"]},
                    },
                    "analyses": [
                        {"edge_bindings": {"e0": {"ids": ["kedge_0"]}}},
                    ],
                }
            ],
        }
    }

    logger = logging.getLogger(__name__)
    out = _overlay(copy.deepcopy(in_message), logger)

    co_occurrence_edges = [
        e
        for e in out["message"]["knowledge_graph"]["edges"].values()
        if e.get("predicate") == "biolink:occurs_together_in_literature_with"
    ]
    assert co_occurrence_edges
    assert worker._already_overlaid(out["message"]["knowledge_graph"])


def test_omnicorp_overlay_skips_zero_shared_counts(lmdb_envs):
    """A pair whose shared count is 0 should not produce a co-occurrence edge."""
    # Add a zero-count pair to the shared-counts LMDB.
    env = lmdb.open(
        str(lmdb_envs["shared_counts_path"]),
        subdir=False,
        map_size=10 * 1024 * 1024,
    )
    with env.begin(write=True) as txn:
        # MONDO(1) <-> HP(3) -> "1_3"
        txn.put(b"1_3", b"0")
    env.close()
    # Force the worker to reopen against the updated file.
    worker._shared_counts_env = None

    in_message = {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"set_interpretation": "BATCH"},
                    "n1": {"set_interpretation": "BATCH"},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0001": {"attributes": []},
                    "HP:0001": {"attributes": []},
                },
                "edges": {
                    "kedge_0": {
                        "subject": "MONDO:0001",
                        "object": "HP:0001",
                        "attributes": [],
                    }
                },
            },
            "results": [
                {
                    "node_bindings": {
                        "n0": {"ids": ["MONDO:0001"]},
                        "n1": {"ids": ["HP:0001"]},
                    },
                    "analyses": [
                        {"edge_bindings": {"e0": {"ids": ["kedge_0"]}}},
                    ],
                }
            ],
        }
    }

    logger = logging.getLogger(__name__)
    out = _overlay(copy.deepcopy(in_message), logger)

    co_occurrence_edges = [
        e
        for e in out["message"]["knowledge_graph"]["edges"].values()
        if e.get("predicate") == "biolink:occurs_together_in_literature_with"
    ]
    assert co_occurrence_edges == []


def test_aragorn_omnicorp_loads_overlays_saves_and_preserves_workflow(
    lmdb_envs, monkeypatch
):
    """The process-pool entrypoint reads by id, overlays, and writes back.

    ``aragorn_omnicorp`` is the function dispatched to the process pool: only
    the ``response_id`` crosses the boundary. It loads the message from Redis via
    ``get_blob_sync``, applies the overlay, and persists it with
    ``save_blob_sync`` -- the large payload never has to be passed in or
    returned across the process boundary. It must also strip and restore any
    top-level ``workflow`` around the overlay.
    """
    loaded = {
        "workflow": [{"id": "aragorn.omnicorp"}],
        "message": {
            "query_graph": {
                "nodes": {"n0": {"set_interpretation": "BATCH"}},
                "edges": {},
            },
            "knowledge_graph": {
                "nodes": {"MONDO:0001": {"attributes": []}},
                "edges": {},
            },
            "results": [],
        },
    }

    saved = {}
    monkeypatch.setattr(
        worker, "get_blob_sync", lambda response_id: encode_message(loaded)
    )
    monkeypatch.setattr(
        worker,
        "save_blob_sync",
        lambda response_id, blob: saved.update({response_id: decode_message(blob)}),
    )

    entries = worker.aragorn_omnicorp("resp-1", logging.INFO)

    # The child's log records come back for the parent to fold into the
    # query's logs.
    assert any("Omnicorp complete" in e["message"] for e in entries)

    # The overlaid message was written back under its id.
    assert "resp-1" in saved
    out = saved["resp-1"]

    # The workflow is stripped before the overlay and restored afterwards.
    assert out["workflow"] == [{"id": "aragorn.omnicorp"}]

    node = out["message"]["knowledge_graph"]["nodes"]["MONDO:0001"]
    article_attrs = [
        a
        for a in node["attributes"]
        if a.get("original_attribute_name") == "omnicorp_article_count"
    ]
    assert article_attrs and article_attrs[0]["value"] == 100


def test_already_overlaid_detects_node_annotation():
    assert worker._already_overlaid({"nodes": {}}) is False
    assert worker._already_overlaid({"nodes": {"n": {"attributes": []}}}) is False
    assert worker._already_overlaid({"nodes": {"n": {"attributes": None}}}) is False
    assert (
        worker._already_overlaid(
            {
                "nodes": {
                    "n": {
                        "attributes": [
                            {
                                "original_attribute_name": "omnicorp_article_count",
                                "value": 5,
                            }
                        ]
                    }
                }
            }
        )
        is True
    )


def test_omnicorp_overlay_is_idempotent_on_rerun(lmdb_envs):
    """Re-running the overlay on an already-overlaid message is a no-op.

    Guards the reclaim-redelivery case (a prior run saved the overlaid message
    but died before ACKing): without the guard a second pass would double node
    counts and append duplicate co-occurrence edges.
    """
    in_message = {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"set_interpretation": "BATCH"},
                    "n1": {"set_interpretation": "BATCH"},
                    "n2": {"set_interpretation": "BATCH"},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0001": {"attributes": []},
                    "CHEBI:0001": {"attributes": []},
                    "HP:0001": {"attributes": []},
                },
                "edges": {
                    "kedge_0": {
                        "subject": "MONDO:0001",
                        "object": "CHEBI:0001",
                        "attributes": [],
                    },
                },
            },
            "results": [
                {
                    "node_bindings": {
                        "n0": {"ids": ["MONDO:0001"]},
                        "n1": {"ids": ["CHEBI:0001"]},
                        "n2": {"ids": ["HP:0001"]},
                    },
                    "analyses": [{"edge_bindings": {"e0": {"ids": ["kedge_0"]}}}],
                }
            ],
        }
    }

    logger = logging.getLogger(__name__)
    once = _overlay(copy.deepcopy(in_message), logger)
    # Feed the already-overlaid output back through, as a reclaim would.
    twice = _overlay(copy.deepcopy(once), logger)

    def article_counts(msg, node_id):
        return [
            a
            for a in msg["message"]["knowledge_graph"]["nodes"][node_id]["attributes"]
            if a.get("original_attribute_name") == "omnicorp_article_count"
        ]

    def cooccurrence_edges(msg):
        return [
            e
            for e in msg["message"]["knowledge_graph"]["edges"].values()
            if e.get("predicate") == "biolink:occurs_together_in_literature_with"
        ]

    # Node counts are not doubled and no duplicate edges were appended.
    for node_id in ("MONDO:0001", "CHEBI:0001", "HP:0001"):
        assert len(article_counts(twice, node_id)) == 1
    assert len(cooccurrence_edges(twice)) == len(cooccurrence_edges(once))


def _pairs_by_curie(pairs, curies):
    """``{(curie_a, curie_b): {(result_idx, analysis_idx), ...}}`` view of a
    ``CuriePairs``, for asserting on."""
    return {
        (curies[a], curies[b]): set(pairs.pair_refs(i))
        for i, (a, b) in enumerate(zip(pairs.first.tolist(), pairs.second.tolist()))
    }


def test_generate_curie_pairs_dedupes_pairs_across_analyses():
    """Each distinct pair appears once, carrying every analysis it supports."""
    from workers.aragorn_omnicorp.worker import generate_curie_pairs

    node_ids = [f"N{i:02d}" for i in range(50)]
    answers = [
        {
            "node_bindings": {"qother": {"ids": node_ids}},
            "analyses": [{"edge_bindings": {}}, {"edge_bindings": {}}],
        },
        {
            "node_bindings": {"qother": {"ids": node_ids[:2]}},
            "analyses": [{"edge_bindings": {}}],
        },
    ]
    local_ids = {nid: i for i, nid in enumerate(node_ids)}
    message = {"knowledge_graph": {"edges": {}}, "auxiliary_graphs": {}}

    pairs = generate_curie_pairs(answers, set(), local_ids, message, {})

    # One analysis over 50 nonset nodes => C(50, 2) = 1225 distinct pairs.
    assert len(pairs) == 1225
    by_curie = _pairs_by_curie(pairs, node_ids)
    assert by_curie[("N00", "N01")] == {(0, 0), (0, 1), (1, 0)}
    assert by_curie[("N00", "N02")] == {(0, 0), (0, 1)}


def test_generate_curie_pairs_skips_setnode_curies_without_omnicorp_data():
    """A curie bound to a set-interpretation qnode that has no omnicorp data
    is left out, like any other node. It used to be paired anyway, and
    building its LMDB key then failed the whole overlay with a KeyError."""
    from workers.aragorn_omnicorp.worker import generate_curie_pairs

    answers = [
        {
            "node_bindings": {
                "qset": {"ids": ["S1", "NO:DATA", "O1"]},
                "qset2": {"ids": ["S2", "ALSO:NO_DATA"]},
                "qother": {"ids": ["O1"]},
            },
            "analyses": [{"edge_bindings": {}}],
        }
    ]
    curies = ["O1", "S1", "S2"]
    local_ids = {c: i for i, c in enumerate(curies)}
    message = {"knowledge_graph": {"edges": {}}, "auxiliary_graphs": {}}

    pairs = generate_curie_pairs(answers, {"qset", "qset2"}, local_ids, message, {})

    # O1 is bound to both a set and a nonset qnode: no (O1, O1) self-pair.
    assert set(_pairs_by_curie(pairs, curies)) == {
        ("O1", "S1"),
        ("O1", "S2"),
        ("S1", "S2"),
    }


def test_omnicorp_overlay_with_setnode_curie_missing_from_lmdb(lmdb_envs):
    """End to end: a MANY qnode bound to a curie omnicorp doesn't know no
    longer fails the overlay."""
    message = {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"set_interpretation": "BATCH"},
                    "n1": {"set_interpretation": "MANY"},
                },
                "edges": {},
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0001": {"attributes": []},
                    "CHEBI:0001": {"attributes": []},
                    "UNKNOWN:0001": {"attributes": []},
                },
                "edges": {},
            },
            "results": [
                {
                    "node_bindings": {
                        "n0": {"ids": ["MONDO:0001"]},
                        "n1": {"ids": ["CHEBI:0001", "UNKNOWN:0001"]},
                    },
                    "analyses": [{"resource_id": "x", "edge_bindings": {}}],
                }
            ],
        }
    }

    out = _overlay(message, logging.getLogger(__name__))

    edges = [
        e
        for e in out["message"]["knowledge_graph"]["edges"].values()
        if e["predicate"] == "biolink:occurs_together_in_literature_with"
    ]
    assert [(e["subject"], e["object"]) for e in edges] == [
        ("CHEBI:0001", "MONDO:0001")
    ]
    assert edges[0]["attributes"][0]["value"] == 10


def _valid_2_0_message():
    """A small, schema-valid TRAPI 2.0 response for the overlay."""
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"ids": ["MONDO:0001"]},
                    "n1": {"categories": ["biolink:ChemicalEntity"]},
                    "n2": {"categories": ["biolink:PhenotypicFeature"]},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0001": {"categories": ["biolink:Disease"]},
                    "CHEBI:0001": {"categories": ["biolink:ChemicalEntity"]},
                    "HP:0001": {"categories": ["biolink:PhenotypicFeature"]},
                },
                "edges": {
                    "kedge_0": {
                        "subject": "MONDO:0001",
                        "predicate": "biolink:related_to",
                        "object": "CHEBI:0001",
                        "knowledge_level": "knowledge_assertion",
                        "agent_type": "manual_agent",
                        "sources": [
                            {
                                "resource_id": "infores:test",
                                "resource_role": "primary_knowledge_source",
                            }
                        ],
                    },
                },
            },
            "results": [
                {
                    "node_bindings": {
                        "n0": {"ids": ["MONDO:0001"]},
                        "n1": {"ids": ["CHEBI:0001"]},
                        "n2": {"ids": ["HP:0001"]},
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:test",
                            "edge_bindings": {"e0": {"ids": ["kedge_0"]}},
                        }
                    ],
                }
            ],
        }
    }


def test_omnicorp_overlay_output_is_valid_trapi_2(lmdb_envs):
    """The overlaid message validates as TRAPI 2.0: co-occurrence edges carry
    knowledge_level / agent_type as top-level properties (not attributes) and
    auxiliary graphs are ``{"edges": [...]}`` only."""
    out = _overlay(_valid_2_0_message(), logging.getLogger(__name__))
    check_undelivered_response(out)

    co_occurrence = [
        e
        for e in out["message"]["knowledge_graph"]["edges"].values()
        if e["predicate"] == "biolink:occurs_together_in_literature_with"
    ]
    assert len(co_occurrence) == 2
    for edge in co_occurrence:
        assert edge["knowledge_level"] == "statistical_association"
        assert edge["agent_type"] == "statistical_association_pipeline"
        assert {a["attribute_type_id"] for a in edge["attributes"]} == {
            "biolink:has_count"
        }
    for aux_graph in out["message"]["auxiliary_graphs"].values():
        assert set(aux_graph) == {"edges"}
    assert "logs" not in out


def test_omnicorp_overlay_tolerates_result_without_analyses(lmdb_envs):
    """TRAPI 2.0: Result.analyses is optional."""
    msg = _valid_2_0_message()
    del msg["message"]["results"][0]["analyses"]
    out = _overlay(msg, logging.getLogger(__name__))
    assert "analyses" not in out["message"]["results"][0]
    assert "auxiliary_graphs" not in out["message"]


# --- the CSR shared-counts store (shepherd_utils/omnicorp_csr.py)


@pytest.fixture
def csr_store(lmdb_envs, tmp_path, monkeypatch):
    """A CSR file holding ``lmdb_envs``' shared counts, selected by "auto"."""
    from shepherd_utils.omnicorp_csr import build_shared_counts_csr

    def write(entries):
        pairs = [tuple(int(i) for i in key.split("_")) for key in entries]
        build_shared_counts_csr(
            str(tmp_path / "shared_counts.csr"),
            lambda: [
                (
                    np.array([a for a, _b in pairs], dtype=np.int64),
                    np.array([b for _a, b in pairs], dtype=np.int64),
                    np.array(list(entries.values()), dtype=np.int64),
                )
            ],
        )

    write(lmdb_envs["shared_count_entries"])
    monkeypatch.setattr(
        settings, "omnicorp_shared_counts_csr_path", str(tmp_path / "shared_counts.csr")
    )
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "auto")
    monkeypatch.setattr(worker, "_shared_counts_csr", None)
    yield write
    if worker._shared_counts_csr is not None:
        worker._shared_counts_csr.close()


def test_shared_counts_backend_selection(lmdb_envs, tmp_path, monkeypatch):
    monkeypatch.setattr(
        settings, "omnicorp_shared_counts_csr_path", str(tmp_path / "absent.csr")
    )
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "auto")
    assert worker.shared_counts_backend() == "lmdb"

    (tmp_path / "absent.csr").write_bytes(b"")
    assert worker.shared_counts_backend() == "csr"

    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", " LMDB ")
    assert worker.shared_counts_backend() == "lmdb"
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "csr")
    assert worker.shared_counts_backend() == "csr"

    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "redis")
    with pytest.raises(ValueError, match="OMNICORP_SHARED_COUNTS_BACKEND"):
        worker.shared_counts_backend()


def test_lookup_shared_counts_from_csr_returns_only_hits(csr_store):
    order, counts = worker.lookup_shared_counts(
        np.array([3, 1, 2, 9]), np.array([1, 2, 3, 99])
    )
    assert (order, counts) == ([1, 2], [10, 5])


def test_lookup_shared_counts_from_lmdb_is_in_key_order(lmdb_envs, monkeypatch):
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "lmdb")
    order, counts = worker.lookup_shared_counts(
        np.array([3, 1, 2]), np.array([1, 2, 3])
    )
    # Keys 1_3, 1_2, 2_3 sorted: 1_2, 1_3 (absent), 2_3.
    assert (order, counts) == ([1, 0, 2], [10, None, 5])


def _random_overlay_message(rng, curies, num_results):
    """A message whose results each bind a handful of nodes, one of them
    through a support graph."""
    nodes = {curie: {"attributes": []} for curie in curies}
    edges, aux_graphs, results = {}, {}, []
    for r in range(num_results):
        picked = [curies[i] for i in rng.choice(len(curies), 5, replace=False)]
        edges[f"support_{r}"] = {"subject": picked[2], "object": picked[3]}
        aux_graphs[f"aux_{r}"] = {"edges": [f"support_{r}"]}
        edges[f"kedge_{r}"] = {
            "subject": picked[0],
            "object": picked[1],
            "attributes": [
                {"attribute_type_id": "biolink:support_graphs", "value": [f"aux_{r}"]}
            ],
        }
        results.append(
            {
                "node_bindings": {
                    "n0": {"ids": [picked[0]]},
                    "n1": {"ids": [picked[1]]},
                    "ns": {"ids": [picked[4]]},
                },
                "analyses": [{"edge_bindings": {"e0": {"ids": [f"kedge_{r}"]}}}],
            }
        )
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {},
                    "n1": {},
                    "ns": {"set_interpretation": "MANY"},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            },
            "knowledge_graph": {"nodes": nodes, "edges": edges},
            "auxiliary_graphs": aux_graphs,
            "results": results,
        }
    }


def _overlay_summary(message):
    """What the overlay added, with the random edge ids and the order of the
    co-occurrence edges taken out."""
    msg = message["message"]
    kedges = msg["knowledge_graph"]["edges"]
    per_analysis = []
    for result in msg["results"]:
        for analysis in result["analyses"]:
            graphs = [
                g
                for g in analysis.get("support_graphs", [])
                if g.startswith("OMNICORP_support_graph")
            ]
            assert len(graphs) <= 1
            found = sorted(
                (
                    kedges[e]["subject"],
                    kedges[e]["object"],
                    kedges[e]["attributes"][0]["value"],
                )
                for g in graphs
                for e in msg["auxiliary_graphs"][g]["edges"]
            )
            per_analysis.append(found)
    cooccurrence = sorted(
        (e["subject"], e["object"], e["attributes"][0]["value"])
        for e in kedges.values()
        if e.get("predicate") == "biolink:occurs_together_in_literature_with"
    )
    return per_analysis, cooccurrence, msg["knowledge_graph"]["nodes"]


def test_omnicorp_overlay_is_the_same_from_csr_and_lmdb(
    lmdb_envs, csr_store, monkeypatch
):
    """The CSR store only changes the order the co-occurrence edges are
    created in: the same pairs get the same counts on the same analyses."""
    rng = np.random.default_rng(7)
    # Indices whose decimal text sorts differently from their value.
    indices = rng.choice(np.arange(1, 3000), 40, replace=False).tolist()
    curie_entries = {
        f"X:{n:03d}": {"pmc": int(n), "index": int(index)}
        for n, index in enumerate(indices)
    }
    shared = {}
    for a in indices:
        for b in indices:
            if a < b and rng.random() < 0.4:
                shared[f"{a}_{b}"] = int(rng.integers(0, 50))  # some zeros
    assert 0 in shared.values()
    _build_curies_lmdb(lmdb_envs["curies_path"], curie_entries)
    _put_shared_counts(
        lmdb_envs["shared_counts_path"],
        {k.encode(): str(v).encode() for k, v in shared.items()},
    )
    csr_store(shared)
    worker._curies_env = None

    # X:999 has no omnicorp data at all.
    message = _random_overlay_message(rng, [*curie_entries, "X:999"], 30)
    logger = logging.getLogger("test")

    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "lmdb")
    from_lmdb = _overlay(copy.deepcopy(message), logger)
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "csr")
    from_csr = _overlay(copy.deepcopy(message), logger)

    summary = _overlay_summary(from_csr)
    assert summary == _overlay_summary(from_lmdb)
    assert len(summary[1]) > 50
    assert all(count > 0 for _s, _o, count in summary[1])


def test_omnicorp_overlay_full_path_from_csr(csr_store):
    message = _random_overlay_message(
        np.random.default_rng(0), ["MONDO:0001", "CHEBI:0001", "HP:0001"] * 2, 0
    )
    message["message"]["knowledge_graph"]["edges"]["kedge"] = {
        "subject": "MONDO:0001",
        "object": "CHEBI:0001",
    }
    message["message"]["results"] = [
        {
            "node_bindings": {
                "n0": {"ids": ["MONDO:0001"]},
                "n1": {"ids": ["CHEBI:0001", "HP:0001"]},
            },
            "analyses": [{"edge_bindings": {"e0": {"ids": ["kedge"]}}}],
        }
    ]
    out = _overlay(message, logging.getLogger("test"))
    _per_analysis, cooccurrence, nodes = _overlay_summary(out)
    assert cooccurrence == [
        ("CHEBI:0001", "HP:0001", 5),
        ("CHEBI:0001", "MONDO:0001", 10),
    ]
    assert nodes["MONDO:0001"]["attributes"][0]["value"] == 100


def test_warm_shared_counts_reads_the_csr_file(csr_store, monkeypatch, caplog):
    warmed = []
    from shepherd_utils.omnicorp_csr import SharedCountsCSR

    def _warm(self, on_done=None):
        warmed.append(self.path)
        on_done(self.warm(), None)
        on_done(0, OSError("disk went away"))

    monkeypatch.setattr(SharedCountsCSR, "warm_in_background", _warm)
    curies_warmed = []
    monkeypatch.setattr(
        worker,
        "warm_file_in_background",
        lambda path, on_done: curies_warmed.append(path),
    )
    worker.LOGGER.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.INFO, logger=worker.LOGGER.name):
            worker.warm_shared_counts()
            assert warmed == [settings.omnicorp_shared_counts_csr_path]
            assert "read from the csr store" in caplog.text
            assert "shared-counts file warmed" in caplog.text
            assert (
                "warming the shared-counts file failed: disk went away" in caplog.text
            )

            assert curies_warmed == [settings.omnicorp_curies_lmdb_path]

            # Not when turned off, and never for the shared-counts LMDB.
            monkeypatch.setattr(settings, "omnicorp_shared_counts_warm", False)
            worker.warm_shared_counts()
            assert len(curies_warmed) == 1
            monkeypatch.setattr(settings, "omnicorp_shared_counts_warm", True)
            monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "lmdb")
            worker.warm_shared_counts()
            assert warmed == [settings.omnicorp_shared_counts_csr_path]
            assert len(curies_warmed) == 2
            assert "read from the lmdb store" in caplog.text
    finally:
        worker.LOGGER.removeHandler(caplog.handler)


# --- shadow mode: answer from the LMDB, compare the CSR file alongside


@pytest.fixture
def shadow(csr_store, tmp_path, monkeypatch):
    """Shadow mode over ``lmdb_envs``' counts; yields the record file."""
    records = tmp_path / "shadow.jsonl"
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "shadow")
    monkeypatch.setattr(settings, "omnicorp_shadow_log_path", str(records))
    return records


def _shadow_records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_shadow_returns_the_lmdb_answer_and_records_parity(shadow, caplog):
    logger = logging.getLogger("test.shadow")
    a, b = np.array([3, 1, 2, 9]), np.array([1, 2, 3, 99])
    with caplog.at_level(logging.INFO, logger="test.shadow"):
        result = worker.lookup_shared_counts(a, b, logger, "resp-1")

    assert result == worker._lookup_lmdb(a, b)
    (record,) = _shadow_records(shadow)
    assert record["response_id"] == "resp-1"
    assert (record["pairs"], record["hits"]) == (4, 2)
    assert (record["parity"], record["mismatches"]) == (True, 0)
    assert record["lmdb_ms"] >= 0 and record["csr_ms"] >= 0
    assert "mismatch_examples" not in record
    assert "parity ok" in caplog.text
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_shadow_treats_an_lmdb_zero_as_no_count(shadow, lmdb_envs, csr_store):
    """The LMDB can hold an explicit 0; the CSR file answers 0 either way."""
    _put_shared_counts(lmdb_envs["shared_counts_path"], {b"1_3": b"0"})
    worker.lookup_shared_counts(np.array([1, 1]), np.array([3, 2]))
    assert _shadow_records(shadow)[0]["parity"] is True


def test_shadow_records_disagreements_without_failing_the_query(
    shadow, csr_store, caplog, monkeypatch
):
    # The CSR file misses 2_3, has a different 1_2, and an extra 1_3.
    csr_store({"1_2": 11, "1_3": 7})
    monkeypatch.setattr(worker, "SHADOW_MISMATCH_EXAMPLES", 2)
    logger = logging.getLogger("test.shadow")
    a, b = np.array([1, 2, 3]), np.array([2, 3, 1])
    with caplog.at_level(logging.INFO, logger="test.shadow"):
        order, counts = worker.lookup_shared_counts(a, b, logger, "resp-2")

    # Still the LMDB's answer.
    assert dict(zip(order, counts)) == {0: 10, 1: 5, 2: None}
    (record,) = _shadow_records(shadow)
    assert (record["parity"], record["mismatches"]) == (False, 3)
    assert record["mismatch_examples"] == [
        {"pair": "1_2", "lmdb": 10, "csr": 11},
        {"pair": "2_3", "lmdb": 5, "csr": 0},
    ]
    assert "3 of 3 pairs differ" in caplog.text
    assert "parity FAILED" in caplog.text


def test_shadow_survives_a_broken_csr_file(shadow, monkeypatch, caplog):
    monkeypatch.setattr(
        settings, "omnicorp_shared_counts_csr_path", str(shadow) + ".missing"
    )
    logger = logging.getLogger("test.shadow")
    with caplog.at_level(logging.INFO, logger="test.shadow"):
        order, counts = worker.lookup_shared_counts(
            np.array([1]), np.array([2]), logger, "resp-3"
        )

    assert (order, counts) == ([0], [10])
    (record,) = _shadow_records(shadow)
    assert record["parity"] is None
    assert record["error"].startswith("FileNotFoundError")
    assert "csr_ms" not in record
    assert "the CSR lookup failed" in caplog.text


def test_shadow_still_fails_on_a_bad_lmdb_value(shadow, lmdb_envs):
    """The served path is the LMDB's, with its own strictness."""
    _put_shared_counts(lmdb_envs["shared_counts_path"], {b"1_2": b"\x00\x05"})
    with pytest.raises(ValueError, match="not ASCII decimal"):
        worker.lookup_shared_counts(np.array([1]), np.array([2]))
    assert not shadow.exists()


def test_shadow_record_file_is_optional_and_unwritable_is_not_fatal(
    shadow, monkeypatch, caplog
):
    logger = logging.getLogger("test.shadow")
    monkeypatch.setattr(settings, "omnicorp_shadow_log_path", "")
    assert worker.lookup_shared_counts(np.array([1]), np.array([2]), logger)[1] == [10]
    assert not shadow.exists()

    monkeypatch.setattr(
        settings, "omnicorp_shadow_log_path", str(shadow.parent / "no" / "dir.jsonl")
    )
    with caplog.at_level(logging.WARNING, logger="test.shadow"):
        assert worker.lookup_shared_counts(np.array([1]), np.array([2]), logger)[1] == [
            10
        ]
    assert "could not write" in caplog.text


def test_omnicorp_overlay_in_shadow_mode_matches_lmdb_and_records(shadow, monkeypatch):
    def message():
        return {
            "message": {
                "query_graph": {"nodes": {"n0": {}, "n1": {}}, "edges": {}},
                "knowledge_graph": {
                    "nodes": {c: {} for c in ("MONDO:0001", "CHEBI:0001", "HP:0001")},
                    "edges": {
                        "kedge": {"subject": "MONDO:0001", "object": "CHEBI:0001"}
                    },
                },
                "results": [
                    {
                        "node_bindings": {
                            "n0": {"ids": ["MONDO:0001"]},
                            "n1": {"ids": ["CHEBI:0001", "HP:0001"]},
                        },
                        "analyses": [{"edge_bindings": {"e0": {"ids": ["kedge"]}}}],
                    }
                ],
            }
        }

    logger = logging.getLogger("test")
    shadowed = _overlay(message(), logger, "resp-9")
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "lmdb")
    plain = _overlay(message(), logger)

    assert _overlay_summary(shadowed) == _overlay_summary(plain)
    assert len(_overlay_summary(shadowed)[1]) == 2
    (record,) = _shadow_records(shadow)
    assert (record["response_id"], record["pairs"], record["parity"]) == (
        "resp-9",
        3,
        True,
    )


def test_warm_shared_counts_in_shadow_mode_opens_both_stores(
    shadow, monkeypatch, caplog
):
    from shepherd_utils.omnicorp_csr import SharedCountsCSR

    warmed = []
    monkeypatch.setattr(
        SharedCountsCSR,
        "warm_in_background",
        lambda self, on_done=None: warmed.append(self.path),
    )
    worker.LOGGER.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.INFO, logger=worker.LOGGER.name):
            worker.warm_shared_counts()
    finally:
        worker.LOGGER.removeHandler(caplog.handler)
    assert "shadow mode" in caplog.text
    assert worker._shared_counts_env is not None
    assert warmed == [settings.omnicorp_shared_counts_csr_path]


def test_uuid4_text_is_distinct_version_4_uuids():
    import uuid

    rows = worker.uuid4_text(2000)
    assert rows.shape == (2000, 36)
    ids = [row.tobytes().decode("ascii") for row in rows]
    assert len(set(ids)) == 2000
    for text in ids:
        parsed = uuid.UUID(text)
        assert str(parsed) == text
        assert parsed.version == 4
        assert parsed.variant == uuid.RFC_4122


# --- the message stays JSON text where the overlay doesn't touch it


def test_existing_edges_are_written_back_byte_for_byte(lmdb_envs):
    """Members the overlay doesn't know, at every level, survive; so do edge
    values that don't round-trip through Python floats or need escaping."""
    edges = (
        '{"kedge_0":{"subject":"MONDO:0001","object":"CHEBI:0001",'
        '"attributes":[{"attribute_type_id":"x","value":[1.10,{"a":"\\u00e9}}"}]}],'
        '"extra":1E400}}'
    )
    message = _valid_2_0_message()
    message["message"]["knowledge_graph"]["edges"] = "EDGES"
    message["message"]["knowledge_graph"]["kg_extra"] = 1
    message["message"]["msg_extra"] = {"edges": {}}
    message["workflow"] = [{"id": "aragorn.omnicorp"}]
    data = orjson.dumps(message).replace(b'"EDGES"', edges.encode())

    out = worker.omnicorp_overlay(data, logging.getLogger("test"))

    assert edges[:-1].encode() in out
    decoded = json.loads(out)
    assert len(decoded["message"]["knowledge_graph"]["edges"]) == 3
    assert decoded["message"]["knowledge_graph"]["kg_extra"] == 1
    assert decoded["message"]["msg_extra"] == {"edges": {}}
    assert decoded["workflow"] == [{"id": "aragorn.omnicorp"}]


@pytest.mark.parametrize("kgraph", [{}, {"edges": None}, {"edges": {}}])
def test_overlay_of_a_message_without_edges(lmdb_envs, kgraph):
    message = _valid_2_0_message()
    message["message"]["knowledge_graph"] = {"nodes": {"MONDO:0001": {}}, **kgraph}
    message["message"]["results"] = []

    out = _overlay(message, logging.getLogger("test"))

    assert out["message"]["knowledge_graph"]["edges"] == {}
    assert worker._already_overlaid(out["message"]["knowledge_graph"])


def test_encode_response_with_and_without_edges():
    def encode(edges, new):
        response = {"message": {"knowledge_graph": {"edges": {}, "nodes": {}}}}
        out = worker.encode_response(response, memoryview(edges), new)
        return orjson.loads(out)["message"]["knowledge_graph"]

    assert encode(b"{}", b"") == {"nodes": {}, "edges": {}}
    assert encode(b'{"a":1}', b"") == {"nodes": {}, "edges": {"a": 1}}
    assert encode(b"{}", b'"b":2') == {"nodes": {}, "edges": {"b": 2}}
    assert encode(b'{"a":1}', b'"b":2') == {"nodes": {}, "edges": {"a": 1, "b": 2}}


def test_curies_are_json_escaped_in_cooccurrence_edges(lmdb_envs):
    curies = ['ODD:"quoted"\\', "ODD:%s-\u00e9"]
    _build_curies_lmdb(
        lmdb_envs["curies_path"],
        {c: {"pmc": 1, "index": i + 1} for i, c in enumerate(curies)},
    )
    message = _valid_2_0_message()
    message["message"]["knowledge_graph"]["nodes"] = {c: {} for c in curies}
    message["message"]["results"][0]["node_bindings"] = {"n0": {"ids": curies}}

    out = _overlay(message, logging.getLogger("test"))

    (edge,) = [
        e
        for e in out["message"]["knowledge_graph"]["edges"].values()
        if e["predicate"] == "biolink:occurs_together_in_literature_with"
    ]
    assert [edge["subject"], edge["object"]] == sorted(curies)


def test_curie_pairs_group_the_same_with_and_without_packing():
    """Too many nodes to pack a link into one integer: sorted as two keys."""
    rng = np.random.default_rng(3)
    codes, refs = rng.integers(0, 90, 500), rng.integers(0, 4, 500)
    analyses = [(i, 0) for i in range(4)]
    packed = worker.CuriePairs(codes.copy(), refs.copy(), 10, analyses)
    # Same codes, but over enough nodes that the packing would overflow.
    big = 2**31
    wide = worker.CuriePairs(codes // 10 * big + codes % 10, refs, big, analyses)
    for name in ("first", "second", "starts", "ends", "refs"):
        assert getattr(packed, name).tolist() == getattr(wide, name).tolist()
