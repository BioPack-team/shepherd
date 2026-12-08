"""Regression tests for the upstream ARS bugs the port deliberately fixes.

Each test names the upstream behavior it replaces. The golden suite pins the
corpus outputs; this file pins the *rules*, on inputs the corpus does not
happen to contain, so a future "restore parity" edit fails loudly here.

See docs/ARS_PARITY_REGISTER.md, "Deliberate divergences from upstream".
"""

import copy

import pytest

from shepherd_utils.ars import merge as ars_merge
from shepherd_utils.ars import premerge as ars_premerge
from shepherd_utils.ars import statuses
from shepherd_utils.ars.blocklist import remove_blocked

# ---------------------------------------------------------------------------
# premerge: the ARA's infores is reported, not stamped (deviation 21)
#
# Upstream's decorate_edges_with_infores had two bugs the port used to fix
# (an UnboundLocalError on sources with no primary, and one shared source
# dict whose role the last edge decided for all). The port no longer stamps
# anything, so neither can come back; these pin that it stays that way.
# ---------------------------------------------------------------------------


def test_edges_missing_the_ara_infores_are_reported_and_left_as_sent():
    edges = {
        # no primary: upstream raised UnboundLocalError here
        "e1": {
            "sources": [
                {
                    "resource_id": "infores:x",
                    "resource_role": "aggregator_knowledge_source",
                }
            ]
        },
        "e2": {
            "sources": [
                {
                    "resource_id": "infores:y",
                    "resource_role": "primary_knowledge_source",
                }
            ]
        },
        "e3": {"sources": []},
        "e4": {},
        "ok": {
            "sources": [
                {
                    "resource_id": "infores:aragorn",
                    "resource_role": "primary_knowledge_source",
                }
            ]
        },
    }
    data = {"message": {"knowledge_graph": {"edges": edges}}}
    sent = copy.deepcopy(data)
    missing = ars_premerge.edges_missing_infores(data, "infores:aragorn")
    assert missing == ["e1", "e2", "e3", "e4"]
    assert data == sent


def test_pre_merge_process_no_longer_stamps_the_infores():
    data = {
        "message": {
            "knowledge_graph": {
                "edges": {
                    "e1": {
                        "sources": [
                            {
                                "resource_id": "infores:x",
                                "resource_role": "primary_knowledge_source",
                            }
                        ]
                    }
                }
            }
        }
    }
    sent = copy.deepcopy(data)
    assert ars_premerge.pre_merge_process(data, "k", "agent", "infores:aragorn") == [
        "e1"
    ]
    assert data == sent
    assert not hasattr(ars_premerge, "decorate_edges_with_infores")


def test_an_unknown_ara_has_no_infores_to_check():
    """Upstream stamped ``infores:unknown`` for an agent without one; there
    is nothing to hold such an ARA's edges to."""
    data = {"message": {"knowledge_graph": {"edges": {"e1": {"sources": []}}}}}
    assert ars_premerge.edges_missing_infores(data, None) == []


# ---------------------------------------------------------------------------
# premerge.remove_phantom_support_graphs
# ---------------------------------------------------------------------------


def _support_graph_edge(*aux_ids):
    return {
        "attributes": [
            {"attribute_type_id": "biolink:support_graphs", "value": list(aux_ids)},
            {"attribute_type_id": "biolink:publications", "value": ["PMID:1"]},
        ]
    }


def test_support_graphs_with_no_auxiliary_graphs_at_all_are_phantoms():
    """Upstream skipped the whole pass when the response had no
    auxiliary_graphs (a debug line only), so every support_graphs reference
    in such a response -- all of them dangling -- went on into the merge."""
    data = {
        "message": {"knowledge_graph": {"edges": {"e1": _support_graph_edge("a1")}}}
    }
    phantoms = ars_premerge.remove_phantom_support_graphs(data)
    assert phantoms == {"e1": ["a1"]}
    attrs = data["message"]["knowledge_graph"]["edges"]["e1"]["attributes"]
    assert [a["attribute_type_id"] for a in attrs] == ["biolink:publications"]


def test_phantom_support_graphs_are_returned_for_the_report():
    """Upstream removed them silently; the port hands back what it removed
    (edge -> missing aux graph ids) so premerge can report it."""
    data = {
        "message": {
            "knowledge_graph": {
                "edges": {
                    "e1": _support_graph_edge("a1", "gone", "gone"),
                    "e2": _support_graph_edge("a1"),
                }
            },
            "auxiliary_graphs": {"a1": {"edges": ["e2"]}},
        }
    }
    assert ars_premerge.remove_phantom_support_graphs(data) == {"e1": ["gone"]}
    edges = data["message"]["knowledge_graph"]["edges"]
    assert len(edges["e1"]["attributes"]) == 1
    assert len(edges["e2"]["attributes"]) == 2
    # a second pass finds nothing left to remove
    assert ars_premerge.remove_phantom_support_graphs(data) == {}


# ---------------------------------------------------------------------------
# premerge.normalizeScores
# ---------------------------------------------------------------------------


def test_mixed_scored_and_unscored_results_do_not_raise():
    """Upstream ranked only the score-bearing results but popped one rank per
    RESULT, so a mixed response ran the list dry (IndexError, failing the
    callback) after handing earlier results the wrong scores."""
    results = [
        {"analyses": [{}]},  # no score
        {"analyses": [{"score": 0.9}]},
        {"analyses": [{}]},  # no score
        {"analyses": [{"score": 0.1}]},
    ]
    out = ars_premerge.normalizeScores(copy.deepcopy(results))
    assert "normalized_score" not in out[0]
    assert "normalized_score" not in out[2]
    # ranks go to the results they were computed from: 0.9 above 0.1
    assert out[1]["normalized_score"] == 100.0
    assert out[3]["normalized_score"] == 50.0


def test_all_scored_results_are_unaffected():
    results = [{"analyses": [{"score": s}]} for s in (0.2, 0.8)]
    out = ars_premerge.normalizeScores(copy.deepcopy(results))
    assert [r["normalized_score"] for r in out] == [50.0, 100.0]


# ---------------------------------------------------------------------------
# merge.mergeDicts
# ---------------------------------------------------------------------------


def _attrs(type_id, value):
    return {"attributes": [{"attribute_type_id": type_id, "value": value}]}


def test_object_valued_attributes_are_not_dropped():
    """Upstream deduped the union with set(). A value list of OBJECTS --
    publications carrying metadata, say -- raised "unhashable type: 'dict'",
    the generic except swallowed it, the break never ran, and because this is
    the else-branch of "append the whole attribute" the current agent's
    values were dropped from the merged message entirely."""
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("biolink:publications", [{"id": "PMID:2"}])),
        copy.deepcopy(_attrs("biolink:publications", [{"id": "PMID:1"}])),
    )
    assert len(out["attributes"]) == 1
    ids = [v["id"] for v in out["attributes"][0]["value"]]
    assert sorted(ids) == ["PMID:1", "PMID:2"]


def test_identical_object_values_are_deduped():
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("p", [{"id": "PMID:1"}])),
        copy.deepcopy(_attrs("p", [{"id": "PMID:1"}])),
    )
    assert out["attributes"][0]["value"] == [{"id": "PMID:1"}]


def test_scalar_values_still_union_and_dedupe():
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("p", ["PMID:2", "PMID:1"])),
        copy.deepcopy(_attrs("p", ["PMID:1", "PMID:3"])),
    )
    assert sorted(out["attributes"][0]["value"]) == ["PMID:1", "PMID:2", "PMID:3"]


def test_value_union_is_order_stable():
    """Upstream's set() union made the order depend on the hash seed, which
    the golden harness had to work around. Merged side first, then whatever
    the current side adds, both in their own order."""
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("p", ["c", "a"])),
        copy.deepcopy(_attrs("p", ["b", "a"])),
    )
    assert out["attributes"][0]["value"] == ["b", "a", "c"]


def test_mixed_scalar_and_object_values_survive():
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("p", ["PMID:2", {"id": "X"}])),
        copy.deepcopy(_attrs("p", [{"id": "X"}, "PMID:1"])),
    )
    value = out["attributes"][0]["value"]
    assert {"id": "X"} in value
    assert "PMID:1" in value and "PMID:2" in value
    assert len(value) == 3  # the duplicate object collapsed


def test_non_list_merged_value_is_coerced():
    """occurence_count == 1 only checks the CURRENT value is a list; upstream
    then did scalar + list, another TypeError into the same swallow."""
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("p", ["PMID:2"])),
        copy.deepcopy(_attrs("p", "PMID:1")),
    )
    assert sorted(out["attributes"][0]["value"]) == ["PMID:1", "PMID:2"]


def test_value_dedupe_does_not_collapse_distinct_types():
    out = ars_merge.mergeDicts(
        copy.deepcopy(_attrs("p", [1, "1"])),
        copy.deepcopy(_attrs("p", [True])),
    )
    assert len(out["attributes"][0]["value"]) == 3


def test_object_lists_without_a_keying_field_survive():
    """Objects in a list are matched on resource_id / qualifier_type_id.
    Upstream dropped every object carrying neither -- and from BOTH sides,
    since it replaced the merged list with the keyed map's values -- so a
    list of objects of any other shape merged to []."""
    out = ars_merge.mergeDicts({"a": [{"x": 1}]}, {"a": [{"y": 2}]})
    assert {"x": 1} in out["a"] and {"y": 2} in out["a"]


def test_unkeyed_objects_survive_alongside_keyed_ones():
    out = ars_merge.mergeDicts(
        {"sources": [{"resource_id": "infores:b"}, {"note": "keep me"}]},
        {"sources": [{"resource_id": "infores:a"}]},
    )
    assert {"note": "keep me"} in out["sources"]
    assert {"resource_id": "infores:a"} in out["sources"]
    assert {"resource_id": "infores:b"} in out["sources"]


def test_identical_unkeyed_objects_are_deduped():
    out = ars_merge.mergeDicts({"a": [{"x": 1}]}, {"a": [{"x": 1}]})
    assert out["a"] == [{"x": 1}]


def test_sources_sharing_a_resource_id_still_merge():
    """The keyed path is unchanged: same resource_id folds into one entry."""
    out = ars_merge.mergeDicts(
        {"sources": [{"resource_id": "infores:a", "upstream_resource_ids": ["u2"]}]},
        {"sources": [{"resource_id": "infores:a", "upstream_resource_ids": ["u1"]}]},
    )
    assert len(out["sources"]) == 1
    assert sorted(out["sources"][0]["upstream_resource_ids"]) == ["u1", "u2"]


def test_keys_after_attributes_are_still_merged():
    """Upstream returned out of the attributes branch, abandoning every key
    it had not reached yet."""
    current = {"attributes": [], "qualifiers": [{"qualifier_type_id": "q"}], "zzz": 1}
    merged = {"attributes": [], "qualifiers": [], "zzz": 2}
    out = ars_merge.mergeDicts(copy.deepcopy(current), copy.deepcopy(merged))
    assert out["qualifiers"] == [{"qualifier_type_id": "q"}]
    # reached at all: the scalar rule turns a real conflict into a list
    assert out["zzz"] == [2, 1]


def test_keys_after_analyses_are_still_merged():
    current = {"analyses": [{"a": 1}], "zzz": 1}
    merged = {"analyses": [{"b": 2}], "zzz": 2}
    out = ars_merge.mergeDicts(copy.deepcopy(current), copy.deepcopy(merged))
    assert out["analyses"] == [{"b": 2}, {"a": 1}]
    assert out["zzz"] == [2, 1]


def _nb(**ids):
    """TRAPI 2.0 node bindings: one {"ids": [...]} object per query node."""
    return {"node_bindings": {k: {"ids": list(v)} for k, v in ids.items()}}


def test_node_bindings_union_every_current_only_binding():
    """Upstream's else hung off the for, so only the LAST current-only id was
    carried -- and into a local map it never wrote back. (TRAPI 2.0: the
    union is of each query node's ``ids``, merged side first.)"""
    current = _nb(n0=["A"], n1=["B"], n2=["D"])
    merged = _nb(n0=["A"], n1=["C"], n2=["E"])
    out = ars_merge.mergeDicts(copy.deepcopy(current), copy.deepcopy(merged))
    nb = out["node_bindings"]
    assert nb["n0"] == {"ids": ["A"]}
    assert nb["n1"] == {"ids": ["C", "B"]}
    assert nb["n2"] == {"ids": ["E", "D"]}


def test_node_bindings_past_the_first_are_not_ignored():
    """Upstream keyed off node_value[0] only, so a node's second binding
    onward never took part in the merge."""
    current = _nb(n0=["A", "B"])
    merged = _nb(n0=["A"])
    out = ars_merge.mergeDicts(copy.deepcopy(current), copy.deepcopy(merged))
    assert out["node_bindings"]["n0"] == {"ids": ["A", "B"]}


def test_node_bindings_for_a_node_only_the_newcomer_has():
    current = _nb(n0=["A"], n9=["Z"])
    merged = _nb(n0=["A"])
    out = ars_merge.mergeDicts(copy.deepcopy(current), copy.deepcopy(merged))
    assert out["node_bindings"]["n9"] == {"ids": ["Z"]}


def test_node_binding_extra_members_are_folded_not_lost():
    """A NodeBinding allows additional properties; the ids union must not
    drop what else a binding carries."""
    current = {"node_bindings": {"n0": {"ids": ["B"], "note": "cur"}}}
    merged = {"node_bindings": {"n0": {"ids": ["A"], "other": 1}}}
    out = ars_merge.mergeDicts(copy.deepcopy(current), copy.deepcopy(merged))
    assert out["node_bindings"]["n0"] == {"ids": ["A", "B"], "other": 1, "note": "cur"}


def test_empty_message_wrappers_do_not_raise():
    """QueryGraph/KnowledgeGraph/Results returned early on None, leaving
    their attributes unset so the next getter raised AttributeError. And
    upstream's to_dict filled every absent component with {} -- an empty
    query graph / knowledge graph (no ``nodes``) and an empty
    auxiliary_graphs map are all invalid TRAPI 2.0, so they are omitted."""
    tm = ars_merge.TranslatorMessage({})
    assert tm.to_dict() == {"message": {"results": []}}
    assert ars_merge.QueryGraph(None).getNodes() == {}
    assert ars_merge.KnowledgeGraph(None).getEdges() == {}
    assert ars_merge.Results(None).getRaw() == []


def test_results_default_to_a_list_not_a_dict():
    """Upstream's to_dict emitted "results": {} -- results is a TRAPI array."""
    tm = ars_merge.TranslatorMessage({"knowledge_graph": {"nodes": {}, "edges": {}}})
    assert tm.to_dict()["message"]["results"] == []


# ---------------------------------------------------------------------------
# blocklist.remove_blocked
# ---------------------------------------------------------------------------


BLOCKED = {"BAD:1": {"name": "bad"}}


@pytest.mark.parametrize(
    "message",
    [
        pytest.param({"results": []}, id="no_knowledge_graph"),
        pytest.param(
            {"knowledge_graph": {"nodes": {"X:1": {}}, "edges": {}}, "results": []},
            id="no_auxiliary_graphs",
        ),
        pytest.param(
            {"knowledge_graph": {"nodes": {"X:1": {}}}, "auxiliary_graphs": {}},
            id="no_edges",
        ),
        pytest.param({}, id="empty_message"),
    ],
)
def test_remove_blocked_survives_ordinary_shapes(message):
    """Upstream bound its accumulators inside conditional branches and read
    them unconditionally, so any of these shapes -- an ordinary response with
    no aux graphs above all -- died on an UnboundLocalError."""
    pk, removed, dropped = remove_blocked({"message": message}, BLOCKED, "pk")
    assert pk == "pk"
    assert removed == [] and dropped == []


def test_path_bindings_are_pruned_for_every_path_id():
    """Upstream's removal loop sat outside the per-path loop and reused the
    loop variable's name, so it pruned only the last path id."""
    data = {
        "message": {
            "knowledge_graph": {
                "nodes": {"BAD:1": {"name": "bad"}, "G:1": {}},
                "edges": {
                    "e0": {"subject": "BAD:1", "object": "G:1"},
                    "e9": {"subject": "G:1", "object": "G:1"},
                },
            },
            # "kept" needs an edge that survives: an aux graph whose edges are
            # all removed is itself removed, and upstream counts an EMPTY
            # edge list as "all removed" too (a quirk the port keeps).
            "auxiliary_graphs": {"gone": {"edges": ["e0"]}, "kept": {"edges": ["e9"]}},
            "results": [
                {
                    "node_bindings": {"n0": {"ids": ["G:1"]}},
                    "analyses": [
                        {
                            "path_bindings": {
                                "p0": {"ids": ["gone", "kept"]},
                                "p1": {"ids": ["gone", "kept"]},
                            }
                        }
                    ],
                }
            ],
        }
    }
    remove_blocked(data, BLOCKED, "pk")
    pb = data["message"]["results"][0]["analyses"][0]["path_bindings"]
    assert pb == {"p0": {"ids": ["kept"]}, "p1": {"ids": ["kept"]}}


def test_empty_path_bindings_do_not_raise():
    data = {
        "message": {
            "knowledge_graph": {"nodes": {"BAD:1": {}}, "edges": {}},
            "auxiliary_graphs": {},
            "results": [
                {
                    "node_bindings": {"n0": {"ids": ["G:1"]}},
                    "analyses": [{"path_bindings": {}}],
                }
            ],
        }
    }
    remove_blocked(data, BLOCKED, "pk")  # no raise


def test_analysis_support_graphs_match_removed_aux_graphs():
    """Upstream compared analysis support_graphs (aux graph ids) against
    removed EDGE ids, which never matches, so a support graph that really had
    gone away stayed on the analysis."""
    data = {
        "message": {
            "knowledge_graph": {
                "nodes": {"BAD:1": {"name": "bad"}, "G:1": {}},
                "edges": {"e0": {"subject": "BAD:1", "object": "G:1"}},
            },
            "auxiliary_graphs": {"gone": {"edges": ["e0"]}},
            "results": [
                {
                    "node_bindings": {"n0": {"ids": ["G:1"]}},
                    "analyses": [
                        {
                            "edge_bindings": {},
                            "support_graphs": ["gone", "still_here"],
                        }
                    ],
                }
            ],
        }
    }
    remove_blocked(data, BLOCKED, "pk")
    analysis = data["message"]["results"][0]["analyses"][0]
    assert analysis["support_graphs"] == ["still_here"]


# ---------------------------------------------------------------------------
# statuses
# ---------------------------------------------------------------------------


def test_unknown_status_never_reaches_the_column():
    """Upstream wrote whatever it was handed. A one-character nonsense status
    is not terminal (the parent never completes) and is not 'R' (the watchdog
    never reaps it), so the message was stranded for good."""
    assert statuses.coerce_status("X", "D") == "D"
    assert statuses.coerce_status("not a status", "D") == "D"
    assert statuses.coerce_status(None, "U") == "U"
    assert statuses.coerce_status(42, "U") == "U"
    # known letters and long names still pass through
    assert statuses.coerce_status("E", "D") == "E"
    assert statuses.coerce_status("Stopped", "D") == "S"
    with pytest.raises(statuses.InvalidStatus):
        statuses.validate_letter("X")


# ---------------------------------------------------------------------------
# Relay PR #924: the annotator runs on one long-lived event loop
# ---------------------------------------------------------------------------


def test_annotator_calls_share_one_event_loop():
    """The annotator caches HTTP clients between calls (the Elasticsearch
    backend's httpx.AsyncClient is not keyed by loop), and their pooled
    connections belong to the loop that opened them. A fresh loop per call
    (asyncio.run) stranded them on a closed loop from the second call on, so
    every call in a process runs on the same loop, as upstream since PR
    #924."""
    import asyncio

    from shepherd_utils.ars.annotate import run_on_annotator_loop

    async def current_loop():
        return asyncio.get_running_loop()

    first = run_on_annotator_loop(current_loop())
    second = run_on_annotator_loop(current_loop())
    assert first is second
    assert not first.is_closed()


def test_annotator_loop_is_per_thread():
    """Tests run pool work on worker threads: each thread gets its own loop
    rather than two threads driving one."""
    import asyncio
    import threading

    from shepherd_utils.ars.annotate import run_on_annotator_loop

    async def current_loop():
        return asyncio.get_running_loop()

    here = run_on_annotator_loop(current_loop())
    there = []
    thread = threading.Thread(
        target=lambda: there.append(run_on_annotator_loop(current_loop()))
    )
    thread.start()
    thread.join()
    assert there and there[0] is not here


# ---------------------------------------------------------------------------
# Relay PR #909, ported as a per-call pause (benchmarks/ars_gc/README.md)
# ---------------------------------------------------------------------------


def test_ars_pool_entry_points_pause_the_collector_per_call():
    """The collector is off while an ARS pool call runs and back on after
    it, even when the call raises; the entry points still pickle by name,
    as the process pool needs."""
    import gc
    import pickle

    from shepherd_utils.process_pool import with_gc_paused
    from workers.ars_merge import worker as merge_worker
    from workers.ars_premerge import worker as premerge_worker

    seen = []

    @with_gc_paused
    def work(fail):
        seen.append(gc.isenabled())
        if fail:
            raise RuntimeError("boom")

    assert gc.isenabled()
    work(False)
    with pytest.raises(RuntimeError):
        work(True)
    assert seen == [False, False]
    assert gc.isenabled()

    for entry in (
        premerge_worker.intake_in_child,
        merge_worker.merge_and_postprocess_in_child,
    ):
        assert hasattr(entry, "__wrapped__")
        assert pickle.loads(pickle.dumps(entry)) is entry
