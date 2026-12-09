"""The ARS merge / post-process hot paths: the shortcuts that keep them
fast must give the same answers as the full passes they stand in for."""

import copy

import pytest

from shepherd_utils.ars import blocklist
from shepherd_utils.ars import merge as merge_mod
from shepherd_utils.ars.merge import mergeDicts


def test_list_union_keeps_the_current_lists_order():
    """Upstream appended ``set(current) - set(merged)``, in hash-seed order;
    the same values are appended in the current list's order."""
    merged = {"ids": ["b"]}
    mergeDicts({"ids": ["d", "c", "b", "a", "c"]}, merged)
    assert merged["ids"] == ["b", "d", "c", "a"]


@pytest.fixture(params=["scan", "index"])
def attribute_lookup(request, monkeypatch):
    """Run an attributes test both ways: scanning (short lists) and through
    the type-id index (long ones)."""
    if request.param == "index":
        monkeypatch.setattr(merge_mod, "_ATTRIBUTE_INDEX_MIN_WORK", 0)
    else:
        monkeypatch.setattr(merge_mod, "_ATTRIBUTE_INDEX_MIN_WORK", 10**9)
    return request.param


def test_attributes_appended_in_one_merge_are_seen_by_later_ones(attribute_lookup):
    """The type-id index is kept up to date as attributes are appended: the
    second incoming attribute of a type folds into the first, exactly as
    when the merged list was rescanned for every attribute."""
    merged = {"attributes": [{"attribute_type_id": "x", "value": [0]}]}
    current = {
        "attributes": [
            {"attribute_type_id": "a", "value": [1]},
            {"attribute_type_id": "a", "value": [2, 1]},
            {"attribute_type_id": "x", "value": [0, 3]},
            {"attribute_type_id": "x", "value": "scalar"},
            {"attribute_type_id": "x", "value": [4]},
        ]
    }
    mergeDicts(current, merged)
    assert merged["attributes"] == [
        {"attribute_type_id": "x", "value": [0, 3]},
        {"attribute_type_id": "a", "value": [1, 2]},
        # a scalar value is appended, after which "x" is ambiguous (two of
        # them), so the last one is appended too
        {"attribute_type_id": "x", "value": "scalar"},
        {"attribute_type_id": "x", "value": [4]},
    ]


def test_attribute_values_of_objects_dedupe(attribute_lookup):
    merged = {"attributes": [{"attribute_type_id": "p", "value": [{"b": 1, "a": 2}]}]}
    mergeDicts(
        {"attributes": [{"attribute_type_id": "p", "value": [{"a": 2, "b": 1}, {}]}]},
        merged,
    )
    assert merged["attributes"][0]["value"] == [{"b": 1, "a": 2}, {}]


def _message(analyses=None, aux_edges=("e1",)):
    return {
        "message": {
            "knowledge_graph": {
                "nodes": {"X:1": {"name": "x"}, "Y:1": {"name": "y"}},
                "edges": {"e1": {"subject": "X:1", "object": "Y:1"}},
            },
            "auxiliary_graphs": {"aux1": {"edges": list(aux_edges)}},
            "results": [
                {
                    "node_bindings": {"n0": {"ids": ["X:1"]}},
                    "analyses": (
                        [{"edge_bindings": {"q": {"ids": ["e1"]}}}]
                        if analyses is None
                        else analyses
                    ),
                }
            ],
        }
    }


def _without_timestamps(data):
    for entry in data.get("logs", []):
        entry.pop("timestamp")
    return data


def test_remove_blocked_skips_the_walks_when_nothing_is_blocked(mocker):
    data = _message()
    expected = copy.deepcopy(data)
    cascade = mocker.spy(blocklist, "_cascade")

    report = blocklist.remove_blocked(data, {"BAD:1": {}}, "pk")

    cascade.assert_not_called()
    assert report == ("pk", [], [])
    assert data["message"] == expected["message"]
    # the two report entries are still logged
    assert [e["message"] for e in data["logs"]] == [
        "Removed the following bad nodes: []",
        "Removed the following counts: {'nodes': 0, 'edges': 0, 'results': 0, "
        "'auxiliary_graphs': 0, 'analyses': 0}",
    ]


def test_remove_blocked_runs_the_cascade_for_shapes_it_would_change(mocker):
    """No blocked node, but an empty analyses list or an empty aux graph
    is still removed by the full pass, so the shortcut does not apply."""
    for data in (_message(analyses=[]), _message(aux_edges=())):
        fast = copy.deepcopy(data)
        cascade = mocker.spy(blocklist, "_cascade")
        blocklist.remove_blocked(fast, {"BAD:1": {}}, "pk")
        assert cascade.call_count == 1
        mocker.stopall()
        full = copy.deepcopy(data)
        mocker.patch.object(blocklist, "_nothing_to_cascade", return_value=False)
        blocklist.remove_blocked(full, {"BAD:1": {}}, "pk")
        mocker.stopall()
        assert _without_timestamps(fast) == _without_timestamps(full)


def test_remove_blocked_still_removes_blocked_nodes():
    data = _message()
    _, removed, results = blocklist.remove_blocked(data, {"X:1": {}}, "pk")
    assert removed == [{"name": "x"}]
    assert len(results) == 1
    message = data["message"]
    assert message["results"] == []
    assert message["knowledge_graph"]["edges"] == {}
    assert "auxiliary_graphs" not in message
