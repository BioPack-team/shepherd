"""End-to-end ARAXQuery parity: the Shepherd port vs. goldens from upstream ARAX.

``query_parity/run_upstream.py`` ran each case through ARAX's own
ARAXQuery.query() (RTXteam/RTX @ 9485431, TRAPI 1.6) against the Expand parity
mock Retriever, with small synthetic data files (tier0 overlay,
curie_to_pmids, COHD, ExplainableDTD, FDA drugs) and recorded the status, the
final envelope (minus its id, datetime and logs), the INFO+ log and every
request sent to the KP (``goldens_trapi16.json.gz``). The port speaks TRAPI
2.0: it runs the 2.0 cases in ``query_parity/query_cases.py`` against the mock
Retriever's 2.0 mode and must produce ``goldens.json.gz``, the TRAPI 2.0
translation of that record (``trapi2_goldens.py``, which lists its rules),
apart from the intended differences below.

Like the Expand parity test it runs the port in a subprocess with
PYTHONHASHSEED=0.
"""

import gzip
import json
import os
import subprocess
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
QP = os.path.join(HERE, "query_parity")
sys.path.insert(0, QP)
sys.path.insert(0, HERE)
from query_cases import CASES  # noqa: E402
from test_expand_parity import _first_diff, _sort_ids  # noqa: E402
from trapi2_goldens import QUERY_ID_LOST  # noqa: E402

FIELDS = [
    "exception",
    "status",
    "error_code",
    "http_status",
    "message",
    "envelope",
    "logs",
    "requests",
]
# overlay_exposures_data is removed (E-8), so it is not listed as allowable
REMOVED_OVERLAY = "'overlay_exposures_data', "
# Fields exempt from comparison, by case
EXPECTED_DIFFERENCES = {
    # DEC-23: a node-only query graph is rejected (MissingQEdgeAndQPath, 501),
    # as in upstream's trapi2.0; upstream 9485431 answered it from rtx-kg2.
    # See test_node_only_query_graph_is_rejected
    "tpl_one_node": set(FIELDS),
    # E-4 / E-6: the legacy `filter` command is removed; see
    # test_removed_filter_command_is_unrecognized
    "dsl_removed_filter_command": {"error_code", "message", "logs", "envelope"},
    # E-4 and upstream trapi2.0 (2add4986): overlay_connect_knodes no longer
    # emits the disabled predict_drug_treats_disease overlay (which fails the
    # plan upstream @ 9485431) nor COHD's paired_concept_frequency, and makes
    # one NGD per qnode pair, Fisher only for qedge-connected pairs and Jaccard
    # only through a connected middle qnode, so the plan completes; see
    # test_connect_knodes_runs_upstream_trapi2_translation
    "wf_connect_knodes": {
        "error_code",
        "message",
        "logs",
        "envelope",
        "status",
        "http_status",
    },
    # DEC-10: a user-specified KP list (fill's allowlist) is forwarded to
    # Retriever as parameters.kp instead of being checked against SmartAPI
    # metadata, which in upstream rejects the query
    "wf_fill_qedge_keys_and_allowlist": {
        "error_code",
        "message",
        "logs",
        "envelope",
        "status",
        "http_status",
        "requests",
    },
}
# TRAPI 2.0 (H5 in trapi2_goldens.py): a subclass child bound to a qnode with
# several ids has no NodeBinding.query_id in 2.0, so ARAX records no parent
# for it and adds no subclass_of edge; the results built on that differ. The
# KP request (the case sends one, before any answer) and the outcome are
# compared; test_expand_parity pins the lost parent itself.
for _case in QUERY_ID_LOST["query_parity"]:
    EXPECTED_DIFFERENCES.setdefault(_case, set()).update(
        {"message", "envelope", "logs"}
    )
# DEC-23: still a MissingQEdgeAndQPath error, as upstream recorded, but with
# upstream trapi2.0's HTTP 501 and message; see
# test_node_only_query_graph_is_rejected
EXPECTED_DIFFERENCES["val_no_edges_or_paths"] = {
    "http_status",
    "message",
    "envelope",
    "logs",
}
# DEC-38: MANY and ALL set queries are rejected, as in upstream master
# (7efb2b457); upstream 9485431 sent them to the KP. See
# test_set_queries_are_rejected
SET_QUERIES = (
    "trapi_set_interpretation_all",
    "trapi_set_interpretation_many_and_is_set",
)
for _case in SET_QUERIES:
    EXPECTED_DIFFERENCES[_case] = set(FIELDS)
# Upstream master (7efb2b457): a workflow operation ARAX doesn't have keeps the
# translator's own error code, where upstream 9485431 reported UnhandledError
# with a traceback. See test_a_rejected_workflow_keeps_the_translators_error
EXPECTED_DIFFERENCES["workflow_unknown_op"] = {
    "error_code",
    "message",
    "envelope",
    "logs",
}
# DEC-25: connect(action=xcrg) runs catrax-xcrg 1.1.0, not the xCRG
# upstream's goldens were recorded with: it ranks the same answers with its new
# ranker, sends its TF batches concurrently and logs differently; see
# test_xcrg_answers_are_upstreams_reranked
EXPECTED_DIFFERENCES["mvp2_xcrg_route"] = {"envelope", "logs", "requests"}
# DEC-26: still UnknownQEdgeProperty, with upstream trapi2.0's TRAPI 2.0 wording
EXPECTED_DIFFERENCES["val_singular_predicate"] = {"message", "envelope", "logs"}
# D-25 fix: a TRAPI qnode's name is resolved to ids, so the query runs instead of
# failing with QueryGraphNoIds; see test_trapi_qnode_name_runs_as_araxi_name_does
EXPECTED_DIFFERENCES["trapi_qnode_name"] = set(FIELDS)
# D-23, fixed by upstream trapi2.0 (2add4986, sync items 14-15): support-graph
# edges and nodes are merged into the KG with empty qedge_keys / qnode_keys, so
# the filter_kg / filter_results actions that read them no longer crash with
# "'Edge' object has no attribute 'qedge_keys'" as upstream 9485431 did. The KP
# requests (sent before the crash) are compared; see
# test_filters_run_on_support_graph_edges
SUPPORT_EDGE_QEDGE_KEYS_CRASH = (
    "dsl_expand_overlays_filters",
    "filter_kg_top_n_and_percentile",
    "filter_kg_discrete_attribute_and_property",
    "filter_results_counts",
    "wf_filter_kgraph_numeric",
    "wf_filter_kgraph_discrete",
)
for _case in SUPPORT_EDGE_QEDGE_KEYS_CRASH:
    EXPECTED_DIFFERENCES[_case] = set(FIELDS) - {"requests", "exception"}
# Upstream trapi2.0 (2add4986, sync items 14 and 16): after an exclude=true
# qedge, Expand sweeps up the nodes no remaining edge uses, and drops the
# support graphs of the excluded edges; only Expand's log lines differ (ARAX's
# final KG cleanup removed them from the envelope already). See
# test_exclude_sweeps_orphan_nodes_and_support_graphs
EXCLUDE_SWEEP = ("araxi_exclude", "trapi_exclude")
for _case in EXCLUDE_SWEEP:
    EXPECTED_DIFFERENCES[_case] = {"logs"}
# Upstream trapi2.0 (b5d02852, #2904; sync item 26): ResultTransformer's
# orphan-binding prune skips a qnode with no binding (a result whose optional
# group did not match), where upstream 9485431 raised KeyError: 'n2' out of
# ARAXQuery.query. These queries now complete; the KP requests (sent before the
# crash) are compared. See test_optional_group_results_without_a_binding_complete
OPTIONAL_GROUP_PRUNE_CRASH = ("optional_group_query", "araxi_is_set_and_option_group")
for _case in OPTIONAL_GROUP_PRUNE_CRASH:
    EXPECTED_DIFFERENCES[_case] = set(FIELDS) - {"requests"}
# Cases that cannot pass on TRAPI 2.0 yet, as strict xfails
XFAIL = {
    "mvp2_xcrg_route": "BioPack-team/shepherd#276: catrax-xcrg 1.1.0 fails "
    "on the NaN p_value in the mock Retriever's answer (strict JSON parse)",
}


def _sort_aux_graph_edges(envelope):
    """An aux graph's ``edges`` are a set ResultTransformer lists in set order
    (``list(group_edge_keys)``, upstream too), and that order changes with the
    order the set was filled in: upstream trapi2.0 (sync item 24) sorts the
    binding ids it is filled from. Compare them order-insensitively."""
    message = envelope.get("message") if isinstance(envelope, dict) else None
    for aux_graph in ((message or {}).get("auxiliary_graphs") or {}).values():
        if isinstance(aux_graph.get("edges"), list):
            aux_graph["edges"] = sorted(aux_graph["edges"])
    return envelope


def _upstream_view(field, value):
    """Upstream's value with the intended, line-level differences applied."""
    return json.loads(json.dumps(value).replace(REMOVED_OVERLAY, ""))


@pytest.fixture(scope="module")
def outputs(tmp_path_factory):
    out_path = tmp_path_factory.mktemp("query_parity") / "port.json"
    env = dict(os.environ, PYTHONHASHSEED="0")
    proc = subprocess.run(
        [sys.executable, os.path.join(QP, "run_port.py"), str(out_path)],
        env=env,
        capture_output=True,
        text=True,
        timeout=900,
    )
    assert proc.returncode == 0, proc.stderr[-4000:]
    with open(out_path) as f:
        port = json.load(f)
    with gzip.open(os.path.join(QP, "goldens.json.gz"), "rt") as f:
        upstream = json.load(f)
    return upstream, port


@pytest.mark.parametrize(
    "case",
    [
        (
            pytest.param(c[0], marks=pytest.mark.xfail(strict=True, reason=XFAIL[c[0]]))
            if c[0] in XFAIL
            else c[0]
        )
        for c in CASES
    ],
)
def test_query_matches_upstream(outputs, case):
    upstream, port = outputs
    exempt = EXPECTED_DIFFERENCES.get(case, set())
    for field in FIELDS:
        if field in exempt:
            continue
        want, got = _upstream_view(field, upstream[case][field]), port[case][field]
        if field in ("requests", "envelope"):
            want, got = _sort_ids(want), _sort_ids(got)
        if field == "envelope":
            want, got = _sort_aux_graph_edges(want), _sort_aux_graph_edges(got)
            # Only the port echoes the workflow (see
            # test_the_response_echoes_the_workflow)
            got = {k: v for k, v in got.items() if k != "workflow"} if got else got
        diff = _first_diff(want, got, field)
        assert diff is None, f"{case}: differs from upstream ARAX at {diff}"


def test_the_response_echoes_the_workflow(outputs):
    """Upstream master (7efb2b457): the Response repeats the workflow it ran;
    upstream 9485431 left it out."""
    upstream, port = outputs
    echoed = {
        name: (rec["envelope"] or {}).get("workflow")
        for name, rec in port.items()
        if (rec["envelope"] or {}).get("workflow") is not None
    }
    # neither of these could be translated, so nothing was run
    untranslatable = ("workflow_unknown_op", "wf_filter_results_top_n_not_int")
    assert echoed == {
        name: query["workflow"]
        for name, query in CASES
        if "workflow" in query and name not in untranslatable
    }
    assert not any("workflow" in (rec["envelope"] or {}) for rec in upstream.values())


def test_a_rejected_workflow_keeps_the_translators_error(outputs):
    upstream, port = outputs
    assert upstream["workflow_unknown_op"]["error_code"] == "UnhandledError"
    assert port["workflow_unknown_op"]["error_code"] == "NotImplementedError"
    assert port["workflow_unknown_op"]["http_status"] == 400
    assert "Traceback" not in port["workflow_unknown_op"]["message"]


def test_removed_filter_command_is_unrecognized(outputs):
    _, port = outputs
    rec = port["dsl_removed_filter_command"]
    assert rec["status"] == "ERROR"
    assert rec["error_code"] == "UnrecognizedCommand"
    assert rec["message"] == "Unrecognized command filter"


def test_stored_response_url_is_shepherds(outputs):
    """DEC-3: envelope.id is where Shepherd serves the stored response."""
    upstream, port = outputs
    stored = [
        n
        for n, rec in upstream.items()
        if rec["envelope_id"]
        and n not in XFAIL
        and n not in ("tpl_one_node", *SET_QUERIES)  # DEC-23, DEC-38
    ]
    assert stored
    for name in stored:
        assert port[name]["envelope_id"] == "http://shepherd.test/arax/response/R1"
        assert (
            "INFO",
            "",
            "Result was stored with id R1. It can be viewed at URL",
        ) in [tuple(x) for x in port[name]["logs"]]


@pytest.mark.parametrize("case", SET_QUERIES)
def test_set_queries_are_rejected(outputs, case):
    """DEC-38: neither ARAX nor Retriever does set logic, so nothing is queried."""
    _, port = outputs
    rec = port[case]
    assert rec["status"] == "ERROR"
    assert rec["error_code"] == "UnsupportedSetInterpretation"
    assert rec["http_status"] == 400
    assert rec["requests"] == []


def _xcrg_answers(envelope):
    """The envelope with its results keyed by answer and without their
    (rank-derived) scores."""
    envelope = json.loads(json.dumps(envelope))
    message = envelope["message"]
    results = {}
    for result in message.pop("results"):
        for analysis in result["analyses"]:
            assert analysis.pop("scoring_method") == "xcrg-result-filtering-v2"
            analysis.pop("score")
        results[json.dumps(result["node_bindings"], sort_keys=True)] = result
    return envelope, results


def _xcrg_requests(requests):
    """Retriever requests in a stable order, timeout as a number (TOM's is a float)."""
    for request in requests:
        parameters = request["body"]["parameters"]
        parameters["timeout"] = float(parameters["timeout"])
    return sorted(_sort_ids(requests), key=lambda r: json.dumps(r, sort_keys=True))


@pytest.mark.xfail(strict=True, reason=XFAIL["mvp2_xcrg_route"])
def test_xcrg_answers_are_upstreams_reranked(outputs):
    """DEC-25: catrax-xcrg finds upstream's answers, with the same evidence,
    support graphs and Retriever lookups; only its ranking (and so the result
    order and scores) and its logs differ."""
    upstream, port = outputs
    want, got = upstream["mvp2_xcrg_route"], port["mvp2_xcrg_route"]
    want_envelope, want_results = _xcrg_answers(_sort_ids(want["envelope"]))
    got_envelope, got_results = _xcrg_answers(_sort_ids(got["envelope"]))
    assert _first_diff(want_envelope, got_envelope, "envelope") is None
    assert _first_diff(want_results, got_results, "results") is None
    scores = [r["analyses"][0]["score"] for r in got["envelope"]["message"]["results"]]
    assert scores == [1.0, 0.8, 0.6, 0.4, 0.2]
    assert _xcrg_requests(got["requests"]) == _xcrg_requests(want["requests"])
    assert [
        "WARNING",
        "",
        "xCRG Retriever returned non-complete status None: None",
    ] in got["logs"]
    assert not [log for log in got["logs"] if log[0] == "ERROR"]


def test_trapi_qnode_name_runs_as_araxi_name_does(outputs):
    """D-25 fix: upstream ignores a TRAPI qnode's name (QueryGraphNoIds); the port
    resolves it as ARAXi's add_qnode(name=...) does (araxi_create_envelope_and_name),
    and queries the KP with the ids the name resolved to."""
    upstream, port = outputs
    assert upstream["trapi_qnode_name"]["error_code"] == "QueryGraphNoIds"
    rec = port["trapi_qnode_name"]
    assert rec["status"] == "OK"
    assert [
        "INFO",
        "",
        "Resolved QueryGraph node 'n0' name 'MONDO thing 2' to ids ['MONDO:2']",
    ] in rec["logs"]
    (request,) = rec["requests"]
    # DEC-24: only the id-less qnode is sent as a set (COLLATE)
    assert request["body"]["message"]["query_graph"]["nodes"] == {
        "n0": {"ids": ["MONDO:2"]},
        "n1": {
            "categories": ["biolink:ChemicalEntity"],
            "set_interpretation": "COLLATE",
        },
    }
    assert rec["envelope"]["message"]["query_graph"]["nodes"]["n0"]["ids"] == [
        "MONDO:2"
    ]


def test_fill_allowlist_is_forwarded_to_retriever(outputs):
    """DEC-10: fill's allowlist becomes Retriever's parameters.kp."""
    _, port = outputs
    rec = port["wf_fill_qedge_keys_and_allowlist"]
    assert rec["status"] == "OK"
    (forwarded,) = [
        r for r in rec["requests"] if (r["body"].get("parameters") or {}).get("kp")
    ]
    assert forwarded["body"]["parameters"]["kp"] == ["infores:retriever"]


def test_connect_knodes_runs_upstream_trapi2_translation(outputs):
    """upstream trapi2.0 (2add4986): upstream @ 9485431's plan fails on
    predict_drug_treats_disease; the port runs upstream trapi2.0's rewritten
    overlay_connect_knodes, and the plan completes. The KP requests are
    upstream's."""
    upstream, port = outputs
    case = "wf_connect_knodes"
    rec = port[case]
    assert upstream[case]["error_code"] == "UnknownAction"
    assert rec["status"] == "OK"
    assert rec["requests"] == upstream[case]["requests"]
    ngd = (
        "overlay(action=compute_ngd,default_value=inf,virtual_relation_label="
        "connect_knodes_ngd_{0}_{1},subject_qnode_key={0},object_qnode_key={1})"
    )
    fisher = (
        "overlay(action=fisher_exact_test,virtual_relation_label="
        "connect_knodes_fisher_n1_n2,subject_qnode_key={0},object_qnode_key={1})"
    )
    assert rec["envelope"]["operations"]["actions"] == [
        "expand()",
        "scoreless_resultify(ignore_edge_direction=true)",
        ngd.format("n0", "n1"),
        ngd.format("n0", "n2"),
        ngd.format("n1", "n2"),
        fisher.format("n1", "n2"),
        fisher.format("n2", "n1"),
        "overlay(action=compute_jaccard,virtual_relation_label=connect_knodes_jaccard_n2_n0,"
        "start_node_key=n2,end_node_key=n0,intermediate_node_key=n1)",
        "rank_results()",
    ]


@pytest.mark.parametrize("case", ["val_no_edges_or_paths", "tpl_one_node"])
def test_node_only_query_graph_is_rejected(outputs, case):
    """DEC-23: TRAPI 2.0 allows a query graph with nodes only, but Retriever
    needs an edge, so ARAX answers 501 Not Implemented and queries nothing."""
    _, port = outputs
    rec = port[case]
    assert rec["status"] == "ERROR"
    assert rec["error_code"] == "MissingQEdgeAndQPath"
    assert rec["http_status"] == 501
    assert rec["requests"] == []


@pytest.mark.parametrize("case", SUPPORT_EDGE_QEDGE_KEYS_CRASH)
def test_filters_run_on_support_graph_edges(outputs, case):
    """D-23 is fixed (upstream trapi2.0 2add4986): upstream 9485431 crashed on
    a support-graph edge without qedge_keys; the port gets past the filters.
    wf_filter_kgraph_numeric ranks results that bind edges the KG filters
    removed (RTX 7efb2b457; its ranker raised a KeyError before, D-20)."""
    upstream, port = outputs
    assert "has no attribute 'qedge_keys'" in upstream[case]["message"]
    rec = port[case]
    assert "qedge_keys" not in (rec["message"] or "")
    assert rec["status"] == "OK", rec["message"]
    assert rec["envelope"]["message"]["results"]


@pytest.mark.parametrize("case", EXCLUDE_SWEEP)
def test_exclude_sweeps_orphan_nodes_and_support_graphs(outputs, case):
    """Upstream trapi2.0 (2add4986): Expand's KG after the exclude=true qedge
    keeps only n1's connected node, and no support graph of an excluded edge
    (so no warning about its missing edge); the rest of the log is upstream's."""
    upstream, port = outputs
    dropped = [
        [
            "WARNING",
            "",
            "for aux graph aux4, edge missing_edge is not in the KG; skipping edge",
        ],
        [
            "INFO",
            "",
            "2 node(s) in the knowledge graph are missing a biolink:description attribute.",
        ],
        [
            "INFO",
            "",
            "After Expand, the KG has 6 nodes and 3 edges (e0: 1, n0: 1, n1: 5, Unbound: 0)",
        ],
    ]
    added = [
        [
            "INFO",
            "",
            "1 node(s) in the knowledge graph are missing a biolink:description attribute.",
        ],
        [
            "INFO",
            "",
            "After Expand, the KG has 2 nodes and 1 edges (e0: 1, n0: 1, n1: 1, Unbound: 0)",
        ],
    ]
    want = upstream[case]["logs"]
    at = want.index(dropped[0])
    assert want[at : at + 3] == dropped
    assert port[case]["logs"] == want[:at] + added + want[at + 3 :]


@pytest.mark.parametrize("case", OPTIONAL_GROUP_PRUNE_CRASH)
def test_optional_group_results_without_a_binding_complete(outputs, case):
    """Upstream trapi2.0 (b5d02852, sync item 26): a result whose optional
    group did not match has no binding for the group's qnode; ResultTransformer
    skips it instead of raising KeyError, as upstream 9485431 did."""
    upstream, port = outputs
    assert upstream[case]["exception"] == "KeyError: 'n2'"
    rec = port[case]
    assert rec["exception"] is None
    assert rec["status"] == "OK", rec["message"]
    results = rec["envelope"]["message"]["results"]
    assert {"n0", "n1"} <= set(results[-1]["node_bindings"])
    without_n2 = [r for r in results if "n2" not in r["node_bindings"]]
    assert without_n2 and all(
        set(r["analyses"][0]["edge_bindings"]) == {"e0"} for r in without_n2
    )
    assert any("n2" in r["node_bindings"] for r in results)
