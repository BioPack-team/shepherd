"""OMNICORP_SCORE_FIRST (prototype): aragorn.score reads the literature counts
and aragorn.omnicorp overlays only the kept results. Scores, order and the
final answer must be those of overlaying first."""

import copy
import json
import logging

import lmdb
import numpy as np
import pytest

from shepherd_utils.config import settings
from shepherd_utils.db import decode_message, encode_message
from shepherd_utils.local_ops import apply_local_steps
from shepherd_utils.omnicorp_csr import build_shared_counts_csr
from shepherd_utils.omnicorp_order import order_workflow, scores_before_overlay
from tests.helpers.generate_messages import creative_query
from tests.unit.aragorn.test_aragorn_scorer_modes import _gen_message, needs_rust
from workers.aragorn.worker import aragorn
from workers.aragorn_omnicorp import worker as overlay
from workers.aragorn_score import worker as scorer
from workers.bte.worker import bte

logger = logging.getLogger(__name__)
ENTRY = {"aragorn": aragorn, "bte": bte}


@pytest.mark.parametrize("ara", ["aragorn", "bte"])
@pytest.mark.asyncio
async def test_overlay_moves_last(ara, redis_mock, mocker, monkeypatch):
    monkeypatch.setattr(settings, "omnicorp_score_first", True)
    mocker.patch(
        f"workers.{ara}.worker.get_message",
        new_callable=mocker.AsyncMock,
        return_value=copy.deepcopy(creative_query),
    )
    task = ["t", {"query_id": "q", "response_id": "r", "workflow": "null"}]
    await ENTRY[ara](task, logger)
    workflow = json.loads(task[1]["workflow"])
    assert [op["id"] for op in workflow] == [
        f"{ara}.lookup",
        "aragorn.score",
        "sort_results_score",
        "filter_results_top_n",
        "filter_kgraph_orphans",
        "aragorn.omnicorp",
    ]
    assert scores_before_overlay(workflow[1:])
    assert not scores_before_overlay(workflow[1:-1])


def test_off_by_default():
    workflow = [{"id": "aragorn.omnicorp"}, {"id": "aragorn.score"}]
    assert order_workflow(workflow) is workflow
    assert not scores_before_overlay(workflow)


@pytest.fixture
def stores(tmp_path, monkeypatch):
    def build(response):
        rng = np.random.default_rng(0)
        nodes = sorted(response["message"]["knowledge_graph"]["nodes"])
        curies, csr = str(tmp_path / "curies.lmdb"), str(tmp_path / "counts.csr")
        env = lmdb.open(curies, subdir=False, map_size=1 << 26)
        with env.begin(write=True) as txn:
            for i, curie in enumerate(nodes):
                if i % 10:  # some nodes omnicorp doesn't know
                    record = {"pmc": int(rng.integers(0, 50000)), "index": i}
                    txn.put(curie.encode(), json.dumps(record).encode())
        env.close()
        low, high = np.triu_indices(len(nodes), 1)
        some = rng.random(len(low)) < 0.4
        counts = rng.integers(0, 60, int(some.sum()))
        build_shared_counts_csr(csr, lambda: [(low[some], high[some], counts)])
        monkeypatch.setattr(settings, "omnicorp_curies_lmdb_path", curies)
        monkeypatch.setattr(settings, "omnicorp_shared_counts_csr_path", csr)
        monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "csr")
        monkeypatch.setattr(overlay, "_curies_env", None)
        monkeypatch.setattr(overlay, "_shared_counts_csr", None)

    return build


class Blobs(dict):
    """The data db, for both workers."""

    def patch(self, monkeypatch):
        for module in (overlay, scorer):
            monkeypatch.setattr(module, "get_blob_sync", self.__getitem__)
            monkeypatch.setattr(module, "save_blob_sync", self.__setitem__)

    def keep_top(self, key, n):
        response = decode_message(self[key])
        ops = [
            {"id": "sort_results_score"},
            {"id": "filter_results_top_n", "parameters": {"max_results": n}},
            {"id": "filter_kgraph_orphans"},
        ]
        task = ["t", {"workflow": json.dumps(ops)}]
        apply_local_steps("sort_results_score", task, response, logger)
        self[key] = encode_message(response)


def _comparable(response):
    """(scores, everything else), with the overlay's random edge ids and
    generated support graph names replaced by what they stand for."""
    message = copy.deepcopy(response["message"])
    edges = message["knowledge_graph"]["edges"]

    def name(eid):
        edge = edges[eid]
        mine = any(s["resource_id"] == "infores:omnicorp" for s in edge["sources"])
        return json.dumps(edge, sort_keys=True) if mine else eid

    graphs = {
        k: sorted(name(e) for e in g["edges"])
        for k, g in (message.get("auxiliary_graphs") or {}).items()
    }
    scores, results = [], []
    for result in message["results"]:
        for analysis in result["analyses"]:
            scores.append(analysis.pop("score"))
            analysis["support_graphs"] = [
                graphs[g] for g in analysis.get("support_graphs") or []
            ]
        results.append(result)
    return scores, {
        "results": results,
        "nodes": message["knowledge_graph"]["nodes"],
        "edges": sorted(map(name, edges)),
        "graphs": sorted(graphs.values()),
    }


@needs_rust
@pytest.mark.parametrize("shape", ["plain", "nested", "cycles", "set"])
def test_same_answer_as_overlaying_first(shape, stores, monkeypatch):
    response = _gen_message(
        n_results=60,
        n_genes=30,
        seed=3,
        omnicorp=False,
        nested=shape == "nested",
        cycles=shape == "cycles",
    )
    message = response["message"]
    for node in message["knowledge_graph"]["nodes"].values():
        node["attributes"] = []  # gen_message writes the overlay's count
    if shape == "set":
        message["query_graph"]["nodes"]["sn"]["set_interpretation"] = "MANY"
        ids = [r["node_bindings"]["sn"]["ids"][0] for r in message["results"]]
        for i, result in enumerate(message["results"]):
            result["node_bindings"]["sn"]["ids"] += [ids[i - 1], ids[i - 2]]
    stores(response)

    blobs = Blobs(today=encode_message(response), first=encode_message(response))
    blobs.patch(monkeypatch)
    monkeypatch.setattr(settings, "aragorn_scorer", "rust")

    overlay.aragorn_omnicorp("today")
    scorer.aragorn_score("today")
    blobs.keep_top("today", 20)

    scorer.aragorn_score("first", count_literature=True)
    blobs.keep_top("first", 20)
    overlay.aragorn_omnicorp("first")

    scores, rest = _comparable(decode_message(blobs["today"]))
    scores_first, rest_first = _comparable(decode_message(blobs["first"]))
    assert scores_first == pytest.approx(scores, abs=1e-9)
    assert rest_first == rest
    assert any("infores:omnicorp" in e for e in rest["edges"])


@needs_rust
def test_fails_rather_than_scoring_without_the_counts(monkeypatch, tmp_path):
    blobs = Blobs(r=encode_message(_gen_message(n_results=5, n_genes=30)))
    blobs.patch(monkeypatch)
    before = blobs["r"]
    monkeypatch.setattr(settings, "aragorn_scorer", "rust")
    monkeypatch.setattr(settings, "omnicorp_curies_lmdb_path", str(tmp_path / "no"))
    with pytest.raises(RuntimeError, match="OMNICORP_SCORE_FIRST"):
        scorer.aragorn_score("r", count_literature=True)
    monkeypatch.setattr(settings, "aragorn_scorer", "python")
    with pytest.raises(RuntimeError, match="OMNICORP_SCORE_FIRST"):
        scorer.aragorn_score("r", count_literature=True)
    assert blobs["r"] == before
