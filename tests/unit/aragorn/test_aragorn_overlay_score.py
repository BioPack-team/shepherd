"""The fused aragorn.overlay_score worker and its workflow rewrite.

The fused worker must produce what the split pair produces: aragorn.omnicorp
saving the overlaid response, then aragorn.score loading, scoring and saving
it again. Both run here over the same in-memory store, in the stored format.
"""

import importlib.util
import itertools
import json
import logging
from pathlib import Path

import lmdb
import pytest

from shepherd_utils.config import settings
from shepherd_utils.db import decode_message, encode_message
from shepherd_utils.trapi import prepare_stored_response
from shepherd_utils.workflows import FUSED_OVERLAY_SCORE, fuse_overlay_score
from workers.aragorn_omnicorp import worker as omnicorp
from workers.aragorn_overlay_score import worker as fused
from workers.aragorn_score import worker as score

ROOT = Path(__file__).resolve().parents[3]


def _gen_message(**kwargs):
    """benchmarks/aragorn_score/gen_message.py, which isn't a package."""
    spec = importlib.util.spec_from_file_location(
        "gen_message", ROOT / "benchmarks" / "aragorn_score" / "gen_message.py"
    )
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    message = gen.make_message(omnicorp=False, **kwargs)
    # gen_message stamps omnicorp's node count, which marks a message as
    # already overlaid.
    for node in message["knowledge_graph"]["nodes"].values():
        node["attributes"] = []
    return {"message": message, "workflow": [{"id": "aragorn.omnicorp"}]}


@pytest.fixture
def stores(tmp_path, monkeypatch):
    """Curie and shared-count LMDBs for the generated message's nodes."""
    message = _gen_message(n_results=60, n_genes=40, max_paths=4, seed=3)
    nodes = sorted(message["message"]["knowledge_graph"]["nodes"])
    curies_path = tmp_path / "curies.db"
    shared_path = tmp_path / "shared_counts.db"
    env = lmdb.open(str(curies_path), subdir=False, map_size=64 << 20)
    with env.begin(write=True) as txn:
        for i, curie in enumerate(nodes):
            txn.put(curie.encode(), json.dumps({"pmc": 10 + i, "index": i}).encode())
    env.close()
    env = lmdb.open(str(shared_path), subdir=False, map_size=64 << 20)
    with env.begin(write=True) as txn:
        for i, j in itertools.combinations(range(len(nodes)), 2):
            if (i * 31 + j) % 3 == 0:
                txn.put(f"{i}_{j}".encode(), str(1 + (i + j) % 50).encode())
    env.close()
    monkeypatch.setattr(settings, "omnicorp_curies_lmdb_path", str(curies_path))
    monkeypatch.setattr(settings, "omnicorp_shared_counts_lmdb_path", str(shared_path))
    monkeypatch.setattr(settings, "omnicorp_shared_counts_backend", "lmdb")
    monkeypatch.setattr(settings, "aragorn_scorer", "python")
    monkeypatch.setattr(omnicorp, "_curies_env", None)
    monkeypatch.setattr(omnicorp, "_shared_counts_env", None)
    yield message
    for name in ("_curies_env", "_shared_counts_env"):
        env = getattr(omnicorp, name)
        if env is not None:
            env.close()


class Store:
    """The data Redis, in the stored format, behind the sync helpers."""

    def __init__(self, monkeypatch, modules):
        self.blobs = {}
        self.loads = 0
        self.saves = 0
        for module in modules:
            monkeypatch.setattr(module, "get_message_sync", self.get)
            monkeypatch.setattr(module, "save_response_sync", self.save)
            if hasattr(module, "save_blob_sync"):
                monkeypatch.setattr(module, "save_blob_sync", self.save_blob)

    def get(self, key):
        self.loads += 1
        return decode_message(self.blobs[key])

    def save(self, key, response):
        self.saves += 1
        self.blobs[key] = encode_message(prepare_stored_response(response))

    def save_blob(self, key, blob):
        self.saves += 1
        self.blobs[key] = blob


@pytest.fixture
def stable_ids(monkeypatch):
    """Deterministic co-occurrence edge ids, restarted for each run."""

    def restart():
        counter = itertools.count()
        monkeypatch.setattr(
            omnicorp,
            "uuid4_strings",
            lambda n: [f"id-{next(counter)}" for _ in range(n)],
        )

    return restart


def test_fused_matches_the_split_pair(stores, monkeypatch, stable_ids):
    store = Store(monkeypatch, [omnicorp, score, fused])

    stable_ids()
    store.blobs["split"] = encode_message(stores)
    omnicorp.aragorn_omnicorp("split", logging.INFO)
    omnicorp._wait_for_release()
    score.aragorn_score("split", logging.INFO)
    split_io = (store.loads, store.saves)

    stable_ids()
    store.loads = store.saves = 0
    store.blobs["fused"] = encode_message(stores)
    entries = fused.aragorn_overlay_score("fused", logging.INFO)
    omnicorp._wait_for_release()

    assert split_io == (2, 2)
    # One load and one save instead of two of each.
    assert (store.loads, store.saves) == (1, 1)
    assert decode_message(store.blobs["fused"]) == decode_message(store.blobs["split"])
    messages = [e["message"] for e in entries]
    assert any("Omnicorp complete" in m for m in messages)
    assert any("Score complete" in m for m in messages)

    out = decode_message(store.blobs["fused"])["message"]
    assert any(
        e["predicate"] == "biolink:occurs_together_in_literature_with"
        for e in out["knowledge_graph"]["edges"].values()
    )
    assert all(
        a.get("score") is not None for r in out["results"] for a in r["analyses"]
    )


@pytest.mark.skipif(
    score.aragorn_score_rs is None, reason="aragorn_score_rs is not built"
)
def test_fused_with_the_rust_scorer_saves_once(stores, monkeypatch, stable_ids):
    store = Store(monkeypatch, [omnicorp, score, fused])
    monkeypatch.setattr(settings, "aragorn_scorer", "rust")

    stable_ids()
    store.blobs["split"] = encode_message(stores)
    omnicorp.aragorn_omnicorp("split", logging.INFO)
    omnicorp._wait_for_release()
    monkeypatch.setattr(score, "get_blob_sync", lambda key: store.blobs[key])
    score.aragorn_score("split", logging.INFO)

    stable_ids()
    store.loads = store.saves = 0
    store.blobs["fused"] = encode_message(stores)
    fused.aragorn_overlay_score("fused", logging.INFO)
    omnicorp._wait_for_release()

    assert (store.loads, store.saves) == (1, 1)
    assert decode_message(store.blobs["fused"]) == decode_message(store.blobs["split"])


def test_an_answer_with_no_results_is_saved_once(stores, monkeypatch):
    store = Store(monkeypatch, [omnicorp, score, fused])
    del stores["message"]["results"]
    store.blobs["r"] = encode_message(stores)
    fused.aragorn_overlay_score("r", logging.INFO)
    omnicorp._wait_for_release()
    assert (store.loads, store.saves) == (1, 1)
    assert not decode_message(store.blobs["r"])["message"].get("results")


DEFAULT = [
    {"id": "aragorn.lookup"},
    {"id": "aragorn.omnicorp"},
    {"id": "aragorn.score"},
    {"id": "sort_results_score"},
    {"id": "filter_results_top_n", "parameters": {"max_results": 500}},
    {"id": "filter_kgraph_orphans"},
]


def test_fuse_replaces_the_pair():
    assert [op["id"] for op in fuse_overlay_score(DEFAULT)] == [
        "aragorn.lookup",
        FUSED_OVERLAY_SCORE,
        "sort_results_score",
        "filter_results_top_n",
        "filter_kgraph_orphans",
    ]
    # The parameters of the other operations are kept.
    assert fuse_overlay_score(DEFAULT)[3]["parameters"] == {"max_results": 500}


@pytest.mark.parametrize(
    "workflow",
    [
        [{"id": "aragorn.score"}, {"id": "aragorn.omnicorp"}],
        [{"id": "aragorn.omnicorp"}],
        [{"id": "aragorn.omnicorp", "parameters": {"x": 1}}, {"id": "aragorn.score"}],
        [{"id": "aragorn.omnicorp"}, {"id": "sort_results_score"}],
    ],
)
def test_fuse_leaves_anything_else_alone(workflow):
    assert fuse_overlay_score(workflow) == workflow


@pytest.mark.asyncio
@pytest.mark.parametrize("fuse", [False, True])
async def test_entry_workers_fuse_their_defaults_when_asked(monkeypatch, fuse):
    from workers.aragorn import worker as aragorn
    from workers.bte import worker as bte

    monkeypatch.setattr(settings, "aragorn_fuse_overlay_score", fuse)
    query = {
        "message": {
            "query_graph": {
                "nodes": {
                    "a": {"ids": ["MONDO:0005148"], "categories": ["biolink:Disease"]},
                    "b": {"categories": ["biolink:ChemicalEntity"]},
                },
                "edges": {
                    "e": {
                        "subject": "b",
                        "object": "a",
                        "predicates": ["biolink:treats"],
                        "knowledge_type": "inferred",
                    }
                },
            }
        }
    }

    async def get_message(_id, _logger):
        return query

    for module, entry in ((aragorn, aragorn.aragorn), (bte, bte.bte)):
        monkeypatch.setattr(module, "get_message", get_message)
        task = ("1-0", {"query_id": "q", "workflow": json.dumps(None)})
        await entry(task, logging.getLogger("test"))
        ids = [op["id"] for op in json.loads(task[1]["workflow"])]
        assert (FUSED_OVERLAY_SCORE in ids) is fuse
        assert ("aragorn.omnicorp" in ids) is not fuse

    # A client's own workflow is run as given.
    monkeypatch.setattr(settings, "aragorn_fuse_overlay_score", True)
    own = [{"id": "aragorn.omnicorp"}, {"id": "aragorn.score"}]
    task = ("1-0", {"query_id": "q", "workflow": json.dumps(own)})
    await aragorn.aragorn(task, logging.getLogger("test"))
    assert json.loads(task[1]["workflow"]) == own
