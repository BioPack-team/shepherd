"""Tests for ranking pathfinder paths by stored hop scores: the search against
every path there is, the rankings against the scores they are made of, and --
where torch is installed -- the training, on a reranker that is a sum."""

import json
import random
import sys
from itertools import permutations
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from shepherd_utils import aragorn_hop_scores as hop_scores
from shepherd_utils import aragorn_path_graph as path_graph
from shepherd_utils.config import settings
from tests.unit.test_aragorn_path_graph import (  # noqa: F401 (fixtures)
    SumModel,
    graph,
    path_tuples,
    release,
    route,
)
from workers.aragorn_pathfinder import worker

LENGTH_SCORES = {2: 0.4, 3: -0.3, 4: 0.9}


def small_graph(n, num_pairs, seed, unreadable=0.1):
    """Enough of a path graph to search, and a score for every hop."""
    rng = random.Random(seed)
    pairs = set()
    while len(pairs) < num_pairs:
        a, b = rng.sample(range(n), 2)
        pairs.add((min(a, b), max(a, b)))
    rows = sorted({(a, b) for a, b in pairs} | {(b, a) for a, b in pairs})
    row, neighbors = np.array(rows).T
    offsets = np.r_[0, np.cumsum(np.bincount(row, minlength=n))]
    numbers = np.random.default_rng(seed)
    by_hop = {
        hop: (None if rng.random() < unreadable else float(numbers.standard_normal()))
        for hop in rows
    }
    both = [[by_hop[a, b], by_hop[b, a]] for a, b in rows]
    fake = SimpleNamespace(
        offsets=offsets,
        neighbors=neighbors.astype(np.int32),
        slot_phrases=np.array([[-1 if s is None else 0 for s in x] for x in both]),
        config={"release": "r1"},
    )
    return fake, np.array([[s or 0.0 for s in x] for x in both], np.float32), by_hop


def best_by_middle(by_hop, n, source, target, middles=None):
    """Every node's best loopless path with it in the middle, by brute force;
    only for ``middles`` where given."""
    others = [i for i in range(n) if i not in (source, target)]

    def total(path):
        hops = [by_hop.get(hop) for hop in zip(path, path[1:])]
        if None in hops:
            return None
        return sum(hops) + LENGTH_SCORES[len(hops)]

    best = {}
    for count in (1, 2, 3):
        for between in permutations(others, count):
            path = (source, *between, target)
            score = total(path)
            if score is None:
                continue
            # A three-hop path is centred on both its intermediates
            for middle in {1: between, 2: between, 3: between[1:2]}[count]:
                if middles is not None and not middles[middle]:
                    continue
                if score > best.get(middle, (-np.inf,))[0]:
                    best[middle] = score, path
    return sorted({(-score, path) for score, path in best.values()})


@pytest.mark.parametrize("first_pass", [1, 15, 10**6])
@pytest.mark.parametrize("seed", range(4))
def test_search_finds_the_best_sums(tmp_path, monkeypatch, seed, first_pass):
    """Scores of either sign, hops that cannot be read, and a score for each
    length: the same paths as looking at all of them."""
    monkeypatch.setattr(path_graph, "FIRST_PASS", first_pass)
    n = 16
    fake, scores, by_hop = small_graph(n, 45, seed)
    hop_scores.write_hop_scores(fake, scores, LENGTH_SCORES, tmp_path)
    hops = hop_scores.HopScores(tmp_path, fake)
    for source, target in ((0, 1), (2, 9), (15, 3)):
        expected = best_by_middle(by_hop, n, source, target)
        for limit in (1, 4, 100):
            found = hop_scores.search(hops, source, target, limit)
            assert path_tuples(found) == [p for _, p in expected[:limit]]
            np.testing.assert_allclose(
                found.cost, [cost for cost, _ in expected[:limit]], atol=1e-5
            )
            # Each path's slots add up to what the search said
            np.testing.assert_allclose(hops.sums(found), -found.cost, atol=1e-5)


@pytest.mark.parametrize("seed", range(4))
def test_search_keeps_to_allowed_nodes(tmp_path, seed):
    """Every path has an allowed node, and the best one centred on each allowed
    node is found. One with its only allowed node off centre may be missed, as
    each node keeps only its two best legs to either end."""
    n = 16
    fake, scores, by_hop = small_graph(n, 45, seed)
    hop_scores.write_hop_scores(fake, scores, LENGTH_SCORES, tmp_path)
    hops = hop_scores.HopScores(tmp_path, fake)
    allowed = np.arange(n) % 5 == 0
    for source, target in ((1, 2), (2, 9), (13, 3)):
        found = path_tuples(hop_scores.search(hops, source, target, 100, allowed))
        assert all(allowed[list(path[1:-1])].any() for path in found)
        for _, path in best_by_middle(by_hop, n, source, target, allowed):
            assert path in found


def test_search_without_hops_is_empty(tmp_path):
    fake, scores, _ = small_graph(8, 10, 0)
    fake.slot_phrases[:] = -1
    hop_scores.write_hop_scores(fake, scores, LENGTH_SCORES, tmp_path)
    hops = hop_scores.HopScores(tmp_path, fake)
    assert len(hop_scores.search(hops, 0, 1, 10)) == 0


@pytest.fixture
def hops(graph, tmp_path):  # noqa: F811
    """Made-up hop scores for the release's path graph."""
    numbers = np.random.default_rng(1)
    scores = numbers.standard_normal((len(graph.neighbors), 2), dtype=np.float32)
    hop_scores.write_hop_scores(graph, scores, LENGTH_SCORES, tmp_path)
    return hop_scores.HopScores(tmp_path, graph)


def rank(ranking, graph, hops, survivors=20, keep=5, category=None):  # noqa: F811
    return hop_scores.rank(
        ranking, graph, SumModel(), hops, 0, 2, 10_000, survivors, category, keep
    )


def test_rankings(graph, hops):  # noqa: F811
    cheapest = path_graph.search(graph, 0, 2, 10_000)
    cheapest = cheapest.take(path_graph.walkable(graph, cheapest))
    sums = hops.sums(cheapest)
    judged = path_graph.score(graph, cheapest, SumModel())
    assert len(cheapest) > 8

    paths, scores, considered, _ = rank("additive", graph, hops)
    best = np.argsort(-sums)[:5]
    assert path_tuples(paths) == path_tuples(cheapest.take(best))
    np.testing.assert_allclose(scores, 1 / (1 + np.exp(-sums[best])), rtol=1e-6)
    assert considered == len(cheapest)

    paths, scores, *_ = rank("hybrid", graph, hops, survivors=7)
    passed = np.argsort(-sums)[:7]
    best = passed[np.argsort(-judged[passed])][:5]
    assert path_tuples(paths) == path_tuples(cheapest.take(best))
    np.testing.assert_allclose(scores, judged[best], rtol=1e-6)
    # With everything passed on, it is the reranker's own answer
    every = rank("hybrid", graph, hops, survivors=10_000)
    alone = rank("reranker", graph, None)
    assert path_tuples(every[0]) == path_tuples(alone[0])

    found = hop_scores.search(hops, 0, 2, 10)
    paths, scores, *_ = rank("additive_search", graph, hops)
    assert path_tuples(paths) == path_tuples(found)[:5]
    paths, scores, *_ = rank("additive_search_reranked", graph, hops, survivors=10)
    assert set(path_tuples(paths)) <= set(path_tuples(found))
    assert scores.tolist() == sorted(scores.tolist(), reverse=True)

    with pytest.raises(ValueError, match="not one of"):
        rank("best", graph, hops)


@pytest.mark.parametrize("ranking", hop_scores.RANKINGS)
def test_every_ranking_keeps_to_the_category(graph, hops, ranking):  # noqa: F811
    disease = graph.in_category("biolink:Disease")
    paths, *_ = rank(ranking, graph, hops, category="biolink:Disease")
    assert len(paths)
    for path in path_tuples(paths):
        assert disease[list(path[1:-1])].any()


def test_hop_scores_of_another_path_graph_are_refused(graph, hops):  # noqa: F811
    config = json.loads((hops.directory / "config.json").read_text())
    (hops.directory / "config.json").write_text(json.dumps({**config, "release": "r0"}))
    with pytest.raises(RuntimeError, match="another path graph"):
        hop_scores.HopScores(hops.directory, graph)


@pytest.mark.parametrize("ranking", hop_scores.RANKINGS[1:])
async def test_the_worker_answers_by_the_ranking_it_is_set_to(
    route, graph, hops, monkeypatch, ranking  # noqa: F811
):
    monkeypatch.setattr(settings, "pathfinder_ranking", ranking)
    monkeypatch.setattr(settings, "pathfinder_survivors", 20)
    monkeypatch.setattr(worker, "_path_graph", (graph, SumModel(), hops))
    done = await route.run("X:0", "X:2")
    (result,) = done.saved["results"]
    _, best, *_ = rank(ranking, graph, hops, keep=5 + worker.SPARE_PATHS)
    scores = [a["score"] for a in result["analyses"]]
    direct = scores[0] == 1.0
    assert scores == ([1.0] if direct else []) + best.tolist()[: 5 - direct]


def test_the_setting_names_the_rankings():
    allowed = type(settings).model_fields["pathfinder_ranking"].annotation.__args__
    assert allowed == hop_scores.RANKINGS


def test_training_recovers_a_reranker_that_is_a_sum(tmp_path, monkeypatch):
    """With a reranker that does add up over hops, the trained scorer finds its
    top paths among pairs it never saw."""
    torch = pytest.importorskip("torch")
    if not hasattr(torch, "nn"):
        pytest.skip("only the stand-in for torch is here")
    monkeypatch.syspath_prepend(
        str(Path(__file__).parents[2] / "benchmarks/aragorn_pathfinder")
    )
    import bakeoff

    width, n = 8, 300
    fake, _, _ = small_graph(n, 6000, 0, unreadable=0)
    numbers = np.random.default_rng(0)
    slots = len(fake.neighbors)
    for name, size, kind in (
        ("node_tokens", (n, width), np.float16),
        ("phrase_tokens", (20, width), np.float32),
        ("node_context", (n, 4), np.float32),
        ("slot_context", (slots, 5), np.float32),
    ):
        setattr(fake, name, numbers.standard_normal(size).astype(kind))
    fake.slot_phrases = numbers.integers(20, size=(slots, 2)).astype(np.int32)
    fake.config["token_dim"] = width
    fake.weights = np.zeros(slots, np.float32)
    row = np.repeat(np.arange(n), np.diff(fake.offsets))
    per_node, per_phrase = numbers.standard_normal((2, width))
    truth = np.stack(
        [
            np.asarray(fake.node_tokens)[fake.neighbors if side == 0 else row]
            @ per_node
            + fake.phrase_tokens[fake.slot_phrases[:, side]] @ per_phrase
            for side in (0, 1)
        ],
        axis=1,
    )
    monkeypatch.setattr(bakeoff, "load", lambda args: (fake, None, None, None))
    out = tmp_path / "truth"
    out.mkdir()
    hop_scores.write_hop_scores(fake, truth, LENGTH_SCORES, out)
    hops = hop_scores.HopScores(out, fake)
    parts = [path_graph.search(fake, 2 * i, 2 * i + 1, 10_000) for i in range(30)]
    np.savez(
        tmp_path / "scored_1.npz",
        query=np.repeat(np.arange(30), [len(p) for p in parts]),
        score=np.concatenate([hops.sums(p) for p in parts]).astype(np.float32),
        **{f: np.concatenate([getattr(p, f) for p in parts]) for f in bakeoff.FIELDS},
    )
    monkeypatch.setattr(bakeoff, "KEEP", 30)
    monkeypatch.setattr(
        sys,
        "argv",
        ["bakeoff.py", "train", str(tmp_path), str(tmp_path), "--steps", "800"],
    )
    bakeoff.main()
    results = json.loads((tmp_path / "train.json").read_text())["round 1"]
    assert results["correlation"] > 0.98
