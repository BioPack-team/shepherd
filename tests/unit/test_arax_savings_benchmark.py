"""benchmarks/arax/savings: the variants, the Retriever tape, the answer
check and the report."""

import json
import os
import sys
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

SAVINGS = os.path.join(
    os.path.dirname(__file__), "..", "..", "benchmarks", "arax", "savings"
)
sys.path.insert(0, os.path.abspath(SAVINGS))

import report  # noqa: E402
import run as savings_run  # noqa: E402
import tape_proxy  # noqa: E402


def test_the_variants():
    assert savings_run.variants() == {
        "baseline": {"node_normalization": "on"},
        "node_normalization=query_nodes": {"node_normalization": "query_nodes"},
        "node_normalization=off": {"node_normalization": "off"},
        "xcrg_search_graph=off": {
            "node_normalization": "on",
            "xcrg_search_graph": "off",
        },
    }


def test_a_run_says_what_the_search_graph_did():
    def run(**attributes):
        attributes = {f"arax.xcrg.{k}": v for k, v in attributes.items()}
        return {"spans": [{"name": "arax.query", "attributes": attributes}]}

    def candidates(**values):
        return run(**{f"candidates.{key}": value for key, value in values.items()})

    narrowed = candidates(narrowed=True, pinned=2412, considered=14025)
    assert "asked about 2,412 of 14,025" in savings_run.narrowing(narrowed)
    left_alone = candidates(narrowed=False, reason="another release")
    assert "not narrowed: another release" in savings_run.narrowing(left_alone)
    without = run(**{"filter.calls": 7})
    assert "no search graph in use" in savings_run.narrowing(without)
    assert savings_run.narrowing(run()) == ""  # not an xCRG query


def test_queries_are_built_from_a_curie_or_given_whole(tmp_path):
    whole = {"message": {"query_graph": {"nodes": {}, "edges": {}}}}
    (tmp_path / "mine.json").write_text(json.dumps(whole))
    (tmp_path / "queries.json").write_text(
        json.dumps(
            {
                "_comment": "ignored",
                "mvp1": {"small": "MONDO:1"},
                "mvp2-chem-increased": {"large": "CHEBI:2"},
                "lookup": {"small": "MONDO:3", "medium": {"file": "mine.json"}},
            }
        )
    )

    queries = savings_run.load_queries(str(tmp_path / "queries.json"))

    assert list(queries) == [
        "mvp1/small",
        "mvp2-chem-increased/large",
        "lookup/small",
        "lookup/medium",
    ]
    graph = queries["mvp1/small"]["message"]["query_graph"]
    assert graph["edges"]["t_edge"]["knowledge_type"] == "inferred"
    graph = queries["mvp2-chem-increased/large"]["message"]["query_graph"]
    assert graph["nodes"]["SN"]["ids"] == ["CHEBI:2"]
    graph = queries["lookup/small"]["message"]["query_graph"]
    assert graph["nodes"]["n0"]["ids"] == ["MONDO:3"]
    assert "knowledge_type" not in graph["edges"]["e0"]
    assert queries["lookup/medium"] == whole


@pytest.fixture
def upstream():
    """A server that counts its requests and answers with the count."""
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            calls.append(body)
            answer = json.dumps({"call": len(calls)}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}", calls
    server.shutdown()


def _post(base: str, body: str):
    request = urllib.request.Request(
        base + "/query",
        data=body.encode(),
        headers={"Content-Type": "application/json"},
    )
    return json.loads(urllib.request.urlopen(request, timeout=10).read())


def _stats(base: str, reset: bool = False):
    url = base + "/__tape/stats" + ("?reset" if reset else "")
    return json.loads(urllib.request.urlopen(url, timeout=10).read())


def test_the_tape_answers_a_repeated_request_itself(tmp_path, upstream):
    url, calls = upstream
    server = tape_proxy.serve(tape_proxy.Tape(str(tmp_path), url, latency="0"))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        first = _post(base, '{"a": 1, "b": 2}')
        again = _post(base, '{"b":2,"a":1}')  # the same request, written otherwise
        other = _post(base, '{"a": 1, "b": 3}')
        stats = _stats(base, reset=True)

        assert first == again == {"call": 1}
        assert other == {"call": 2}
        assert len(calls) == 2
        assert (stats["hits"], stats["misses"], stats["errors"]) == (1, 2, 0)
        assert _stats(base)["misses"] == 0

        # A new proxy on the same tape asks the upstream nothing
        replay = tape_proxy.serve(tape_proxy.Tape(str(tmp_path), "http://127.0.0.1:1"))
        threading.Thread(target=replay.serve_forever, daemon=True).start()
        replayed = f"http://127.0.0.1:{replay.server_address[1]}"
        assert _post(replayed, '{"a": 1, "b": 2}') == {"call": 1}
        with pytest.raises(urllib.error.HTTPError):
            _post(replayed, '{"never": "seen"}')
        assert _stats(replayed)["errors"] == 1
        replay.shutdown()
    finally:
        server.shutdown()


def _answer(results, edges=("a|p|b",), sha="x", nodes=("a", "b")):
    return {
        "status": "Success",
        "message_sha": sha,
        "results": [list(r) for r in results],
        "kg_nodes": list(nodes),
        "kg_edges": list(edges),
        "auxiliary_graphs": 0,
    }


def test_answers_are_compared_by_results_scores_and_graph():
    base = _answer([("r1", 0.9), ("r2", 0.5)])

    assert report.compare(base, _answer([("r1", 0.9), ("r2", 0.5)])) == {
        "same": True,
        "text": "identical",
    }
    # Another hash but nothing compared differs (a timestamp-like field)
    same = report.compare(base, _answer([("r1", 0.9), ("r2", 0.5)], sha="y"))
    assert same == {"same": True, "text": "same results, scores and graph"}

    rescored = report.compare(base, _answer([("r1", 0.9), ("r2", 0.4)], sha="y"))
    assert rescored == {"same": False, "text": "1 scores differ, by up to 0.1"}

    reordered = report.compare(base, _answer([("r2", 0.5), ("r1", 0.9)], sha="y"))
    assert reordered == {"same": False, "text": "results in another order"}

    changed = report.compare(
        base, _answer([("r1", 0.9), ("r3", 0.5)], edges=("a|p|b", "a|p|c"), sha="y")
    )
    assert changed["same"] is False
    assert changed["text"] == "results −1 +1 of 2; KG edges −0 +1 of 1"


def _run(wall, cpu, answer):
    attributes = {"arax.gc.deferred_collect_ms": 1000.0, "arax.xcrg.merge.calls": 16}
    attributes["arax.xcrg.merge.ms"] = wall / 10
    request = {"name": "POST", "depth": 3, "parent": 2, "ms": 100, "cpu_ms": 0}
    request["url"] = "http://127.0.0.1:1/query"
    return {
        "usage": {"wall_ms": wall, "cpu_ms": cpu, "max_rss_mb": 500.0},
        "answer": answer,
        "tape": {"misses": 0},
        "retriever_host": "127.0.0.1:1",
        "spans": [
            {"name": "arax.query", "depth": 0, "parent": None, "start_ms": 0}
            | {"ms": wall, "attributes": attributes},
            {"name": "arax.connect", "depth": 1, "parent": 0, "start_ms": 0}
            | {"ms": wall / 2, "cpu_ms": wall / 4},
            {"name": "xcrg.run_query", "depth": 2, "parent": 1, "start_ms": 0}
            | {"ms": wall / 2 - 1000, "cpu_ms": wall / 4},
            request | {"start_ms": 0},
            request | {"start_ms": 50},
            {"name": "arax.rank", "depth": 1, "parent": 0, "start_ms": wall / 2}
            | {"ms": 10, "cpu_ms": 10},
        ],
    }


def test_the_report_gives_each_changes_saving_and_answer():
    answer = _answer([("r1", 0.9)])
    other = _answer([("r1", 0.8)], sha="y")
    meta = {
        "environment": {"date": "d", "commit": "c", "cpus": 4, "python": "3"}
        | {"catrax_xcrg": "1"},
        "retriever_answers": "taped",
        "retriever_latency": "recorded",
        "repeats": 3,
        "variants": savings_run.variants(),
        "queries": {"mvp1/large": {}},
    }
    runs = {
        "mvp1/large": {
            "baseline": [_run(w, 8000, answer) for w in (10000, 10200, 9900)],
            "node_normalization=query_nodes": [
                _run(7000, 5000, answer) for _ in range(3)
            ],
            "node_normalization=off": [_run(9950, 8000, other) for _ in range(3)],
        }
    }

    text = report.render(meta, runs)

    assert "| mvp1/large | 1 | 1 | 10.0 | 8.0 | 500 |" in text
    # each change, with a saving inside the baseline's spread marked
    assert (
        "| `node_normalization=query_nodes` | 3 | 7.0 | 5.0 | 500 | 3.0 (30%) | 3.0 (38%) | identical |"
        in text
    )
    assert (
        "| `node_normalization=off` | 3 | 9.9 | 8.0 | 500 | ~0.1 (0%) | ~0.0 (0%) | 1 scores differ, by up to 0.1 |"
        in text
    )
    assert (
        "| `node_normalization=query_nodes` | 3.0 (30%) | 3.0 (38%) | 1 of 1 |" in text
    )
    assert "| `node_normalization=off` | 0.1 (0%) | 0.0 (0%) | 0 of 1 |" in text
    # every query's baseline over its steps
    assert (
        "| Query | Wall (s) | CPU (s) | arax.connect | arax.rank | Everything else | Waiting on Retriever | Collection after |"
        in text
    )
    assert (
        "| mvp1/large | 10.0 | 8.0 | 5.0 (50%) | 0.0 (0%) | 5.0 (50%) | 0.1 (2%) | 1.0 (10%) |"
        in text
    )
    # the steps inside each other, wall and CPU; requests to a host added
    # up; a step under 1% of the query left out
    assert "| arax.connect | 5.0 | 2.5 |" in text
    assert "| · xcrg.run_query | 4.0 | 2.5 |" in text
    assert "| · · POST Retriever (replayed) ×2 | 0.2 | 0.0 |" in text
    assert "\n| arax.rank |" not in text
    # xCRG's functions, and the overlapping waits merged
    assert "| merge | 16 | 1.0 |" in text
    assert "| Retriever (replayed) | 0.1 |" in text
