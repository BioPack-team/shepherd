"""Gandalf's part of the pathfinder benchmark. Run with Gandalf's Python, from
its repository's environment.

    python gandalf_stage.py prepare GRAPH_DIR OUT   search graph for Shepherd
    python gandalf_stage.py lookups GRAPH_DIR DIR   run DIR/lookup_*.json
    python gandalf_stage.py rehydrate GRAPH_DIR DIR run DIR/rehydrate.json

GRAPH_DIR is a built Gandalf graph, e.g. the one
``scripts/benchmarks/bench_lookup.py run --synthetic medium`` caches.
"""

import json
import os
import statistics
import sys
import time
from pathlib import Path

import numpy as np
import orjson

REPEAT = 3


def load(graph_dir):
    from gandalf.config import settings
    from gandalf.execute import load_graph

    return load_graph(graph_dir, settings.graph_format, False)


def prepare(graph_dir, out):
    """The undirected pair graph the path search walks, without the ontology
    edges, each pair weighted by its nodes' log-degrees so that hubs cost
    more (the real weights aren't in either repository)."""
    graph = load(graph_dir)
    out.mkdir(parents=True, exist_ok=True)
    n = graph.num_nodes
    heads = np.asarray(graph.fwd_targets, dtype=np.int64)
    tails = np.repeat(np.arange(n), np.diff(graph.fwd_offsets))
    kept = np.array(
        [
            graph.id_to_predicate[p]
            not in ("biolink:subclass_of", "biolink:superclass_of")
            for p in range(len(graph.id_to_predicate))
        ]
    )[np.asarray(graph.fwd_predicates)]
    a, b = tails[kept], heads[kept]
    pairs = np.unique(np.concatenate([a * n + b, b * n + a]))
    a, b = pairs // n, pairs % n
    degree = np.bincount(a, minlength=n)
    weights = np.log1p(degree[a]) + np.log1p(degree[b])
    weights += np.random.default_rng(0).random(n)[(a + b) % n]
    np.save(out / "offsets.npy", np.concatenate([[0], np.cumsum(degree)]))
    np.save(out / "neighbors.npy", b.astype(np.int32))
    np.save(out / "weights.npy", weights.astype(np.float32))
    ids = [graph.get_node_id(i) for i in range(n)]
    (out / "nodes.txt").write_text("\n".join(ids) + "\n")
    print(f"search graph: {n} nodes, {len(pairs)} directed pairs")


def run(graph_dir, directory, names):
    # The server module loads the graph as it is imported.
    os.environ["GANDALF_GRAPH_PATH"] = str(graph_dir)
    from gandalf.execute import run_query, serialize_response
    from gandalf.server import BMT as bmt, GRAPH as graph, _prepare_query
    from gandalf.search.gc_utils import gc_disabled

    report = {}
    for name in names:
        body = (directory / f"{name}.json").read_bytes()
        times = []
        for _ in range(REPEAT + 1):
            t0 = time.perf_counter()
            raw = orjson.loads(body)
            t1 = time.perf_counter()
            if name != "rehydrate":
                _prepare_query(raw)
            with gc_disabled():
                response = run_query(graph, bmt, raw)
                t2 = time.perf_counter()
                out = serialize_response(response)
                t3 = time.perf_counter()
                del response, raw
            times.append((t1 - t0, t2 - t1, t3 - t2))
        (directory / f"{name}.response.json").write_bytes(out)
        parse, execute, serialize = (
            statistics.median(c) * 1e3 for c in zip(*times[1:])
        )
        report[name] = {
            "gandalf parse request": parse,
            "gandalf run": execute,
            "gandalf serialize": serialize,
            "request_bytes": len(body),
            "response_bytes": len(out),
        }
    return report


def main():
    step, graph_dir, directory = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    if step == "prepare":
        return prepare(graph_dir, directory)
    names = (
        ["rehydrate"]
        if step == "rehydrate"
        else sorted(p.stem for p in directory.glob("lookup_?.json"))
    )
    report = run(graph_dir, directory, names)
    (directory / f"gandalf_{step}.report").write_text(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
