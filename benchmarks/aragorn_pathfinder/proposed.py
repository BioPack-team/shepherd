"""The proposed route, stage by stage: search and score the path graph, look
up only the kept paths' edges, build the answer.

    python benchmarks/aragorn_pathfinder/proposed.py DATA [--width 128]
        [--threads 4] [--paths 12000] [--against DIR]

``--against`` is an ``--out`` of current.py: how many of its 500 paths are
kept, and how far the scores of those are apart. Leaves out what current.py
leaves out.
"""

import argparse
import io
import json
import time
from pathlib import Path

import numpy as np
from common import Retriever, Stages, logger, pathfinder_query, ranked_paths

KEEP, SPARE = 500, 50


def run(graph, model, retriever, source, target, max_paths, threads):
    import orjson

    from shepherd_utils.db import encode_message
    from shepherd_utils import aragorn_path_graph as path_graph
    from workers.aragorn_pathfinder import worker as pathfinder
    from workers.merge_message.worker import merge_messages

    stage = Stages()
    query = pathfinder_query(source, target)
    qgraph = query["message"]["query_graph"]
    with stage("search"):
        paths = path_graph.search(
            graph, retriever.index[source], retriever.index[target], max_paths
        )
        paths = paths.take(path_graph.walkable(graph, paths))
    with stage("score"):
        scores = path_graph.score(graph, paths, model, threads)
        best = np.argsort(-scores, kind="stable")[: KEEP + SPARE]
        kept, scores = paths.take(best), scores[best]
    with stage("lookups: build and send"):
        node_paths = [
            [retriever.curies[n] for n in nodes[: hops + 1]]
            for nodes, hops in zip(kept.nodes.tolist(), kept.hops.tolist())
        ]
        lookups = pathfinder.edge_lookups(
            node_paths, source, target, {"exclude_results": True}
        )
        [orjson.dumps(lookup) for lookup in lookups]
    answers = [retriever.answer(lookup) for lookup in lookups]
    with stage("merge and build"):
        response = {"message": {"query_graph": qgraph, "results": []}}
        for answer in answers:
            response = merge_messages(
                "aragorn", qgraph, response, orjson.loads(answer), logger
            )
        plan = {
            "source": source,
            "target": target,
            "node_paths": node_paths,
            "path_key": "p0",
            "subject_key": "sn",
            "object_key": "on",
            "intermediate_category": None,
        }
        pathfinder.build_paths(response["message"], plan, logger)
        for result in response["message"]["results"]:
            for analysis in result["analyses"]:
                rank = int(analysis["path_bindings"]["p0"]["ids"][0][2:])
                analysis["score"] = 1.0 if rank == 0 else float(scores[rank - 1])
            del result["analyses"][KEEP:]
        pathfinder.filter_kgraph_orphans(response, logger)
        encode_message(response)
    sizes = {"paths": len(paths), "lookup_mb": round(sum(map(len, answers)) / 1e6, 1)}
    return stage.seconds, sizes, response


def compare(old: list, response: dict) -> str:
    new = dict(ranked_paths(response))
    old = {frozenset(nodes): score for nodes, score in old}
    shared = old.keys() & new.keys()
    gap = max((abs(old[k] - new[k]) for k in shared), default=0.0)
    return f"{len(shared)}/{len(old)} of the current answer, scores within {gap:.1e}"


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data", type=Path)
    ap.add_argument("--width", type=int, default=128)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--paths", type=int, default=12000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--against", type=Path)
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()

    import torch

    from shepherd_utils import aragorn_path_graph as path_graph

    torch.set_num_threads(1)
    graph = path_graph.PathGraph(args.data / f"path_graph_{args.width}")
    model = torch.jit.load(io.BytesIO((graph.directory / "model.pt").read_bytes()))
    model.eval()
    retriever = Retriever(args.data)
    for name in path_graph.ARRAYS:  # into the page cache, as at startup
        with open(graph.directory / f"{name}.npy", "rb") as f:
            while f.read(1 << 24):
                pass
    queries = json.loads((args.data / "queries.json").read_text())
    ends = [(q["source"], q["target"]) for q in queries.values()]
    run(
        graph, model, retriever, *ends[-1], args.paths, args.threads
    )  # compile, warm up
    report = {}
    for label, q in queries.items():
        runs = []
        for _ in range(args.repeats):
            cpu = time.process_time()
            seconds, sizes, response = run(
                graph,
                model,
                retriever,
                q["source"],
                q["target"],
                args.paths,
                args.threads,
            )
            cpu = time.process_time() - cpu
            runs.append((sum(seconds.values()), cpu, seconds))
        total, cpu, seconds = sorted(runs, key=lambda r: r[0])[len(runs) // 2]
        report[label] = {"seconds": seconds, "total": total, **sizes}
        note = ""
        if args.against and (args.against / f"{label}.json").exists():
            old = json.loads((args.against / f"{label}.json").read_text())
            note = compare(old, response)
        parts = "  ".join(f"{name} {s:.3f}" for name, s in seconds.items())
        print(f"{label:14} {total:.3f}s  {parts}  {sizes}  {note}", flush=True)
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        name = f"proposed_{args.width}_{args.threads}t_{args.paths}.json"
        (args.out / name).write_text(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
