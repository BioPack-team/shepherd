"""The current route, stage by stage: every worker's own code on the synthetic
data, with the parse and save each one does around it.

    python benchmarks/aragorn_pathfinder/current.py DATA [--width 256] [--only hub-hub]

Leaves out what is not Shepherd's CPU time: Retriever's work, Redis and
Postgres round trips and the hand-offs between workers.
"""

import argparse
import hashlib
import io
import json
from pathlib import Path

import numpy as np
from common import (
    Retriever,
    Stages,
    load_toolkit,
    logger,
    pathfinder_query,
    ranked_paths,
)


def make_store(data, retriever, width, bmt, node_paths):
    """The embeddings LMDB's contents for these paths, as a dict: every read is
    a hash lookup, so the real database is slower than this."""
    import scorer

    tokens = np.load(data / f"tokens_{width}/nodes.npy", mmap_mode="r")
    node_context = np.load(data / "node_context.npy", mmap_mode="r")
    edge_context = np.load(data / "edge_context.npy", mmap_mode="r")
    store = {}
    zeros = np.zeros(width, np.float32).tobytes()
    for categories in retriever.categories:
        category = scorer.most_specific_category(bmt, tuple(categories))
        store[scorer.lmdb_key(scorer.CATEGORY, category)] = zeros
    hops = {}
    for path in node_paths:
        for u, v in zip(path, path[1:]):
            hops.setdefault(u, set()).add(v)
    for curie in {c for path in node_paths for c in path}:
        i = retriever.index[curie]
        store[scorer.lmdb_key(scorer.NODE, curie)] = (
            tokens[i].astype(np.float32).tobytes()
        )
        store[scorer.lmdb_key(scorer.NODE_CONTEXT, curie)] = node_context[i].tobytes()
    for u, others in hops.items():
        ids = [retriever.index[v] for v in others]
        for slot in retriever.slots(retriever.index[u], ids).tolist():
            v = retriever.curies[int(retriever.neighbors[slot])]
            store[scorer.edge_context_key(u, v)] = edge_context[
                int(retriever.slot_pair[slot])
            ].tobytes()
    return store


def phrase_token(phrase, width):
    seed = int.from_bytes(hashlib.sha256(phrase.encode()).digest()[:8], "little")
    return np.random.default_rng(seed).standard_normal(width, dtype=np.float32)


class Store(dict):
    """Hop phrases are made up as they are asked for."""

    width = 0

    def get(self, key, default=None):
        if key.startswith(b"phrase:") and key not in self:
            self[key] = phrase_token(key[7:].decode(), self.width).tobytes()
        return super().get(key, default)


def run(data, retriever, width, model, config, bmt, source, target):
    import scorer
    from shepherd_utils.db import decode_message, encode_message
    from shepherd_utils.local_ops import apply_local_steps
    from workers.aragorn_pathfinder import worker as pathfinder
    from workers.merge_message.worker import merge_messages

    stage = Stages()
    query = pathfinder_query(source, target)
    qgraph = query["message"]["query_graph"]
    with stage("search"):
        paths, middles = pathfinder.search_paths(
            str(data / "search_graph"),
            retriever.index[source],
            retriever.index[target],
            pathfinder.MAX_PATHS,
        )
        node_paths = [[retriever.curies[n] for n in path] for path in paths]
    with stage("lookups: build and send"):
        lookups = pathfinder.edge_lookups(
            node_paths, source, target, {"dehydrated": True, "exclude_results": True}
        )
        [json.dumps(lookup) for lookup in lookups]
    callbacks = [retriever.answer(lookup) for lookup in lookups]
    blob = encode_message({"message": {"query_graph": qgraph, "results": []}})
    with stage("merge the callbacks"):
        import orjson

        response = decode_message(blob)
        for callback in callbacks:
            response = merge_messages(
                "aragorn", qgraph, response, orjson.loads(callback), logger
            )
        blob = encode_message(response)
    plan = {
        "source": source,
        "target": target,
        "node_paths": node_paths,
        "path_key": "p0",
        "subject_key": "sn",
        "object_key": "on",
        "intermediate_category": None,
    }
    with stage("build paths"):
        response = decode_message(blob)
        pathfinder.build_paths(response["message"], plan, logger)
        pathfinder.filter_kgraph_orphans(response, logger)
        blob = encode_message(response)
    store = Store(make_store(data, retriever, width, bmt, node_paths))
    store.width = width
    with stage("score: features"):
        response = decode_message(blob)
        stats = scorer.score_message(response, store, model, config, bmt, 1024)
        scored_blob = encode_message(response)
    stage.seconds["score: features"] -= stats["model_seconds"]
    stage.seconds["score: model"] = stats["model_seconds"]
    task = (
        "",
        {
            "workflow": json.dumps(
                [
                    {"id": "sort_results_score"},
                    {
                        "id": "filter_analyses_top_n",
                        "parameters": {"max_analyses": 500},
                    },
                    {"id": "filter_kgraph_orphans"},
                ]
            )
        },
    )
    with stage("sort, top 500, orphans"):
        response = decode_message(scored_blob)
        apply_local_steps("sort_results_score", task, response, logger)
        blob = encode_message(response)
    with stage("rehydrate: send"):
        response = decode_message(blob)
        orjson.dumps(response)
    full = retriever.rehydrate(response)
    with stage("rehydrate: receive"):
        response = orjson.loads(full)
        encode_message(response)
    sizes = {
        "paths": len(paths),
        "middles": middles,
        "scored": stats["scored"],
        "lookup_mb": round(sum(map(len, callbacks)) / 1e6, 1),
        "bad": {k: stats[k] for k in ("bad_path", "missing", "no_scale")},
    }
    return stage.seconds, sizes, response


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data", type=Path)
    ap.add_argument("--width", type=int, default=256)
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()

    import torch
    from reranker import SCALAR_NAMES

    torch.set_num_threads(1)
    model = torch.jit.load(
        io.BytesIO((args.data / f"model_{args.width}.pt").read_bytes())
    ).eval()
    config = {
        "token_dim": args.width,
        "scalar_names": SCALAR_NAMES,
        "length_scale": {n: (0.0, 1.0) for n in (1, 2, 3, 4)},
        "node_context": True,
        "edge_context": True,
    }
    bmt = load_toolkit()
    retriever = Retriever(args.data)
    from workers.aragorn_pathfinder.worker import read_search_graph

    read_search_graph(str(args.data / "search_graph"))
    queries = json.loads((args.data / "queries.json").read_text())
    report = {}
    for label, q in queries.items():
        if args.only and label not in args.only:
            continue
        seconds, sizes, response = run(
            args.data,
            retriever,
            args.width,
            model,
            config,
            bmt,
            q["source"],
            q["target"],
        )
        total = sum(seconds.values())
        report[label] = {"seconds": seconds, "total": total, **sizes}
        print(f"\n{label} {q['degrees']}: {total:.2f}s  {sizes}")
        for name, s in seconds.items():
            print(f"  {s:7.3f}  {name}", flush=True)
        if args.out:
            args.out.mkdir(parents=True, exist_ok=True)
            answers = [[sorted(n), s] for n, s in ranked_paths(response)]
            (args.out / f"{label}.json").write_text(json.dumps(answers))
    if args.out:
        (args.out / f"current_{args.width}.json").write_text(
            json.dumps(report, indent=1)
        )


if __name__ == "__main__":
    main()
