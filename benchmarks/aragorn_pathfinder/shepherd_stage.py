"""Shepherd's part of the pathfinder benchmark, run against a throwaway Redis
(it is EMPTIED). See README.md.

    python shepherd_stage.py search SEARCH_GRAPH DIR SOURCE TARGET
    python shepherd_stage.py answer SEARCH_GRAPH DIR SOURCE TARGET
    python shepherd_stage.py finish SEARCH_GRAPH DIR SOURCE TARGET

``search`` runs the path search and writes the lookups it sends. ``answer``
takes the callbacks through merge, build_paths, score_paths and the filters
and writes the rehydration request. ``finish`` stores what came back.
"""

import io
import json
import logging
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path

import orjson

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "workers" / "score_paths"))

from shepherd_utils import db  # noqa: E402
from shepherd_utils.config import settings  # noqa: E402
from shepherd_utils.db import encode_message, get_message_sync  # noqa: E402
from shepherd_utils.db import save_response_sync  # noqa: E402
from shepherd_utils.local_ops import apply_local_steps  # noqa: E402
from workers.aragorn_pathfinder import worker as pathfinder  # noqa: E402

LOGGER = logging.getLogger("bench")
LOGGER.addHandler(logging.NullHandler())
LOGGER.propagate = False
REPEAT = 3
PARAMETERS = {
    "timeout": 300,
    "tiers": [0],
    "tier_fallback": False,
    "dehydrated": True,
    "exclude_results": True,
}
WORKFLOW = [
    {"id": "sort_results_score"},
    {"id": "filter_analyses_top_n", "parameters": {"max_analyses": 500}},
    {"id": "filter_kgraph_orphans"},
    {"id": "aragorn.pathfinder"},
]
# The reranker's stand-in: about the size config.py gives the real one (16 MB).
DIM, LAYERS, HEADS, FEEDFORWARD = 256, 5, 4, 1024


def ms(fn, setup=None, repeat=REPEAT, warm=True):
    """Median time of ``fn`` in ms, and its last result."""
    times = []
    for _ in range(repeat + warm):
        if setup:
            setup()
        t0 = time.perf_counter()
        out = fn()
        times.append((time.perf_counter() - t0) * 1e3)
    return statistics.median(times[warm:]), out


def find_paths(graph_dir, source, target):
    curies = (Path(graph_dir) / "nodes.txt").read_text().splitlines()
    index = {c: i for i, c in enumerate(curies)}
    took, (paths, _) = ms(
        lambda: pathfinder.search_paths(
            graph_dir, index[source], index[target], pathfinder.MAX_PATHS
        )
    )
    return took, [[curies[n] for n in path] for path in paths]


def search(graph_dir, out, source, target):
    out.mkdir(parents=True, exist_ok=True)
    for old in out.iterdir():
        old.unlink()
    took, paths = find_paths(graph_dir, source, target)
    # What submit_lookups does with them: httpx's json= is the stdlib's.
    build, lookups = ms(
        lambda: pathfinder.edge_lookups(paths, source, target, PARAMETERS)
    )
    for lookup in lookups:
        lookup["callback"] = "http://127.0.0.1/aragorn/callback/benchmark"
    encode, bodies = ms(lambda: [json.dumps(x).encode() for x in lookups])
    for i, body in enumerate(bodies):
        (out / f"lookup_{i}.json").write_bytes(body)
    return {
        "search": took,
        "build and encode lookups": build + encode,
        "paths": len(paths),
    }


def build_scoring(message, names):
    """An embeddings LMDB stand-in for the message's nodes and phrases, and an
    untrained reranker of about the real one's size."""
    import numpy as np
    import scorer
    import torch

    class Reranker(torch.nn.Module):
        def __init__(self):
            super().__init__()
            layer = torch.nn.TransformerEncoderLayer(
                DIM, HEADS, FEEDFORWARD, dropout=0.0, batch_first=True
            )
            self.encoder = torch.nn.TransformerEncoder(
                layer, LAYERS, enable_nested_tensor=False
            )
            self.scalars = torch.nn.Linear(len(names), DIM)
            self.head = torch.nn.Linear(DIM, 1)

        def forward(self, node_t, edge_t, n_hops, scalars, extra):
            tokens = torch.cat(
                [self.scalars(scalars).unsqueeze(1), node_t, edge_t], dim=1
            )
            return self.head(self.encoder(tokens)[:, 0]).squeeze(1)

    config = {
        "token_dim": DIM,
        "scalar_names": names,
        "node_context": True,
        "edge_context": True,
        "length_scale": {n: (0.0, 1.0) for n in (1, 2, 3, 4)},
        "biolink_version": "4.2.5",
    }
    model = Reranker().eval()
    example = (
        torch.zeros(2, 4, DIM),
        torch.zeros(2, 3, DIM),
        torch.zeros(2, dtype=torch.int64),
        torch.zeros(2, len(names)),
        torch.zeros(2, dtype=torch.int64),
    )
    with torch.inference_mode():
        traced = torch.jit.trace(model, example)
    blob = io.BytesIO()
    torch.jit.save(traced, blob)
    traced = torch.jit.load(io.BytesIO(blob.getvalue()))

    class Model:
        score_tokens = staticmethod(traced)

    bmt = scorer.load_toolkit(config)
    token = np.random.default_rng(0).random(DIM, dtype=np.float32).tobytes()
    context = np.ones(4, dtype=np.float32).tobytes()
    edge_context = np.ones(5, dtype=np.float32).tobytes()

    class Txn:
        """Answers every key, as the real LMDB does for its graph's nodes."""

        def get(self, key):
            if key.startswith(b"edge_context"):
                return edge_context
            return context if key.startswith(b"node_context") else token

    torch.set_num_threads(1)
    return Txn(), Model(), config, bmt


def timed(target, name, spent):
    real = getattr(target, name)

    def run(*args, **kwargs):
        t0 = time.perf_counter()
        try:
            return real(*args, **kwargs)
        finally:
            spent[name] += (time.perf_counter() - t0) * 1e3

    setattr(target, name, run)


def answer(graph_dir, out, source, target):
    import scorer
    from workers.merge_message import worker as merge
    from workers.score_paths import worker as score

    client = db._get_sync_data_db()
    client.flushdb()
    _, node_paths = find_paths(graph_dir, source, target)
    qgraph = {
        "nodes": {"sn": {"ids": [source]}, "on": {"ids": [target]}},
        "paths": {"p0": {"subject": "sn", "object": "on"}},
    }
    query = {"message": {"query_graph": qgraph}, "parameters": {"timeout": 300}}
    plan = {
        "source": source,
        "target": target,
        "node_paths": node_paths,
        "path_key": "p0",
        "subject_key": "sn",
        "object_key": "on",
        "intermediate_category": None,
    }
    callbacks = {p.stem: p.read_bytes() for p in sorted(out.glob("callback_?.zst"))}
    client.set("query", encode_message(query))
    empty = encode_message({"message": {"query_graph": qgraph}})
    report = {}

    def fresh():
        client.set("response", empty)
        for key, blob in callbacks.items():
            client.set(key, blob)

    def merge_each():
        for key in callbacks:
            merge.merge_messages_by_ids("aragorn", "query", "response", [key])

    report["merge, one pass per callback"], _ = ms(merge_each, fresh)
    report["merge, one pass"], _ = ms(
        lambda: merge.merge_messages_by_ids(
            "aragorn", "query", "response", list(callbacks)
        ),
        fresh,
    )
    stored = client.get("response")
    message = get_message_sync("response")
    kgraph = message["message"]["knowledge_graph"]
    report["merged edges"] = len(kgraph["edges"])
    report["merged nodes"] = len(kgraph["nodes"])
    report["merged bytes"] = len(orjson.dumps(message))

    def restore():
        client.set("response", stored)
        spent.clear()

    spent = defaultdict(float)
    for name in (
        "get_message_sync",
        "build_paths",
        "filter_kgraph_orphans",
        "save_response_sync",
    ):
        timed(pathfinder, name, spent)
    report["build paths"], _ = ms(
        lambda: pathfinder.build_paths_task("response", plan, logging.INFO), restore
    )
    report["  build paths detail"] = dict(spent)

    stored = client.get("response")
    message = get_message_sync("response")
    report["analyses"] = len(message["message"]["results"][0]["analyses"])
    report["built edges"] = len(message["message"]["knowledge_graph"]["edges"])
    report["built bytes"] = len(orjson.dumps(message))
    names = (
        ["n_hops_scaled"]
        + [name for name, _, _ in scorer._NODE_COLUMNS]
        + [f"{base}_{stat}" for base in scorer._EDGE_BASES for stat in ("mean", "min")]
    )
    txn, model, config, bmt = build_scoring(message, names)
    for name in ("read_path", "path_features", "is_direct_path"):
        timed(scorer, name, spent)
    for name in ("get_message_sync", "save_response_sync"):
        timed(score, name, spent)
    stats = {}

    class Environment:
        def begin(self):
            return self

        def __enter__(self):
            return txn

        def __exit__(self, *exc):
            return False

    real_score = scorer.score_message

    def score_message(*args):
        stats.update(real_score(*args))
        return stats

    scorer.score_message = score_message
    score.embedding_env, score.model = Environment(), model
    score.config, score.bmt = config, bmt
    report["score paths"], _ = ms(
        lambda: score.score_paths("response", LOGGER), restore
    )
    report["  score paths detail"] = {**spent, "model": stats["model_seconds"] * 1e3}
    report["scored"] = stats["scored"]

    stored = client.get("response")

    def filters():
        message = get_message_sync("response")
        task = ("1", {"workflow": json.dumps(WORKFLOW), "response_id": "response"})
        apply_local_steps("sort_results_score", task, message, LOGGER)
        save_response_sync("response", message)

    report["sort, top 500, orphans"], _ = ms(filters, restore)

    def request():
        response = get_message_sync("response")
        response["parameters"] = {"timeout": 300, "rehydrate": True}
        return orjson.dumps(response)

    report["rehydrate: load and encode"], body = ms(request)
    (out / "rehydrate.json").write_bytes(body)
    report["rehydrated edges"] = len(
        orjson.loads(body)["message"]["knowledge_graph"]["edges"]
    )
    return report


def finish(graph_dir, out, source, target):
    body = (out / "rehydrated.json").read_bytes()
    took, _ = ms(lambda: save_response_sync("finished", orjson.loads(body)))
    return {"rehydrate: decode and save": took, "final bytes": len(body)}


def main():
    step, graph_dir, out, source, target = sys.argv[1:]
    if settings.redis_host not in ("127.0.0.1", "localhost"):
        raise SystemExit(f"refusing to empty the Redis at {settings.redis_host}")
    out = Path(out)
    report = {"search": search, "answer": answer, "finish": finish}[step](
        graph_dir, out, source, target
    )
    (out / f"shepherd_{step}.report").write_text(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
