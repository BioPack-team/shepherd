"""A stand-in for the Retriever's /asyncquery, for the end-to-end benchmark.

Answers every lookup ``aragorn.lookup`` submits with 200, then POSTs the
pre-generated callback whose query graph matches the sub-query's (from
``benchmarks/merge_message/gen_messages.py``) to the lookup's callback URL,
after ``--delay`` seconds (plus up to ``--jitter``). An unmatched sub-query
gets an empty answer, so the query still completes.

    python fake_retriever.py WORKLOAD_DIR --port 8080 --delay 0.5 --jitter 2
"""

import argparse
import asyncio
import json
import random
import sys
import time
from pathlib import Path

import httpx
import orjson
import uvicorn
import zstandard
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route


def graph_key(qgraph: dict) -> str:
    """A query graph's shape, ignoring ids that differ only cosmetically."""
    nodes = {
        k: sorted(v.get("ids") or []) + sorted(v.get("categories") or [])
        for k, v in (qgraph.get("nodes") or {}).items()
    }
    edges = sorted(
        (e["subject"], tuple(sorted(e.get("predicates") or [])), e["object"])
        for e in (qgraph.get("edges") or {}).values()
    )
    return json.dumps([sorted(nodes.items()), edges], sort_keys=True)


def load_callbacks(workload: Path) -> dict:
    out = {}
    for path in sorted(workload.glob("cb_*.json.zst")):
        raw = zstandard.decompress(path.read_bytes())
        msg = orjson.loads(raw)
        # Store the encoded body once: the harness measures Shepherd, not us.
        out[graph_key(msg["message"]["query_graph"])] = raw
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("workload", type=Path)
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--jitter", type=float, default=0.0)
    ap.add_argument(
        "--zstd",
        action="store_true",
        help="post callbacks zstd-compressed (Content-Encoding: zstd)",
    )
    args = ap.parse_args()

    callbacks = load_callbacks(args.workload)
    compressed = {k: zstandard.compress(v) for k, v in callbacks.items()}
    print(f"fake retriever: {len(callbacks)} canned callbacks", flush=True)
    stats = {"matched": 0, "unmatched": 0}
    client = httpx.AsyncClient(timeout=300)
    pending = set()

    async def deliver(url: str, key: str, qgraph: dict):
        await asyncio.sleep(args.delay + random.random() * args.jitter)
        body = callbacks.get(key)
        if body is None:
            body = orjson.dumps(
                {
                    "message": {
                        "query_graph": qgraph,
                        "knowledge_graph": {"nodes": {}, "edges": {}},
                        "results": [],
                    }
                }
            )
        headers = {"Content-Type": "application/json"}
        if args.zstd and key in compressed:
            body = compressed[key]
            headers["Content-Encoding"] = "zstd"
        t = time.time()
        try:
            r = await client.post(url, content=body, headers=headers)
            print(
                f"callback {url.rsplit('/', 1)[-1]} {len(body)}B -> {r.status_code} "
                f"in {time.time() - t:.3f}s",
                flush=True,
            )
        except Exception as e:  # pragma: no cover - diagnostic only
            print(f"callback {url} failed: {e}", file=sys.stderr, flush=True)

    async def asyncquery(request: Request):
        msg = orjson.loads(await request.body())
        qgraph = msg["message"]["query_graph"]
        key = graph_key(qgraph)
        stats["matched" if key in callbacks else "unmatched"] += 1
        task = asyncio.create_task(deliver(msg["callback"], key, qgraph))
        pending.add(task)
        task.add_done_callback(pending.discard)
        return JSONResponse({"status": "Accepted"})

    async def stat(_request):
        return JSONResponse(stats)

    app = Starlette(
        routes=[
            Route("/asyncquery", asyncquery, methods=["POST"]),
            Route("/stats", stat),
        ]
    )
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
