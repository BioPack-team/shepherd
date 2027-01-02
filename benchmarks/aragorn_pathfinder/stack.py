"""Pathfinder queries through the real stack, on the synthetic data: the API
server and every worker the query passes, over a Redis and a Postgres on
localhost, with a stand-in Retriever. No Docker, and no other service.

    # Redis on 6379 (password supersecretpassword) and Postgres on 5432 (user
    # postgres, trust auth) with shepherd_db/init_db.sql applied; both are the
    # benchmark's own: it flushes Redis.
    python benchmarks/aragorn_pathfinder/stack.py DATA --route proposed --width 128
    ... --users 8 --queries 40     # under load

``--route current`` is the route before the path graph, which needs the
score_paths worker; it runs from a checkout of 67e7f1c, the last with both.

``--delay`` is how long Retriever takes over each lookup beyond the time its
stand-in needs to make the answer.
"""

import argparse
import asyncio
import concurrent.futures as cf
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

import httpx
from common import REPO, Retriever, load_toolkit, pathfinder_query, ranked_paths

SERVER, RETRIEVER = "http://127.0.0.1:5439", "http://127.0.0.1:8080"
WORKERS = {
    "aragorn": "aragorn",
    "aragorn_pathfinder": "aragorn.pathfinder",
    "merge_message": "merge_message",
    "score_paths": "score_paths",
    "sort_results_score": "sort_results_score",
    "filter_analyses_top_n": "filter_analyses_top_n",
    "filter_kgraph_orphans": "filter_kgraph_orphans",
    "finish_query": "finish_query",
}


OFFLINE_BIOLINK = """
from pathlib import Path
import bmt, translator_tom

_Toolkit = bmt.Toolkit
_data = Path(translator_tom.__file__).parent / "data/biolink/4.4.4"
bmt.Toolkit = lambda schema=None, predicate_map=None: _Toolkit(
    schema=str(_data / "biolink-model.yaml"),
    predicate_map=str(_data / "predicate_mapping.yaml"),
)
"""


def serve_retriever(data: Path, delay: float) -> None:
    import orjson
    import uvicorn
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse, Response
    from starlette.routing import Route

    retriever = Retriever(data)
    client = httpx.AsyncClient(timeout=300)
    running = set()

    async def answer(request):
        lookup = orjson.loads(await request.body())
        await asyncio.sleep(delay)
        return Response(retriever.answer(lookup), media_type="application/json")

    async def submit(request):
        lookup = orjson.loads(await request.body())

        async def deliver():
            await asyncio.sleep(delay)
            await client.post(
                lookup["callback"],
                content=retriever.answer(lookup),
                headers={"Content-Type": "application/json"},
            )

        task = asyncio.create_task(deliver())
        running.add(task)
        task.add_done_callback(running.discard)
        return JSONResponse({"status": "Accepted"})

    async def rehydrate(request):
        response = orjson.loads(await request.body())
        await asyncio.sleep(delay)
        return Response(retriever.rehydrate(response), media_type="application/json")

    uvicorn.run(
        Starlette(
            routes=[
                Route("/query", answer, methods=["POST"]),
                Route("/asyncquery", submit, methods=["POST"]),
                Route("/rehydrate", rehydrate, methods=["POST"]),
            ]
        ),
        host="127.0.0.1",
        port=8080,
        log_level="warning",
    )


def write_embeddings(data: Path, width: int, queries: dict) -> Path:
    """The embeddings LMDB for these queries' nodes, for score_paths."""
    import lmdb
    import numpy as np
    from current import make_store, phrase_token
    from reranker import SCALAR_NAMES

    from workers.aragorn_pathfinder import worker as pathfinder

    out = data / f"embeddings_{width}"
    if out.exists():
        return out
    import scorer

    retriever, bmt = Retriever(data), load_toolkit()
    found = []
    pathfinder.SEARCH_BUDGET_SEC = 60
    for q in queries.values():
        paths, _ = pathfinder.search_paths(
            str(data / "search_graph"),
            retriever.index[q["source"]],
            retriever.index[q["target"]],
            pathfinder.MAX_PATHS,
        )
        found += [[retriever.curies[n] for n in path] for path in paths]
    store = make_store(data, retriever, width, bmt, found)
    store[scorer.MODEL_KEY] = (data / f"model_{width}.pt").read_bytes()
    store[scorer.CONFIG_KEY] = json.dumps(
        {
            "token_dim": width,
            "scalar_names": SCALAR_NAMES,
            "length_scale": {str(n): [0.0, 1.0] for n in (1, 2, 3, 4)},
            "node_context": True,
            "edge_context": True,
            "biolink_version": "4.4.4",
        }
    ).encode()
    # Every phrase the path graph's build found, by the same vectors
    phrases = json.loads((data / "phrases.json").read_text())
    for phrase in phrases:
        store[scorer.lmdb_key(scorer.PHRASE, phrase)] = phrase_token(
            phrase, width
        ).tobytes()
    partial = out.with_suffix(".partial")
    env = lmdb.open(str(partial), map_size=1 << 36)
    with env.begin(write=True) as txn:
        for key in sorted(store):
            txn.put(key, bytes(np.frombuffer(store[key], np.uint8)))
    env.close()
    partial.rename(out)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data", type=Path)
    ap.add_argument("--route", choices=("current", "proposed"), default="proposed")
    ap.add_argument("--width", type=int, default=128)
    ap.add_argument("--users", type=int, default=1)
    ap.add_argument("--queries", type=int, default=12)
    ap.add_argument("--delay", type=float, default=0.2)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--serve-retriever", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.serve_retriever:
        return serve_retriever(args.data, args.delay)

    import psycopg
    import redis

    args.out.mkdir(parents=True, exist_ok=True)
    queries = json.loads((args.data / "queries.json").read_text())
    proposed = args.route == "proposed"
    if not proposed:
        ap.error("the current route is gone; run this from a checkout of 67e7f1c")
    workers = dict(WORKERS)
    env = {
        **os.environ,
        "PYTHONPATH": str(REPO),
        "POSTGRES_HOST": "127.0.0.1",
        "REDIS_HOST": "127.0.0.1",
        "SERVER_URL": SERVER,
        "CALLBACK_HOST": SERVER,
        "KG_RETRIEVAL_URL": f"{RETRIEVER}/asyncquery",
        "SYNC_KG_RETRIEVAL_URL": f"{RETRIEVER}/query",
        "KG_REHYDRATE_URL": f"{RETRIEVER}/rehydrate",
        "OTEL_ENABLED": "false",
        "PATHFINDER_SEARCH_GRAPH_DIR": str(args.data / "search_graph"),
        "PATHFINDER_PATH_GRAPH_DIR": (
            str(args.data / f"path_graph_{args.width}") if proposed else "/nonexistent"
        ),
        "PYTHONUNBUFFERED": "1",
        # Nothing leaves this machine: the server fetches ARAX's data files as it
        # starts, and whatever else tries to is sent to a port nothing is on.
        "NO_PROXY": "127.0.0.1,localhost",
        "no_proxy": "127.0.0.1,localhost",
        **{
            name: "http://127.0.0.1:9"
            for scheme in ("http_proxy", "https_proxy", "all_proxy")
            for name in (scheme, scheme.upper())
        },
    }
    if proposed:
        del workers["score_paths"]  # never reached
    else:
        env["PATHFINDER_EMBEDDINGS_DIR"] = str(
            write_embeddings(args.data, args.width, queries)
        )

    broker = redis.Redis(host="127.0.0.1", port=6379, password="supersecretpassword")
    broker.flushall()
    with psycopg.connect(
        "host=127.0.0.1 user=postgres dbname=postgres connect_timeout=5"
    ) as db:
        db.execute("SELECT 1 FROM shepherd_brain LIMIT 1")
    procs = []

    # score_paths downloads the biolink model; have it read translator_tom's
    # copy, in its pool children too.
    (args.out / "offline").mkdir(exist_ok=True)
    (args.out / "offline" / "sitecustomize.py").write_text(OFFLINE_BIOLINK)
    biolink = {"PYTHONPATH": f"{args.out.resolve() / 'offline'}:{REPO}"}

    def start(name, cmd, cwd=REPO, extra=None):
        log = open(args.out / f"{name}.log", "wb")
        procs.append(
            subprocess.Popen(
                cmd, stdout=log, stderr=log, env={**env, **(extra or {})}, cwd=cwd
            )
        )

    try:
        here = Path(__file__).resolve()
        start(
            "retriever",
            [sys.executable, str(here), str(args.data), "--out", str(args.out)]
            + ["--serve-retriever", "--delay", str(args.delay)],
            here.parent,
        )
        start(
            "server",
            [sys.executable, "-m", "uvicorn", "--host", "127.0.0.1", "--port", "5439"]
            + ["--log-level", "warning", "shepherd_server.server:APP"],
        )
        for name in workers:
            start(
                name,
                [sys.executable, "-W", "ignore", "worker.py"],
                REPO / "workers" / name,
                biolink if name == "score_paths" else {},
            )
        deadline = time.time() + 90
        while True:
            up = {
                key.decode().split(":")[2]
                for key in broker.scan_iter("worker:heartbeat:*")
            }
            if set(workers.values()) <= up:
                break
            if time.time() > deadline:
                raise RuntimeError(f"not up: {set(workers.values()) - up}")
            time.sleep(0.5)
        time.sleep(8)  # pool children finish warming up

        def ask(label):
            q = queries[label]
            query = pathfinder_query(q["source"], q["target"])
            query["parameters"] = {"timeout": 200}
            started = time.time()
            reply = httpx.post(f"{SERVER}/aragorn/query", json=query, timeout=300)
            took = time.time() - started
            body = reply.json() if reply.status_code == 200 else {}
            return label, took, reply.status_code, body

        ask("small-small")
        order = [list(queries)[i % len(queries)] for i in range(args.queries)]
        started = time.time()
        with cf.ThreadPoolExecutor(args.users) as users:
            answers = list(users.map(ask, order))
        wall = time.time() - started
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()

    failed = [a for a in answers if a[2] != 200 or not ranked_paths(a[3])]
    times = sorted(took for _, took, _, _ in answers)
    for label in queries:
        mine = [a for a in answers if a[0] == label]
        if mine:
            (args.out / f"answer_{label}.json").write_text(json.dumps(mine[-1][3]))
            took = statistics.median(a[1] for a in mine)
            kept = len(ranked_paths(mine[-1][3])) if mine[-1][3] else 0
            print(f"  {label:14} {took:6.2f}s  {kept} paths")
    print(
        f"{args.route} width {args.width}, {args.users} user(s), Retriever delay "
        f"{args.delay}s: median {statistics.median(times):.2f}s, slowest "
        f"{times[-1]:.2f}s, {len(answers) / wall:.2f} queries/s, "
        f"{len(failed)} of {len(answers)} failed"
    )


if __name__ == "__main__":
    main()
