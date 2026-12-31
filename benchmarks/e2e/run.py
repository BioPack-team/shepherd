"""End-to-end benchmark: one ARAGORN creative query through the real stack.

Starts, natively (no Docker), the API server, the workers of ARAGORN's
inferred-query workflow and a fake Retriever, against a Redis and a Postgres
you already have running, then sends queries to ``/aragorn/query`` and reports
where the time went:

- the wall time of each query, as the client sees it;
- every worker's task durations (the ``monitor:task_durations:<stream>`` lists
  the workers already push for the monitor);
- a per-query timeline built from the query's own log entries, which carry
  timestamps (``GET /logs/<response_id>`` would give the same).

The workload is ``benchmarks/merge_message/gen_messages.py``'s: a "what treats
T2D" query whose lookup fans out to one direct lookup and one sub-query per
AMIE rule, each answered by a canned callback. The omnicorp overlay reads
synthetic stores built for the workload's curies.

    # a Redis on 6379 and a Postgres on 5432 (user postgres, trust auth), with
    # shepherd_db/init_db.sql applied; then:
    python benchmarks/e2e/run.py --queries 3
    python benchmarks/e2e/run.py --rules 40 --results 2000 --queries 3
    python benchmarks/e2e/run.py --delay 1 --jitter 4    # retrieval latency
    python benchmarks/e2e/run.py --py-spy                # flame graphs per worker

Outputs (logs, py-spy SVGs, ``summary.json``) go to ``--out``.
"""

import argparse
import json
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path

import httpx
import lmdb
import numpy as np
import orjson
import redis
import zstandard

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

WORKERS = [
    "aragorn",
    "aragorn_lookup",
    "merge_message",
    "aragorn_omnicorp",
    "aragorn_score",
    "sort_results_score",
    "filter_results_top_n",
    "filter_kgraph_orphans",
    "finish_query",
]
STREAMS = [
    "aragorn",
    "aragorn.lookup",
    "merge_message",
    "aragorn.omnicorp",
    "aragorn.score",
    "sort_results_score",
    "filter_results_top_n",
    "filter_kgraph_orphans",
    "finish_query",
]


def gen_workload(out: Path, args) -> None:
    if (out / "manifest.json").exists() and not args.regen:
        return
    cmd = [
        sys.executable,
        str(REPO / "benchmarks/merge_message/gen_messages.py"),
        "--out",
        str(out),
        "--rules",
        str(args.rules),
        "--results",
        str(args.results),
        "--lookup-results",
        str(args.lookup_results),
    ]
    subprocess.run(cmd, check=True)


def build_omnicorp_stores(workload: Path, data_dir: Path, pairs: int) -> None:
    """A curies LMDB for every node the callbacks return, and a shared-counts
    CSR file with ``pairs`` random pairs among them."""
    from shepherd_utils.omnicorp_csr import build_shared_counts_csr

    csr_path = data_dir / "shared_counts.csr"
    curies_path = data_dir / "curies.lmdb"
    if csr_path.exists() and curies_path.exists():
        return
    data_dir.mkdir(parents=True, exist_ok=True)
    nodes = set()
    for p in workload.glob("cb_*.json.zst"):
        msg = orjson.loads(zstandard.decompress(p.read_bytes()))
        nodes.update(msg["message"]["knowledge_graph"]["nodes"])
    nodes = sorted(nodes)
    rnd = random.Random(0)
    env = lmdb.open(str(curies_path), subdir=False, map_size=1 << 32)
    with env.begin(write=True) as txn:
        for i, curie in enumerate(nodes):
            txn.put(
                curie.encode(),
                orjson.dumps({"pmc": rnd.randint(1, 10**5), "index": i}),
            )
    env.close()
    rng = np.random.default_rng(0)
    a = rng.integers(0, len(nodes), pairs)
    b = rng.integers(0, len(nodes), pairs)
    keep = a != b
    a, b = np.minimum(a[keep], b[keep]), np.maximum(a[keep], b[keep])
    ab = np.unique(np.stack([a, b], axis=1), axis=0)
    a, b = ab[:, 0], ab[:, 1]
    counts = rng.integers(1, 5000, len(a))
    build_shared_counts_csr(str(csr_path), lambda: [(a, b, counts)])
    print(f"omnicorp stores: {len(nodes):,} curies, {len(a):,} pairs")


def stack_env(args, out: Path) -> dict:
    env = dict(os.environ)
    env.update(
        {
            "POSTGRES_HOST": "127.0.0.1",
            "REDIS_HOST": "127.0.0.1",
            "SERVER_URL": "http://127.0.0.1:5439",
            "CALLBACK_HOST": "http://127.0.0.1:5439",
            "KG_RETRIEVAL_URL": f"http://127.0.0.1:{args.retriever_port}/asyncquery",
            "OTEL_ENABLED": "false",
            "LOG_LEVEL": args.log_level,
            "OMNICORP_CURIES_LMDB_PATH": str(out / "omnicorp/curies.lmdb"),
            "OMNICORP_SHARED_COUNTS_CSR_PATH": str(out / "omnicorp/shared_counts.csr"),
            "OMNICORP_SHARED_COUNTS_BACKEND": "csr",
            "OMNICORP_SHADOW_LOG_PATH": str(out / "logs/omnicorp_shadow.jsonl"),
            "ARAGORN_SCORER": args.scorer,
            "PYTHONUNBUFFERED": "1",
        }
    )
    return env


def start(cmd, log: Path, env, cwd=REPO, py_spy: Path = None):
    if py_spy is not None:
        cmd = [
            "py-spy",
            "record",
            "--subprocesses",
            "--idle",
            "-r",
            "50",
            "-f",
            "speedscope",
            "-o",
            str(py_spy),
            "--",
        ] + cmd
    fh = open(log, "wb")
    return subprocess.Popen(
        cmd,
        stdout=fh,
        stderr=subprocess.STDOUT,
        env=env,
        cwd=cwd,
        start_new_session=True,
    )


def wait_http(url: str, timeout: float = 60) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            httpx.get(url, timeout=2)
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError(f"{url} never came up")


def wait_workers(r: redis.Redis, n: int, timeout: float = 90) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        streams = set()
        for key in r.scan_iter("worker:heartbeat:*", count=500):
            streams.add(key.decode().split(":")[2])
        if all(s in streams for s in STREAMS):
            return
        time.sleep(0.5)
    raise RuntimeError(f"workers never all heartbeated: have {sorted(streams)}")


def query_timeline(logs: list, t0: float) -> list:
    """The query's log entries as (seconds since submit, level, message)."""
    out = []
    from datetime import datetime

    for entry in logs:
        ts = entry.get("timestamp")
        try:
            t = datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
        except Exception:
            continue
        out.append((round(t - t0, 3), entry.get("level"), entry.get("message", "")))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", type=Path, default=REPO / "benchmarks/e2e/out")
    ap.add_argument("--rules", type=int, default=20)
    ap.add_argument("--results", type=int, default=1000)
    ap.add_argument("--lookup-results", type=int, default=300)
    ap.add_argument("--regen", action="store_true")
    ap.add_argument("--omnicorp-pairs", type=int, default=2_000_000)
    ap.add_argument("--queries", type=int, default=3)
    ap.add_argument("--concurrency", type=int, default=1)
    ap.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--jitter", type=float, default=0.0)
    ap.add_argument("--zstd-callbacks", action="store_true")
    ap.add_argument("--scorer", default="python")
    ap.add_argument("--log-level", default="INFO")
    ap.add_argument("--web-concurrency", type=int, default=1)
    ap.add_argument("--retriever-port", type=int, default=8080)
    ap.add_argument("--py-spy", action="store_true")
    ap.add_argument("--keep-running", action="store_true")
    args = ap.parse_args()

    out = args.out
    workload = out / "workload"
    (out / "logs").mkdir(parents=True, exist_ok=True)
    gen_workload(workload, args)
    if args.regen and (out / "omnicorp").exists():
        shutil.rmtree(out / "omnicorp")
    build_omnicorp_stores(workload, out / "omnicorp", args.omnicorp_pairs)

    r = redis.Redis(host="127.0.0.1", port=6379, password="supersecretpassword")
    r.flushall()
    env = stack_env(args, out)
    procs = []
    spy_dir = out / "py-spy"
    if args.py_spy:
        spy_dir.mkdir(exist_ok=True)

    def spy(name):
        return spy_dir / f"{name}.speedscope.json" if args.py_spy else None

    try:
        rcmd = [
            sys.executable,
            str(REPO / "benchmarks/e2e/fake_retriever.py"),
            str(workload),
            "--port",
            str(args.retriever_port),
            "--delay",
            str(args.delay),
            "--jitter",
            str(args.jitter),
        ] + (["--zstd"] if args.zstd_callbacks else [])
        procs.append(start(rcmd, out / "logs/retriever.log", env))
        scmd = [
            sys.executable,
            "-m",
            "uvicorn",
            "--host",
            "127.0.0.1",
            "--port",
            "5439",
            "--workers",
            str(args.web_concurrency),
            "--log-level",
            "warning",
            "shepherd_server.server:APP",
        ]
        procs.append(start(scmd, out / "logs/server.log", env, py_spy=spy("server")))
        for w in WORKERS:
            wcmd = [sys.executable, str(REPO / "workers" / w / "worker.py")]
            procs.append(
                start(
                    wcmd,
                    out / f"logs/{w}.log",
                    env,
                    cwd=REPO / "workers" / w,
                    py_spy=spy(w),
                )
            )
        wait_http("http://127.0.0.1:5439/docs")
        wait_workers(r, len(WORKERS))
        print("stack up", flush=True)

        query = orjson.loads(
            zstandard.decompress((workload / "query.json.zst").read_bytes())
        )
        query.pop("submitter", None)
        query["parameters"] = {"timeout": 300}

        import concurrent.futures as cf

        def one(i):
            t0 = time.time()
            resp = httpx.post(
                "http://127.0.0.1:5439/aragorn/query", json=query, timeout=600
            )
            wall = time.time() - t0
            body = resp.content
            try:
                parsed = orjson.loads(body)
            except Exception:
                parsed = {}
            msg = parsed.get("message") or {}
            (out / "logs" / f"timeline_{i}.json").write_text(
                json.dumps(query_timeline(parsed.get("logs") or [], t0), indent=1)
            )
            return {
                "i": i,
                "t0": t0,
                "status": resp.status_code,
                "wall_s": round(wall, 3),
                "bytes": len(body),
                "results": len(msg.get("results") or []),
                "edges": len((msg.get("knowledge_graph") or {}).get("edges") or {}),
                "response_id": resp.headers.get("x-response-id")
                or parsed.get("id")
                or parsed.get("response_id"),
            }

        runs = []
        with cf.ThreadPoolExecutor(args.concurrency) as ex:
            for res in ex.map(one, range(args.queries)):
                print(json.dumps(res), flush=True)
                runs.append(res)

        time.sleep(1.5)  # let the last durations land
        durations = {}
        for s in STREAMS:
            vals = [int(x) for x in r.lrange(f"monitor:task_durations:{s}", 0, -1)]
            if vals:
                durations[s] = {
                    "n": len(vals),
                    "median_ms": int(statistics.median(vals)),
                    "max_ms": max(vals),
                    "sum_ms": sum(vals),
                }
        walls = [x["wall_s"] for x in runs]
        summary = {
            "args": {k: str(v) for k, v in vars(args).items()},
            "runs": runs,
            "wall_median_s": statistics.median(walls),
            "task_durations": durations,
        }
        (out / "summary.json").write_text(json.dumps(summary, indent=2))
        print("\nper-stream task durations (ms):")
        for s, d in durations.items():
            print(
                f"  {s:24s} n={d['n']:3d} median={d['median_ms']:7d} max={d['max_ms']:7d}"
            )
        print(
            f"\nwall median: {summary['wall_median_s']:.2f}s over {len(walls)} queries"
        )
        if args.keep_running:
            print("stack left running; Ctrl-C to stop")
            while True:
                time.sleep(3600)
    finally:
        for p in procs:
            try:
                os.killpg(p.pid, signal.SIGINT if args.py_spy else signal.SIGTERM)
            except Exception:
                pass
        deadline = time.time() + 30
        for p in procs:
            try:
                p.wait(max(0.1, deadline - time.time()))
            except Exception:
                os.killpg(p.pid, signal.SIGKILL)


if __name__ == "__main__":
    main()
