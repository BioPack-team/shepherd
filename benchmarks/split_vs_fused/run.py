#!/usr/bin/env python3
"""Split vs fused: aragorn.omnicorp -> aragorn.score as two workers, or as one.

Runs the real workers -- ``workers/aragorn_omnicorp`` and
``workers/aragorn_score`` (split), or ``workers/aragorn_overlay_score``
(fused) -- as separate processes against a local Redis and Postgres, with the
same CPUs in total, and drives them with an open-loop (Poisson) stream of
queries of mixed sizes. Every query goes through the broker as in production:
the harness XADDs a task to the first operation's stream, the workers hand it
along, and the harness reads it off ``finish_query`` (it plays finish_query).
Latency is measured on Redis' clock, from the stream ids of the first XADD and
of the finish_query XADD.

    # once: the workload (templates of each size) and omnicorp stores for it
    python benchmarks/split_vs_fused/run.py prepare --data $TMPDIR/svf

    # the sweep: each layout at each arrival rate, results as JSON lines
    python benchmarks/split_vs_fused/run.py sweep --data $TMPDIR/svf \\
        --layout split:1+2 --layout split:2+1 --layout fused:3 \\
        --rates 0.2,0.4,0.6 --duration 120 --out results.jsonl

    python benchmarks/split_vs_fused/report.py results.jsonl

A layout gives each worker its CPUs: ``split:A+B`` pins omnicorp to A cores
and score to B; ``fused:N`` pins the fused worker to N. Cores are assigned
from ``--first-core`` up; Redis, Postgres and the harness run on the cores
below it, so they don't take CPU from the workers. Each worker's process pool
is sized to its cores (``POOL_MAX_WORKERS``), as resolve_pool_workers would
size it from a cgroup limit in production.

Every layout at a given rate sees the same arrivals (same seed): the same
queries, of the same sizes, at the same times.
"""

import argparse
import itertools
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "benchmarks" / "aragorn_score"))

PG_BIN = Path(os.environ.get("PG_BIN", "/usr/lib/postgresql/16/bin"))
REDIS_PASSWORD = "svf-bench"
PG_PASSWORD = "svf-bench"

# name -> make_message arguments. "small" is a typical lookup answer; "large"
# a creative one (the shape of benchmarks/aragorn_omnicorp's large case).
SIZES = {
    "small": dict(n_results=300, n_genes=150, max_paths=8),
    "large": dict(n_results=3000, n_genes=1500, max_paths=24),
}
TEMPLATES_PER_SIZE = 3

LAYOUTS = {
    "split": [
        ("aragorn_omnicorp", "aragorn.omnicorp"),
        ("aragorn_score", "aragorn.score"),
    ],
    "fused": [("aragorn_overlay_score", "aragorn.overlay_score")],
}


# --- prepare -------------------------------------------------------------------


def prepare(args):
    import lmdb
    import numpy as np
    import orjson
    from gen_message import make_message

    from shepherd_utils.db import encode_message
    from shepherd_utils.omnicorp_csr import build_shared_counts_csr
    from shepherd_utils.trapi import prepare_stored_response
    from workers.aragorn_omnicorp import worker as omnicorp

    data = Path(args.data)
    data.mkdir(parents=True, exist_ok=True)
    payloads = real_payloads(args.real_attrs) if args.real_attrs else None
    templates = []
    for size, kwargs in SIZES.items():
        for i in range(TEMPLATES_PER_SIZE):
            message = make_message(seed=100 + i, omnicorp=False, **kwargs)
            for node in message["knowledge_graph"]["nodes"].values():
                node["attributes"] = []
            if payloads:
                pad(message, payloads, random.Random(i))
            response = prepare_stored_response({"message": message})
            path = data / f"{size}_{i}.zst"
            path.write_bytes(encode_message(response))
            templates.append((size, path, response))
            m = response["message"]
            raw = len(orjson.dumps(response))
            print(
                f"{path.name}: {path.stat().st_size / 2**20:.1f} MiB stored "
                f"({raw / 2**20:.0f} MiB JSON), "
                f"{len(m['knowledge_graph']['nodes']):,} nodes, "
                f"{len(m['knowledge_graph']['edges']):,} edges, "
                f"{len(m['results']):,} results"
            )

    # One curie index over every template's nodes; shared counts for 40% of
    # the pairs the overlay will ask for (as bench_worker does per message).
    curies = sorted(
        {c for _, _, r in templates for c in r["message"]["knowledge_graph"]["nodes"]}
    )
    index = {c: i for i, c in enumerate(curies)}
    rnd = random.Random(0)
    curies_path = data / "curies.lmdb"
    for p in (curies_path, Path(f"{curies_path}-lock")):
        p.unlink(missing_ok=True)
    env = lmdb.open(str(curies_path), subdir=False, map_size=1 << 32)
    with env.begin(write=True) as txn:
        for c, i in index.items():
            txn.put(
                c.encode(), orjson.dumps({"pmc": rnd.randint(1, 10**5), "index": i})
            )
    env.close()

    keys = []
    for _, _, response in templates:
        message = response["message"]
        nodes = sorted(message["knowledge_graph"]["nodes"])
        local = {c: i for i, c in enumerate(nodes)}
        omni = np.array([index[c] for c in nodes], dtype=np.int64)
        pairs = omnicorp.generate_curie_pairs(message["results"], set(), local, message)
        a, b = omni[pairs.first], omni[pairs.second]
        lo, hi = np.minimum(a, b), np.maximum(a, b)
        keys.append(lo * len(curies) + hi)
    keys = np.unique(np.concatenate(keys))
    keys = keys[np.random.default_rng(0).random(len(keys)) < 0.4]
    lo, hi = keys // len(curies), keys % len(curies)
    counts = np.random.default_rng(1).integers(1, 5000, len(keys))
    build_shared_counts_csr(str(data / "shared_counts.csr"), lambda: [(lo, hi, counts)])
    (data / "manifest.json").write_text(
        json.dumps(
            {size: [str(p) for s, p, _ in templates if s == size] for size in SIZES}
        )
    )
    print(f"stores: {len(curies):,} curies, {len(keys):,} pairs with a count")


# Attributes the scorer reads (aragorn_score.Ranker): left out of the padding,
# so the padding changes what is moved, not what is scored.
SCORED = {
    "biolink:publications",
    "biolink:supporting_document",
    "biolink:has_count",
    "biolink:p_value",
    "biolink:agent_type",
    "biolink:knowledge_level",
    # names auxiliary graphs of the captured response
    "biolink:support_graphs",
}


def real_payloads(path):
    """Edge and node attribute lists from a captured response, less the
    attributes scoring reads."""
    import orjson

    data = orjson.loads(Path(path).read_bytes())
    kg = data.get("message", data)["knowledge_graph"]

    def keep(attrs):
        return [
            a
            for a in attrs or []
            if a.get("attribute_type_id") not in SCORED
            and a.get("original_attribute_name")
            not in ("publications", "num_publications", "literature_co-occurrence")
        ]

    edges = [keep(e.get("attributes")) for e in kg["edges"].values()]
    nodes = [keep(n.get("attributes")) for n in kg["nodes"].values()]
    return {"edges": [a for a in edges if a], "nodes": [a for a in nodes if a]}


def pad(message, payloads, rnd):
    """Give every edge and node real attributes, so the message weighs what a
    real one does (a synthetic edge is ~0.2 KB; a real one several KB)."""
    for e in message["knowledge_graph"]["edges"].values():
        e["attributes"] = list(e.get("attributes") or []) + rnd.choice(
            payloads["edges"]
        )
    if payloads["nodes"]:
        for n in message["knowledge_graph"]["nodes"].values():
            n["attributes"] = list(n.get("attributes") or []) + rnd.choice(
                payloads["nodes"]
            )


# --- infrastructure ------------------------------------------------------------


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Infra:
    """A throwaway Redis and Postgres, on the harness' cores."""

    def __init__(self, workdir: Path, cores: str):
        self.workdir = workdir
        self.cores = cores
        self.redis_port = free_port()
        self.pg_port = free_port()
        self.procs = []

    def start(self):
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.procs.append(
            subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    self.cores,
                    "redis-server",
                    "--port",
                    str(self.redis_port),
                    "--bind",
                    "127.0.0.1",
                    "--requirepass",
                    REDIS_PASSWORD,
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                    "--maxmemory",
                    "8gb",
                    "--proto-max-bulk-len",
                    "1000mb",
                ],
                stdout=open(self.workdir / "redis.log", "w"),
                stderr=subprocess.STDOUT,
            )
        )
        pgdata = self.workdir / "pgdata"
        if pgdata.exists():
            shutil.rmtree(pgdata)
        pgdata.mkdir()
        pwfile = self.workdir / "pgpass"
        pwfile.write_text(PG_PASSWORD)
        as_pg = ["runuser", "-u", "postgres", "--"] if os.geteuid() == 0 else []
        if as_pg:
            subprocess.run(["chown", "-R", "postgres", str(self.workdir)], check=True)
            subprocess.run(
                ["chmod", "o+x", *map(str, self.workdir.parents)], check=False
            )
        subprocess.run(
            [
                *as_pg,
                str(PG_BIN / "initdb"),
                "-D",
                str(pgdata),
                "-U",
                "postgres",
                "--auth=md5",
                f"--pwfile={pwfile}",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        self.procs.append(
            subprocess.Popen(
                [
                    *as_pg,
                    "taskset",
                    "-c",
                    self.cores,
                    str(PG_BIN / "postgres"),
                    "-D",
                    str(pgdata),
                    "-p",
                    str(self.pg_port),
                    "-k",
                    str(self.workdir),
                    "-c",
                    "listen_addresses=127.0.0.1",
                    "-c",
                    "max_connections=200",
                    "-c",
                    "fsync=off",
                ],
                stdout=open(self.workdir / "postgres.log", "w"),
                stderr=subprocess.STDOUT,
            )
        )
        for _ in range(100):
            ok = (
                subprocess.run(
                    [
                        str(PG_BIN / "pg_isready"),
                        "-h",
                        "127.0.0.1",
                        "-p",
                        str(self.pg_port),
                    ],
                    stdout=subprocess.DEVNULL,
                ).returncode
                == 0
            )
            if ok:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("postgres did not start")
        subprocess.run(
            [
                "psql",
                "-q",
                "-h",
                "127.0.0.1",
                "-p",
                str(self.pg_port),
                "-U",
                "postgres",
                "-f",
                str(ROOT / "shepherd_db" / "init_db.sql"),
            ],
            env={**os.environ, "PGPASSWORD": PG_PASSWORD},
            check=True,
            stdout=subprocess.DEVNULL,
        )

    def env(self):
        return {
            "REDIS_HOST": "127.0.0.1",
            "REDIS_PORT": str(self.redis_port),
            "REDIS_PASSWORD": REDIS_PASSWORD,
            "POSTGRES_HOST": "127.0.0.1",
            "POSTGRES_PORT": str(self.pg_port),
            "POSTGRES_PASSWORD": PG_PASSWORD,
        }

    def stop(self):
        for p in reversed(self.procs):
            p.terminate()
        for p in self.procs:
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()


# --- workers -------------------------------------------------------------------


def parse_layout(text):
    """``split:1+2`` -> ("split", [1, 2]); ``fused:3`` -> ("fused", [3])."""
    mode, _, cores = text.partition(":")
    counts = [int(c) for c in cores.split("+")]
    if mode not in LAYOUTS or len(counts) != len(LAYOUTS[mode]):
        raise SystemExit(f"bad layout {text!r}")
    return mode, counts


class Workers:
    def __init__(self, mode, counts, first_core, env, logdir: Path):
        self.mode = mode
        self.procs = []
        core = first_core
        for (name, _stream), n in zip(LAYOUTS[mode], counts):
            cores = ",".join(str(c) for c in range(core, core + n))
            core += n
            log = open(logdir / f"{name}.log", "w")
            self.procs.append(
                subprocess.Popen(
                    ["taskset", "-c", cores, sys.executable, "worker.py"],
                    cwd=ROOT / "workers" / name,
                    env={**env, "POOL_MAX_WORKERS": str(n)},
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            )

    def stop(self):
        for p in self.procs:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        for p in self.procs:
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)


# --- load ----------------------------------------------------------------------


def arrivals(rate, duration, mix, seed):
    """[(t, size)] for a Poisson stream at ``rate``/s for ``duration`` s."""
    rnd = random.Random(seed)
    sizes, weights = zip(*mix.items())
    t, out = 0.0, []
    while True:
        t += rnd.expovariate(rate)
        if t >= duration:
            return out
        out.append((t, rnd.choices(sizes, weights)[0]))


def ms(stream_id):
    return int(stream_id.split("-")[0])


def run_load(r, first_stream, blobs, schedule, label, timeout, out):
    """Submit ``schedule``, collect every completion, write one record each."""
    group = "consumer"
    try:
        r.xgroup_create("finish_query", group, id="0", mkstream=True)
    except Exception:
        pass
    pending = {}
    cycle = {size: itertools.cycle(paths) for size, paths in blobs.items()}
    done = 0
    t0 = time.monotonic()
    i = 0
    last_progress = time.monotonic()

    def collect(block_ms):
        nonlocal done, last_progress
        got = r.xreadgroup(
            group, "harness", {"finish_query": ">"}, count=100, block=block_ms
        )
        for _stream, entries in got or []:
            for entry_id, fields in entries:
                rid = fields[b"response_id"].decode()
                start_id, size = pending.pop(rid, (None, None))
                r.xack("finish_query", group, entry_id)
                r.xdel("finish_query", entry_id)
                if start_id is None:
                    continue
                blob = r.get(rid) or b""
                import zstandard

                scored = b'"score"' in zstandard.decompress(blob) if blob else False
                r.delete(rid)
                out.write(
                    json.dumps(
                        {
                            **label,
                            "size": size,
                            "latency_ms": ms(entry_id.decode()) - ms(start_id),
                            "submitted_ms": ms(start_id),
                            "done_ms": ms(entry_id.decode()),
                            "ok": scored,
                        }
                    )
                    + "\n"
                )
                done += 1
                last_progress = time.monotonic()

    while i < len(schedule) or pending:
        now = time.monotonic() - t0
        while i < len(schedule) and schedule[i][0] <= now:
            _t, size = schedule[i]
            qid, rid = uuid.uuid4().hex[:8], uuid.uuid4().hex[:8]
            r.set(rid, next(cycle[size]), ex=3600)
            workflow = [{"id": s} for _n, s in LAYOUTS[label["mode"]]]
            start_id = r.xadd(
                first_stream,
                {
                    "query_id": qid,
                    "response_id": rid,
                    "workflow": json.dumps(workflow),
                    "log_level": 30,
                    "otel": "{}",
                    "metadata": "{}",
                },
            ).decode()
            pending[rid] = (start_id, size)
            i += 1
        wait = schedule[i][0] - now if i < len(schedule) else 0.5
        collect(max(1, int(min(wait, 0.5) * 1000)))
        if (
            pending
            and i >= len(schedule)
            and time.monotonic() - last_progress > timeout
        ):
            print(f"  {len(pending)} queries never finished; giving up on them")
            for rid, (start_id, size) in pending.items():
                out.write(
                    json.dumps({**label, "size": size, "ok": False, "lost": True})
                    + "\n"
                )
            break
    out.flush()
    return done, time.monotonic() - t0


def wait_for_consumers(r, streams, timeout=120):
    """Until every stream has a consumer group (a worker is polling it)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if all(r.xinfo_groups(s) for s in streams):
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"workers never started polling {streams}")


def sweep(args):
    import redis

    data = Path(args.data)
    manifest = json.loads((data / "manifest.json").read_text())
    blobs = {
        size: [Path(p).read_bytes() for p in paths] for size, paths in manifest.items()
    }
    mix = {k: float(v) for k, v in (kv.split("=") for kv in args.mix.split(","))}
    rates = [float(x) for x in args.rates.split(",") if x]
    layouts = [parse_layout(x) for x in args.layout]

    work = Path(args.workdir or tempfile.mkdtemp(prefix="svf-"))
    harness_cores = ",".join(str(c) for c in range(args.first_core))
    os.sched_setaffinity(0, range(args.first_core))
    infra = Infra(work / "infra", harness_cores)
    infra.start()
    env = {
        **{
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("REDIS", "POSTGRES"))
        },
        **infra.env(),
        "PYTHONPATH": str(ROOT),
        "OTEL_ENABLED": "false",
        "LOG_LEVEL": os.environ.get("SVF_LOG_LEVEL", "WARNING"),
        "OMNICORP_CURIES_LMDB_PATH": str(data / "curies.lmdb"),
        "OMNICORP_SHARED_COUNTS_CSR_PATH": str(data / "shared_counts.csr"),
        "OMNICORP_SHARED_COUNTS_BACKEND": "csr",
        "ARAGORN_SCORER": args.scorer,
        "MAX_RESPONSE_SIZE": "0",
    }
    r = redis.Redis(
        host="127.0.0.1", port=infra.redis_port, password=REDIS_PASSWORD, db=1
    )
    broker = redis.Redis(
        host="127.0.0.1", port=infra.redis_port, password=REDIS_PASSWORD, db=0
    )

    class Both:
        """Tasks on the broker db, blobs on the data db."""

        def __getattr__(self, name):
            return getattr(broker if name.startswith("x") else r, name)

    client = Both()
    out = open(args.out, "a")
    try:
        for mode, counts in layouts:
            layout = f"{mode}:{'+'.join(map(str, counts))}"
            logdir = work / layout.replace(":", "_").replace("+", "_")
            logdir.mkdir(parents=True, exist_ok=True)
            broker.flushdb()
            r.flushdb()
            workers = Workers(mode, counts, args.first_core, env, logdir)
            try:
                streams = [s for _n, s in LAYOUTS[mode]]
                wait_for_consumers(broker, streams)
                # Warm up: a few queries of each size, unrecorded, so pool
                # children have imported and mapped the stores.
                warm = [
                    (0.1 * k, size) for k, size in enumerate(list(blobs) * sum(counts))
                ]
                run_load(
                    client,
                    streams[0],
                    blobs,
                    warm,
                    {"mode": mode},
                    args.timeout,
                    open(os.devnull, "w"),
                )
                # Service times: one query at a time, nothing queued.
                for k in range(args.calibrate):
                    for size in blobs:
                        label = {
                            "mode": mode,
                            "layout": layout,
                            "cores": sum(counts),
                            "rate": 0,
                            "scorer": args.scorer,
                        }
                        for st in streams:
                            broker.delete(f"monitor:task_durations:{st}")
                        run_load(
                            client,
                            streams[0],
                            blobs,
                            [(0, size)],
                            label,
                            args.timeout,
                            out,
                        )
                        # Each stream's own pickup -> hand-off time, from the
                        # durations the workers record for the monitor.
                        stages = {
                            st: [
                                int(x)
                                for x in broker.lrange(
                                    f"monitor:task_durations:{st}", 0, -1
                                )
                            ]
                            for st in streams
                        }
                        out.write(
                            json.dumps({**label, "size": size, "stages_ms": stages})
                            + "\n"
                        )
                if args.calibrate:
                    print(
                        f"{layout}: {args.calibrate} of each size, one at a time",
                        flush=True,
                    )
                for rate in rates:
                    schedule = arrivals(rate, args.duration, mix, args.seed)
                    label = {
                        "mode": mode,
                        "layout": layout,
                        "cores": sum(counts),
                        "rate": rate,
                        "scorer": args.scorer,
                        "duration": args.duration,
                    }
                    print(
                        f"{layout} @ {rate}/s: {len(schedule)} queries ...", flush=True
                    )
                    done, took = run_load(
                        client, streams[0], blobs, schedule, label, args.timeout, out
                    )
                    print(f"  {done} done in {took:.0f}s", flush=True)
            finally:
                workers.stop()
    finally:
        out.close()
        infra.stop()
        print(f"logs: {work}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--data", required=True)
    p.add_argument(
        "--real-attrs",
        default=str(ROOT / "scripts/responses/arax-dev/MONDO_0007186_response_1.json"),
        help="captured response whose attributes pad the synthetic ones ('' for none)",
    )
    s = sub.add_parser("sweep")
    s.add_argument("--data", required=True)
    s.add_argument("--layout", action="append", required=True)
    s.add_argument("--rates", default="", help="queries/s, comma-separated")
    s.add_argument("--duration", type=float, default=120, help="seconds of arrivals")
    s.add_argument("--mix", default="small=0.8,large=0.2")
    s.add_argument("--scorer", default="python", choices=["python", "rust"])
    s.add_argument("--first-core", type=int, default=1)
    s.add_argument("--seed", type=int, default=7)
    s.add_argument(
        "--calibrate",
        type=int,
        default=0,
        help="first run N of each size one at a time (recorded as rate 0)",
    )
    s.add_argument("--timeout", type=float, default=300, help="stall limit (s)")
    s.add_argument("--workdir")
    s.add_argument("--out", required=True)
    args = ap.parse_args()
    {"prepare": prepare, "sweep": sweep}[args.cmd](args)


if __name__ == "__main__":
    main()
