"""Run every query through every variant, one at a time, and keep what each
run measured. ``report.py`` turns the result into the tables.

    python run.py queries.json --out results/                 # in the arax worker's container
    python run.py --offline --out /tmp/savings                # synthetic data, no network
    python report.py results/ > report.md

``queries.json`` names the queries by type and size (see
``queries.example.json``): a CURIE for the built-in query types, or a whole
TRAPI query (``{"file": ...}`` or ``{"query": ...}``).

For each query:

1. One run of the baseline that is thrown away. It records Retriever's
   answers on the tape and loads the databases' pages.
2. ``--repeats`` rounds; each round runs every variant once, each in a new
   process set up as a prewarmed pool child. Retriever's answers come from
   the tape, after the wait recorded with them, so the variants differ only
   in what they change. A run that had to ask Retriever something new (its
   variant changed the requests) is run again once that is on the tape.

Variants: the baseline (the worker as it is, the Node Normalizer on), each
other Node Normalizer mode, and xCRG without its search graph. A run that is already in ``--out`` is not
repeated, so an interrupted benchmark picks up where it stopped.
"""

import argparse
import gzip
import json
import os
import platform
import subprocess
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(BENCH))
sys.path.insert(0, REPO)

BASELINE = "baseline"
SIZES = ("small", "medium", "large")
QUERY_TYPES = (
    "lookup",
    "mvp1",
    "mvp2-increased",
    "mvp2-decreased",
    "mvp2-chem-increased",
    "mvp2-chem-decreased",
)


def variants() -> dict[str, dict]:
    """name -> what the run changes: its Node Normalizer mode
    (``parameters.arax_node_normalization``), or whether xCRG has its search
    graph. The baseline is the worker's default."""
    out = {BASELINE: {"node_normalization": "on"}}
    for mode in ("query_nodes", "off"):
        out[f"node_normalization={mode}"] = {"node_normalization": mode}
    out["xcrg_search_graph=off"] = {
        "node_normalization": "on",
        "xcrg_search_graph": "off",
    }
    return out


def lookup_query(curie: str) -> dict:
    """A one-hop lookup: chemicals treating, applied to or studied for a
    disease (not inferred)."""
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"ids": [curie]},
                    "n1": {"categories": ["biolink:ChemicalEntity"]},
                },
                "edges": {
                    "e0": {
                        "subject": "n1",
                        "object": "n0",
                        "predicates": ["biolink:treats_or_applied_or_studied_to_treat"],
                    }
                },
            }
        }
    }


def build_query(query_type: str, spec, base_dir: str = ".") -> dict:
    """The TRAPI query for an entry of the queries file."""
    if isinstance(spec, dict):
        if "query" in spec:
            return spec["query"]
        with open(os.path.join(base_dir, spec["file"])) as f:
            return json.load(f)
    if query_type == "lookup":
        return lookup_query(spec)
    sys.path.insert(0, os.path.join(REPO, "scripts"))
    import run_query

    return run_query.build_query(query_type, spec)


def load_queries(path: str) -> dict[str, dict]:
    """ "<type>/<size>" -> TRAPI query, in the file's order."""
    with open(path) as f:
        listed = json.load(f)
    queries = {}
    for query_type, sizes in listed.items():
        if query_type.startswith("_"):
            continue
        for size, spec in sizes.items():
            queries[f"{query_type}/{size}"] = build_query(
                query_type, spec, os.path.dirname(os.path.abspath(path))
            )
    return queries


def offline_queries() -> dict[str, dict]:
    sys.path.insert(0, BENCH)
    from cases import CASES

    return {
        "lookup/small": CASES["one_hop_small"],
        "lookup/medium": CASES["one_hop_medium"],
        "lookup/large": CASES["one_hop_large"],
        "mvp1/medium": CASES["inferred_treats"],
        "mvp1/large": CASES["inferred_treats_hub"],
    }


def run_path(out: str, query: str, variant: str, repeat) -> str:
    name = f"{query}__{variant}__{repeat}".replace("/", "-")
    return os.path.join(out, "runs", name + ".json.gz")


def read_run(path: str) -> dict:
    with gzip.open(path, "rt") as f:
        return json.load(f)


class Tape:
    """The recording proxy in front of Retriever (``tape_proxy.py``)."""

    def __init__(self, upstream: str, directory: str, latency: str):
        parts = urllib.parse.urlsplit(upstream)
        self.process = subprocess.Popen(
            [
                sys.executable,
                os.path.join(HERE, "tape_proxy.py"),
                "--upstream",
                f"{parts.scheme}://{parts.netloc}",
                "--tape",
                directory,
                "--latency",
                latency,
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        port = int(self.process.stdout.readline())
        self.base = f"http://127.0.0.1:{port}"
        self.retriever_url = self.base + parts.path

    def stop(self) -> None:
        self.process.terminate()


def run_once(
    query_file: str,
    variant: dict,
    path: str,
    env: dict,
    timeout: float,
    profile: str | None = None,
):
    """One run in a new process. Returns the run, or None if it produced
    nothing (it crashed or ran out of time)."""
    command = [sys.executable, os.path.join(HERE, "child.py")]
    command += ["--query", query_file, "--variant", json.dumps(variant)]
    command += ["--out", path + ".tmp"]
    if profile:
        command += ["--profile", profile]
    if env.get("SAVINGS_KEEP_ANSWERS"):
        command += ["--answer", path.replace(".json.gz", ".answer.json.gz")]
    try:
        done = subprocess.run(
            command, env=env, timeout=timeout, capture_output=True, text=True
        )
    except subprocess.TimeoutExpired:
        print(f"    timed out after {timeout:.0f}s")
        return None
    if not os.path.exists(path + ".tmp"):
        print("    failed:", (done.stderr or "").strip()[-2000:])
        return None
    os.replace(path + ".tmp", path)
    return read_run(path)


def narrowing(run: dict) -> str:
    """What xCRG's search graph did in this run; nothing for a query that is
    not xCRG's."""
    root = next((s for s in run["spans"] if s["name"] == "arax.query"), {})
    attributes = root.get("attributes") or {}
    if not any(key.startswith("arax.xcrg.") for key in attributes):
        return ""
    prefix = "arax.xcrg.candidates."
    if not attributes.get(prefix + "narrowed"):
        reason = attributes.get(prefix + "reason") or "no search graph in use"
        return f"  (xCRG not narrowed: {reason})"
    text = (
        f"  (xCRG asked about {attributes[prefix + 'pinned']:,} of "
        f"{attributes[prefix + 'considered']:,} candidates"
    )
    unexpanded = attributes.get(prefix + "unexpanded_children")
    if unexpanded:
        text += f"; Retriever ignored subclass_qnodes, {unexpanded:,} may be folded"
    return text + ")"


def describe(run: dict) -> str:
    usage, answer, tape = run["usage"], run["answer"], run.get("tape") or {}
    text = (
        f"wall {usage['wall_ms'] / 1000:6.1f}s  cpu {usage['cpu_ms'] / 1000:6.1f}s  "
        f"rss {usage['max_rss_mb']:5.0f}MB  {answer['status']}  "
        f"{len(answer['results'])} results"
    )
    text += narrowing(run)
    if tape and not (tape.get("hits") or tape.get("misses") or tape.get("errors")):
        text += "  (NO Retriever requests: answered from a cache?)"
    if tape.get("misses"):
        text += f"  ({tape['misses']} new Retriever requests)"
    if tape.get("errors"):
        text += f"  ({tape['errors']} Retriever requests FAILED)"
    if run.get("error"):
        text += f"  ERROR {run['error']}"
    return text


def profiler_path(out: str) -> str | None:
    """Where the child finds pyinstrument: None if it is already installed,
    else a directory under ``out`` it is installed into (the worker's image
    doesn't have it, and its user can't install into the image). An empty
    string if that fails: the child then profiles with cProfile."""
    import importlib.util

    if importlib.util.find_spec("pyinstrument"):
        return None
    target = os.path.abspath(os.path.join(out, "deps"))
    if not os.path.isdir(os.path.join(target, "pyinstrument")):
        print("Installing pyinstrument into", target)
        command = [sys.executable, "-m", "pip", "install", "--quiet", "--no-cache-dir"]
        command += ["--disable-pip-version-check", "--target", target, "pyinstrument"]
        done = subprocess.run(command, capture_output=True, text=True)
        if done.returncode:
            print("  failed; profiling with cProfile instead:")
            print("  " + (done.stderr or "").strip()[-500:])
            return ""
    return target


def environment() -> dict:
    def git(*args):
        try:
            return subprocess.check_output(
                ["git", "-C", REPO, *args], text=True, stderr=subprocess.DEVNULL
            ).strip()
        except Exception:
            return None

    try:
        from importlib import metadata

        xcrg = metadata.version("catrax-xcrg")
    except Exception:
        xcrg = None
    return {
        "date": time.strftime("%Y-%m-%d %H:%M:%S %z"),
        "commit": git("rev-parse", "--short", "HEAD"),
        "python": platform.python_version(),
        "machine": platform.platform(),
        "cpus": os.cpu_count(),
        "catrax_xcrg": xcrg,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("queries", nargs="?", help="queries.json")
    parser.add_argument("--out", required=True, help="directory for the results")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument(
        "--only", nargs="*", help="queries to run, e.g. mvp1/small or mvp1"
    )
    parser.add_argument("--variants", nargs="*", help="variants to run (and baseline)")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="benchmarks/arax's synthetic data and mock Retriever: no network",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="every run asks Retriever itself: no tape (times then vary with it)",
    )
    parser.add_argument(
        "--retriever-latency",
        default="recorded",
        help="wait before a taped answer: 'recorded' (as it took) or seconds",
    )
    parser.add_argument("--timeout", type=float, default=1800, help="seconds per run")
    parser.add_argument(
        "--arax-cache",
        action="store_true",
        help="let ARAX answer from its own cache of earlier Retriever and xCRG "
        "answers (by default every run bypasses it, to measure the work)",
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        help="after the counted runs, one profiled run of the baseline per "
        "query (function-level; written to profiles/)",
    )
    parser.add_argument(
        "--keep-answers", action="store_true", help="keep each run's whole response"
    )
    args = parser.parse_args()
    if not args.offline and not args.queries:
        parser.error("give a queries.json, or --offline")

    plan = variants()
    if args.variants:
        plan = {
            name: variant
            for name, variant in plan.items()
            if name == BASELINE or name in args.variants
        }
    queries = offline_queries() if args.offline else load_queries(args.queries)
    if args.only:
        queries = {
            name: query
            for name, query in queries.items()
            if name in args.only or name.split("/")[0] in args.only
        }
    os.makedirs(os.path.join(args.out, "runs"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "queries"), exist_ok=True)

    env = dict(os.environ, PYTHONHASHSEED="0")
    if args.keep_answers:
        env["SAVINGS_KEEP_ANSWERS"] = "1"
    if args.arax_cache:
        env["SAVINGS_ARAX_CACHE"] = "1"
    if args.profile:
        deps = profiler_path(args.out)
        if deps:
            env["PYTHONPATH"] = os.pathsep.join(
                p for p in (env.get("PYTHONPATH"), deps) if p
            )
    mock = None
    if args.offline:
        env["SAVINGS_OFFLINE"] = "1"
        sys.path.insert(0, BENCH)
        import harness

        harness.write_data()
        mock = harness.start_mock()
        upstream = os.environ["SYNC_KG_RETRIEVAL_URL"]
    else:
        from shepherd_utils.config import settings

        upstream = settings.sync_kg_retrieval_url
    tape = None
    if not args.live:
        tape = Tape(upstream, os.path.join(args.out, "tape"), args.retriever_latency)
        env["SAVINGS_TAPE_URL"] = tape.base
        env["SAVINGS_RETRIEVER_URL"] = tape.retriever_url

    meta_path = os.path.join(args.out, "meta.json")
    meta = {
        "environment": environment(),
        "retriever": upstream,
        "retriever_answers": "live" if args.live else "taped",
        "retriever_latency": args.retriever_latency,
        "arax_cache": args.arax_cache,
        "offline": args.offline,
        "repeats": args.repeats,
        "variants": plan,
        "queries": queries,
    }
    if os.path.exists(meta_path):  # a resumed benchmark keeps its other queries
        with open(meta_path) as f:
            earlier = json.load(f)
        meta["queries"] = {**earlier.get("queries", {}), **queries}
        meta["variants"] = {**earlier.get("variants", {}), **plan}
        meta["repeats"] = max(args.repeats, earlier.get("repeats", 0))
    with open(meta_path, "w") as f:
        json.dump(meta, f, indent=1)

    try:
        for name, query in queries.items():
            print(f"\n== {name}")
            query_file = os.path.join(
                args.out, "queries", name.replace("/", "-") + ".json"
            )
            with open(query_file, "w") as f:
                json.dump(query, f)
            warmup = run_path(args.out, name, BASELINE, "warmup")
            if not os.path.exists(warmup):
                print("  warm-up (not counted)")
                run = run_once(query_file, plan[BASELINE], warmup, env, args.timeout)
                if run:
                    print("    " + describe(run))
            for repeat in range(args.repeats):
                for variant_name, variant in plan.items():
                    path = run_path(args.out, name, variant_name, repeat)
                    if os.path.exists(path):
                        continue
                    print(f"  {variant_name} #{repeat + 1}")
                    run = run_once(query_file, variant, path, env, args.timeout)
                    if run and tape and (run.get("tape") or {}).get("misses"):
                        # It asked Retriever something new, live: once more,
                        # now that the answer is on the tape
                        print("    " + describe(run) + "; again from the tape")
                        run = run_once(query_file, variant, path, env, args.timeout)
                    if run:
                        print("    " + describe(run))
            for variant_name in (BASELINE,) if args.profile else ():
                path = run_path(args.out, name, variant_name, "profile")
                if variant_name not in plan or os.path.exists(path):
                    continue
                print(f"  {variant_name}, profiled (not counted)")
                os.makedirs(os.path.join(args.out, "profiles"), exist_ok=True)
                prefix = os.path.join(
                    args.out, "profiles", f"{name}__{variant_name}".replace("/", "-")
                )
                run = run_once(
                    query_file,
                    variant := plan[variant_name],
                    path,
                    env,
                    args.timeout,
                    prefix,
                )
                if run:
                    print("    " + describe(run))
    finally:
        if tape:
            tape.stop()
        if mock:
            mock.terminate()
    print(f"\nDone. python {os.path.join(HERE, 'report.py')} {args.out}")


if __name__ == "__main__":
    main()
