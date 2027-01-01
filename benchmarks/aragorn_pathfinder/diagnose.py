"""Where a path graph query's time goes on this machine, in about a minute.

Run it inside the worker's container, from the host, without rebuilding it:

    docker exec -i aragorn_pathfinder python - < benchmarks/aragorn_pathfinder/diagnose.py

It makes no request and changes nothing. It times the graph's two busiest nodes,
which are not typical: their paths are mostly short. To time a real query, give
its two CURIEs after the ``-``. Last, it runs the query in a child process
set up as the worker's are; one that takes over 3 seconds prints what every
thread of it is doing, once.
"""

import asyncio
import os
import platform
import resource
import sys
import time

import numpy as np
import torch

from shepherd_utils import aragorn_path_graph as path_graph
from shepherd_utils.config import settings
from shepherd_utils.cpu import available_cpu_count

# Run in the child, by ``exec``: a function from a script read from stdin cannot
# be sent there. ``worker`` is the worker's own module, in the image's /app.
IN_CHILD = """
import faulthandler, sys, time
import worker
from shepherd_utils import aragorn_path_graph as path_graph

seconds = {}

def timing(name):
    run = getattr(path_graph, name)
    def timed(*args, **kwargs):
        started = time.perf_counter()
        try:
            return run(*args, **kwargs)
        finally:
            seconds[name] = time.perf_counter() - started
    setattr(path_graph, name, timed)
    return run

plain = timing("search"), timing("score")
faulthandler.dump_traceback_later(3)
started = time.perf_counter()
worker.path_graph_answer(SOURCE, TARGET, MAX_PATHS, None, 550, THREADS)
took = time.perf_counter() - started
faulthandler.cancel_dump_traceback_later()
path_graph.search, path_graph.score = plain
print(f"  {took:6.2f}s: search {seconds['search']:.2f}s, score {seconds['score']:.2f}s", flush=True)
"""


def first_line(path, starts=""):
    try:
        with open(path) as f:
            return next((x.strip() for x in f if x.startswith(starts)), "?")
    except OSError:
        return "?"


def timed(run):
    """``(result, seconds, pages read from disk)``"""
    faults = resource.getrusage(resource.RUSAGE_SELF).ru_majflt
    started = time.perf_counter()
    result = run()
    seconds = time.perf_counter() - started
    return result, seconds, resource.getrusage(resource.RUSAGE_SELF).ru_majflt - faults


def main():
    torch.set_num_threads(1)
    cpus = available_cpu_count()
    directory = os.path.realpath(settings.pathfinder_path_graph_dir)
    print(
        f"machine      {platform.machine()}, {first_line('/proc/cpuinfo', 'model name')}"
    )
    print(f"             {first_line('/proc/cpuinfo', 'vendor_id')}")
    print(
        f"vector code  {torch.backends.cpu.get_cpu_capability()} (torch {torch.__version__})"
    )
    print(
        f"CPUs         {cpus} usable, of {os.cpu_count()}; cpu.max {first_line('/sys/fs/cgroup/cpu.max')}"
    )
    print(
        f"memory       limit {first_line('/sys/fs/cgroup/memory.max')}, "
        f"used {first_line('/sys/fs/cgroup/memory.current')}; "
        f"{first_line('/proc/meminfo', 'MemAvailable')}"
    )
    mounts = [line.split()[:3] for line in open("/proc/mounts")]
    within = [m for m in mounts if directory.startswith(m[1])]
    print(f"path graph   {directory}, on {max(within, key=lambda m: len(m[1]))[2]}")

    graph = path_graph.PathGraph(directory)
    model = graph.load_model()
    size = sum(
        os.path.getsize(os.path.join(directory, name)) for name in path_graph.FILES
    )
    print(
        f"             {size / 1e9:.1f} GB, {len(graph.offsets) - 1:,} nodes, "
        f"{len(graph.neighbors):,} slots, release {graph.config.get('release')}"
    )
    print(
        f"reranker     {graph.config['token_dim']} wide, "
        f"{sum(p.numel() for p in model.parameters()) / 1e6:.1f}M parameters, "
        f"{len({n.split('.')[2] for n, _ in model.named_parameters() if n.startswith('encoder.layers.')})} layers"
    )

    if len(sys.argv) > 2:
        curies = graph.curies()
        ends = [curies.index(curie) for curie in sys.argv[1:3]]
    else:
        ends = np.argsort(-np.diff(graph.offsets))[:2].tolist()
    print(
        f"small matmuls {os.environ.get('TORCH_MKLDNN_MATMUL_MIN_DIM', 'as torch has it')}"
    )
    for node in ends:
        print(
            f"node {node:<8} {graph.offsets[node + 1] - graph.offsets[node]:,} "
            "neighbors, "
            f"{path_graph._work(graph.offsets, graph.neighbors, graph.weights, node, np.inf):,}"
            " two-hop entries"
        )
    _, seconds, _ = timed(lambda: path_graph.search(graph, *ends, 10))
    print(f"\nfirst search, compiling if need be: {seconds:.2f}s\n")

    def query(label):
        paths, search, search_reads = timed(
            lambda: path_graph.search(graph, *ends, settings.pathfinder_max_paths)
        )
        paths = paths.take(path_graph.walkable(graph, paths))
        threads = min(4, cpus)
        _, score, score_reads = timed(
            lambda: path_graph.score(graph, paths, model, threads)
        )
        print(
            f"{label:28} search {search:6.2f}s ({search_reads:,} disk reads), score "
            f"{score:6.2f}s ({score_reads:,} disk reads) for {len(paths):,} paths"
        )
        return paths

    query("as the file is cached now")
    paths = query("again")
    _, seconds, _ = timed(graph.read_through)
    print(f"{'reading the whole file':28} {seconds:.2f}s")
    query("after that")

    some = paths.take(slice(0, 3000))
    print(f"\nscoring {len(some):,} paths:")
    for threads in (1, 2, 4):
        _, seconds, _ = timed(lambda: path_graph.score(graph, some, model, threads))
        print(f"  {threads} thread(s) {seconds:6.2f}s")

    print("\nscoring 1,000 paths of one length, on 1 thread:")
    for hops, count in zip(*np.unique(paths.hops, return_counts=True)):
        rows = np.resize(np.flatnonzero(paths.hops == hops), 1000)
        alike = paths.take(rows)
        _, seconds, _ = timed(lambda: path_graph.score(graph, alike, model))
        print(f"  {hops} hops {seconds:6.2f}s ({count:,} of this query's paths)")

    print("\nin a child process like the worker's:", flush=True)
    asyncio.run(in_child(ends, min(4, cpus)))


async def in_child(ends, threads):
    import worker

    # A child re-runs the parent's script, which stdin is not
    sys.modules["__main__"].__dict__.pop("__file__", None)
    from shepherd_utils.process_pool import ProcessPoolManager, prewarm

    pool = ProcessPoolManager(
        1, name="diagnosis", warmup=prewarm(worker._warm_path_graph)
    )
    code = IN_CHILD
    for name, value in (
        ("SOURCE", ends[0]),
        ("TARGET", ends[1]),
        ("MAX_PATHS", settings.pathfinder_max_paths),
        ("THREADS", threads),
    ):
        code = code.replace(name, str(value))
    for _ in range(3):
        await pool.run(asyncio.get_running_loop(), exec, code, {})


main()
