"""Throughput of a pool of K ARAX query processes on this machine's CPUs.

    PYTHONHASHSEED=0 python concurrency.py --k 4 --mix mixed --n 40
        [--gc off] [--fixes essence,copy,ranker,ngd] [--latency 1.0]

Each process runs one query at a time, as a slot of the arax worker's
ProcessPoolManager does; ``--n`` queries are submitted at once. The mock
Retriever takes ``--latency`` seconds per call (default 1.0). See README.md.
"""

import argparse, copy, json, multiprocessing as mp, os, statistics, sys, time

MIXES = {
    "light": ["one_hop_small"] * 5
    + ["one_hop_medium"] * 3
    + ["two_hop_ends", "inferred_treats"],
    "heavy": [
        "two_hop_medium",
        "two_hop_small",
        "one_hop_large",
        "inferred_treats_hub",
    ],
    "mixed": ["one_hop_small"] * 4
    + ["one_hop_medium"] * 2
    + ["inferred_treats", "one_hop_large", "inferred_treats_hub", "two_hop_small"],
}


def child(idx, tasks, done, ready, go, gc_mode, opt):
    import harness as S
    from shepherd_utils.arax.ARAX_query import ARAXQuery

    S.patch_all()
    if opt:
        import prototype_fixes

        prototype_fixes.apply(opt.split(","))
    from cases import CASES
    import gc

    ARAXQuery(response_id="W").query_return_message(
        copy.deepcopy(CASES["one_hop_small"])
    )  # warm
    if gc_mode == "off":
        gc.collect()
        gc.freeze()
        gc.disable()
    ready.put(idx)
    go.wait()
    while True:
        item = tasks.get()
        if item is None:
            return
        name, submitted = item
        t0 = time.time()
        c0 = time.process_time()
        env = ARAXQuery(response_id="R").query_return_message(
            copy.deepcopy(CASES[name])
        )
        d = env.to_dict()
        json.loads(json.dumps(d, allow_nan=False))
        if gc_mode == "off":
            del env, d
            gc.collect()  # one collection between queries, off the query's critical path
        done.put((name, t0 - submitted, time.time() - t0, time.process_time() - c0))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--k", type=int, default=4)
    ap.add_argument("--mix", default="mixed")
    ap.add_argument("--n", type=int, default=40)
    ap.add_argument("--gc", default="default")
    ap.add_argument("--fixes", default="")
    ap.add_argument("--latency", type=float, default=1.0)
    a = ap.parse_args()
    import harness as S

    S.write_data()
    proc = S.start_mock(latency=a.latency)
    ctx = mp.get_context("spawn")
    tasks, done, ready, go = ctx.Queue(), ctx.Queue(), ctx.Queue(), ctx.Event()
    ps = [
        ctx.Process(target=child, args=(i, tasks, done, ready, go, a.gc, a.fixes))
        for i in range(a.k)
    ]
    for p in ps:
        p.start()
    for _ in ps:
        ready.get()
    mix = MIXES[a.mix]
    names = [mix[i % len(mix)] for i in range(a.n)]
    t0 = time.time()
    c0 = os.times()
    go.set()
    for n in names:
        tasks.put((n, time.time()))  # all submitted at once: a saturating burst
    res = [done.get() for _ in names]
    wall = time.time() - t0
    for _ in ps:
        tasks.put(None)
    for p in ps:
        p.join()
    c1 = os.times()
    cpu = (c1.children_user + c1.children_system) - (
        c0.children_user + c0.children_system
    )
    lat = sorted(r[1] + r[2] for r in res)
    run = [r[2] for r in res]
    qcpu = sum(r[3] for r in res)
    print(
        json.dumps(
            {
                "k": a.k,
                "mix": a.mix,
                "gc": a.gc,
                "fixes": bool(a.fixes),
                "n": a.n,
                "wall_s": round(wall, 1),
                "qpm": round(60 * a.n / wall, 1),
                "mean_run_s": round(statistics.mean(run), 2),
                "p50_latency_s": round(lat[len(lat) // 2], 1),
                "p95_latency_s": round(lat[int(len(lat) * 0.95) - 1], 1),
                "query_cpu_s": round(qcpu, 1),
                "cpu_util_of_4": round(qcpu / wall / 4, 2),
            }
        )
    )
    if proc:
        proc.terminate()
