"""Train, build and compare the ways to rank paths by stored hop scores
(shepherd_utils/aragorn_hop_scores.py), against the reranker on its own.

Everything comes from a path graph, the reranker in it included; no label, no
edge and no service is needed. In order:

    G=pathfinder_path_graph; W=bakeoff_work
    B="python benchmarks/aragorn_pathfinder/bakeoff.py"
    $B collect $G $W --pairs train_pairs.tsv     # the reranker's scores of paths
    $B train   $G $W                             # the hop scorer, to imitate them
    $B build   $G $W                             # every hop's score, in $G/hop_scores
    $B collect $G $W --pairs train_pairs.tsv --round 2   # again, on what the
    $B train   $G $W                                     # search by hop scores
    $B build   $G $W                                     # finds
    $B compare $G $W --pairs test_pairs.tsv

The second round is needed by the searches: they look through every path for the
best sums, so they find the ones a scorer trained on cheap paths alone is most
wrong about. ``--sample N`` makes up N pairs where there is no file of them
(tab-separated CURIEs, one pair a line). Keep the pairs of any benchmark that
will judge the result out of the training with ``--exclude FILE``.

``compare`` says how fast each is and how far it agrees with the reranker. That
is not how good its answers are: run the worker with ``PATHFINDER_RANKING`` set
to each, and judge what it returns.
"""

import argparse
import json
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

import hop_model  # noqa: E402
import torch  # noqa: E402

from shepherd_utils import aragorn_hop_scores as hop_scores  # noqa: E402
from shepherd_utils import aragorn_path_graph as path_graph  # noqa: E402

KEEP = 500
FIELDS = ("nodes", "slots", "backward", "hops", "cost")


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


# --- pairs -------------------------------------------------------------------


def read_pairs(path):
    lines = Path(path).read_text().splitlines()
    return [tuple(line.split("\t")[:2]) for line in lines if line.strip()]


def sample_pairs(graph, curies, n, seed):
    """Made-up pairs: each end is a node with edges, half the time picked by
    how many it has, so that hubs and sparse nodes both come up."""
    rng = np.random.default_rng(seed)
    degrees = np.diff(graph.offsets)
    connected = np.flatnonzero(degrees)
    by_degree = np.cumsum(degrees)

    def end():
        if rng.random() < 0.5:
            return int(np.searchsorted(by_degree, rng.integers(by_degree[-1]), "right"))
        return int(rng.choice(connected))

    return [(curies[end()], curies[end()]) for _ in range(n)]


def chosen_pairs(args, graph, curies, index):
    pairs = (
        read_pairs(args.pairs)
        if args.pairs
        else sample_pairs(graph, curies, args.sample, args.seed)
    )
    left_out = {frozenset(pair) for pair in read_pairs(args.exclude or "/dev/null")}
    kept = [
        pair
        for pair in dict.fromkeys(pairs)
        if all(end in index for end in pair)
        and pair[0] != pair[1]
        and frozenset(pair) not in left_out
    ]
    log(f"{len(kept)} of {len(pairs)} pairs are in the graph and not left out")
    return [(index[a], index[b]) for a, b in kept]


# --- collect -----------------------------------------------------------------


def before_sigmoid(scores):
    scores = np.clip(scores, 1e-12, 1 - 1e-12)
    return np.log(scores) - np.log1p(-scores)


def collect(args):
    graph, model, curies, index = load(args)
    hops = None
    if args.round > 1:
        hops = hop_scores.HopScores(args.graph / "hop_scores", graph)
    parts, query_of, kept = [], [], 0
    started = time.time()
    pairs = chosen_pairs(args, graph, curies, index)
    for number, (source, target) in enumerate(pairs):
        if hops is None:
            paths = path_graph.search(graph, source, target, args.paths)
        else:
            paths = hop_scores.search(hops, source, target, args.round_paths)
        if len(paths):
            paths = paths.take(path_graph.walkable(graph, paths))
        if len(paths) < args.at_least:
            continue
        scores = before_sigmoid(path_graph.score(graph, paths, model, args.threads))
        parts.append((paths, scores))
        # One number for a pair in every round: it is trained on, or held out,
        # in all of them
        query_of.append(np.full(len(paths), source * len(curies) + target))
        kept += 1
        if (number + 1) % 50 == 0:
            log(f"{number + 1} pairs, {time.time() - started:.0f}s")
    if not parts:
        raise SystemExit("no pair has enough paths between its ends")
    out = args.work / f"scored_{args.round}.npz"
    np.savez(
        out,
        query=np.concatenate(query_of),
        score=np.concatenate([scores for _, scores in parts]).astype(np.float32),
        **{f: np.concatenate([getattr(p, f) for p, _ in parts]) for f in FIELDS},
    )
    log(f"{out}: {sum(map(len, query_of)):,} paths of {kept} pairs")


# --- train -------------------------------------------------------------------


def read_scored(work):
    """Every round's ``[(pair, paths, the reranker's scores)]``, per round."""
    rounds = []
    for file in sorted(work.glob("scored_*.npz")):
        held = np.load(file)
        paths = path_graph.Paths(*(held[f] for f in FIELDS))
        starts = np.flatnonzero(np.r_[True, np.diff(held["query"]) != 0])
        ends = np.r_[starts[1:], len(held["query"])]
        rounds.append(
            [
                (int(held["query"][a]), paths.take(slice(a, b)), held["score"][a:b])
                for a, b in zip(starts.tolist(), ends.tolist())
            ]
        )
    return rounds


def recall(truth, guess, top, within):
    """How many of the ``top`` best by ``truth`` are in the ``within`` best by
    ``guess``."""
    top = min(top, len(truth))
    best = np.argpartition(-truth, top - 1)[:top]
    ahead = np.argsort(-guess, kind="stable")[:within]
    return len(np.intersect1d(best, ahead)) / top


def predict(model, graph, paths):
    model.eval()
    with torch.inference_mode():
        return np.concatenate(
            [
                hop_model.path_sums(model, graph, paths.take(slice(lo, lo + 2048)))
                for lo in range(0, len(paths), 2048)
            ]
        )


def report(model, graph, rounds, held_out):
    """Print how the held-out pairs' paths are ranked, by round."""
    results = {}
    for number, queries in enumerate(rounds, 1):
        rows = []
        for query, paths, truth in queries:
            if query not in held_out or len(paths) < 4 * KEEP:
                continue
            guess = predict(model, graph, paths)
            rows.append(
                [
                    np.corrcoef(guess, truth)[0, 1],
                    *(recall(truth, guess, KEEP, n) for n in (500, 1000, 2000, 3000)),
                    recall(truth, -paths.cost, KEEP, 3000),
                    min(1.0, 3000 / len(paths)),
                ]
            )
        if not rows:
            continue
        r, *found, cheapest, chance = np.mean(rows, axis=0)
        results[f"round {number}"] = {"correlation": r, "recall": found}
        log(
            f"round {number}, {len(rows)} held-out pairs: correlation {r:.3f}; of the "
            f"reranker's top {KEEP}, "
            + ", ".join(
                f"{share:.0%} in its top {n:,}"
                for share, n in zip(found, (500, 1000, 2000, 3000))
            )
            + f" (the first 3,000 as collected: {cheapest:.0%}; chance {chance:.0%})"
        )
    return results


def train(args):
    graph, _, _, _ = load(args)
    torch.set_num_threads(args.threads)
    torch.manual_seed(args.seed)
    rng = np.random.default_rng(args.seed)
    rounds = read_scored(args.work)
    pairs = np.array(sorted({query for queries in rounds for query, _, _ in queries}))
    rng.shuffle(pairs)
    held_out = set(pairs[: max(1, round(len(pairs) * args.held_out))].tolist())
    queries = [
        (paths, truth)
        for each in rounds
        for query, paths, truth in each
        if query not in held_out
    ]
    if not queries:
        raise SystemExit("every pair is held out: collect more of them")
    everything = np.concatenate([truth for _, truth in queries])
    middle, spread = float(everything.mean()), float(everything.std())
    log(f"{len(everything):,} paths to train on; {len(held_out)} pairs held out")

    model = hop_model.HopScorer(graph.config["token_dim"], args.hidden)
    steps = args.steps
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    schedule = torch.optim.lr_scheduler.OneCycleLR(optimizer, args.lr, steps)
    with torch.no_grad():
        model.length[:] = middle
    running = 0.0
    for step in range(1, steps + 1):
        model.train()
        batch, truths = [], []
        for which in rng.integers(len(queries), size=args.queries):
            paths, truth = queries[which]
            # Half from the top the cut has to keep, half from the rest
            order = np.argsort(-truth)
            top = min(KEEP, len(order) // 2)
            half = args.batch // 2
            rows = np.r_[rng.choice(order[:top], half), rng.choice(order[top:], half)]
            batch.append(paths.take(rows))
            truths.append(truth[rows])
        together = path_graph.Paths(
            *(np.concatenate([getattr(p, f) for p in batch]) for f in FIELDS)
        )
        guess = hop_model.path_sums(model, graph, together) / spread
        truth = torch.from_numpy(np.concatenate(truths)) / spread
        # Close to the reranker's score, and each query's top above its rest
        loss = (guess - truth).square().mean()
        for each in guess.split(args.batch):
            above, below = each.chunk(2)
            loss = loss + args.ranking / args.queries * (
                torch.nn.functional.softplus(-4 * (above - below)).mean()
            )
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()
        schedule.step()
        running = loss.item() if step == 1 else 0.98 * running + 0.02 * loss.item()
        if step % max(1, steps // 5) == 0:
            log(f"step {step}: loss {running:.3f}")
    results = report(model, graph, rounds, held_out)
    torch.save(
        {"state": model.state_dict(), "hidden": args.hidden}, args.work / "hops.pt"
    )
    (args.work / "train.json").write_text(json.dumps(results, indent=1))


# --- build -------------------------------------------------------------------


def build(args):
    """Score every hop of the graph, both ways."""
    graph, _, _, _ = load(args)
    saved = torch.load(args.work / "hops.pt", weights_only=True)
    model = hop_model.HopScorer(graph.config["token_dim"], saved["hidden"])
    model.load_state_dict(saved["state"])
    model.eval()
    offsets = np.asarray(graph.offsets)
    slots = len(graph.neighbors)
    scores = np.zeros((slots, 2), np.float32)
    row = np.repeat(np.arange(len(offsets) - 1, dtype=np.int32), np.diff(offsets))

    def chunk(lo):
        which = np.arange(lo, min(lo + 8192, slots))
        for side in (0, 1):
            # One that cannot be read has no wording: it gets any, and is left
            # out of the search by write_hop_scores
            with torch.inference_mode():
                scores[which, side] = model(
                    *hop_model.hop_inputs(
                        graph, row[which], which, np.full(len(which), bool(side))
                    )
                )

    started = time.time()
    with ThreadPoolExecutor(
        args.threads, initializer=torch.set_num_threads, initargs=(1,)
    ) as pool:
        for _ in pool.map(chunk, range(0, slots, 8192)):
            pass
    log(f"{slots:,} slots scored both ways in {time.time() - started:.0f}s")
    out = args.graph / "hop_scores"
    partial = args.graph / "hop_scores.partial"
    shutil.rmtree(partial, ignore_errors=True)
    partial.mkdir()
    length = {n: model.length[n].item() for n in hop_scores.LENGTHS}
    hop_scores.write_hop_scores(graph, scores, length, partial)
    shutil.rmtree(out, ignore_errors=True)
    partial.rename(out)
    log(f"wrote {out} in {time.time() - started:.0f}s")


# --- compare -----------------------------------------------------------------


def compare(args):
    graph, model, curies, index = load(args)
    hops = hop_scores.HopScores(args.graph / "hop_scores", graph)
    graph.read_through()
    hops.read_through()
    entries = [
        ("current", "reranker", args.paths, 0),
        ("3,000 cheapest", "reranker", 3000, 0),
        *(
            (f"{name}, {n:,}", name, args.paths, n)
            for name in ("hybrid", "additive_search_reranked")
            for n in args.survivors
        ),
        ("additive", "additive", args.paths, 0),
        ("additive_search", "additive_search", args.paths, 0),
    ]

    def run(entry, source, target):
        _, ranking, max_paths, survivors = entry
        return hop_scores.rank(
            ranking,
            graph,
            model,
            hops,
            source,
            target,
            max_paths,
            survivors,
            None,
            KEEP,
            args.threads,
        )

    pairs = chosen_pairs(args, graph, curies, index)
    for entry in entries:  # compile
        run(entry, *pairs[0])
    rows = {name: [] for name, *_ in entries}
    for source, target in pairs:
        answers = {}
        for entry in entries:
            took = []
            for _ in range(args.repeats):
                started = time.perf_counter()
                paths, _, _ = run(entry, source, target)
                took.append(time.perf_counter() - started)
            answers[entry[0]] = paths, min(took)
        if len(answers["current"][0]) < KEEP:
            continue
        ours = [tuple(nodes) for nodes in answers["current"][0].nodes.tolist()]
        for name, (paths, took) in answers.items():
            theirs = [tuple(nodes) for nodes in paths.nodes.tolist()]
            judged = before_sigmoid(path_graph.score(graph, paths, model, args.threads))
            rows[name].append(
                [
                    took,
                    *(len({*ours[:n]} & {*theirs[:n]}) / n for n in (10, 50, KEEP)),
                    *(judged[:n].mean() for n in (10, 50, KEEP)),
                ]
            )
    count = len(rows["current"])
    if not count:
        raise SystemExit("no pair has enough paths between its ends")
    print(
        f"\n{count} pairs, {args.threads} threads. 'Same' is the share of the "
        "current top N it also has;\n'score' is the reranker's mean score of its top "
        "N, before the sigmoid, less current's.\n"
    )
    print(
        f"{'':32}{'median':>8}{'slowest':>9}   {'same top 10':>11}{'50':>6}{'500':>6}"
        f"   {'score top 10':>12}{'50':>8}{'500':>8}"
    )
    base = np.mean(rows["current"], axis=0)
    table = {}
    for name, each in rows.items():
        mean = np.mean(each, axis=0)
        times = [row[0] for row in each]
        gaps = mean[4:] - base[4:]
        table[name] = {
            "median_seconds": float(np.median(times)),
            "slowest_seconds": float(max(times)),
            "same_top_10_50_500": mean[1:4].tolist(),
            "score_gap_top_10_50_500": gaps.tolist(),
        }
        print(
            f"{name:32}{np.median(times):7.3f}s{max(times):8.3f}s   "
            f"{mean[1]:11.0%}{mean[2]:6.0%}{mean[3]:6.0%}"
            f"   {gaps[0]:+12.2f}{gaps[1]:+8.2f}{gaps[2]:+8.2f}"
        )
    (args.work / "compare.json").write_text(json.dumps(table, indent=1))


# --- command line ------------------------------------------------------------


def load(args):
    torch.set_num_threads(1)
    graph = path_graph.PathGraph(args.graph)
    curies = graph.curies()
    return graph, graph.load_model(), curies, {c: i for i, c in enumerate(curies)}


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    steps = ap.add_subparsers(dest="step", required=True)

    def step(run):
        sub = steps.add_parser(run.__name__)
        sub.set_defaults(run=run)
        sub.add_argument("graph", type=Path, help="the path graph")
        sub.add_argument("work", type=Path, help="where the steps' files go")
        sub.add_argument("--threads", type=int, default=4)
        sub.add_argument("--seed", type=int, default=0)
        return sub

    def takes_pairs(sub, sample):
        sub.add_argument("--pairs", help="a file of tab-separated CURIEs")
        sub.add_argument("--sample", type=int, default=sample)
        sub.add_argument("--exclude", help="a file of pairs to leave out")
        sub.add_argument("--paths", type=int, default=12000)

    sub = step(collect)
    takes_pairs(sub, 400)
    sub.add_argument("--round", type=int, default=1)
    sub.add_argument("--round-paths", type=int, default=4000)
    sub.add_argument("--at-least", type=int, default=100)
    sub = step(train)
    sub.add_argument("--hidden", type=int, default=128)
    sub.add_argument("--steps", type=int, default=3000)
    sub.add_argument("--queries", type=int, default=8, help="a step")
    sub.add_argument("--batch", type=int, default=128, help="paths of each query")
    sub.add_argument("--lr", type=float, default=3e-3)
    sub.add_argument("--ranking", type=float, default=0.5, help="that loss's weight")
    sub.add_argument("--held-out", type=float, default=0.15)
    step(build)
    sub = step(compare)
    takes_pairs(sub, 30)
    sub.add_argument("--survivors", type=int, nargs="+", default=[1000, 2000])
    sub.add_argument("--repeats", type=int, default=1)
    args = ap.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    args.run(args)


if __name__ == "__main__":
    main()
