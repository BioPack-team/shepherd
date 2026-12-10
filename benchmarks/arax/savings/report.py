"""The report from a benchmark's results (``run.py``), as Markdown.

    python report.py results/ > report.md
    python report.py results/ --csv runs.csv      # also every run as a row

Times are the median of a variant's runs. A saving is the baseline's median
less the variant's; one smaller than the spread of the baseline's own runs
or of the variant's is marked ``~`` (not distinguishable from run-to-run
variation).
"""

import argparse
import collections
import csv
import glob
import gzip
import json
import os
import statistics
import sys
import urllib.parse

BASELINE = "baseline"
ALL = "all"
SIZE_ORDER = {"small": 0, "medium": 1, "large": 2}
SCORE_TOLERANCE = 1e-9


def load(directory: str):
    """(meta, {query: {variant: [run, ...]}}), warm-ups and failed runs left
    out."""
    with open(os.path.join(directory, "meta.json")) as f:
        meta = json.load(f)
    names = {name.replace("/", "-"): name for name in meta["queries"]}
    runs: dict = collections.defaultdict(lambda: collections.defaultdict(list))
    skipped: collections.Counter = collections.Counter()
    meta["skipped_cached_runs"] = skipped
    for path in sorted(glob.glob(os.path.join(directory, "runs", "*.json.gz"))):
        if path.endswith(".answer.json.gz"):
            continue
        query, variant, repeat = os.path.basename(path)[: -len(".json.gz")].split("__")
        if not repeat.isdigit() or query not in names:  # warm-ups, profiled runs
            continue
        with gzip.open(path, "rt") as f:
            run = json.load(f)
        if run.get("error") or not run.get("usage"):
            continue
        tape = run.get("tape")
        if tape and not (tape["hits"] or tape["misses"]) and not meta.get("arax_cache"):
            # It never asked Retriever: ARAX answered from its own cache, so
            # the run did not do the work (results made before run.py
            # bypassed that cache)
            skipped[names[query]] += 1
            continue
        runs[names[query]][variant].append(run)
    return meta, runs


# --- answers


def compare(base: dict, other: dict) -> dict:
    """How ``other``'s answer differs from ``base``'s (the answer summaries
    of two runs). ``same`` is whether nothing compared differs."""
    if base["message_sha"] == other["message_sha"]:
        return {"same": True, "text": "identical"}
    notes = []
    if base["status"] != other["status"]:
        notes.append(f"status {other['status']} (baseline {base['status']})")
    base_scores, other_scores = dict(base["results"]), dict(other["results"])
    lost = len(base_scores.keys() - other_scores.keys())
    gained = len(other_scores.keys() - base_scores.keys())
    if lost or gained:
        notes.append(f"results −{lost} +{gained} of {len(base_scores)}")
    differences = [
        abs((base_scores[key] or 0) - (other_scores[key] or 0))
        for key in base_scores.keys() & other_scores.keys()
    ]
    changed = [d for d in differences if d > SCORE_TOLERANCE]
    if changed:
        notes.append(f"{len(changed)} scores differ, by up to {max(changed):.3g}")
    elif not (lost or gained) and [k for k, _ in base["results"]] != [
        k for k, _ in other["results"]
    ]:
        notes.append("results in another order")
    for label, key in (("KG nodes", "kg_nodes"), ("KG edges", "kg_edges")):
        before = collections.Counter(base[key])
        after = collections.Counter(other[key])
        minus = sum((before - after).values())
        plus = sum((after - before).values())
        if minus or plus:
            notes.append(f"{label} −{minus} +{plus} of {len(base[key])}")
    if base["auxiliary_graphs"] != other["auxiliary_graphs"]:
        notes.append(
            f"auxiliary graphs {other['auxiliary_graphs']} "
            f"(baseline {base['auxiliary_graphs']})"
        )
    if not notes:
        # Same results, scores and graph; something else in the message
        # (an attribute, a log-derived field) is not the same
        return {"same": True, "text": "same results, scores and graph"}
    return {"same": False, "text": "; ".join(notes)}


def answer_check(runs: dict, variant: str) -> dict | None:
    """The variant's answer against the baseline's. A difference the
    baseline also has between its own runs is not the variant's."""
    if not runs.get(BASELINE) or not runs.get(variant):
        return None
    base = runs[BASELINE][0]["answer"]
    result = compare(base, runs[variant][0]["answer"])
    if not result["same"]:
        own = [compare(base, run["answer"]) for run in runs[BASELINE][1:]]
        if any(not c["same"] for c in own):
            result["text"] += " (the baseline's own runs differ too)"
    return result


# --- times


def median(runs: list, key: str) -> float:
    return statistics.median(run["usage"][key] for run in runs)


def spread(runs: list, key: str) -> float:
    values = [run["usage"][key] for run in runs]
    return max(values) - min(values)


def root_attributes(run: dict) -> dict:
    for span in run["spans"]:
        if span["depth"] == 0:
            return span.get("attributes") or {}
    return {}


def http_seconds(run: dict) -> dict[str, float]:
    """Seconds during which at least one request to each host was open."""
    intervals = collections.defaultdict(list)
    for span in run["spans"]:
        if span.get("url"):
            host = urllib.parse.urlsplit(span["url"]).netloc or span["url"]
            if host == run.get("retriever_host"):
                host = "Retriever (replayed)"
            intervals[host].append((span["start_ms"], span["start_ms"] + span["ms"]))
    out = {}
    for host, spans in intervals.items():
        total, end = 0.0, float("-inf")
        for start, stop in sorted(spans):
            if stop > end:
                total += stop - max(start, end)
                end = stop
        out[host] = total / 1000
    return out


def typical(runs: list) -> dict:
    """The run whose wall time is the median one."""
    ordered = sorted(runs, key=lambda run: run["usage"]["wall_ms"])
    return ordered[(len(ordered) - 1) // 2]


def step_label(run: dict, span: dict) -> str:
    """A span's name; an HTTP request's is the host it went to."""
    if span.get("url"):
        host = urllib.parse.urlsplit(span["url"]).netloc or span["url"]
        if host == run.get("retriever_host"):
            host = "Retriever (replayed)"
        return f"{span['name']} {host}"
    return span["name"]


def step_tree(run: dict) -> dict[tuple, dict]:
    """Every step of the query by its path of names from the query down:
    {path: {ms, cpu_ms, n}}, spans of the same name under the same parent
    added up. Steps that ran at the same time add up to more than their
    parent."""
    spans = run["spans"]
    paths: list[tuple] = []
    tree: dict[tuple, dict] = {}
    for span in spans:
        parent = span.get("parent")
        if parent is None:
            paths.append(())
            continue
        path = paths[parent] + (step_label(run, span),)
        paths.append(path)
        entry = tree.setdefault(path, {"ms": 0.0, "cpu_ms": 0.0, "n": 0})
        entry["ms"] += span["ms"]
        entry["cpu_ms"] += span.get("cpu_ms", 0.0)
        entry["n"] += 1
    return tree


def tree_rows(by_column: dict[str, dict], wall_ms: float, depth: int = 4) -> list[list]:
    """The step trees of several runs side by side, biggest first at each
    level; steps under 1% of the first run's wall time are left out."""
    columns = list(by_column)
    first = by_column[columns[0]]
    floor = max(wall_ms * 0.01, 20.0)
    paths = {p for tree in by_column.values() for p in tree if len(p) <= depth}

    def size(path):
        return max(tree.get(path, {}).get("ms", 0.0) for tree in by_column.values())

    rows = []

    def walk(prefix: tuple):
        children = [p for p in paths if p[:-1] == prefix and size(p) >= floor]
        for path in sorted(children, key=lambda p: -first.get(p, {}).get("ms", 0.0)):
            calls = first.get(path, {}).get("n", 0)
            label = "· " * (len(path) - 1) + path[-1]
            if calls > 1:
                label += f" ×{calls}"
            row = [label]
            for column in columns:
                entry = by_column[column].get(path)
                row += (
                    [f"{entry['ms'] / 1000:.1f}", f"{entry['cpu_ms'] / 1000:.1f}"]
                    if entry
                    else ["—", "—"]
                )
            rows.append(row)
            walk(path)

    walk(())
    return rows


def xcrg_rows(by_column: dict[str, dict]) -> list[list]:
    """xCRG's replaced functions (calls, seconds) from the query span's
    attributes, per run."""
    labels = sorted(
        {
            key[len("arax.xcrg.") : -len(".ms")]
            for run in by_column.values()
            for key in root_attributes(run)
            if key.startswith("arax.xcrg.")
            and key.endswith(".ms")
            and not key.startswith("arax.xcrg.ngd.")
        }
    )
    rows = []
    for label in labels:
        row = [label]
        for run in by_column.values():
            attributes = root_attributes(run)
            ms = attributes.get(f"arax.xcrg.{label}.ms")
            calls = attributes.get(f"arax.xcrg.{label}.calls")
            row += [f"{calls:.0f}" if calls is not None else "—"]
            row += [f"{ms / 1000:.1f}" if ms is not None else "—"]
        rows.append(row)
    return rows


def where_rows(runs: dict, limit: int = 9) -> list[list]:
    """Per query, the baseline's wall time split over the query's steps
    (the biggest steps over all queries get a column each)."""
    trees = {
        name: step_tree(typical(by_variant[BASELINE]))
        for name, by_variant in runs.items()
        if by_variant.get(BASELINE)
    }
    totals: dict = collections.defaultdict(float)
    for tree in trees.values():
        for path, entry in tree.items():
            if len(path) == 1:
                totals[path[0]] += entry["ms"]
    steps = sorted(totals, key=lambda s: -totals[s])[:limit]
    header = ["Query", "Wall (s)", "CPU (s)"] + steps
    header += ["Everything else", "Waiting on Retriever", "GC pauses"]
    rows = [header]
    for name in sorted(trees, key=query_order):
        run = typical(runs[name][BASELINE])
        wall = run["usage"]["wall_ms"]

        def cell(ms: float) -> str:
            return f"{ms / 1000:.1f} ({100 * ms / wall:.0f}%)" if wall else "—"

        row = [name, seconds(wall), seconds(run["usage"]["cpu_ms"])]
        shown = 0.0
        for step in steps:
            ms = trees[name].get((step,), {}).get("ms", 0.0)
            shown += ms
            row.append(cell(ms))
        row.append(cell(max(0.0, wall - shown)))
        waits = http_seconds(run)
        row.append(cell(waits.get("Retriever (replayed)", 0.0) * 1000))
        row.append(cell(root_attributes(run).get("arax.gc.pause_ms", 0.0)))
        rows.append(row)
    return rows


def seconds(ms: float) -> str:
    return f"{ms / 1000:.1f}"


def saving(base: list, runs: list, key: str) -> str:
    """'3.2 (15%)', with ~ when within the baseline's own spread."""
    before, after = median(base, key), median(runs, key)
    saved = before - after
    noise = "~" if abs(saved) <= max(spread(base, key), spread(runs, key)) else ""
    percent = f"{100 * saved / before:.0f}%" if before else "—"
    return f"{noise}{saved / 1000:.1f} ({percent})"


def table(header: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return "\n".join(lines)


def query_order(name: str):
    query_type, _, size = name.partition("/")
    return (query_type, SIZE_ORDER.get(size, 9), size)


# --- the report


def summary_rows(runs: dict) -> list[list]:
    rows = []
    for name in sorted(runs, key=query_order):
        base, tuned = runs[name].get(BASELINE), runs[name].get(ALL)
        if not base:
            continue
        answer = base[0]["answer"]
        row = [
            name,
            len(answer["results"]),
            len(answer["kg_edges"]),
            seconds(median(base, "wall_ms")),
            seconds(median(base, "cpu_ms")),
            f"{median(base, 'max_rss_mb'):.0f}",
        ]
        if tuned:
            check = answer_check(runs[name], ALL)
            row += [
                seconds(median(tuned, "wall_ms")),
                seconds(median(tuned, "cpu_ms")),
                f"{median(tuned, 'max_rss_mb'):.0f}",
                saving(base, tuned, "wall_ms"),
                saving(base, tuned, "cpu_ms"),
                check["text"],
            ]
        else:
            row += ["—"] * 6
        rows.append(row)
    return rows


def change_rows(meta: dict, runs: dict) -> list[list]:
    """Per variant: the time it saves over all queries of each size, and how
    many answers it leaves the same."""
    rows = []
    sizes = sorted(
        {n.partition("/")[2] for n in runs}, key=lambda s: SIZE_ORDER.get(s, 9)
    )
    for variant in meta["variants"]:
        if variant == BASELINE:
            continue
        row = [f"`{variant}`"]
        same = total = 0
        for key in ("wall_ms", "cpu_ms"):
            for size in sizes:
                before = after = 0.0
                for name, by_variant in runs.items():
                    if name.partition("/")[2] != size:
                        continue
                    if by_variant.get(BASELINE) and by_variant.get(variant):
                        before += median(by_variant[BASELINE], key)
                        after += median(by_variant[variant], key)
                if before:
                    row.append(
                        f"{(before - after) / 1000:.1f} ({100 * (before - after) / before:.0f}%)"
                    )
                else:
                    row.append("—")
        for by_variant in runs.values():
            check = answer_check(by_variant, variant)
            if check:
                total += 1
                same += check["same"]
        row.append(f"{same} of {total}" if total else "—")
        rows.append(row)
    header = ["Change"]
    header += [f"Wall saved, {size} (s)" for size in sizes]
    header += [f"CPU saved, {size} (s)" for size in sizes]
    header.append("Answers unchanged")
    return [header] + rows


def detail(meta: dict, name: str, by_variant: dict) -> str:
    base = by_variant[BASELINE]
    uses_xcrg = any(key.startswith("arax.xcrg.") for key in root_attributes(base[0]))
    rows = []
    for variant in meta["variants"]:
        runs = by_variant.get(variant)
        if not runs:
            continue
        row = [
            f"`{variant}`",
            len(runs),
            seconds(median(runs, "wall_ms")),
            seconds(median(runs, "cpu_ms")),
            f"{median(runs, 'max_rss_mb'):.0f}",
        ]
        if variant == BASELINE:
            row += [
                f"spread {spread(base, 'wall_ms') / 1000:.1f}",
                f"spread {spread(base, 'cpu_ms') / 1000:.1f}",
                "",
            ]
        else:
            check = answer_check(by_variant, variant)["text"]
            if variant.startswith("xcrg_") and not uses_xcrg:
                check += " (xCRG is not part of this query)"
            row += [saving(base, runs, "wall_ms"), saving(base, runs, "cpu_ms"), check]
        rows.append(row)
    header = ["Variant", "Runs", "Wall (s)", "CPU (s)", "Peak memory (MB)"]
    header += ["Wall saved (s)", "CPU saved (s)", "Answer against the baseline"]
    out = [f"### {name}", "", table(header, rows)]

    # The switches' own counters in the baseline: a second measurement
    attributes = root_attributes(base[0])
    counted = [
        [f"`{switch}`", f"{attributes[f'arax.tuning.{switch}.cost_ms'] / 1000:.1f}"]
        for switch in meta["switches"]
        if attributes.get(f"arax.tuning.{switch}.cost_ms")
    ]
    if counted:
        out += [
            "",
            "Time the baseline run itself counted inside what each switch "
            "turns off (a second measurement, from the code's own timers):",
            "",
            table(["Switch", "Counted in the baseline (s)"], counted),
        ]

    columns = [v for v in (BASELINE, ALL) if by_variant.get(v)]
    shown = {v: typical(by_variant[v]) for v in columns}
    header = ["Step"]
    for v in columns:
        header += [f"`{v}` wall (s)", f"`{v}` CPU (s)"]
    out += [
        "",
        "Where the time went, step by step (the run with the median wall "
        "time). Indented steps are inside the one above; ×N is how many "
        "times a step ran, added up. CPU is the whole process's while the "
        "step was open; wall well above CPU is waiting. Steps under 1% of "
        "the query are left out.",
        "",
        table(
            header,
            tree_rows(
                {v: step_tree(run) for v, run in shown.items()},
                shown[BASELINE]["usage"]["wall_ms"],
            ),
        ),
    ]
    functions = xcrg_rows(shown)
    if functions:
        header = ["xCRG function"]
        for v in columns:
            header += [f"`{v}` calls", f"`{v}` (s)"]
        out += [
            "",
            "Inside xCRG, the functions the patches replace (the package's "
            "own in the baseline):",
            "",
            table(header, functions),
        ]
    waits = {v: http_seconds(run) for v, run in shown.items()}
    hosts = sorted({h for w in waits.values() for h in w})
    if hosts:
        out += [
            "",
            "Time with at least one request open to each host:",
            "",
            table(
                ["Host"] + [f"`{v}` (s)" for v in columns],
                [[h] + [f"{waits[v].get(h, 0):.1f}" for v in columns] for h in hosts],
            ),
        ]
    return "\n".join(out)


def render(meta: dict, runs: dict) -> str:
    environment = meta["environment"]
    where = where_rows(runs)
    out = ["# ARAX in Shepherd: what each tuning change saves", ""]
    out += [
        f"Measured {environment['date']} at commit `{environment['commit']}` "
        f"on {environment['cpus']} CPUs (Python {environment['python']}, "
        f"catrax-xcrg {environment['catrax_xcrg']}).",
        "",
        "## How it was measured",
        "",
        "- Each query ran alone, one run per process, in a process set up as "
        "the `arax` worker's prewarmed pool children are. The clock covers "
        "what the worker does for a query except reading it from and writing "
        "it to the database.",
        "- **Baseline**: the ARAX port in Shepherd with every tuning switch "
        "on (upstream ARAX's behaviour) and the Node Normalizer on. It is not "
        "a measurement of the ARAX service itself.",
        "- Every other variant changes one thing; `all` changes everything "
        "(Node Normalizer in `query_nodes` mode), and "
        "`all+node_normalization=off` also stops asking the Node Normalizer "
        "anything.",
    ]
    if meta["retriever_answers"] == "taped":
        out.append(
            "- Retriever's answers were recorded once per query and replayed "
            f"to every run (wait before each answer: {meta['retriever_latency']}), "
            "so variants differ only in what they switch. Other services "
            "(the Node Normalizer, SmartAPI) were called live."
        )
    else:
        out.append("- Every run called Retriever live, so times vary with it.")
    if sum(meta.get("skipped_cached_runs", {}).values()):
        out.append(
            f"- **{sum(meta['skipped_cached_runs'].values())} runs are left out**: "
            "they made no request to Retriever, so ARAX answered them from "
            "its cache without doing the work."
        )
    out += [
        f"- Times are the median of up to {meta['repeats']} runs after one "
        "discarded warm-up. `~` marks a saving no larger than the spread of "
        "the baseline's or the variant's own runs: not distinguishable "
        "from run-to-run variation.",
        "- Savings overlap: the per-change savings do not add up to `all`.",
        "- ARAX's own cache of earlier Retriever and xCRG answers was "
        + ("used." if meta.get("arax_cache") else "bypassed in every run."),
        "- The answer check compares results (node bindings), scores, and "
        "the knowledge graph's nodes and edges with the baseline's, "
        "timestamps aside.",
        "",
        "## Summary",
        "",
        table(
            [
                "Query",
                "Results",
                "KG edges",
                "Baseline wall (s)",
                "Baseline CPU (s)",
                "Baseline memory (MB)",
                "All wall (s)",
                "All CPU (s)",
                "All memory (MB)",
                "Wall saved (s)",
                "CPU saved (s)",
                "Answer",
            ],
            summary_rows(runs),
        ),
        "",
        "## Where the time goes",
        "",
        "The baseline, per query: its wall time split over the query's "
        "steps, then two things that are inside those steps (the wait on "
        "Retriever and the garbage collector's pauses). Each query's "
        "section below breaks the steps down further.",
        "",
        table(where[0], where[1:]),
        "",
        "## What each change saves",
        "",
        "Summed over the queries of each size.",
        "",
    ]
    changes = change_rows(meta, runs)
    out += [table(changes[0], changes[1:]), "", "What each switch keeps when on:", ""]
    out += [f"- `{name}`: {keeps}." for name, keeps in meta["switches"].items()]
    out += [
        "- `node_normalization`: `on` asks the Node Normalizer for every "
        "CURIE; `query_nodes` only for the query's own nodes; `off` for none.",
        "",
        "## Each query",
        "",
    ]
    for name in sorted(runs, key=query_order):
        if runs[name].get(BASELINE):
            out += [detail(meta, name, runs[name]), ""]
    return "\n".join(out)


def write_csv(path: str, runs: dict) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["query", "variant", "run", "wall_s", "cpu_s", "max_rss_mb", "results"]
            + ["kg_edges", "status", "new_retriever_requests"]
        )
        for name in sorted(runs, key=query_order):
            for variant, variant_runs in runs[name].items():
                for index, run in enumerate(variant_runs):
                    usage, answer = run["usage"], run["answer"]
                    writer.writerow(
                        [
                            name,
                            variant,
                            index + 1,
                            round(usage["wall_ms"] / 1000, 3),
                            round(usage["cpu_ms"] / 1000, 3),
                            round(usage["max_rss_mb"]),
                            len(answer["results"]),
                            len(answer["kg_edges"]),
                            answer["status"],
                            (run.get("tape") or {}).get("misses", ""),
                        ]
                    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("results")
    parser.add_argument("--csv")
    args = parser.parse_args()
    meta, runs = load(args.results)
    if args.csv:
        write_csv(args.csv, runs)
    sys.stdout.write(render(meta, runs) + "\n")
