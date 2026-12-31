"""Is everything this branch is meant to test really in use? (docs/STRESS_TEST.md)

    python scripts/stress_preflight.py

Asks the running containers, not the files here, and exits 1 if anything is
off. Standard library only.
"""

import json
import subprocess
import sys

MARK = "PREFLIGHT "

ARAX = """
import json, sqlite3, urllib.request
from shepherd_utils import arax_experiments, arax_xcrg_tf_store
from shepherd_utils.config import settings
out = {
    "internal": settings.arax_internal_default,
    "switches": sorted(arax_experiments._enabled),
    "all_switches": sorted(set(arax_experiments.NAMES) - {"fast_resultify"}),
    "normalizer": settings.arax_node_normalization,
    "kp_cache": settings.arax_kp_cache_enabled,
    "tf_file": arax_xcrg_tf_store.file_path(),
}
try:
    con, out["tf_graph"] = arax_xcrg_tf_store._open(
        out["tf_file"], arax_xcrg_tf_store.package_tfs()
    )
except arax_xcrg_tf_store.Unusable as e:
    out["tf_error"] = str(e)
query = {
    "message": {
        "query_graph": {
            "nodes": {"a": {"ids": ["CHEBI:45783"]}, "b": {"ids": ["NCBIGene:25"]}},
            "edges": {
                "e": {"subject": "a", "object": "b", "predicates": ["biolink:affects"]}
            },
        }
    },
    "submitter": "infores:arax",
}
request = urllib.request.Request(
    settings.sync_kg_retrieval_url,
    json.dumps(query).encode(),
    {"Content-Type": "application/json"},
)
try:
    with urllib.request.urlopen(request, timeout=120) as reply:
        out["graph"] = arax_xcrg_tf_store.graph_version(json.load(reply))
except Exception as e:
    out["graph_error"] = f"{type(e).__name__}: {e}"
print("PREFLIGHT " + json.dumps(out))
"""

PATHFINDER = """
import json
from shepherd_utils import arax_pathfinder_graph
from shepherd_utils.config import settings
out = {"dir": settings.arax_pathfinder_search_graph_dir}
try:
    graph = arax_pathfinder_graph.open_graph(out["dir"])
    if graph is not None:
        out["nodes"], out["graph"] = len(graph), graph.release
except Exception as e:
    out["error"] = str(e)
print("PREFLIGHT " + json.dumps(out))
"""

BTE = """
import json, os
found = [
    name
    for _, _, names in os.walk("templates")
    for name in names
    if "physically_interacts" in name
]
print("PREFLIGHT " + json.dumps({"removed": not found, "found": found}))
"""


def ask(service: str, code: str) -> dict:
    done = subprocess.run(
        ["docker", "compose", "exec", "-T", service, "python", "-"],
        input=code,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    for line in done.stdout.splitlines():
        if line.startswith(MARK):
            return json.loads(line[len(MARK) :])
    said = (done.stderr or done.stdout).strip().splitlines()
    return {"failed": said[-1] if said else f"exit code {done.returncode}"}


def verdicts(arax: dict, pathfinder: dict, bte: dict):
    """(is it right, what was checked, what was found), one per check."""
    if "failed" in arax:
        yield False, "arax_lookup answers", arax["failed"]
    else:
        yield arax["internal"], "ARAX runs in Shepherd", arax["internal"]
        off = sorted(set(arax["all_switches"]) - set(arax["switches"]))
        yield not off, "all ARAX switches are on", f"off: {off}" if off else "12 of 12"
        mode = arax["normalizer"]
        yield mode == "query_nodes", "Node Normalizer mode", mode
        yield not arax["kp_cache"], "ARAX's own cache is off", (
            "on: repeated queries will look faster than they are"
            if arax["kp_cache"]
            else "off"
        )
        path = arax["tf_file"]
        yield path.startswith("/tmp/"), "TF edge file is on local disk", path
        yield "tf_error" not in arax, "TF edge file can be used", arax.get(
            "tf_error", "yes"
        )
        served = arax.get("graph")
        yield bool(served), "Retriever names its graph", served or arax.get(
            "graph_error", "it did not"
        )
        if served and "tf_graph" in arax:
            built = arax["tf_graph"]
            yield built == served, "TF edge file is for that graph", built
    if "failed" in pathfinder:
        yield False, "arax_pathfinder answers", pathfinder["failed"]
    else:
        nodes = pathfinder.get("nodes")
        yield bool(nodes), "pathfinder has its search graph", (
            f"{nodes:,} nodes"
            if nodes
            else pathfinder.get("error", f"none in {pathfinder['dir']}")
        )
        if nodes and arax.get("graph"):
            built = pathfinder["graph"]
            yield built == arax["graph"], "search graph is for that graph", built
    if "failed" in bte:
        yield False, "bte_lookup answers", bte["failed"]
    else:
        yield bte["removed"], "BTE's two templates are gone", (
            "yes" if bte["removed"] else bte["found"]
        )


def main() -> int:
    wrong = 0
    answers = [
        ask(service, code)
        for service, code in (
            ("arax_lookup", ARAX),
            ("arax_pathfinder", PATHFINDER),
            ("bte_lookup", BTE),
        )
    ]
    for right, what, found in verdicts(*answers):
        wrong += not right
        print(f"{'ok   ' if right else 'WRONG'}  {what:<34} {found}")
    print("\nReady." if not wrong else f"\n{wrong} to fix before the test.")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
