"""Summarize py-spy speedscope profiles: busy seconds per process, and the
functions with the most inclusive / self time (idle leaf frames dropped).

    python spy_report.py out/py-spy/*.speedscope.json [--top 25]
"""

import argparse
import collections
import json
from pathlib import Path

IDLE = {
    "select",
    "poll",
    "epoll_wait",
    "_run_once",
    "wait",
    "sleep",
    "acquire",
    "recv_into",
    "recv",
    "_recv",
    "accept",
    "_worker",
    "get",
    "read",
    "readinto",
    "_wait_for_tstate_lock",
    "join",
    "run_forever",
    "_watch",
    "main",
    "run",
    "_feed",
    "wait_result_broken_or_wakeup",
    "_recv_bytes",
}


def frame_name(f):
    file = (f.get("file") or "").replace("/home/user/shepherd/", "")
    if "site-packages/" in file:
        file = file.split("site-packages/")[1]
    return f"{f['name']} ({file}:{f.get('line', '')})"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("files", nargs="+", type=Path)
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--rate", type=float, default=50.0)
    args = ap.parse_args()
    for path in args.files:
        data = json.loads(path.read_text())
        frames = data["shared"]["frames"]
        names = [frame_name(f) for f in frames]
        incl = collections.Counter()
        selfc = collections.Counter()
        busy = 0
        for prof in data["profiles"]:
            for stack, w in zip(prof["samples"], prof["weights"]):
                if not stack:
                    continue
                leaf = frames[stack[-1]]["name"].rsplit(".", 1)[-1]
                if leaf in IDLE or leaf.startswith("_wait"):
                    continue
                busy += w
                selfc[names[stack[-1]]] += w
                for idx in set(stack):
                    incl[names[idx]] += w
        unit = 1.0  # speedscope weights are already seconds
        print(f"\n=== {path.name}: {busy * unit:.2f}s busy")
        print("  inclusive:")
        for n, c in incl.most_common(args.top):
            print(f"    {c * unit:7.2f}s  {n}")
        print("  self:")
        for n, c in selfc.most_common(args.top // 2):
            print(f"    {c * unit:7.2f}s  {n}")


if __name__ == "__main__":
    main()
