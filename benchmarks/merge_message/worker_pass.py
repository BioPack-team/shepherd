"""Time the real merge_message pool entrypoint against a Redis.

``python_merge.py`` times the merge's steps without Redis and stops before the
merged objects are freed. This runs ``merge_messages_by_ids`` itself, as a pool
child does, so it also covers the Redis round trips, the seal check and
freeing the decoded messages -- about 10% of a pass.

It EMPTIES the data database of the Redis it is pointed at, so give it a
throwaway one:

    redis-server --port 6399 --save '' --requirepass supersecretpassword &
    REDIS_HOST=127.0.0.1 REDIS_PORT=6399 python worker_pass.py out/real

Use the Python the images run (``shepherd_base/Dockerfile``): the cyclic GC
behaves differently between minor versions. On 3.13 every pass also pays for a
full collection when the entrypoint turns the GC back on; on 3.12 it doesn't.
"""

import argparse
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from python_merge import parse_schedule  # noqa: E402
from shepherd_utils import db  # noqa: E402
from shepherd_utils.config import settings  # noqa: E402
from workers.merge_message import worker  # noqa: E402

STEPS = {
    "get_message_sync": "load",
    "merge_pass": "merge",
    "save_response_sync": "save",
}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("workload", type=Path)
    ap.add_argument("--schedules", nargs="+", default=["all", "each"])
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()
    if settings.redis_host not in ("127.0.0.1", "localhost"):
        raise SystemExit(f"refusing to empty the Redis at {settings.redis_host}")

    spent = defaultdict(float)

    def timed(name, fn):
        def run(*a, **kw):
            t0 = time.perf_counter()
            try:
                return fn(*a, **kw)
            finally:
                spent[name] += time.perf_counter() - t0

        return run

    for attr, name in STEPS.items():
        setattr(worker, attr, timed(name, getattr(worker, attr)))

    names = sorted(p.name for p in args.workload.glob("cb_*.json.zst"))
    blobs = {n: (args.workload / n).read_bytes() for n in names}
    blobs["query"] = (args.workload / "query.json.zst").read_bytes()
    blobs["response"] = (args.workload / "response.json.zst").read_bytes()
    client = db._get_sync_data_db()

    print(f"Python {sys.version.split()[0]}, median of {args.repeat}, ms")
    print(f"{'schedule':<16}{'load':>8}{'merge':>8}{'save':>8}{'free':>8}{'total':>8}")
    for spec in args.schedules:
        runs = []
        for _ in range(args.repeat):
            client.flushdb()
            for key, blob in blobs.items():
                client.set(key, blob)
            spent.clear()
            left = names
            t0 = time.perf_counter()
            for size in parse_schedule(spec, len(names)):
                batch, left = left[:size], left[size:]
                merged, _ = worker.merge_messages_by_ids(
                    "aragorn", "query", "response", batch
                )
                assert merged == batch
            total = time.perf_counter() - t0
            free = total - sum(spent.values())
            runs.append((*(spent[s] for s in STEPS.values()), free, total))
        medians = [statistics.median(col) * 1e3 for col in zip(*runs)]
        print(f"{spec:<16}" + "".join(f"{m:8.0f}" for m in medians))


if __name__ == "__main__":
    main()
