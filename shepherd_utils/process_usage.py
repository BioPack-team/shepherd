"""What a stretch of work cost this process, and what it was kept waiting for.

A span's duration says how long a query took, not why. Two snapshots around
it tell computing apart from waiting:

- ``cpu_ms``: CPU time this process used (all its threads). Close to the
  wall time, the query was computing; well under it, the process was waiting
  -- for a core, for the disk, for memory, or on the network.
- ``involuntary_switches``: times the kernel took the CPU away (other work
  wanted the core); ``voluntary_switches``: times the process gave it up
  (blocking I/O, sleeping).
- ``major_faults``: pages it had to read back from disk (memory pressure, or
  a file not in the page cache); ``block_reads``: 512-byte blocks read from
  disk.
- ``max_rss_mb``: the process's peak resident memory so far.

And for the container (cgroup v2, where the files exist):

- ``cgroup.throttled_ms`` / ``cgroup.throttled_periods``: time the container's
  processes were stopped for having used up its CPU limit.
- ``cgroup.cpu_stalled_ms``, ``cgroup.io_stalled_ms``,
  ``cgroup.memory_stalled_ms``: time at least one of the container's
  processes was stalled waiting for a core, for I/O, or for memory (pressure
  stall information, "some").
- ``cgroup.memory_mb`` / ``cgroup.memory_limit_mb``: the container's memory
  use at the end, and its limit when it has one.

The container counters cover every process in it, so with several queries
running they are shared: they say what the container went through while
this query ran.
"""

import os
import resource
import time

CGROUP = "/sys/fs/cgroup"


def _read(path: str) -> str:
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def _keyed(text: str) -> dict[str, int]:
    """``key value`` lines, as in cpu.stat."""
    out = {}
    for line in text.splitlines():
        key, _, value = line.partition(" ")
        if value.strip().isdigit():
            out[key] = int(value)
    return out


def _stalled_usec(text: str) -> int | None:
    """The ``some`` line's ``total=`` of a pressure file, in microseconds."""
    for line in text.splitlines():
        if line.startswith("some "):
            for field in line.split():
                if field.startswith("total=") and field[6:].isdigit():
                    return int(field[6:])
    return None


def snapshot(cgroup: str = CGROUP) -> dict:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    cpu_stat = _keyed(_read(os.path.join(cgroup, "cpu.stat")))
    return {
        "wall": time.perf_counter(),
        "cpu": time.process_time(),
        "involuntary_switches": usage.ru_nivcsw,
        "voluntary_switches": usage.ru_nvcsw,
        "major_faults": usage.ru_majflt,
        "block_reads": usage.ru_inblock,
        "throttled_usec": cpu_stat.get("throttled_usec"),
        "throttled_periods": cpu_stat.get("nr_throttled"),
        "cpu_stalled_usec": _stalled_usec(_read(os.path.join(cgroup, "cpu.pressure"))),
        "io_stalled_usec": _stalled_usec(_read(os.path.join(cgroup, "io.pressure"))),
        "memory_stalled_usec": _stalled_usec(
            _read(os.path.join(cgroup, "memory.pressure"))
        ),
    }


def since(before: dict, cgroup: str = CGROUP) -> dict[str, float]:
    """What happened since ``before`` (a ``snapshot``), as span attributes
    without their prefix. A counter the system doesn't offer is left out."""
    after = snapshot(cgroup)
    wall = after["wall"] - before["wall"]
    cpu = after["cpu"] - before["cpu"]
    out: dict[str, float] = {
        "wall_ms": wall * 1000,
        "cpu_ms": cpu * 1000,
        "cpu_share": cpu / wall if wall > 0 else 0.0,
        "max_rss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
    }
    for key in (
        "involuntary_switches",
        "voluntary_switches",
        "major_faults",
        "block_reads",
    ):
        out[key] = after[key] - before[key]
    for key, name, scale in (
        ("throttled_usec", "cgroup.throttled_ms", 1000),
        ("throttled_periods", "cgroup.throttled_periods", 1),
        ("cpu_stalled_usec", "cgroup.cpu_stalled_ms", 1000),
        ("io_stalled_usec", "cgroup.io_stalled_ms", 1000),
        ("memory_stalled_usec", "cgroup.memory_stalled_ms", 1000),
    ):
        if after[key] is not None and before[key] is not None:
            out[name] = (after[key] - before[key]) / scale
    current = _read(os.path.join(cgroup, "memory.current")).strip()
    if current.isdigit():
        out["cgroup.memory_mb"] = int(current) / 2**20
    limit = _read(os.path.join(cgroup, "memory.max")).strip()
    if limit.isdigit():
        out["cgroup.memory_limit_mb"] = int(limit) / 2**20
    return out
