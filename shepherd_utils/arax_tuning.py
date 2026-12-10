"""Switches for the parts of upstream ARAX's behaviour the port can run without.

Each switch names something ARAX does (or Python does for it) that costs time
on every query. ``True`` keeps it, as upstream has it; ``False`` turns it off.
Every query records, on its ``arax.query`` span, which way each switch was set
and what the behaviour cost when it was on:

- ``arax.tuning.<switch>``: whether it was on for this query
- ``arax.tuning.<switch>.cost_ms``: the time it took in this query (0 when it
  was off, or when it was on and did nothing -- a cached KP list, say)
- ``arax.tuning.<switch>.remaining_ms``: with the switch off, the time its
  replacement took (the catch-up collection after a query without the
  collector; xCRG's patched functions), 0 when there is none

So the saving of turning a switch off is the ``cost_ms`` of the queries that
ran with it on, less the ``remaining_ms`` of those that ran with it off. ``docs/ARAX_TUNING.md`` lists the switches, with what each
changes in the answer and what it has been measured to save.

A switch is ``parameters.arax_tuning.<switch>`` when the query sets it (a
boolean), else its setting. It is set for the duration of a query by the
``arax`` worker (``query_tuning``); outside a query it is the setting.

A pool child runs one query at a time, so the state here is per process.
"""

import contextlib
import gc
import time
from dataclasses import dataclass
from typing import Iterator, Optional

from shepherd_utils.config import settings
from shepherd_utils.trapi import query_parameters

PARAMETER = "arax_tuning"


@dataclass(frozen=True)
class Switch:
    name: str
    # The Settings field holding its default (env: the same name, upper-cased)
    setting: str
    # What is on when the switch is True
    keeps: str


SWITCHES = {
    switch.name: switch
    for switch in (
        Switch(
            "smartapi_kp_list",
            "arax_smartapi_kp_list",
            "Expand fetches the KPs SmartAPI lists, to show each of them as "
            "Skipped in the query plan",
        ),
        Switch(
            "gc_during_query",
            "arax_gc_during_query",
            "Python's cyclic garbage collector runs while the query does",
        ),
        Switch(
            "xcrg_unpatched",
            "arax_xcrg_unpatched",
            "xCRG (the catrax-xcrg package) runs as released: deep copies of "
            "the Retriever answers it only reads, and a full parse of an NGD "
            "adjacency list per candidate answer",
        ),
        Switch(
            "xcrg_ngd_reverse_lookup",
            "arax_xcrg_ngd_reverse_lookup",
            "xCRG looks for a pair's NGD in the second node's row when the "
            "first node's row doesn't have it (off: only one row is read, the "
            "pinned node's where it can be told)",
        ),
    )
}

_overrides: dict[str, bool] = {}
_costs: dict[str, float] = {}
_remaining: dict[str, float] = {}
# Switches this process can't turn off (a replacement that doesn't fit the
# installed package, say): they are on whatever the query or setting asks
_unavailable: set[str] = set()


def resolve(query: Optional[dict]) -> dict[str, bool]:
    """Every switch for this query: its parameter when a boolean, else the
    setting."""
    requested = query_parameters(query or {}).get(PARAMETER)
    if not isinstance(requested, dict):
        requested = {}
    return {
        name: (
            requested[name]
            if isinstance(requested.get(name), bool)
            else bool(getattr(settings, switch.setting))
        )
        for name, switch in SWITCHES.items()
    }


def enabled(name: str) -> bool:
    """Whether the upstream behaviour ``name`` is on right now."""
    if name in _unavailable:
        return True
    if name in _overrides:
        return _overrides[name]
    return bool(getattr(settings, SWITCHES[name].setting))


def add_cost(name: str, seconds: float) -> None:
    """Count time the behaviour ``name`` took in this query."""
    _costs[name] = _costs.get(name, 0.0) + seconds


@contextlib.contextmanager
def timed(name: str) -> Iterator[None]:
    """Count the block's time as the behaviour's cost."""
    started = time.perf_counter()
    try:
        yield
    finally:
        add_cost(name, time.perf_counter() - started)


def add_remaining(name: str, seconds: float) -> None:
    """Count time the replacement of the behaviour ``name`` took in this
    query, with the switch off."""
    _remaining[name] = _remaining.get(name, 0.0) + seconds


def mark_unavailable(name: str) -> None:
    """This process can't turn ``name`` off: it stays on, and is reported on."""
    _unavailable.add(name)


def costs_ms() -> dict[str, float]:
    """What each switch's behaviour has cost so far in this query."""
    return {name: _costs.get(name, 0.0) * 1000 for name in SWITCHES}


@contextlib.contextmanager
def query_tuning(query: Optional[dict]) -> Iterator[dict[str, bool]]:
    """Run one query with its switches, counting costs from zero."""
    _overrides.clear()
    _overrides.update(resolve(query))
    _costs.clear()
    _remaining.clear()
    try:
        yield dict(_overrides)
    finally:
        _overrides.clear()


def set_span_attributes(span, switches: dict[str, bool]) -> None:
    costs = costs_ms()
    for name, on in switches.items():
        span.set_attribute(f"arax.tuning.{name}", on or name in _unavailable)
        span.set_attribute(f"arax.tuning.{name}.cost_ms", costs[name])
        span.set_attribute(
            f"arax.tuning.{name}.remaining_ms", _remaining.get(name, 0.0) * 1000
        )


class GcMeter:
    """Times the cyclic garbage collector's passes while it is installed."""

    def __init__(self) -> None:
        self.collections = 0
        self.seconds = 0.0
        self._started: Optional[float] = None

    def _callback(self, phase: str, info: dict) -> None:
        if phase == "start":
            self._started = time.perf_counter()
        elif self._started is not None:
            self.seconds += time.perf_counter() - self._started
            self.collections += 1
            self._started = None

    def __enter__(self) -> "GcMeter":
        gc.callbacks.append(self._callback)
        return self

    def __exit__(self, *exc) -> None:
        with contextlib.suppress(ValueError):
            gc.callbacks.remove(self._callback)


@contextlib.contextmanager
def query_gc(own_process: bool) -> Iterator[dict]:
    """Run the query's work with the garbage collector as ``gc_during_query``
    says, and yield a dict that holds what it did once the block ends.

    On: the collector runs as usual, and its passes are timed (the switch's
    cost). Off: it is disabled for the block, so cyclic garbage waits for
    ``collect_deferred``; reference counting still frees everything else as it
    goes. It is only turned off in a process that runs one query at a time
    (``own_process``: a pool child), since the setting is process-wide.
    """
    on = enabled("gc_during_query") or not own_process
    stats = {"on": on, "collections": 0, "pause_ms": 0.0}
    was_enabled = gc.isenabled()
    if not on:
        gc.disable()
    try:
        with GcMeter() as meter:
            yield stats
    finally:
        if not on and was_enabled:
            gc.enable()
        stats["collections"] = meter.collections
        stats["pause_ms"] = meter.seconds * 1000
        if on:
            add_cost("gc_during_query", meter.seconds)


def collect_deferred() -> float:
    """Free the cyclic garbage a query left with the collector off. Returns
    the milliseconds it took.

    What survives is what the process keeps between queries (modules, ARAX's
    caches), so it is frozen: the next query's collection doesn't walk it
    again, which keeps this at a few milliseconds instead of ~100.
    """
    started = time.perf_counter()
    gc.collect()
    gc.freeze()
    return (time.perf_counter() - started) * 1000
