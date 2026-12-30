"""EXPERIMENT switches for the ARAX port (docs/ARAX_EXPERIMENTS.md).

``ARAX_EXPERIMENTS`` is a comma-separated list of names; none are on by
default. Each one is measured alone and together by
``benchmarks/arax/savings/run.py --experiments``.
"""

import os

NAMES = {
    "xcrg_compact": "xCRG on plain dicts (shepherd_utils/arax_xcrg_compact.py)",
    "xcrg_parallel": "with xcrg_compact: all of xCRG's lookups at once",
    "raw_message": "xCRG's finished answer isn't converted to ARAX objects",
    "fast_save": "the response is saved without a JSON round trip",
}

_enabled = frozenset(
    name for name in os.environ.get("ARAX_EXPERIMENTS", "").split(",") if name
)
if _enabled - NAMES.keys():
    raise ValueError(f"Unknown ARAX_EXPERIMENTS: {sorted(_enabled - NAMES.keys())}")


def on(name: str) -> bool:
    assert name in NAMES, name
    return name in _enabled
