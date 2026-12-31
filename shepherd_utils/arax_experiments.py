"""EXPERIMENT switches for the ARAX port (docs/ARAX_EXPERIMENTS.md).

``ARAX_EXPERIMENTS`` is a comma-separated list of names; none are on by
default. Each one is measured alone and together by
``benchmarks/arax/savings/run.py --experiments``.
"""

import os

NAMES = {
    "xcrg_compact": "xCRG on plain dicts (shepherd_utils/arax_xcrg_compact.py)",
    "xcrg_parallel": "with xcrg_compact: all of xCRG's lookups at once",
    "xcrg_tf_store": "xCRG with its fixed TF edges on disk (arax_xcrg_tf_store.py)",
    "raw_message": "xCRG's finished answer isn't converted to ARAX objects",
    "lite_models": "ARAX's models share one schema (shepherd_utils/arax_lite_models.py)",
    "lazy_attributes": "with lite_models: edges keep their attributes as dicts",
    "shared_normalizer": "one Node Normalizer cache per query (arax_fast_steps.py)",
    "filter_once": "general concepts: each node is checked once, not per edge",
    "fast_resultify": "Resultify copies its result graphs without deepcopy",
    "fast_pairs": "NGD's own Resultify run stops at the results, which is all it reads",
    "fast_ngd": "NGD parses its neighbor lists with orjson, PMID sets on demand",
    "fast_ranker": "two-node results are scored without networkx (arax_fast_steps.py)",
    "fast_save": "the response is saved without a JSON round trip",
}

#: The file ``xcrg_tf_store`` reads, instead of ARAX's own (``arax_dbs_dir``)
TF_STORE = os.environ.get("ARAX_XCRG_TF_STORE", "")

_enabled = frozenset(
    name for name in os.environ.get("ARAX_EXPERIMENTS", "").split(",") if name
)
if _enabled - NAMES.keys():
    raise ValueError(f"Unknown ARAX_EXPERIMENTS: {sorted(_enabled - NAMES.keys())}")


def on(name: str) -> bool:
    assert name in NAMES, name
    return name in _enabled
