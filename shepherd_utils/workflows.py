"""Rewrites of the default ARAGORN/BTE workflows.

``fuse_overlay_score`` replaces ``aragorn.omnicorp`` immediately followed by
``aragorn.score`` with the single fused operation ``aragorn.overlay_score``
(workers/aragorn_overlay_score), which loads and saves the response once
instead of twice. The entry workers apply it to their default workflows when
``settings.aragorn_fuse_overlay_score`` is on.
"""

from typing import Any, Dict, List

FUSED_OVERLAY_SCORE = "aragorn.overlay_score"
_PAIR = ("aragorn.omnicorp", "aragorn.score")


def fuse_overlay_score(workflow: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """``workflow`` with each ``aragorn.omnicorp`` -> ``aragorn.score`` pair
    replaced by ``aragorn.overlay_score``. Neither operation takes parameters
    in the default workflows; a pair where either does is left as it is, so
    nothing a caller set is dropped."""
    fused: List[Dict[str, Any]] = []
    i = 0
    while i < len(workflow):
        op = workflow[i]
        nxt = workflow[i + 1] if i + 1 < len(workflow) else None
        if (
            nxt is not None
            and (op.get("id"), nxt.get("id")) == _PAIR
            and not op.get("parameters")
            and not nxt.get("parameters")
        ):
            fused.append({"id": FUSED_OVERLAY_SCORE})
            i += 2
            continue
        fused.append(op)
        i += 1
    return fused
