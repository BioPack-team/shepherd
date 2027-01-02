"""Where aragorn.omnicorp goes in a default workflow (PROTOTYPE).

By default it overlays every result and aragorn.score scores the edges it
added. With ``settings.omnicorp_score_first`` the scorer reads the literature
counts itself and aragorn.omnicorp runs last, over only the results that are
kept: the same scores and the same answer, without writing edges for results
that are then dropped.
"""

from typing import Any, Dict, List

from shepherd_utils.config import settings

OVERLAY = "aragorn.omnicorp"
SCORE = "aragorn.score"


def order_workflow(workflow: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """A default workflow, with the overlay moved last if it is to run last."""
    if not settings.omnicorp_score_first:
        return workflow
    overlay = [op for op in workflow if op["id"] == OVERLAY]
    return [op for op in workflow if op["id"] != OVERLAY] + overlay


def scores_before_overlay(workflow: List[Dict[str, Any]]) -> bool:
    """Whether aragorn.score, at the head of ``workflow``, has to count the
    literature itself because the overlay only comes later."""
    return settings.omnicorp_score_first and any(
        op.get("id") == OVERLAY for op in workflow
    )
