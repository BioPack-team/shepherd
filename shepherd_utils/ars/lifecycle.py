"""Parent-completion orchestration.

The Shepherd equivalent of the upstream post_save signal's completion block
(signals.py message_post_save): called by every code path that moves a child
message into a terminal status. Evaluates the ported counting rules and
applies the transitions, notifications, and empty-merge synthesis.
"""

import asyncio
import copy
import logging
from typing import Any, Dict

import shepherd_utils.db as shepherd_db
from shepherd_utils.broker import add_task
from shepherd_utils.config import settings
from shepherd_utils.trapi import finalize_response

from . import aras
from . import cache
from . import db as ars_db
from . import payload_store
from .completion import evaluate_completion
from .notify import merged_counts, notify_subscribers

logger = logging.getLogger(__name__)

MERGE_AGENT_NAME = aras.MERGE_AGENT


def empty_merged_response(query: Any) -> Dict[str, Any]:
    """The merged message a query with no results completes with.

    Upstream (signals.py lines 82-104) re-saved the parent's data -- the
    submitted QUERY -- with results / knowledge graph / auxiliary graphs
    emptied, so the "response" still carried the query's top-level members
    (``workflow``, ``submitter``, ``parameters`` as a query parameter ...)
    and an ``auxiliary_graphs: {}`` TRAPI 2.0 forbids. This builds a TRAPI
    2.0 Response instead: the query's query graph, an empty knowledge graph,
    ``results: []``, the version stamps, and the query's ``parameters``
    echoed back as 2.0 requires (``finalize_response``).
    """
    if not isinstance(query, dict):
        query = {}
    query_message = query.get("message")
    if not isinstance(query_message, dict):
        query_message = {}
    message: Dict[str, Any] = {}
    query_graph = query_message.get("query_graph")
    if isinstance(query_graph, dict) and query_graph:
        message["query_graph"] = copy.deepcopy(query_graph)
    message["knowledge_graph"] = {"nodes": {}, "edges": {}}
    message["results"] = []
    return dict(finalize_response({"message": message}, query))


def _child_record(child: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "status": child["status"],
        "code": child["code"],
        "agent_name": child["agent_name"],
        "result_count": child.get("result_count"),
    }


async def discard_merged_version(merged_pk, task_logger: logging.Logger) -> None:
    """Drop a merged message no parent points at: an empty one built by a
    caller that lost the claim, or one whose fold was interrupted."""
    try:
        await ars_db.delete_message(merged_pk)
    except Exception as e:
        # so its payload stays too: Postgres also refuses when the parent has
        # come to point at the version after all
        task_logger.warning(f"Could not delete orphan merge {merged_pk}: {e}")
        return
    try:
        await shepherd_db.data_db_client.delete(str(merged_pk))
    except Exception:
        pass
    if ars_db.lean():
        # the fold's pool child may have written it a durable copy, which
        # retention finds by its row
        try:
            await asyncio.to_thread(payload_store.delete, merged_pk)
        except Exception as e:
            task_logger.warning(f"Could not delete the copy of {merged_pk}: {e}")


async def fail_parent(parent_pk, task_logger: logging.Logger) -> bool:
    """End a parent nothing will ever move again: E/500.

    Parents are exempt from the watchdog, so a parent whose fanout never
    happened (submit could not store its query or queue the fanout; the
    fanout failed before creating a child) would otherwise stay Running
    forever -- and, as a cache leader, hold every identical submit WAITING
    on it. It gets what any errored parent gets: the ars_error notification,
    its subscriptions cleared, its pending cache entry dropped. Only the
    caller that actually flips it does this; False when it was already
    terminal (or gone). Never raises.
    """
    try:
        claimed = await ars_db.claim_terminal_transition(parent_pk, "E", 500)
        if claimed is None:
            return False
        await notify_subscribers(claimed, None, task_logger)
        await ars_db.clear_subscriptions(parent_pk)
        await cache.on_parent_failed(claimed, task_logger)
        return True
    except Exception as e:
        task_logger.error(f"Could not fail parent {parent_pk}: {e}")
        return False


async def check_parent_completion(
    parent_pk, task_logger: logging.Logger, settled: bool = False
) -> None:
    """Evaluate and apply the upstream parent-completion transitions.

    Called from the server's callback handler and from four workers, so two
    children going terminal at once can bring two callers here with the same
    complete decision. The parent's flip to 'D' is therefore claimed with a
    conditional UPDATE (``claim_terminal_transition``) before any of the
    completion work runs: exactly one caller proceeds, and the losers return
    without re-notifying subscribers or synthesizing a second merged message.

    ``settled`` is the watchdog's word that no merge is outstanding: every
    child being terminal is then enough. The counts are how upstream infers
    that nothing is outstanding, and they can be left disagreeing for good by
    a merge that was lost or done twice; such a run completes with whatever
    was merged, and is not published to the response cache.
    """
    parent = await ars_db.get_message_row(parent_pk)
    if parent is None:
        task_logger.warning(f"Completion check: parent {parent_pk} not found")
        return
    if parent["status"] == "D":
        return
    children = await ars_db.get_children(parent_pk)
    decision = evaluate_completion([_child_record(c) for c in children])
    task_logger.info(
        f"Completion check for {parent_pk}: finished={decision.finished} "
        f"merge_count={decision.merge_count} orig_count={decision.orig_count}"
    )
    forced = settled and decision.finished and not decision.complete
    if forced:
        task_logger.warning(
            f"Completing {parent_pk} although its merge counts disagree "
            f"(merge_count={decision.merge_count} "
            f"orig_count={decision.orig_count}): nothing is left to merge"
        )
    if decision.complete or forced:
        # Relay PR #920: a parent that completes with no merged version
        # recorded gets the empty merged message too, whatever the counts.
        # Re-read after the children: a merge that finished between the
        # first read and the children's has set merged_version (ars_merge
        # sets it before it marks its merge child terminal).
        recorded = await ars_db.get_message_row(parent_pk)
        unmerged = recorded is not None and recorded.get("merged_version") is None
        if decision.empty or unmerged:
            # Synthesize the empty merged message from the parent's query
            # (signals.py lines 82-104; a TRAPI 2.0 Response here, see
            # empty_merged_response). Built
            # BEFORE the claim so the parent can go Done with its
            # merged_version already set -- a reader must never catch it 'D'
            # but unmerged. A caller that then loses the claim drops the
            # message it just built.
            empty = await ars_db.create_message(
                agent=aras.MERGE_AGENT,
                status="Running",
                code=202,
                ref=parent_pk,
            )
            query = await ars_db.load_message_data(parent_pk, task_logger)
            empty_data = empty_merged_response(query)
            await ars_db.save_message_data(empty["id"], empty_data, task_logger)
            await ars_db.update_message(
                empty["id"], skip_coercion=True, status="D", code=200
            )
            await ars_db.persist_data_copy(empty["id"], task_logger)
            claimed = await ars_db.claim_terminal_transition(
                parent_pk,
                "D",
                200,
                merged_version=str(empty["id"]),
                merged_versions_list=[[str(empty["id"]), "ars"]],
            )
            if claimed is None:
                task_logger.debug(
                    f"Completion for {parent_pk} already claimed elsewhere; "
                    f"discarding the empty merge {empty['id']}"
                )
                await discard_merged_version(empty["id"], task_logger)
                return
            updated = claimed
            # parent.save() still notifies ('D' -> admin/complete); the empty
            # branch does NOT clear subscriptions upstream.
            await notify_subscribers(claimed, None, task_logger)
        else:
            # The merged_version is already on the row (ars_merge set it), so
            # the claim only has to flip the status.
            claimed = await ars_db.claim_terminal_transition(parent_pk, "D", 200)
            if claimed is None:
                task_logger.debug(
                    f"Completion for {parent_pk} already claimed elsewhere; skipping"
                )
                return
            updated = claimed
            # one last notification about the final merge, built against the
            # pre-flip shape so its custom fields survive the 'D' override
            await notify_subscribers(
                dict(claimed, status="R"),
                {
                    "event_type": "last_merged_completed",
                    "complete": True,
                    "merged_versions_list": (
                        claimed.get("merged_versions_list")
                        if claimed.get("merged_versions_list") is not None
                        else []
                    ),
                    **await merged_counts(claimed, task_logger),
                },
                task_logger,
            )
            # save-time notification: parent now 'D' -> admin/complete
            await notify_subscribers(claimed, None, task_logger)
            await ars_db.clear_subscriptions(parent_pk)
        await ars_db.persist_data_copy(parent_pk, task_logger)
        # Response cache: a leader publishes its tree (or drops its pending
        # entry when the run is not cacheable); an overwrite run repoints
        # its key. No-op otherwise.
        if updated is not None and forced:
            # possibly missing an ARA's results: let the next submit re-run it
            await cache.on_parent_failed(updated, task_logger)
        elif updated is not None:
            await cache.on_parent_complete(updated, task_logger)
        # The tree is finished and what is kept of it is in the cold store:
        # its Redis copies only need to outlast clients still reading it.
        members = [parent_pk] + [child["id"] for child in children]
        if updated is not None and updated.get("merged_version") is not None:
            members.append(updated["merged_version"])
        await ars_db.expire_hot_copies(members, task_logger)
        # every merge the rankings fed is done
        await ars_db.discard_rankings([child["id"] for child in children], task_logger)
    elif parent["status"] == "E":
        await ars_db.clear_subscriptions(parent_pk)
        await cache.on_parent_failed(parent, task_logger)


async def discard_orphaned_versions(parent_pk, task_logger: logging.Logger) -> None:
    """Delete the merged versions a dead or interrupted fold left Running.

    For a caller that knows no other fold is under way: the holder of the
    parent's merge lock, or the watchdog once it saw nobody holds it. A
    Running version the parent does not point at then has nobody working on
    it. Left alone it holds the parent Running until the merge timeout (8
    minutes) and then counts as a failed merge of a child that a later fold
    merges successfully, after which the completion counts can never agree.
    """
    parent = await ars_db.get_message_row(parent_pk)
    if parent is None or parent.get("status") != "R":
        return
    recorded = {str(e[0]) for e in parent.get("merged_versions_list") or [] if e}
    for child in await ars_db.get_children(parent_pk):
        if (
            child.get("agent") == MERGE_AGENT_NAME
            and child.get("status") == "R"
            and str(child["id"]) not in recorded
        ):
            task_logger.warning(
                f"Discarding merged version {child['id']} of {parent_pk}: the "
                "fold that was writing it was interrupted"
            )
            await discard_merged_version(child["id"], task_logger)


async def settle_parent(
    parent_pk, age_sec: float, has_children: bool, task_logger: logging.Logger
) -> str:
    """Move on a Running parent that nothing is working on.

    A parent completes when whoever makes the last change under it runs the
    completion check. Lose that one call -- a Postgres pool timeout, a merge
    wake-up dropped on a Redis error, a worker killed at the wrong moment --
    and no later event ever looks at the parent again. The watchdog calls this
    for each parent whose ARA children are all terminal and whose tree has been
    quiet for ``ars_parent_stall_sec`` (``ars_db.get_stalled_parents``). Returns
    what it did:

    - ``merging``: somebody holds the parent's merge lock, so a (long) fold is
      under way; left alone.
    - ``woken``: responses are still waiting to be merged, so the merge worker
      is woken again. Given up on once the parent is ``ars_timeout_parent_sec``
      old.
    - ``completed``: nothing is left to merge; the parent is completed.
    - ``failed``: it never got any children within the standard timeout, so
      its fanout is lost: E/500.
    - ``waiting``: too early to tell.
    """
    if not has_children:
        if age_sec <= settings.ars_timeout_standard_sec:
            return "waiting"
        task_logger.warning(f"{parent_pk} was never fanned out; ending it E/500")
        await fail_parent(parent_pk, task_logger)
        return "failed"
    if await ars_db.merge_in_progress(parent_pk):
        return "merging"
    unmerged = await ars_db.get_unmerged_children(parent_pk)
    if unmerged and age_sec <= settings.ars_timeout_parent_sec:
        task_logger.warning(
            f"{parent_pk} stalled with {len(unmerged)} response(s) unmerged; "
            "waking the merge again"
        )
        for child_pk in unmerged:
            await ars_db.add_ready_child(parent_pk, child_pk, task_logger)
        await add_task(
            "ars.merge",
            {
                "parent_pk": str(parent_pk),
                "query_id": str(parent_pk),
                "otel": await ars_db.load_otel_carrier(parent_pk, task_logger),
            },
            task_logger,
            raise_on_failure=True,
        )
        return "woken"
    if unmerged:
        task_logger.error(
            f"Completing {parent_pk} after {age_sec:.0f}s without the responses "
            f"of {unmerged}: they were never merged"
        )
        # so that a merge arriving now adds nothing under a finished parent
        for child_pk in unmerged:
            await ars_db.clear_ready_child(parent_pk, child_pk, task_logger)
            await ars_db.discard_premerged(child_pk, task_logger)
    else:
        task_logger.warning(
            f"{parent_pk} stalled with nothing left to merge; completing it"
        )
    await discard_orphaned_versions(parent_pk, task_logger)
    await check_parent_completion(parent_pk, task_logger, settled=True)
    return "completed"
