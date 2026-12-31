"""Subscriber notifications.

Ported from NCATSTranslator/Relay @ 4d38cd2:
  - models.py Message.notify_subscribers: 'D'/'E' parents override any custom
    event fields with admin/ars_error, and stats attach when the message has
    a result_count.
  - signals.py message_post_save: last_merged_completed carries the final
    merged version's ``results_count`` and ``aux_graph_count``
    (``merged_counts``, Relay PR #904; before it, ``results_stat``).
  - tasks.py notify_subscribers_task / notify_one_client_task: the payload
    base {pk, timestamp, code}, the last_merged_completed code forcing, and
    the per-client HMAC-signed delivery happen in the ars_notify worker; this
    module builds the fields and enqueues the wake task.
"""

import json
import logging
from typing import Any, Dict, Optional

import shepherd_utils.ars.db as ars_db
from shepherd_utils.broker import add_task

logger = logging.getLogger(__name__)


def _aux_graph_count(parent_row: Dict[str, Any], data: Optional[Dict[str, Any]]) -> int:
    """The auxiliary_graphs count for a stats notification.

    Prefers an explicitly supplied payload, then the merge stats ars_merge
    already recorded on the parent (``params.stats``, from
    ``merge.get_msg_stats``). No caller ever passed ``data``, so this used to
    report 0 for every notification it appeared in -- and reading the merged
    payload here just to count its aux graphs would put a multi-MB parse on
    the notification path for a single integer.
    """
    if data is not None:
        try:
            aux_graphs = data["message"]["auxiliary_graphs"]
            return len(aux_graphs) if aux_graphs is not None else 0
        except Exception:
            logger.debug("Problem getting aux graphs for stats notification")
            return 0
    stats = (parent_row.get("params") or {}).get("stats") or {}
    count = stats.get("auxiliary_graphs")
    return count if isinstance(count, int) else 0


def build_notification(
    parent_row: Dict[str, Any],
    additional_fields: Optional[Dict[str, Any]],
    data: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Message.notify_subscribers field logic (sans the task dispatch)."""
    if parent_row.get("status") == "D":
        additional_fields = {"event_type": "admin", "complete": True}
    if parent_row.get("status") == "E":
        additional_fields = {
            "event_type": "ars_error",
            "message": "ARS has run into an Error",
            "complete": True,
        }
    if parent_row.get("result_count") is not None:
        if additional_fields is None:
            # upstream raises a TypeError here; be tolerant and carry the
            # stats alone (documented deviation, see the parity register).
            additional_fields = {}
        additional_fields["stats"] = {
            "results": parent_row["result_count"],
            "auxiliary_graphs": _aux_graph_count(parent_row, data),
        }
    return additional_fields


async def notify_subscribers(
    message_row: Dict[str, Any],
    additional_fields: Optional[Dict[str, Any]],
    logger: logging.Logger,
    data: Optional[Dict[str, Any]] = None,
    client_pk: Optional[int] = None,
) -> None:
    """Build the notification fields and wake the ars_notify worker.

    Recipients are resolved HERE, at emit time, and carried in the task as
    ``client_pks``: the completion path clears a parent's subscriptions
    right after emitting its final events, so a worker that looked the
    subscribers up later would find nobody. ``client_pk`` addresses one
    client explicitly (a late subscriber to a finished query, see
    ``replay_completion``). If the subscriber lookup itself fails the task
    is still enqueued without a recipient list and the worker falls back to
    looking them up. When the lookup finds nobody subscribed, nothing is
    enqueued: there would be no one to deliver to (upstream's task posts to
    each subscriber, so to none), and most queries have no subscriber --
    every merge emitted two such events, and every ARA response one."""
    fields = build_notification(message_row, additional_fields, data=data)
    try:
        client_pks = None
        if client_pk is not None:
            client_pks = [str(client_pk)]
        else:
            try:
                clients = await ars_db.get_subscribed_clients(message_row["id"])
                client_pks = [str(c["id"]) for c in clients]
            except Exception as e:
                logger.warning(
                    f"Could not resolve subscribers for {message_row['id']} at emit "
                    f"time; the notify worker will look them up: {e}"
                )
        if client_pks == []:
            logger.debug(
                f"No subscribers for {message_row['id']}; "
                f"{(fields or {}).get('event_type')} not sent"
            )
            return
        # rejoin the query's submit-time trace (the row is normally the
        # query parent; fall back through ref for a child row)
        query_pk = message_row.get("ref") or message_row["id"]
        payload = {
            "message_pk": str(message_row["id"]),
            "query_id": str(message_row["id"]),
            "code": str(message_row.get("code", 200)),
            "fields": json.dumps(fields) if fields is not None else "null",
            "otel": await ars_db.load_otel_carrier(query_pk, logger),
        }
        if client_pks is not None:
            payload["client_pks"] = json.dumps(client_pks)
        await add_task("ars.notify", payload, logger)
    except Exception as e:
        logger.error(f"Failed to enqueue notification for {message_row['id']}: {e}")


def component_counts(data: Dict[str, Any]) -> Dict[str, int]:
    """How many results and auxiliary graphs a merged version's payload holds;
    a component that is absent or of the wrong type counts 0."""
    message = data.get("message")
    if not isinstance(message, dict):
        message = {}
    results = message.get("results")
    auxiliary_graphs = message.get("auxiliary_graphs")
    return {
        "results_count": len(results) if isinstance(results, list) else 0,
        "aux_graph_count": (
            len(auxiliary_graphs) if isinstance(auxiliary_graphs, dict) else 0
        ),
    }


async def merged_counts(
    parent_row: Dict[str, Any], logger: logging.Logger
) -> Dict[str, Optional[int]]:
    """``last_merged_completed``'s ``results_count`` and ``aux_graph_count``
    (Relay PR #904): how many results and auxiliary graphs the parent's
    final merged version holds, as ars_merge counted them when it wrote it;
    failing that, read from its payload as upstream does. Both are None
    when the version or its payload can't be read, where upstream would
    have raised out of its completion handler."""
    unread = {"results_count": None, "aux_graph_count": None}
    merged_pk = parent_row.get("merged_version")
    if merged_pk is None:
        return unread
    kept = await ars_db.get_merged_counts(merged_pk, logger)
    if kept is not None:
        return dict(kept)
    try:
        data = await ars_db.load_message_data(merged_pk, logger)
    except Exception as e:
        logger.warning(f"Could not read merged version {merged_pk}: {e}")
        return unread
    if not isinstance(data, dict):
        logger.warning(f"Merged version {merged_pk} has no payload to count")
        return unread
    return component_counts(data)


def _has_real_merge(message_row: Dict[str, Any]) -> bool:
    """True when the parent finished with at least one ARA merge. The
    empty-completion branch records only [[pk, "ars"]] and upstream does not
    emit last_merged_completed for it."""
    for item in message_row.get("merged_versions_list") or []:
        try:
            agent = item[1]
        except (IndexError, TypeError, KeyError):
            continue
        if agent != "ars":
            return True
    return False


async def replay_completion(
    message_row: Dict[str, Any], client_pk: int, logger: logging.Logger
) -> None:
    """Deliver, to one client, the notifications a live subscriber would have
    received when this already-terminal message completed.

    The response cache hands a Done pk straight back from /submit, so the
    client's subscription arrives after every completion event has already
    fired (and upstream would refuse it as "Query already complete"). The
    same events are re-emitted in the same order: for a Done parent with a
    real merge, ``last_merged_completed`` (built against a Running-shaped
    row exactly as the live path does, so the custom fields survive the
    'D' override) and then the save-time admin/complete; an Error message
    yields ars_error via the same override rules. The events are addressed
    to ``client_pk`` alone: the message's own subscriber list was cleared
    when it completed.
    """
    status = message_row.get("status")
    if (
        status == "D"
        and message_row.get("ref") is None
        and _has_real_merge(message_row)
    ):
        await notify_subscribers(
            dict(message_row, status="R"),
            {
                "event_type": "last_merged_completed",
                "complete": True,
                "merged_versions_list": message_row.get("merged_versions_list") or [],
                **await merged_counts(message_row, logger),
            },
            logger,
            client_pk=client_pk,
        )
    await notify_subscribers(message_row, None, logger, client_pk=client_pk)
