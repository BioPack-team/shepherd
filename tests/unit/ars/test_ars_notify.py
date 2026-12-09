"""Parity tests for the ars_notify worker.

Upstream reference: NCATSTranslator/Relay @ 3e65975 tasks.py
notify_subscribers_task + notify_one_client_task: payload base
{pk, timestamp, code} + event fields, last_merged_completed forces code 200,
one POST per subscribed client with an HMAC-SHA256 x-event-signature over
the compact sorted-key JSON body, retried on failure.
"""

import asyncio
import base64
import json
import logging
import uuid
from unittest.mock import AsyncMock

import httpx
import pytest

import shepherd_utils.ars.db as ars_db
from shepherd_utils.ars import crypto
from shepherd_utils.config import settings
from workers.ars_notify import worker as notify_worker

LOGGER = logging.getLogger(__name__)

MASTER_KEY = base64.b64encode(b"0" * 32).decode()
SECRET = "hunter2-hunter2"
IV = b"1" * 16


@pytest.fixture
def env(mocker):
    mocker.patch.object(settings, "aes_master_key", MASTER_KEY)
    encrypted = crypto.encrypt_secret(SECRET, base64.b64decode(MASTER_KEY), IV)
    message_pk = uuid.uuid4()
    clients = [
        {
            "id": 1,
            "client_id": "ui",
            "client_secret": encrypted,
            "callback_url": "https://ui.example/notify",
            "active": True,
            "subscriptions": [str(message_pk)],
        },
    ]

    def _patch(name, **kwargs):
        return mocker.patch.object(ars_db, name, new_callable=AsyncMock, **kwargs)

    return {
        "message_pk": message_pk,
        "clients": clients,
        "get_subscribed_clients": _patch(
            "get_subscribed_clients", return_value=clients
        ),
        "get_client_by_pk": _patch("get_client_by_pk", return_value=None),
    }


def _task(env, fields, code="202"):
    return [
        "tid",
        {
            "message_pk": str(env["message_pk"]),
            "code": code,
            "fields": json.dumps(fields),
            "log_level": "20",
            "otel": "{}",
        },
    ]


async def test_notification_posted_with_valid_hmac(env, mocker):
    post = mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=AsyncMock,
        return_value=httpx.Response(
            200, request=httpx.Request("POST", "https://ui.example/notify")
        ),
    )
    await notify_worker.ars_notify(
        _task(env, {"event_type": "merged_version_begun", "complete": False}),
        LOGGER,
    )
    await notify_worker.drain_deliveries()
    call = post.await_args
    assert call.kwargs["url"] == "https://ui.example/notify"
    body = call.kwargs["content"]
    headers = call.kwargs["headers"]
    assert headers["Content-Type"] == "application/json"
    # body is compact sorted-key JSON, HMAC verifies with the client secret
    assert crypto.verify_body_signature(body, SECRET, headers["x-event-signature"])
    notification = json.loads(body)
    assert notification["pk"] == str(env["message_pk"])
    assert notification["code"] == 202
    assert notification["event_type"] == "merged_version_begun"
    assert "timestamp" in notification
    # compact sorted encoding, byte-exact with upstream's json.dumps
    assert body == json.dumps(
        notification, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


async def test_last_merged_completed_forces_code_200(env, mocker):
    post = mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=AsyncMock,
        return_value=httpx.Response(
            200, request=httpx.Request("POST", "https://ui.example/notify")
        ),
    )
    await notify_worker.ars_notify(
        _task(
            env, {"event_type": "last_merged_completed", "complete": True}, code="202"
        ),
        LOGGER,
    )
    await notify_worker.drain_deliveries()
    notification = json.loads(post.await_args.kwargs["content"])
    assert notification["code"] == 200


async def test_failed_delivery_retries(env, mocker):
    post = mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=AsyncMock,
        return_value=httpx.Response(
            500, request=httpx.Request("POST", "https://ui.example/notify")
        ),
    )
    mocker.patch.object(notify_worker, "MAX_RETRIES", 2)
    mocker.patch.object(notify_worker.asyncio, "sleep", new_callable=AsyncMock)
    await notify_worker.ars_notify(
        _task(env, {"event_type": "admin", "complete": True}), LOGGER
    )
    await notify_worker.drain_deliveries()
    assert post.await_count == 2


async def test_no_clients_no_posts(env, mocker):
    env["get_subscribed_clients"].return_value = []
    post = mocker.patch("httpx.AsyncClient.post", new_callable=AsyncMock)
    await notify_worker.ars_notify(
        _task(env, {"event_type": "admin", "complete": True}), LOGGER
    )
    await notify_worker.drain_deliveries()
    post.assert_not_awaited()


async def test_client_pks_in_task_are_used_instead_of_the_subscriber_list(env, mocker):
    """Recipients resolved at emit time (or a replay to one late subscriber)
    ride in the task; the message's current subscriber list is not consulted."""
    env["get_client_by_pk"].return_value = env["clients"][0]
    env["get_subscribed_clients"].return_value = [
        dict(env["clients"][0], id=2, callback_url="https://other.example/notify"),
    ]
    posted = []

    async def fake_post(self, url, content=None, headers=None):
        posted.append(url)
        return httpx.Response(200)

    mocker.patch.object(httpx.AsyncClient, "post", fake_post)
    task = _task(env, {"event_type": "admin", "complete": True}, code="200")
    task[1]["client_pks"] = json.dumps(["1"])
    await notify_worker.ars_notify(task, LOGGER)
    await notify_worker.drain_deliveries()
    assert posted == ["https://ui.example/notify"]
    env["get_client_by_pk"].assert_awaited_once_with(1)
    env["get_subscribed_clients"].assert_not_awaited()


async def test_unknown_or_empty_client_pks_post_nothing(env, mocker):
    env["get_client_by_pk"].return_value = None
    post = mocker.patch.object(httpx.AsyncClient, "post", new_callable=AsyncMock)
    task = _task(env, {"event_type": "admin", "complete": True}, code="200")
    task[1]["client_pks"] = json.dumps(["99"])
    await notify_worker.ars_notify(task, LOGGER)
    await notify_worker.drain_deliveries()
    task[1]["client_pks"] = json.dumps([])
    await notify_worker.ars_notify(task, LOGGER)
    await notify_worker.drain_deliveries()
    post.assert_not_awaited()
    env["get_subscribed_clients"].assert_not_awaited()


async def test_task_without_client_pks_falls_back_to_subscriber_list(env, mocker):
    posted = []

    async def fake_post(self, url, content=None, headers=None):
        posted.append(url)
        return httpx.Response(200)

    mocker.patch.object(httpx.AsyncClient, "post", fake_post)
    await notify_worker.ars_notify(
        _task(env, {"event_type": "admin"}, code="200"), LOGGER
    )
    await notify_worker.drain_deliveries()
    assert posted == ["https://ui.example/notify"]
    env["get_subscribed_clients"].assert_awaited_once()


async def test_delivery_is_detached_from_the_task(env, mocker):
    """A slow or unreachable callback must not hold the stream task (and its
    TASK_LIMIT slot) open: ars_notify returns as soon as the deliveries are
    handed off."""
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_post(self, url, content=None, headers=None):
        started.set()
        await release.wait()
        return httpx.Response(200)

    mocker.patch.object(httpx.AsyncClient, "post", slow_post)
    await asyncio.wait_for(
        notify_worker.ars_notify(
            _task(env, {"event_type": "admin", "complete": True}), LOGGER
        ),
        timeout=1,
    )
    # the POST is in flight but ars_notify has already returned
    await asyncio.wait_for(started.wait(), timeout=1)
    release.set()
    await notify_worker.drain_deliveries(timeout=5)


async def test_delivery_budget_stops_the_retry_ladder(env, mocker):
    """Retries stop at the delivery budget instead of sleeping through the
    whole backoff ladder."""
    post = mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=AsyncMock,
        return_value=httpx.Response(
            500, request=httpx.Request("POST", "https://ui.example/notify")
        ),
    )
    mocker.patch.object(settings, "ars_notify_max_delivery_sec", 0.0)
    await notify_worker.ars_notify(
        _task(env, {"event_type": "admin", "complete": True}), LOGGER
    )
    await notify_worker.drain_deliveries(timeout=5)
    # one attempt, then the budget check refuses to sleep
    assert post.await_count == 1


async def test_a_graceful_shutdown_flushes_deliveries_in_flight(monkeypatch):
    """C8-9 (#214): a rollout stops the worker through get_tasks' graceful
    drain, which exits without cancelling the poll loop, so the deliveries
    still in flight were dropped. They are now flushed before the exit."""
    from shepherd_utils import shared

    monkeypatch.setattr(shared, "_shutdown_hooks", [], raising=False)
    monkeypatch.setattr(shared, "_active_heartbeat", None)
    delivered = []

    async def _slow_delivery():
        await asyncio.sleep(0.3)
        delivered.append("sent")

    async def _get_tasks(*args, **kwargs):
        # One event's delivery goes out, then SIGTERM: the real get_tasks
        # runs the graceful drain and exits.
        notify_worker._spawn_delivery(_slow_delivery())
        await shared._drain_and_exit(asyncio.Semaphore(1), 1, LOGGER)
        yield  # pragma: no cover

    # the shared poll loop (run_poll_loop) reads it from shared
    monkeypatch.setattr(shared, "get_tasks", _get_tasks)
    with pytest.raises(SystemExit):
        await notify_worker.poll_for_tasks()

    assert delivered == ["sent"]


async def test_deliveries_share_one_http_client(env, mocker):
    """Connections to a callback host are reused across deliveries."""
    seen = []

    async def fake_post(self, **kwargs):
        seen.append(self)
        return httpx.Response(200, request=httpx.Request("POST", kwargs["url"]))

    mocker.patch.object(httpx.AsyncClient, "post", fake_post)
    for event in ("merged_version_begun", "merged_version_available"):
        await notify_worker.ars_notify(_task(env, {"event_type": event}), LOGGER)
        await notify_worker.drain_deliveries()
    assert len(seen) == 2 and seen[0] is seen[1]
    await notify_worker.close_http_client()
    assert seen[0].is_closed
