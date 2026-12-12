"""The automation event a delivery receiver reads.

Its keys are a contract with the receiver, which reads the report from
``run_id`` rather than the thread's latest turn and words a failure the user
acts on from ``failure_reason``.
"""

from unittest.mock import AsyncMock, patch

import httpx
import pytest

from src.server.services.webhook_client import WebhookClient

_AUTOMATION = {
    "automation_id": "auto-1",
    "name": "Morning briefing",
    "user_id": "user-1",
    "delivery_config": {"methods": ["slack", "discord"]},
}


@pytest.mark.asyncio
async def test_each_method_gets_the_event_with_its_run_and_reason():
    client = WebhookClient()
    with patch("src.config.settings.AUTOMATION_WEBHOOK_URL", "http://hook.example.com"), \
         patch("src.config.settings.AUTOMATION_WEBHOOK_SECRET", ""), \
         patch.object(client, "fire", AsyncMock(side_effect=[True, False])) as fire:
        results = await client.fire_event(
            "automation.failed", _AUTOMATION, "exec-1", "thread-1", "ws-1",
            error="Out of credits.", run_id="run-1", failure_reason="usage_limit",
        )

    assert results == [
        {"method": "slack", "success": True},
        {"method": "discord", "success": False},
    ]
    payloads = [c.args[1] for c in fire.await_args_list]
    assert [p["config"] for p in payloads] == [{"channel": "slack"}, {"channel": "discord"}]
    assert {k: payloads[0][k] for k in (
        "event", "automation_id", "execution_id", "thread_id", "run_id",
        "failure_reason", "user_id", "workspace_id", "error",
    )} == {
        "event": "automation.failed",
        "automation_id": "auto-1",
        "execution_id": "exec-1",
        "thread_id": "thread-1",
        "run_id": "run-1",
        "failure_reason": "usage_limit",
        "user_id": "user-1",
        "workspace_id": "ws-1",
        "error": "Out of credits.",
    }


@pytest.mark.asyncio
async def test_no_method_sends_nothing():
    client = WebhookClient()
    with patch.object(client, "fire", AsyncMock()) as fire:
        assert await client.fire_event(
            "automation.completed", {**_AUTOMATION, "delivery_config": {}},
            "exec-1", None, None,
        ) is None
    fire.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_method_named_twice_is_sent_once():
    # The two posts would carry the same body, and a receiver that refuses a
    # replay takes only the first.
    client = WebhookClient()
    twice = {**_AUTOMATION, "delivery_config": {"methods": ["slack", "discord", "slack"]}}
    with patch("src.config.settings.AUTOMATION_WEBHOOK_URL", "http://hook.example.com"), \
         patch("src.config.settings.AUTOMATION_WEBHOOK_SECRET", ""), \
         patch.object(client, "fire", AsyncMock(return_value=True)) as fire:
        results = await client.fire_event("automation.completed", twice, "exec-1", None, None)

    assert results == [
        {"method": "slack", "success": True},
        {"method": "discord", "success": True},
    ]
    assert [c.args[1]["config"] for c in fire.await_args_list] == [
        {"channel": "slack"},
        {"channel": "discord"},
    ]


@pytest.mark.asyncio
async def test_a_post_that_raises_is_a_failed_method_not_an_error():
    # ``fire`` is the only guard between a delivery and the settle that sent it.
    with patch(
        "src.server.services.webhook_client.httpx.AsyncClient",
        side_effect=OSError("connection refused"),
    ):
        assert await WebhookClient().fire(
            "http://hook.example.com", {"event": "automation.failed"}, "secret"
        ) is False


@pytest.mark.asyncio
async def test_an_event_that_cannot_be_built_sends_nothing_and_does_not_raise():
    # A settle calls this after committing its row; a raise would skip the rest.
    client = WebhookClient()
    unowned = {k: v for k, v in _AUTOMATION.items() if k != "user_id"}
    with patch("src.config.settings.AUTOMATION_WEBHOOK_URL", "http://hook.example.com"), \
         patch.object(client, "fire", AsyncMock()) as fire:
        assert await client.fire_event(
            "automation.failed", unowned, "exec-1", None, None,
        ) is None
    fire.assert_not_awaited()


def test_a_webhook_url_is_logged_without_its_secrets():
    from src.server.services.webhook_client import _loggable

    url = "https://user:pw@hooks.example.test:8443/T0/B0/secret?key=secret#frag"
    assert _loggable(url) == "https://hooks.example.test:8443"


def test_an_unparsable_webhook_url_is_logged_without_raising():
    from src.server.services.webhook_client import _loggable

    assert _loggable("http://[hook.example.test:8443/a") == "an unparsable URL"


@pytest.mark.asyncio
async def test_a_signed_delivery_carries_the_legacy_and_the_timestamped_signature():
    import hashlib
    import hmac

    sent = {}

    class _Client:
        def __init__(self, *a, **k): ...
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def post(self, url, content, headers):
            sent.update(content=content, headers=headers)
            return httpx.Response(200)

    with patch("src.server.services.webhook_client.httpx.AsyncClient", _Client), \
         patch("src.server.services.webhook_client.time.time", return_value=1_700_000_000.9):
        assert await WebhookClient().fire("http://hook.example.com", {"event": "x"}, "s3cret")

    body, headers = sent["content"], sent["headers"]
    legacy = hmac.new(b"s3cret", body.encode(), hashlib.sha256).hexdigest()
    assert headers["X-Webhook-Signature"] == f"sha256={legacy}"
    assert headers["X-Webhook-Timestamp"] == "1700000000"
    v2 = hmac.new(b"s3cret", f"1700000000.{body}".encode(), hashlib.sha256).hexdigest()
    assert headers["X-Webhook-Signature-V2"] == f"v1={v2}"


@pytest.mark.asyncio
async def test_an_unsigned_delivery_carries_no_signature_headers():
    sent = {}

    class _Client:
        def __init__(self, *a, **k): ...
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def post(self, url, content, headers):
            sent.update(headers=headers)
            return httpx.Response(200)

    with patch("src.server.services.webhook_client.httpx.AsyncClient", _Client):
        await WebhookClient().fire("http://hook.example.com", {"event": "x"}, None)
    assert set(sent["headers"]) == {"Content-Type"}
