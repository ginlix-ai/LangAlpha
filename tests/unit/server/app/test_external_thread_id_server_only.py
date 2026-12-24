"""Only the server's own requests name a chat's external thread id.

A ``(platform, external_id)`` pair is unique across every user, so a user
who could set one would claim a channel's id before the thread of the person
actually in that chat is made, and would resolve a send to whatever thread
the id names.
"""

from unittest.mock import AsyncMock, patch

import pytest

from src.server.app.threads import messaging
from src.server.models.chat import ChatRequest

_BODY = {"messages": [], "platform": "slack", "external_thread_id": "C123:t1"}


def test_a_client_cannot_name_an_external_thread_id():
    request = ChatRequest.model_validate(_BODY)
    with patch.object(messaging, "is_server_request", return_value=False):
        cleared = messaging._client_body(request, object())
    assert cleared.external_thread_id is None
    # The surface label stays the client's: the web app sends its own.
    assert cleared.platform == "slack"


def test_a_dropped_server_only_field_is_said_in_the_log(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    request = ChatRequest.model_validate(_BODY)
    with (
        patch.object(messaging, "is_server_request", return_value=False),
        caplog.at_level("WARNING"),
    ):
        messaging._client_body(request, object(), user_id="u-1")
    lines = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:chat.server_only_fields]")
    ]
    assert len(lines) == 1
    assert "external_thread_id" in lines[0] and "u-1" in lines[0]
    assert "C123:t1" not in lines[0]


def test_the_server_keeps_the_external_thread_id_it_names():
    request = ChatRequest.model_validate(_BODY)
    with patch.object(messaging, "is_server_request", return_value=True):
        assert messaging._client_body(request, object()) is request


@pytest.mark.asyncio
@pytest.mark.parametrize("service", [False, True])
async def test_a_new_thread_resolves_an_external_id_only_for_the_server(service):
    request = ChatRequest.model_validate(_BODY)
    principal = type("P", (), {"user_id": "u-1"})()
    lookup = AsyncMock(return_value="t-existing")
    admit = AsyncMock(return_value="admitted")
    with (
        patch.object(messaging, "is_server_request", return_value=service),
        patch.object(messaging, "lookup_thread_by_external_id", lookup),
        patch.object(messaging, "_admit", admit),
    ):
        result = await messaging._admit_new_thread(request, object(), principal, None)

    assert result == "admitted"
    if service:
        lookup.assert_awaited_once_with("slack", "C123:t1", "u-1")
        assert admit.await_args.args[3] == "t-existing"
    else:
        lookup.assert_not_awaited()
        assert admit.await_args.args[3] is None
        assert admit.await_args.args[2].external_thread_id is None
