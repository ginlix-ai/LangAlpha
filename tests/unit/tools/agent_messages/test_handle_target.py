"""message_agent takes a thread's handle as well as its id, and shows
the thread it reached by its handle."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.services import agent_messages
from src.server.services.thread_handles import HandledThread
from src.tools.agent_messages.tool import build_message_agent_tool

_TARGET = "0f8fad5b-d9cb-469f-a165-70867728950e"
_CONFIG = {"configurable": {"user_id": "u", "thread_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7"}}


async def _call(to: str):
    tool = build_message_agent_tool("chief_of_staff")
    message = await tool.ainvoke(
        {"name": tool.name, "args": {"target": to, "text": "hi"}, "id": "c1", "type": "tool_call"},
        config=_CONFIG,
    )
    return message.content, message.artifact


@pytest.mark.asyncio
async def test_a_handle_reaches_its_thread_and_the_result_shows_it():
    send = AsyncMock(return_value=agent_messages.SendResult(_TARGET, message_id="m"))
    with patch(
        "src.server.services.thread_handles.resolve",
        AsyncMock(return_value=HandledThread(_TARGET, "w", "ada-9976", "Ada")),
    ), patch.object(agent_messages, "send", send), patch(
        "src.server.services.thread_handles.handles", AsyncMock()
    ) as handles:
        content, artifact = await _call("ADA-9976")

    assert send.await_args.kwargs["target_thread_id"] == _TARGET
    assert content == "Sent to thread ada-9976."
    assert artifact["thread_id"] == _TARGET
    # The handle the thread was named by is shown; nothing reads it again.
    handles.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_id_reaches_its_thread_and_the_result_shows_its_handle():
    send = AsyncMock(return_value=agent_messages.SendResult(_TARGET, message_id="m"))
    with patch.object(agent_messages, "send", send), patch(
        "src.server.services.thread_handles.handles",
        AsyncMock(return_value={_TARGET: "ada-9976"}),
    ):
        content, _ = await _call(_TARGET)

    assert content == "Sent to thread ada-9976."


@pytest.mark.asyncio
async def test_a_handle_that_names_nothing_is_refused_with_the_fix():
    """The send is still asked, with no target, in case the call is a retry
    of one that went through; one that did not is refused."""
    send = AsyncMock(return_value=agent_messages.SendResult(None, "bad_target"))
    with patch(
        "src.server.services.thread_handles.resolve", AsyncMock(return_value=None)
    ), patch.object(agent_messages, "send", send):
        content, artifact = await _call("ghost-thread-9999")

    assert send.await_args.kwargs["target_thread_id"] is None
    assert content == (
        'Not sent: no thread has the handle "ghost-thread-9999"; `la threads list` shows each thread\'s handle.'
    )
    assert artifact["status"] == "not_sent"


@pytest.mark.asyncio
async def test_a_link_by_handle_reaches_its_thread():
    """The agent links a thread as ``/chat/t/<handle>``; a link it was shown
    is a target it may send to."""
    send = AsyncMock(return_value=agent_messages.SendResult(_TARGET, message_id="m"))
    resolve = AsyncMock(return_value=HandledThread(_TARGET, "w", "ada-9976", "Ada"))
    with patch("src.server.services.thread_handles.resolve", resolve), patch.object(
        agent_messages, "send", send
    ):
        content, _ = await _call("[Ada](/chat/t/ada-9976)")

    assert resolve.await_args.args[1] == "ada-9976"
    assert send.await_args.kwargs["target_thread_id"] == _TARGET
    assert content == "Sent to thread ada-9976."


@pytest.mark.asyncio
async def test_a_handle_the_send_cannot_find_reads_as_an_unknown_handle():
    """A handle that resolves (another member's thread in a shared workspace)
    but that the send answers ``not_found`` for gives away neither that the
    handle exists nor its thread id."""
    send = AsyncMock(return_value=agent_messages.SendResult(_TARGET, "not_found"))
    with patch(
        "src.server.services.thread_handles.resolve",
        AsyncMock(return_value=HandledThread(_TARGET, "w", "ada-9976", "Ada")),
    ), patch.object(agent_messages, "send", send):
        found = await _call("ada-9976")
    with patch(
        "src.server.services.thread_handles.resolve", AsyncMock(return_value=None)
    ), patch.object(
        agent_messages, "send", AsyncMock(return_value=agent_messages.SendResult(None, "bad_target"))
    ):
        unknown = await _call("ada-9976")

    assert found == unknown
    assert _TARGET not in found[0] and found[1]["thread_id"] is None
