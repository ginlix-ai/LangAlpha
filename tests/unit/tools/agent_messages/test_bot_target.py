"""message_agent takes one of the user's bots by its @handle and sends to the
bot's conversation; a handle that names no bot, or a bot it does not reach,
points at the list of those it does. A retry is named by where it went."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.services import agent_messages
from src.tools.agent_messages.target import bot_handle
from src.tools.agent_messages.tool import build_message_agent_tool

_BOT_THREAD = "0f8fad5b-d9cb-469f-a165-70867728950e"
_CONFIG = {"configurable": {"user_id": "u", "thread_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7"}}
_LOOKUP = "src.server.database.bots.conversation_by_handle"
_SHARED = "src.server.services.bots.service.shared_bot_kind"


async def _call(to: str):
    tool = build_message_agent_tool("chief_of_staff")
    message = await tool.ainvoke(
        {"name": tool.name, "args": {"target": to, "text": "hi"}, "id": "c1", "type": "tool_call"},
        config=_CONFIG,
    )
    return message.content, message.artifact


@pytest.mark.parametrize(
    ("to", "expected"),
    [("@otto", "otto"), (" @Otto ", "otto"), ("otto", "otto"), ("@x", None), ("@", None)],
)
def test_bot_handle_reads_the_handle_with_or_without_its_at(to, expected):
    assert bot_handle(to) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("to", ["@otto", "Otto"])
async def test_a_bot_handle_sends_to_the_bots_conversation(to):
    otto = {"bot_id": "b-otto", "name": "Otto", "handle": "otto"}
    send = AsyncMock(
        return_value=agent_messages.SendResult(_BOT_THREAD, message_id="m", bot=otto)
    )
    lookup = AsyncMock(return_value=_BOT_THREAD)
    with patch(_LOOKUP, lookup), patch.object(agent_messages, "send", send):
        content, artifact = await _call(to)

    assert lookup.await_args.args == ("u", "otto")
    assert send.await_args.kwargs["target_thread_id"] == _BOT_THREAD
    assert content == "Sent to @otto."
    assert artifact["status"] == "sent"
    assert artifact["bot"] == otto


@pytest.mark.asyncio
async def test_a_thread_handle_is_never_read_as_a_bots():
    resolve = AsyncMock(return_value=None)
    lookup = AsyncMock()
    with patch("src.server.services.thread_handles.resolve", resolve), patch(_LOOKUP, lookup):
        await _call("ada-9976")

    lookup.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_handle_that_names_no_bot_points_at_the_list():
    send = AsyncMock(return_value=agent_messages.SendResult(None, "bad_target"))
    shared = AsyncMock(return_value=None)
    with (
        patch(_LOOKUP, AsyncMock(return_value=None)),
        patch(_SHARED, shared),
        patch.object(agent_messages, "send", send),
    ):
        content, artifact = await _call("@ghost")

    shared.assert_awaited_once_with("u", "ghost")

    assert send.await_args.kwargs["target_thread_id"] is None
    assert content == (
        "Not sent: the user has no bot with the handle @ghost; "
        "`la message agents` lists the bots you reach."
    )
    assert artifact["status"] == "not_sent"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "whose"), [("workspace", "a shared workspace's"), (RuntimeError(), None)]
)
async def test_a_workspace_bot_the_user_reaches_is_named_as_one_messages_do_not_reach(kind, whose):
    send = AsyncMock(return_value=agent_messages.SendResult(None, "bad_target"))
    shared = AsyncMock(side_effect=kind) if isinstance(kind, Exception) else AsyncMock(return_value=kind)
    with (
        patch(_LOOKUP, AsyncMock(return_value=None)),
        patch(_SHARED, shared),
        patch.object(agent_messages, "send", send),
    ):
        content, artifact = await _call("@desk")

    assert artifact["status"] == "not_sent"
    if whose is None:
        # A read that fails reads as no bot at all.
        assert content.startswith("Not sent: the user has no bot with the handle @desk;")
    else:
        assert content == (
            f"Not sent: @desk is {whose} bot, which messages do not reach; "
            "`la message agents` lists the bots you reach."
        )


@pytest.mark.asyncio
async def test_a_bot_out_of_reach_says_why_and_points_at_the_list():
    """A bot out of reach is not described as a thread: the line says where
    it works, and the list says which bots are in reach."""
    send = AsyncMock(return_value=agent_messages.SendResult(_BOT_THREAD, "not_found"))
    with patch(_LOOKUP, AsyncMock(return_value=_BOT_THREAD)), patch.object(
        agent_messages, "send", send
    ):
        content, _ = await _call("@otto")

    assert content == (
        "Not sent: @otto works in a shared workspace, which messages do not reach; "
        "`la message agents` lists the bots you reach."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("lookup", [_BOT_THREAD, None], ids=["handle-moved", "bot-gone"])
async def test_a_retry_is_named_as_the_bot_it_went_to(lookup):
    """The first copy went to Otto; since then @otto names another bot's
    conversation, or none. The retry is answered with Otto, from the write."""
    otto = {"bot_id": "b-otto", "name": "Otto", "handle": "otto-old"}
    send = AsyncMock(return_value=agent_messages.SendResult("t-otto", message_id="m", bot=otto))
    with patch(_LOOKUP, AsyncMock(return_value=lookup)), patch.object(
        agent_messages, "send", send
    ):
        content, artifact = await _call("@otto")

    assert content == "Sent to @otto-old."
    assert (artifact["thread_id"], artifact["bot"]) == ("t-otto", otto)


@pytest.mark.asyncio
async def test_a_bot_messaging_itself_is_told_so():
    send = AsyncMock(return_value=agent_messages.SendResult(_BOT_THREAD, "self"))
    with patch(_LOOKUP, AsyncMock(return_value=_BOT_THREAD)), patch.object(
        agent_messages, "send", send
    ):
        content, _ = await _call("@otto")

    assert content == "Not sent: @otto is this conversation."


@pytest.mark.asyncio
async def test_a_thread_that_is_no_bots_has_a_null_bot_on_its_artifact():
    send = AsyncMock(return_value=agent_messages.SendResult(_BOT_THREAD, message_id="m"))
    with patch.object(agent_messages, "send", send), patch(
        "src.server.services.thread_handles.shown_one", AsyncMock(return_value="ada-9976")
    ):
        _, artifact = await _call(_BOT_THREAD)

    assert "bot" in artifact and artifact["bot"] is None


@pytest.mark.asyncio
async def test_a_saved_call_under_the_earlier_argument_names_still_sends():
    """A call saved before ``to`` and ``message`` became ``target`` and
    ``text`` runs again on a retry; the current name wins where both are."""
    tool = build_message_agent_tool("chief_of_staff")
    otto = {"bot_id": "b-otto", "name": "Otto", "handle": "otto"}
    send = AsyncMock(return_value=agent_messages.SendResult(_BOT_THREAD, message_id="m", bot=otto))
    lookup = AsyncMock(return_value=_BOT_THREAD)
    with patch(_LOOKUP, lookup), patch.object(agent_messages, "send", send):
        old = await tool.ainvoke(
            {"name": tool.name, "args": {"to": "@otto", "message": "hi"}, "id": "c1", "type": "tool_call"},
            config=_CONFIG,
        )
        both = await tool.ainvoke(
            {
                "name": tool.name,
                "args": {"target": "@otto", "to": "@ghost", "text": "new", "message": "old"},
                "id": "c2",
                "type": "tool_call",
            },
            config=_CONFIG,
        )

    assert old.content == both.content == "Sent to @otto."
    assert [c.kwargs["text"] for c in send.await_args_list] == ["hi", "new"]


def test_the_model_is_shown_only_the_current_argument_names():
    tool = build_message_agent_tool("analyst")
    assert set(tool.tool_call_schema.model_json_schema()["properties"]) == {"target", "text"}
