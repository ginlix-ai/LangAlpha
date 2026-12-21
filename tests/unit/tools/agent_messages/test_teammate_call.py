"""A turn answering a teammate's call to the user's bot runs as the user,
but the teammate's words carry none of the user's say: ``message_agent``
refuses before it reads or sends anything, and keeps its place in the tool
list, so the prompt cache holds."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.group_chat import TEAMMATE_CALL_CONFIG_KEY, teammate_call
from src.server.services import agent_messages
from src.server.services.report_back import mention
from src.tools.agent_messages.tool import build_message_agent_tool

_SENDER = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
_TARGET = "0f8fad5b-d9cb-469f-a165-70867728950e"


async def _call(configurable: dict, target: str = _TARGET):
    tool = build_message_agent_tool("analyst")
    config = {"configurable": {"user_id": "u-alan", "thread_id": _SENDER, **configurable}}
    message = await tool.ainvoke(
        {"name": tool.name, "args": {"target": target, "text": "hi"}, "id": "c1", "type": "tool_call"},
        config=config,
    )
    return message.content, message.artifact


@pytest.mark.asyncio
@pytest.mark.parametrize("target", [_TARGET, "@otto", "ada-9976"])
async def test_a_teammates_call_sends_nothing_and_reads_nothing(target):
    send = AsyncMock()
    lookup, resolve = AsyncMock(), AsyncMock()
    with (
        patch.object(agent_messages, "send", send),
        patch("src.server.database.bots.conversation_by_handle", lookup),
        patch("src.server.services.thread_handles.resolve", resolve),
    ):
        content, artifact = await _call({TEAMMATE_CALL_CONFIG_KEY: "u-bo"}, target)

    send.assert_not_awaited()
    lookup.assert_not_awaited()
    resolve.assert_not_awaited()
    assert content.startswith("Not sent: this turn answers a teammate's call")
    assert artifact["status"] == "not_sent"
    assert artifact["reason"] == "teammate_call"


@pytest.mark.asyncio
async def test_any_other_turn_sends_as_before():
    send = AsyncMock(return_value=agent_messages.SendResult(_TARGET, message_id="m"))
    with (
        patch.object(agent_messages, "send", send),
        patch("src.server.services.thread_handles.shown_one", AsyncMock(return_value="ada-9976")),
    ):
        content, _ = await _call({})

    send.assert_awaited_once()
    assert content == "Sent to thread ada-9976."


def test_the_run_names_a_teammate_only_for_a_call_its_owner_did_not_make():
    teammate = mention.run_metadata(
        mention.MentionReport(
            kind="mention", thread_id="t", workspace_id="w", post_id="p", number=1,
            text="hi", caller_id="u-bo",
        )
    )
    assert mention.teammate_of(teammate, "u-alan") == "u-bo"
    assert mention.teammate_of(teammate, "u-bo") is None
    # A stamp from before it named its caller, and a turn no call opened.
    assert mention.teammate_of({mention.MENTION_RUN_META: {"post_id": "p"}}, "u-alan") is None
    assert mention.teammate_of({}, "u-alan") is None
    assert teammate_call({"configurable": {TEAMMATE_CALL_CONFIG_KEY: "u-bo"}}) == "u-bo"
    assert teammate_call({"configurable": {}}) is None
    assert teammate_call(None) is None
