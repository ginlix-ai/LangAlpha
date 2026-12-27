"""Which turns run unattended (``agent_build._answers_a_chat``): a workspace
bot's turn in its conversation for a group chat alone, where the next turn may be someone
else's, so it asks no question and starts no subagent. Its private chat is
its person's, and attended."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.group_chat import GroupBot
from src.server.services import agent_build

from tests.unit.server.thread_rows import thread_row

THREAD = "44444444-4444-4444-8444-444444444444"
HOLDER = "shared-5f193e9b-ead2-45b8-8b78-d5b8c2668cc6"
WORKSPACE_BOT = GroupBot("b-1", HOLDER, workspace_id="w-1", shared=True)


def _meta(meta):
    return patch(
        "src.server.database.conversation.get_thread_auth_meta", AsyncMock(return_value=meta)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("meta", "expected"),
    [
        (thread_row(bot_id="b-1", bot_role="conversation", bot_chat_id="c-1"), True),
        (thread_row(bot_id="b-1", bot_role="conversation", bot_member_id="u-ana"), False),
        # Started over: the mark stays, the bot is off it.
        (thread_row(bot_chat_id="c-1"), False),
        (None, False),
    ],
    ids=["group-chat", "private-chat", "started-over", "gone"],
)
async def test_only_a_workspace_bots_conversation_for_a_group_chat_is_unattended(meta, expected):
    with _meta(meta) as read:
        assert await agent_build._answers_a_chat(WORKSPACE_BOT, THREAD) is expected
    read.assert_awaited_once_with(THREAD)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bot", "thread_id"),
    [
        (None, THREAD),
        # A person's own bot keeps its conversation attended.
        (GroupBot("b-2", "u-ana"), THREAD),
        (WORKSPACE_BOT, None),
    ],
    ids=["no-bot", "persons-bot", "no-thread"],
)
async def test_any_other_turn_is_attended_with_nothing_read(bot, thread_id):
    with _meta({"bot_chat_id": "c-1"}) as read:
        assert await agent_build._answers_a_chat(bot, thread_id) is False
    read.assert_not_awaited()
