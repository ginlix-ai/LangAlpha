"""What a turn knows of the thread it runs in: a holder's thread that is a
bot's conversation is a workspace bot's, for a group chat or one person's
private chat; a person's bot's conversation is neither. A turn answering a
group chat states no sender's profile, and names no starter."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.database.shared_workspaces import SharedRow
from src.server.services.shared_workspaces import turn
from src.server.services.shared_workspaces.turn import TurnIdentity, bot_thread_kind

HOLDER = "shared-5f19e0c2-1b5c-4c7d-9a0b-9e3f2a1d8cc6"
WORKSPACE = "a1100000-0000-4000-8000-0000000000aa"
BOT = "b0b00000-0000-4000-8000-0000000000b0"
THREAD = "55555555-5555-4555-8555-555555555555"
PERSONS = {"bot_id": BOT, "bot_role": "conversation", "bot_member_id": None, "bot_chat_id": None}
CALLS = {**PERSONS, "bot_chat_id": "66666666-6666-4666-8666-666666666666"}
CHAT = {**PERSONS, "bot_member_id": "u-cy"}
ROW = SharedRow(WORKSPACE, HOLDER, "org-n", everyone=True, created_by="u-ann", share_out="members")


@pytest.mark.parametrize(
    ("owner", "meta", "kind"),
    [
        (HOLDER, CALLS, (True, True)),
        (HOLDER, CHAT, (True, False)),
        (HOLDER, {"bot_id": None, "bot_role": None}, (False, False)),
        (HOLDER, None, (False, False)),
        # A person's own bot's conversation is no workspace bot's.
        ("u-ann", PERSONS, (False, False)),
    ],
    ids=["group-chat", "private-chat", "plain-thread", "no-meta", "persons-bot"],
)
def test_the_thread_says_which_kind_of_bot_conversation_it_is(owner, meta, kind):
    assert bot_thread_kind(owner, meta) == kind


@pytest.mark.asyncio
async def test_a_thread_id_alone_is_read_for_a_shared_workspaces_thread():
    read = AsyncMock(return_value=CALLS)
    with (
        patch.object(turn.db, "shared_of_holder", AsyncMock(return_value=ROW)),
        patch("src.server.database.conversation.threads_read.get_thread_auth_meta", read),
    ):
        identity = await TurnIdentity.of("u-cy", HOLDER, thread_id=THREAD)

    read.assert_awaited_once_with(THREAD)
    assert identity.bot_conversation and identity.bot_calls


@pytest.mark.asyncio
async def test_a_persons_own_workspace_reads_nothing():
    read = AsyncMock()
    with patch("src.server.database.conversation.threads_read.get_thread_auth_meta", read):
        identity = await TurnIdentity.of("u-ann", "u-ann", thread_id=THREAD)

    read.assert_not_awaited()
    assert not identity.bot_conversation and not identity.bot_calls


@pytest.mark.asyncio
async def test_a_turn_answering_a_group_chat_states_no_senders_profile():
    with patch.object(turn.db, "shared_of_holder", AsyncMock(return_value=ROW)):
        calls = await TurnIdentity.of("u-cy", HOLDER, meta=CALLS)
        chat = await TurnIdentity.of("u-cy", HOLDER, meta=CHAT)

    profile = {"name": "Cy", "about": "Semis"}
    assert calls.stated(profile) == {}
    assert chat.stated(profile) != {}
