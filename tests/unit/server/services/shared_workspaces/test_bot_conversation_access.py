"""A workspace bot's conversations, as the workspace's people reach them.

What the app relies on: both are threads of the bot's shared workspace,
answered by its thread rule as any other (one for a chat of its own shared
with the workspace, a private chat kept private by the person who opened it), and
nobody manages either: a manager's act there is refused with
``bot_conversation``, while any other thread of the workspace takes its
manager as before.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.database.shared_workspaces import SharedRow
from src.server.services.shared_workspaces import access
from src.server.services.shared_workspaces.access import (
    Access,
    NoAccess,
    SharedAccess,
    thread_access,
)
from tests.unit.server.thread_rows import thread_row

pytestmark = pytest.mark.asyncio

ORG = "org-n"
HOLDER = "shared-5f19e0c2-1b5c-4c7d-9a0b-9e3f2a1d8cc6"
WORKSPACE = "a1100000-0000-4000-8000-0000000000aa"
BOT = "b0b00000-0000-4000-8000-0000000000b0"
THREAD = "55555555-5555-4555-8555-555555555555"
ROW = SharedRow(WORKSPACE, HOLDER, ORG, everyone=True, created_by="u-ann", share_out="members")
#: One for a chat of its workspace, a private chat with ``u-cy``, and a thread of no bot's.
CALLS = thread_row(
    user_id=HOLDER, workspace_id=WORKSPACE, bot_id=BOT, bot_role="conversation",
    bot_chat_id="66666666-6666-4666-8666-666666666666", workspace_shared_at="2026-12-20",
)
CHAT = {**CALLS, "bot_chat_id": None, "bot_member_id": "u-cy"}
PLAIN = thread_row(user_id=HOLDER, workspace_id=WORKSPACE)


def _reached(caller: str, role: str = "member") -> Access:
    return Access(HOLDER, SharedAccess(ROW, caller, role))


def _world(caller: str, *, role: str = "member", hidden: bool = False):
    return (
        patch.object(access, "shared_access", AsyncMock(return_value=_reached(caller, role))),
        patch.object(
            access.thread_reach, "hidden", AsyncMock(return_value={THREAD} if hidden else set())
        ),
    )


async def _access(caller: str, meta: dict, *, manage: bool = False, **world) -> Access:
    shared, hidden = _world(caller, **world)
    with shared, hidden:
        return await thread_access(THREAD, caller, meta=meta, manage=manage)


@pytest.mark.parametrize("meta", [CALLS, CHAT], ids=["group-chat", "private-chat"])
async def test_a_member_reaches_it_as_any_thread_of_the_workspace(meta):
    found = await _access("u-cy", meta)

    assert found.is_shared and found.owner_id == HOLDER
    assert found.shared.workspace_id == WORKSPACE


async def test_someone_elses_private_chat_is_no_thread_at_all():
    with pytest.raises(NoAccess) as refused:
        await _access("u-dee", CHAT, hidden=True)

    assert refused.value.status_code == 404


@pytest.mark.parametrize("meta", [CALLS, CHAT], ids=["group-chat", "private-chat"])
async def test_nobody_manages_a_bots_conversation(meta):
    with pytest.raises(NoAccess) as refused:
        await _access("u-cy", meta, manage=True, role="manager")

    assert refused.value.status_code == 403
    assert refused.value.detail["type"] == "bot_conversation"


async def test_a_manager_still_manages_the_workspaces_other_threads():
    found = await _access("u-cy", PLAIN, manage=True, role="manager")

    assert found.shared.may_manage


async def test_a_member_is_refused_management_as_before():
    shared, hidden = _world("u-cy")
    with shared, hidden, patch.object(access, "acts_as_manager", AsyncMock(return_value=False)):
        with pytest.raises(NoAccess) as refused:
            await thread_access(THREAD, "u-cy", meta=PLAIN, manage=True)

    assert refused.value.detail["type"] == access.MANAGER_ONLY
