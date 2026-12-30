"""A workspace bot's conversation never opens by link: turning one on is
refused (409 ``bot_conversation``) before anything is written, turning one
off stays open, and a person's own bot's conversation shares as before."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.app.threads.sharing import update_thread_share
from src.server.models.conversation import ThreadShareRequest
from src.server.services.shared_workspaces.access import Access

HOLDER = "shared-5f19e0c2-1b5c-4c7d-9a0b-9e3f2a1d8cc6"
SHARING = "src.server.app.threads.sharing"


def _meta(owner: str, *, member: str | None = None) -> dict:
    return {
        "user_id": owner, "workspace_id": "ws-1", "group_chat": False,
        "bot_id": "b-1", "bot_role": "conversation", "bot_member_id": member,
    }


def _patched(meta: dict, owner: str, update: AsyncMock):
    return (
        patch("src.server.database.conversation.get_thread_auth_meta", AsyncMock(return_value=meta)),
        patch(
            "src.server.services.shared_workspaces.access.turn_access",
            AsyncMock(return_value=Access(owner)),
        ),
        patch(
            "src.server.services.shared_workspaces.access.thread_access",
            AsyncMock(return_value=Access(owner)),
        ),
        patch(f"{SHARING}.refuse_link_change", AsyncMock()),
        patch(f"{SHARING}.refuse_public_link_of", AsyncMock()),
        patch(f"{SHARING}.offered", AsyncMock(return_value=[])),
        patch(f"{SHARING}.get_thread_by_id", AsyncMock(return_value={**meta, "share_permissions": {}})),
        patch(f"{SHARING}.update_thread_sharing", update),
    )


async def _share(meta: dict, owner: str, on: bool, update: AsyncMock):
    from contextlib import ExitStack

    with ExitStack() as stack:
        for p in _patched(meta, owner, update):
            stack.enter_context(p)
        return await update_thread_share("t-1", ThreadShareRequest(is_shared=on), "member-1")


@pytest.mark.asyncio
@pytest.mark.parametrize("member", [None, "member-1"], ids=["group_chat", "private_chat"])
async def test_a_link_to_a_workspace_bots_conversation_is_refused(member):
    update = AsyncMock()
    with pytest.raises(HTTPException) as refused:
        await _share(_meta(HOLDER, member=member), HOLDER, True, update)
    assert refused.value.status_code == 409
    assert refused.value.detail["type"] == "bot_conversation"
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_turning_a_workspace_bots_link_off_stays_open():
    update = AsyncMock(return_value={"is_shared": False, "share_token": "tok"})
    out = await _share(_meta(HOLDER), HOLDER, False, update)
    assert out.is_shared is False
    update.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_persons_own_bot_conversation_still_shares():
    update = AsyncMock(return_value={"is_shared": True, "share_token": "tok"})
    out = await _share(_meta("member-1"), "member-1", True, update)
    assert out.is_shared is True and out.share_url == "/s/tok"


def test_the_sql_guard_names_both_kinds_of_workspace_bot_conversation():
    from src.server.database.conversation import _sql

    guard = _sql.shareable_thread("t")
    assert _sql.workspace_bot_conversation("t") in guard
    assert "t.bot_member_id IS NOT NULL" in guard and "t.bot_chat_id IS NOT NULL" in guard
