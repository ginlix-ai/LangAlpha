"""Making a group chat and listing them (``thread_posts/group_chats.py``):
who may make one, that it starts shared and flagged, and how many bots may
be called in each."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.database.shared_workspaces import SharedRow
from src.server.services.shared_workspaces.access import Access, SharedAccess
from src.server.services.thread_posts import group_chats

WS = "22222222-2222-4222-8222-222222222222"
ME = "u-me"
CHAT_A, CHAT_B = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"


def _access(member_bots: bool = True, shared: bool = True) -> Access:
    if not shared:
        return Access(ME)
    row = SharedRow(WS, "holder", "org-1", False, ME, "members", member_bots=member_bots)
    return Access("holder", SharedAccess(row, ME, "member"))


@pytest.fixture
def made():
    now = datetime.now(timezone.utc)
    row = {"msg_type": "agent", "subagents_allowed": None, "created_at": now, "updated_at": now}
    with (
        patch.object(group_chats, "get_workspace", AsyncMock(return_value={"workspace_id": WS})),
        patch.object(group_chats.seats, "may_act", AsyncMock(return_value=True)),
        patch.object(group_chats, "create_thread", AsyncMock(return_value=row)) as create,
        patch("src.server.services.thread_handles.issue_new", AsyncMock()),
        patch.object(group_chats, "publish_user_event", AsyncMock()) as publish,
    ):
        yield create, publish


async def _status(call) -> tuple[int, object]:
    with pytest.raises(HTTPException) as caught:
        await call
    return caught.value.status_code, caught.value.detail


@pytest.mark.asyncio
async def test_a_group_chat_is_made_shared_flagged_and_told_to_the_organization(made):
    create, publish = made
    with patch.object(group_chats.access, "workspace_access", AsyncMock(return_value=_access())):
        got = await group_chats.create_group_chat(ME, WS, "  Semis   desk ")

    assert got.group_chat and got.title == "Semis desk" and got.workspace_id == WS
    kwargs = create.await_args.kwargs
    assert kwargs["group_chat"] is True and kwargs["created_by"] == ME
    assert kwargs["current_status"] == "completed"
    (owner, event), extra = publish.await_args
    assert owner is None and extra == {"shared_org": "org-1"}
    assert event["group_chat"] is True and event["thread_id"] == got.thread_id


@pytest.mark.asyncio
async def test_a_workspace_that_is_not_shared_has_no_group_chats(made):
    with patch.object(group_chats.access, "workspace_access", AsyncMock(return_value=_access(shared=False))):
        status, detail = await _status(group_chats.create_group_chat(ME, WS, "x"))
    assert (status, detail["type"]) == (400, "not_in_shared_workspace")
    made[0].assert_not_awaited()


@pytest.mark.asyncio
async def test_a_person_with_bots_off_makes_none(made):
    with (
        patch.object(group_chats.access, "workspace_access", AsyncMock(return_value=_access())),
        patch.object(group_chats.seats, "may_act", AsyncMock(return_value=False)),
    ):
        status, detail = await _status(group_chats.create_group_chat(ME, WS, "x"))
    assert (status, detail["type"]) == (403, "bots_off")
    made[0].assert_not_awaited()


@pytest.mark.asyncio
async def test_a_workspace_that_keeps_members_bots_out_takes_no_new_group_chat(made):
    with patch.object(group_chats.access, "workspace_access", AsyncMock(return_value=_access(member_bots=False))):
        status, detail = await _status(group_chats.create_group_chat(ME, WS, "x"))
    assert (status, detail["type"]) == (403, "member_bots_off")
    made[0].assert_not_awaited()


@pytest.mark.asyncio
async def test_each_chat_counts_the_bots_added_to_it_not_those_in_every_chat():
    rows = [{"conversation_thread_id": CHAT_A}, {"conversation_thread_id": CHAT_B}]
    seats = [
        {"bot_id": "b1", "thread_id": None},
        {"bot_id": "b1", "thread_id": None},
        {"bot_id": "b2", "thread_id": CHAT_A},
        {"bot_id": "b3", "thread_id": CHAT_A},
    ]
    with (
        patch.object(group_chats.access, "workspace_access", AsyncMock(return_value=_access())),
        patch.object(group_chats, "get_workspace", AsyncMock(return_value={"workspace_id": WS})),
        patch.object(group_chats, "group_chats_for_member", AsyncMock(return_value=(rows, 2))),
        patch.object(group_chats.seats_db, "seats_on_workspace", AsyncMock(return_value=seats)) as read,
        patch.object(group_chats.seats, "counting", AsyncMock(side_effect=lambda s: s)),
        patch.object(group_chats.seats, "may_read", return_value=True),
    ):
        got, total, bots = await group_chats.list_group_chats(ME, WS, limit=20, offset=0)

    assert (got, total) == (rows, 2)
    assert bots == {CHAT_A: 2, CHAT_B: 0}
    read.assert_awaited_once()


@pytest.mark.asyncio
async def test_with_the_feature_off_the_list_is_empty_as_its_chats_routes_are_gone():
    """Chats made while it was on stay, but open none of their routes, so the
    list shows none of them; nothing is read, the workspace included."""
    with (
        patch.object(group_chats.seats, "may_read", return_value=False),
        patch.object(group_chats.access, "workspace_access", AsyncMock()) as reach,
        patch.object(group_chats, "group_chats_for_member", AsyncMock()) as listed,
    ):
        assert await group_chats.list_group_chats(ME, WS, limit=20, offset=0) == ([], 0, {})
    reach.assert_not_awaited()
    listed.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_empty_list_reads_no_seats():
    with (
        patch.object(group_chats.access, "workspace_access", AsyncMock(return_value=_access())),
        patch.object(group_chats, "get_workspace", AsyncMock(return_value={"workspace_id": WS})),
        patch.object(group_chats, "group_chats_for_member", AsyncMock(return_value=([], 0))) as listed,
        patch.object(group_chats.seats_db, "seats_on_workspace", AsyncMock()) as read,
        patch.object(group_chats.seats, "may_read", return_value=True),
    ):
        assert await group_chats.list_group_chats(ME, WS, limit=20, offset=0) == ([], 0, {})
    listed.assert_awaited_once()
    read.assert_not_awaited()
