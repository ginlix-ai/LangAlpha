"""Workspace bots (``services/bots/shared.py``): made in a shared workspace
by those it lets make them, under its holder; changed, reset, moved and
deleted by its editors alone; and each person's private chat opened once.
The database layer is mocked, as the person's bot tests mock it, and each
viewer is handed its access to the workspaces up front."""

from __future__ import annotations

from dataclasses import replace
from typing import Optional
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import bots as bots_db
from src.server.database.conversation.threads_write import BotConversation
from src.server.database.shared_workspaces import SharedRow
from src.server.models.workspace_bot import WorkspaceBotCreateIn, WorkspaceBotUpdateIn
from src.server.services.bots import shared
from src.server.services.bots.shared_rights import Viewer
from src.server.services.shared_workspaces.access import SharedAccess
from tests.unit.server.services.bots.test_shared_rights import ME, ORG, viewer as _member

HOLDER = "shared-5f193e9b-ead2-45b8-8b78-d5b8c2668cc6"
OTHER_HOLDER = "shared-0d6c2b1e-4a33-4c2f-9e41-2f7a8a0b9c11"
BOT_ID = "22222222-2222-4222-8222-222222222222"
WS = "55555555-5555-4555-8555-555555555555"
WS2 = "77777777-7777-4777-8777-777777777777"
THREAD = "44444444-4444-4444-8444-444444444444"
ROW = SharedRow(WS, HOLDER, ORG, everyone=True, created_by="user-0", share_out="members")
ROW2 = SharedRow(WS2, OTHER_HOLDER, ORG, everyone=True, created_by="user-0", share_out="members")


def viewer(*rows: SharedRow, manages: bool = False) -> Viewer:
    """A viewer who reaches ``rows`` (``ROW`` by default), managing them or not."""
    who = _member()
    for row in rows or (ROW,):
        who._reached[row.workspace_id] = SharedAccess(row, ME, "manager" if manages else "member")
        who._manages[row.workspace_id] = manages
    return who


def _bot(**overrides):
    row = {
        "bot_id": BOT_ID, "user_id": HOLDER, "name": "Desk", "handle": "desk",
        "reach": "workspace", "workspace_id": WS, "created_by": "user-2",
    }
    row.update(overrides)
    return row


def _found(row: Optional[dict] = None):
    return patch.object(shared.db, "get_workspace_bot", AsyncMock(return_value=row or _bot()))


def _refusal(e: pytest.ExceptionInfo) -> tuple[int, str]:
    return e.value.status_code, e.value.detail["type"]


def _body(**overrides) -> WorkspaceBotCreateIn:
    body = {"workspace_id": WS, "name": "Desk", "handle": "desk", "description": "Answer the desk."}
    body.update(overrides)
    return WorkspaceBotCreateIn.model_validate(body)


# -- making one ------------------------------------------------------------------


@pytest.fixture(autouse=True)
def logged():
    with patch.object(shared.activity, "record") as record:
        yield record


@pytest.fixture
def making(mock_db_connection):
    with (
        patch.object(shared.bots_db, "hold_live_workspace", AsyncMock()),
        patch.object(shared.shared_db, "hold_access", AsyncMock()),
        patch.object(shared.bots_db, "insert_bot", AsyncMock()) as made,
        patch.object(shared.bots_db, "get_bot", AsyncMock(return_value=_bot(created_by=ME))),
        patch.object(shared, "create_thread", AsyncMock()) as thread,
        patch.object(shared, "require_selectable_model", AsyncMock()),
    ):
        made.thread = thread
        yield made


@pytest.mark.asyncio
async def test_a_workspace_bot_is_made_under_its_workspaces_holder_by_its_maker(making, logged):
    row = await shared.create_bot(viewer(), _body(model="m-1", effort="high"))
    assert row["bot_id"] == BOT_ID
    kw = making.await_args.kwargs
    # The holder's bot, living in that workspace, with the model on its row.
    assert (kw["user_id"], kw["reach"], kw["workspace_id"]) == (HOLDER, "workspace", WS)
    assert (kw["llm_model"], kw["reasoning_effort"]) == ("m-1", "high")
    # Its maker is kept: they edit it while they still reach the workspace.
    assert kw["created_by"] == ME
    # It has no conversation until a chat calls it or someone opens one.
    making.thread.assert_not_awaited()
    (actor, action), said = logged.call_args.args, logged.call_args.kwargs
    assert (actor, action.value, said["workspace_id"]) == (ME, "workspace_bot.created", WS)
    assert said["detail"] == {"name": "Desk", "handle": "desk"}


@pytest.mark.asyncio
async def test_where_managers_make_its_bots_a_member_is_refused_before_anything_is_made(making):
    with pytest.raises(HTTPException) as e:
        await shared.create_bot(viewer(replace(ROW, bot_makers="managers")), _body())
    assert _refusal(e) == (403, "bot_makers_managers")
    making.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_workspace_the_caller_does_not_reach_is_not_found():
    who = viewer()
    who._reached[WS2] = None
    with pytest.raises(HTTPException) as e:
        await shared.create_bot(who, _body(workspace_id=WS2))
    assert _refusal(e) == (404, "workspace_not_found")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "expected"),
    [(bots_db.HandleTaken("desk"), (409, "handle_taken")), (bots_db.WorkspaceGone(), (404, "workspace_not_found"))],
    ids=["handle-taken", "workspace-gone"],
)
async def test_a_refused_insert_is_answered_by_its_type(making, logged, raised, expected):
    making.side_effect = raised
    with pytest.raises(HTTPException) as e:
        await shared.create_bot(viewer(), _body())
    assert _refusal(e) == expected
    logged.assert_not_called()


@pytest.mark.asyncio
async def test_the_model_is_checked_against_the_makers_own_before_anything_is_made(making):
    refused = HTTPException(status_code=400, detail={"type": "model_unavailable", "message": "no"})
    with (
        patch.object(shared, "require_selectable_model", AsyncMock(side_effect=refused)) as check,
        pytest.raises(HTTPException) as e,
    ):
        await shared.create_bot(viewer(), _body(model="nope"))
    assert e.value.detail["type"] == "model_unavailable"
    check.assert_awaited_once_with(ME, "nope")
    making.assert_not_awaited()


# -- finding and editing one -----------------------------------------------------


@pytest.mark.asyncio
async def test_a_bot_of_a_workspace_the_caller_does_not_reach_is_not_found():
    who = viewer()
    who._reached[WS] = None
    with _found(), pytest.raises(HTTPException) as e:
        await shared.get_bot(who, BOT_ID)
    assert _refusal(e) == (404, "bot_not_found")


@pytest.mark.asyncio
async def test_a_row_held_by_another_holder_is_no_bot_of_that_workspace():
    with _found(_bot(user_id=OTHER_HOLDER)), pytest.raises(HTTPException) as e:
        await shared.get_bot(viewer(), BOT_ID)
    assert _refusal(e) == (404, "bot_not_found")


@pytest.mark.asyncio
async def test_a_member_who_did_not_make_it_reads_it_but_changes_nothing():
    changed = AsyncMock()
    with _found(), patch.object(shared.bots, "update_bot", changed):
        assert (await shared.get_bot(viewer(), BOT_ID))["bot_id"] == BOT_ID
        with pytest.raises(HTTPException) as e:
            await shared.update_bot(viewer(), BOT_ID, WorkspaceBotUpdateIn(name="New"))
    assert _refusal(e) == (403, "not_bot_editor")
    changed.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("made_by", "manages"), [(ME, False), ("user-2", True)], ids=["maker", "manager"])
async def test_its_maker_or_a_manager_deletes_it_as_the_holders_bot(logged, made_by, manages):
    with _found(_bot(created_by=made_by)), patch.object(shared.bots, "delete_bot", AsyncMock()) as gone:
        await shared.delete_bot(viewer(manages=manages), BOT_ID)
    gone.assert_awaited_once_with(HOLDER, BOT_ID)
    assert logged.call_args.args[1].value == "workspace_bot.deleted"


@pytest.mark.asyncio
async def test_a_tuning_change_is_set_on_every_conversation_of_it(logged):
    with (
        _found(_bot(created_by=ME)),
        patch.object(shared, "require_selectable_model", AsyncMock()),
        patch.object(shared.db, "set_tuning", AsyncMock()) as tuned,
        patch.object(shared.bots, "update_bot", AsyncMock()) as own,
    ):
        await shared.update_bot(viewer(), BOT_ID, WorkspaceBotUpdateIn(model="m-1", effort="high"))
    # Keyed by where its editor was found one, so a move since changes nothing.
    tuned.assert_awaited_once_with(BOT_ID, HOLDER, WS, llm_model="m-1", reasoning_effort="high")
    own.assert_not_awaited()
    assert logged.call_args.args[1].value == "workspace_bot.updated"
    # Which fields, never what they were set to.
    assert logged.call_args.kwargs["detail"]["changed"] == ["effort", "model"]


@pytest.mark.asyncio
async def test_a_tuning_change_after_a_move_is_not_found():
    with (
        _found(_bot(created_by=ME)),
        patch.object(shared, "require_selectable_model", AsyncMock()),
        patch.object(shared.db, "set_tuning", AsyncMock(side_effect=shared.db.BotGone)),
        pytest.raises(HTTPException) as e,
    ):
        await shared.update_bot(viewer(), BOT_ID, WorkspaceBotUpdateIn(model="m-1"))
    assert _refusal(e) == (404, "bot_not_found")


@pytest.mark.asyncio
async def test_a_create_whose_rule_changed_meanwhile_is_refused(making):
    """``bot_makers`` turned to managers after ``require_make`` read it
    advances the revision, which the create holds at its commit."""
    from src.server.database import shared_workspaces as shared_db

    with (
        patch.object(shared.shared_db, "hold_access", AsyncMock(side_effect=shared_db.AccessChanged)),
        pytest.raises(HTTPException) as e,
    ):
        await shared.create_bot(viewer(), _body())
    assert _refusal(e) == (409, "workspace_access_changed")
    making.assert_not_awaited()


@pytest.fixture
def storing(mock_db_connection):
    """An upload up to its write, which holds what it is given to hold."""
    from src.server.services.bots import avatar

    async def write(user_id, bot_id, photo, *, hold):
        await hold(mock_db_connection)
        return _bot(settings={"avatar": photo}), None

    with (
        patch.object(avatar, "require_storage"),
        patch.object(avatar.bots, "get_bot", AsyncMock(return_value=_bot())),
        patch.object(avatar.storage, "upload_bytes", return_value=True),
        patch.object(avatar.storage, "get_public_url", side_effect=lambda key: f"https://files/{key}"),
        patch.object(avatar, "drop_photo", AsyncMock()) as dropped,
        patch.object(avatar.bots_db, "get_bot_look_locked", AsyncMock(return_value=None)),
        patch.object(avatar.bots, "set_avatar", AsyncMock(side_effect=write)) as wrote,
        patch.object(shared.bots_db, "hold_live_workspace", AsyncMock()),
        patch.object(shared.shared_db, "hold_access", AsyncMock()) as held,
    ):
        wrote.held, wrote.dropped = held, dropped
        yield wrote


PNG = AsyncMock(return_value=b"\x89PNG\r\n\x1a\n" + b"\0" * 8)


@pytest.mark.asyncio
async def test_a_photo_is_written_under_the_rights_read_once_it_is_in(storing, logged, mock_db_connection):
    now = viewer(replace(ROW, access_revision=7), manages=True)
    with _found(), patch.object(shared, "viewer_for", AsyncMock(return_value=now)):
        await shared.set_photo(viewer(manages=True), BOT_ID, PNG)
    storing.held.assert_awaited_once_with(mock_db_connection, WS, 7)
    assert logged.call_args.kwargs["detail"]["changed"] == ["photo"]


@pytest.mark.asyncio
async def test_an_editor_demoted_while_the_photo_uploads_changes_nothing(storing, logged):
    with _found(), patch.object(shared, "viewer_for", AsyncMock(return_value=viewer())):
        with pytest.raises(HTTPException) as e:
            await shared.set_photo(viewer(manages=True), BOT_ID, PNG)
    assert _refusal(e) == (403, "not_bot_editor")
    storing.assert_not_awaited()
    logged.assert_not_called()


@pytest.mark.asyncio
async def test_rights_changed_as_the_photo_is_stored_refuse_it_and_drop_the_file(storing, logged):
    storing.held.side_effect = shared.shared_db.AccessChanged
    with _found(), patch.object(shared, "viewer_for", AsyncMock(return_value=viewer(manages=True))):
        with pytest.raises(HTTPException) as e:
            await shared.set_photo(viewer(manages=True), BOT_ID, PNG)
    assert _refusal(e) == (409, "workspace_access_changed")
    storing.dropped.assert_awaited_once()
    logged.assert_not_called()


@pytest.mark.asyncio
async def test_only_an_editor_writes_its_memory_and_anyone_it_reaches_reads_it(mock_db_connection):
    held = AsyncMock(return_value={})
    with _found(), patch.object(shared.db, "hold_for_chat", held):
        assert await shared.memory_of(viewer(), BOT_ID) == (HOLDER, WS)
        with pytest.raises(HTTPException) as e:
            async with shared.memory_write(viewer(), BOT_ID, WS):
                pass
        assert _refusal(e) == (403, "not_bot_editor")
        async with shared.memory_write(viewer(manages=True), BOT_ID, WS) as where:
            assert where == (HOLDER, WS)
    # Held in its workspace while the write lands, so a move waits for it.
    held.assert_awaited_once_with(mock_db_connection, BOT_ID, HOLDER, WS)


@pytest.mark.asyncio
async def test_a_memory_draft_of_the_workspace_it_moved_from_is_refused(mock_db_connection):
    """An editor's draft read in WS, saved after the bot moved to WS2, never
    replaces WS2's memory: refused before anything is held."""
    held = AsyncMock()
    moved = _bot(workspace_id=WS2, user_id=OTHER_HOLDER)
    with _found(moved), patch.object(shared.db, "hold_for_chat", held):
        with pytest.raises(HTTPException) as e:
            async with shared.memory_write(viewer(ROW, ROW2, manages=True), BOT_ID, WS):
                raise AssertionError("wrote the memory of the workspace it moved to")
    assert _refusal(e) == (409, "bot_moved")
    held.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("write", "code"), [
    (lambda v: shared.memory_write(v, BOT_ID, WS), "bot_moved"),
    # The bot's own moves with it: a code the page keeps the draft on.
    (lambda v: shared.own_memory_write(v, BOT_ID), "workspace_access_changed"),
], ids=["workspace", "own"])
async def test_a_move_landing_between_the_read_and_the_hold_refuses_the_write(mock_db_connection, write, code):
    held = AsyncMock(side_effect=shared.db.BotGone)
    with _found(), patch.object(shared.db, "hold_for_chat", held):
        with pytest.raises(HTTPException) as e:
            async with write(viewer(manages=True)):
                raise AssertionError("wrote after the move")
    assert _refusal(e) == (409, code)


# -- reset -----------------------------------------------------------------------


OLD = [{"thread_id": THREAD, "workspace_id": WS}, {"thread_id": BOT_ID, "workspace_id": WS}]


@pytest.mark.asyncio
async def test_a_reset_while_a_call_waits_is_busy_and_changes_nothing(mock_db_connection, logged):
    with (
        _found(_bot(created_by=ME)),
        patch.object(shared.db, "reset_chats", AsyncMock(side_effect=shared.db.BotBusy())),
        pytest.raises(HTTPException) as e,
    ):
        await shared.reset_conversation(viewer(), BOT_ID)
    assert _refusal(e) == (409, "bot_busy")
    logged.assert_not_called()


@pytest.mark.asyncio
async def test_a_reset_ends_what_archiving_each_chats_conversation_ends_and_makes_none(
    mock_db_connection, logged
):
    with (
        _found(_bot(created_by=ME)),
        patch.object(shared.db, "reset_chats", AsyncMock(return_value=OLD)) as reset,
        patch.object(shared, "create_thread", AsyncMock()) as made,
        patch("src.server.services.thread_archive.thread_archived", AsyncMock()) as archived,
    ):
        await shared.reset_conversation(viewer(), BOT_ID)
    reset.assert_awaited_once_with(mock_db_connection, BOT_ID, HOLDER)
    assert [c.kwargs["thread_id"] for c in archived.await_args_list] == [THREAD, BOT_ID]
    made.assert_not_awaited()
    assert logged.call_args.kwargs["detail"]["changed"] == ["conversations"]


# -- move ------------------------------------------------------------------------


@pytest.fixture
def moving(mock_db_connection):
    with (
        _found(_bot(created_by=ME)),
        patch.object(shared.db, "move_bot", AsyncMock(return_value=OLD)) as moved,
        patch.object(shared, "create_thread", AsyncMock()) as made,
        patch("src.server.services.thread_archive.thread_archived", AsyncMock()) as archived,
    ):
        yield moved, made, mock_db_connection, archived


@pytest.mark.asyncio
async def test_a_move_rewrites_its_holder_and_leaves_its_conversations_behind(moving, logged):
    moved, made, conn, archived = moving
    await shared.move_bot(viewer(ROW, ROW2), BOT_ID, WS2)
    # Held at the revision its mover's right to make bots there was read at.
    moved.assert_awaited_once_with(
        conn, BOT_ID, HOLDER, WS2, OTHER_HOLDER, target_revision=ROW2.access_revision
    )
    # What archiving each conversation ends is ended, and none is made anew.
    assert [c.kwargs["thread_id"] for c in archived.await_args_list] == [THREAD, BOT_ID]
    made.assert_not_awaited()
    assert logged.call_args.args[1].value == "workspace_bot.moved"
    assert logged.call_args.kwargs["workspace_id"] == WS2
    assert logged.call_args.kwargs["detail"]["from_workspace_id"] == WS


@pytest.mark.asyncio
async def test_a_move_to_its_own_workspace_changes_nothing(moving):
    moved, made, _, _ = moving
    row = await shared.move_bot(viewer(), BOT_ID, WS)
    assert row["bot_id"] == BOT_ID
    moved.assert_not_awaited()
    made.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_move_needs_the_right_to_make_bots_in_the_target(moving):
    moved, _, _, _ = moving
    with pytest.raises(HTTPException) as e:
        await shared.move_bot(viewer(ROW, replace(ROW2, bot_makers="managers")), BOT_ID, WS2)
    assert _refusal(e) == (403, "bot_makers_managers")
    who = viewer()
    who._reached[WS2] = None
    with pytest.raises(HTTPException) as e:
        await shared.move_bot(who, BOT_ID, WS2)
    assert _refusal(e) == (404, "workspace_not_found")
    moved.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "expected"),
    [
        (shared.db.BotBusy(), (409, "bot_busy")),
        (bots_db.HandleTaken("desk"), (409, "handle_taken")),
        (bots_db.WorkspaceGone(), (404, "workspace_not_found")),
    ],
    ids=["busy", "handle-taken", "workspace-gone"],
)
async def test_a_refused_move_is_answered_by_its_type(moving, raised, expected):
    moved, made, _, _ = moving
    moved.side_effect = raised
    with pytest.raises(HTTPException) as e:
        await shared.move_bot(viewer(ROW, ROW2), BOT_ID, WS2)
    assert _refusal(e) == expected
    made.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_an_editor_moves_it(moving):
    moved, _, _, _ = moving
    with _found(_bot()), pytest.raises(HTTPException) as e:
        await shared.move_bot(viewer(ROW, ROW2), BOT_ID, WS2)
    assert _refusal(e) == (403, "not_bot_editor")
    moved.assert_not_awaited()


# -- private chats ---------------------------------------------------------------


CALLEE = {"bot_id": BOT_ID, "holder_id": HOLDER, "workspace_id": WS, "name": "Desk"}


@pytest.mark.asyncio
async def test_a_private_chat_is_made_once_as_the_persons_own_thread(mock_db_connection):
    with (
        patch.object(shared.db, "callees", AsyncMock(return_value={BOT_ID: CALLEE})),
        patch.object(shared.db, "private_chat_of", AsyncMock(return_value=None)),
        patch.object(shared.db, "hold_for_chat", AsyncMock(return_value={"llm_model": "m-1"})),
        patch.object(shared, "create_thread", AsyncMock()) as made,
        patch.object(shared, "issue_new", AsyncMock()),
    ):
        found = await shared.open_chat(viewer(), BOT_ID)
    assert found["workspace_id"] == WS
    kw = made.await_args.kwargs
    # Theirs, kept private, on the model its editors picked.
    assert (kw["created_by"], kw["llm_model"]) == (ME, "m-1")
    assert kw["bot"] == BotConversation(BOT_ID, member_id=ME)


@pytest.mark.asyncio
async def test_an_open_chat_is_returned_as_it_is():
    chat = {"thread_id": THREAD, "workspace_id": WS}
    with (
        patch.object(shared.db, "callees", AsyncMock(return_value={BOT_ID: CALLEE})),
        patch.object(shared.db, "private_chat_of", AsyncMock(return_value=chat)),
        patch.object(shared, "create_thread", AsyncMock()) as made,
    ):
        assert await shared.open_chat(viewer(), BOT_ID) == chat
    made.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_holder_or_someone_out_of_its_workspace_has_no_chat_with_it():
    outside = viewer()
    outside._reached[WS] = None
    holder = viewer()
    holder.user_id = HOLDER
    with patch.object(shared.db, "callees", AsyncMock(return_value={BOT_ID: CALLEE})):
        for who in (outside, holder):
            with pytest.raises(HTTPException) as e:
                await shared.open_chat(who, BOT_ID)
            assert _refusal(e) == (404, "bot_not_found")
