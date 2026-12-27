"""The statements behind a workspace bot's calls and posts
(``database/thread_posts.py``, ``database/thread_post_calls.py``): a bot
that lives in a shared workspace is called with no seat, in its own
workspace's chats by anyone who reaches the chat, in another workspace's
while that one lets members' bots in and the caller reaches both, and posts
under its caller's reach."""

from __future__ import annotations

from dataclasses import replace
import re
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from src.server.contracts.group_chat import GroupBot
from src.server.database import thread_post_calls, thread_posts
from src.server.database.thread_posts import Member, NewPost, PostRefused, Reach

THREAD = "11111111-1111-4111-8111-111111111111"
WORKSPACE = "22222222-2222-4222-8222-222222222222"
#: The workspace the bot lives in when it is not the chat's.
HOME = "55555555-5555-4555-8555-555555555555"
BOT = "33333333-3333-4333-8333-333333333333"
POST = "44444444-4444-4444-8444-444444444444"
CALL = "77777777-7777-4777-8777-777777777777"
HOLDER = "shared-6a3c1f3e-0000-4000-8000-0000000000aa"
REACH = Reach("w-holder", "org-1", ("t-1",))
CALLER = Member("u-cy", calls=(BOT,))


def _statements(mock_cursor) -> list[str]:
    return [re.sub(r"\s+", " ", c.args[0]) for c in mock_cursor.execute.call_args_list]


def _params(mock_cursor, marker: str):
    return next(
        c.args[1] for c in mock_cursor.execute.call_args_list if marker in c.args[0]
    )


def _bot(home: str = WORKSPACE, owner: str = HOLDER) -> dict:
    """A workspace bot's ``bots`` row as a call holds it (``_hold_called``)."""
    return {"user_id": owner, "workspace_id": home}


def _written(**more) -> dict:
    return {
        "post_id": POST, "post_seq": 31, "thread_id": THREAD, "author_kind": "member",
        "user_id": "u-cy", "text": "hi there", **more,
    }


@pytest.fixture(autouse=True)
def held():
    with (
        patch.object(thread_posts, "lock_reach", AsyncMock(return_value=True)) as reach,
        patch.object(thread_posts, "see_post", AsyncMock()) as seen,
        patch.object(thread_posts, "_hold_homes", AsyncMock()),
        patch.object(thread_posts, "chat_conversation", AsyncMock()) as made,
    ):
        reach.made = made
        yield reach, seen


async def _write(author=CALLER, reach=REACH, **more):
    return await thread_posts.write_post(NewPost(
        thread_id=THREAD, workspace_id=WORKSPACE, author=author, reach=reach,
        text=more.pop("text", "hi"), **more,
    ))


async def _refusal(author=CALLER, reach=REACH, **more) -> str:
    with pytest.raises(PostRefused) as caught:
        await _write(author, reach, **more)
    return caught.value.reason


#: The post, its read back and the job, after the bot is held.
_THEN = [{"post_id": POST}, _written(), {"?column?": 1}]


# -- calling a workspace bot -------------------------------------------------------


@pytest.mark.asyncio
async def test_its_own_workspaces_chat_calls_it_with_no_seat_and_no_switch(
    mock_db_connection, mock_cursor, held
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot(), *_THEN]

    assert (await _write()).created

    statements = _statements(mock_cursor)
    assert not any("bot_seats" in s for s in statements)
    # Members' bots are a switch for bots from elsewhere, never its own.
    assert not any("member_bots" in s for s in statements)
    assert any("INSERT INTO thread_post_calls" in s for s in statements)
    assert any("INSERT INTO hook_outbox" in s for s in statements)
    # The chat's own conversation with it, made before the job that names it.
    held[0].made.assert_awaited_once_with(mock_db_connection, BOT, THREAD)
    assert _params(mock_cursor, "INSERT INTO thread_posts")["to_bot"] == BOT
    # Only the writer's reach of the chat is held.
    held[0].assert_awaited_once_with(mock_db_connection, "w-holder", "u-cy", "org-1", ("t-1",))


@pytest.mark.asyncio
async def test_another_workspaces_bot_holds_the_callers_reach_of_both(
    mock_db_connection, mock_cursor, held
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot(HOME), {"member_bots": True}, *_THEN]
    judged = Member("u-cy", calls=(BOT,), revisions={HOME: 4, WORKSPACE: 2})

    with patch.object(thread_posts, "hold_access", AsyncMock()) as access:
        assert (await _write(judged)).created

    # And both workspaces as the call was judged against them.
    assert [c.args[1:] for c in access.await_args_list] == [(WORKSPACE, 2), (HOME, 4)]
    assert held[0].await_args_list == [
        call(mock_db_connection, "w-holder", "u-cy", "org-1", ("t-1",)),
        call(mock_cursor.connection, HOLDER, "u-cy", "org-1", ("t-1",)),
    ]


@pytest.mark.asyncio
async def test_another_workspaces_bot_is_refused_while_members_bots_are_off(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot(HOME), {"member_bots": False}]

    assert await _refusal() == "member_bots_off"
    assert not any("INSERT" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_another_workspaces_bot_is_refused_to_a_caller_outside_it(
    mock_db_connection, mock_cursor, held
):
    held[0].side_effect = [True, False]
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot(HOME), {"member_bots": True}]

    assert await _refusal() == "not_for_you"
    assert not any("INSERT" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
@pytest.mark.parametrize("join, held_as", [(False, "KEY SHARE"), (True, "NO KEY UPDATE")])
async def test_a_join_seats_a_workspace_bot_nowhere(
    mock_db_connection, mock_cursor, join, held_as
):
    """The bots row is held as for any call, for a join as a placing of one
    is; no seat is read or made, a workspace bot sitting nowhere."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot(), *_THEN]

    assert (await _write(Member("u-cy", calls=(BOT,), join=join))).created

    statements = _statements(mock_cursor)
    row = next(s for s in statements if "FROM bots" in s)
    assert row.endswith(f"FROM bots WHERE bot_id = %s FOR {held_as}")
    assert not any("bot_seats" in s for s in statements)


# -- a workspace bot's own post ----------------------------------------------------

SHARED = GroupBot(BOT, HOLDER, "w-bot", answers=CALL, caller="u-cy", shared=True)
CALLERS_REACH = Reach("w-holder", "org-1", ("t-1",), user_id="u-cy")
NAMED = {"name": "Atlas", "handle": "atlas"}


def _posted(*held: dict) -> list:
    return [*held, {"post_id": POST}, _written(author_kind="bot", user_id=HOLDER)]


@pytest.mark.asyncio
async def test_its_post_locks_its_callers_reach(mock_db_connection, mock_cursor, held):
    """The caller's, so a caller removed from the workspace while the turn
    ran writes nothing; the holder's own reach is the workspace's anchor."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = _posted(_bot() | NAMED)

    assert (await _write(SHARED, CALLERS_REACH)).created

    held[0].assert_awaited_once_with(mock_db_connection, "w-holder", "u-cy", "org-1", ("t-1",))


@pytest.mark.asyncio
async def test_its_post_is_refused_seat_when_its_caller_is_out(mock_db_connection, held):
    held[0].return_value = False

    assert await _refusal(SHARED, CALLERS_REACH) == "seat"


@pytest.mark.asyncio
async def test_its_post_elsewhere_holds_the_callers_reach_of_its_own_workspace(
    mock_db_connection, mock_cursor, held
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = _posted(
        _bot(HOME) | NAMED, {"member_bots": True}, {"bot_outside_calls": True}
    )

    judged = {HOME: 3, WORKSPACE: 7}
    with patch.object(thread_posts, "hold_access", AsyncMock()) as access:
        assert (await _write(SHARED, replace(CALLERS_REACH, revisions=judged))).created

    assert held[0].await_args_list[1] == call(
        mock_cursor.connection, HOLDER, "u-cy", "org-1", ("t-1",)
    )
    # As the sharing rules stood when the post was judged.
    assert {c.args[1]: c.args[2] for c in access.await_args_list} == judged


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rows", "reaches_home"),
    [
        ([None], True),
        ([_bot(owner="u-person") | NAMED], True),
        ([_bot(HOME) | NAMED, {"member_bots": False}], True),
        ([_bot(HOME) | NAMED, {"member_bots": True}], False),
        ([_bot(HOME) | NAMED, {"member_bots": True}, {"bot_outside_calls": False}], True),
    ],
    ids=[
        "no row", "a person's bot", "member_bots off", "caller out of its workspace",
        "outside calls off",
    ],
)
async def test_its_post_is_refused_seat(mock_db_connection, mock_cursor, held, rows, reaches_home):
    held[0].side_effect = [True, reaches_home]
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = rows

    assert await _refusal(SHARED, CALLERS_REACH) == "seat"
    assert not any("INSERT INTO thread_posts" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_its_post_is_written_as_its_holder_and_holds_no_seat(
    mock_db_connection, mock_cursor, held
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = _posted(_bot() | NAMED)

    assert (await _write(SHARED, CALLERS_REACH)).created

    statements = _statements(mock_cursor)
    index = next(i for i, s in enumerate(statements) if "FROM bots" in s)
    assert statements[index].endswith("WHERE bot_id = %s AND user_id = %s FOR KEY SHARE")
    assert mock_cursor.execute.call_args_list[index].args[1] == (BOT, HOLDER)
    assert not any("bot_seats" in s for s in statements)
    params = _params(mock_cursor, "INSERT INTO thread_posts")
    assert (params["kind"], params["user"], params["bot"]) == ("bot", HOLDER, BOT)
    assert (params["name"], params["handle"], params["answers"]) == ("Atlas", "atlas", CALL)
    held[1].assert_not_awaited()


# -- what a read says of a called bot ----------------------------------------------


def test_a_workspace_bots_home_is_its_live_workspace_alone():
    """Named only where the chat may be told it: the chat's own workspace,
    or for a post it wrote, while it still lives with the holder it wrote
    as (a move since names the new workspace to no one)."""
    joined = re.sub(r"\s+", " ", thread_posts.home_workspace_sql("b", "hw"))
    chat_own = (
        "hw.workspace_id = (SELECT ct.workspace_id FROM conversation_threads ct"
        " WHERE ct.conversation_thread_id = p.thread_id)"
    )
    assert joined == (
        "LEFT JOIN workspaces hw ON hw.workspace_id = b.workspace_id"
        f" AND b.user_id LIKE 'shared-%%' AND hw.status <> 'deleted' AND {chat_own}"
    )
    written = re.sub(r"\s+", " ", thread_posts.home_workspace_sql("b", "hw", written_as="p.user_id"))
    assert written.endswith(f"AND ({chat_own} OR b.user_id = p.user_id)")
    flat = re.sub(r"\s+", " ", thread_posts._POST_SELECT)
    assert "aw.workspace_id::text AS bot_home_workspace_id" in flat
    assert "qw.workspace_id::text AS quote_bot_home_workspace_id" in flat
    assert "'home_workspace_id', cw.workspace_id::text" in flat
    assert "owner_kind" not in flat


# -- refused calls -----------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("rowcount, expected", [(1, True), (0, False)])
async def test_refuse_sets_the_refusal_of_one_call(mock_db_connection, rowcount, expected):
    mock_db_connection.execute.return_value = MagicMock(rowcount=rowcount)

    got = await thread_post_calls.refuse(POST, BOT, {"type": "quota", "message": "No credits"})

    assert got is expected
    (call,) = mock_db_connection.execute.call_args_list
    sql, params = call.args
    assert re.sub(r"\s+", " ", sql) == (
        "UPDATE thread_post_calls SET refusal = %s WHERE post_id = %s AND bot_id = %s"
    )
    assert params[0].obj == {"type": "quota", "message": "No credits"}
    assert params[1:] == (POST, BOT)


@pytest.mark.asyncio
async def test_refused_calls_reads_the_callers_own_refused_calls(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = [{"post_id": POST, "refusal": {"type": "quota"}}]

    got = await thread_post_calls.refused_calls(THREAD, "u-cy")

    assert got == [{"post_id": POST, "refusal": {"type": "quota"}}]
    (sql,) = _statements(mock_cursor)
    assert "p.author_kind = 'member'" in sql
    assert "p.user_id = %(caller)s" in sql
    assert "k.refusal IS NOT NULL" in sql
    params = _params(mock_cursor, "k.refusal IS NOT NULL")
    assert (params["thread"], params["caller"]) == (THREAD, "u-cy")


@pytest.mark.asyncio
async def test_refused_calls_of_a_malformed_thread_id_touch_no_database(
    mock_db_connection, mock_cursor
):
    assert await thread_post_calls.refused_calls("not-a-uuid", "u-cy") == []
    mock_cursor.execute.assert_not_called()


@pytest.mark.asyncio
async def test_open_calls_leave_out_a_call_that_was_refused(mock_db_connection, mock_cursor):
    await thread_post_calls.open_calls(THREAD)

    (sql,) = _statements(mock_cursor)
    assert "k.refusal IS NULL" in sql
