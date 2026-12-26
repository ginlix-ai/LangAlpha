"""Bots in shared workspaces and the posts of their group chats, against
real PostgreSQL.

The Semis desk lists Maya (a manager) and Lee and names the Semis team,
where Teo is; Ray is in the organization and does not reach it. Maya and
Lee each have a bot. The desk has two group chats, a regular thread shared
with it and one Maya keeps private. A bot sits on the whole desk or in some
of its group chats, never both. A seat counts only while its owner reaches
the desk (read from their account each time), the desk lets members' bots
in, and a chat's seat only while its thread is a group chat of the desk; a
post lands in a group chat alone and follows its bot's seat, and a group
chat stays shared with the desk.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

ORG, TEAM = "org-seats", "team-semis"
MAYA, LEE, TEO, RAY = "st-maya", "st-lee", "st-teo", "st-ray"
HOLDER = "shared-00000000-0000-4000-8000-0000000000ee"


@pytest.fixture(autouse=True)
def _tuple_rows(patched_get_db_connection, monkeypatch):
    # Tuple rows, as the app's pool hands them, so a positional read shows.
    from tests.integration.test_steer_outbox_db import _app_rows

    _app_rows(monkeypatch)


@pytest.fixture
def accounts(monkeypatch):
    """Each person's place as the auth service would answer it, which a test
    changes to take someone out; the feature on for all of them."""
    from src.server.services import account, membership
    from src.server.services.account_contract import Team
    from src.server.services.bots import seats
    from src.server.services.shared_workspaces import access

    known = {
        MAYA: access.Seat(ORG),
        LEE: access.Seat(ORG),
        RAY: access.Seat(ORG),
        TEO: access.Seat(ORG, (Team(TEAM, "Semis", "member"),)),
    }

    async def caller_seat(caller):
        return known.get(caller)

    monkeypatch.setattr(access, "caller_seat", caller_seat)
    monkeypatch.setattr(membership, "teams_door_open", lambda: True)
    monkeypatch.setattr(seats, "is_feature_enabled_system", lambda _feature: True)
    monkeypatch.setattr(seats, "user_feature_enabled", AsyncMock(return_value=True))
    monkeypatch.setattr(account, "active_in", AsyncMock(return_value=True))
    return known


@pytest.fixture
def feed(monkeypatch):
    from src.server.services.thread_posts import service

    published = AsyncMock()
    monkeypatch.setattr(service, "publish_user_event", published)
    return published


async def _seed(conn) -> SimpleNamespace:
    ws = uuid.uuid4()
    shared, private, other, open_ = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    mira, lex = uuid.uuid4(), uuid.uuid4()
    async with conn.cursor() as cur:
        for uid in (MAYA, LEE, TEO, RAY):
            await cur.execute(
                "INSERT INTO users (user_id, name) VALUES (%s, %s)", (uid, uid.title())
            )
        await cur.execute(
            "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", (HOLDER,)
        )
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
            " VALUES (%s, %s, 'Semis desk', 'desk', 'running')",
            (ws, HOLDER),
        )
        await cur.execute(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by)"
            " VALUES (%s, %s, %s, %s)",
            (ws, HOLDER, ORG, MAYA),
        )
        await cur.execute(
            "INSERT INTO shared_workspace_teams (workspace_id, team_id, position)"
            " VALUES (%s, %s, 1)",
            (ws, TEAM),
        )
        for uid, role in ((MAYA, "manager"), (LEE, "member")):
            await cur.execute(
                "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by)"
                " VALUES (%s, %s, %s, %s)",
                (ws, uid, role, MAYA),
            )
        # Two group chats, the thread shared with the desk, the one kept private.
        threads = (
            (shared, "Orchid chat", True, True),
            (private, "Orchid notes", False, False),
            (other, "Orchid capex", True, True),
            (open_, "Orchid desk", True, False),
        )
        for index, (thread, title, is_shared, chat) in enumerate(threads):
            await cur.execute(
                "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
                " current_status, thread_index, title, created_by, workspace_shared_at,"
                " group_chat)"
                " VALUES (%s, %s, 'completed', %s, %s, %s, CASE WHEN %s THEN now() END, %s)",
                (thread, ws, index, title, MAYA, is_shared, chat),
            )
        for bot, owner, name in ((mira, MAYA, "Mira"), (lex, LEE, "Lex")):
            await cur.execute(
                "INSERT INTO bots (bot_id, user_id, name, handle, description, reach)"
                " VALUES (%s, %s, %s, %s, 'Watch semis.', 'all')",
                (bot, owner, name, name.lower()),
            )
    return SimpleNamespace(
        ws=str(ws), shared=str(shared), private=str(private), other=str(other),
        open=str(open_), mira=str(mira), lex=str(lex),
    )


async def _refusal(call) -> tuple[int, object]:
    try:
        await call
    except HTTPException as e:
        return e.status_code, (e.detail.get("type") if isinstance(e.detail, dict) else e.detail)
    return 200, None


async def _names(caller: str, ws: str, thread: str | None = None) -> list[str]:
    from src.server.services.bots import seats

    return [b["bot_name"] for b in (await seats.workspace_bots(caller, ws, thread))[1]]


async def _rows(conn, bot: str) -> list[str | None]:
    """The bot's seats as stored: None for its whole workspace's, else the
    thread's id, oldest first."""
    cur = await conn.execute(
        "SELECT thread_id::text AS thread_id FROM bot_seats WHERE bot_id = %s"
        " ORDER BY added_at, thread_id NULLS FIRST",
        (bot,),
    )
    return [r["thread_id"] for r in await cur.fetchall()]


async def _set(conn, sql: str, *params) -> None:
    await conn.execute(sql, params)


def _post(text: str, bot_id: str | None = None, key: str | None = None, **more):
    from src.server.models.thread_post import ThreadPostIn

    more.setdefault("bot_ids", [bot_id] if bot_id else [])
    return ThreadPostIn(text=text, request_key=key, **more)


async def _write(ws: str, thread: str, user: str, *, calls: str | None = None, join: bool = False):
    """A member's post written straight to the rows, past the service's
    checks; its refusal's reason, or None once written."""
    from src.server.database import thread_posts as posts_db

    try:
        await posts_db.write_post(posts_db.NewPost(
            thread_id=thread, workspace_id=ws, author=posts_db.Member(user, (calls,) if calls else (), join),
            reach=posts_db.Reach(HOLDER, ORG), text="x",
        ))
    except posts_db.PostRefused as refused:
        return refused.reason
    return None


def _bot(bot_id: str, owner: str, answers: str | None = None):
    from src.server.contracts.group_chat import GroupBot

    return GroupBot(bot_id, owner, answers=answers)


async def test_a_seat_counts_while_its_owner_reaches_the_workspace(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    seated = await seats.seat_bot(MAYA, s.mira, s.ws)
    assert [x["workspace_name"] for x in seated["seats"]] == ["Semis desk"]
    # Again changes nothing; another's bot is no bot; Ray cannot reach the desk.
    assert len((await seats.seat_bot(MAYA, s.mira, s.ws))["seats"]) == 1
    assert await _refusal(seats.seat_bot(MAYA, s.lex, s.ws)) == (404, "bot_not_found")
    await seats.seat_bot(LEE, s.lex, s.ws)
    assert await _refusal(seats.seat_bot(RAY, s.lex, s.ws)) == (404, "bot_not_found")

    allowed, listed = await seats.workspace_bots(TEO, s.ws)
    assert allowed is True
    assert [(b["bot_name"], b["owner_name"], b["mine"], b["place"]) for b in listed] == [
        ("Mira", "St-Maya", False, "workspace"), ("Lex", "St-Lee", False, "workspace"),
    ]
    assert [b["mine"] for b in (await seats.workspace_bots(LEE, s.ws))[1]] == [False, True]
    assert await _refusal(seats.workspace_bots(RAY, s.ws)) == (404, "workspace_not_found")

    # Lee taken off the list: his seat stays and counts as absent, everywhere.
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s",
            (s.ws, LEE),
        )
    assert await _names(TEO, s.ws) == ["Mira"]
    assert await seats.bot_seats(LEE, [s.lex]) == {s.lex: []}
    assert not await seats.has_counting_seat(LEE, s.lex)
    assert await seats.seat_counts(s.lex, s.ws, s.shared) is None
    # Back in through the team: it counts again.
    accounts[LEE] = accounts[TEO]
    assert await _names(TEO, s.ws) == ["Mira", "Lex"]
    assert await seats.has_counting_seat(LEE, s.lex)
    # An account that cannot be read seats nothing.
    accounts.pop(MAYA)
    assert await _names(TEO, s.ws) == ["Lex"]


async def test_the_owner_takes_their_bot_out(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    await seats.seat_bot(LEE, s.lex, s.ws)

    # Only the owner's own: another's bot is no bot.
    assert await _refusal(seats.unseat_bot(LEE, s.mira, s.ws)) == (404, "bot_not_found")
    await seats.unseat_bot(MAYA, s.mira, s.ws)
    await seats.unseat_bot(MAYA, s.mira, s.ws)
    assert await _names(MAYA, s.ws) == ["Lex"]


async def test_a_bot_sits_on_the_whole_workspace_or_in_chats_never_both(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import bot_seats as seats_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    # A chat replaces nothing but the whole seat; a further chat adds.
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.shared) is True
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.other) is True
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.shared) is True
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.shared, s.other]
    # The whole workspace takes it out of every chat there, in one go.
    assert await seats_db.place_bot(s.mira, MAYA, s.ws) is True
    assert await seats_db.place_bot(s.mira, MAYA, s.ws) is True
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [None]
    # And a chat takes it off the whole workspace.
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.other) is True
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.other]

    # Someone else's bot; a regular thread, shared with the workspace or
    # kept private, or one of no such workspace: no group chat of it.
    assert await seats_db.place_bot(s.lex, MAYA, s.ws) == "bot"
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.open) == "thread"
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.private) == "thread"
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, str(uuid.uuid4())) == "thread"
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.other]
        assert await _rows(conn, s.lex) == []


async def test_seats_are_taken_out_by_place_or_all_at_once(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import bot_seats as seats_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats_db.place_bot(s.mira, MAYA, s.ws, s.shared)
    await seats_db.place_bot(s.mira, MAYA, s.ws, s.other)
    await seats_db.place_bot(s.lex, LEE, s.ws)

    assert await seats_db.remove_seats(s.mira, s.ws, s.shared) == 1
    # A bot on the whole workspace has no chat's seat to take out.
    assert await seats_db.remove_seats(s.lex, s.ws, s.shared) == 0
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.other]
        assert await _rows(conn, s.lex) == [None]
    await seats_db.place_bot(s.mira, MAYA, s.ws, s.shared)
    assert await seats_db.remove_seats(s.mira, s.ws) == 2
    assert await seats_db.remove_seats(s.lex, s.ws) == 1
    async with patched_get_db_connection() as conn:
        cur = await conn.execute("SELECT count(*) AS n FROM bot_seats")
        assert (await cur.fetchone())["n"] == 0


async def test_one_seat_per_bot_and_place_the_whole_workspace_included(
    patched_get_db_connection, cleanup_tables, accounts
):
    import psycopg

    from src.server.database import bot_seats as seats_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats_db.place_bot(s.mira, MAYA, s.ws)
    await seats_db.place_bot(s.lex, LEE, s.ws, s.shared)

    async with patched_get_db_connection() as conn:
        with pytest.raises(psycopg.errors.UniqueViolation):
            await conn.execute(
                "INSERT INTO bot_seats (bot_id, workspace_id, thread_id) VALUES (%s, %s, NULL)",
                (s.mira, s.ws),
            )
        with pytest.raises(psycopg.errors.UniqueViolation):
            await conn.execute(
                "INSERT INTO bot_seats (bot_id, workspace_id, thread_id) VALUES (%s, %s, %s)",
                (s.lex, s.ws, s.shared),
            )


async def test_a_chats_seat_goes_with_its_thread(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import bot_seats as seats_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats_db.place_bot(s.mira, MAYA, s.ws, s.shared)
    await seats_db.place_bot(s.mira, MAYA, s.ws, s.other)

    async with patched_get_db_connection() as conn:
        await _set(
            conn, "DELETE FROM conversation_threads WHERE conversation_thread_id = %s", s.shared
        )
        assert await _rows(conn, s.mira) == [s.other]


async def test_a_chats_seat_counts_only_in_a_group_chat_of_its_workspace(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """A seat on a regular thread (which only a direct write makes) never
    counts, and a group chat moved to another workspace stops counting there
    and keeps its row; back, it counts again. The whole workspace's seat
    covers every group chat."""
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        mine = uuid.uuid4()
        await _set(
            conn,
            "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
            " VALUES (%s, %s, 'Maya own', 'own', 'running')",
            mine, MAYA,
        )
    await seats.seat_bot(MAYA, s.mira, s.ws, s.shared)
    await seats.seat_bot(LEE, s.lex, s.ws)

    assert (await seats.seat_bot(MAYA, s.mira, s.ws, s.other))["seats"][0]["place"] == "chats"
    (place,) = (await seats.bot_seats(MAYA, [s.mira]))[s.mira]
    assert place["place"] == "chats"
    assert [c["thread_id"] for c in place["chats"]] == [s.shared, s.other]
    assert await seats.seat_counts(s.mira, s.ws, s.shared) is not None
    assert await seats.seat_counts(s.lex, s.ws, s.shared) is not None
    # Lex on the whole desk is callable in either chat, Mira in hers.
    allowed, listed = await seats.workspace_bots(TEO, s.ws)
    assert [(b["bot_name"], b["place"], b["chat_count"]) for b in listed] == [
        ("Mira", "chats", 2), ("Lex", "workspace", 0),
    ]
    assert await _names(TEO, s.ws, s.shared) == ["Mira", "Lex"]
    # A regular thread takes no bot; one out of the caller's reach answers as none.
    assert await seats.workspace_bots(TEO, s.ws, s.open) == (True, [])
    assert await _refusal(seats.seat_bot(MAYA, s.mira, s.ws, s.open)) == (404, "Thread not found")
    assert await _refusal(seats.workspace_bots(LEE, s.ws, s.private)) == (404, "Thread not found")

    # A seat row on the regular thread, as no route writes it: it never counts.
    async with patched_get_db_connection() as conn:
        await _set(
            conn,
            "INSERT INTO bot_seats (bot_id, workspace_id, thread_id) VALUES (%s, %s, %s)",
            s.mira, s.ws, s.open,
        )
        assert await _rows(conn, s.mira) == [s.shared, s.other, s.open]
    assert await seats.seat_counts(s.mira, s.ws, s.open) is None
    (place,) = (await seats.bot_seats(MAYA, [s.mira]))[s.mira]
    assert [c["thread_id"] for c in place["chats"]] == [s.shared, s.other]
    allowed, listed = await seats.workspace_bots(TEO, s.ws)
    assert [(b["bot_name"], b["chat_count"]) for b in listed] == [("Mira", 2), ("Lex", 0)]
    # The write's own check refuses a regular thread whatever the seat.
    for bot in (s.mira, s.lex):
        assert await _write(s.ws, s.open, MAYA, calls=bot) == "thread"

    async with patched_get_db_connection() as conn:
        await _set(
            conn,
            "UPDATE conversation_threads SET workspace_id = %s WHERE conversation_thread_id = %s",
            mine, s.shared,
        )
    assert await seats.seat_counts(s.mira, s.ws, s.shared) is None
    assert [c["thread_id"] for c in (await seats.bot_seats(MAYA, [s.mira]))[s.mira][0]["chats"]] == [
        s.other,
    ]

    async with patched_get_db_connection() as conn:
        await _set(
            conn,
            "UPDATE conversation_threads SET workspace_id = %s WHERE conversation_thread_id = %s",
            s.ws, s.shared,
        )
        assert await _rows(conn, s.mira) == [s.shared, s.other, s.open]
    assert await seats.seat_counts(s.mira, s.ws, s.shared) is not None
    posted = await service.post_as_member(MAYA, s.shared, _post("@mira back?", s.mira))
    assert posted.created
    # Mira's chat seat does not cover the other chat once she leaves it.
    await seats.unseat_bot(MAYA, s.mira, s.ws, s.other)
    assert await _write(s.ws, s.other, MAYA, calls=s.mira) == "seat"


async def test_members_bots_off_seats_no_bot_and_keeps_every_seat(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database import bot_seats as seats_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws, s.shared)
    await seats.seat_bot(LEE, s.lex, s.ws)
    await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))

    async with patched_get_db_connection() as conn:
        await _set(
            conn, "UPDATE shared_workspaces SET member_bots = false WHERE workspace_id = %s", s.ws
        )

    assert await seats.workspace_bots(TEO, s.ws) == (False, [])
    assert await seats.bot_seats(MAYA, [s.mira]) == {s.mira: []}
    assert not await seats.has_counting_seat(LEE, s.lex)
    assert await seats.seat_counts(s.lex, s.ws, s.shared) is None
    assert await service.bot_may_post(s.mira, MAYA, s.shared) == "not_seated"
    assert await _refusal(service.post_as_member(LEE, s.shared, _post("x", s.lex))) == (
        403, "member_bots_off",
    )
    # A message that calls no bot still lands.
    assert (await service.post_as_member(LEE, s.shared, _post("still here"))).created
    assert await _refusal(seats.seat_bot(MAYA, s.mira, s.ws)) == (403, "member_bots_off")
    # The rows' own refusals, whatever the account says.
    assert await seats_db.place_bot(s.mira, MAYA, s.ws, s.other) == "off"
    assert await _write(s.ws, s.shared, LEE, calls=s.lex) == "seat"
    assert await _write(s.ws, s.shared, LEE, calls=s.lex, join=True) == "member_bots_off"
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.shared]
        assert await _rows(conn, s.lex) == [None]

    # On again, every bot is back where it was.
    async with patched_get_db_connection() as conn:
        await _set(
            conn, "UPDATE shared_workspaces SET member_bots = true WHERE workspace_id = %s", s.ws
        )
    assert await _names(TEO, s.ws) == ["Mira", "Lex"]
    assert await service.bot_may_post(s.mira, MAYA, s.shared) is None


async def test_a_post_follows_the_thread_rule_and_the_seat(
    patched_get_db_connection, cleanup_tables, accounts, feed, monkeypatch
):
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    nudged = []
    monkeypatch.setattr(service, "_nudge", lambda: nudged.append(1))
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        cur = await conn.execute(
            "SELECT updated_at FROM conversation_threads WHERE conversation_thread_id = %s",
            (s.shared,),
        )
        before = (await cur.fetchone())["updated_at"]

    # Not seated yet.
    assert await _refusal(service.post_as_member(MAYA, s.shared, _post("hi", s.mira))) == (
        403, "bot_not_seated",
    )
    await seats.seat_bot(MAYA, s.mira, s.ws)
    await seats.seat_bot(LEE, s.lex, s.ws)

    first = await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira, "k1"))
    again = await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira, "k1"))
    assert first.created and not again.created
    assert again.post.post_id == first.post.post_id
    assert first.post.author.kind == "member" and first.post.author.name == "St-Maya"
    assert first.post.to_bots[0].name == "Mira" and first.post.to_bots[0].handle == "mira"
    # Handed to the bot and sent out once, the retry neither.
    assert len(nudged) == 1 and feed.await_count == 1
    event = feed.await_args
    assert event.kwargs == {"shared_org": ORG} and event.args[0] is None
    assert event.args[1]["type"] == "thread_post" and event.args[1]["group_chat"] is True
    assert event.args[1]["post"]["post_id"] == first.post.post_id
    assert event.args[1]["post"]["seq"] == first.post.seq

    # Someone else's bot, seated or not; a thread out of reach; a regular
    # thread, which takes no post.
    assert await _refusal(service.post_as_member(MAYA, s.shared, _post("x", s.lex))) == (
        403, "not_your_bot",
    )
    assert await _refusal(service.post_as_member(LEE, s.shared, _post("x", s.mira))) == (
        403, "not_your_bot",
    )
    assert await _refusal(service.post_as_member(LEE, s.private, _post("x", s.lex))) == (
        404, "Thread not found",
    )
    assert await _refusal(service.post_as_member(RAY, s.shared, _post("x", s.mira))) == (
        404, "Thread not found",
    )
    assert await _refusal(service.post_as_member(LEE, s.open, _post("x"))) == (
        409, "not_a_group_chat",
    )
    assert await _refusal(service.read_posts(TEO, s.open)) == (409, "not_a_group_chat")

    second = await service.post_as_member(LEE, s.shared, _post("@lex and you?", s.lex))
    assert second.post.seq > first.post.seq
    page = await service.read_posts(TEO, s.shared)
    assert [p.post_id for p in page.posts] == [first.post.post_id, second.post.post_id]
    assert page.has_more is False
    older = await service.read_posts(TEO, s.shared, before=second.post.post_id)
    assert [p.post_id for p in older.posts] == [first.post.post_id] and older.has_more is False
    assert await _refusal(service.read_posts(TEO, s.shared, before=str(uuid.uuid4()))) == (
        404, "post_not_found",
    )
    assert await _refusal(service.read_posts(LEE, s.private)) == (404, "Thread not found")

    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT updated_at FROM conversation_threads WHERE conversation_thread_id = %s",
            (s.shared,),
        )
        assert (await cur.fetchone())["updated_at"] > before


async def test_a_call_puts_the_callers_bot_in_the_chat_with_the_post(
    patched_get_db_connection, cleanup_tables, accounts, feed, monkeypatch
):
    """``join_bot`` seats the bot in this chat in the post's transaction: a
    seat that covers the chat is kept as it is, and a post refused after the
    seat was written leaves none. Only the caller's own bot joins, and only
    while the workspace lets members' bots in."""
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    monkeypatch.setattr(service, "_nudge", lambda: None)
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    # Refused after the seat is written: no seat is left.
    gone = str(uuid.uuid4())
    assert await _refusal(service.post_as_member(
        MAYA, s.shared, _post("@mira?", s.mira, parent_id=gone, join_bot=True)
    )) == (404, "post_not_found")
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == []

    joined = await service.post_as_member(MAYA, s.shared, _post("@mira?", s.mira, join_bot=True))
    assert joined.created and joined.post.to_bots[0].handle == "mira"
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.shared]
    # Already in: joining again changes nothing.
    assert (await service.post_as_member(
        MAYA, s.shared, _post("@mira again", s.mira, join_bot=True)
    )).created
    # On the whole desk, a join from another chat keeps it there.
    await seats.seat_bot(LEE, s.lex, s.ws)
    assert (await service.post_as_member(LEE, s.other, _post("@lex", s.lex, join_bot=True))).created
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.lex) == [None]

    assert await _refusal(service.post_as_member(
        LEE, s.other, _post("@mira", s.mira, join_bot=True)
    )) == (403, "not_your_bot")
    async with patched_get_db_connection() as conn:
        await _set(
            conn, "UPDATE shared_workspaces SET member_bots = false WHERE workspace_id = %s", s.ws
        )
    assert await _refusal(service.post_as_member(
        MAYA, s.other, _post("@mira", s.mira, join_bot=True)
    )) == (403, "member_bots_off")
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.shared]


async def test_a_post_waits_for_a_removal_and_then_is_refused(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """The reach is held on the post's connection, first in its
    transaction: a removal that took the member row first holds the post
    until it commits, and the post then finds no reach."""
    import asyncio

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    async with patched_get_db_connection() as remover, remover.transaction():
        await remover.execute(
            "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s",
            (s.ws, LEE),
        )
        posting = asyncio.create_task(_write(s.ws, s.shared, LEE))
        await asyncio.sleep(0.3)
        assert not posting.done()
    assert await posting == "thread"
    async with patched_get_db_connection() as conn:
        cur = await conn.execute("SELECT count(*) AS n FROM thread_posts WHERE user_id = %s", (LEE,))
        assert (await cur.fetchone())["n"] == 0


async def test_a_join_waits_for_another_placing_of_the_bot(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """Seating the bot on the whole workspace holds its row: a join that
    arrives meanwhile finds that seat and adds none beside it."""
    import asyncio

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    async with patched_get_db_connection() as placing, placing.transaction():
        await placing.execute(
            "SELECT 1 FROM bots WHERE bot_id = %s FOR NO KEY UPDATE", (s.mira,)
        )
        joining = asyncio.create_task(_write(s.ws, s.shared, MAYA, calls=s.mira, join=True))
        await asyncio.sleep(0.3)
        assert not joining.done()
        await placing.execute(
            "INSERT INTO bot_seats (bot_id, workspace_id, thread_id) VALUES (%s, %s, NULL)",
            (s.mira, s.ws),
        )
    assert await joining is None
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [None]


async def test_a_join_waits_for_the_workspaces_delete_and_seats_nothing(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    import asyncio

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    async with patched_get_db_connection() as deleting, deleting.transaction():
        await deleting.execute(
            "SELECT 1 FROM workspaces WHERE workspace_id = %s FOR UPDATE", (s.ws,)
        )
        await deleting.execute(
            "UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (s.ws,)
        )
        joining = asyncio.create_task(_write(s.ws, s.shared, MAYA, calls=s.mira, join=True))
        await asyncio.sleep(0.3)
        assert not joining.done()
    assert await joining == "thread"
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == []


async def test_every_chat_a_bot_was_called_in_is_read_when_no_limit_is_given(
    patched_get_db_connection, cleanup_tables, accounts
):
    """A list reads the newest few; a search reads them all (``limit`` None)."""
    from src.server.database import bot_seats as seats_db
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    assert await seats_db.place_bot(s.mira, MAYA, s.ws) is True
    assert await _write(s.ws, s.shared, MAYA, calls=s.mira) is None
    assert await _write(s.ws, s.other, MAYA, calls=s.mira) is None
    counted = await seats.counting_seats_of_bot(MAYA, s.mira)

    every = await posts_db.called_threads(s.mira, counted, limit=None)
    assert {r["thread_id"] for r in every} == {s.shared, s.other}
    assert len(await posts_db.called_threads(s.mira, counted, limit=1)) == 1


async def test_a_seats_chats_are_read_latest_active_first_called_or_not(
    patched_get_db_connection, cleanup_tables, accounts
):
    """``la message targets`` reads, in one query, the chats a bot may post
    in by workspace, latest active first and cut where asked, each saying
    whether it was called there."""
    from src.server.database import bot_seats as seats_db
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    assert await seats_db.place_bot(s.mira, MAYA, s.ws) is True
    counted = await seats.counting_seats_of_bot(MAYA, s.mira)

    # Never called, both are listed: the seat alone lets it post. Seeded in
    # one transaction, they are equally recent.
    rows = await posts_db.seat_chats(s.mira, counted, per_workspace=5)
    assert sorted((r["thread_id"], r["called"], r["workspace_id"]) for r in rows) == sorted(
        [(s.shared, False, s.ws), (s.other, False, s.ws)]
    )

    assert await _write(s.ws, s.other, MAYA, calls=s.mira) is None
    rows = await posts_db.seat_chats(s.mira, counted, per_workspace=5)
    assert [(r["thread_id"], r["called"]) for r in rows] == [(s.other, True), (s.shared, False)]

    # Activity orders them, not the call: a post that calls no one moves
    # its chat first.
    assert await _write(s.ws, s.shared, MAYA) is None
    rows = await posts_db.seat_chats(s.mira, counted, per_workspace=5)
    assert [(r["thread_id"], r["called"]) for r in rows] == [(s.shared, False), (s.other, True)]

    assert await _write(s.ws, s.shared, MAYA, calls=s.mira) is None
    rows = await posts_db.seat_chats(s.mira, counted, per_workspace=1)
    # The latest active first, the other cut.
    assert [(r["thread_id"], r["called"]) for r in rows] == [(s.shared, True)]


async def _converses(conn, s, bot_id: str) -> str:
    """The bot's own conversation, which its calls are delivered to."""
    conversation = str(uuid.uuid4())
    await conn.execute(
        "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status,"
        " thread_index, title, created_by, bot_id, bot_role)"
        " VALUES (%s, %s, 'completed', (SELECT COALESCE(max(thread_index), 0) + 1"
        " FROM conversation_threads WHERE workspace_id = %s), 'Mira', %s, %s, 'conversation')",
        (conversation, s.ws, s.ws, MAYA, bot_id),
    )
    return conversation


async def _turn_run(
    conn, conversation: str, turn: int, status: str, retry_of: str | None = None
) -> str:
    """A run of the bot's conversation's turn ``turn`` (a retry of the run
    ``retry_of``), ended as ``status`` (a row is born in progress)."""
    cur = await conn.execute(
        "INSERT INTO conversation_responses"
        " (conversation_thread_id, turn_index, attempt_no, retry_of_run_id, status, created_at)"
        " VALUES (%s, %s, %s, %s, 'in_progress', NOW())"
        " RETURNING conversation_response_id::text AS id",
        (conversation, turn, 1 if retry_of is None else 2, retry_of),
    )
    run = (await cur.fetchone())["id"]
    if status != "in_progress":
        await conn.execute(
            "UPDATE conversation_responses SET status = %s WHERE conversation_response_id = %s",
            (status, run),
        )
    return run


async def _taken(conn, run: str, *posts) -> None:
    """The calls' deliveries read into ``run`` mid-turn, as a steer is."""
    from src.server.database.thread_posts import mention_key

    for post in posts:
        await conn.execute(
            "UPDATE hook_outbox SET status = 'done',"
            " payload = payload || jsonb_build_object('steered_run_id', %s::text)"
            " WHERE idempotency_key = %s",
            (run, mention_key(post.post_id, post.to_bots[0].bot_id)),
        )


async def _again(conn, conversation: str) -> list[str]:
    """The calls delivered once more, by their posts."""
    cur = await conn.execute(
        "SELECT idempotency_key FROM hook_outbox WHERE conversation_thread_id = %s"
        " AND idempotency_key LIKE 'bot_mention:%%:again' ORDER BY created_at",
        (conversation,),
    )
    return [r["idempotency_key"].split(":")[1] for r in await cur.fetchall()]


async def test_a_call_a_turn_took_in_and_left_unanswered_goes_to_the_bot_once_more(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """Read mid-turn, a call's own delivery is done; the turn that ends
    without a word in its chat hands it on, once."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
        run = await _turn_run(conn, conversation, 0, "completed")
    await seats.seat_bot(MAYA, s.mira, s.ws)
    answered = await service.post_as_member(MAYA, s.other, _post("@mira capex?", s.mira))
    left = await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "UPDATE hook_outbox SET status = 'done',"
            " payload = payload || jsonb_build_object('steered_run_id', %s::text)"
            " WHERE conversation_thread_id = %s",
            (run, conversation),
        )
    await service.write_bot_post(_bot(s.mira, MAYA), s.other, "Capex is up.")

    async with patched_get_db_connection() as conn:
        assert await posts_db.call_again_if_left(conn, conversation, str(uuid.uuid4())) == 0
        assert await posts_db.call_again_if_left(conn, conversation, run) == 1
        assert await posts_db.call_again_if_left(conn, conversation, run) == 0
        cur = await conn.execute(
            "SELECT payload FROM hook_outbox WHERE status = 'pending'"
            " AND conversation_thread_id = %s",
            (conversation,),
        )
        (again,) = await cur.fetchall()
    assert again["payload"]["post_id"] == left.post.post_id != answered.post.post_id
    assert "steered_run_id" not in again["payload"]
    assert not await posts_db.call_again(left.post.post_id, s.mira, s.shared)


async def test_a_call_any_run_of_the_turn_took_in_goes_again_when_the_turn_ends(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """The run that completes is often a later attempt of the turn, or the
    resume of a pause: a call an earlier run of it read in is still the
    turn's, and left unanswered it goes to the bot once more. A run of
    another turn's calls are that turn's."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
        first = await _turn_run(conn, conversation, 0, "error")
        ended = await _turn_run(conn, conversation, 0, "completed", retry_of=first)
        later = await _turn_run(conn, conversation, 1, "in_progress")
    await seats.seat_bot(MAYA, s.mira, s.ws)
    left = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    other = (await service.post_as_member(MAYA, s.shared, _post("@mira capex?", s.mira))).post
    async with patched_get_db_connection() as conn:
        await _taken(conn, first, left)
        await _taken(conn, later, other)
        assert await posts_db.call_again_if_left(conn, conversation, ended) == 1
        assert await _again(conn, conversation) == [left.post_id]


@pytest.mark.parametrize("bot_posts_in", ["chat", "comments"])
async def test_a_call_goes_again_unless_the_bot_posted_where_it_is_answered(
    patched_get_db_connection, cleanup_tables, accounts, feed, bot_posts_in
):
    """A call in the chat is answered in the chat, one in a message's
    comments in those comments: the bot's post in the one place leaves the
    call made in the other owed, though both are in one group chat."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
        run = await _turn_run(conn, conversation, 0, "completed")
    await seats.seat_bot(MAYA, s.mira, s.ws)
    message = (await service.post_as_member(MAYA, s.shared, _post("Orchid booked."))).post
    top = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    under = (
        await service.post_as_member(
            MAYA, s.shared, _post("@mira and capex?", s.mira, parent_id=message.post_id)
        )
    ).post
    async with patched_get_db_connection() as conn:
        await _taken(conn, run, top, under)
    parent = message.post_id if bot_posts_in == "comments" else None
    await service.write_bot_post(_bot(s.mira, MAYA), s.shared, "On it.", parent_id=parent)

    async with patched_get_db_connection() as conn:
        assert await posts_db.call_again_if_left(conn, conversation, run) == 1
        left = under if bot_posts_in == "chat" else top
        assert await _again(conn, conversation) == [left.post_id]


@pytest.mark.parametrize("between", [None, "completed"], ids=["paused", "chain_ended"])
async def test_a_call_a_paused_run_took_in_goes_again_when_its_resume_ends(
    patched_get_db_connection, cleanup_tables, accounts, feed, between
):
    """A run that paused on the owner is taken up by a resume with a turn of
    its own: a call the paused run read in is still owed when the resume
    ends. A turn that completed in between ended that chain, and with it
    what the paused run took."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
        paused = await _turn_run(conn, conversation, 0, "interrupted")
    await seats.seat_bot(MAYA, s.mira, s.ws)
    call = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    async with patched_get_db_connection() as conn:
        await _taken(conn, paused, call)
        if between:
            await _turn_run(conn, conversation, 1, between)
        resumed = await _turn_run(conn, conversation, 2, "completed")
        went = await posts_db.call_again_if_left(conn, conversation, resumed)
        assert (went, await _again(conn, conversation)) == (
            (0, []) if between else (1, [call.post_id])
        )


@pytest.mark.parametrize("post", ["fallback", "ordinary"])
async def test_a_fallbacks_post_is_no_word_on_a_call_taken_mid_turn(
    patched_get_db_connection, cleanup_tables, accounts, feed, post
):
    """A fallback posts the closing text as the answer to the call that
    opened the turn, and to no other: a call read in mid-turn is still owed
    after it, though not after a post the bot chose to write there."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
        run = await _turn_run(conn, conversation, 0, "completed")
    await seats.seat_bot(MAYA, s.mira, s.ws)
    opened = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    taken = (await service.post_as_member(MAYA, s.shared, _post("@mira and capex?", s.mira))).post
    async with patched_get_db_connection() as conn:
        await _taken(conn, run, taken)
    key = f"{posts_db.FALLBACK_KEY}{opened.post_id}" if post == "fallback" else None
    await service.write_bot_post(
        _bot(s.mira, MAYA, opened.post_id), s.shared, "Margins held.", request_key=key
    )

    async with patched_get_db_connection() as conn:
        went = await posts_db.call_again_if_left(conn, conversation, run)
        assert (went, await _again(conn, conversation)) == (
            (1, [taken.post_id]) if post == "fallback" else (0, [])
        )


async def test_one_post_after_two_calls_in_one_place_answers_both(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
        run = await _turn_run(conn, conversation, 0, "completed")
    await seats.seat_bot(MAYA, s.mira, s.ws)
    calls = [
        (await service.post_as_member(MAYA, s.shared, _post(text, s.mira))).post
        for text in ("@mira margins?", "@mira and capex?")
    ]
    async with patched_get_db_connection() as conn:
        await _taken(conn, run, *calls)
    await service.write_bot_post(_bot(s.mira, MAYA), s.shared, "Margins 61%, capex up.")

    async with patched_get_db_connection() as conn:
        assert await posts_db.call_again_if_left(conn, conversation, run) == 0
        assert await _again(conn, conversation) == []


async def test_a_post_stamped_a_calls_answer_is_not_where_a_later_call_is_answered(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """A turn carries one stamp and may take in further calls: its post in
    the comments where a later call to the bot is answered is that call's
    answer, not the earlier one's in the chat. With no later call there,
    the post stamped is still the call's answer, in whatever place."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    message = (await service.post_as_member(MAYA, s.shared, _post("Orchid booked."))).post
    first = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    await service.post_as_member(
        MAYA, s.shared, _post("@mira and capex?", s.mira, parent_id=message.post_id)
    )
    stamped = _bot(s.mira, MAYA, first.post_id)
    await service.write_bot_post(stamped, s.shared, "Capex is up.", parent_id=message.post_id)
    assert not await posts_db.answered(s.mira, first.post_id)
    await service.write_bot_post(stamped, s.shared, "Margins held at 61%.")
    assert await posts_db.answered(s.mira, first.post_id)

    # In another chat, the post lands in comments no later call was made in.
    note = (await service.post_as_member(MAYA, s.other, _post("Orchid capex."))).post
    call = (await service.post_as_member(MAYA, s.other, _post("@mira margins?", s.mira))).post
    await service.write_bot_post(
        _bot(s.mira, MAYA, call.post_id), s.other, "61%.", parent_id=note.post_id
    )
    assert await posts_db.answered(s.mira, call.post_id)


async def test_a_bot_posts_only_as_its_own_owner(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """The seat is the bot's, held for its owner: a post naming the bot
    under someone else, who reaches the chat too, is refused as unseated."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))

    def as_(owner: str):
        return posts_db.NewPost(
            thread_id=s.shared, workspace_id=s.ws, author=_bot(s.mira, owner),
            reach=posts_db.Reach(HOLDER, ORG), text="61%.",
        )

    with pytest.raises(posts_db.PostRefused) as refused:
        await posts_db.write_post(as_(LEE))
    assert refused.value.reason == "seat"
    assert (await posts_db.write_post(as_(MAYA))).created


async def test_a_call_is_open_until_the_turn_that_took_it_ends(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database.thread_post_calls import open_calls
    from src.server.database.thread_posts import mention_key
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    top = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    under = (
        await service.post_as_member(
            MAYA, s.shared, _post("@mira and capex?", s.mira, parent_id=top.post_id)
        )
    ).post

    async def is_open(post_id: str) -> str | None:
        found = {c["post_id"]: c for c in await open_calls(s.shared)}
        assert all(c["name"] == "Mira" for c in found.values())
        call = found.get(post_id)
        return None if call is None else "waiting" if call["waits"] else "working"

    async def run(status: str, turn: int) -> str:
        async with patched_get_db_connection() as conn:
            cur = await conn.execute(
                "INSERT INTO conversation_responses"
                " (conversation_thread_id, turn_index, status, created_at)"
                " VALUES (%s, %s, %s, NOW())"
                " RETURNING conversation_response_id::text AS id",
                (conversation, turn, status),
            )
            return (await cur.fetchone())["id"]

    async def settle(run_id: str, status: str) -> None:
        async with patched_get_db_connection() as conn:
            await conn.execute(
                "UPDATE conversation_responses SET status = %s WHERE conversation_response_id = %s",
                (status, run_id),
            )

    async def taken(post_id: str, key: str, run_id: str) -> None:
        async with patched_get_db_connection() as conn:
            await conn.execute(
                "UPDATE hook_outbox SET status = 'done',"
                " payload = payload || jsonb_build_object(%s::text, %s::text)"
                " WHERE idempotency_key = %s",
                (key, run_id, mention_key(post_id, s.mira)),
            )

    # Not delivered yet: at work already, each in the place it is answered.
    assert [c["answered_in"] for c in await open_calls(s.shared)] == [None, top.post_id]
    assert await open_calls(s.other) == []

    # One opened the turn, the other was read into it; both end with it.
    first = await run("in_progress", 0)
    await taken(top.post_id, "dispatched_run_id", first)
    await taken(under.post_id, "steered_run_id", first)
    assert (await is_open(top.post_id), await is_open(under.post_id)) == ("working", "working")
    await settle(first, "interrupted")
    assert await is_open(top.post_id) == "waiting"
    # The owner answers: the pause is taken up by a run of its own.
    second = await run("in_progress", 1)
    assert await is_open(top.post_id) == "working"
    # Over, and a later turn of the bot's says nothing of these.
    await settle(second, "error")
    assert await open_calls(s.shared) == []
    await run("in_progress", 2)
    assert await open_calls(s.shared) == []


async def test_one_post_calls_several_bots_each_on_its_own(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """Each bot gets a call row, its own job and its own open call, in the
    post's order; the column the build before 189 reads names the first.
    One bot the caller may not call refuses the whole post."""
    from src.server.database import thread_posts as posts_db
    from src.server.database.thread_post_calls import open_calls
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    nova = str(uuid.uuid4())
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        await conn.execute(
            "INSERT INTO bots (bot_id, user_id, name, handle, description, reach)"
            " VALUES (%s, %s, 'Nova', 'nova', 'Watch memory.', 'all')",
            (nova, MAYA),
        )
        for bot in (s.mira, nova):
            await _converses(conn, s, bot)
    for bot in (s.mira, nova):
        await seats.seat_bot(MAYA, bot, s.ws)

    refused = _post("@nova @lex", None, bot_ids=[nova, s.lex])
    assert (await _refusal(service.post_as_member(MAYA, s.shared, refused)))[1] == "not_your_bot"
    assert (await posts_db.page(s.shared, limit=5))[0] == []

    post = (
        await service.post_as_member(MAYA, s.shared, _post("@nova @mira", None, bot_ids=[nova, s.mira]))
    ).post
    assert [b.handle for b in post.to_bots] == ["nova", "mira"]
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT bot_id::text AS bot_id, ordinal FROM thread_post_calls WHERE post_id = %s"
            " ORDER BY ordinal",
            (post.post_id,),
        )
        assert [(r["bot_id"], r["ordinal"]) for r in await cur.fetchall()] == [(nova, 0), (s.mira, 1)]
        cur = await conn.execute(
            "SELECT to_bot_id::text AS bot FROM thread_posts WHERE post_id = %s", (post.post_id,)
        )
        assert (await cur.fetchone())["bot"] == nova
        # A post calling several bots is queued as a call the previous build
        # would hand back, under the keys it spells.
        cur = await conn.execute(
            "SELECT hook_type, idempotency_key FROM hook_outbox"
            " WHERE hook_type IN ('bot_mention', 'bot_call') ORDER BY idempotency_key"
        )
        assert [(r["hook_type"], r["idempotency_key"]) for r in await cur.fetchall()] == sorted(
            ("bot_call", posts_db.mention_key(post.post_id, b)) for b in (nova, s.mira)
        )
    assert [(c["post_id"], c["handle"]) for c in await open_calls(s.shared)] == [
        (post.post_id, "nova"), (post.post_id, "mira"),
    ]
    assert await posts_db.was_called(nova, s.shared) and await posts_db.was_called(s.mira, s.shared)


async def test_a_call_stays_open_until_its_closing_words_are_posted(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database import thread_posts as posts_db
    from src.server.database.thread_post_calls import open_calls
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    call = (await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))).post
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "INSERT INTO conversation_responses"
            " (conversation_thread_id, turn_index, status, created_at)"
            " VALUES (%s, 0, 'in_progress', NOW()) RETURNING conversation_response_id::text AS id",
            (conversation,),
        )
        run = (await cur.fetchone())["id"]
        await conn.execute(
            "UPDATE conversation_responses SET status = 'completed'"
            " WHERE conversation_response_id = %s",
            (run,),
        )
        await conn.execute(
            "UPDATE hook_outbox SET status = 'done',"
            " payload = payload || jsonb_build_object('dispatched_run_id', %s::text)"
            " WHERE idempotency_key = %s",
            (run, posts_db.mention_key(call.post_id, s.mira)),
        )
        await conn.execute(
            "INSERT INTO hook_outbox (run_id, conversation_thread_id, hook_type, idempotency_key)"
            " VALUES (%s, %s, 'mention_fallback', %s)",
            (run, conversation, f"{run}:mention_fallback"),
        )
    assert [c["post_id"] for c in await open_calls(s.shared)] == [call.post_id]
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "UPDATE hook_outbox SET status = 'done' WHERE hook_type = 'mention_fallback'"
        )
    assert await open_calls(s.shared) == []


async def test_a_members_request_key_never_stands_for_a_bots_answer(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    call = await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))
    from src.server.database.thread_posts import fallback_key

    key = fallback_key(call.post.post_id, s.mira)
    await service.post_as_member(MAYA, s.shared, _post("mine", None, key=key))
    answer = await service.write_bot_post(
        _bot(s.mira, MAYA, call.post.post_id), s.shared, "61%.", request_key=key
    )
    assert answer.created and answer.post.author.kind == "bot"


async def test_a_group_chat_stays_shared_with_its_workspace(
    patched_get_db_connection, cleanup_tables, accounts, monkeypatch
):
    """Its starter cannot make it private (409 ``group_chat``), and the rows
    refuse it under any route; a regular shared thread still goes private."""
    import psycopg

    from src.server.database.conversation import thread_reach
    from src.server.services.shared_workspaces import thread_visibility

    monkeypatch.setattr(thread_visibility, "publish_user_event", AsyncMock())
    monkeypatch.setattr(thread_visibility, "nudge", lambda: None)
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    for shared in (False, True):
        assert await _refusal(thread_visibility.set_shared(s.shared, MAYA, shared)) == (
            409, "group_chat",
        )
    with pytest.raises(psycopg.errors.CheckViolation):
        await thread_reach.set_shared(s.shared, MAYA, False)
    assert await thread_visibility.set_shared(s.open, MAYA, False) is False
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT conversation_thread_id::text AS id, workspace_shared_at IS NOT NULL AS shared"
            " FROM conversation_threads WHERE conversation_thread_id IN (%s, %s)",
            (s.shared, s.open),
        )
        assert {r["id"]: r["shared"] for r in await cur.fetchall()} == {
            s.shared: True, s.open: False,
        }


async def test_a_seated_bot_posts_reads_once_called_and_outlives_its_delete(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database import bots as bots_db
    from src.server.database import thread_posts as posts_db
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)

    # The seat alone lets it post; reading the chat waits for a call.
    assert await service.bot_may_post(s.mira, MAYA, s.shared) is None
    assert await service.bot_may_read(s.mira, MAYA, s.shared) == "not_called"
    assert await service.bot_may_post(s.mira, LEE, s.shared) == "not_seated"
    assert await service.bot_may_read(s.mira, LEE, s.shared) == "not_seated"
    assert await service.bot_may_post(s.lex, LEE, s.shared) == "not_seated"
    # A regular thread is no place for a bot's post, its seat on the desk
    # notwithstanding.
    assert await service.bot_may_post(s.mira, MAYA, s.open) == "thread_not_found"
    unasked = await service.write_bot_post(_bot(s.mira, MAYA), s.shared, "Watching margins.")
    assert unasked.created and unasked.post.number == 1

    call = await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))
    assert await service.bot_may_read(s.mira, MAYA, s.shared) is None
    assert not await posts_db.answered(s.mira, call.post.post_id)
    # What the same turn posts in another chat leaves this one owed its answer.
    await service.post_as_member(MAYA, s.other, _post("@mira capex?", s.mira))
    await service.write_bot_post(_bot(s.mira, MAYA, call.post.post_id), s.other, "Capex is up.")
    assert not await posts_db.answered(s.mira, call.post.post_id)
    answer = await service.write_bot_post(
        _bot(s.mira, MAYA, call.post.post_id), s.shared, "Margins held at 61%."
    )
    assert answer.created
    # Each chat counts its own posts, a bot's among them.
    assert (call.post.number, answer.post.number) == (2, 3)
    assert await posts_db.answered(s.mira, call.post.post_id)
    assert not await posts_db.answered(s.lex, call.post.post_id)
    assert answer.post.author.model_dump() == {
        "kind": "bot", "user_id": MAYA, "name": "Mira", "bot_id": s.mira,
        "bot_name": "Mira", "bot_handle": "mira", "owner_name": "St-Maya",
        "bot_avatar": None, "owner_kind": "person", "home_workspace": None,
    }
    assert [p["text"] for p in (await posts_db.page(s.shared, limit=1))[0]] == [
        "Margins held at 61%."
    ]

    await bots_db.delete_bot(s.mira, MAYA)
    posts = (await service.read_posts(LEE, s.shared)).posts
    assert [p.post_id for p in posts] == [
        unasked.post.post_id, call.post.post_id, answer.post.post_id
    ]
    assert posts[1].to_bots == []
    assert all(p.author.bot_id is None and p.author.name == "Mira" for p in (posts[0], posts[2]))
    async with patched_get_db_connection() as conn:
        cur = await conn.execute("SELECT count(*) AS n FROM bot_seats")
        assert (await cur.fetchone())["n"] == 0


async def test_a_deleted_workspace_takes_its_seats(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import bot_seats as seats_db
    from src.server.database import bots as bots_db
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)

    async with patched_get_db_connection() as conn, conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (s.ws,)
            )
            await bots_db.retire_for_workspace(cur, s.ws)
    assert await seats_db.seats_of_owner(MAYA) == []
    with pytest.raises(bots_db.WorkspaceGone):
        await seats_db.place_bot(s.mira, MAYA, s.ws)


async def test_others_call_a_bot_once_its_owner_lets_them(
    patched_get_db_connection, cleanup_tables, accounts, feed, monkeypatch
):
    """Lee calls Maya's Mira where it sits once Maya lets others call her
    bots: the job names Lee as the caller and Maya as the owner. Only Maya
    places Mira, so a join where Mira is not is refused."""
    from src.server.database.user import upsert_user_preferences
    from src.server.services.bots import calling, seats
    from src.server.services.thread_posts import service

    monkeypatch.setattr(service, "_nudge", lambda: None)
    # The organization's rule, as the auth service would answer it.
    monkeypatch.setattr(calling, "organization_allows", AsyncMock(return_value=True))
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        conversation = await _converses(conn, s, s.mira)
    await seats.seat_bot(MAYA, s.mira, s.ws, s.shared)

    assert await _refusal(service.post_as_member(LEE, s.shared, _post("@mira", s.mira))) == (
        403, "not_your_bot",
    )
    await upsert_user_preferences(MAYA, other_preference={calling.OWN_SWITCH: True})

    called = await service.post_as_member(LEE, s.shared, _post("@mira margins?", s.mira))
    assert called.created and called.post.to_bots[0].handle == "mira"
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT payload FROM hook_outbox WHERE conversation_thread_id = %s", (conversation,)
        )
        (payload,) = [r["payload"] for r in await cur.fetchall()]
    assert (payload["owner_id"], payload["caller_id"]) == (MAYA, LEE)

    assert await _refusal(service.post_as_member(
        LEE, s.other, _post("@mira", s.mira, join_bot=True)
    )) == (403, "join_not_your_bot")
    async with patched_get_db_connection() as conn:
        assert await _rows(conn, s.mira) == [s.shared]
