"""A bot's threads against Postgres: the conversation it is made with, the
work it hands off, and what every delete of a bot leaves behind, which is
never a thread that names a role and no bot."""

from __future__ import annotations

import uuid

import psycopg
import pytest

from src.server.database import bots as bots_db
from src.server.database.conversation.threads_write import (
    BotConversation,
    HandedOff,
    create_thread,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _make_bot(conn_pool, user_id: str, workspace_id: str, *, reach: str = "workspace"):
    """A bot and its conversation's thread, made as ``create_bot`` makes them."""
    bot_id, thread_id = str(uuid.uuid4()), str(uuid.uuid4())
    async with conn_pool.connection() as conn, conn.transaction():
        await bots_db.insert_bot(
            conn, bot_id=bot_id, user_id=user_id, name="Mira",
            handle=f"mira-{bot_id[:6]}", description="Watch semis.", reach=reach,
            workspace_id=workspace_id, settings={}, keeps_description=False,
        )
        await create_thread(
            conversation_thread_id=thread_id, workspace_id=workspace_id,
            current_status="completed", title="Mira", bot=BotConversation(bot_id),
            conn=conn,
        )
    return bot_id, thread_id


async def _hand_off(user_id: str, workspace_id: str, from_thread: str) -> str:
    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id, workspace_id=workspace_id,
        current_status="in_progress", bot=HandedOff(from_thread, user_id),
    )
    return thread_id


async def _marks(db_conn, *thread_ids: str) -> dict[str, tuple]:
    cur = await db_conn.execute(
        "SELECT conversation_thread_id::text AS id, bot_id::text AS bot_id, bot_role,"
        " archived_at IS NOT NULL AS archived"
        " FROM conversation_threads WHERE conversation_thread_id = ANY(%s::uuid[])",
        (list(thread_ids),),
    )
    return {r["id"]: (r["bot_id"], r["bot_role"], r["archived"]) for r in await cur.fetchall()}


async def _roles_without_a_bot(db_conn) -> int:
    cur = await db_conn.execute(
        "SELECT COUNT(*) AS n FROM conversation_threads"
        " WHERE bot_role IS NOT NULL AND bot_id IS NULL"
    )
    return (await cur.fetchone())["n"]


async def test_a_bot_reads_back_with_its_conversation_and_marks_its_hand_offs(
    seed_workspace, test_db_pool, db_conn
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)
    work = await _hand_off(user, ws, chat)
    # A claim that names no thread of the sender's marks nothing.
    stray = await _hand_off(user, ws, str(uuid.uuid4()))

    assert await _marks(db_conn, chat, work, stray) == {
        chat: (bot_id, "conversation", False),
        work: (bot_id, "work", False),
        stray: (None, None, False),
    }
    bot = await bots_db.get_bot(bot_id, user)
    assert bot["thread_id"] == chat and bot["bot_id"] == bot_id
    assert bot["conversation"]["conversation_thread_id"] == uuid.UUID(chat)
    assert bot["conversation"]["bot_role"] == "conversation"
    assert bot["conversation"]["title"] == "Mira" and bot["handle"].startswith("mira-")
    assert [b["bot_id"] for b in await bots_db.list_bots(user)] == [bot_id]
    assert await bots_db.has_bot(bot_id, user) and not await bots_db.has_bot(bot_id, "someone")


async def test_a_bot_has_one_conversation(seed_workspace, test_db_pool):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, _chat = await _make_bot(test_db_pool, user, ws)

    with pytest.raises(psycopg.errors.UniqueViolation) as caught:
        await create_thread(
            conversation_thread_id=str(uuid.uuid4()), workspace_id=ws,
            current_status="completed", bot=BotConversation(bot_id),
        )
    assert caught.value.diag.constraint_name == "uq_threads_bot_conversation"


async def test_a_thread_with_a_bot_has_a_role(seed_workspace, test_db_pool, db_conn):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)

    for role in (None, "main"):
        with pytest.raises(psycopg.errors.CheckViolation):
            await db_conn.execute(
                "UPDATE conversation_threads SET bot_role = %s"
                " WHERE conversation_thread_id = %s",
                (role, chat),
            )


async def test_deleting_a_bot_archives_its_conversation_and_unmarks_every_thread(
    seed_workspace, test_db_pool, db_conn
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)
    work = await _hand_off(user, ws, chat)

    archived, removed = await bots_db.delete_bot(bot_id, user)

    assert archived == {"thread_id": chat, "workspace_id": ws}
    assert removed == [{"bot_id": bot_id, "avatar": None}]
    assert await _marks(db_conn, chat, work) == {
        chat: (None, None, True),
        work: (None, None, False),
    }
    assert await _roles_without_a_bot(db_conn) == 0
    # An ordinary archived thread now: the lists show it.
    from src.server.database.conversation._sql import listed

    cur = await db_conn.execute(
        f"SELECT {listed()} AS shown FROM conversation_threads t"
        " WHERE t.conversation_thread_id = %s",
        (chat,),
    )
    assert (await cur.fetchone())["shown"] is True


async def test_deleting_a_workspace_deletes_the_bots_living_there_and_unmarks_their_threads(
    seed_workspace, test_db_pool, db_conn
):
    from src.server.database.workspace import create_workspace, delete_workspace

    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    other = str((await create_workspace(user_id=user, name="Other", status="running"))["workspace_id"])
    living, chat = await _make_bot(test_db_pool, user, ws)
    # Work it handed to another workspace outlives the bot, unmarked.
    work = await _hand_off(user, other, chat)
    elsewhere, its_chat = await _make_bot(test_db_pool, user, other)

    assert await delete_workspace(ws)

    assert not await bots_db.has_bot(living, user)
    assert await _marks(db_conn, chat, work, its_chat) == {
        chat: (None, None, False),
        work: (None, None, False),
        its_chat: (elsewhere, "conversation", False),
    }
    assert await _roles_without_a_bot(db_conn) == 0


async def test_a_persons_delete_takes_every_thread_their_bots_marked(
    seed_workspace, test_db_pool, db_conn
):
    """The one delete of a bot that clears ``bot_id`` alone, through the
    foreign key: it deletes the person's workspaces and so their threads in
    the same statement, and leaves no role behind."""
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    _bot_id, chat = await _make_bot(test_db_pool, user, ws)
    await _hand_off(user, ws, chat)

    await db_conn.execute("DELETE FROM users WHERE user_id = %s", (user,))

    cur = await db_conn.execute("SELECT COUNT(*) AS n FROM conversation_threads")
    assert (await cur.fetchone())["n"] == 0
    assert await _roles_without_a_bot(db_conn) == 0
