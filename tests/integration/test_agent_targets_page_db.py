"""The reads ``la message agents`` lists from, against real PostgreSQL.

``read_reached_page``: the threads the asking conversation started first,
then the one that started it, then the rest by workspace (the workspace with
the latest active thread first, latest active first within each), and the
total a page is short of. ``read_reached_bots``: the bots a send reaches.
Both filter by the SQL spelling of the rule ``place_refusal`` weighs one
thread by, so a thread is listed exactly when a send to it goes."""

from __future__ import annotations

import json
from uuid import uuid4

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _ws(db, user_id: str, name: str) -> str:
    workspace_id = str(uuid4())
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status)"
            " VALUES (%s, %s, %s, 'running')",
            (workspace_id, user_id, name),
        )
    return workspace_id


async def _thread(
    db,
    workspace_id: str,
    *,
    hours: int,
    started_by: str | None = None,
    archived=False,
    fork: dict | None = None,
    bot_id: str | None = None,
) -> str:
    """A thread last active ``hours`` ago; ``started_by`` stamps the agent
    origin that ``la threads new`` and a hand-off write, ``fork`` a side
    chat's record, ``bot_id`` makes it that bot's conversation."""
    thread_id = str(uuid4())
    metadata = (
        {"origin": {"type": "agent", "agent": "cli", "id": started_by}} if started_by else {}
    )
    if fork:
        metadata["fork"] = fork
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO conversation_threads (
                conversation_thread_id, workspace_id, current_status,
                thread_index, metadata, archived_at, updated_at, bot_id, bot_role
            )
            VALUES (
                %s, %s, 'completed',
                (SELECT count(*) FROM conversation_threads WHERE workspace_id = %s),
                %s::jsonb, CASE WHEN %s THEN NOW() END,
                NOW() - make_interval(hours => %s),
                %s, CASE WHEN %s::uuid IS NOT NULL THEN 'conversation' END
            )
            """,
            (
                thread_id, workspace_id, workspace_id, json.dumps(metadata), archived, hours,
                bot_id, bot_id,
            ),
        )
    return thread_id


async def test_own_threads_first_then_workspaces_by_their_latest_thread(
    seed_user, patched_get_db_connection
):
    from src.server.database import agent_messages as db

    conn = patched_get_db_connection
    user = seed_user["user_id"]
    semis, rates = await _ws(conn, user, "Semis"), await _ws(conn, user, "Rates")
    parent = await _thread(conn, rates, hours=40)
    asker = await _thread(conn, semis, hours=0, started_by=parent)
    mine_old = await _thread(conn, rates, hours=30, started_by=asker)
    mine_new = await _thread(conn, semis, hours=20, started_by=asker)
    rates_new = await _thread(conn, rates, hours=1)
    semis_new = await _thread(conn, semis, hours=2)
    rates_old = await _thread(conn, rates, hours=10)
    await _thread(conn, semis, hours=3, archived=True)
    # Another conversation's hand-off is only one of the rest.
    others = await _thread(conn, semis, hours=5, started_by=parent)

    async def page(**kwargs):
        rows, total = await db.read_reached_page(
            user,
            sender_thread_id=asker,
            started_by=parent,
            **{"workspace_id": None, "limit": 20, "offset": 0, **kwargs},
        )
        return [(r["thread_id"], r["place"]) for r in rows], total

    got, total = await page()
    assert got == [
        (mine_new, db.STARTED_HERE),
        (mine_old, db.STARTED_HERE),
        (parent, db.STARTED_ASKER),
        (rates_new, db.OTHER),
        (rates_old, db.OTHER),
        (semis_new, db.OTHER),
        (others, db.OTHER),
    ]
    assert total == 7

    assert await page(limit=2, offset=3) == ([(rates_new, db.OTHER), (rates_old, db.OTHER)], 7)
    assert await page(offset=7) == ([], 0)
    got, total = await page(workspace_id=rates)
    assert [t for t, _ in got] == [mine_old, parent, rates_new, rates_old]
    assert total == 4

    asker_row = await db.read_thread(asker)
    assert asker_row["started_by"] == parent


async def _bot(db, user_id: str, handle: str) -> str:
    bot_id = str(uuid4())
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO bots (bot_id, user_id, name, handle, description, reach)"
            " VALUES (%s, %s, %s, %s, 'Watches things.', 'all')",
            (bot_id, user_id, handle.title(), handle),
        )
    return bot_id


async def test_a_thread_is_listed_exactly_when_a_send_to_it_goes(
    seed_user, patched_get_db_connection
):
    """Every kind of thread the rule turns on, read both ways: listed by the
    SQL, and weighed by ``place_refusal`` on ``read_thread``'s row."""
    from src.server.database import agent_messages as db
    from src.server.services.agent_messages import place_refusal

    conn = patched_get_db_connection
    user = seed_user["user_id"]
    other, holder = f"other-{uuid4()}", f"shared-{uuid4()}"
    async with conn() as c, c.cursor() as cur:
        await cur.execute("INSERT INTO users (user_id) VALUES (%s)", (other,))
        await cur.execute(
            "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')",
            (holder,),
        )
    desk, gone = await _ws(conn, user, "Desk"), await _ws(conn, user, "Gone")
    shared, theirs = await _ws(conn, user, "Shared"), await _ws(conn, other, "Theirs")
    async with conn() as c, c.cursor() as cur:
        await cur.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (gone,))
        # Marked shared while still the user's, so only the personal check
        # tells it apart.
        await cur.execute(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by)"
            " VALUES (%s, %s, 'org', %s)",
            (shared, holder, user),
        )
    asker = await _thread(conn, desk, hours=0)
    parent = await _thread(conn, desk, hours=9)
    otto = await _bot(conn, user, "otto")
    nia = await _bot(conn, user, "nia")
    gone_bot = await _bot(conn, user, "old")
    side = {"kind": "side_chat", "thread_id": parent, "by": user}
    threads = {
        "plain": await _thread(conn, desk, hours=1),
        "parent": parent,
        "archived": await _thread(conn, desk, hours=2, archived=True),
        "deleted-workspace": await _thread(conn, gone, hours=3),
        "shared-workspace": await _thread(conn, shared, hours=4),
        "another-users": await _thread(conn, theirs, hours=5),
        "side-chat": await _thread(conn, desk, hours=6, fork=side),
        "closed-side-chat": await _thread(conn, desk, hours=7, fork={**side, "closed": True}),
        "otto": await _thread(conn, desk, hours=8, bot_id=otto),
        "nia": await _thread(conn, gone, hours=8, bot_id=nia),
        "old-bot": await _thread(conn, desk, hours=8, bot_id=gone_bot, archived=True),
    }

    rows, _ = await db.read_reached_page(
        user, sender_thread_id=asker, started_by=None, workspace_id=None, limit=50, offset=0
    )
    bots = await db.read_reached_bots(user, sender_thread_id=asker, workspace_id=None)
    listed = {r["thread_id"] for r in rows} | {b["thread_id"] for b in bots}
    reached = {
        name
        for name, thread_id in threads.items()
        if place_refusal(user, await db.read_thread(thread_id)) is None
    }

    by_id = {thread_id: name for name, thread_id in threads.items()}
    # A side chat still in its parent's panel is reached, but listed as
    # thread lists list it: not at all.
    assert {by_id[t] for t in listed} == reached - {"side-chat"}
    assert reached == {"plain", "parent", "side-chat", "otto"}
    # A bot's conversation is listed only as the bot.
    assert [b["handle"] for b in bots] == ["otto"]
    assert threads["otto"] not in {r["thread_id"] for r in rows}


async def test_bots_leave_out_the_asker_and_keep_to_a_workspace(
    seed_user, patched_get_db_connection
):
    from src.server.database import agent_messages as db

    conn = patched_get_db_connection
    user = seed_user["user_id"]
    home, desk = await _ws(conn, user, "Home"), await _ws(conn, user, "Desk")
    otto, rio = await _bot(conn, user, "otto"), await _bot(conn, user, "rio")
    otto_thread = await _thread(conn, home, hours=1, bot_id=otto)
    await _thread(conn, desk, hours=1, bot_id=rio)

    async def handles(**kwargs):
        rows = await db.read_reached_bots(user, **{"workspace_id": None, **kwargs})
        return [r["handle"] for r in rows]

    assert await handles(sender_thread_id=str(uuid4())) == ["otto", "rio"]
    assert await handles(sender_thread_id=otto_thread) == ["rio"]
    assert await handles(sender_thread_id=otto_thread, workspace_id=home) == []
    assert await handles(sender_thread_id=str(uuid4()), workspace_id=desk) == ["rio"]


async def test_a_workspace_bot_and_its_chats_are_out_of_reach(seed_user, patched_get_db_connection):
    """A bot that lives in a shared workspace is its holder's: neither its
    conversation for a group chat nor the person's own private chat with it
    is listed, as a bot or a conversation, and a send naming either by
    thread id finds nothing."""
    from src.server.database import agent_messages as db
    from src.server.database import bots as bots_db
    from src.server.database.conversation.threads_write import BotConversation, create_thread
    from src.server.database.shared_workspaces import insert_holder
    from src.server.services import agent_messages

    conn = patched_get_db_connection
    user = seed_user["user_id"]
    holder = f"shared-{uuid4()}"
    async with conn() as c, c.cursor() as cur:
        await insert_holder(cur, holder, "Semis")
    desk = await _ws(conn, holder, "Desk")
    bot_id = str(uuid4())
    async with conn() as c, c.transaction():
        await bots_db.insert_bot(
            c, bot_id=bot_id, user_id=holder, name="Desk", handle="desk",
            description="Answer the desk.", reach="workspace", workspace_id=desk, settings={},
            keeps_description=False, created_by=user,
        )
    calls, chat = str(uuid4()), str(uuid4())
    await create_thread(
        conversation_thread_id=calls, workspace_id=desk, current_status="completed",
        title="Desk", bot=BotConversation(bot_id, chat_id=str(uuid4()), shared=True),
    )
    await create_thread(
        conversation_thread_id=chat, workspace_id=desk, current_status="completed",
        title="Desk", created_by=user, bot=BotConversation(bot_id, member_id=user),
    )
    mine = await _ws(conn, user, "Mine")
    asker = await _thread(conn, mine, hours=0)
    otto = await _bot(conn, user, "otto")
    otto_thread = await _thread(conn, mine, hours=1, bot_id=otto)

    rows, total = await db.read_reached_page(
        user, sender_thread_id=asker, started_by=None, workspace_id=None, limit=50, offset=0
    )
    bots = await db.read_reached_bots(user, sender_thread_id=asker, workspace_id=None)
    assert rows == [] and total == 0
    assert [(b["handle"], b["thread_id"]) for b in bots] == [("otto", otto_thread)]
    for thread_id in (calls, chat):
        assert agent_messages.place_refusal(user, await db.read_thread(thread_id)) == "not_found"
        sent = await agent_messages.send(
            user_id=user, sender_thread_id=asker, run_id=None, target_thread_id=thread_id,
            text="hi", message_id=str(uuid4()),
        )
        assert (sent.thread_id, sent.refusal) == (thread_id, "not_found")
    # Its handle names no bot of the user's either.
    assert await bots_db.conversation_by_handle(user, "desk") is None
