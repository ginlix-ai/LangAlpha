"""A bot's threads against Postgres: the conversation it is made with, the
work it hands off, what every delete of a bot leaves behind, which is
never a thread that names a role and no bot, and a workspace bot's
conversations for group chats, private chats, moves and the delete of its
workspace."""

from __future__ import annotations

import asyncio
import uuid

import psycopg
import pytest
from psycopg.rows import dict_row, tuple_row

from src.server.database import artifacts
from src.server.database import bots as bots_db
from src.server.database.conversation.threads_read import get_threads_for_user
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
    assert caught.value.diag.constraint_name == "uq_threads_bot_calls"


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

    assert archived == [{"thread_id": chat, "workspace_id": ws}]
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


async def test_a_file_made_by_work_a_bot_handed_off_is_that_bots(
    seed_workspace, test_db_pool, db_conn
):
    """From any chat; another of the person's bots takes it only once bound,
    and a deleted one gives it up for good, its conversation brought back
    included."""
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)
    other_id, other_chat = await _make_bot(test_db_pool, user, ws)
    work = await _hand_off(user, ws, chat)
    record = await artifacts.record_creator(workspace_id=ws, path="cycle.html", thread_id=work)

    async def goes_to(beside=None, *, with_bots=True):
        found = await artifacts.destinations(
            user_id=user, artifact_id=record.artifact_id, beside_thread_id=beside,
            caller=user, with_bots=with_bots,
        )
        thread, rule = found.default
        return found, (rule, thread.thread_id)

    found, picked = await goes_to(other_chat)
    assert picked == ("bot", chat)
    # The one that sent the work leads, though the other is beside it.
    assert [(b.bot_id, b.made) for b in found.bots] == [(bot_id, "work"), (other_id, None)]
    # Where the person may not use bots, the file goes where it always did.
    assert (await goes_to(with_bots=False))[1] == ("creator", work)

    await artifacts.bind(
        user_id=user, artifact_id=record.artifact_id, thread_id=other_chat, caller=user
    )
    found, picked = await goes_to(chat)
    assert picked == ("bound", other_chat)
    assert found.automatic[1] == "bot"

    await bots_db.delete_bot(other_id, user)
    assert (await goes_to())[1] == ("bot", chat)
    await db_conn.execute(
        "UPDATE conversation_threads SET archived_at = NULL WHERE conversation_thread_id = %s",
        (other_chat,),
    )
    assert (await goes_to())[1] == ("bot", chat)


async def test_a_file_assigned_while_its_bot_is_deleted_is_not_kept_for_it(
    seed_workspace, test_db_pool, db_conn
):
    """The delete has let the bot's files go but not committed: an assignment
    then waits it out and finds the conversation archived, where it would
    have been left on a thread that takes comments again once brought back."""
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)
    work = await _hand_off(user, ws, chat)
    record = await artifacts.record_creator(workspace_id=ws, path="cycle.html", thread_id=work)

    async with test_db_pool.connection() as conn:
        async with conn.transaction(), conn.cursor() as cur:
            await cur.execute(
                "UPDATE conversation_threads SET archived_at = NOW()"
                " WHERE conversation_thread_id = %s",
                (chat,),
            )
            await bots_db._delete_bots(cur, "bot_id = %s", (bot_id,))
            assigning = asyncio.create_task(artifacts.bind(
                user_id=user, artifact_id=record.artifact_id, thread_id=chat, caller=user
            ))
            await asyncio.wait({assigning}, timeout=0.5)
            assert not assigning.done()
    with pytest.raises(artifacts.DestinationUnavailable):
        await assigning
    cur = await db_conn.execute(
        "SELECT bound_thread_id FROM share_links WHERE artifact_id = %s", (record.artifact_id,)
    )
    assert (await cur.fetchone())["bound_thread_id"] is None


async def test_a_bots_own_file_is_marked_as_its_and_the_one_beside_comes_next(
    seed_workspace, test_db_pool
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    maker, chat = await _make_bot(test_db_pool, user, ws)
    beside, beside_chat = await _make_bot(test_db_pool, user, ws)
    latest, _latest_chat = await _make_bot(test_db_pool, user, ws)
    record = await artifacts.record_creator(workspace_id=ws, path="note.md", thread_id=chat)

    found = await artifacts.destinations(
        user_id=user, artifact_id=record.artifact_id, beside_thread_id=beside_chat,
        caller=user, with_bots=True,
    )

    assert [(b.bot_id, b.made) for b in found.bots] == [
        (maker, "file"), (beside, None), (latest, None),
    ]


# ---- a bot's last words: its own chat's latest turn, or its latest group post ----


async def _group_chat(db_conn, workspace_id: str) -> str:
    thread_id = str(uuid.uuid4())
    await db_conn.execute(
        "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
        " thread_index, current_status, group_chat, workspace_shared_at)"
        " VALUES (%s, %s, (SELECT COALESCE(MAX(thread_index), -1) + 1"
        " FROM conversation_threads WHERE workspace_id = %s), 'completed', TRUE, NOW())",
        (thread_id, workspace_id, workspace_id),
    )
    return thread_id


async def _post(db_conn, chat: str, bot_id: str, user_id: str, text: str, at: str) -> None:
    """A bot's post in a group chat, ``at`` a Postgres time expression."""
    cur = await db_conn.execute(
        "SELECT COALESCE(MAX(number), 0) + 1 AS n FROM thread_posts WHERE thread_id = %s",
        (chat,),
    )
    number = (await cur.fetchone())["n"]
    await db_conn.execute(
        "INSERT INTO thread_posts (thread_id, author_kind, user_id, bot_id, bot_name,"
        f" bot_handle, number, text, created_at) VALUES (%s, 'bot', %s, %s, 'Mira', 'mira', %s, %s, {at})",
        (chat, user_id, bot_id, number, text),
    )


async def _indexed_turn(
    db_conn, seed_response, chat: str, *, user_text: str, answer_text: str,
    at: str, status: str = "completed",
) -> str:
    """A settled run of the bot's own chat and its row in the search index."""
    run_id = str(uuid.uuid4())
    await seed_response(run_id, chat, 0, status=status)
    await db_conn.execute(
        "INSERT INTO thread_search_turns (conversation_thread_id, turn_index,"
        " conversation_response_id, attempt_no, user_text, answer_text, turn_at, read_at)"
        f" VALUES (%s, 0, %s, 1, %s, %s, {at}, NOW())",
        (chat, run_id, user_text, answer_text),
    )
    return run_id


async def _listed(user_id: str) -> dict[str, dict]:
    return {b["bot_id"]: b for b in await bots_db.list_bots(user_id)}


async def test_a_bot_whose_only_words_are_a_group_post_lists_it_as_its_last_words(
    seed_workspace, test_db_pool, db_conn
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, _chat = await _make_bot(test_db_pool, user, ws)
    group = await _group_chat(db_conn, ws)
    await _post(db_conn, group, bot_id, user, "Semis look soft today.", "NOW()")
    cur = await db_conn.execute("SELECT created_at FROM thread_posts WHERE bot_id = %s", (bot_id,))
    posted = (await cur.fetchone())["created_at"]

    row = (await _listed(user))[bot_id]

    assert row["last_reply_text"] == "Semis look soft today."
    assert row["last_user_text"] == ""
    assert row["last_turn_at"] == posted


async def test_a_newer_turn_in_the_bots_own_chat_wins_over_an_older_group_post(
    seed_workspace, test_db_pool, db_conn, seed_response
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)
    group = await _group_chat(db_conn, ws)
    await _post(db_conn, group, bot_id, user, "Old group words.", "NOW() - interval '2 hours'")
    await _indexed_turn(
        db_conn, seed_response, chat, user_text="How is NVDA?", answer_text="Up two percent.",
        at="NOW() - interval '1 hour'",
    )

    row = (await _listed(user))[bot_id]

    assert (row["last_user_text"], row["last_reply_text"]) == ("How is NVDA?", "Up two percent.")
    cur = await db_conn.execute(
        "SELECT turn_at FROM thread_search_turns WHERE conversation_thread_id = %s", (chat,)
    )
    assert row["last_turn_at"] == (await cur.fetchone())["turn_at"]


async def test_a_post_in_a_deleted_workspace_is_not_the_bots_last_words(
    seed_workspace, test_db_pool, db_conn
):
    from src.server.database.workspace import create_workspace

    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    gone = str((await create_workspace(user_id=user, name="Gone", status="running"))["workspace_id"])
    bot_id, _chat = await _make_bot(test_db_pool, user, ws)
    live_chat, gone_chat = await _group_chat(db_conn, ws), await _group_chat(db_conn, gone)
    await _post(db_conn, live_chat, bot_id, user, "Still here.", "NOW() - interval '1 hour'")
    await _post(db_conn, gone_chat, bot_id, user, "Said in a dead place.", "NOW()")
    await db_conn.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (gone,))

    row = (await _listed(user))[bot_id]

    assert row["last_reply_text"] == "Still here."


async def test_the_bot_with_the_newer_group_post_lists_first_though_made_earlier(
    seed_workspace, test_db_pool, db_conn
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    older, _ = await _make_bot(test_db_pool, user, ws)
    newer, _ = await _make_bot(test_db_pool, user, ws)
    await db_conn.execute(
        "UPDATE bots SET created_at = NOW() - interval '3 days' WHERE bot_id = %s", (older,)
    )
    group = await _group_chat(db_conn, ws)
    await _post(db_conn, group, older, user, "Fresh words.", "NOW() + interval '1 hour'")

    assert [b["bot_id"] for b in await bots_db.list_bots(user)] == [older, newer]


async def test_a_bots_words_are_pending_while_its_fallback_post_is_still_to_come(
    seed_workspace, test_db_pool, db_conn, seed_response
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, chat = await _make_bot(test_db_pool, user, ws)
    # A call's turn: settled, its index row read and empty, its words owed in the group chat.
    run_id = await _indexed_turn(
        db_conn, seed_response, chat, user_text="", answer_text="", at="NOW()"
    )
    await db_conn.execute(
        "INSERT INTO hook_outbox (run_id, conversation_thread_id, hook_type, idempotency_key, status)"
        " VALUES (%s, %s, 'mention_fallback', %s, 'pending')",
        (run_id, chat, f"{run_id}:mention_fallback"),
    )
    assert (await _listed(user))[bot_id]["last_message_pending"] is True

    await db_conn.execute(
        "UPDATE hook_outbox SET status = 'claimed' WHERE run_id = %s", (run_id,)
    )
    assert (await _listed(user))[bot_id]["last_message_pending"] is True

    await db_conn.execute("UPDATE hook_outbox SET status = 'done' WHERE run_id = %s", (run_id,))
    assert (await _listed(user))[bot_id]["last_message_pending"] is False


# -- a workspace bot: one that lives in a shared workspace ----------------------

ORG = "org-acme"


async def _make_shared_workspace(
    conn_pool, *, everyone: bool = True, team_ids: tuple = (), members: tuple = (),
    name: str = "Desk",
):
    """A shared workspace on a holder of its own, made as the service makes one."""
    from src.server.database import shared_workspaces
    from src.server.database.workspace import create_workspace

    holder = shared_workspaces.new_holder_id()
    async with conn_pool.connection() as conn, conn.cursor() as cur:
        await shared_workspaces.insert_holder(cur, holder, name)
    ws = str((await create_workspace(user_id=holder, name=name, status="running"))["workspace_id"])
    async with conn_pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        await shared_workspaces.insert_shared(
            cur, workspace_id=ws, holder_id=holder, org_id=ORG, everyone=everyone,
            created_by="u-maker", members=[(m, "member") for m in members], team_ids=team_ids,
        )
    return holder, ws


async def _make_workspace_bot(conn_pool, holder: str, ws: str, *, handle: str | None = None):
    """A bot living in the shared workspace, made as ``create_bot`` makes one,
    and its conversation for a group chat there, made as its first call makes
    it."""
    from src.server.database import shared_bots

    bot_id = str(uuid.uuid4())
    async with conn_pool.connection() as conn, conn.transaction():
        await bots_db.insert_bot(
            conn, bot_id=bot_id, user_id=holder, name="Desk",
            handle=handle or f"desk-{bot_id[:6]}", description="Answer the desk.",
            reach="workspace", workspace_id=ws, settings={}, keeps_description=False,
            created_by="u-maker",
        )
        chat = await _group_chat(conn, ws)
        conversation = await shared_bots.chat_conversation(conn, bot_id, chat)
    return bot_id, conversation


async def _chat_conversations(conn_pool, bot_id: str) -> list[str]:
    async with conn_pool.connection() as conn:
        cur = await conn.execute(
            "SELECT conversation_thread_id::text AS id FROM conversation_threads"
            " WHERE bot_id = %s AND bot_role = 'conversation' AND bot_chat_id IS NOT NULL",
            (bot_id,),
        )
        return [r["id"] for r in await cur.fetchall()]


async def _shared_bot(conn_pool, **workspace):
    holder, ws = await _make_shared_workspace(conn_pool, **workspace)
    bot_id, calls = await _make_workspace_bot(conn_pool, holder, ws)
    return bot_id, calls


async def _open_chat(conn_pool, bot_id: str, member: str) -> str:
    """A private chat of ``member`` with the bot, made as ``open_chat`` makes it."""
    cur = await _one(conn_pool, "SELECT workspace_id::text AS ws FROM bots WHERE bot_id = %s", bot_id)
    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id, workspace_id=cur["ws"], current_status="completed",
        title="Desk", created_by=member, bot=BotConversation(bot_id, member_id=member),
    )
    return thread_id


async def _one(conn_pool, sql: str, *params):
    async with conn_pool.connection() as conn:
        return await (await conn.execute(sql, params)).fetchone()


async def test_a_workspace_bot_is_listed_for_everyone_its_workspace_reaches(
    seed_workspace, test_db_pool, db_conn
):
    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    own, _ = await _make_bot(test_db_pool, user, ws)
    holder, desk = await _make_shared_workspace(test_db_pool)
    open_bot, calls = await _make_workspace_bot(test_db_pool, holder, desk)
    team_bot, _ = await _shared_bot(test_db_pool, everyone=False, team_ids=("t-semis",))
    listed_bot, _ = await _shared_bot(test_db_pool, everyone=False, members=(user,))
    other_team, _ = await _shared_bot(test_db_pool, everyone=False, team_ids=("t-macro",))
    gone_holder, gone_ws = await _make_shared_workspace(test_db_pool)
    gone, _ = await _make_workspace_bot(test_db_pool, gone_holder, gone_ws)
    await db_conn.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (gone_ws,))
    chat = await _open_chat(test_db_pool, open_bot, user)
    someone_elses = await _open_chat(test_db_pool, team_bot, "u-cy")

    reach = bots_db.SharedReach(ORG, ("t-semis",))
    listed = {b["bot_id"]: b for b in await bots_db.list_bots(user, shared=reach)}

    assert set(listed) == {own, open_bot, team_bot, listed_bot}
    assert listed[open_bot]["created_by"] == "u-maker"
    assert "shared" not in listed[own]
    home = listed[open_bot]["shared"]
    assert (home["workspace_id"], home["workspace_name"]) == (desk, "Desk")
    assert "calls_thread_id" not in home
    assert home["role"] is None and home["row"].holder_id == holder
    assert listed[listed_bot]["shared"]["role"] == "member"
    # Their own private chat, never one for a group chat or another's.
    assert listed[open_bot]["thread_id"] == chat != calls
    assert str(listed[open_bot]["conversation"]["conversation_thread_id"]) == chat
    assert listed[open_bot]["conversation"]["last_seen_run_seq"] == 0
    assert listed[team_bot]["thread_id"] is None and listed[team_bot]["conversation"] is None
    assert someone_elses not in {b["thread_id"] for b in listed.values()}
    # Another organization's people see none of them; without a reach, own only.
    elsewhere = await bots_db.list_bots(user, shared=bots_db.SharedReach("org-b", ("t-semis",)))
    assert [b["bot_id"] for b in elsewhere] == [own]
    assert [b["bot_id"] for b in await bots_db.list_bots(user)] == [own]
    assert other_team not in listed and gone not in listed


async def test_the_workspace_bots_of_live_workspaces_are_read_by_id_and_by_workspace(
    seed_user, test_db_pool, db_conn
):
    from src.server.database import shared_bots

    holder, desk = await _make_shared_workspace(test_db_pool)
    first, _ = await _make_workspace_bot(test_db_pool, holder, desk)
    second, _ = await _make_workspace_bot(test_db_pool, holder, desk)

    found = await shared_bots.callees([first, second, str(uuid.uuid4())])
    assert set(found) == {first, second}
    assert {k: found[first][k] for k in ("holder_id", "workspace_id", "created_by")} == {
        "holder_id": holder, "workspace_id": desk, "created_by": "u-maker",
    }
    assert (found[first]["owner_name"], found[first]["workspace_name"]) == ("Desk", "Desk")
    assert [b["bot_id"] for b in await shared_bots.living_in([desk])] == [first, second]
    # Found whether or not it has a conversation, and it names none.
    assert (await shared_bots.get_workspace_bot(first))["thread_id"] is None
    assert [b["bot_id"] for b in await shared_bots.list_in([desk])] == [first, second]

    await db_conn.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (desk,))
    assert await shared_bots.living_in([desk]) == []
    assert (await shared_bots.callees([first]))[first]["workspace_name"] is None


async def test_a_persons_bot_is_no_workspace_bot(seed_workspace, test_db_pool):
    from src.server.database import shared_bots

    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    own, _ = await _make_bot(test_db_pool, user, ws)

    assert await shared_bots.callees([own]) == {}
    assert await shared_bots.get_workspace_bot(own) is None


async def test_handles_are_one_per_workspace(seed_user, test_db_pool):
    holder, desk = await _make_shared_workspace(test_db_pool)
    other_holder, other = await _make_shared_workspace(test_db_pool)
    await _make_workspace_bot(test_db_pool, holder, desk, handle="atlas")
    await _make_workspace_bot(test_db_pool, other_holder, other, handle="atlas")

    with pytest.raises(bots_db.HandleTaken):
        await _make_workspace_bot(test_db_pool, holder, desk, handle="atlas")


async def test_a_workspace_bots_last_words_are_its_private_chats_alone(
    seed_workspace, test_db_pool, db_conn, seed_response
):
    user = seed_workspace["user_id"]
    bot_id, calls = await _shared_bot(test_db_pool)
    reach = bots_db.SharedReach(ORG, ())
    # What it answered a group chat is no one's last words.
    await _indexed_turn(db_conn, seed_response, calls, user_text="call", answer_text="calls answer", at="NOW()")
    (listed,) = [b for b in await bots_db.list_bots(user, shared=reach) if b["bot_id"] == bot_id]
    assert listed["last_reply_text"] is None

    chat = await _open_chat(test_db_pool, bot_id, user)
    await _indexed_turn(db_conn, seed_response, chat, user_text="mine", answer_text="for you", at="NOW()")
    (listed,) = [b for b in await bots_db.list_bots(user, shared=reach) if b["bot_id"] == bot_id]
    assert listed["last_reply_text"] == "for you"


async def test_each_person_has_one_private_chat_and_each_group_chat_one_conversation(
    seed_user, test_db_pool
):
    from src.server.database import shared_bots

    bot_id, calls = await _shared_bot(test_db_pool)
    mine = await _open_chat(test_db_pool, bot_id, "u-ann")
    theirs = await _open_chat(test_db_pool, bot_id, "u-cy")
    with pytest.raises(psycopg.errors.UniqueViolation) as caught:
        await _open_chat(test_db_pool, bot_id, "u-ann")
    assert shared_bots.lost_chat_race(caught.value)
    chat_id = (await _one(
        test_db_pool,
        "SELECT bot_chat_id FROM conversation_threads WHERE conversation_thread_id = %s", calls,
    ))["bot_chat_id"]
    with pytest.raises(psycopg.errors.UniqueViolation) as caught:
        await create_thread(
            conversation_thread_id=str(uuid.uuid4()),
            workspace_id=(await shared_bots.private_chat_of(bot_id, "u-ann"))["workspace_id"],
            current_status="completed",
            bot=BotConversation(bot_id, chat_id=str(chat_id), shared=True),
        )
    assert not shared_bots.lost_chat_race(caught.value)

    assert (await shared_bots.private_chat_of(bot_id, "u-ann"))["thread_id"] == mine
    assert await shared_bots.private_chat_of(bot_id, "u-dee") is None
    assert await _chat_conversations(test_db_pool, bot_id) == [calls]
    assert {c["member_id"]: c["thread_id"] for c in await shared_bots.private_chats(bot_id)} == {
        "u-ann": mine, "u-cy": theirs,
    }
    row = await _one(
        test_db_pool,
        "SELECT workspace_shared_at IS NULL AS private, created_by FROM conversation_threads"
        " WHERE conversation_thread_id = %s",
        mine,
    )
    assert (row["private"], row["created_by"]) == (True, "u-ann")


async def test_a_private_chat_is_its_persons_alone_and_a_group_chats_conversation_the_workspaces(
    seed_user, test_db_pool
):
    from src.server.database.conversation import thread_reach

    bot_id, calls = await _shared_bot(test_db_pool)
    chat = await _open_chat(test_db_pool, bot_id, "u-ann")
    async with test_db_pool.connection() as conn:
        conn.row_factory = tuple_row  # as the app pool reads rows
        try:
            assert await thread_reach.hidden([chat, calls], "u-ann", conn=conn) == set()
            assert await thread_reach.hidden([chat, calls], "u-cy", conn=conn) == {chat}
            assert await thread_reach.private_to(chat, conn=conn) == "u-ann"
            assert await thread_reach.private_to(calls, conn=conn) is None
            # Each is a thread of the workspace as any other: the one for a
            # chat of its own is served on its computer as a shared thread
            # is, a private chat is not.
            assert await thread_reach.served_on_computer(chat, conn=conn) is False
            assert await thread_reach.served_on_computer(calls, conn=conn) is True
        finally:
            conn.row_factory = dict_row


async def test_a_reset_waits_on_every_chats_conversation_and_keeps_every_private_chat(
    seed_user, test_db_pool, db_conn, seed_response
):
    from src.server.database import shared_bots
    from src.server.database.runs.hook_jobs import CALL_FALLBACK_HOOK, CALL_HOOK

    bot_id, calls = await _shared_bot(test_db_pool)
    holder = (await _one(test_db_pool, "SELECT user_id FROM bots WHERE bot_id = %s", bot_id))["user_id"]
    chat = await _open_chat(test_db_pool, bot_id, "u-ann")

    run_id = str(uuid.uuid4())
    await seed_response(run_id, calls, 0, status="in_progress")
    with pytest.raises(shared_bots.BotBusy):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.reset_chats(conn, bot_id, holder)
    await db_conn.execute(
        "UPDATE conversation_responses SET status = 'completed' WHERE conversation_response_id = %s",
        (run_id,),
    )
    await db_conn.execute(
        "INSERT INTO hook_outbox (run_id, conversation_thread_id, hook_type, idempotency_key, status)"
        " VALUES (%s, %s, %s, %s, 'pending')",
        (run_id, calls, CALL_HOOK, f"{run_id}:call"),
    )
    with pytest.raises(shared_bots.BotBusy):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.reset_chats(conn, bot_id, holder)
    await db_conn.execute("UPDATE hook_outbox SET status = 'done' WHERE run_id = %s", (run_id,))
    # A finished call's fallback answer reads the thread's last turn, which
    # an archived thread no longer names the bot for.
    await db_conn.execute(
        "INSERT INTO hook_outbox (run_id, conversation_thread_id, hook_type, idempotency_key, status)"
        " VALUES (%s, %s, %s, %s, 'pending')",
        (run_id, calls, CALL_FALLBACK_HOOK, f"{run_id}:mention_fallback"),
    )
    with pytest.raises(shared_bots.BotBusy):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.reset_chats(conn, bot_id, holder)
    await db_conn.execute("UPDATE hook_outbox SET status = 'done' WHERE run_id = %s", (run_id,))
    # A turn running in someone's private chat holds nothing up.
    await seed_response(str(uuid.uuid4()), chat, 0, status="in_progress")

    async with test_db_pool.connection() as conn, conn.transaction():
        old = await shared_bots.reset_chats(conn, bot_id, holder)
    assert [o["thread_id"] for o in old] == [calls]
    assert await _marks(db_conn, calls, chat) == {
        calls: (None, None, True),
        chat: (bot_id, "conversation", False),
    }
    assert await _chat_conversations(test_db_pool, bot_id) == []


async def test_a_move_leaves_its_calls_archived_and_its_chats_with_their_people(
    seed_user, test_db_pool, db_conn, seed_response
):
    from src.server.database import shared_bots

    holder, desk = await _make_shared_workspace(test_db_pool)
    to_holder, to = await _make_shared_workspace(test_db_pool, name="Macro")
    bot_id, calls = await _make_workspace_bot(test_db_pool, holder, desk, handle="atlas")
    chat = await _open_chat(test_db_pool, bot_id, "u-ann")
    await shared_bots.set_tuning(bot_id, holder, desk, llm_model="m-2")

    # A turn running in any conversation of it holds the move up.
    run_id = str(uuid.uuid4())
    await seed_response(run_id, chat, 0, status="in_progress")
    with pytest.raises(shared_bots.BotBusy):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.move_bot(conn, bot_id, holder, to, to_holder)
    await db_conn.execute(
        "UPDATE conversation_responses SET status = 'completed' WHERE conversation_response_id = %s",
        (run_id,),
    )

    async with test_db_pool.connection() as conn, conn.transaction():
        old = await shared_bots.move_bot(conn, bot_id, holder, to, to_holder)
    assert old == [{"thread_id": calls, "workspace_id": desk}]
    # The one for a group chat is archived as a reset leaves it; the private chat
    # stays its person's, open.
    assert await _marks(db_conn, calls, chat) == {
        calls: (None, None, True), chat: (None, None, False),
    }
    row = await _one(test_db_pool, "SELECT user_id, workspace_id::text AS ws FROM bots WHERE bot_id = %s", bot_id)
    assert (row["user_id"], row["ws"]) == (to_holder, to)
    # A tuning write authorized in the old workspace finds nothing to change.
    with pytest.raises(shared_bots.BotGone):
        await shared_bots.set_tuning(bot_id, holder, desk, llm_model="m-3")
    row = await _one(
        test_db_pool,
        "SELECT llm_model FROM conversation_threads WHERE conversation_thread_id = %s", chat,
    )
    assert row["llm_model"] == "m-2"
    assert await _chat_conversations(test_db_pool, bot_id) == []
    assert await shared_bots.private_chat_of(bot_id, "u-ann") is None
    # It keeps running on what its editors picked.
    assert (await shared_bots.get_workspace_bot(bot_id))["llm_model"] == "m-2"
    # Its old holder no longer holds it: a second move by it finds nothing.
    async with test_db_pool.connection() as conn, conn.transaction():
        assert await shared_bots.move_bot(conn, bot_id, holder, desk, holder) is None


async def test_a_move_is_refused_where_its_handle_is_taken_or_the_workspace_is_gone(
    seed_user, test_db_pool, db_conn
):
    from src.server.database import shared_bots

    holder, desk = await _make_shared_workspace(test_db_pool)
    to_holder, to = await _make_shared_workspace(test_db_pool, name="Macro")
    bot_id, calls = await _make_workspace_bot(test_db_pool, holder, desk, handle="atlas")
    await _make_workspace_bot(test_db_pool, to_holder, to, handle="atlas")

    with pytest.raises(bots_db.HandleTaken):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.move_bot(conn, bot_id, holder, to, to_holder)
    # Refused whole: the bot and its conversations are as they were.
    assert await _chat_conversations(test_db_pool, bot_id) == [calls]

    gone_holder, gone = await _make_shared_workspace(test_db_pool, name="Gone")
    await db_conn.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (gone,))
    with pytest.raises(bots_db.WorkspaceGone):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.move_bot(conn, bot_id, holder, gone, gone_holder)
    assert await _chat_conversations(test_db_pool, bot_id) == [calls]


async def test_a_private_chat_is_opened_only_while_the_bot_lives_there(
    seed_user, test_db_pool, db_conn
):
    from src.server.database import shared_bots

    holder, desk = await _make_shared_workspace(test_db_pool)
    to_holder, to = await _make_shared_workspace(test_db_pool, name="Macro")
    bot_id, _ = await _make_workspace_bot(test_db_pool, holder, desk)
    await shared_bots.set_tuning(bot_id, holder, desk, llm_model="m-2", reasoning_effort="high")

    async with test_db_pool.connection() as conn, conn.transaction():
        tuning = await shared_bots.hold_for_chat(conn, bot_id, holder, desk)
    assert tuning == {"llm_model": "m-2", "reasoning_effort": "high"}

    async with test_db_pool.connection() as conn, conn.transaction():
        await shared_bots.move_bot(conn, bot_id, holder, to, to_holder)
    with pytest.raises(shared_bots.BotGone):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.hold_for_chat(conn, bot_id, holder, desk)

    await db_conn.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (to,))
    with pytest.raises(shared_bots.BotGone):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_bots.hold_for_chat(conn, bot_id, to_holder, to)


async def test_a_workspace_bots_live_in_is_deleted_only_with_them(
    seed_user, patched_get_db_connection, test_db_pool, db_conn
):
    from src.server.database import workspace as workspace_db

    holder, desk = await _make_shared_workspace(test_db_pool)
    first, calls = await _make_workspace_bot(test_db_pool, holder, desk)
    second, _ = await _make_workspace_bot(test_db_pool, holder, desk)

    with pytest.raises(workspace_db.WorkspaceHasBots) as refused:
        await workspace_db.refuse_if_bots(desk)
    assert refused.value.bot_ids == [first, second]
    with pytest.raises(workspace_db.WorkspaceHasBots):
        await workspace_db.delete_workspace(desk)
    row = await _one(test_db_pool, "SELECT status FROM workspaces WHERE workspace_id = %s", desk)
    assert row["status"] != "deleted"

    retired: list = []
    assert await workspace_db.delete_workspace(desk, force_bots=True, retired_bots=retired)
    assert {b["bot_id"] for b in retired} == {first, second}
    row = await _one(test_db_pool, "SELECT count(*) AS n FROM bots WHERE workspace_id = %s", desk)
    assert row["n"] == 0
    assert await _marks(db_conn, calls) == {calls: (None, None, False)}


async def test_a_persons_workspace_deletes_its_bots_with_it_unasked(
    seed_workspace, patched_get_db_connection, test_db_pool
):
    from src.server.database import workspace as workspace_db

    user, ws = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    await _make_bot(test_db_pool, user, ws)

    await workspace_db.refuse_if_bots(ws)
    assert await workspace_db.delete_workspace(ws)


async def test_a_change_of_model_reaches_every_conversation_of_the_bot(seed_user, test_db_pool):
    from src.server.database import shared_bots

    holder, desk = await _make_shared_workspace(test_db_pool)
    bot_id, calls = await _make_workspace_bot(test_db_pool, holder, desk)
    chat = await _open_chat(test_db_pool, bot_id, "u-ann")
    await shared_bots.set_tuning(bot_id, holder, desk, llm_model="m-2")
    for thread in (calls, chat):
        row = await _one(
            test_db_pool,
            "SELECT llm_model FROM conversation_threads WHERE conversation_thread_id = %s", thread,
        )
        assert row["llm_model"] == "m-2"
    # And one made by a later call.
    async with test_db_pool.connection() as conn, conn.transaction():
        later = await shared_bots.chat_conversation(conn, bot_id, await _group_chat(conn, desk))
    row = await _one(
        test_db_pool,
        "SELECT llm_model FROM conversation_threads WHERE conversation_thread_id = %s", later,
    )
    assert row["llm_model"] == "m-2"


async def test_who_may_make_bots_is_kept_on_the_workspace(seed_user, test_db_pool):
    from src.server.database import shared_workspaces

    user = seed_user["user_id"]
    _holder, desk = await _make_shared_workspace(test_db_pool, members=(user,))
    made = await shared_workspaces.get_shared_workspace(desk)
    assert (made.bot_makers, made.bot_outside_calls) == ("members", False)

    before = made.access_revision
    assert await shared_workspaces.set_bot_settings(desk, bot_makers="managers")
    after = await shared_workspaces.get_shared_workspace(desk)
    assert (after.bot_makers, after.bot_outside_calls) == ("managers", False)
    # A create that read the old rule is refused at its commit.
    assert after.access_revision == before + 1
    with pytest.raises(shared_workspaces.AccessChanged):
        async with test_db_pool.connection() as conn, conn.transaction():
            await shared_workspaces.hold_access(conn, desk, before)
    async with test_db_pool.connection() as conn, conn.transaction():
        await shared_workspaces.hold_access(conn, desk, after.access_revision)
    # Turning outside calls on keeps who makes bots, and moves the revision.
    assert await shared_workspaces.set_bot_settings(desk, bot_outside_calls=True)
    on = await shared_workspaces.get_shared_workspace(desk)
    assert (on.bot_makers, on.bot_outside_calls) == ("managers", True)
    assert on.access_revision == after.access_revision + 1
    assert not await shared_workspaces.set_bot_settings(str(uuid.uuid4()), bot_makers="members")


async def test_a_conversation_for_its_own_workspaces_chat_is_shared_with_it_from_the_start(
    seed_user, test_db_pool, db_conn
):
    _bot_id, calls = await _shared_bot(test_db_pool)
    cur = await db_conn.execute(
        "SELECT workspace_shared_at IS NOT NULL AS shared, workspace_shared_by"
        " FROM conversation_threads WHERE conversation_thread_id = %s",
        (calls,),
    )
    row = await cur.fetchone()
    # Shared by no one person: the bot's, for everyone the workspace reaches.
    assert (row["shared"], row["workspace_shared_by"]) == (True, None)


async def test_a_workspace_bots_model_outlives_a_callers_preferences(
    seed_user, test_db_pool, db_conn
):
    from src.server.database.conversation.thread_settings import clear_thread_llm_model

    _bot_id, calls = await _shared_bot(test_db_pool)
    await db_conn.execute(
        "UPDATE conversation_threads SET llm_model = 'editors-model'"
        " WHERE conversation_thread_id = %s",
        (calls,),
    )
    assert not await clear_thread_llm_model(calls, "editors-model")
    cur = await db_conn.execute(
        "SELECT llm_model FROM conversation_threads WHERE conversation_thread_id = %s", (calls,)
    )
    assert (await cur.fetchone())["llm_model"] == "editors-model"


async def test_no_one_becomes_the_starter_of_a_conversation_left_behind(
    seed_user, test_db_pool, db_conn
):
    """The first send into a moved bot's old conversation names no starter,
    who could otherwise make private or delete everyone's calls; a thread
    some other door made still gets its first sender."""
    from src.server.database import shared_bots
    from src.server.database.conversation.senders import stamp_thread_creator

    holder, desk = await _make_shared_workspace(test_db_pool)
    to_holder, to = await _make_shared_workspace(test_db_pool, name="Macro")
    bot_id, calls = await _make_workspace_bot(test_db_pool, holder, desk)
    async with test_db_pool.connection() as conn, conn.transaction():
        await shared_bots.move_bot(conn, bot_id, holder, to, to_holder)
    plain = str(uuid.uuid4())
    await create_thread(conversation_thread_id=plain, workspace_id=desk, current_status="completed")

    await stamp_thread_creator(calls, "u-ann")
    await stamp_thread_creator(plain, "u-ann")
    cur = await db_conn.execute(
        "SELECT conversation_thread_id::text AS id, created_by FROM conversation_threads"
        " WHERE conversation_thread_id = ANY(%s::uuid[])",
        ([calls, plain],),
    )
    assert {r["id"]: r["created_by"] for r in await cur.fetchall()} == {calls: None, plain: "u-ann"}


async def test_no_link_opens_a_workspace_bots_conversation(seed_workspace, test_db_pool, db_conn):
    """A link turned on for one for a group chat or a private chat, by any
    write, opens nothing; nor may the share write turn one on."""
    from src.server.database.conversation.threads_read import get_thread_by_share_token
    from src.server.database.conversation.threads_write import update_thread_sharing

    holder, desk = await _make_shared_workspace(test_db_pool)
    bot_id, calls = await _make_workspace_bot(test_db_pool, holder, desk)
    chat = await _open_chat(test_db_pool, bot_id, "u-ann")
    _own_bot, own_chat = await _make_bot(
        test_db_pool, seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    )
    assert await update_thread_sharing(calls, True) is None
    assert await update_thread_sharing(chat, True) is None
    assert (await update_thread_sharing(own_chat, True))["is_shared"] is True
    for thread, token in ((calls, "tok-calls"), (chat, "tok-chat")):
        await db_conn.execute(
            "UPDATE conversation_threads SET is_shared = TRUE, share_token = %s"
            " WHERE conversation_thread_id = %s",
            (token, thread),
        )
        assert await get_thread_by_share_token(token) is None
    own = await _one(
        test_db_pool,
        "SELECT share_token FROM conversation_threads WHERE conversation_thread_id = %s", own_chat,
    )
    assert await get_thread_by_share_token(own["share_token"]) is not None


async def test_old_posts_name_a_moved_bots_new_workspace_to_no_one(
    seed_user, test_db_pool, db_conn
):
    """A's chat read after the bot moved to Macro names no workspace for it,
    neither on its own post nor where a member called it, and not Macro's
    holder's name either; before the move it names A. The text a bot reads
    of that chat, which its work shows to everyone in it, says the same."""
    from src.server.database import shared_bots
    from src.server.database import thread_posts as posts_db
    from src.server.models.thread_post import thread_post
    from src.server.services.thread_posts.context import post_recipients

    holder, desk = await _make_shared_workspace(test_db_pool)
    to_holder, to = await _make_shared_workspace(test_db_pool, name="Macro")
    bot_id, _ = await _make_workspace_bot(test_db_pool, holder, desk)
    chat = await _group_chat(db_conn, desk)
    await db_conn.execute(
        "INSERT INTO thread_posts (thread_id, author_kind, user_id, number, text, to_bot_id)"
        " VALUES (%s, 'member', 'u-ann', 1, 'hi @desk', %s)",
        (chat, bot_id),
    )
    await _post(db_conn, chat, bot_id, holder, "hello", "NOW()")

    async def read() -> tuple:
        rows, _ = await posts_db.page(chat, limit=10)
        call, answer = (thread_post(r) for r in rows)
        return answer.author, call.to_bots[0].owner, post_recipients(rows[0])

    author, owner, called = await read()
    assert "another workspace" not in called
    assert author.home_workspace.workspace_id == desk and owner.home_workspace.workspace_id == desk

    async with test_db_pool.connection() as conn, conn.transaction():
        await shared_bots.move_bot(conn, bot_id, holder, to, to_holder)
    author, owner, called = await read()
    assert called.endswith("bot of another workspace") and "Macro" not in called
    assert (author.home_workspace, author.owner_kind) == (None, "workspace")
    assert (owner.home_workspace, owner.kind, owner.name) == (None, "workspace", None)
    assert to not in str(author.model_dump()) + str(owner.model_dump())


async def test_a_photo_is_not_written_once_its_uploaders_rights_moved(seed_user, test_db_pool):
    from src.server.database import shared_workspaces

    holder, desk = await _make_shared_workspace(test_db_pool)
    bot_id, _calls = await _make_workspace_bot(test_db_pool, holder, desk)
    read_at = (await shared_workspaces.get_shared_workspace(desk)).access_revision

    async def hold(conn):
        await shared_workspaces.hold_access(conn, desk, read_at)

    async def write(url):
        return await bots_db.update_bot(bot_id, holder, settings={"avatar": {"kind": "photo", "url": url}}, hold=hold)

    assert (await write("one"))["settings"]["avatar"]["url"] == "one"
    assert await shared_workspaces.set_bot_settings(desk, bot_makers="managers")
    with pytest.raises(shared_workspaces.AccessChanged):
        await write("two")
    assert (await bots_db.get_bot(bot_id, holder))["settings"]["avatar"]["url"] == "one"


async def test_a_bots_work_is_listed_newest_or_latest_active_first(
    seed_workspace, test_db_pool, db_conn
):
    user_id, workspace_id = seed_workspace["user_id"], str(seed_workspace["workspace_id"])
    bot_id, conversation = await _make_bot(test_db_pool, user_id, workspace_id)
    older = await _hand_off(user_id, workspace_id, conversation)
    newer = await _hand_off(user_id, workspace_id, conversation)
    for thread_id, created, updated in ((older, 2, 0), (newer, 1, 1)):
        await db_conn.execute(
            "UPDATE conversation_threads SET created_at = NOW() - make_interval(days => %s),"
            " updated_at = NOW() - make_interval(days => %s) WHERE conversation_thread_id = %s",
            (created, updated, thread_id),
        )

    async def listed(sort_by: str) -> list[str]:
        rows, _ = await get_threads_for_user(user_id, sort_by=sort_by, work_of_bot=bot_id)
        return [str(row["conversation_thread_id"]) for row in rows]

    assert await listed("created_at") == [newer, older]
    assert await listed("updated_at") == [older, newer]
