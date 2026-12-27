"""Storage for the bots that live in a shared workspace (migration 190).

A workspace bot is a ``bots`` row like a person's, of reach ``workspace``,
whose ``user_id`` is the workspace's holder and whose ``workspace_id`` is
the workspace (``bots.WORKSPACE_BOT``), so every per-owner read in
``database/bots.py`` works on it given the holder. The reads here are keyed
by the bot or the workspace instead, for the people the workspace reaches,
who are not its owner.

It has no conversation of its own until it is called or opened, so what it
runs on (``llm_model``, ``reasoning_effort``) is on its own row, which each
conversation copies when made. Two kinds, all threads of its workspace: a
private chat per person who opened one, started by them and kept private,
marked with them in ``bot_member_id`` (``_sql.member_chat_of``), and one per
group chat it was called in, where that chat's calls run in order, marked
with it in ``bot_chat_id`` (``_sql.chat_conversation_of``). So chats answer
beside each other, and one never reads another's words. A chat of the bot's
own workspace is open to that whole workspace, and so is its conversation; a
conversation for another workspace's chat is open to nobody by the ordinary
thread rule (``_sql.outside_conversation``), only to those who can open the
chat as well (``access.thread_access``).
"""

from __future__ import annotations

import uuid
from typing import Any, Optional

import psycopg
from psycopg.rows import dict_row, tuple_row

from src.server.database import pool
from src.server.database.bots import (
    _BOT_SELECT,
    WORKSPACE_BOT,
    WorkspaceGone,
    _bot_row,
    _refused,
    archive_conversations,
    hold_live_workspace,
)
from src.server.database.conversation import _sql, errors
from src.server.database.conversation.threads_write import BotConversation, create_thread

#: One private chat per bot and person, and one conversation per bot and
#: group chat (migration 190).
MEMBER_CHAT_INDEX = "uq_threads_bot_member_chat"
CHAT_INDEX = "uq_threads_bot_chat"

#: What a call to a workspace bot is checked against, as :func:`callees`
#: reads it: ``workspace_name`` is its workspace's while that is live, None
#: once it is deleted.
_CALLEE_COLS = (
    "b.bot_id::text AS bot_id, b.user_id AS holder_id,"
    " b.workspace_id::text AS workspace_id, b.created_by, b.name, b.handle,"
    " b.description, b.created_at, b.settings->'avatar' AS look,"
    " u.name AS owner_name, w.name AS workspace_name"
)
_CALLEE_FROM = (
    "bots b LEFT JOIN users u ON u.user_id = b.user_id"
    " LEFT JOIN workspaces w ON w.workspace_id = b.workspace_id AND w.status <> 'deleted'"
)


async def callees(bot_ids: list[str]) -> dict[str, dict[str, Any]]:
    """The workspace bots among ``bot_ids`` (normalized ids), by bot: a
    person's bot and one that is gone are left out."""
    if not bot_ids:
        return {}
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_CALLEE_COLS} FROM {_CALLEE_FROM}"
            f" WHERE b.bot_id = ANY(%s::uuid[]) AND {WORKSPACE_BOT}",
            (list(bot_ids),),
        )
        return {r["bot_id"]: dict(r) for r in await cur.fetchall()}


async def living_in(workspace_ids: list[str]) -> list[dict[str, Any]]:
    """The bots living in the live workspaces ``workspace_ids``, oldest
    first, as :func:`callees` reads each."""
    if not workspace_ids:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_CALLEE_COLS} FROM {_CALLEE_FROM}"
            f" WHERE b.workspace_id = ANY(%s::uuid[]) AND {WORKSPACE_BOT}"
            " AND w.workspace_id IS NOT NULL ORDER BY b.created_at, b.bot_id",
            (list(workspace_ids),),
        )
        return [dict(r) for r in await cur.fetchall()]


async def list_in(workspace_ids: list[str]) -> list[dict[str, Any]]:
    """The bots of the workspaces ``workspace_ids``, oldest first, each with
    its workspace's name now (``workspace_name``)."""
    if not workspace_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                f"{_BOT_SELECT} WHERE b.workspace_id = ANY(%s::uuid[]) AND {WORKSPACE_BOT}"
                " ORDER BY b.created_at, b.bot_id",
                (list(workspace_ids),),
            )
            rows = [_bot_row(cur, r) for r in await cur.fetchall()]
            names = await _names(cur, {str(r["workspace_id"]) for r in rows})
    for row in rows:
        row["workspace_name"] = names.get(str(row["workspace_id"]))
    return rows


async def workspace_names(workspace_ids: list[str]) -> dict[str, Optional[str]]:
    """The names of the workspaces ``workspace_ids``, by workspace."""
    if not workspace_ids:
        return {}
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        return await _names(cur, set(workspace_ids))


async def _names(cur, workspace_ids: set[str]) -> dict[str, Optional[str]]:
    if not workspace_ids:
        return {}
    await cur.execute(
        "SELECT workspace_id::text, name FROM workspaces WHERE workspace_id = ANY(%s::uuid[])",
        (sorted(workspace_ids),),
    )
    return dict(await cur.fetchall())


async def get_workspace_bot(bot_id: str) -> Optional[dict[str, Any]]:
    """One workspace bot; None for any other bot, a person's included."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                f"{_BOT_SELECT} WHERE b.bot_id = %s AND {WORKSPACE_BOT}", (bot_id,)
            )
            return _bot_row(cur, await cur.fetchone())


class BotBusy(Exception):
    """A conversation of the bot has a turn running or a call or message
    queued, which archiving or unmarking it would drop unanswered."""


#: A turn of one of the threads ``%(threads)s`` is running, or a call to the
#: bot, a finished call's fallback answer, a message or the resume of a turn
#: a restart stopped is queued for it: archiving or unmarking it now would
#: drop them, since a queued call's delivery, a fallback and a resume find a
#: thread that is no bot's owed nothing.
_BUSY = """(
    EXISTS (SELECT 1 FROM conversation_responses r
             WHERE r.conversation_thread_id = ANY(%(threads)s::uuid[])
               AND r.status = 'in_progress')
    OR EXISTS (SELECT 1 FROM hook_outbox o
                WHERE o.conversation_thread_id = ANY(%(threads)s::uuid[])
                  AND (o.hook_type = ANY(%(calls)s) OR o.hook_type = 'steer')
                  AND o.status IN ('pending', 'claimed'))
)"""


async def _refuse_busy(cur, thread_ids: list[str]) -> None:
    """Lock the threads ``thread_ids``, so a turn's start that writes one is
    waited out before the check, then raise :class:`BotBusy` while any is
    busy (``_BUSY``)."""
    from src.server.database.runs.hook_jobs import (
        CALL_FALLBACK_HOOK,
        MENTION_FALLBACK_HOOK,
        RESTART_RESUME_HOOK,
    )
    from src.server.database.thread_posts import MENTION_HOOKS

    if not thread_ids:
        return
    await cur.execute(
        "SELECT 1 FROM conversation_threads WHERE conversation_thread_id = ANY(%s::uuid[])"
        " ORDER BY conversation_thread_id FOR UPDATE",
        (thread_ids,),
    )
    await cur.execute(
        f"SELECT {_BUSY} AS busy",
        {
            "threads": thread_ids,
            "calls": [
                *MENTION_HOOKS, MENTION_FALLBACK_HOOK, CALL_FALLBACK_HOOK, RESTART_RESUME_HOOK,
            ],
        },
    )
    held = await cur.fetchone()
    if held is not None and held["busy"]:
        raise BotBusy()


async def _retire_chats(cur, bot_id: str) -> list[dict[str, str]]:
    """Under the bot's row lock, archive every conversation the bot has for a
    group chat and take the bot off it, so the chat's next call starts a new
    one. ``bot_chat_id`` stays: it is what keeps one for another workspace's
    chat from ever getting a starter (``senders.stamp_thread_creator``). The
    archived threads (``bots.archive_conversations``)."""
    archived = await archive_conversations(cur, bot_id)
    await cur.execute(
        "UPDATE conversation_threads t SET bot_id = NULL, bot_role = NULL"
        f" WHERE {_sql.any_conversation_of('%s')} AND t.bot_member_id IS NULL",
        (bot_id,),
    )
    return archived


async def _conversations(cur, bot_id: str, *, private: bool) -> list[str]:
    """The bot's conversations for group chats, its private chats too with
    ``private``. In a statement after the bot's row is locked: a post that
    held it before may have made one."""
    await cur.execute(
        "SELECT t.conversation_thread_id::text AS thread_id FROM conversation_threads t"
        f" WHERE {_sql.any_conversation_of('%s')} AND (%s OR t.bot_member_id IS NULL)",
        (bot_id, private),
    )
    return [r["thread_id"] for r in await cur.fetchall()]


async def reset_chats(conn, bot_id: str, holder_id: str) -> Optional[list[dict[str, str]]]:
    """In the caller's transaction, start the bot over in every group chat
    (:func:`_retire_chats`); its private chats stay as they are. The bot's
    row is locked first, which a post calling it holds until it has filed the
    call, so a call is either seen here or starts the new conversation.
    Raises :class:`BotBusy` while a turn runs in one of them or a call, a
    call's fallback answer or a message waits for it. The archived threads;
    None when there is no such bot."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT 1 FROM bots b WHERE b.bot_id = %s AND b.user_id = %s AND {WORKSPACE_BOT}"
            " FOR UPDATE",
            (bot_id, holder_id),
        )
        if await cur.fetchone() is None:
            return None
        await _refuse_busy(cur, await _conversations(cur, bot_id, private=False))
        return await _retire_chats(cur, bot_id)


async def move_bot(
    conn,
    bot_id: str,
    holder_id: str,
    target_workspace_id: str,
    target_holder_id: str,
    *,
    target_revision: Optional[int] = None,
) -> Optional[list[dict[str, str]]]:
    """In the caller's transaction, move the workspace bot ``bot_id``, held
    by ``holder_id``, into the shared workspace ``target_workspace_id``,
    held by ``target_holder_id``. Both workspaces are held against a delete
    first, in id order so two moves the other way queue rather than
    deadlock, then the bot's row, then each of its conversations
    (:func:`_refuse_busy`). Every conversation it had stays behind in the
    old workspace, without the bot: those for group chats archived, as a
    reset leaves them, and each private chat as its person's private thread;
    so does its memory there.

    The archived threads, for the caller to end what archiving them ends;
    None when there is no such bot. Raises :class:`BotBusy` while a
    conversation of it is busy, ``bots.WorkspaceGone`` once either workspace
    is deleted, ``shared_workspaces.AccessChanged`` once the target's access
    moved past ``target_revision``, the one the mover's right to make bots
    there was read at, and ``bots.HandleTaken`` when a bot of the target has
    its handle."""
    source = await _workspace_of_bot(conn, bot_id, holder_id)
    if source is None:
        return None
    for workspace_id in sorted({source, str(target_workspace_id)}):
        await hold_live_workspace(conn, workspace_id)
    if target_revision is not None:
        from src.server.database.shared_workspaces import hold_access

        await hold_access(conn, str(target_workspace_id), target_revision)
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT b.handle, b.workspace_id::text AS workspace_id FROM bots b
             WHERE b.bot_id = %s AND b.user_id = %s AND {WORKSPACE_BOT}
            FOR UPDATE
            """,
            (bot_id, holder_id),
        )
        bot = await cur.fetchone()
        if bot is None or bot["workspace_id"] != source:
            # Deleted, or moved by another request since it was read.
            return None
        await _refuse_busy(cur, await _conversations(cur, bot_id, private=True))
        archived = await _retire_chats(cur, bot_id)
        await cur.execute(
            "UPDATE conversation_threads t SET bot_id = NULL, bot_role = NULL,"
            f" updated_at = NOW() WHERE {_sql.any_conversation_of('%s')}",
            (bot_id,),
        )
        try:
            await cur.execute(
                "UPDATE bots SET user_id = %s, workspace_id = %s, updated_at = NOW()"
                " WHERE bot_id = %s",
                (target_holder_id, target_workspace_id, bot_id),
            )
        except psycopg.errors.IntegrityError as e:
            raise _refused(e, bot["handle"]) from e
    return archived


async def _workspace_of_bot(conn, bot_id: str, holder_id: str) -> Optional[str]:
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"SELECT b.workspace_id::text FROM bots b"
            f" WHERE b.bot_id = %s AND b.user_id = %s AND {WORKSPACE_BOT}",
            (bot_id, holder_id),
        )
        row = await cur.fetchone()
    return row[0] if row and row[0] else None


async def chat_conversation(conn, bot_id: str, chat_id: str) -> Optional[str]:
    """In the transaction of a post that calls the workspace bot ``bot_id`` in
    the group chat ``chat_id``, which holds the bot and both workspaces
    against a delete: the thread its calls there run in, made now when the
    chat has none. None when the bot or the chat is gone.

    The bot's row is share-locked for the read, so a rename or a change of
    model still to come waits and then finds the new thread to change too.
    It is titled with the bot's name alone, and its handle is drawn only when
    something asks for one. A chat of the bot's own workspace shares it with
    that workspace; another's shares it with nobody."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        async def standing() -> Optional[str]:
            await cur.execute(
                "SELECT t.conversation_thread_id::text FROM conversation_threads t"
                f" WHERE {_sql.chat_conversation_of('%s', '%s::uuid')}",
                (bot_id, chat_id),
            )
            row = await cur.fetchone()
            return row[0] if row else None

        if found := await standing():
            return found
        await cur.execute(
            f"""
            SELECT b.name, b.workspace_id::text, b.llm_model, b.reasoning_effort,
                   chat.workspace_id = b.workspace_id
              FROM bots b JOIN conversation_threads chat ON chat.conversation_thread_id = %s
             WHERE b.bot_id = %s AND {WORKSPACE_BOT} AND {_sql.group_chat("chat")}
               FOR SHARE OF b
            """,
            (chat_id, bot_id),
        )
        bot = await cur.fetchone()
        if bot is None:
            return None
        name, workspace_id, llm_model, reasoning_effort, own = bot
        thread_id = str(uuid.uuid4())
        try:
            await create_thread(
                conversation_thread_id=thread_id,
                workspace_id=workspace_id,
                current_status="completed",
                title=name,
                llm_model=llm_model,
                reasoning_effort=reasoning_effort,
                bot=BotConversation(bot_id, chat_id=chat_id, shared=own),
                conn=conn,
            )
        except psycopg.errors.UniqueViolation as e:
            # Made meanwhile; the insert waited it out and undid its savepoint.
            if errors._unique_violation_constraint(e) != CHAT_INDEX:
                raise
            return await standing()
    return thread_id


async def conversations_for(conn, chat_id: str) -> list[dict[str, Any]]:
    """In the caller's transaction, which holds the group chat's row, every
    conversation made for it, one a reset, a move or a delete took the bot
    off included, held against a turn's start until that transaction ends:
    its ``thread_id``, ``workspace_id``, ``holder_id``, ``org_id`` and
    ``shared``, whether its workspace may read it. A post that makes one
    holds the chat's row from its first write, so none is made after this."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT t.conversation_thread_id::text AS thread_id,"
            " t.workspace_id::text AS workspace_id, w.user_id AS holder_id, sw.org_id,"
            " t.workspace_shared_at IS NOT NULL AS shared"
            " FROM conversation_threads t"
            " JOIN workspaces w ON w.workspace_id = t.workspace_id"
            " LEFT JOIN shared_workspaces sw ON sw.workspace_id = t.workspace_id"
            " WHERE t.bot_chat_id = %s ORDER BY t.conversation_thread_id FOR UPDATE OF t",
            (chat_id,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def private_chats(bot_id: str) -> list[dict[str, Any]]:
    """Every private chat of the workspace bot: its ``thread_id``,
    ``workspace_id``, ``member_id`` and ``updated_at``."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT t.conversation_thread_id::text AS thread_id,"
            " t.workspace_id::text AS workspace_id, t.bot_member_id AS member_id,"
            " t.updated_at FROM conversation_threads t"
            " WHERE t.bot_id = %s AND t.bot_role = 'conversation'"
            " AND t.bot_member_id IS NOT NULL",
            (bot_id,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def private_chat_of(bot_id: str, member_id: str) -> Optional[dict[str, Any]]:
    """The private chat of the workspace bot ``bot_id`` with ``member_id``:
    its ``thread_id`` and ``workspace_id``; None before they open one."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT t.conversation_thread_id::text AS thread_id,"
            " t.workspace_id::text AS workspace_id FROM conversation_threads t"
            f" WHERE {_sql.member_chat_of('%s', '%s')}",
            (bot_id, member_id),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


class BotGone(Exception):
    """The bot, or the workspace it lives in, was deleted or moved
    meanwhile."""


async def hold_for_chat(
    conn, bot_id: str, holder_id: str, workspace_id: str
) -> dict[str, Any]:
    """In the caller's transaction, hold the bot's workspace and the bot
    against a delete, a move and any other change, in the order a delete
    locks them, and read the ``llm_model`` and ``reasoning_effort`` a new
    private chat starts on. Raises :class:`BotGone` once either is gone, or
    the bot lives elsewhere now."""
    try:
        await hold_live_workspace(conn, workspace_id)
    except WorkspaceGone:
        raise BotGone() from None
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT b.llm_model, b.reasoning_effort FROM bots b
            WHERE b.bot_id = %s AND b.user_id = %s AND b.workspace_id = %s
              AND {WORKSPACE_BOT}
            FOR SHARE
            """,
            (bot_id, holder_id, workspace_id),
        )
        tuning = await cur.fetchone()
    if tuning is None:
        raise BotGone()
    return dict(tuning)


def lost_chat_race(error: Exception) -> bool:
    """Whether an insert's error is another open of the same private chat
    winning (``uq_threads_bot_member_chat``)."""
    return (
        isinstance(error, psycopg.errors.UniqueViolation)
        and errors._unique_violation_constraint(error) == MEMBER_CHAT_INDEX
    )


async def set_tuning(bot_id: str, holder_id: str, workspace_id: str, **tuning: Any) -> None:
    """Set ``llm_model`` / ``reasoning_effort`` on the workspace bot and on
    every conversation it has, so every turn of it runs on what its editors
    picked: while it lives in ``workspace_id`` under ``holder_id``, where its
    editor was authorized. The bot's row is written first, so a move, and a
    conversation made meanwhile, wait for it; raises :class:`BotGone` once
    the bot is deleted or lives elsewhere, and changes nothing."""
    columns = [c for c in ("llm_model", "reasoning_effort") if c in tuning]
    if not columns:
        return
    sets = ", ".join(f"{c} = %({c})s" for c in columns)
    async with pool.get_db_connection() as conn, conn.transaction():
        params = {
            **{c: tuning[c] for c in columns},
            "bot": bot_id, "holder": holder_id, "workspace": workspace_id,
        }
        cur = await conn.execute(
            f"UPDATE bots b SET {sets}, updated_at = NOW() WHERE b.bot_id = %(bot)s"
            f" AND b.user_id = %(holder)s AND b.workspace_id = %(workspace)s AND {WORKSPACE_BOT}",
            params,
        )
        if cur.rowcount == 0:
            raise BotGone()
        await conn.execute(
            f"UPDATE conversation_threads t SET {sets}, updated_at = NOW()"
            f" WHERE {_sql.any_conversation_of('%(bot)s')}",
            params,
        )
