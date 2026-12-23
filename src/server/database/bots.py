"""Storage for a person's bots (``bots``) and the conversation each speaks
in; migration 172 has the shape.

Every read and write names the owner, so a bot id that is not the caller's
reads as no bot. The conversation is a ``conversation_threads`` row made by
the caller with ``create_thread`` inside the same transaction as the bot
(``conn``), marked with the bot's ``bot_id`` and ``bot_role`` conversation.
Its title and its archiving are written here, since the thread routes refuse
both on a bot's conversation (``app.threads.crud``).
"""

from __future__ import annotations

from typing import Any, Optional

import psycopg
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Json

from src.server.contracts.turn_kinds import USER_QUERY_TYPES
from src.server.database import pool
from src.server.database.conversation import _sql, errors
from src.server.database.conversation.senders import _TYPED_SQL
from src.server.database.conversation.threads_read import (
    LATEST_ATTEMPT_LATERAL,
    LATEST_ATTEMPT_LATERAL_COLS,
    TURN_COUNT_LATERAL,
)
from src.server.database.conversation.threads_write import ARCHIVE_SEEN_STAMP

_HANDLE_INDEX = "uq_bots_user_handle"
_DESCRIPTION_CHECK = "ck_bots_description"

_BOT_COLUMNS = (
    "bot_id", "user_id", "name", "handle", "description", "reach", "workspace_id",
    "settings", "keeps_description", "created_at", "updated_at",
)

#: What a row says of the bot's chat beside the bot, as the search index
#: keeps it (``thread_search_turns``): its latest turn with words in it, what
#: the person sent there (empty for a turn the server opened) and the head of
#: the bot's reply, and when the turn was sent;
#: then whether the words of its latest run, which has settled, are still to
#: come. The index writes a row for every settled turn just after it settles,
#: words or none; one whose answer could not be read is held for its first
#: retry, and after that stands as a turn with no reply.
_ACTIVITY_COLUMNS = ("last_user_text", "last_reply_text", "last_turn_at", "last_message_pending")
#: The list's order: the latest of that turn, its latest run's start and the
#: bot's making.
_LAST_ACTIVE = "GREATEST(b.created_at, lt.turn_at, c.latest_run_started_at)"
#: How much of each text the list reads: one past what ``plain_excerpt``
#: reads (``EXCERPT_RAW_CHARS``), so it still knows a longer one was cut. A
#: message of the person's that quotes is read whole, since what they typed
#: follows the quote and ``typed_words`` needs its closing tag.
_READ = 801

_BOT_SELECT = f"""
    SELECT {", ".join(f"b.{c}" for c in _BOT_COLUMNS)},
           lt.user_text, lt.answer_text, lt.turn_at,
           (c.latest_run_id IS NOT NULL AND c.latest_run_status <> 'in_progress'
            AND NOT EXISTS (
                SELECT 1 FROM thread_search_turns w
                WHERE w.conversation_response_id = c.latest_run_id
                  AND (w.answer_read OR w.answer_text <> '' OR w.read_failures > 1)
            )),
           c.*
    FROM bots b
    LEFT JOIN LATERAL (
        SELECT t.*, fq.content AS first_query_content, tc.turn_count,
               {LATEST_ATTEMPT_LATERAL_COLS}, h.handle
        FROM (
            SELECT {_sql._THREAD_COLUMNS_T}, t.last_seen_run_seq
            FROM conversation_threads t
            WHERE {_sql.conversation_of("b.bot_id")}
        ) t
        LEFT JOIN LATERAL ({_sql.first_query(untitled_only=True)}) fq ON TRUE
        {TURN_COUNT_LATERAL}
        {LATEST_ATTEMPT_LATERAL}
        {_sql.CURRENT_HANDLE_JOIN}
    ) c ON TRUE
    LEFT JOIN LATERAL (
        SELECT CASE WHEN strpos(s.user_text, '<quote ') > 0 THEN s.user_text
                    ELSE left(s.user_text, {_READ}) END AS user_text,
               left(s.answer_text, {_READ}) AS answer_text, s.turn_at
        FROM thread_search_turns s
        WHERE s.conversation_thread_id = c.conversation_thread_id
          AND (s.answer_text <> '' OR s.user_text <> '')
        ORDER BY s.turn_index DESC LIMIT 1
    ) lt ON TRUE
"""


class HandleTaken(Exception):
    """Another of the person's bots has this handle."""

    def __init__(self, handle: str) -> None:
        super().__init__(handle)
        self.handle = handle


class DescriptionRequired(Exception):
    """The write would leave the description empty on a bot that does not
    keep its own (``ck_bots_description``)."""


class WorkspaceFixed(Exception):
    """A bot of reach ``workspace`` was given another workspace."""


class WorkspaceGone(Exception):
    """The workspace a write names was deleted after the caller read it."""


async def hold_live_workspace(conn, workspace_id: str) -> None:
    """Hold ``workspace_id`` against a delete until the caller commits, or
    raise ``WorkspaceGone``: a delete takes the row FOR UPDATE, so this
    waits it out and then reads the tombstone, and a delete that comes after
    waits for this write and then sees the bot (``retire_for_workspace``).
    Taken before any bot row, the order a delete locks them in."""
    cur = await conn.execute(
        "SELECT 1 FROM workspaces WHERE workspace_id = %s AND status <> 'deleted'"
        " FOR KEY SHARE",
        (workspace_id,),
    )
    if await cur.fetchone() is None:
        raise WorkspaceGone()


async def _delete_bots(cur, where: str, params: tuple) -> list[dict[str, Any]]:
    """Delete the bots ``where`` picks, first clearing both marks on every
    thread each had, its conversation and the work it handed off, so they
    stay as ordinary threads: the foreign key would clear ``bot_id`` alone.
    The files assigned to each are let go too, or its conversation, brought
    back as an ordinary thread, would take their comments again.
    The bots are locked first, so a hand-off marking a thread meanwhile
    either commits before the clear reads, or fails on the deleted bot.

    Each deleted bot's ``bot_id`` and the look it had (``avatar``), read by
    the delete itself, so the caller can delete its photo once the
    transaction has committed (``services.bots.avatar.drop_removed``)."""
    await cur.execute(f"SELECT 1 FROM bots WHERE {where} FOR UPDATE", params)
    await cur.execute(
        "UPDATE share_links SET bound_thread_id = NULL WHERE bound_thread_id IN"
        " (SELECT t.conversation_thread_id FROM conversation_threads t"
        f" WHERE {_sql.bot_conversation('t')}"
        f" AND t.bot_id IN (SELECT bot_id FROM bots WHERE {where}))",
        params,
    )
    await cur.execute(
        "UPDATE conversation_threads SET bot_id = NULL, bot_role = NULL"
        f" WHERE bot_id IN (SELECT bot_id FROM bots WHERE {where})",
        params,
    )
    await cur.execute(
        f"DELETE FROM bots WHERE {where} RETURNING bot_id, settings->'avatar' AS avatar",
        params,
    )
    return [
        {"bot_id": str(row["bot_id"]), "avatar": row["avatar"]}
        for row in await cur.fetchall() or ()
    ]


async def retire_for_workspace(cur, workspace_id: str) -> list[dict[str, Any]]:
    """In a workspace's delete, under its row's lock: delete the bots that
    live there and clear it on the bots that hand work to it. A deleted
    workspace is never restored, so a bot living there could never be
    opened again. Its conversation is one of the workspace's threads, which
    the delete already ends for good, so it is left unmarked rather than
    archived, like the threads the bot handed work to. The bots seated on
    it leave it, as the foreign key would take their seats with the row.
    The deleted bots, as ``_delete_bots`` returns them, for their photos."""
    await cur.execute("DELETE FROM bot_seats WHERE workspace_id = %s", (workspace_id,))
    removed = await _delete_bots(
        cur, "workspace_id = %s AND reach = 'workspace'", (workspace_id,)
    )
    await cur.execute(
        "UPDATE bots SET workspace_id = NULL, updated_at = NOW()"
        " WHERE workspace_id = %s AND reach = 'all'",
        (workspace_id,),
    )
    return removed


def _bot(row: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    if row is None:
        return None
    out = dict(row)
    for key in ("bot_id", "workspace_id"):
        if out.get(key) is not None:
            out[key] = str(out[key])
    out["settings"] = out.get("settings") or {}
    return out


def _bot_row(cur, row: Optional[tuple]) -> Optional[dict[str, Any]]:
    """A ``_BOT_SELECT`` row as the bot, with its ``_ACTIVITY_COLUMNS``,
    ``thread_id`` and ``conversation``, its conversation's thread row, both
    None when the bot has no thread."""
    if row is None:
        return None
    names = [column.name for column in cur.description]
    split = len(_BOT_COLUMNS)
    bot = _bot(dict(zip(names[:split], row[:split])))
    activity = split + len(_ACTIVITY_COLUMNS)
    bot.update(zip(_ACTIVITY_COLUMNS, row[split:activity]))
    thread = dict(zip(names[activity:], row[activity:]))
    has_thread = thread["conversation_thread_id"] is not None
    bot["thread_id"] = str(thread["conversation_thread_id"]) if has_thread else None
    bot["conversation"] = thread if has_thread else None
    return bot


def _refused(error: psycopg.errors.IntegrityError, handle: Optional[str]) -> Exception:
    """The refusal a constraint stands for, or the error as it came."""
    constraint = errors._unique_violation_constraint(error)
    if constraint == _HANDLE_INDEX:
        return HandleTaken(handle or "")
    if constraint == _DESCRIPTION_CHECK:
        return DescriptionRequired()
    return error


async def list_bots(user_id: str) -> list[dict[str, Any]]:
    """The person's bots, the latest active first, each with its conversation."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                f"{_BOT_SELECT} WHERE b.user_id = %s"
                f" ORDER BY {_LAST_ACTIVE} DESC, b.created_at DESC, b.bot_id",
                (user_id,),
            )
            return [_bot_row(cur, r) for r in await cur.fetchall()]


async def get_bot(bot_id: str, user_id: str, *, conn=None) -> Optional[dict[str, Any]]:
    """The bot, with its conversation."""
    async with pool.get_db_connection(conn) as db:
        async with db.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                f"{_BOT_SELECT} WHERE b.bot_id = %s AND b.user_id = %s",
                (bot_id, user_id),
            )
            return _bot_row(cur, await cur.fetchone())


async def get_bot_look_locked(bot_id: str, user_id: str) -> Any:
    """The person's bot's look, None when it has none or is gone, read under a
    share lock on its row: a write still in flight on the row is waited out,
    so what is read is what that write left, never the look it replaces."""
    async with pool.get_db_connection() as db:
        async with db.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                "SELECT settings -> 'avatar' FROM bots"
                " WHERE bot_id = %s AND user_id = %s FOR SHARE",
                (bot_id, user_id),
            )
            row = await cur.fetchone()
    return row[0] if row else None


async def has_bot(bot_id: str, user_id: str, *, conn=None) -> bool:
    async with pool.get_db_connection(conn) as db:
        cur = await db.execute(
            "SELECT 1 FROM bots WHERE bot_id = %s AND user_id = %s", (bot_id, user_id)
        )
        return await cur.fetchone() is not None


async def get_turn_bot(bot_id: str, user_id: str) -> Optional[dict[str, Any]]:
    """The bot as a turn in its conversation reads it: the row without its
    conversation, and ``workspace_name``, the name of its workspace, which
    the turn tells a bot that hands work there."""
    async with pool.get_db_connection() as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT b.*, w.name AS workspace_name FROM bots b"
                " LEFT JOIN workspaces w"
                " ON w.workspace_id = b.workspace_id AND w.status != 'deleted'"
                " WHERE b.bot_id = %s AND b.user_id = %s",
                (bot_id, user_id),
            )
            return _bot(await cur.fetchone())


async def conversation_by_handle(user_id: str, handle: str) -> Optional[str]:
    """The thread id of the conversation of the person's bot with
    ``handle`` (any case), or None for no such bot or one with none."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT t.conversation_thread_id FROM bots b"
                f" JOIN conversation_threads t ON {_sql.conversation_of('b.bot_id')}"
                " WHERE b.user_id = %s AND lower(b.handle) = lower(%s)",
                (user_id, handle),
            )
            row = await cur.fetchone()
    return str(row[0]) if row else None


async def list_handles(user_id: str) -> set[str]:
    """The handles the person's bots hold, in lower case."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT lower(handle) FROM bots WHERE user_id = %s", (user_id,))
            return {r[0] for r in await cur.fetchall()}


async def insert_bot(
    conn,
    *,
    bot_id: str,
    user_id: str,
    name: str,
    handle: str,
    description: str,
    reach: str,
    workspace_id: Optional[str],
    settings: dict[str, Any],
    keeps_description: bool,
) -> None:
    """Raises ``HandleTaken``, ``DescriptionRequired`` or ``WorkspaceGone``,
    which end the caller's transaction."""
    if workspace_id is not None:
        await hold_live_workspace(conn, workspace_id)
    try:
        await conn.execute(
            """
            INSERT INTO bots (bot_id, user_id, name, handle, description, reach,
                              workspace_id, settings, keeps_description)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                bot_id, user_id, name, handle, description, reach, workspace_id,
                Json(settings), keeps_description,
            ),
        )
    except psycopg.errors.IntegrityError as e:
        raise _refused(e, handle) from e


_UNSET: Any = object()


async def update_bot(
    bot_id: str,
    user_id: str,
    *,
    name: Optional[str] = None,
    handle: Optional[str] = None,
    description: Optional[str] = None,
    settings: Optional[dict[str, Any]] = None,
    keeps_description: Optional[bool] = None,
    workspace_id: Any = _UNSET,
    replaced_look: Optional[list[Any]] = None,
) -> Optional[dict[str, Any]]:
    """Apply what is given in one transaction and return the bot, or None
    when it is not the person's. ``settings`` is merged key by key into what
    is stored. A new name retitles the conversation's thread. Kept notes
    start over (``notes_messages``) when keeping is turned on or the
    description is cleared while kept; the database refuses an empty
    description on a bot that does not keep its own. Raises ``HandleTaken``,
    ``DescriptionRequired``, ``WorkspaceFixed`` or ``WorkspaceGone``.

    ``replaced_look``, when given and ``settings`` sets a look, receives the
    look the write replaced, read under the row's lock in the same
    transaction: of two writes at once, the second sees the first's look, so
    no photo is left that no look shows."""
    sets = ["updated_at = NOW()"]
    params: dict[str, Any] = {"bot": bot_id, "user": user_id}
    for column, value in (("name", name), ("handle", handle), ("description", description)):
        if value is not None:
            sets.append(f"{column} = %({column})s")
            params[column] = value
    if settings:
        sets.append("settings = settings || %(settings)s::jsonb")
        params["settings"] = Json(settings)
    if keeps_description is not None:
        sets.append("keeps_description = %(keeps)s")
        params["keeps"] = keeps_description
    if keeps_description is not None or description is not None:
        # The right-hand side reads the row as it was.
        keeps = "%(keeps)s" if keeps_description is not None else "keeps_description"
        text = "%(description)s" if description is not None else "description"
        sets.append(
            f"notes_messages = CASE WHEN {keeps} AND "
            f"(NOT keeps_description OR btrim({text}) = '') "
            "THEN NULL ELSE notes_messages END"
        )
    if len(sets) == 1 and workspace_id is _UNSET:
        return await get_bot(bot_id, user_id)
    where = "bot_id = %(bot)s AND user_id = %(user)s"
    if workspace_id is not _UNSET:
        sets.append("workspace_id = %(workspace)s")
        params["workspace"] = workspace_id
        # A bot that lives in a workspace stays in it.
        where += " AND (reach = 'all' OR workspace_id IS NOT DISTINCT FROM %(workspace)s)"
    async with pool.get_db_connection() as conn, conn.transaction():
        if workspace_id is not _UNSET and workspace_id is not None:
            await hold_live_workspace(conn, workspace_id)
        if replaced_look is not None and settings and "avatar" in settings:
            held = await (
                await conn.execute(
                    f"SELECT settings->'avatar' FROM bots WHERE {where} FOR UPDATE",
                    params,
                )
            ).fetchone()
            if held is not None:
                replaced_look.append(held[0])
        try:
            cur = await conn.execute(
                f"UPDATE bots SET {', '.join(sets)} WHERE {where}", params
            )
        except psycopg.errors.IntegrityError as e:
            raise _refused(e, handle) from e
        if cur.rowcount == 0:
            if workspace_id is not _UNSET and await has_bot(bot_id, user_id, conn=conn):
                raise WorkspaceFixed()
            return None
        if name is not None:
            await conn.execute(
                "UPDATE conversation_threads t SET title = %s, updated_at = NOW()"
                f" WHERE {_sql.conversation_of('%s')}",
                (name, bot_id),
            )
        return await get_bot(bot_id, user_id, conn=conn)


async def delete_bot(
    bot_id: str, user_id: str
) -> Optional[tuple[dict[str, Any], list[dict[str, Any]]]]:
    """Archive the bot's conversation and delete the bot, in one
    transaction, leaving every thread it had as an ordinary one
    (``_delete_bots``). The archived thread's ``thread_id`` and
    ``workspace_id``, empty when the bot had no thread, for the caller to
    end what archiving ends once this has committed, and the deleted bot as
    ``_delete_bots`` returns it, for its photo; None when the bot is not the
    person's."""
    async with pool.get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT t.conversation_thread_id AS thread_id
                FROM bots b
                LEFT JOIN conversation_threads t ON {_sql.conversation_of("b.bot_id")}
                WHERE b.bot_id = %s AND b.user_id = %s
                FOR UPDATE OF b
                """,
                (bot_id, user_id),
            )
            found = await cur.fetchone()
            if found is None:
                return None
            archived: dict[str, Any] = {}
            thread_id = found["thread_id"]
            if thread_id is not None:
                await cur.execute(
                    f"""
                    UPDATE conversation_threads
                       SET archived_at = NOW(), {ARCHIVE_SEEN_STAMP}
                     WHERE conversation_thread_id = %s
                    RETURNING conversation_thread_id AS thread_id, workspace_id
                    """,
                    (thread_id, thread_id),
                )
                row = await cur.fetchone()
                if row is not None:
                    archived = {k: str(v) for k, v in row.items()}
            removed = await _delete_bots(cur, "bot_id = %s", (bot_id,))
    return archived, removed


#: A query row the person typed into their bot's conversation: a send of
#: theirs (``USER_QUERY_TYPES`` less the answers to a pause and the steers
#: taken into a running turn), typed (``senders._TYPED_SQL``), run as them.
#: Never another agent's hand-off, an automation's run, a report-back or a
#: wake.
_PERSONS_MESSAGE_SQL = f"""
    q.conversation_thread_id = %(thread)s
    AND q.type IN ({_sql.sql_literals(tuple(sorted(USER_QUERY_TYPES - {"resume_feedback", "steering"})))})
    AND {_TYPED_SQL}
    AND EXISTS (
        SELECT 1 FROM conversation_responses r
        WHERE r.conversation_thread_id = q.conversation_thread_id
          AND r.turn_index = q.turn_index AND r.user_id = %(user)s
    )
"""

# The bot keeps its description and ``thread`` is still its conversation.
_KEPT_IN = f"""
    b.bot_id = %(bot)s AND b.user_id = %(user)s AND b.keeps_description
    AND EXISTS (
        SELECT 1 FROM conversation_threads t
        WHERE t.conversation_thread_id = %(thread)s AND {_sql.conversation_of("b.bot_id")}
    )
"""


async def notes_state(bot_id: str, user_id: str, thread_id: str) -> Optional[dict[str, Any]]:
    """``description``, ``mark`` (``notes_messages``, None before any notes)
    and ``messages``, the count of the person's own messages in
    ``thread_id``, while it is the bot's conversation and the bot keeps its
    description; None otherwise."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT b.description, b.notes_messages AS mark,
                       (SELECT COUNT(*) FROM conversation_queries q
                         WHERE {_PERSONS_MESSAGE_SQL}) AS messages
                FROM bots b
                WHERE {_KEPT_IN}
                """,
                {"bot": bot_id, "user": user_id, "thread": thread_id},
            )
            return await cur.fetchone()


async def persons_messages(thread_id: str, user_id: str, *, limit: int) -> list[str]:
    """The person's latest ``limit`` messages in the thread, oldest first."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT content FROM (
                    SELECT q.content, q.turn_index FROM conversation_queries q
                    WHERE {_PERSONS_MESSAGE_SQL}
                    ORDER BY q.turn_index DESC LIMIT %(limit)s
                ) m ORDER BY turn_index
                """,
                {"thread": thread_id, "user": user_id, "limit": limit},
            )
            return [r[0] or "" for r in await cur.fetchall()]


async def write_notes(
    bot_id: str,
    user_id: str,
    thread_id: str,
    *,
    was: str,
    was_mark: Optional[int],
    mark: int,
    notes: Optional[str] = None,
) -> bool:
    """Move the notes mark from ``was_mark`` to ``mark`` and, given
    ``notes``, replace the description ``was`` with them, in one statement:
    only while the description and the mark are still the ones read, the
    bot keeps its description and ``thread_id`` is its conversation. False
    when any of that moved meanwhile, so a person's edit always wins."""
    sets = ["notes_messages = %(mark)s"]
    if notes is not None:
        sets += ["description = %(notes)s", "updated_at = NOW()"]
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            f"""
            UPDATE bots b SET {", ".join(sets)}
             WHERE {_KEPT_IN} AND b.description = %(was)s
               AND b.notes_messages IS NOT DISTINCT FROM %(was_mark)s
            """,
            {
                "bot": bot_id, "user": user_id, "thread": thread_id, "was": was,
                "was_mark": was_mark, "mark": mark, "notes": notes,
            },
        )
        return cur.rowcount > 0
