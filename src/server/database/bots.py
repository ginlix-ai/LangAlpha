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

from collections.abc import Awaitable, Callable
from typing import Any, NamedTuple, Optional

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
from src.server.database.runs.hook_jobs import MENTION_FALLBACK_HOOK

#: One handle per owner: per person, and per shared workspace for its bots,
#: since a workspace has one holder.
_HANDLE_INDEX = "uq_bots_user_handle"
_DESCRIPTION_CHECK = "ck_bots_description"

_BOT_COLUMNS = (
    "bot_id", "user_id", "name", "handle", "description", "reach", "workspace_id",
    "settings", "keeps_description", "created_by", "llm_model", "reasoning_effort",
    "created_at", "updated_at",
)
#: A workspace bot's row: its owner is a shared workspace's holder
#: (migration 190). Spelled as ``is_holder`` reads an id.
WORKSPACE_BOT = "b.user_id LIKE 'shared-%%'"


class SharedReach(NamedTuple):
    """Someone in ``org_id`` and the teams ``team_ids``, as :func:`list_bots`
    lists the bots of the shared workspaces they reach beside their own."""

    org_id: str
    team_ids: tuple[str, ...] = ()

#: What a row says of the bot's chat beside the bot, as the search index
#: keeps it (``thread_search_turns``): its latest turn with words in it, what
#: the person sent there (empty for a turn the server opened) and the head of
#: the bot's reply, and when the turn was sent;
#: then whether the words of its latest run, which has settled, are still to
#: come, in the index or, for a call's turn, in its fallback post. The index writes a row for every settled turn just after it settles,
#: words or none; one whose answer could not be read is held for its first
#: retry, and after that stands as a turn with no reply. A person's bot's
#: latest post in a group chat (``lp``) stands for that turn when it is newer: a call
#: is answered there, with ``send_message`` to the chat or by its fallback,
#: so its own chat's turn has no words to index. Its owner reads the same
#: words in the bot's conversation, which holds the call and the send. A
#: workspace bot's posts stand for nobody's chat: each person reads their
#: own private chat's last words.
_ACTIVITY_COLUMNS = ("last_user_text", "last_reply_text", "last_turn_at", "last_message_pending")
#: The list's order: the latest of that turn, that post, its latest run's
#: start and the bot's making.
_LAST_ACTIVE = "GREATEST(b.created_at, lt.turn_at, lp.created_at, c.latest_run_started_at)"
#: The bot's latest group chat post is newer than its own chat's last words.
_POST_NEWER = "(lp.created_at IS NOT NULL AND (lt.turn_at IS NULL OR lp.created_at > lt.turn_at))"
#: How much of each text the list reads: one past what ``plain_excerpt``
#: reads (``EXCERPT_RAW_CHARS``), so it still knows a longer one was cut. A
#: message of the person's that quotes is read whole, since what they typed
#: follows the quote and ``typed_words`` needs its closing tag.
_READ = 1201


def _bot_select(conversation: str) -> str:
    """The bot read with its conversation: the thread row ``conversation``
    selects from ``conversation_threads t`` for the bot ``b``, one at most."""
    return f"""
    SELECT {", ".join(f"b.{c}" for c in _BOT_COLUMNS)},
           CASE WHEN {_POST_NEWER} THEN '' ELSE lt.user_text END,
           CASE WHEN {_POST_NEWER} THEN lp.text ELSE lt.answer_text END,
           GREATEST(lt.turn_at, lp.created_at),
           (c.latest_run_id IS NOT NULL AND c.latest_run_status <> 'in_progress'
            AND (NOT EXISTS (
                SELECT 1 FROM thread_search_turns w
                WHERE w.conversation_response_id = c.latest_run_id
                  AND (w.answer_read OR w.answer_text <> '' OR w.read_failures > 1)
            ) OR EXISTS (
                SELECT 1 FROM hook_outbox o
                WHERE o.idempotency_key = c.latest_run_id::text || ':{MENTION_FALLBACK_HOOK}'
                  AND o.status IN ('pending', 'claimed')
            ))),
           c.*
    FROM bots b
    LEFT JOIN LATERAL (
        SELECT t.*, fq.content AS first_query_content, tc.turn_count,
               {LATEST_ATTEMPT_LATERAL_COLS}, h.handle
        FROM ({conversation}) t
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
    LEFT JOIN LATERAL (
        SELECT left(p.text, {_READ}) AS text, p.created_at
        FROM thread_posts p
        JOIN conversation_threads pt ON pt.conversation_thread_id = p.thread_id
        JOIN workspaces pw ON pw.workspace_id = pt.workspace_id AND pw.status <> 'deleted'
        WHERE NOT {WORKSPACE_BOT}
          AND p.bot_id = b.bot_id AND p.author_kind = 'bot' AND p.text <> ''
        ORDER BY p.created_at DESC LIMIT 1
    ) lp ON TRUE
"""


_THREAD_OF_BOT = f"SELECT {_sql._THREAD_COLUMNS_T}, t.last_seen_run_seq FROM conversation_threads t"
#: A person's bot with its one conversation, or a workspace bot, which has
#: none that is the bot's alone.
_BOT_SELECT = _bot_select(f"{_THREAD_OF_BOT} WHERE {_sql.conversation_of('b.bot_id')}")
#: A bot with its conversation as one viewer opens it: a person's bot's one,
#: or for a workspace bot the viewer's private chat with it (its one ``%s``,
#: the viewer). Two arms, each its own index's probe, of which the bot's
#: kind runs one.
_VIEWER_BOT_SELECT = _bot_select(
    f"{_THREAD_OF_BOT} WHERE NOT {WORKSPACE_BOT} AND {_sql.conversation_of('b.bot_id')}"
    f" UNION ALL {_THREAD_OF_BOT}"
    f" WHERE {WORKSPACE_BOT} AND {_sql.member_chat_of('b.bot_id', '%s')}"
)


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
        "DELETE FROM bot_deleted_threads"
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


async def list_bots(
    user_id: str, *, shared: Optional[SharedReach] = None
) -> list[dict[str, Any]]:
    """The person's bots, the latest active first, each with its
    conversation; with ``shared``, the bots of the live shared workspaces
    they reach among them, each with the person's own private chat with it
    as its conversation (none before they open one), carrying their own
    seen cursor (``shared_thread_reads``), as a shared thread does: the
    thread row's is no one's. Each of those carries ``shared``, its
    workspace as :func:`_workspace_of` reads it."""
    where, params = "b.user_id = %s", [user_id]
    select = _BOT_SELECT
    if shared is not None:
        from src.server.database.shared_workspaces import reach_sql

        # The conversation's arm binds the viewer before the WHERE does.
        select, params = _VIEWER_BOT_SELECT, [user_id, user_id]
        teams = "%s" if shared.team_ids else None
        # Two sets, each read once by an index: the person's, by the handle
        # index on ``bots (user_id, ...)``, and those of the workspaces they
        # reach, by workspace. Gathered into an array first, so the bots
        # and their laterals are read by primary key for those alone: an OR
        # across the sets, or a semi-join, reads every bot.
        where = f"""b.bot_id = ANY(ARRAY(
            SELECT ob.bot_id FROM bots ob WHERE ob.user_id = %s
            UNION ALL
            SELECT sb.bot_id FROM shared_workspaces s
              JOIN workspaces w ON w.workspace_id = s.workspace_id
              JOIN bots sb ON sb.user_id = s.holder_id AND sb.workspace_id = s.workspace_id
              LEFT JOIN shared_workspace_members m
                ON m.workspace_id = s.workspace_id AND m.user_id = %s
             WHERE s.org_id = %s AND w.status <> 'deleted'
               AND {reach_sql("s", "m.user_id IS NOT NULL", teams)}))
        """
        params += [user_id, shared.org_id]
        if shared.team_ids:
            params.append(sorted(shared.team_ids))
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                f"{select} WHERE {where}"
                f" ORDER BY {_LAST_ACTIVE} DESC, b.created_at DESC, b.bot_id",
                params,
            )
            rows = [_bot_row(cur, r) for r in await cur.fetchall()]
        others = [r for r in rows if r["user_id"] != user_id]
        if not others:
            return rows
        homes = await _workspace_of(conn, [r["bot_id"] for r in others], user_id)
        chats = [r["thread_id"] for r in others if r["thread_id"]]
        seen: dict[str, int] = {}
        if chats:
            async with conn.cursor(row_factory=tuple_row) as cur:
                await cur.execute(
                    "SELECT conversation_thread_id::text, last_seen_run_seq"
                    " FROM shared_thread_reads"
                    " WHERE user_id = %s AND conversation_thread_id = ANY(%s::uuid[])",
                    (user_id, chats),
                )
                seen = dict(await cur.fetchall())
    for row in others:
        row["shared"] = homes.get(row["bot_id"])
        if row["conversation"] is not None:
            # No read row reads from the start, as a member's baseline
            # does in a workspace that is no shared workspace's.
            row["conversation"]["last_seen_run_seq"] = seen.get(row["thread_id"], 0)
    return rows


async def _workspace_of(conn, bot_ids: list[str], viewer: str) -> dict[str, dict[str, Any]]:
    """For each workspace bot of ``bot_ids``, by bot, the shared workspace
    it lives in: ``workspace_id``, ``workspace_name``, ``role`` (the
    viewer's listed role there, None when not listed) and ``row``, the
    workspace's ``SharedRow``, for the caller to tell who may edit it."""
    from src.server.database.shared_workspaces import SHARED_COLS, SharedRow

    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT b.bot_id::text, w.name, m.role, {SHARED_COLS}
              FROM bots b
              JOIN shared_workspaces s
                ON s.workspace_id = b.workspace_id AND s.holder_id = b.user_id
              JOIN workspaces w ON w.workspace_id = s.workspace_id
              LEFT JOIN shared_workspace_members m
                ON m.workspace_id = s.workspace_id AND m.user_id = %s
             WHERE b.bot_id = ANY(%s::uuid[])
            """,
            (viewer, bot_ids),
        )
        found = await cur.fetchall()
    return {
        bot_id: {
            "workspace_id": row[0],
            "workspace_name": name,
            "role": role,
            "row": SharedRow(*row),
        }
        for bot_id, name, role, *row in found
    }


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


class BotUsageThreads(NamedTuple):
    name: str
    threads: list[dict[str, Any]]
    deleted: list[str]


async def usage_threads(bot_id: str, user_id: str) -> Optional[BotUsageThreads]:
    """The name of the person's bot, every thread that is its own (its
    conversation, ``is_conversation``, and each it handed work to, archived or
    not), and the ids of those since deleted, all of whose usage counts. None
    when they have no such bot. ``can_open`` is false for a thread of a
    deleted workspace.

    One statement, so a thread deleted meanwhile is in one list or the other.
    One made again under a deleted id is whoever's its row says."""
    async with pool.get_db_connection() as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT b.name, u.*
                FROM bots b
                LEFT JOIN LATERAL (
                    SELECT t.conversation_thread_id::text AS thread_id, FALSE AS deleted,
                           {_sql.TITLE_OR_FIRST_QUERY} AS title, t.created_at,
                           {_sql.bot_conversation("t")} AS is_conversation,
                           w.status <> 'deleted' AS can_open
                    FROM conversation_threads t
                    JOIN workspaces w ON w.workspace_id = t.workspace_id
                    WHERE t.bot_id = b.bot_id AND w.user_id = b.user_id
                    UNION ALL
                    SELECT d.thread_id::text, TRUE, NULL, NULL, NULL, NULL
                    FROM bot_deleted_threads d
                    WHERE d.bot_id = b.bot_id AND NOT EXISTS (
                        SELECT 1 FROM conversation_threads again
                        WHERE again.conversation_thread_id = d.thread_id)
                ) u ON TRUE
                WHERE b.bot_id = %s AND b.user_id = %s
                """,
                (bot_id, user_id),
            )
            rows = await cur.fetchall()
    if not rows:
        return None
    # A bot with neither still has its one row, for the name.
    threads = [r for r in rows if r["deleted"] is False]
    deleted = [r["thread_id"] for r in rows if r["deleted"]]
    return BotUsageThreads(rows[0]["name"], threads, deleted)


async def get_turn_bot(bot_id: str, user_id: str) -> Optional[dict[str, Any]]:
    """The bot as a turn in its conversation reads it: the row without its
    conversation, ``workspace_name``, the name of its workspace, which
    the turn tells a bot that hands work there, and ``owner_name``, its
    owner's name (for a workspace bot, its holder's)."""
    async with pool.get_db_connection() as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT b.*, w.name AS workspace_name, u.name AS owner_name FROM bots b"
                " LEFT JOIN workspaces w"
                " ON w.workspace_id = b.workspace_id AND w.status != 'deleted'"
                " LEFT JOIN users u ON u.user_id = b.user_id"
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


async def bot_ids(user_id: str) -> list[str]:
    """The ids of the bots ``user_id`` owns: a person's, or a shared
    workspace's holder's."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT bot_id FROM bots WHERE user_id = %s", (user_id,))
            return [str(r[0]) for r in await cur.fetchall()]


async def owed_from_home(bot_id: str) -> Optional[str]:
    """What the bot kept in Home that is still to be copied to its own memory:
    ``all``, ``open_work``, or None once it was, was cleared, or the bot is gone."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT memory_from_home FROM bots WHERE bot_id = %s", (bot_id,))
            row = await cur.fetchone()
            return row[0] if row else None


async def set_owed_from_home(bot_id: str, owed: Optional[str]) -> None:
    async with pool.get_db_connection() as conn:
        await conn.execute(
            "UPDATE bots SET memory_from_home = %s WHERE bot_id = %s AND memory_from_home IS NOT NULL",
            (owed, bot_id),
        )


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
    created_by: Optional[str] = None,
    llm_model: Optional[str] = None,
    reasoning_effort: Optional[str] = None,
) -> None:
    """Raises ``HandleTaken``, ``DescriptionRequired`` or ``WorkspaceGone``,
    which end the caller's transaction. ``created_by`` is who made a
    workspace bot, and ``llm_model`` and ``reasoning_effort`` what it runs
    on; a person's bot records none of them."""
    if workspace_id is not None:
        await hold_live_workspace(conn, workspace_id)
    try:
        await conn.execute(
            """
            INSERT INTO bots (bot_id, user_id, name, handle, description, reach,
                              workspace_id, settings, keeps_description,
                              created_by, llm_model, reasoning_effort)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                bot_id, user_id, name, handle, description, reach, workspace_id,
                Json(settings), keeps_description, created_by, llm_model, reasoning_effort,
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
    hold: Optional[Callable[[Any], Awaitable[None]]] = None,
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
    no photo is left that no look shows.

    ``hold``, given the connection first in the transaction, holds what the
    write rests on until it commits, and raises to refuse it."""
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
        if hold is not None:
            await hold(conn)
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
            # Every conversation of it: a workspace bot has several.
            await conn.execute(
                "UPDATE conversation_threads t SET title = %s, updated_at = NOW()"
                f" WHERE {_sql.any_conversation_of('%s')}",
                (name, bot_id),
            )
        return await get_bot(bot_id, user_id, conn=conn)


async def archive_conversations(cur, bot_id: str) -> list[dict[str, str]]:
    """In the caller's transaction, which holds the bot's row, archive every
    conversation of the bot but a workspace bot's private chats, which are
    their people's. Each one's ``thread_id`` and ``workspace_id``, for the
    caller to end what archiving ends once it has committed."""
    await cur.execute(
        "SELECT t.conversation_thread_id::text AS thread_id FROM conversation_threads t"
        f" WHERE {_sql.any_conversation_of('%s')} AND t.bot_member_id IS NULL"
        " ORDER BY t.conversation_thread_id",
        (bot_id,),
    )
    archived = []
    for thread_id in [r["thread_id"] for r in await cur.fetchall()]:
        await cur.execute(
            f"""
            UPDATE conversation_threads
               SET archived_at = NOW(), {ARCHIVE_SEEN_STAMP}
             WHERE conversation_thread_id = %s
            RETURNING conversation_thread_id::text AS thread_id,
                      workspace_id::text AS workspace_id
            """,
            (thread_id, thread_id),
        )
        if (row := await cur.fetchone()) is not None:
            archived.append(dict(row))
    return archived


async def delete_bot(
    bot_id: str, user_id: str
) -> Optional[tuple[list[dict[str, str]], list[dict[str, Any]]]]:
    """Archive the bot's conversations (:func:`archive_conversations`) and
    delete the bot, in one transaction, leaving every thread it had as an
    ordinary one (``_delete_bots``). The archived threads, and the deleted
    bot as ``_delete_bots`` returns it, for its photo; None when the bot is
    not the person's."""
    async with pool.get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT 1 FROM bots WHERE bot_id = %s AND user_id = %s FOR UPDATE",
                (bot_id, user_id),
            )
            if await cur.fetchone() is None:
                return None
            archived = await archive_conversations(cur, bot_id)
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
