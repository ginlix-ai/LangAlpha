"""The palette's reads: the user's threads by their shown title, what was
said in them (turns and what was sent during them, what subagents reported,
a group chat's posts),
backed-up files by path, and one hit's texts for the preview.

Whose rows a search reads is its ``Scope`` (``scope.py``). Archived threads
are found, after the live ones. Each search pages by a keyset, and each row
carries its ``key``, which the next page starts after.

A search reads the user's own rows and matches the terms over them, its cost
bounded by what that user holds. The turn and file searches put those rows
behind ``OFFSET 0``, which no condition is pushed through: the planner
otherwise guesses an ``ILIKE`` rare and drives the plan from every user's
matches (measured at 25 to 700 ms against a few on a 200-user copy, flipping
between users and terms). ``MATERIALIZED`` alone does not hold it. No
trigram index could serve a match from behind the fence, nor the thread
search's title, which is a thread's title or its first message, so none is
kept for search.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from psycopg.rows import class_row

from src.server.database import pool
from src.server.database.conversation import _sql
from src.server.database.search.scope import (
    LISTED_FILE,
    MY_POST,
    POST_AUTHOR,
    SENDER,
    SENT_DURING,
    SHOWN_TURN,
    Scope,
    listed_sql,
    reached_sql,
    said_in_sql,
    said_sql,
    sent_by_another,
)
from src.server.database.search.sql import Keyset, Terms, between

# A search reads the user's rows only, but a pathological term set can still
# scan many of them; it is a keystroke-driven read, so it gives up rather
# than holding a pool slot.
_SEARCH_TIMEOUT = "5s"

#: More than a side holds: a turn's and a report's are capped at 32,000 as
#: they are indexed, and a post is shorter.
MAX_SIDE_CHARS = 40_000

# The name of the automation that started a thread, read off its row while it
# exists and from the name the thread was stamped with after.
_AUTOMATION_NAME = """
    CASE WHEN t.metadata->'origin'->>'type' = 'automation' THEN COALESCE(
        (SELECT a.name FROM automations a
         WHERE a.user_id = w.user_id AND a.automation_id = CASE
             WHEN t.metadata->'origin'->>'id'
                  ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
             THEN (t.metadata->'origin'->>'id')::uuid END),
        NULLIF(t.metadata->'origin'->>'name', '')
    ) END"""


async def fetch[R](
    row: type[R], sql: str, params: dict[str, Any], *, timeout: str = _SEARCH_TIMEOUT
) -> list[R]:
    """Run one of the search's reads, within ``timeout`` and never compiled:
    the planner prices its lookups per row as if each were a scan, and past
    ``jit_above_cost`` compiling it takes seconds for a read of some hundred
    milliseconds. Both settings go in one round trip and end with the read."""
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT set_config('statement_timeout', %s, TRUE), set_config('jit', 'off', TRUE)",
                (timeout,),
            )
            async with conn.cursor(row_factory=class_row(row)) as cur:
                await cur.execute(sql, params)
                return await cur.fetchall()


# Recency of a thread, never NULL, so it can key a page.
_THREAD_RECENCY = "COALESCE(t.updated_at, t.created_at, 'epoch'::timestamptz)"
_THREAD_LIVE = "(t.archived_at IS NULL)"
_THREAD_PAGE = Keyset(
    ((_THREAD_LIVE, bool), (_THREAD_RECENCY, datetime), ("t.conversation_thread_id", UUID))
)


@dataclass(frozen=True)
class ThreadMatch:
    thread_id: str
    workspace_id: str
    workspace_name: str
    #: The thread's title, or its first message when it has none.
    title: str
    automation_name: str | None
    updated_at: datetime
    is_pinned: bool
    #: Whether the thread has a title of its own, not its first message.
    has_title: bool
    #: The thread's current handle, None for none yet.
    handle: str | None
    #: The bot the thread belongs to, and as what (``models.bot.bot_fields``
    #: reads the two).
    bot_id: str | None = None
    bot_role: str | None = None
    #: Not archived.
    live: bool = True

    @property
    def key(self) -> tuple[bool, datetime, str]:
        return (self.live, self.updated_at, self.thread_id)


async def search_threads(
    scope: Scope,
    terms: Sequence[str],
    *,
    limit: int,
    after: Sequence[Any] | None = None,
    handle_start: str | None = None,
) -> list[ThreadMatch]:
    """The user's threads whose shown title holds every term, most recently
    updated first, archived ones after the live. ``BadKey`` for an ``after``
    that is no thread's key.

    With ``handle_start`` (lower case, a handle's characters only), also those
    whose handle starts with it, or is it whole: a placeholder
    (``thread-4821``) only whole, current or since replaced. Asked of each
    thread the caller's own filter keeps, by the thread's handles alone."""
    match = Terms(terms)
    params: dict[str, Any] = {**match.params, "limit": limit}
    title_match = match.on("COALESCE(NULLIF(t.title, ''), first_query.content)")
    if handle_start:
        params["handle_start"] = handle_start
        params["handle_like"] = f"{handle_start}%"
        title_match = f"""({title_match} OR EXISTS (
            SELECT 1 FROM thread_handles th
            WHERE th.thread_id = t.conversation_thread_id
              AND th.handle LIKE %(handle_like)s
              AND (th.handle = %(handle_start)s
                   OR (th.is_current AND NOT th.placeholder))))"""
    owned = reached_sql(params, scope)
    dated = between(_THREAD_RECENCY, scope.since, scope.until, params)
    keyset = _THREAD_PAGE.after(after, params)
    # ``TITLE_OR_FIRST_QUERY``, its first message read once, for the match
    # and the title shown alike.
    return await fetch(
        ThreadMatch,
        f"""
        SELECT t.conversation_thread_id::text AS thread_id,
               t.workspace_id::text AS workspace_id, w.name AS workspace_name,
               COALESCE(NULLIF(t.title, ''), first_query.content, '') AS title,
               {_AUTOMATION_NAME} AS automation_name,
               {_THREAD_RECENCY} AS updated_at,
               t.is_pinned, NULLIF(t.title, '') IS NOT NULL AS has_title,
               h.handle,
               t.bot_id::text AS bot_id, t.bot_role, {_THREAD_LIVE} AS live
        FROM conversation_threads t
        JOIN workspaces w ON w.workspace_id = t.workspace_id
        LEFT JOIN LATERAL ({_sql.first_query(untitled_only=True)}) first_query ON TRUE
        {_sql.CURRENT_HANDLE_JOIN}
        WHERE {owned} AND {listed_sql(scope)}
          AND {title_match}
          {dated} {keyset}
        ORDER BY {_THREAD_PAGE.order_by}
        LIMIT %(limit)s
        """,
        params,
    )


Source = Literal["turn", "task", "post"]

_TURN_PAGE = Keyset((
    ("m.live", bool), ("m.in_phrase", bool), ("m.at", datetime),
    ("m.conversation_thread_id", UUID), ("m.turn_index", int), ("m.item", str),
))


@dataclass(frozen=True)
class TurnMatch:
    thread_id: str
    thread_title: str
    workspace_id: str
    workspace_name: str
    turn_index: int
    turn_at: datetime
    #: Whether the user's side is the one shown; else the other side is.
    in_user: bool
    #: That side's text.
    text: str
    #: Whether the turn's thread is pinned to the top of its workspace.
    is_pinned: bool
    #: Whether the turn's thread has a title of its own, not its first message.
    has_title: bool
    #: The turn's thread's bot, as on ``ThreadMatch``.
    bot_id: str | None = None
    bot_role: str | None = None
    #: Not archived.
    live: bool = True
    #: Whether that side holds the query's words as typed.
    in_phrase: bool = False
    source: Source = "turn"
    #: The task's or the post's own id, or that of a message sent while the
    #: turn ran; empty for the turn's own message and answer.
    item: str = ""
    #: A task's description.
    task_name: str | None = None
    #: The message a post that is a comment sits under.
    parent_post_id: str | None = None
    #: Whether someone else sent the turn, or wrote the post, and their name.
    by_another: bool = False
    author: str | None = None
    #: The parent of the side chat the turn is in.
    side_chat_of: str | None = None

    @property
    def key(self) -> tuple[bool, bool, datetime, str, int, str]:
        return (
            self.live, self.in_phrase, self.turn_at, self.thread_id, self.turn_index, self.item,
        )


async def search_turns(
    scope: Scope,
    terms: Sequence[str],
    *,
    limit: int,
    per_thread: int | None,
    phrase: str | None = None,
    after: Sequence[Any] | None = None,
) -> list[TurnMatch]:
    """What was said with every term in it: the user's turns, what their
    subagents reported, and the messages of the group chats the scope reads.
    Live threads first, then those holding ``phrase``, then the newest; at
    most ``per_thread`` from any thread (the same on every page) unless that
    is None. ``BadKey`` for an ``after`` that is no turn's key.

    Which of a thread's matches a cap keeps: those holding the phrase first,
    then those whose user side matched, then the newest. Otherwise a long
    thread's later answers, which hold every word somewhere, push out the
    turn the reader remembers asking.

    A side matches when it holds every term. The one shown is the side with
    the phrase, else the user's message, and only its text is returned. The
    matches are found among keys alone, so the texts are read for the page's
    rows only.
    """
    match = Terms(terms, phrase)
    params: dict[str, Any] = {**match.params, "limit": limit}
    owned, said = said_in_sql(params, scope), said_sql(params, scope)
    rank, capped = "", "TRUE"
    if per_thread is not None:
        params["per_thread"] = per_thread
        rank = """,
            row_number() OVER (
                PARTITION BY f.conversation_thread_id
                ORDER BY f.in_phrase DESC, f.in_user DESC, f.at DESC,
                         f.turn_index DESC, f.item DESC
            ) AS rank_in_thread"""
        capped = "m.rank_in_thread <= %(per_thread)s"
    keyset = _TURN_PAGE.after(after, params)
    return await fetch(
        TurnMatch,
        f"""
        WITH owned AS MATERIALIZED ({owned}
        ), held AS (
            SELECT s.*, ({match.on("s.user_text")}) AS user_holds,
                   ({match.on("s.answer_text")}) AS answer_holds
            FROM (
                SELECT * FROM ({said}) s
                OFFSET 0  -- the fence: see the module's docstring
            ) s
            OFFSET 0  -- and here, so each match is worked out once
        ), phrased AS (
            SELECT h.*, h.user_holds AND {match.phrase_on("h.user_text")} AS user_phrase,
                   h.answer_holds AND {match.phrase_on("h.answer_text")} AS answer_phrase
            FROM held h WHERE h.user_holds OR h.answer_holds
            OFFSET 0
        ), found AS (
            SELECT p.conversation_thread_id, p.held_in, p.opens_in, p.side_chat, p.in_shared, p.live,
                   p.turn_index, p.at, p.source, p.item,
                   p.user_phrase OR p.answer_phrase AS in_phrase,
                   p.user_phrase OR (p.user_holds AND NOT p.answer_phrase) AS in_user
            FROM phrased p
        ), page AS (
            SELECT m.* FROM (SELECT f.*{rank} FROM found f) m
            WHERE {capped} {keyset}
            ORDER BY {_TURN_PAGE.order_by}
            LIMIT %(limit)s
        )
        SELECT m.conversation_thread_id::text AS thread_id,
               COALESCE({_sql.TITLE_OR_FIRST_QUERY}, '') AS thread_title,
               t.workspace_id::text AS workspace_id, w.name AS workspace_name,
               m.turn_index, m.at AS turn_at, m.in_user, m.live, m.in_phrase, m.source, m.item,
               CASE m.source WHEN 'task' THEN k.report WHEN 'post' THEN p.text
                    ELSE CASE WHEN sent.id IS NOT NULL THEN sent.text
                              WHEN m.in_user THEN s.user_text ELSE s.answer_text END
               END AS text,
               task.description AS task_name, p.parent_post_id::text AS parent_post_id,
               CASE m.source WHEN 'turn' THEN {sent_by_another("m.in_shared")}
                    WHEN 'post' THEN NOT {MY_POST} ELSE FALSE END AS by_another,
               {POST_AUTHOR} AS author,
               CASE WHEN m.side_chat THEN m.opens_in::text END AS side_chat_of,
               t.is_pinned, NULLIF(t.title, '') IS NOT NULL AS has_title,
               t.bot_id::text AS bot_id, t.bot_role
        FROM page m
        -- The thread it opens in names it: a side chat has no title of its own.
        JOIN conversation_threads t ON t.conversation_thread_id = m.opens_in
        JOIN workspaces w ON w.workspace_id = t.workspace_id
        LEFT JOIN thread_search_turns s
          ON m.source = 'turn' AND s.conversation_thread_id = m.held_in
         AND s.turn_index = m.turn_index
        LEFT JOIN LATERAL {SENT_DURING} ON sent.id = m.item
        LEFT JOIN conversation_responses r
          ON r.conversation_response_id = s.conversation_response_id
        LEFT JOIN thread_search_tasks k
          ON m.source = 'task' AND k.conversation_thread_id = m.conversation_thread_id
         AND k.task_id = m.item
        LEFT JOIN subagent_tasks task
          ON m.source = 'task' AND task.thread_id = m.conversation_thread_id
         AND task.task_id = m.item
        LEFT JOIN thread_posts p
          ON p.post_id = CASE WHEN m.source = 'post' THEN m.item::uuid END
        LEFT JOIN users u ON u.user_id = COALESCE(p.user_id, {SENDER})
        ORDER BY {_TURN_PAGE.order_by}
        """,
        params,
    )


# A file's recency, never NULL, so it can key a page.
_FILE_AT = "COALESCE(f.sandbox_modified_at, f.updated_at)"


@dataclass(frozen=True)
class FileMatch:
    workspace_file_id: str
    workspace_id: str
    workspace_name: str
    path: str
    name: str
    size: int
    modified_at: datetime
    #: Whether the file's name holds every term; else its folders complete
    #: the match.
    name_match: bool

    @property
    def key(self) -> tuple[bool, datetime, str]:
        return (self.name_match, self.modified_at, self.workspace_file_id)


async def search_files(
    scope: Scope,
    terms: Sequence[str],
    *,
    limit: int,
    after: Sequence[Any] | None = None,
) -> list[FileMatch]:
    """The user's backed-up files whose path holds every term, those whose
    name holds them all first, newest first within each. ``BadKey`` for an
    ``after`` that is no file's key.

    The files the panel leaves out are left out here, before the page is
    cut, so a page is only short at the end.

    The match runs on the columns of ``unique_file_per_workspace``
    (workspace and path), so the user's paths are matched from that index
    alone; only the matches are read from the table, whose rows carry the
    files' contents, one lookup by that key each, which keeps the files
    alone and reads the size and times a page shows and sorts by.
    """
    match = Terms(terms)
    params: dict[str, Any] = {
        **match.params,
        "limit": limit,
        "excluded": list(scope.excluded),
        "root_excluded": scope.root_excluded,
    }
    owned = reached_sql(params, scope)
    dated = between(_FILE_AT, scope.since, scope.until, params)
    in_name = f"({match.on('f.file_name')})"
    page = Keyset(((in_name, bool), (_FILE_AT, datetime), ("f.workspace_file_id", UUID)))
    keyset = page.after(after, params)
    return await fetch(
        FileMatch,
        f"""
        WITH owned AS MATERIALIZED (
            SELECT w.workspace_id, w.name FROM workspaces w WHERE {owned}
        ), matched AS (
            SELECT f.workspace_id, f.file_path, f.workspace_name
            FROM (
                SELECT f.workspace_id, f.file_path, w.name AS workspace_name
                FROM owned w
                JOIN workspace_files f ON f.workspace_id = w.workspace_id
                OFFSET 0  -- the fence: see the module's docstring
            ) f
            WHERE {match.on("f.file_path")}
              AND {LISTED_FILE}
        )
        SELECT f.workspace_file_id::text AS workspace_file_id,
               f.workspace_id::text AS workspace_id, m.workspace_name,
               f.file_path AS path, f.file_name AS name, f.file_size AS size,
               {_FILE_AT} AS modified_at, {in_name} AS name_match
        FROM matched m
        -- One lookup by key per match. The fence keeps the planner, which
        -- cannot size ``matched``, from hashing it against a scan of every
        -- user's files instead.
        CROSS JOIN LATERAL (
            SELECT x.* FROM workspace_files x
            WHERE x.workspace_id = m.workspace_id AND x.file_path = m.file_path
              AND x.kind = 'file'
            OFFSET 0
        ) f
        WHERE TRUE {dated} {keyset}
        ORDER BY {page.order_by}
        LIMIT %(limit)s
        """,
        params,
    )


@dataclass(frozen=True)
class TurnTexts:
    thread_id: str
    title: str
    workspace_id: str
    workspace_name: str
    turn_index: int
    turn_at: datetime
    user_text: str
    answer_text: str
    #: As on ``TurnMatch``.
    by_another: bool = False
    author: str | None = None
    parent_post_id: str | None = None


# Each source's one row for a preview, its texts whole: what it is read from
# (``t`` the searched thread), which row, and its columns.
_PREVIEWS: dict[Source, str] = {
    "turn": f"""
        SELECT s.turn_index, COALESCE(sent.at, s.turn_at) AS turn_at,
               COALESCE(sent.text, s.user_text) AS user_text, s.answer_text,
               {sent_by_another("o.in_shared")} AS by_another, u.name AS author,
               NULL::uuid AS parent_post_id
        FROM owned o
        JOIN thread_search_turns s ON s.conversation_thread_id = o.held_in AND {SHOWN_TURN}
        JOIN conversation_responses r ON r.conversation_response_id = s.conversation_response_id
        LEFT JOIN LATERAL {SENT_DURING} ON sent.id = %(item)s
        LEFT JOIN users u ON u.user_id = {SENDER}
        WHERE (%(turn_index)s::int IS NULL OR s.turn_index = %(turn_index)s)
          AND (%(item)s::text IS NULL OR sent.id IS NOT NULL)
        ORDER BY s.turn_index DESC LIMIT 1""",
    "task": """
        SELECT k.turn_index, k.reported_at AS turn_at, task.description AS user_text,
               k.report AS answer_text, FALSE AS by_another, NULL AS author,
               NULL::uuid AS parent_post_id
        FROM owned o
        JOIN thread_search_tasks k ON k.conversation_thread_id = o.held_in
        JOIN subagent_tasks task
          ON task.thread_id = k.conversation_thread_id AND task.task_id = k.task_id
        WHERE k.task_id = %(item)s AND o.shown_through IS NULL""",
    "post": f"""
        SELECT 0 AS turn_index, p.created_at AS turn_at,
               CASE WHEN {MY_POST} THEN p.text ELSE '' END AS user_text,
               CASE WHEN {MY_POST} THEN '' ELSE p.text END AS answer_text,
               NOT {MY_POST} AS by_another, {POST_AUTHOR} AS author, p.parent_post_id
        FROM owned o
        JOIN thread_posts p ON p.thread_id = o.conversation_thread_id
        LEFT JOIN users u ON u.user_id = p.user_id
        WHERE o.group_chat AND p.post_id = %(item)s::uuid""",
}


async def get_turn_texts(
    scope: Scope,
    turn_index: int | None = None,
    *,
    clip: int | None,
    source: Source = "turn",
    item: str | None = None,
) -> TurnTexts | None:
    """A hit's texts, each cut to ``clip`` characters plus one so a caller
    can tell a cut text (whole for None), from the one thread of ``scope``:
    the turn at ``turn_index``, its newest indexed one when that is None, with
    the message ``item`` sent while it ran in place of its own; or the task or
    the post ``item``. None when the thread is not the user's to
    search or it holds no such row."""
    params: dict[str, Any] = {
        "turn_index": turn_index,
        "item": item,
        "cut": MAX_SIDE_CHARS if clip is None else clip + 1,
    }
    owned = said_in_sql(params, scope)
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=class_row(TurnTexts)) as cur:
            await cur.execute(
                f"""
                WITH owned AS ({owned}
                ), hit AS ({_PREVIEWS[source]}
                )
                SELECT o.conversation_thread_id::text AS thread_id,
                       COALESCE({_sql.TITLE_OR_FIRST_QUERY}, '') AS title,
                       t.workspace_id::text AS workspace_id,
                       w.name AS workspace_name,
                       hit.turn_index, hit.turn_at,
                       left(hit.user_text, %(cut)s) AS user_text,
                       left(hit.answer_text, %(cut)s) AS answer_text,
                       hit.by_another, hit.author, hit.parent_post_id::text AS parent_post_id
                FROM hit CROSS JOIN owned o
                JOIN conversation_threads t ON t.conversation_thread_id = o.opens_in
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                WHERE o.shown_through IS NULL
                """,
                params,
            )
            return await cur.fetchone()
