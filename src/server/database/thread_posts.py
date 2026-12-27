"""A group chat's messages (``thread_posts``, migration 179), none of
which is a turn.

A post is written in one transaction (:func:`write_post`) that first holds
its writer's reach of the shared workspace, so a member removed meanwhile
posts nothing, then the chat's row, so a post never lands in any other
thread. A bot's seat is held until its post commits, so taking the bot out
waits for it. The write moves the chat's ``updated_at``, which orders its
list, and a member's post moves its writer's own seen cursor past it
(``shared_thread_reads``), so it is unread to everyone else alone; a bot's
moves nobody's, its owner's included. A member's post may call several
bots (``thread_post_calls``, migration 189), theirs, those whose owners
let others call them (``services.bots.calling``), and workspace bots, which
sit nowhere (``services.bots.shared_calls``), whose posts hold the caller's
reach in place of a seat; it writes one
delivery job per bot (:data:`MENTION_HOOKS`), delivering it to each bot's
own conversation (``report_back.mention``), so each answers on its own: a
workspace bot's is the one it has for this chat, made by the first call
(``shared_bots.chat_conversation``).

A post is a top-level message of the chat or a comment under one
(``parent_post_id``), and may quote a post of its own place: the chat's
top-level messages for a message, the parent and its comments for a
comment. Those rows are read under the same lock as the write, so what a
post points at is checked where no other write can move it. The chat's
main list leaves comments out; a message's are summed up on it
(:func:`comment_summaries`). What a bot reads (:func:`matching`) is every
post in the order of its number, which the chat's lock hands out.

A member's post may carry files: uploads of theirs (``chat_attachments``)
the post's transaction takes over under their row locks, moving each into
``thread_post_files`` and deleting its attachment row, so no sweep, discard
or other message can reach it after (:func:`_take_uploads`). A bot's post,
and a member's copy of a workspace file, carry files the server stored
before the transaction (:class:`NewFile`), whose bytes in Postgres count in
the writer's cap. Every read of a post carries its files' names and sizes,
never their bytes, nor the path a bot's file had on its computer.

A top-level message may open a spot (``file_id`` and ``anchor``): a place in
a file of any post of the chat, or in the workspace file it carries a copy
of, checked under the chat's lock with the rest. Its comments are the talk
about that place.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Optional, Union

from psycopg.rows import dict_row

from src.server.contracts.group_chat import ANCHOR_MAX_BYTES, GroupBot
from src.server.contracts.quoted_words import words_in
from src.server.database import pool
from src.server.database.bot_seats import chat_open_sql
from src.server.database.bots import WorkspaceGone, hold_live_workspace
from src.server.database.chat_attachments import held_bytes, lock_user
from src.server.database.conversation._sql import (
    calls_conversation_of,
    chat_conversation_of,
    group_chat,
)
from src.server.database.conversation.shared_thread_reads import see_post
from src.server.database.runs.hook_jobs import CALL_HOOK, MENTION_RUN_META
from src.server.database.shared_bots import chat_conversation
from src.server.database.shared_workspaces import (
    AccessChanged,
    hold_access,
    is_holder,
    lock_reach,
)
from src.server.utils.pg_sanitize import SafeJson, normalize_uuid, strip_pg_nul_str

logger = logging.getLogger(__name__)

#: A member's post that calls a bot, delivered to the bot's own conversation:
#: as ``bot_mention`` for a person's call to their own one bot, else as
#: ``CALL_HOOK``, which the build before it does not run (``hook_jobs``).
MENTION_HOOK = "bot_mention"
MENTION_HOOKS = (MENTION_HOOK, CALL_HOOK)
#: What opens the request key of the post a call's fallback writes, before
#: the call's post id and the bot's (:func:`fallback_key`).
FALLBACK_KEY = "fallback:"


def fallback_key(post_id: str, bot_id: str) -> str:
    """The request key of the post a call's fallback writes for one bot.
    By bot, as the bots one post calls may share an owner, whose request
    keys they share. Posts written before migration 189 carry the post id
    alone."""
    return f"{FALLBACK_KEY}{post_id}:{bot_id}"

#: The most of a quoted post a read carries, past what any reader shows.
QUOTED_CHARS = 1000
#: The most of a selection a quote keeps; migration 179 holds the same check.
QUOTE_MAX = 4000

#: A post's files, in order, as every read carries them: never ``content``.
#: A subquery in the select list, which Postgres runs only for the rows a
#: page or a ``LIMIT`` keeps.
_FILES = """
    COALESCE((SELECT jsonb_agg(jsonb_build_object(
                  'file_id', f.file_id::text, 'name', f.name, 'mime_type', f.mime_type,
                  'size', f.size, 'workspace_path', f.workspace_path) ORDER BY f.ordinal)
                FROM thread_post_files f WHERE f.post_id = p.post_id), '[]'::jsonb) AS files,
    ARRAY(SELECT f.name FROM thread_post_files f WHERE f.post_id = p.quote_post_id
           ORDER BY f.ordinal) AS quote_file_names
"""

def home_workspace_sql(
    bot: str, workspace: str, *, chat: str = "p.thread_id", written_as: Optional[str] = None
) -> str:
    """A ``LEFT JOIN`` of the live workspace a workspace bot ``bot`` (an
    alias of ``bots``) lives in, as ``workspace``: none for a person's bot,
    whose workspace is where it hands work, and none once it is deleted. A
    bot whose owner is a holder is a workspace bot (``is_holder``).

    A bot moves, and a post of the chat ``chat`` (SQL naming its thread) is
    read by everyone who reaches that chat, so it names
    where the bot lives now only where that says nothing new: the chat's
    own workspace, or for a post the bot wrote while it still lives with
    the holder it wrote as (``written_as``, the post's ``user_id``), since a
    holder is one workspace's."""
    shown = (
        f"{workspace}.workspace_id = (SELECT ct.workspace_id FROM conversation_threads ct"
        f" WHERE ct.conversation_thread_id = {chat})"
    )
    if written_as is not None:
        shown = f"({shown} OR {bot}.user_id = {written_as})"
    return (
        f"LEFT JOIN workspaces {workspace} ON {workspace}.workspace_id = {bot}.workspace_id"
        f" AND {bot}.user_id LIKE 'shared-%%' AND {workspace}.status <> 'deleted'"
        f" AND {shown}"
    )


#: The bots a post calls, in its order, as ``models.thread_post.called_bot``
#: reads each; a deleted bot's row went with it. ``home_workspace_id`` and
#: ``home_workspace_name`` are a workspace bot's live workspace where the chat
#: may be told it (``home_workspace_sql``), None for a person's bot.
_TO_BOTS = f"""
    COALESCE((SELECT jsonb_agg(jsonb_build_object(
                  'bot_id', cb.bot_id::text, 'name', cb.name, 'handle', cb.handle,
                  'owner_id', cb.user_id, 'owner_name', cu.name,
                  'home_workspace_id', cw.workspace_id::text,
                  'home_workspace_name', cw.name,
                  'look', cb.settings->'avatar') ORDER BY c.ordinal)
                FROM thread_post_calls c
                JOIN bots cb ON cb.bot_id = c.bot_id
                LEFT JOIN users cu ON cu.user_id = cb.user_id
                {home_workspace_sql("cb", "cw")}
               WHERE c.post_id = p.post_id), '[]'::jsonb) AS to_bots
"""

_POST_SELECT = f"""
    SELECT p.post_id::text AS post_id, p.thread_id::text AS thread_id, p.post_seq, p.number,
           p.author_kind, p.user_id, u.name AS user_name, p.bot_id::text AS bot_id, p.bot_name,
           p.bot_handle, ab.settings->'avatar' AS bot_look,
           aw.workspace_id::text AS bot_home_workspace_id, aw.name AS bot_home_workspace_name,
           p.text, p.created_at,
           p.parent_post_id::text AS parent_id, pp.number AS parent_number,
           p.quote_post_id::text AS quote_post_id, p.quote_text, q.number AS quote_number,
           q.author_kind AS quote_author_kind, q.user_id AS quote_user_id,
           qu.name AS quote_user_name, q.bot_id::text AS quote_bot_id,
           q.bot_name AS quote_bot_name, q.bot_handle AS quote_bot_handle,
           qb.settings->'avatar' AS quote_bot_look,
           qw.workspace_id::text AS quote_bot_home_workspace_id,
           qw.name AS quote_bot_home_workspace_name,
           left(q.text, {QUOTED_CHARS}) AS quote_post_text, char_length(q.text) AS quote_post_chars,
           sp.post_id::text AS spot_root_id, sp.number AS spot_root_number,
           sp.anchor AS spot_anchor, (p.anchor IS NOT NULL) AS spot_opens,
           sf.file_id::text AS spot_file_id, sf.name AS spot_file_name,
           sf.mime_type AS spot_file_mime_type, sf.size AS spot_file_size,
           sf.workspace_path AS spot_file_workspace_path,
           fp.post_id::text AS spot_on_post_id, fp.parent_post_id::text AS spot_on_parent_id,
           fp.created_at AS spot_on_created_at, fp.author_kind AS spot_on_author_kind,
           fp.user_id AS spot_on_user_id, fu.name AS spot_on_user_name,
           fp.bot_id::text AS spot_on_bot_id, fp.bot_name AS spot_on_bot_name,
           fp.bot_handle AS spot_on_bot_handle, fb.settings->'avatar' AS spot_on_bot_look,
           {_FILES}, {_TO_BOTS}
      FROM thread_posts p
      LEFT JOIN users u ON u.user_id = p.user_id
      LEFT JOIN bots ab ON ab.bot_id = p.bot_id
      {home_workspace_sql("ab", "aw", written_as="p.user_id")}
      LEFT JOIN thread_posts pp ON pp.post_id = p.parent_post_id
      LEFT JOIN thread_posts q ON q.post_id = p.quote_post_id
      LEFT JOIN users qu ON qu.user_id = q.user_id
      LEFT JOIN bots qb ON qb.bot_id = q.bot_id
      {home_workspace_sql("qb", "qw", chat="q.thread_id", written_as="q.user_id")}
      LEFT JOIN thread_posts sp
             ON sp.post_id = COALESCE(p.parent_post_id, p.post_id) AND sp.anchor IS NOT NULL
      LEFT JOIN thread_post_files sf ON sf.file_id = sp.file_id
      LEFT JOIN thread_posts fp ON fp.post_id = sf.post_id
      LEFT JOIN users fu ON fu.user_id = fp.user_id
      LEFT JOIN bots fb ON fb.bot_id = fp.bot_id
"""

#: Why a write was refused under its locks; ``seat`` for a bot is also its
#: owner no longer reaching the chat, ``thread`` for a member theirs.
Refusal = Literal[
    "thread", "seat", "not_your_bot", "not_for_you", "member_bots_off", "parent_not_found",
    "comment_on_comment", "quote_not_found", "quote_elsewhere", "attachment_unavailable",
    "empty", "spot_file_not_found", "anchor_too_large", "held_bytes", "access_changed",
]


class PostRefused(Exception):
    """A post :func:`write_post` refused, rolled back, for ``reason``."""

    def __init__(self, reason: Refusal) -> None:
        super().__init__(reason)
        self.reason: Refusal = reason


@dataclass(frozen=True)
class NewFile:
    """A file the server stored for a post before writing it: in the store
    (``object_key``) or, with no object storage, as ``content``. A bot's
    keeps its path on the bot's computer (``source_path``)."""

    file_id: str
    name: str
    mime_type: str
    size: int
    object_key: Optional[str] = None
    content: Optional[bytes] = None
    source_path: Optional[str] = None
    #: Where it is in the shared workspace's folder already, for a copy of a
    #: file there; None for one still to be put in it.
    workspace_path: Optional[str] = None


@dataclass(frozen=True)
class Written:
    row: dict[str, Any]
    #: False when ``request_key`` named a post already written, which is
    #: ``row``.
    created: bool


async def _one(cur, where: str, params: tuple) -> Optional[dict[str, Any]]:
    await cur.execute(f"{_POST_SELECT} WHERE {where}", params)
    row = await cur.fetchone()
    return dict(row) if row else None


async def get_post(post_id: str) -> Optional[dict[str, Any]]:
    post_id = normalize_uuid(post_id)
    if post_id is None:
        return None
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        return await _one(cur, "p.post_id = %s", (post_id,))


#: The post a request key names: a member's keys and the keys of their bots'
#: posts, which the server makes, never find each other.
_BY_KEY_SQL = (
    "p.thread_id = %s AND p.user_id = %s AND p.author_kind = %s AND p.request_key = %s"
)


async def by_request_key(
    thread_id: str, user_id: str, kind: Literal["member", "bot"], request_key: str
) -> Optional[dict[str, Any]]:
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        return await _one(cur, _BY_KEY_SQL, (thread_id, user_id, kind, request_key))


async def has_post(thread_id: str, post_id: str, *, parent: Optional[str] = None) -> bool:
    """Whether ``post_id`` is a post of the chat in one place: a top-level
    message, or with ``parent`` a comment on that message."""
    post_id = normalize_uuid(post_id)
    if post_id is None:
        return False
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT 1 FROM thread_posts WHERE post_id = %s AND thread_id = %s"
            " AND parent_post_id IS NOT DISTINCT FROM %s",
            (post_id, thread_id, parent),
        )
        return await cur.fetchone() is not None


async def top_post(thread_id: str, post_id: str) -> Optional[dict[str, Any]]:
    """The chat's top-level message by its id, or None for a post of no such
    place."""
    post_id = normalize_uuid(post_id)
    if post_id is None:
        return None
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        return await _one(
            cur,
            "p.post_id = %s AND p.thread_id = %s AND p.parent_post_id IS NULL",
            (post_id, thread_id),
        )


async def numbered(thread_id: str, number: int) -> Optional[dict[str, Any]]:
    """The chat's post ``number``, a comment's included, or None."""
    if not 0 < number <= NUMBER_MAX:
        return None
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        return await _one(cur, "p.thread_id = %s AND p.number = %s", (thread_id, number))


async def page(
    thread_id: str,
    *,
    limit: int,
    parent: Optional[str] = None,
    before_post: Optional[str] = None,
    leave_out: Optional[str] = None,
) -> tuple[list[dict[str, Any]], bool]:
    """The newest ``limit`` posts of one place, oldest first, and whether
    older ones are left: the chat's top-level messages, or with ``parent``
    the comments on that message. Only those written before the post
    ``before_post`` (one of that place's), but the post ``leave_out``.
    ``idx_thread_posts_top`` and ``_comments`` serve the two orders."""
    place = "p.parent_post_id IS NULL" if parent is None else "p.parent_post_id = %(parent)s"
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            {_POST_SELECT}
             WHERE p.thread_id = %(thread)s AND {place}
               AND (%(before_post)s::uuid IS NULL OR (p.created_at, p.post_id) < (
                       SELECT b.created_at, b.post_id FROM thread_posts b
                        WHERE b.post_id = %(before_post)s AND b.thread_id = %(thread)s))
               AND (%(leave_out)s::uuid IS NULL OR p.post_id <> %(leave_out)s)
             ORDER BY p.created_at DESC, p.post_id DESC LIMIT %(fetch)s
            """,
            {
                "thread": thread_id,
                "parent": normalize_uuid(parent),
                "before_post": before_post,
                "leave_out": normalize_uuid(leave_out),
                "fetch": limit + 1,
            },
        )
        rows = [dict(r) for r in await cur.fetchall()]
    return rows[:limit][::-1], len(rows) > limit


#: A post's number, as the column holds it.
NUMBER_MAX = 2**31 - 1

#: Who wrote ``p``, apart from its name then: a bot by its id, or by its
#: handle once deleted.
_WRITER_KEY = (
    "CASE p.author_kind WHEN 'bot' THEN COALESCE(p.bot_id::text, p.bot_handle) ELSE p.user_id END"
)


@dataclass(frozen=True)
class Matching:
    """Which posts :func:`matching` reads; what is None asks nothing."""

    #: (``author_kind``, key) as :func:`writers` gives them.
    writer: Optional[tuple[str, str]] = None
    #: Any of these in the text or a file's name, whatever the case.
    words: tuple[str, ...] = ()
    since: Optional[datetime] = None
    until: Optional[datetime] = None
    after: Optional[int] = None
    before: Optional[int] = None
    with_files: bool = False
    #: A post and its comments.
    under: Optional[str] = None


async def matching(
    thread_ids: Sequence[str], what: Matching, *, limit: int, around: int = 0
) -> tuple[list[dict[str, Any]], int, frozenset[tuple[str, int]]]:
    """The newest ``limit`` posts of the chats ``thread_ids`` that match,
    comments included, with the ``around`` posts either side of each in its
    chat (with ``under``, those of that message); how many match in all; and the (chat, number) of those that do
    among the rows. By chat, in the order given, then by number."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT p.thread_id::text AS thread_id, p.number, count(*) OVER () AS total
              FROM thread_posts p
             WHERE p.thread_id = ANY(%(threads)s::uuid[])
               AND (%(kind)s::text IS NULL
                    OR (p.author_kind = %(kind)s AND {_WRITER_KEY} = %(writer)s))
               AND (%(since)s::timestamptz IS NULL OR p.created_at >= %(since)s)
               AND (%(until)s::timestamptz IS NULL OR p.created_at < %(until)s)
               AND (%(after)s::bigint IS NULL OR p.number > %(after)s)
               AND (%(before)s::bigint IS NULL OR p.number < %(before)s)
               AND (%(under)s::uuid IS NULL
                    OR p.post_id = %(under)s OR p.parent_post_id = %(under)s)
               AND (NOT %(with_files)s OR EXISTS (
                       SELECT 1 FROM thread_post_files f WHERE f.post_id = p.post_id))
               AND (%(words)s::text[] IS NULL OR EXISTS (
                       SELECT 1 FROM unnest(%(words)s::text[]) AS w(word)
                        WHERE strpos(lower(p.text), lower(w.word)) > 0
                           OR EXISTS (SELECT 1 FROM thread_post_files f
                                       WHERE f.post_id = p.post_id
                                         AND strpos(lower(f.name), lower(w.word)) > 0)))
             ORDER BY p.created_at DESC, p.post_seq DESC LIMIT %(limit)s
            """,
            {
                "threads": list(thread_ids),
                "kind": what.writer[0] if what.writer else None,
                "writer": what.writer[1] if what.writer else None,
                "since": what.since,
                "until": what.until,
                "after": what.after,
                "before": what.before,
                "under": what.under,
                "with_files": what.with_files,
                "words": list(what.words) or None,
                "limit": limit,
            },
        )
        found = await cur.fetchall()
        if not found:
            return [], 0, frozenset()
        hits = frozenset((r["thread_id"], r["number"]) for r in found)
        shown = sorted({(t, n + d) for t, n in hits for d in range(-around, around + 1)})
        await cur.execute(
            f"""
            {_POST_SELECT}
              JOIN unnest(%(threads)s::uuid[], %(numbers)s::bigint[]) AS s(thread_id, number)
                ON s.thread_id = p.thread_id AND s.number = p.number
             WHERE %(under)s::uuid IS NULL
                OR p.post_id = %(under)s OR p.parent_post_id = %(under)s
             ORDER BY array_position(%(order)s::uuid[], p.thread_id), p.number
            """,
            {
                "threads": [t for t, _ in shown],
                "numbers": [n for _, n in shown],
                "order": list(thread_ids),
                "under": what.under,
            },
        )
        return [dict(r) for r in await cur.fetchall()], found[0]["total"], hits


async def writers(thread_ids: Sequence[str]) -> list[dict[str, Any]]:
    """Everybody who has written in each of the chats, latest first, as
    ``context.post_author`` reads a writer, with the ``key`` that
    :class:`Matching` takes. A bot is named as in its latest post there."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT w.*, u.name AS user_name FROM (
                SELECT DISTINCT ON (p.thread_id, p.author_kind, {_WRITER_KEY})
                       p.thread_id::text AS thread_id, p.author_kind, p.user_id,
                       p.bot_id::text AS bot_id, p.bot_name, p.bot_handle,
                       {_WRITER_KEY} AS key, p.post_seq
                  FROM thread_posts p WHERE p.thread_id = ANY(%(threads)s::uuid[])
                 ORDER BY p.thread_id, p.author_kind, {_WRITER_KEY}, p.post_seq DESC
            ) w LEFT JOIN users u ON u.user_id = w.user_id
            ORDER BY w.post_seq DESC
            """,
            {"threads": list(thread_ids)},
        )
        return [dict(r) for r in await cur.fetchall()]


async def moved_on(call: Mapping[str, Any], bot_id: str, parent_id: Optional[str]) -> bool:
    """Whether anybody but the bot has posted after ``call`` where it is
    answered: under ``parent_id``, or with none among the chat's messages."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT 1 FROM thread_posts WHERE thread_id = %s AND number > %s"
            " AND parent_post_id IS NOT DISTINCT FROM %s::uuid"
            " AND bot_id IS DISTINCT FROM %s::uuid LIMIT 1",
            (call["thread_id"], call["number"], parent_id, bot_id),
        )
        return await cur.fetchone() is not None


#: How many writers a message's comment line shows.
COMMENT_PEOPLE = 3

_SUMMARIES_SQL = f"""
    SELECT par.id::text AS parent_id, n.count, last.post_id::text AS last_post_id,
           last.post_seq AS last_seq, last.created_at AS last_at, w.people
      FROM unnest(%(parents)s::uuid[]) AS par(id)
      JOIN LATERAL (
          SELECT count(*) AS count FROM thread_posts c WHERE c.parent_post_id = par.id
      ) n ON n.count > 0
      JOIN LATERAL (
          SELECT c.post_id, c.post_seq, c.created_at FROM thread_posts c
           WHERE c.parent_post_id = par.id
           ORDER BY c.created_at DESC, c.post_id DESC LIMIT 1
      ) last ON TRUE
      JOIN LATERAL (
          SELECT COALESCE(jsonb_agg(jsonb_build_object(
                     'author_kind', d.author_kind, 'user_id', d.user_id, 'user_name', u.name,
                     'bot_id', d.bot_id::text, 'bot_name', d.bot_name, 'bot_handle', d.bot_handle,
                     'bot_look', cb.settings->'avatar'
                 ) ORDER BY d.created_at DESC, d.post_id DESC), '[]'::jsonb) AS people
            FROM (
                SELECT * FROM (
                    SELECT DISTINCT ON (c.author_kind, c.user_id, COALESCE(c.bot_id::text, c.bot_handle))
                           c.post_id, c.created_at, c.author_kind, c.user_id, c.bot_id,
                           c.bot_name, c.bot_handle
                      FROM thread_posts c WHERE c.parent_post_id = par.id
                     ORDER BY c.author_kind, c.user_id, COALESCE(c.bot_id::text, c.bot_handle),
                              c.created_at DESC, c.post_id DESC
                ) writers
                ORDER BY writers.created_at DESC, writers.post_id DESC LIMIT {COMMENT_PEOPLE}
            ) d
            LEFT JOIN users u ON u.user_id = d.user_id
            LEFT JOIN bots cb ON cb.bot_id = d.bot_id
      ) w ON TRUE
"""


async def comment_summaries(parent_ids: list[str]) -> dict[str, dict[str, Any]]:
    """For each of ``parent_ids`` with comments, in one statement whatever
    their number: how many, the newest's id, seq and time, and up to
    :data:`COMMENT_PEOPLE` distinct writers, most recent first (a member,
    or a bot apart from its owner)."""
    ids = [i for i in (normalize_uuid(p) for p in parent_ids) if i]
    if not ids:
        return {}
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_SUMMARIES_SQL, {"parents": ids})
        return {r["parent_id"]: dict(r) for r in await cur.fetchall()}


#: The most messages ``unseen_comments`` names.
UNSEEN_COMMENTS_MAX = 20


async def unseen_comments(
    thread_id: str, user_id: str, *, limit: int = UNSEEN_COMMENTS_MAX
) -> list[dict[str, Any]]:
    """The top-level messages with comments past ``user_id``'s seen cursor
    as it is now, by anyone but the member themself (their bot's count),
    oldest first by the first such comment: ``post_id``, ``count``,
    ``first_seq``. ``idx_thread_posts_seq`` serves the range."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT c.parent_post_id::text AS post_id, count(*) AS count,
                   min(c.post_seq) AS first_seq
              FROM thread_posts c
             WHERE c.thread_id = %(thread)s AND c.parent_post_id IS NOT NULL
               AND c.post_seq > COALESCE((
                       SELECT sr.last_seen_run_seq FROM shared_thread_reads sr
                        WHERE sr.conversation_thread_id = %(thread)s AND sr.user_id = %(user)s
                   ), 0)
               AND NOT (c.author_kind = 'member' AND c.user_id = %(user)s)
             GROUP BY c.parent_post_id
             ORDER BY min(c.post_seq)
             LIMIT %(limit)s
            """,
            {"thread": thread_id, "user": user_id, "limit": limit},
        )
        return [dict(r) for r in await cur.fetchall()]


#: The group chats a bot's seats cover, as ``t`` (and ``w``, its workspace):
#: every thread of a workspace it sits on whole (``%(workspaces)s``), and
#: each thread it sits in (``%(threads)s``).
_SEATED_CHATS = f"""
    FROM conversation_threads t
    JOIN workspaces w ON w.workspace_id = t.workspace_id AND w.status <> 'deleted'
   WHERE (t.workspace_id = ANY(%(workspaces)s::uuid[])
          OR t.conversation_thread_id = ANY(%(threads)s::uuid[]))
     AND {group_chat("t")}
"""
#: Whether a member's post in ``t`` called the bot (``%(bot)s``).
_CALLED_THERE = """EXISTS (SELECT 1 FROM thread_post_calls c
                    WHERE c.bot_id = %(bot)s AND c.thread_id = t.conversation_thread_id)"""


def _seat_params(bot_id: str, seats: list[dict[str, Any]]) -> dict[str, Any] | None:
    """What ``_SEATED_CHATS`` and ``_CALLED_THERE`` read; None for no seat."""
    workspace_ids = [s["workspace_id"] for s in seats if s["thread_id"] is None]
    thread_ids = [s["thread_id"] for s in seats if s["thread_id"] is not None]
    if not (workspace_ids or thread_ids):
        return None
    return {"workspaces": workspace_ids, "threads": thread_ids, "bot": bot_id}


#: The bot is still its holder's in its workspace (``%(holder)s``,
#: ``%(home)s``), for a workspace bot's read bound to them.
_STILL_THERE = """EXISTS (SELECT 1 FROM bots hb
                    WHERE hb.bot_id = %(bot)s AND hb.user_id = %(holder)s
                      AND hb.workspace_id = %(home)s::uuid)"""


async def called_threads(
    bot_id: str,
    seats: list[dict[str, Any]],
    *,
    limit: int | None,
    bound: Optional[tuple[str, str]] = None,
) -> list[dict[str, Any]]:
    """The group chats ``seats`` (the bot's seats that count, so its owner
    reaches them) cover where a member's post called the bot, most recently
    active first (``thread_id``, ``title``, ``updated_at``,
    ``workspace_name``). ``limit`` None reads them all. ``bound``, a
    workspace bot's holder and workspace as its request was let in for,
    reads nothing once the bot is no longer there, so a move that commits
    after its seats were read reads nothing with the new workspace's."""
    params = _seat_params(bot_id, seats)
    if params is None:
        return []
    still = ""
    if bound is not None:
        still = f"AND {_STILL_THERE}"
        params = {**params, "holder": bound[0], "home": bound[1]}
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT t.conversation_thread_id::text AS thread_id, t.title, t.updated_at,
                   w.name AS workspace_name
            {_SEATED_CHATS}
               AND {_CALLED_THERE} {still}
             ORDER BY t.updated_at DESC, t.conversation_thread_id LIMIT %(limit)s
            """,
            {**params, "limit": limit},
        )
        return [dict(r) for r in await cur.fetchall()]


async def seat_chats(
    bot_id: str, seats: list[dict[str, Any]], *, per_workspace: int
) -> list[dict[str, Any]]:
    """The group chats ``seats`` cover, as :func:`called_threads` reads them,
    by workspace: the first ``per_workspace`` of each, most recently active
    first. Each row has ``thread_id``, ``title``, ``updated_at``,
    ``workspace_id`` and ``called``, whether a member's post called the bot
    there, so it may read the chat as well as post in it."""
    params = _seat_params(bot_id, seats)
    if params is None:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH chats AS (
                SELECT t.conversation_thread_id, t.title, t.updated_at, t.workspace_id,
                       {_CALLED_THERE} AS called
                {_SEATED_CHATS}
            ), ranked AS (
                SELECT c.*,
                       row_number() OVER (
                           PARTITION BY c.workspace_id
                           ORDER BY c.updated_at DESC, c.conversation_thread_id) AS rank
                  FROM chats c
            )
            SELECT conversation_thread_id::text AS thread_id, title, updated_at,
                   workspace_id::text AS workspace_id, called
              FROM ranked
             WHERE rank <= %(per)s
             ORDER BY workspace_id, updated_at DESC, conversation_thread_id
            """,
            {**params, "per": per_workspace},
        )
        return [dict(r) for r in await cur.fetchall()]


async def was_called(bot_id: str, thread_id: str) -> bool:
    """Whether a member's post in the thread called the bot."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT 1 FROM thread_post_calls WHERE bot_id = %s AND thread_id = %s LIMIT 1",
            (bot_id, thread_id),
        )
        return await cur.fetchone() is not None


#: In a call's stamp (``MENTION_RUN_META``), the ``post_seq`` its turn was told
#: the bot's other answers up to.
RECALLED_TO = "recalled_to"
#: How many of a bot's newest posts :func:`answers_elsewhere` looks through,
#: and how many of a conversation's newest turns for how far it was told.
_ELSEWHERE_SCAN = 500
_TOLD_SCAN = 50


async def answers_elsewhere(
    bot_id: str,
    conversation_id: str,
    chat_id: str,
    *,
    days: int,
    limit: int,
    per_chat: int,
) -> tuple[list[dict[str, Any]], Optional[int]]:
    """What the workspace bot ``bot_id`` last answered in the other group
    chats of its own workspace, newest first, for a call in ``chat_id`` taken in
    ``conversation_id``: at most ``per_chat`` a chat, the last
    post of each call it answered, with that call's writer and words
    (``asked_*``, None for a post that answers none there).

    Only what is new to the conversation: past what its latest turn that was
    told any was told up to, which that turn's stamp keeps
    (``mention.run_metadata``). Returned beside them is what this turn's stamp
    is to keep: the newest of them, or that same mark, so the next turn finds
    it on its latest. Only chats the
    bot still answers, and what it posted since it began to there, so a bot
    started over or moved brings nothing from before. A chat of another
    workspace is never one, nor is a private chat, whose words are no post.

    Both reads take a fixed number of rows by an index, however much the bot
    has written or this chat has called it."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT (r.stamp->>'{RECALLED_TO}')::bigint AS seq
              FROM (SELECT metadata->'{MENTION_RUN_META}' AS stamp, run_seq
                      FROM conversation_responses
                     WHERE conversation_thread_id = %s
                     ORDER BY run_seq DESC LIMIT {_TOLD_SCAN}) r
             WHERE r.stamp ? '{RECALLED_TO}'
             ORDER BY r.run_seq DESC LIMIT 1
            """,
            (conversation_id,),
        )
        mark = await cur.fetchone()
        told = mark["seq"] if mark else None
        await cur.execute(
            f"""
            WITH newest AS MATERIALIZED (
                SELECT post_id, thread_id, bot_id, author_kind, post_seq, number, text,
                       created_at, answers_post_id
                  FROM thread_posts
                 WHERE bot_id = %(bot)s
                   AND created_at > now() - make_interval(days => %(days)s)
                 ORDER BY created_at DESC
                 LIMIT {_ELSEWHERE_SCAN}
            ), mine AS (
                SELECT a.post_id, a.thread_id, a.post_seq, a.number, a.text, a.created_at,
                       a.answers_post_id, t.title
                  FROM newest a
                  JOIN conversation_threads t
                    ON t.conversation_thread_id = a.thread_id AND {group_chat("t")}
                  JOIN bots b ON b.bot_id = a.bot_id AND b.workspace_id = t.workspace_id
                 WHERE a.author_kind = 'bot' AND a.thread_id <> %(chat)s
                   AND a.post_seq > %(told)s
            ), latest AS (
                SELECT DISTINCT ON (COALESCE(c.post_id, m.post_id))
                       m.*, c.user_id AS asked_by, c.text AS asked_text
                  FROM mine m
                  JOIN conversation_threads conv
                    ON {chat_conversation_of("%(bot)s", "m.thread_id", "conv")}
                   AND conv.created_at <= m.created_at
                  LEFT JOIN thread_posts c
                    ON c.post_id = m.answers_post_id AND c.thread_id = m.thread_id
                 ORDER BY COALESCE(c.post_id, m.post_id), m.post_seq DESC
            ), ranked AS (
                SELECT l.*, row_number() OVER (
                           PARTITION BY l.thread_id ORDER BY l.post_seq DESC) AS nth
                  FROM latest l
            )
            SELECT r.thread_id::text AS thread_id, r.title, r.number, r.post_seq, r.text,
                   r.created_at, r.asked_by, u.name AS asked_name, r.asked_text
              FROM ranked r
              LEFT JOIN users u ON u.user_id = r.asked_by
             WHERE r.nth <= %(per_chat)s
             ORDER BY r.post_seq DESC
             LIMIT %(limit)s
            """,
            {
                "bot": bot_id, "told": told or 0, "chat": chat_id, "days": days, "limit": limit, "per_chat": per_chat,
            },
        )
        rows = [dict(r) for r in await cur.fetchall()]
    return rows, rows[0]["post_seq"] if rows else told


def in_place_sql(answer: str, call: str) -> str:
    """SQL true when the bot post ``answer`` sits where the call ``call`` is
    answered (both aliases of ``thread_posts``): in the call's place (the
    chat, or the comments it was made in or opens as a spot), under the call
    itself, or quoting it."""
    return (
        f"({answer}.parent_post_id IS NOT DISTINCT FROM COALESCE({call}.parent_post_id,"
        f" CASE WHEN {call}.anchor IS NOT NULL THEN {call}.post_id END)"
        f" OR {answer}.parent_post_id = {call}.post_id"
        f" OR {answer}.quote_post_id = {call}.post_id)"
    )


async def answered(bot_id: str, post_id: str) -> bool:
    """Whether the bot posted an answer to the call ``post_id`` in the
    call's own chat: what its turn posted in another leaves it owed, and so
    does a post that sits where a later call to the bot is answered and not
    where this one is, since the turn carries one stamp and may take in
    further calls."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            f"""
            SELECT 1 FROM thread_posts a
              JOIN thread_posts c ON c.post_id = a.answers_post_id AND c.thread_id = a.thread_id
             WHERE a.answers_post_id = %s AND a.bot_id = %s
               AND ({in_place_sql("a", "c")} OR NOT EXISTS (
                   SELECT 1 FROM thread_post_calls lc
                     JOIN thread_posts l ON l.post_id = lc.post_id
                    WHERE lc.bot_id = a.bot_id AND lc.thread_id = a.thread_id
                      AND l.post_seq > c.post_seq AND l.post_seq < a.post_seq
                      AND {in_place_sql("a", "l")}))
             LIMIT 1
            """,
            (post_id, bot_id),
        )
        return await cur.fetchone() is not None


def mention_key(post_id: str, bot_id: str, *, again: bool = False) -> str:
    """The idempotency key of the job delivering a call to one bot."""
    return f"{MENTION_HOOK}:{post_id}:{bot_id}{':again' if again else ''}"


def took_calls_sql(jobs: str, run_key: str) -> str:
    """The statement marking each call delivered by a job of ``jobs`` (rows of
    ``hook_outbox``) with the run its payload names under ``run_key``
    (``thread_post_calls.run_id``, migration 189), to run in the transaction
    that settles the job. A job naming none marks nothing, and neither does
    one written late: a run a restart cut before it was put on its job may
    have been continued already (:func:`take_over_calls`), and the call stays
    with the later run."""
    return f"""
        UPDATE thread_post_calls tc SET run_id = (j.payload->>'{run_key}')::uuid
          FROM {jobs} j
         WHERE j.hook_type IN ({", ".join(f"'{h}'" for h in MENTION_HOOKS)})
           AND j.payload->>'{run_key}' IS NOT NULL
           AND tc.post_id = (j.payload->>'post_id')::uuid
           AND tc.bot_id = (j.payload->>'bot_id')::uuid
           AND NOT EXISTS (
               SELECT 1 FROM conversation_responses held
                 JOIN conversation_responses named
                   ON named.conversation_thread_id = held.conversation_thread_id
                  AND named.run_seq < held.run_seq
                WHERE held.conversation_response_id = tc.run_id
                  AND named.conversation_response_id = (j.payload->>'{run_key}')::uuid)
    """


async def took_call(conn, job_id: str) -> None:
    """Mark the call the job ``job_id`` delivered with the run it opened, in
    the transaction that puts that run on the job.

    The call is locked in a statement of its own first: a resume taking it
    over (:func:`take_over_calls`) has then committed, and the next statement
    sees the later run it wrote and leaves the call with it."""
    await conn.execute(
        """
        SELECT 1 FROM thread_post_calls tc JOIN hook_outbox j
            ON tc.post_id = (j.payload->>'post_id')::uuid
           AND tc.bot_id = (j.payload->>'bot_id')::uuid
         WHERE j.hook_outbox_id = %s FOR NO KEY UPDATE OF tc
        """,
        (job_id,),
    )
    await conn.execute(
        took_calls_sql(
            "(SELECT hook_type, payload FROM hook_outbox WHERE hook_outbox_id = %s)",
            "dispatched_run_id",
        ),
        (job_id,),
    )


async def take_over_calls(
    conn,
    *,
    bot_id: str,
    from_run: str,
    run_id: str,
    answering: Optional[str] = None,
    then: Optional[Callable[[Any], Awaitable[None]]] = None,
) -> None:
    """In the START of a run that continues ``from_run``: the calls that run
    took are this one's, so what became of them reads from the run that
    finishes the work. ``answering`` is the call it was opened for, which its
    delivery may not have marked with it yet. Then the START's own ``then``."""
    await conn.execute(
        """
        UPDATE thread_post_calls SET run_id = %(run)s
         WHERE bot_id = %(bot)s
           AND (run_id = %(from)s OR (run_id IS NULL AND post_id = %(call)s))
        """,
        {"run": run_id, "bot": bot_id, "from": from_run, "call": answering},
    )
    if then is not None:
        await then(conn)


async def _enqueue_mention(
    cur, *, post_id: str, bot_id: str, thread_id: str, again: bool = False
) -> bool:
    """In the post's transaction, the job delivering it to the bot's own
    conversation for the chat ``thread_id``, on that thread's chain; with
    ``again`` the one further delivery a call may have, which leaves the call
    waiting for a run once more (``thread_post_calls.run_id``). False when
    none was written: the bot has no conversation there, or that delivery was
    made. The post's files are written before this. Its payload names the bot's owner and the call's writer
    (``caller_id``), whom the bot reads it from.

    Keyed by post and bot, as a post calls several. Jobs queued before
    migration 189 are keyed by the post alone and still deliver, their
    payload naming the bot; one of those may go "again" once more under
    the new key, at most.

    Its type is ``bot_mention`` only for a person's call to their own bot
    when the post calls no other: the one call the build before migration
    189 delivers right. Any other is ``CALL_HOOK``, which that build does not
    run (``hook_jobs.CALL_HOOK``): it would read the post's first bot as the
    one called, the post's writer as the owner speaking, and a workspace bot
    as none. The key is the same for both, which readers of a call find its
    job by."""
    await cur.execute(
        f"""
        WITH went AS (
        INSERT INTO hook_outbox (
            run_id, conversation_thread_id, hook_type,
            ordering_key, idempotency_key, created_at, next_retry_at, payload
        )
        SELECT NULL, t.conversation_thread_id,
               CASE WHEN b.user_id NOT LIKE 'shared-%%' AND b.user_id = p.user_id
                         AND NOT EXISTS (SELECT 1 FROM thread_post_calls k
                                          WHERE k.post_id = p.post_id AND k.bot_id <> b.bot_id)
                    THEN %(hook)s ELSE %(call_hook)s END,
               t.conversation_thread_id::text, %(key)s, NOW(), NOW(),
               %(payload)s::jsonb
                   || jsonb_build_object('owner_id', b.user_id, 'caller_id', p.user_id)
          FROM bots b
          JOIN conversation_threads t
            ON {calls_conversation_of("b.bot_id", "%(chat)s::uuid")}
          JOIN thread_posts p ON p.post_id = %(post)s
         WHERE b.bot_id = %(bot)s
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING 1
        ), waits AS (
            UPDATE thread_post_calls SET run_id = NULL
             WHERE %(again)s AND post_id = %(post)s AND bot_id = %(bot)s
               AND EXISTS (SELECT 1 FROM went)
        )
        SELECT 1 FROM went
        """,
        {
            "again": again,
            "hook": MENTION_HOOK,
            "call_hook": CALL_HOOK,
            "key": mention_key(post_id, bot_id, again=again),
            "bot": bot_id,
            "post": post_id,
            "chat": thread_id,
            "payload": SafeJson(
                {"post_id": post_id, "bot_id": bot_id, "source_thread_id": thread_id}
            ),
        },
    )
    return await cur.fetchone() is not None


async def call_again_if_left(conn, conversation_id: str, run_id: str) -> int:
    """In the finalize of a bot's completed turn: deliver once more each call
    the turn took in while it ran and left without a word from the bot since
    where the call is answered (``in_place_sql``). The run that took it in
    is often not the one that completes: an earlier attempt of the turn, a
    run that paused on the owner, with nothing but pauses between it and
    this one, or one this run continued (:func:`take_over_calls`). A fallback's post answers its own call alone, so it is no word
    on one taken mid-turn. The call that opened the turn is the fallback's;
    how many went again."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT c.post_id::text AS post_id, k.bot_id::text AS bot_id,
                   c.thread_id::text AS thread_id
              FROM hook_outbox o
              JOIN thread_posts c ON c.post_id = (o.payload->>'post_id')::uuid
              JOIN thread_post_calls k
                ON k.post_id = c.post_id AND k.bot_id = (o.payload->>'bot_id')::uuid
             WHERE o.conversation_thread_id = %(conversation)s
               AND o.hook_type = ANY(%(hooks)s) AND o.status = 'done'
               AND o.payload ? 'steered_run_id'
               AND (k.run_id = %(run)s OR o.payload->>'steered_run_id' IN (
                   SELECT r.conversation_response_id::text
                     FROM conversation_responses ended
                     JOIN conversation_responses r
                       ON r.conversation_thread_id = ended.conversation_thread_id
                    WHERE ended.conversation_response_id = %(run)s
                      AND (r.turn_index = ended.turn_index
                           OR (r.status = 'interrupted' AND r.run_seq < ended.run_seq
                               AND NOT EXISTS (
                                   SELECT 1 FROM conversation_responses between
                                    WHERE between.conversation_thread_id = r.conversation_thread_id
                                      AND between.run_seq > r.run_seq
                                      AND between.run_seq < ended.run_seq
                                      AND between.status <> 'interrupted')))))
               AND NOT EXISTS (
                   SELECT 1 FROM thread_posts a
                    WHERE a.thread_id = c.thread_id AND a.bot_id = k.bot_id
                      AND a.post_seq > c.post_seq AND {in_place_sql("a", "c")}
                      AND (a.answers_post_id IS NULL OR COALESCE(a.request_key, '') NOT IN (
                           %(fallback)s || a.answers_post_id::text,
                           %(fallback)s || a.answers_post_id::text || ':' || a.bot_id::text)))
             ORDER BY c.post_seq
            """,
            {
                "conversation": conversation_id,
                "hooks": list(MENTION_HOOKS),
                "run": run_id,
                "fallback": FALLBACK_KEY,
            },
        )
        went = 0
        for call in await cur.fetchall():
            went += await _enqueue_mention(cur, **call, again=True)
        return went


async def step_aside(job_id: str, *, attempts: int) -> bool:
    """Move a claimed call's job behind every other job of its chain, fenced
    to the caller's lease: a workspace bot's call held for its own caller's
    account (full, unreadable) then holds up no other caller's, as the
    chain's next job is its oldest. Whether it moved."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            """
            UPDATE hook_outbox SET created_at = clock_timestamp()
             WHERE hook_outbox_id = %s AND attempts = %s AND status = 'claimed'
               AND hook_type = ANY(%s)
            """,
            (job_id, attempts, list(MENTION_HOOKS)),
        )
        return cur.rowcount > 0


async def call_again(post_id: str, bot_id: str, thread_id: str) -> bool:
    """Deliver a call the bot left unanswered once more; whether this did."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        return await _enqueue_mention(
            cur, post_id=post_id, bot_id=bot_id, thread_id=thread_id, again=True
        )


#: The most posts a file's spots list.
SPOTS_MAX = 500


async def spots_of_file(thread_id: str, file_id: str) -> list[dict[str, Any]]:
    """Every post of every spot on the file ``file_id`` of the chat: each
    message that opened one and its comments, oldest first, at most
    :data:`SPOTS_MAX`. ``idx_thread_posts_file`` finds the spots and
    ``idx_thread_posts_comments`` their comments."""
    file_id = normalize_uuid(file_id)
    if file_id is None:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH roots AS (
                SELECT post_id FROM thread_posts
                 WHERE file_id = %(file)s AND anchor IS NOT NULL AND thread_id = %(thread)s
            )
            {_POST_SELECT}
             WHERE p.thread_id = %(thread)s
               AND (p.post_id IN (SELECT post_id FROM roots)
                    OR p.parent_post_id IN (SELECT post_id FROM roots))
             ORDER BY p.created_at, p.post_id LIMIT {SPOTS_MAX}
            """,
            {"file": file_id, "thread": thread_id},
        )
        return [dict(r) for r in await cur.fetchall()]


async def _hold_seat(
    cur, bot_id: str, workspace_id: str, thread_id: str, owner_id: str
) -> Optional[dict[str, Any]]:
    """The bot's name and handle while it is ``owner_id``'s and a seat of it
    covers the chat and counts here (the account's part of the rule is the
    caller's, ``seats._counts``, and the owner's reach the write's), held
    until the post commits. The bot's row before its seat's (rows are locked in the
    order ``OF`` names them): a bot's delete holds the bot and then takes
    its seats with it, so the other order deadlocks against it."""
    await cur.execute(
        f"""
        SELECT b.name, b.handle FROM bot_seats s
          JOIN bots b ON b.bot_id = s.bot_id
          JOIN shared_workspaces sw ON sw.workspace_id = s.workspace_id
          LEFT JOIN conversation_threads ct ON ct.conversation_thread_id = s.thread_id
         WHERE s.bot_id = %(bot)s AND b.user_id = %(owner)s
           AND s.workspace_id = %(workspace)s
           AND (s.thread_id IS NULL OR s.thread_id = %(thread)s)
           AND sw.member_bots AND {chat_open_sql("s", "ct")}
         LIMIT 1 FOR KEY SHARE OF b, s
        """,
        {"bot": bot_id, "owner": owner_id, "workspace": workspace_id, "thread": thread_id},
    )
    return await cur.fetchone()


async def _member_bots_on(cur, workspace_id: str) -> bool:
    """The workspace's ``member_bots`` switch, read under the share lock its
    writer's reach holds on the shared row since it was read, so it stays."""
    await cur.execute(
        "SELECT member_bots FROM shared_workspaces WHERE workspace_id = %s", (workspace_id,)
    )
    shared = await cur.fetchone()
    return bool(shared and shared["member_bots"])


async def _hold_home(
    cur, bot: Mapping[str, Any], workspace_id: str, reach: Reach, caller: str
) -> bool:
    """Whether the workspace bot ``bot`` (its ``user_id`` and
    ``workspace_id``) may be called in, or post to, a chat of
    ``workspace_id`` for ``caller``, held until the post commits. In its own
    workspace's chats, by anyone who reaches the chat, whose reach the write
    holds already. In another workspace's, while that one lets members'
    bots in and ``caller`` reaches the bot's workspace too, whose rows this
    locks as the chat's are (``lock_reach``). Whether the bot's workspace
    answers other workspaces' calls is read here too, under the share lock
    ``lock_reach`` holds on its row, so a post never lands after it was
    turned off. Its sharing rule was judged before the transaction, at the
    access revisions held here (``Reach.revisions``), so a post never lands
    after that rule was narrowed either: ``access_changed``, for the writer
    to judge again."""
    if bot["workspace_id"] == workspace_id:
        return True
    if not await _member_bots_on(cur, workspace_id):
        return False
    if not await lock_reach(cur.connection, bot["user_id"], caller, reach.org_id, reach.team_ids):
        return False
    if not await _outside_calls_on(cur, bot["workspace_id"]):
        return False
    await _hold_revisions(cur.connection, reach.revisions, bot["workspace_id"], workspace_id)
    return True


async def _outside_calls_on(cur, workspace_id: str) -> bool:
    """The workspace's ``bot_outside_calls``, read under the share lock its
    reach's check holds on its row."""
    await cur.execute(
        "SELECT bot_outside_calls FROM shared_workspaces WHERE workspace_id = %s",
        (workspace_id,),
    )
    shared = await cur.fetchone()
    return bool(shared and shared["bot_outside_calls"])


async def _hold_revisions(conn, revisions: Mapping[str, int], *workspace_ids: str) -> None:
    """Hold each workspace's access as it stood when the verdict on a call,
    or on a bot's own post, was read before the transaction
    (``Member.revisions``, ``Reach.revisions``), until the post commits: a
    change of who reaches either, of either's share-out rule or of whether
    the bot's answers other workspaces waits, and one that committed since
    refuses the post as ``access_changed``, for its writer to judge again. A
    workspace the verdict did not read (the bot moved since) is refused the
    same way."""
    held = sorted(set(workspace_ids))
    if any(w not in revisions for w in held):
        raise PostRefused("access_changed")
    for workspace_id in held:
        try:
            await hold_access(conn, workspace_id, revisions[workspace_id])
        except AccessChanged:
            raise PostRefused("access_changed") from None


async def _hold_called(
    cur, member: Member, bot_id: str, workspace_id: str, thread_id: str, reach: Reach
) -> Optional[str]:
    """A bot a member's post calls, held until the post commits: theirs or
    one of ``member.others``, seated where it covers the chat, or a
    workspace bot, which needs no seat (:func:`_hold_home`). With
    ``member.join`` one of theirs is put in this chat first when no seat of
    it covers the chat; another's is called only where it sits, as only its
    owner places it, and a workspace bot sits nowhere. A seat that covers it
    is kept as it is, so a stale page never narrows where the bot sits.
    A workspace bot's own workspace; None for a person's bot."""
    # A join holds it as ``place_bot`` does, so two placings of one bot queue.
    held = "NO KEY UPDATE" if member.join else "KEY SHARE"
    await cur.execute(
        f"SELECT user_id, workspace_id::text AS workspace_id FROM bots WHERE bot_id = %s"
        f" FOR {held}",
        (bot_id,),
    )
    bot = await cur.fetchone()
    if bot is None:
        raise PostRefused("seat")
    if is_holder(bot["user_id"]):
        # :func:`_hold_home`, each refusal named.
        if bot["workspace_id"] == workspace_id:
            return workspace_id
        if not await _member_bots_on(cur, workspace_id):
            raise PostRefused("member_bots_off")
        if not await lock_reach(
            cur.connection, bot["user_id"], member.user_id, reach.org_id, reach.team_ids
        ):
            raise PostRefused("not_for_you")
        # Both rows are share-locked by now (the chat's by the writer's
        # reach), so the verdict's revisions are checked where they hold.
        await _hold_revisions(cur.connection, member.revisions, bot["workspace_id"], workspace_id)
        return bot["workspace_id"]
    if bot["user_id"] != member.user_id:
        if bot_id not in member.others:
            raise PostRefused("not_your_bot")
        if await _hold_seat(cur, bot_id, workspace_id, thread_id, bot["user_id"]) is None:
            raise PostRefused("seat")
        return None
    if await _hold_seat(cur, bot_id, workspace_id, thread_id, member.user_id) is not None:
        return None
    if not member.join:
        raise PostRefused("seat")
    if not await _member_bots_on(cur, workspace_id):
        raise PostRefused("member_bots_off")
    await cur.execute(
        "INSERT INTO bot_seats (bot_id, workspace_id, thread_id) VALUES (%s, %s, %s)"
        " ON CONFLICT ON CONSTRAINT uq_bot_seats DO NOTHING",
        (bot_id, workspace_id, thread_id),
    )
    return None


async def _hold_homes(conn, member: Member, workspace_id: str) -> None:
    """Hold against a delete, before any other row, the workspaces the post
    may write a row for: the chat's where a seat may be made, and those of
    the workspace bots it calls, where each may start a conversation. A
    delete takes the workspace and then its bots, so holding a bot first
    would deadlock against it."""
    cur = await conn.execute(
        "SELECT workspace_id::text FROM bots WHERE bot_id = ANY(%s::uuid[])"
        " AND user_id LIKE 'shared-%%' AND workspace_id IS NOT NULL",
        (list(member.calls),),
    )
    homes = {row[0] for row in await cur.fetchall()}
    for held in sorted(homes | ({workspace_id} if member.join else set())):
        try:
            await hold_live_workspace(conn, held)
        except WorkspaceGone:
            raise PostRefused("thread" if held == workspace_id else "seat") from None


async def _hold_shared(
    cur, bot_id: str, holder_id: str, workspace_id: str, reach: Reach, caller: str
) -> Optional[dict[str, Any]]:
    """A workspace bot's name and handle while it is ``holder_id``'s and may
    post to a chat of ``workspace_id`` for its caller, whose reach the write
    holds (:func:`_hold_home`); held until the post commits, as a seated
    bot's seat is (``_hold_seat``)."""
    await cur.execute(
        "SELECT name, handle, user_id, workspace_id::text AS workspace_id FROM bots"
        " WHERE bot_id = %s AND user_id = %s FOR KEY SHARE",
        (bot_id, holder_id),
    )
    bot = await cur.fetchone()
    if bot is None or not is_holder(bot["user_id"]):
        return None
    if not await _hold_home(cur, bot, workspace_id, reach, caller):
        return None
    return bot


async def bot_owners(bot_ids: Sequence[str]) -> dict[str, str]:
    """Each bot's owner, by bot (normalized ids); a bot that is gone is left
    out."""
    if not bot_ids:
        return {}
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT bot_id::text AS bot_id, user_id FROM bots WHERE bot_id = ANY(%s::uuid[])",
            (list(bot_ids),),
        )
        return {r["bot_id"]: str(r["user_id"]) for r in await cur.fetchall()}


async def _pointed_at(cur, thread_id: str, post_id: Optional[str]) -> Optional[dict]:
    """A post of the chat that a new one names as its parent or its quote."""
    post_id = normalize_uuid(post_id)
    if post_id is None:
        return None
    await cur.execute(
        "SELECT post_id::text AS post_id, parent_post_id::text AS parent_id, text"
        " FROM thread_posts WHERE post_id = %s AND thread_id = %s",
        (post_id, thread_id),
    )
    return await cur.fetchone()


async def _place_and_quote(
    cur,
    thread_id: str,
    parent_id: Optional[str],
    quote_post_id: Optional[str],
    quote_text: Optional[str],
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """The parent, the quoted post and the quote's words a post is written
    with: the parent must be a top-level post of the chat, the quoted post
    one of the new post's own place. Words that are not in the quoted post,
    as ``contracts.quoted_words`` compares them, quote it whole instead
    (None), so nobody's words are put in another's mouth."""
    parent = None
    if parent_id is not None:
        parent = await _pointed_at(cur, thread_id, parent_id)
        if parent is None:
            raise PostRefused("parent_not_found")
        if parent["parent_id"] is not None:
            raise PostRefused("comment_on_comment")
    here = parent["post_id"] if parent else None
    if quote_post_id is None:
        return here, None, None
    quoted = await _pointed_at(cur, thread_id, quote_post_id)
    if quoted is None:
        raise PostRefused("quote_not_found")
    if quoted["parent_id"] != here and quoted["post_id"] != here:
        raise PostRefused("quote_elsewhere")
    words = (quote_text or "").strip()
    if not (len(words) <= QUOTE_MAX and words_in(words, quoted["text"])):
        words = None
    return here, quoted["post_id"], words


async def _hold_uploads(cur, user_id: str, ids: list[str]) -> bool:
    """Whether every upload ``ids`` names is ``user_id``'s, ready, with its
    bytes, and used by no message yet; each held until the post commits.
    Locked in id order, so two posts naming the same uploads queue rather
    than deadlock; the sweep's claims skip a locked row, and a discard
    waits on it and then finds no row to end."""
    await cur.execute(
        """
        SELECT attachment_id FROM chat_attachments
         WHERE attachment_id = ANY(%(ids)s::uuid[]) AND user_id = %(user)s
           AND state = 'ready' AND sent_at IS NULL
           AND (object_key IS NOT NULL OR content IS NOT NULL)
         ORDER BY attachment_id
           FOR UPDATE
        """,
        {"ids": ids, "user": user_id},
    )
    return len(await cur.fetchall()) == len(ids)


async def _take_uploads(cur, post_id: str, ids: list[str], first: int = 0) -> None:
    """The held uploads ``ids`` as the post's files, in that order from the
    ordinal ``first``, their bytes moved across in Postgres; their
    attachment rows go, so nothing that reads uploads reaches them again.
    The store objects stay where they are: the files name them now."""
    await cur.execute(
        """
        INSERT INTO thread_post_files (file_id, post_id, thread_id, user_id, ordinal, name,
                                       mime_type, size, object_key, content)
        SELECT a.attachment_id, p.post_id, p.thread_id, a.user_id, %(first)s + o.n - 1, a.name,
               a.mime_type, a.size, a.object_key,
               CASE WHEN a.object_key IS NULL THEN a.content END
          FROM unnest(%(ids)s::uuid[]) WITH ORDINALITY AS o(id, n)
          JOIN chat_attachments a ON a.attachment_id = o.id
          JOIN thread_posts p ON p.post_id = %(post)s
        """,
        {"post": post_id, "ids": ids, "first": first},
    )
    await cur.execute(
        "DELETE FROM chat_attachments WHERE attachment_id = ANY(%(ids)s::uuid[])", {"ids": ids}
    )


async def _fits_held(cur, user_id: str, files: Sequence[NewFile], max_held: int) -> bool:
    """Whether the bytes of ``files`` Postgres is to hold fit beside the
    writer's others, under the lock an upload's start takes for the same
    sum, held until the post commits."""
    adding = sum(f.size for f in files if f.content is not None)
    if not adding:
        return True
    await lock_user(cur, user_id)
    return await held_bytes(cur, user_id) + adding <= max_held


async def _put_files(cur, post_id: str, user_id: str, files: Sequence[NewFile]) -> None:
    for n, f in enumerate(files):
        await cur.execute(
            """
            INSERT INTO thread_post_files (file_id, post_id, thread_id, user_id, ordinal, name,
                                           mime_type, size, object_key, content, source_path,
                                           workspace_path)
            SELECT %s, p.post_id, p.thread_id, %s, %s, %s, %s, %s, %s, %s, %s, %s
              FROM thread_posts p WHERE p.post_id = %s
            """,
            (
                f.file_id, user_id, n, f.name, f.mime_type, f.size,
                f.object_key, f.content, f.source_path, f.workspace_path, post_id,
            ),
        )


@dataclass(frozen=True)
class SpotIn:
    """The place in a file a new message opens a spot on."""

    file_id: str
    anchor: dict[str, Any]


async def _check_spot(cur, thread_id: str, spot: SpotIn, own_files: Sequence[str]) -> None:
    """Refuse a spot on a file of no post of the chat nor one of the new
    message's own, or with an anchor past ``ANCHOR_MAX_BYTES`` as Postgres
    writes it out, the measure migration 179's check takes."""
    if spot.file_id not in own_files:
        await cur.execute(
            "SELECT 1 FROM thread_post_files f JOIN thread_posts p ON p.post_id = f.post_id"
            " WHERE f.file_id = %s AND p.thread_id = %s",
            (spot.file_id, thread_id),
        )
        if await cur.fetchone() is None:
            raise PostRefused("spot_file_not_found")
    await cur.execute("SELECT octet_length(%s::jsonb::text) AS n", (SafeJson(spot.anchor),))
    if int((await cur.fetchone())["n"]) > ANCHOR_MAX_BYTES:
        raise PostRefused("anchor_too_large")


@dataclass(frozen=True)
class Member:
    """A member writing a post; with ``calls`` it calls those bots
    (normalized ids, distinct, in the post's order), each of theirs or one
    of ``others``, and with ``join`` puts each of theirs in this chat when
    no seat covers it."""

    user_id: str
    calls: tuple[str, ...] = ()
    join: bool = False
    #: Others' bots the member may call, their owners letting them, as read
    #: before the transaction (``services.bots.calling``).
    others: frozenset[str] = frozenset()
    #: For a call to another workspace's bot, the access revision of each
    #: workspace its verdict was read at (the bot's and the chat's), held
    #: to the commit (:func:`_hold_revisions`).
    revisions: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class Reach:
    """The writer's place in the shared workspace's organization, read
    before the transaction: its holder, and the writer's organization and
    teams (``shared_workspaces.lock_reach``). A bot's is its owner's, and a
    workspace bot's its caller's (``user_id``)."""

    holder_id: str
    org_id: str
    team_ids: tuple[str, ...] = ()
    #: Whose reach it is when not the post's writer's: a workspace bot's
    #: caller, for whom the bot posts.
    user_id: Optional[str] = None
    #: For a workspace bot's post in another workspace's chat, the access
    #: revision of each workspace it was let in at (the bot's and the
    #: chat's), held to the commit (:func:`_hold_revisions`).
    revisions: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class NewPost:
    thread_id: str
    workspace_id: str
    #: Who writes it: a member, or a bot of its owner's.
    author: Union[Member, GroupBot]
    reach: Reach
    text: str
    request_key: Optional[str] = None
    parent_id: Optional[str] = None
    quote_post_id: Optional[str] = None
    quote_text: Optional[str] = None
    #: Uploads of the writer's (normalized ids), taken over after ``new_files``.
    attachment_ids: tuple[str, ...] = ()
    #: Files the server stored for it, whose bytes in Postgres must fit
    #: ``max_held_bytes`` beside the writer's others.
    new_files: tuple[NewFile, ...] = ()
    max_held_bytes: Optional[int] = None
    spot: Optional[SpotIn] = None

    @property
    def user_id(self) -> str:
        """Whose post it is: the member's, or the bot's owner's."""
        return self.author.user_id if isinstance(self.author, Member) else self.author.owner_id


async def write_post(post: NewPost) -> Written:
    """Write a post in a group chat of ``post.workspace_id``, in one
    transaction that raises :class:`PostRefused` and rolls back, so a post
    refused moves nothing, the chat's place in its list included.

    Locks in the order every writer of these rows takes them (``bot_seats``):
    the workspaces it may write a seat or a bot's conversation in
    (:func:`_hold_homes`), the writer's reach of the shared workspace,
    refused as ``thread`` (a bot's owner's as ``seat``, the seat counting
    only while the owner reaches it), then the chat's row, then each bot and its seat, the bots
    in id order, so two posts calling the same bots queue rather than
    deadlock. A ``request_key`` already used in the chat by the writer
    returns that post, written by nothing and checked for nothing more. A
    member's post that calls bots (:func:`_hold_called`) is refused whole
    when any one is, and writes a job delivering it to each bot, in a
    workspace bot's case to its conversation for this chat, made here by the
    first call; a bot's
    post must be under a seat that covers the chat, or for a workspace bot
    under its caller's reach (``Reach.user_id``, :func:`_hold_home`), under
    its name and handle as they are now. What it points at is checked under the chat's lock
    (:func:`_place_and_quote`, :func:`_check_spot`), and uploads are taken
    over all or none (:func:`_hold_uploads`)."""
    text = strip_pg_nul_str(post.text) or ""
    text = text if text.strip() else ""
    bot = post.author if isinstance(post.author, GroupBot) else None
    calls = post.author.calls if isinstance(post.author, Member) else ()
    kind = "bot" if bot else "member"
    user_id = post.user_id
    async with pool.get_db_connection() as conn, conn.transaction():
        if isinstance(post.author, Member) and (post.author.join or calls):
            await _hold_homes(conn, post.author, post.workspace_id)
        reach = post.reach
        if not await lock_reach(
            conn, reach.holder_id, reach.user_id or user_id, reach.org_id, reach.team_ids
        ):
            raise PostRefused("seat" if bot else "thread")
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE conversation_threads t SET updated_at = NOW()
                  FROM workspaces w
                 WHERE t.conversation_thread_id = %(thread)s
                   AND w.workspace_id = t.workspace_id AND w.status <> 'deleted'
                   AND t.workspace_id = %(workspace)s AND {group_chat("t")}
                """,
                {"thread": post.thread_id, "workspace": post.workspace_id},
            )
            if cur.rowcount == 0:
                raise PostRefused("thread")
            if post.request_key is not None and (
                first := await _one(
                    cur, _BY_KEY_SQL, (post.thread_id, user_id, kind, post.request_key)
                )
            ):
                return Written(first, created=False)
            if not (text or post.attachment_ids or post.new_files):
                raise PostRefused("empty")
            named = None
            homes: dict[str, str] = {}
            if bot is not None:
                named = await (
                    _hold_shared(
                        cur, bot.bot_id, bot.owner_id, post.workspace_id, reach,
                        reach.user_id or user_id,
                    )
                    if bot.shared
                    else _hold_seat(
                        cur, bot.bot_id, post.workspace_id, post.thread_id, bot.owner_id
                    )
                )
                if named is None:
                    raise PostRefused("seat")
            else:
                for called in sorted(calls):
                    home = await _hold_called(
                        cur, post.author, called, post.workspace_id, post.thread_id, reach
                    )
                    if home is not None:
                        homes[called] = home
            parent, quoted, words = await _place_and_quote(
                cur, post.thread_id, post.parent_id, post.quote_post_id, post.quote_text
            )
            if post.spot is not None:
                await _check_spot(
                    cur, post.thread_id, post.spot, [f.file_id for f in post.new_files]
                )
            uploads = list(post.attachment_ids)
            if uploads and not await _hold_uploads(cur, user_id, uploads):
                raise PostRefused("attachment_unavailable")
            if post.max_held_bytes is not None and not await _fits_held(
                cur, user_id, post.new_files, post.max_held_bytes
            ):
                raise PostRefused("held_bytes")
            await cur.execute(
                """
                INSERT INTO thread_posts (thread_id, number, author_kind, user_id, bot_id,
                                          bot_name, bot_handle, to_bot_id, answers_post_id,
                                          text, request_key, parent_post_id, quote_post_id,
                                          quote_text, file_id, anchor)
                VALUES (%(thread)s,
                        (SELECT COALESCE(max(n.number), 0) + 1 FROM thread_posts n
                          WHERE n.thread_id = %(thread)s),
                        %(kind)s, %(user)s, %(bot)s, %(name)s, %(handle)s,
                        %(to_bot)s, %(answers)s, %(text)s, %(key)s, %(parent)s, %(quoted)s,
                        %(words)s, %(file)s, %(anchor)s)
                RETURNING post_id::text
                """,
                {
                    "thread": post.thread_id,
                    "kind": kind,
                    "user": user_id,
                    "bot": bot.bot_id if bot else None,
                    "name": named["name"] if named else None,
                    "handle": named["handle"] if named else None,
                    # The first bot called, which the build before
                    # migration 189 reads, for one release.
                    "to_bot": calls[0] if calls else None,
                    "answers": bot.answers if bot else None,
                    "text": text,
                    "key": post.request_key,
                    "parent": parent,
                    "quoted": quoted,
                    "words": words,
                    # Its file may be one of the post's own, written below:
                    # the key is checked at commit.
                    "file": post.spot.file_id if post.spot else None,
                    "anchor": SafeJson(post.spot.anchor) if post.spot else None,
                },
            )
            post_id = (await cur.fetchone())["post_id"]
            if calls:
                # The first row may be there already, from 189's trigger.
                await cur.execute(
                    """
                    INSERT INTO thread_post_calls (post_id, bot_id, thread_id, ordinal)
                    SELECT %(post)s, o.bot_id, %(thread)s, o.n - 1
                      FROM unnest(%(bots)s::uuid[]) WITH ORDINALITY AS o(bot_id, n)
                    ON CONFLICT DO NOTHING
                    """,
                    {"post": post_id, "thread": post.thread_id, "bots": list(calls)},
                )
            if post.new_files:
                await _put_files(cur, post_id, user_id, post.new_files)
            if uploads:
                await _take_uploads(cur, post_id, uploads, first=len(post.new_files))
            row = await _one(cur, "p.post_id = %s", (post_id,))
            assert row is not None
            if bot is None:
                await see_post(cur, post.thread_id, user_id, post_id)
            # By workspace, whose thread numbering a new conversation locks, so
            # two posts calling the same bots queue rather than deadlock.
            for called in sorted(homes, key=lambda b: (homes[b], b)):
                await chat_conversation(conn, called, post.thread_id)
            for called in calls:
                if not await _enqueue_mention(
                    cur, post_id=post_id, bot_id=called, thread_id=post.thread_id
                ):
                    logger.warning(
                        "[thread_posts] bot %s has no conversation; post %s does not reach it",
                        called, post_id,
                    )
            return Written(row, created=True)
