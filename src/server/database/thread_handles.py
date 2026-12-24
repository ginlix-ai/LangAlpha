"""Storage for thread handles (``thread_handles``); migration 173 has the
shape.

A handle is unique for the person it was drawn for, and a thread holds at
most one current handle. Every write to a thread's handles takes the
thread's advisory lock first, so a placeholder drawn on one worker and the
words the title call writes on another settle in one order: whichever comes
second sees the first. ``services/thread_handles.py`` holds the rules; this
module only reads and writes rows.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime
from typing import Any, Optional

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.conversation import _sql
from src.server.database.conversation.thread_reach import reaches_sql
from src.server.database.sql_fences import advisory_key
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)

#: How many handles a write draws before it gives up on crowded words.
MAX_DRAWS = 12


def _ids(thread_ids: Iterable[object]) -> list[str]:
    return sorted({i for i in (normalize_uuid(t) for t in thread_ids) if i})


async def current_handles(thread_ids: Iterable[object]) -> dict[str, str]:
    """The current handle of each thread in ``thread_ids`` that has one."""
    ids = _ids(thread_ids)
    if not ids:
        return {}
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT thread_id::text, handle FROM thread_handles
                WHERE thread_id = ANY(%s::uuid[]) AND is_current
                """,
                (ids,),
            )
            return {row[0]: row[1] for row in await cur.fetchall()}


def _seen(named: str) -> str:
    """The threads ``named`` picks that ``%(caller)s`` may see: in a live
    workspace of their own, or in one of ``%(shared)s`` (the shared
    workspaces they reach) where the thread rule lets them
    (``reaches_sql``)."""
    return f"""
                FROM conversation_threads t
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                {_sql.current_handle_join("cur")}
                {named}
                  AND {_sql.not_side_chat()}
                  AND w.status <> 'deleted'
                  AND (w.user_id = %(caller)s
                       OR (t.workspace_id = ANY(%(shared)s::uuid[])
                           AND {reaches_sql("t", "%(caller)s")}))
    """


_BY_HANDLE = "JOIN thread_handles th ON th.thread_id = t.conversation_thread_id WHERE th.handle"


async def visible(
    caller: str,
    *,
    shared_workspace_ids: Sequence[str],
    handle: Optional[str] = None,
    thread_id: Optional[str] = None,
) -> list[dict[str, Any]]:
    """The threads ``handle`` (lower case; current or superseded) or
    ``thread_id`` names that ``caller`` may see (:func:`_seen`). The
    caller's own handle first, at most two rows: one is an answer, two an
    ambiguity."""
    params: dict[str, Any] = {
        "caller": caller,
        "shared": list(shared_workspace_ids),
        "handle": handle,
        "thread": normalize_uuid(thread_id) if thread_id else None,
    }
    if handle is not None:
        named = f"{_BY_HANDLE} = %(handle)s"
        own = "th.user_id = %(caller)s"
    elif params["thread"] is not None:
        named = "WHERE t.conversation_thread_id = %(thread)s"
        own = "TRUE"
    else:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT t.conversation_thread_id::text AS thread_id,
                       t.workspace_id::text AS workspace_id, t.title,
                       cur.handle, {own} AS own
                {_seen(named)}
                ORDER BY own DESC, t.conversation_thread_id
                LIMIT 2
                """,
                params,
            )
            return list(await cur.fetchall())


async def holders(
    caller: str, *, shared_workspace_ids: Sequence[str], handles: Sequence[str]
) -> dict[str, list[dict[str, Any]]]:
    """For each of ``handles`` (lower case) that names a thread ``caller``
    may see, those threads as :func:`visible` orders one handle's: the
    caller's own first. One read for a listing's handles."""
    if not handles:
        return {}
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT th.handle AS named, t.conversation_thread_id::text AS thread_id,
                       th.user_id = %(caller)s AS own
                {_seen(f"{_BY_HANDLE} = ANY(%(handles)s)")}
                ORDER BY own DESC, t.conversation_thread_id
                """,
                {"caller": caller, "shared": list(shared_workspace_ids), "handles": list(handles)},
            )
            held: dict[str, list[dict[str, Any]]] = {}
            for row in await cur.fetchall():
                held.setdefault(row["named"], []).append(row)
            return held


async def held_by(handle: str, thread_id: str) -> bool:
    """Whether ``handle`` (lower case) is or was the thread's."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT 1 FROM thread_handles WHERE thread_id = %s AND handle = %s LIMIT 1",
            (thread_id, handle),
        )
        return await cur.fetchone() is not None


async def unhandled(thread_ids: Iterable[object]) -> list[dict[str, Any]]:
    """Those of ``thread_ids`` in live workspaces with no current handle,
    with what decides the words they get: the title, the first message (as
    much as its stamp reads) and the title of the fork they came from."""
    ids = _ids(thread_ids)
    if not ids:
        return []
    from src.server.utils.thread_stamp import SCANNED_CHARS

    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT t.conversation_thread_id::text AS thread_id, t.title,
                       t.metadata->'fork'->>'title' AS fork_title,
                       fq.content AS first_query
                FROM conversation_threads t
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                LEFT JOIN LATERAL (
                    SELECT left(q.content, %(scanned)s) AS content
                    FROM conversation_queries q
                    WHERE q.conversation_thread_id = t.conversation_thread_id
                    ORDER BY q.turn_index ASC LIMIT 1
                ) fq ON TRUE
                WHERE t.conversation_thread_id = ANY(%(ids)s::uuid[])
                  AND w.status <> 'deleted'
                  AND {_sql.not_side_chat()}
                  AND NOT EXISTS (
                      SELECT 1 FROM thread_handles th
                      WHERE th.thread_id = t.conversation_thread_id AND th.is_current)
                """,
                {"ids": ids, "scanned": SCANNED_CHARS},
            )
            return list(await cur.fetchall())


class _Crowded(Exception):
    """Every draw of a write was another thread's handle."""


async def write(
    thread_id: object,
    words: Optional[str],
    draw: Callable[[Optional[str], int], str],
    *,
    replace_placeholder: bool = False,
    born: Optional[datetime] = None,
    conn: Any = None,
) -> Optional[str]:
    """Give the thread a handle from ``words`` and return its current handle
    after, or None when it has none.

    ``words`` None draws a placeholder. ``draw(words, n)`` makes the
    ``n``-th candidate; one taken by another of the person's threads (the
    thread's starter) is drawn again, up to ``MAX_DRAWS``. A thread that has
    a handle keeps it, except that ``replace_placeholder`` lets words replace
    a placeholder once, which stays resolving. ``born`` binds the write to
    the thread made at that time, so a write started for a thread since
    deleted never lands on a later one made under its id. A thread that is
    gone, or whose every draw was taken, is left as it was. ``conn`` writes
    inside its caller's transaction, as a savepoint, such as the one that
    makes the thread.
    """
    tid = normalize_uuid(thread_id)
    if not tid:
        return None
    async with pool.get_db_connection(conn) as owned, owned.transaction():
        async with owned.cursor() as cur:
            await cur.execute(
                "SELECT pg_advisory_xact_lock(%s)", (advisory_key("THREAD_HANDLE", tid),)
            )
            # A key-share lock holds the thread's row until commit, so a
            # delete waits rather than leave a handle naming no thread. The
            # starter is ``created_by`` while their account exists, locked
            # likewise for the insert's foreign key, else the workspace's
            # owner (a shared workspace's holder), whom the thread's lock
            # keeps: ``created_by`` has no foreign key and outlives the
            # account. A handle resolves for whoever may see the thread.
            await cur.execute(
                f"""
                SELECT COALESCE(
                           (SELECT p.user_id FROM users p
                            WHERE p.user_id = t.created_by FOR KEY SHARE),
                           w.user_id),
                       cur.handle, cur.placeholder
                FROM conversation_threads t
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                {_sql.current_handle_join("cur")}
                WHERE t.conversation_thread_id = %s
                  AND (%s::timestamptz IS NULL OR t.created_at = %s)
                FOR KEY SHARE OF t
                """,
                (tid, born, born),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            starter, held, placeholder = row
            if held is None:
                return await _insert(cur, tid, starter, words, draw)
            if placeholder and replace_placeholder and words is not None:
                return await _supersede(owned, cur, tid, starter, words, draw, held)
            return held


async def _insert(
    cur: Any,
    thread_id: str,
    starter: str,
    words: Optional[str],
    draw: Callable[[Optional[str], int], str],
) -> Optional[str]:
    """A first handle for the thread, for its ``starter``: a draw taken is
    drawn again, up to ``MAX_DRAWS``. With no handle to undo, a crowded
    thread needs no savepoint; it is left with none."""
    for attempt in range(MAX_DRAWS):
        await cur.execute(
            """
            INSERT INTO thread_handles (user_id, handle, thread_id, placeholder)
            VALUES (%s, %s, %s::uuid, %s)
            ON CONFLICT DO NOTHING
            RETURNING handle
            """,
            (starter, draw(words, attempt), thread_id, words is None),
        )
        if (given := await cur.fetchone()) is not None:
            return given[0]
    logger.warning("[thread_handles] every handle drawn for thread %s was taken", thread_id)
    return None


async def _supersede(
    conn: Any,
    cur: Any,
    thread_id: str,
    starter: str,
    words: str,
    draw: Callable[[Optional[str], int], str],
    held: str,
) -> str:
    """Words in place of the placeholder ``held``, which stays resolving.
    A savepoint, so a crowded draw undoes the supersede and the placeholder
    stays the thread's handle."""
    try:
        async with conn.transaction():
            await cur.execute(
                "UPDATE thread_handles SET is_current = FALSE WHERE thread_id = %s AND is_current",
                (thread_id,),
            )
            given = await _insert(cur, thread_id, starter, words, draw)
            if given is None:
                raise _Crowded()
            return given
    except _Crowded:
        return held
