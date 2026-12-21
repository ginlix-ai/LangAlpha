"""The bots at work in a group chat: each call a member's post made that its
bot has yet to finish with, read from what delivers and runs it. A post
calling several bots makes one call per bot (``thread_post_calls``).

A call is open from its post's commit, which writes its ``bot_mention`` job,
until the turn it opened or joined ends: while a job of it waits for the
bot's conversation, while that turn runs, waits on the bot's owner or on its
resume after a restart, and
while the turn's fallback has yet to post its closing words. A turn that
failed or was stopped leaves nothing open, so no reader waits on it, and
neither does a call its turn was refused for, or a restart cut for good
(``refusal``, migration 191), which only its caller reads
(:func:`refused_calls`).
"""

from __future__ import annotations

from typing import Any

from psycopg.rows import dict_row

from src.server.contracts.status import RESTART_INTERRUPTED_META
from src.server.database import pool
from src.server.database.bots import WORKSPACE_BOT
from src.server.database.conversation._sql import calls_conversation_of
from src.server.database.runs.hook_jobs import (
    BOT_RUN_META,
    MENTION_FALLBACK_HOOK,
    MENTION_RUN_META,
)
from src.server.database.runs.restart_resume import resume_due_sql
from src.server.database.thread_posts import MENTION_HOOK, home_workspace_sql, in_place_sql
from src.server.utils.pg_sanitize import SafeJson, normalize_uuid

#: The newest calls looked at, and how far back: a call this old is over, or
#: waits on its owner in the bot's own chat, where they answer it.
_CALLS = 50
_WITHIN = "1 day"


async def open_calls(thread_id: str) -> list[dict[str, Any]]:
    """Each open call of the chat, one per post and bot, oldest first (a
    post's in its order), with the bot it calls as
    ``models.thread_post.called_bot`` reads one, ``answered_in`` (the
    message whose comments it is answered in, none for the chat itself) and
    ``waits``: whether the bot's conversation for the chat waits on its
    owner. A job
    queued before migration 189 is keyed by the post alone."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH calls AS (
                SELECT p.post_id, p.post_seq, k.bot_id, k.ordinal, k.run_id, p.created_at,
                       COALESCE(p.parent_post_id,
                                CASE WHEN p.anchor IS NOT NULL THEN p.post_id END) AS answered_in
                  FROM thread_posts p
                  JOIN thread_post_calls k ON k.post_id = p.post_id
                 WHERE p.thread_id = %(thread)s
                   AND p.created_at > NOW() - %(within)s::interval
                   AND k.refusal IS NULL
                 ORDER BY p.created_at DESC, k.ordinal
                 LIMIT %(limit)s
            )
            SELECT c.post_id::text AS post_id, c.answered_in::text AS answered_in, c.created_at,
                   b.bot_id::text AS bot_id, b.name, b.handle, b.user_id::text AS owner_id,
                   u.name AS owner_name, b.settings->'avatar' AS look,
                   hw.workspace_id::text AS home_workspace_id, hw.name AS home_workspace_name,
                   COALESCE(last.status = 'interrupted', FALSE) AS waits
              FROM calls c
              JOIN bots b ON b.bot_id = c.bot_id
              LEFT JOIN users u ON u.user_id = b.user_id
              {home_workspace_sql("b", "hw", chat="%(thread)s::uuid")}
              JOIN conversation_threads t ON {calls_conversation_of("b.bot_id", "%(thread)s::uuid")}
              LEFT JOIN LATERAL (
                  SELECT r.run_seq, r.status FROM conversation_responses r
                   WHERE r.conversation_thread_id = t.conversation_thread_id
                   ORDER BY r.run_seq DESC LIMIT 1
              ) last ON TRUE
             WHERE EXISTS (
                SELECT 1
                  FROM hook_outbox o
                  LEFT JOIN conversation_responses r
                         ON r.conversation_response_id = COALESCE(
                                c.run_id::text,
                                o.payload->>'dispatched_run_id', o.payload->>'steered_run_id')::uuid
                 WHERE o.idempotency_key IN (
                           %(hook)s || ':' || c.post_id || ':' || c.bot_id,
                           %(hook)s || ':' || c.post_id || ':' || c.bot_id || ':again',
                           %(hook)s || ':' || c.post_id, %(hook)s || ':' || c.post_id || ':again')
                   AND o.payload->>'bot_id' = c.bot_id::text
                   AND (
                       o.status IN ('pending', 'claimed')
                       OR r.status = 'in_progress'
                       OR {resume_due_sql("r")}
                       -- Paused on its owner, or a later run took the pause up.
                       OR (r.status = 'interrupted' AND last.status IN ('in_progress', 'interrupted')
                           AND NOT EXISTS (
                               SELECT 1 FROM conversation_responses e
                                WHERE e.conversation_thread_id = r.conversation_thread_id
                                  AND e.run_seq > r.run_seq
                                  AND e.status NOT IN ('in_progress', 'interrupted')))
                       OR EXISTS (
                           SELECT 1 FROM hook_outbox f
                            WHERE f.idempotency_key =
                                      r.conversation_response_id || ':' || %(fallback)s
                              AND f.status IN ('pending', 'claimed'))
                   ))
             ORDER BY c.post_seq, c.ordinal
            """,
            {
                "thread": thread_id,
                "within": _WITHIN,
                "limit": _CALLS,
                "hook": MENTION_HOOK,
                "fallback": MENTION_FALLBACK_HOOK,
            },
        )
        return [dict(r) for r in await cur.fetchall()]


async def refuse(post_id: str, bot_id: str, refusal: dict[str, str]) -> bool:
    """Close the call of ``post_id`` to ``bot_id`` as refused, for ``refusal``
    (``type`` and ``message``); whether a call was there to close."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "UPDATE thread_post_calls SET refusal = %s WHERE post_id = %s AND bot_id = %s",
            (SafeJson(refusal), post_id, bot_id),
        )
        return cur.rowcount > 0


#: What the caller of a call reads when a restart cut its turn and nothing
#: will finish it.
_CUT = {
    "type": "interrupted",
    "message": "The bot was interrupted before it could finish. Call it again.",
}


async def close_cut_calls(run_id: str) -> int:
    """Close as refused each call to a workspace bot that ``run_id``, a run a
    restart stopped, took and left unanswered, for a resume that will not
    come; how many. A run that continued it has taken them over, and an
    answer, as the calls feed reads one, or an earlier refusal stands. The
    call that opened the run may not be marked with it yet, so its stamp
    names it."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            f"""
            UPDATE thread_post_calls k SET refusal = %(refusal)s
              FROM conversation_responses r, bots b, thread_posts c
             WHERE r.conversation_response_id = %(run)s
               AND r.metadata->>'{RESTART_INTERRUPTED_META}' = 'true'
               AND b.bot_id = k.bot_id AND {WORKSPACE_BOT} AND c.post_id = k.post_id
               AND (k.run_id = r.conversation_response_id
                    OR (k.run_id IS NULL
                        AND k.bot_id::text = r.metadata->>'{BOT_RUN_META}'
                        AND k.post_id::text = r.metadata->'{MENTION_RUN_META}'->>'post_id'))
               AND k.refusal IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM thread_posts a
                    WHERE a.thread_id = c.thread_id AND a.bot_id = k.bot_id
                      AND a.post_seq > c.post_seq
                      AND (a.answers_post_id = c.post_id
                           OR (a.answers_post_id::text
                                   = r.metadata->'{MENTION_RUN_META}'->>'post_id'
                               AND {in_place_sql("a", "c")})))
            """,
            {"run": run_id, "refusal": SafeJson(_CUT)},
        )
        return cur.rowcount


async def refused_calls(thread_id: str, caller: str) -> list[dict[str, Any]]:
    """The calls of ``caller``'s posts in the chat their turn was refused for,
    within the window :func:`open_calls` reads, oldest first, each as an open
    call reads with its ``refusal``."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT p.post_id::text AS post_id, p.created_at, k.refusal,
                   COALESCE(p.parent_post_id,
                            CASE WHEN p.anchor IS NOT NULL THEN p.post_id END)::text
                       AS answered_in,
                   b.bot_id::text AS bot_id, b.name, b.handle, b.user_id::text AS owner_id,
                   u.name AS owner_name, b.settings->'avatar' AS look,
                   hw.workspace_id::text AS home_workspace_id, hw.name AS home_workspace_name
              FROM thread_posts p
              JOIN thread_post_calls k ON k.post_id = p.post_id
              JOIN bots b ON b.bot_id = k.bot_id
              LEFT JOIN users u ON u.user_id = b.user_id
              {home_workspace_sql("b", "hw")}
             WHERE p.thread_id = %(thread)s AND p.author_kind = 'member'
               AND p.user_id = %(caller)s AND k.refusal IS NOT NULL
               AND p.created_at > NOW() - %(within)s::interval
             ORDER BY p.post_seq, k.ordinal
             LIMIT %(limit)s
            """,
            {"thread": thread_id, "caller": caller, "within": _WITHIN, "limit": _CALLS},
        )
        return [dict(r) for r in await cur.fetchall()]
