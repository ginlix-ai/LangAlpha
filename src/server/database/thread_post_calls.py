"""The bots at work in a group chat: each call a member's post made that its
bot has yet to finish with, read from what delivers and runs it.

A call is open from its post's commit, which writes its ``bot_mention`` job,
until the turn it opened or joined ends: while a job of it waits for the
bot's conversation, while that turn runs or waits on the bot's owner, and
while the turn's fallback has yet to post its closing words. A turn that
failed or was stopped leaves nothing open, so no reader waits on it.
"""

from __future__ import annotations

from typing import Any

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.conversation._sql import conversation_of
from src.server.database.runs.hook_jobs import MENTION_FALLBACK_HOOK
from src.server.database.thread_posts import MENTION_HOOK
from src.server.utils.pg_sanitize import normalize_uuid

#: The newest calls looked at, and how far back: a call this old is over, or
#: waits on its owner in the bot's own chat, where they answer it.
_CALLS = 50
_WITHIN = "1 day"


async def open_calls(thread_id: str) -> list[dict[str, Any]]:
    """Each open call of the chat, oldest first, with the bot it calls,
    ``answered_in`` (the message whose comments it is answered in, none for
    the chat itself) and ``waits``: whether the bot's conversation waits on
    its owner."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH calls AS (
                SELECT p.post_id, p.post_seq, p.to_bot_id, p.created_at,
                       COALESCE(p.parent_post_id,
                                CASE WHEN p.anchor IS NOT NULL THEN p.post_id END) AS answered_in
                  FROM thread_posts p
                 WHERE p.thread_id = %(thread)s AND p.to_bot_id IS NOT NULL
                   AND p.created_at > NOW() - %(within)s::interval
                 ORDER BY p.created_at DESC
                 LIMIT %(limit)s
            )
            SELECT c.post_id::text AS post_id, c.answered_in::text AS answered_in, c.created_at,
                   b.bot_id::text AS to_bot_id, b.name AS to_bot_name, b.handle AS to_bot_handle,
                   b.user_id::text AS to_bot_owner_id, u.name AS to_bot_owner_name,
                   b.settings->'avatar' AS to_bot_look,
                   COALESCE(last.status = 'interrupted', FALSE) AS waits
              FROM calls c
              JOIN bots b ON b.bot_id = c.to_bot_id
              LEFT JOIN users u ON u.user_id = b.user_id
              JOIN conversation_threads t ON {conversation_of("b.bot_id")}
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
                                o.payload->>'dispatched_run_id', o.payload->>'steered_run_id')::uuid
                 WHERE o.idempotency_key IN (
                           %(hook)s || ':' || c.post_id, %(hook)s || ':' || c.post_id || ':again')
                   AND (
                       o.status IN ('pending', 'claimed')
                       OR r.status = 'in_progress'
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
             ORDER BY c.post_seq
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
