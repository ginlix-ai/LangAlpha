"""Guarded writes to a thread's model and reasoning settings."""

from dataclasses import dataclass
from typing import Optional

from psycopg.rows import dict_row

from src.server.database import pool


@dataclass(frozen=True)
class Pick:
    """An explicit choice and the value it would replace at admission."""

    value: str
    seen: str | None


@dataclass(frozen=True)
class Tuning:
    llm_model: str | None
    reasoning_effort: str | None
    fast_mode: bool | None


async def remember_picks(
    thread_id: str, *, model: Pick | None, effort: Pick | None, conn=None
) -> Tuning | None:
    """A newer edit wins independently for each field. Return the saved
    settings for the feed when either field changed. Leave updated_at
    alone so a pick never counts as activity in the thread list.
    """
    # A pick equal to what we read can never win a change. Most ordinary
    # sends name the current model, so skip the row lock entirely for them.
    if model and model.value == model.seen:
        model = None
    if effort and effort.value == effort.seen:
        effort = None
    if model is None and effort is None:
        return None
    async with pool.get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                WITH picks AS (
                    SELECT conversation_thread_id,
                           llm_model IS NOT DISTINCT FROM %(seen_model)s
                               AND %(model)s::text IS NOT NULL AS set_model,
                           reasoning_effort IS NOT DISTINCT FROM %(seen_effort)s
                               AND %(effort)s::text IS NOT NULL AS set_effort
                    FROM conversation_threads
                    WHERE conversation_thread_id = %(thread_id)s
                    FOR UPDATE
                )
                UPDATE conversation_threads t
                SET llm_model = CASE WHEN p.set_model THEN %(model)s ELSE t.llm_model END,
                    reasoning_effort = CASE WHEN p.set_effort THEN %(effort)s ELSE t.reasoning_effort END
                FROM picks p
                WHERE t.conversation_thread_id = p.conversation_thread_id
                  AND (p.set_model OR p.set_effort)
                RETURNING t.llm_model, t.reasoning_effort, t.fast_mode
                """,
                {
                    "thread_id": thread_id,
                    "model": model.value if model else None,
                    "seen_model": model.seen if model else None,
                    "effort": effort.value if effort else None,
                    "seen_effort": effort.seen if effort else None,
                },
            )
            row = await cur.fetchone()
            return Tuning(**row) if row else None


async def clear_thread_llm_model(conversation_thread_id: str, llm_model: str) -> bool:
    """Forget the thread's model, only while it is still ``llm_model``.

    Conditional so a model named after the dead one was read is never lost.
    Never a workspace bot's conversation's: its editors chose it, and each
    caller judges it by their own account, so one who cannot run it runs
    their default for that turn and leaves the bot's model to the next.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE conversation_threads t
                SET llm_model = NULL
                WHERE t.conversation_thread_id = %s AND t.llm_model = %s
                  AND NOT (t.bot_role = 'conversation' AND EXISTS (
                      SELECT 1 FROM bots b
                      WHERE b.bot_id = t.bot_id AND b.user_id LIKE 'shared-%%'
                  ))
                """,
                (conversation_thread_id, llm_model),
            )
            return cur.rowcount > 0


async def reassign_thread_llm_models(
    user_id: str, old: str, new: Optional[str], *, conn=None
) -> int:
    """Move the user's threads still on the old default model to the new one.

    Only threads on exactly ``old`` move, so one the user pointed elsewhere
    keeps its model. Returns the number of threads moved; ``updated_at`` is
    left alone.
    """
    async with pool.get_db_connection(conn) as conn, conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE conversation_threads t
                SET llm_model = %(new)s
                FROM workspaces w
                WHERE w.workspace_id = t.workspace_id
                  AND w.user_id = %(user_id)s
                  AND w.status != 'deleted'
                  AND t.llm_model = %(old)s
                """,
                {"user_id": user_id, "old": old, "new": new},
            )
            return cur.rowcount
