"""What a turn's message carried beside its text (files, cards, the model
picked), kept on the job that resumes the turn (``restart_resume``) while it
waits.

The turn's query row keeps the text alone, and the app that holds the rest may
be closed by the time the message runs. The job's row is there for exactly the
runs that need this, and is purged with every settled job.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.runs.hook_jobs import RESTART_RESUME_HOOK
from src.server.utils.pg_sanitize import SafeJson

_KEY = "sent_beside"


async def keep(conn, run_id: str, sent: Mapping[str, Any]) -> None:
    """Keep ``sent`` (the ``RetryRequest`` fields a send carried) for
    ``run_id``, on the transaction that settles it. Merged into the job rather
    than written with it: the stop of a subagent the thread left running may
    have written the job first (``enqueue_for_stopped_tasks``)."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE hook_outbox
            SET payload = payload || jsonb_build_object('{_KEY}', %s::jsonb)
            WHERE idempotency_key = %s
            """,
            (SafeJson(dict(sent)), f"{run_id}:{RESTART_RESUME_HOOK}"),
        )


async def read(run_id: str) -> Optional[dict[str, Any]]:
    """What the message of ``run_id``'s turn carried, from the newest attempt
    of the turn up to that run that kept it; None when none did. An attempt
    that goes on from a wait keeps no copy of its own."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT o.payload->'{_KEY}' AS sent
                FROM conversation_responses r
                JOIN conversation_responses tried
                  ON tried.conversation_thread_id = r.conversation_thread_id
                 AND tried.turn_index = r.turn_index AND tried.run_seq <= r.run_seq
                JOIN hook_outbox o ON o.run_id = tried.conversation_response_id
                 AND o.hook_type = '{RESTART_RESUME_HOOK}' AND o.payload ? '{_KEY}'
                WHERE r.conversation_response_id = %s
                ORDER BY tried.run_seq DESC LIMIT 1
                """,
                (run_id,),
            )
            row = await cur.fetchone()
            return dict(row["sent"]) if row else None
