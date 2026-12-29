"""The runs a turn of a bot's conversation goes back to
(``services.bots.teammate_turns``)."""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence

from psycopg.rows import dict_row

from src.server.database import pool

#: On a run's metadata: the member, not the bot's owner, whose call led to it.
TEAMMATE_RUN_META = "teammate"


async def metadata_behind(
    thread_id: str,
    *,
    task_ids: Sequence[str] = (),
    command_id: Optional[str] = None,
    turn_index: Optional[int] = None,
) -> list[Mapping[str, Any]]:
    """The metadata of the thread's runs that ran one of the tasks, each of
    which left its words in it, or that last answered the turn; and what a
    command keeps of the run that launched it, which an edit may have deleted."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT r.metadata FROM conversation_responses r
                WHERE r.conversation_thread_id = %(thread)s
                  AND r.conversation_response_id IN (
                    (SELECT parent_run_id FROM subagent_runs
                     WHERE thread_id = %(thread)s AND task_id = ANY(%(tasks)s))
                    UNION ALL
                    (SELECT conversation_response_id FROM conversation_responses
                     WHERE conversation_thread_id = %(thread)s AND turn_index = %(turn)s
                     ORDER BY run_seq DESC LIMIT 1)
                  )
                UNION ALL
                SELECT jsonb_build_object(%(stamp)s::text, teammate) AS metadata FROM command_runs
                WHERE conversation_thread_id = %(thread)s AND command_id = %(command)s
                """,
                {
                    "thread": thread_id,
                    "tasks": list(task_ids),
                    "command": command_id,
                    "stamp": TEAMMATE_RUN_META,
                    "turn": turn_index,
                },
            )
            return [row["metadata"] or {} for row in await cur.fetchall()]
