"""When a subagent run's capture was archived, which is what lets its Redis
streams go before their full expiry.
"""

from typing import List, NamedTuple

from psycopg.rows import class_row, tuple_row

from src.server.database import pool


class ArchivedRun(NamedTuple):
    """A run whose sources, images and transcript Postgres holds."""

    thread_id: str
    task_id: str
    task_run_id: str


async def mark_captures_archived(
    thread_id: str, task_run_ids: List[str]
) -> List[ArchivedRun]:
    """Stamp ``capture_archived_at`` on the runs whose capture may be retired,
    returning them. The caller has recorded what replay needs of each capture;
    what this adds is that the run settled and its transcript is on a
    checkpoint that names it. One that ended before saving anything points at
    whatever the namespace held, such as an earlier run's. Idempotent."""
    from src.server.utils.checkpoint_helpers import runs_saved_at

    if not task_run_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                """
                SELECT 'task:' || task_id, final_checkpoint_id, task_run_id::text
                FROM subagent_runs
                WHERE task_run_id = ANY(%s::uuid[])
                  AND thread_id = %s
                  AND status <> 'in_progress'
                  AND final_checkpoint_id IS NOT NULL
                """,
                (task_run_ids, thread_id),
            )
            ended = await cur.fetchall()
    # With no app connection held: the checkpointer draws on a pool of its own.
    saved = await runs_saved_at(thread_id, ended)
    if not saved:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=class_row(ArchivedRun)) as cur:
            await cur.execute(
                """
                UPDATE subagent_runs
                SET capture_archived_at = COALESCE(capture_archived_at, NOW())
                WHERE task_run_id = ANY(%s::uuid[])
                RETURNING thread_id::text, task_id, task_run_id::text
                """,
                (list(saved),),
            )
            return await cur.fetchall()


async def list_archived_captures(
    task_run_ids: List[str], tasks: List[tuple[str, str]]
) -> List[ArchivedRun]:
    """The archived runs among ``task_run_ids`` and the latest runs of
    ``tasks`` (``(thread_id, task_id)``)."""
    if not task_run_ids and not tasks:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=class_row(ArchivedRun)) as cur:
            await cur.execute(
                """
                WITH candidates AS (
                    SELECT unnest(%s::uuid[]) AS task_run_id
                    UNION
                    SELECT t.latest_run_id
                    FROM unnest(%s::uuid[], %s::text[]) AS k(thread_id, task_id)
                    JOIN subagent_tasks t USING (thread_id, task_id)
                )
                SELECT r.thread_id::text, r.task_id, r.task_run_id::text
                FROM candidates
                JOIN subagent_runs r USING (task_run_id)
                WHERE r.capture_archived_at IS NOT NULL
                """,
                (task_run_ids, [t for t, _ in tasks], [k for _, k in tasks]),
            )
            return await cur.fetchall()
