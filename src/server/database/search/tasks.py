"""Filling ``thread_search_tasks``: each background task's latest report.

A task's row is written from its newest completed run that a turn of the
thread launched, once that turn has settled: a run that failed or was stopped
reported nothing, so the report before it stands, and a run with no turn
behind it (a workflow's own step, a task a fork carried) is found in the
workflow's result or in the thread that ran it. The write checks that in the
statement itself, and replaces a row only with one read from the same or a
newer run no earlier than it was, so two writers racing across workers (the
turn's end, the task's own, the sweep) never land the older report over the
newer. A row goes with its run: an edit or a regenerate deletes the turns it
replaces, and the cascade takes what they launched.

A task is stale when that run has no row, or its row was read from another
run. A report that could not be read is left stale, for the sweep to try
again while the run is recent and at each walk after.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from psycopg.rows import class_row

from src.server.contracts.status import POSTED_NOTHING_META
from src.server.database import pool
from src.server.utils.pg_sanitize import normalize_uuid


def stale_tasks_sql(thread: str) -> str:
    """The query for the tasks of ``thread`` (a placeholder or an outer
    column) whose report is not indexed, each as the run it is read from and
    the turn that launched that run. Its aliases are its own (``task_*``), or
    one would capture the outer column's."""
    return f"""
        SELECT task_last.* FROM (
            SELECT DISTINCT ON (task_run.task_id)
                   task_run.task_id, task_run.task_run_id, task_run.started_at,
                   task_run.finalized_at, task_run.final_checkpoint_id, task_launch.turn_index,
                   task_launch.status = 'completed'
                       AND task_launch.metadata->'{POSTED_NOTHING_META}' = 'true'::jsonb
                       AS drew_nothing
            FROM subagent_runs task_run
            JOIN conversation_responses task_launch
              ON task_launch.conversation_response_id = task_run.parent_run_id
            WHERE task_run.thread_id = {thread} AND task_run.status = 'completed'
              AND task_launch.status <> 'in_progress'
            ORDER BY task_run.task_id, task_run.started_at DESC, task_run.task_run_id DESC
        ) task_last
        LEFT JOIN thread_search_tasks task_row
          ON task_row.conversation_thread_id = {thread} AND task_row.task_id = task_last.task_id
        WHERE task_row.task_run_id IS DISTINCT FROM task_last.task_run_id"""


@dataclass(frozen=True)
class TaskSource:
    task_id: str
    task_run_id: str
    #: Where the run ended in the task's own history.
    checkpoint_id: str | None
    #: Whether the chat draws nothing of the turn that launched it.
    drew_nothing: bool


@dataclass(frozen=True)
class IndexedTask:
    task_run_id: str
    report: str


async def tasks_to_index(thread_id: str) -> tuple[list[TaskSource], datetime | None]:
    """The thread's stale tasks, and the database's time as it read them,
    which the rows read from them are written with (``write_tasks``)."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None:
        return [], None
    async with pool.get_db_connection() as conn:
        read_at = (await (await conn.execute("SELECT clock_timestamp()")).fetchone())[0]
        async with conn.cursor(row_factory=class_row(TaskSource)) as cur:
            await cur.execute(
                f"""
                SELECT r.task_id, r.task_run_id::text AS task_run_id,
                       r.final_checkpoint_id AS checkpoint_id,
                       COALESCE(r.drew_nothing, FALSE) AS drew_nothing
                FROM ({stale_tasks_sql("%(thread_id)s::uuid")}) r
                ORDER BY r.started_at DESC
                """,
                {"thread_id": thread_id},
            )
            return await cur.fetchall(), read_at


async def write_tasks(
    thread_id: str, rows: Sequence[IndexedTask], *, read_at: datetime | None
) -> int:
    """Write each task's row from its run, read at ``read_at``, unless a
    newer run has reported since or the row holds a read as new. Returns the
    rows written."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None or not rows or read_at is None:
        return 0
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                INSERT INTO thread_search_tasks AS s (
                    conversation_thread_id, task_id, task_run_id, turn_index,
                    report, reported_at, run_started_at, read_at
                )
                SELECT %(thread_id)s::uuid, r.task_id, r.task_run_id, r.turn_index,
                       u.report, COALESCE(r.finalized_at, r.started_at), r.started_at,
                       %(read_at)s
                FROM ({stale_tasks_sql("%(thread_id)s::uuid")}) r
                JOIN unnest(%(run_ids)s::uuid[], %(reports)s::text[]) AS u(task_run_id, report)
                  ON u.task_run_id = r.task_run_id
                ON CONFLICT (conversation_thread_id, task_id) DO UPDATE
                SET task_run_id = EXCLUDED.task_run_id,
                    turn_index = EXCLUDED.turn_index,
                    report = EXCLUDED.report,
                    reported_at = EXCLUDED.reported_at,
                    run_started_at = EXCLUDED.run_started_at,
                    read_at = EXCLUDED.read_at
                WHERE (EXCLUDED.run_started_at, EXCLUDED.read_at)
                      >= (s.run_started_at, s.read_at)
                """,
                {
                    "thread_id": thread_id,
                    "read_at": read_at,
                    "run_ids": [row.task_run_id for row in rows],
                    "reports": [row.report for row in rows],
                },
            )
            return cur.rowcount
