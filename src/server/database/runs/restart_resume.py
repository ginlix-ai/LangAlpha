"""Ledger reads and writes for resuming the work a graceful restart stopped
(``services.report_back.restart``)."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional

from psycopg.rows import dict_row

from harness.agent.middleware.background_subagent.task import WORKFLOW_SUBAGENT_TYPE
from harness.agent.wire import RESTART_STOP_ERROR_TYPE
from src.server.contracts.status import (
    NOT_SENT_META,
    PENDING_INPUT_KEY,
    RESTART_INTERRUPTED_META,
    Stopper,
    gives_back,
    is_computer_lost_stop,
    is_restart_interrupted,
    restart_resume_expired,
    resume_open_sql,
    stops_mark,
    waiting_run_sql,
    waits_for_computer_sql,
)
from src.server.database import pool
from src.server.database.runs.hook_jobs import (
    SHARED_ORG_META,
    RESTART_RESUME_HOOK,
    automation_handoff_job,
    restart_held_jobs,
    restart_resume_job,
)
from src.server.database.runs.notification_parking import release_deferred_notifications
from src.server.database.runs.outbox import AWAITS_COMPUTER, enqueue_hooks
from src.server.utils.pg_sanitize import SafeJson
from src.server.database.runs.steers import list_returned_steers, settle_run_steers

#: The ``restart_resume`` payload key set when the user asked for an answer
#: without the computer the turn waits for.
WITHOUT_COMPUTER = "without_computer"


def resume_due_sql(run: str) -> str:
    """Whether the run ``run`` (a ``conversation_responses`` row) was stopped
    by a restart and its resume may still come: ``holds_notifications``'s
    reading, for a statement that shows what became of the run. False once a
    newer run took it over, or its resume was declined (``settle_declined``)."""
    return f"""({run}.status = 'cancelled'
        AND {run}.metadata->>'{RESTART_INTERRUPTED_META}' = 'true'
        AND {resume_open_sql(run)}
        AND NOT EXISTS (
            SELECT 1 FROM conversation_responses newer
             WHERE newer.conversation_thread_id = {run}.conversation_thread_id
               AND newer.run_seq > {run}.run_seq))"""


async def read_resume_state(thread_id: str, run_id: str) -> Optional[Dict[str, Any]]:
    """The thread's owner, workspace, that workspace's computer, bot
    (``bot_id``, ``bot_role``), whether a turn may still come to it, its latest
    run, and the status, metadata, start, stop (``cancel_requested_at``) and
    sender (``sender_id``) of the run a resume job names; None when the thread
    is gone."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT w.user_id, w.computer_id, c.workspace_id, c.bot_id, c.bot_role,
                       (c.archived_at IS NOT NULL OR w.status = 'deleted') AS no_turn,
                       latest.conversation_response_id AS latest_run_id,
                       r.status, r.metadata, r.created_at, r.cancel_requested_at,
                       r.user_id AS sender_id
                FROM conversation_threads c
                JOIN workspaces w ON w.workspace_id = c.workspace_id
                LEFT JOIN LATERAL (
                    SELECT conversation_response_id FROM conversation_responses
                    WHERE conversation_thread_id = c.conversation_thread_id
                    ORDER BY run_seq DESC LIMIT 1
                ) latest ON true
                LEFT JOIN conversation_responses r
                  ON r.conversation_response_id = %s
                 AND r.conversation_thread_id = c.conversation_thread_id
                WHERE c.conversation_thread_id = %s
                """,
                (run_id, thread_id),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def waiting_run(
    thread_id: str, *, or_expired: bool = False
) -> Optional[Dict[str, Any]]:
    """The thread's latest run while it waits for its computer
    (``waiting_run_sql``), with the computer its workspace is on now
    (``computer_id``, ``computer_name``); None when it does not. With
    ``or_expired``, also one whose wait ran out and is not settled yet."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT r.conversation_response_id, r.conversation_thread_id,
                       r.turn_index, r.run_seq, r.status, r.metadata, r.user_id,
                       r.created_at, r.cancel_requested_at,
                       pc.computer_id, pc.name AS computer_name
                FROM conversation_responses r
                JOIN conversation_threads c USING (conversation_thread_id)
                JOIN workspaces w ON w.workspace_id = c.workspace_id
                LEFT JOIN computers pc ON pc.computer_id = w.computer_id
                WHERE r.conversation_thread_id = %s
                  AND {waiting_run_sql("r", or_expired=or_expired)}
                """,
                (thread_id,),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def run_audience(run_id: str) -> tuple[Optional[str], Optional[str]]:
    """Whose turn ``run_id`` is, and the organization of the shared workspace
    it ran in, None in any other."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT user_id, metadata->>%s AS org FROM conversation_responses"
                " WHERE conversation_response_id = %s",
                (SHARED_ORG_META, run_id),
            )
            row = await cur.fetchone()
            return (row["user_id"], row["org"]) if row else (None, None)


async def answer_without_computer(run_id: str) -> bool:
    """Make the resume of ``run_id``, still waiting for its computer, due now
    and to run without it; False when it is no longer waiting to be claimed
    (it started, or was settled)."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox
                SET next_retry_at = NOW(),
                    payload = (payload - '{AWAITS_COMPUTER}')
                        || '{{"{WITHOUT_COMPUTER}": true}}'::jsonb
                WHERE idempotency_key = %s AND status = 'pending'
                """,
                (f"{run_id}:{RESTART_RESUME_HOOK}",),
            )
            return cur.rowcount == 1


@dataclass(frozen=True)
class StoppedWait:
    # The messages sent to the waiting run that its stop gives back.
    returned: List[Dict[str, Any]]
    # The file comments its own message carried, unsent again, as
    # ``(artifact_id, comment_id)``.
    comments: List[tuple[str, str]]


async def cancel_wait(
    thread_id: str, run_id: str, *, by: Stopper = "user"
) -> Optional[StoppedWait]:
    """A stop of a run that waits for its computer: it becomes theirs, nothing
    resumes it, the comments its unsent message carried wait again, and the
    messages sent to it meanwhile settle as a running turn's do, the user's
    own stop giving theirs back. None when the run is not waiting any more."""
    marks: Dict[str, Any] = {"cancelled_by_user": True}
    if mark := stops_mark(by):
        marks[mark] = True
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                # The lock ``settle_declined`` and the START of its resume
                # take (``take_over_wait``), so only one of them has the run.
                if not await _lock_run(cur, thread_id, run_id):
                    return None
                # Asked once the lock is held: a START it waited for has put
                # a newer run on the thread, which the same statement misses.
                await cur.execute(
                    f"""
                    SELECT 1 FROM conversation_responses r
                    WHERE r.conversation_response_id = %s AND {waiting_run_sql("r")}
                    """,
                    (run_id,),
                )
                if await cur.fetchone() is None:
                    return None
                await cur.execute(
                    """
                    UPDATE conversation_responses
                    SET metadata = (metadata - %s::text) || %s::jsonb
                    WHERE conversation_response_id = %s
                    RETURNING *
                    """,
                    (RESTART_INTERRUPTED_META, SafeJson(marks), run_id),
                )
                stopped = dict(await cur.fetchone())
                # One claimed just now too: its executor could still park it,
                # and hold up every later resume of the thread.
                await cur.execute(
                    """
                    UPDATE hook_outbox
                    SET status = 'done', completed_at = NOW(), lease_expires_at = NULL
                    WHERE idempotency_key = %s AND status IN ('pending', 'claimed')
                    """,
                    (f"{run_id}:{RESTART_RESUME_HOOK}",),
                )
            await release_deferred_notifications(conn, thread_id)
            await enqueue_hooks(
                conn, run_id=run_id, thread_id=thread_id, jobs=restart_held_jobs(stopped)
            )
            comments = await _release_unsent_comments(conn, stopped)
            await settle_run_steers(
                conn, thread_id=thread_id, run_id=run_id, final_status="cancelled",
                stopper=by,
            )
    returned = await list_returned_steers(run_id) if gives_back(by) else []
    return StoppedWait(returned=returned, comments=comments)


async def _release_unsent_comments(conn, run: Mapping[str, Any]) -> List[tuple[str, str]]:
    """Make the file comments of ``run``'s message, which the graph never
    took, wait again. Every try of a message is a run of its turn, and the
    comments are under the first one's key."""
    from src.server.database.artifacts.delivery import release_unread

    pending = (run.get("metadata") or {}).get(PENDING_INPUT_KEY)
    if not isinstance(pending, dict) or pending.get("replay"):
        return []
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT w.user_id, array_agg(DISTINCT r.request_key::text) AS keys
              FROM conversation_responses r
              JOIN conversation_threads t USING (conversation_thread_id)
              JOIN workspaces w ON w.workspace_id = t.workspace_id
             WHERE r.conversation_thread_id = %s AND r.turn_index = %s
               AND r.request_key IS NOT NULL AND r.metadata ? '{PENDING_INPUT_KEY}'
             GROUP BY w.user_id
            """,
            (run["conversation_thread_id"], run["turn_index"]),
        )
        row = await cur.fetchone()
    if row is None:
        return []
    return await release_unread(conn, user_id=row["user_id"], request_keys=row["keys"])


async def release_unsent_comments(run: Mapping[str, Any]) -> List[tuple[str, str]]:
    """:func:`_release_unsent_comments` for a try of a waiting message that a
    stop ended, in a transaction of its own."""
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            return await _release_unsent_comments(conn, run)


async def _lock_run(cur, thread_id: str, run_id: str) -> bool:
    await cur.execute(
        "SELECT 1 FROM conversation_responses WHERE conversation_response_id = %s"
        " AND conversation_thread_id = %s FOR NO KEY UPDATE",
        (run_id, thread_id),
    )
    return await cur.fetchone() is not None


async def take_over_wait(conn, waiting_run_id: str, *, by: str) -> bool:
    """On the START transaction of ``by``, the run that goes on from
    ``waiting_run_id``: whether that run still waits for its computer and no
    other has come since. A stop that ended the wait after the start read it
    then wins, as one of a running turn does, and so does an edit of the
    message while this start was on its way."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            SELECT 1 FROM conversation_responses r
            WHERE r.conversation_response_id = %s AND {waits_for_computer_sql("r")}
              AND NOT EXISTS (
                  SELECT 1 FROM conversation_responses newer
                  WHERE newer.conversation_thread_id = r.conversation_thread_id
                    AND newer.run_seq > r.run_seq
                    AND newer.conversation_response_id <> %s)
            FOR NO KEY UPDATE
            """,
            (waiting_run_id, by),
        )
        return await cur.fetchone() is not None


async def follows_a_wait(conn, run_id: str) -> bool:
    """Whether the run before ``run_id``, just inserted on this START
    transaction, waits for its computer. One still running would hold the
    thread's slot, so what this reads is settled."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            SELECT 1 FROM conversation_responses me
            CROSS JOIN LATERAL (
                SELECT * FROM conversation_responses
                WHERE conversation_thread_id = me.conversation_thread_id
                  AND run_seq < me.run_seq
                ORDER BY run_seq DESC LIMIT 1
            ) r
            WHERE me.conversation_response_id = %s AND {waits_for_computer_sql("r")}
            """,
            (run_id,),
        )
        return await cur.fetchone() is not None


async def supersede_wait(conn, waiting_run_id: str) -> None:
    """Make the resume of ``waiting_run_id`` due, on the START transaction of
    a turn that leaves it behind: its executor settles what it held and ends
    it. Parked on, it would hold up every later job of the thread. One claimed
    just now is taken from its executor, which could still park it."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE hook_outbox
            SET status = 'pending', lease_expires_at = NULL,
                next_retry_at = NOW(), payload = payload - '{AWAITS_COMPUTER}'
            WHERE idempotency_key = %s AND status IN ('pending', 'claimed')
            """,
            (f"{waiting_run_id}:{RESTART_RESUME_HOOK}",),
        )


async def list_restart_stopped_tasks(
    thread_id: str, since: datetime
) -> List[Dict[str, Any]]:
    """The thread's subagent tasks whose latest run a restart stopped at or
    after ``since``, with the turn that launched that run and its sender
    (``user_id``). A resume of one starts a newer run, which takes it off. A
    workflow run is never resumed."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT t.task_id, t.subagent_type, t.description, r.parent_run_id, r.user_id
                FROM subagent_tasks t
                JOIN subagent_runs r ON r.task_run_id = t.latest_run_id
                WHERE t.thread_id = %s
                  AND r.status = 'cancelled'
                  AND r.failure->>'error_type' = %s
                  AND t.subagent_type <> %s
                  AND r.finalized_at >= %s
                ORDER BY r.started_at
                """,
                (thread_id, RESTART_STOP_ERROR_TYPE, WORKFLOW_SUBAGENT_TYPE, since),
            )
            return [dict(row) for row in await cur.fetchall()]


async def has_unsettled_tasks(thread_id: str, started_before: datetime) -> bool:
    """Whether a subagent run the thread started before ``started_before`` is
    still running: one a restart stopped that has not settled its stop yet."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM subagent_runs
                    WHERE thread_id = %s AND status = 'in_progress' AND started_at < %s
                )
                """,
                (thread_id, started_before),
            )
            return bool((await cur.fetchone())[0])


async def enqueue_for_stopped_tasks(thread_id: str) -> None:
    """Record subagents a restart stopped on the thread, against its latest
    run: the same job that run's own finalize writes if the restart
    interrupted it too, so the thread gets one resume either way."""
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT conversation_response_id
                    FROM conversation_responses
                    WHERE conversation_thread_id = %s
                    ORDER BY run_seq DESC LIMIT 1
                    """,
                    (thread_id,),
                )
                latest = await cur.fetchone()
            if latest is None:
                return
            run_id = str(latest["conversation_response_id"])
            await enqueue_hooks(
                conn,
                run_id=run_id,
                thread_id=thread_id,
                jobs=[restart_resume_job(run_id=run_id, thread_id=thread_id)],
            )


async def unsettled_dead_resumes(limit: int = 50) -> List[Dict[str, Any]]:
    """The resume jobs that went dead with their run still the thread's last
    and still held for them: what is parked behind it would wait for good."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT o.hook_outbox_id, o.hook_type, o.conversation_thread_id, o.payload
                FROM hook_outbox o
                JOIN conversation_responses r ON r.conversation_response_id = o.run_id
                WHERE o.hook_type = '{RESTART_RESUME_HOOK}' AND o.status = 'dead'
                  AND r.status = 'cancelled'
                  AND r.metadata->>'{RESTART_INTERRUPTED_META}' = 'true'
                  AND NOT EXISTS (
                      SELECT 1 FROM conversation_responses newer
                      WHERE newer.conversation_thread_id = r.conversation_thread_id
                        AND newer.run_seq > r.run_seq)
                ORDER BY o.completed_at
                LIMIT %s
                """,
                (limit,),
            )
            return [dict(row) for row in await cur.fetchall()]


async def settle_declined(thread_id: str, run_id: str, *, refire: bool = False) -> bool:
    """Settle a run whose resume will not come, when it is still the thread's
    last: it becomes an ordinary stop, which no later turn carries on, its
    parked reports are released, and what its finalize held back for the
    resume is written. With ``refire``, for a firing's turn stopped before
    its input reached the graph, the firing goes back to ``pending`` and
    runs its turn again (``automation_handoff_job``) instead of settling.
    False when a newer run settles the thread instead."""
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                # Not FOR SHARE: a job that parked behind this run reads it again
                # FOR SHARE, and must wait here rather than read the stamp this
                # is about to drop, which would park it with no one to release it.
                await cur.execute(
                    """
                    SELECT * FROM conversation_responses
                    WHERE conversation_thread_id = %s
                    ORDER BY run_seq DESC LIMIT 1
                    FOR NO KEY UPDATE
                    """,
                    (thread_id,),
                )
                latest = await cur.fetchone()
            if latest is None or str(latest["conversation_response_id"]) != run_id:
                return False
            await release_deferred_notifications(conn, thread_id)
            if is_restart_interrupted(latest):
                lost = is_computer_lost_stop(latest)
                not_sent = lost and PENDING_INPUT_KEY in (latest.get("metadata") or {})
                # The messages kept for the resume become the next turn. Not
                # those sent after a message that never went, which say
                # nothing without it, nor any that waited out the day: they
                # stay for whatever the user does next.
                await settle_run_steers(
                    conn, thread_id=thread_id, run_id=run_id,
                    final_status="cancelled", stopper=None,
                    keeps_users=not_sent or (lost and restart_resume_expired(latest)),
                )
                marks = {NOT_SENT_META: True} if not_sent else {}
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        UPDATE conversation_responses
                        SET metadata = (metadata - %s::text) || %s::jsonb
                        WHERE conversation_response_id = %s
                        """,
                        (RESTART_INTERRUPTED_META, SafeJson(marks), run_id),
                    )
                jobs = restart_held_jobs(latest)
                if refire and await _refire(conn, latest):
                    meta = latest.get("metadata") or {}
                    jobs = [j for j in jobs if j.hook_type != "automation_settle"]
                    jobs.append(
                        automation_handoff_job(
                            execution_id=str(meta["automation_execution_id"]),
                            automation_id=str(meta["automation_id"]),
                            user_id=str(meta["user_id"]),
                        )
                    )
                await enqueue_hooks(conn, run_id=run_id, thread_id=thread_id, jobs=jobs)
            return True


async def _refire(conn, run: Dict[str, Any]) -> bool:
    """Put the firing still running on ``run`` back to ``pending`` on the
    caller's transaction; False when nothing was left to put back."""
    execution_id = (run.get("metadata") or {}).get("automation_execution_id")
    if not execution_id:
        return False
    async with conn.cursor() as cur:
        await cur.execute(
            """
            UPDATE automation_executions SET status = 'pending', heartbeat_at = NOW()
            WHERE automation_execution_id = %s AND status = 'running'
              AND conversation_response_id = %s
            """,
            (execution_id, run["conversation_response_id"]),
        )
        return cur.rowcount == 1
