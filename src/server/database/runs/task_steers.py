"""Task steers once their run is over (SQL layer).

A stopped run gives the user's back and drops the agent's; any other ending
moves them onto the thread's chain, still ``target='task'``, where the next
main turn resumes the task with them (``SteeringMiddleware``), or a turn posted
for them does (``report_back.task_steer``).
"""

from typing import Any, Dict, List, Optional, Tuple

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.runs._outbox_sql import (
    _LIVE_STEER_SQL,
    _NOT_HELD_BY_RUN_SQL,
    _RESUMABLE_BY_RUN_SQL,
    _STEER_HELD_SQL,
    _TAKEABLE_STEER_SQL,
    _TARGET_SQL,
    _TASK_STEER_SQL,
    _close_task_steers,
    _steer_sql,
)
from src.server.database.runs.steers import steer_ordering_key


# How a caller proves the rows are still its own to move or close: held by its
# run, claimed under its lease, or held by no live agent.
_TASK_FENCES = {
    "held": "o.status = 'pending' AND o.payload->>'steered_run_id' = %(fence)s::text",
    "claimed": "o.status = 'claimed' AND o.attempts = %(fence)s::int",
    "free": "NOT " + _steer_sql(_STEER_HELD_SQL),
}


# A run that could not resume a task is never offered its steers again; after
# this many such runs they are given up on, so a task that cannot resume
# cannot keep them, or the turns posted for them, coming back.
MAX_RESUME_REFUSALS = 3
_REFUSALS_SQL = "COALESCE((o.payload->>'resume_refusals')::int, 0) + 1"
_AT_REFUSAL_CAP_SQL = f"{_REFUSALS_SQL} >= %(max)s::int"


def _task_fence(fence: Tuple[str, Any]) -> Tuple[str, Dict[str, Any]]:
    kind, value = fence
    return _TASK_FENCES[kind], {"fence": value}


async def _rekey_task_steers(
    cur, where: str, params: Dict[str, Any]
) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Move task steers onto the thread's chain, parked: the claim safety net
    makes them due once the thread has no live turn, and a live turn resumes
    the task with them before its next model call.

    A steer a resume handed to the run that ended (``resumed_by``), which
    that run never read, counts as a refusal by the run that resumed it, as
    ``release_task_resumes`` counts one, and closes at the cap: a task that
    dies before its first model call would otherwise be resumed with it for
    good. Returns ``(moved ids, entries returned at the cap)``."""
    resumed = "o.payload ? 'resumed_by'"
    params = {**params, "max": MAX_RESUME_REFUSALS}
    returned = await _close_task_steers(
        cur, f"{where} AND {resumed} AND {_AT_REFUSAL_CAP_SQL}", params
    )
    await cur.execute(
        f"""
        UPDATE hook_outbox o
        SET ordering_key = o.conversation_thread_id::text || ':steer',
            status = 'pending', lease_expires_at = NULL,
            next_retry_at = 'infinity'::timestamptz,
            payload = (o.payload - 'steered_run_id' - 'due_at' - 'resumed_by')
                || CASE WHEN {resumed} THEN jsonb_build_object(
                        'resume_refusals', {_REFUSALS_SQL},
                        'resume_refused_by', o.payload->>'resumed_by')
                   ELSE '{{}}'::jsonb END
        WHERE {_TASK_STEER_SQL} AND {where}
        RETURNING o.hook_outbox_id
        """,
        params,
    )
    return [str(r["hook_outbox_id"]) for r in await cur.fetchall()], returned


async def settle_task_run_steers(
    conn,
    *,
    thread_id: str,
    task_id: str,
    cancelled: bool,
    spare_held_by: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Settle a task's live steers in the transaction that stamps its run's
    cancel or ends the run (the run's row is locked, and admission takes it
    FOR SHARE, so no steer gets in behind this). Stopped: the user's come
    back, ``[{content, input_id, reason}]``, and the agent's are dropped.
    Otherwise they move to resume the task, but for those a resume handed
    this run that reach the refusal cap, which come back the same way.
    ``spare_held_by`` (the stamp) leaves the rows that task run holds to its
    confirm or its ending, as ``cancel_run_steers`` does for a run."""
    params = {"okey": steer_ordering_key(thread_id, task_id), "run_id": spare_held_by}
    where = "o.ordering_key = %(okey)s"
    if spare_held_by is not None:
        where += f" AND {_NOT_HELD_BY_RUN_SQL}"
    async with conn.cursor(row_factory=dict_row) as cur:
        if cancelled:
            return await _close_task_steers(cur, where, params)
        _, returned = await _rekey_task_steers(cur, "o.ordering_key = %(okey)s", params)
    return returned


async def settle_task_steers(
    job_ids: List[str], *, fence: Tuple[str, Any]
) -> List[Dict[str, Any]]:
    """Close task steers that can no longer reach their task (it cannot be
    resumed, or a turn posted for them never read them), as a stop would."""
    if not job_ids:
        return []
    fence_sql, params = _task_fence(fence)
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                return await _close_task_steers(
                    cur,
                    f"o.hook_outbox_id = ANY(%(ids)s::uuid[]) AND {fence_sql}",
                    {**params, "ids": job_ids},
                )


async def rekey_task_steers(job_ids: List[str], *, fence: Tuple[str, Any]) -> List[str]:
    """Move task steers whose run ended without settling them (a lost
    finalize, a run from an older build) as its finalize would have."""
    if not job_ids:
        return []
    fence_sql, params = _task_fence(fence)
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                moved, _ = await _rekey_task_steers(
                    cur,
                    f"o.hook_outbox_id = ANY(%(ids)s::uuid[]) AND {fence_sql}",
                    {**params, "ids": job_ids},
                )
    return moved


async def fenced_task_steers(job_ids: List[str], *, fence: Tuple[str, Any]) -> List[str]:
    """Which of ``job_ids`` are still live task steers under ``fence``."""
    if not job_ids:
        return []
    fence_sql, params = _task_fence(fence)
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT o.hook_outbox_id FROM hook_outbox o
                WHERE o.hook_outbox_id = ANY(%(ids)s::uuid[])
                  AND {_TASK_STEER_SQL} AND {fence_sql}
                """,
                {**params, "ids": job_ids},
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def retarget_task_steers(
    job_ids: List[str],
    *,
    thread_id: str,
    task_id: str,
    task_run_id: str,
    fence: Tuple[str, Any],
) -> List[str]:
    """Hand task steers to the task's live run instead of resuming it: back on
    the task's chain, parked for that run to take in. Gated like admission,
    on the run's row FOR SHARE, so its ending settles them or this misses."""
    if not job_ids:
        return []
    fence_sql, params = _task_fence(fence)
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                WITH owner AS (
                    SELECT 1 FROM subagent_runs
                    WHERE task_run_id = %(task_run_id)s::uuid
                      AND thread_id = %(thread_id)s::uuid
                      AND task_id = %(task_id)s
                      AND status = 'in_progress'
                      AND cancel_requested_at IS NULL
                    FOR SHARE
                )
                UPDATE hook_outbox o
                SET ordering_key = %(okey)s,
                    status = 'pending', lease_expires_at = NULL,
                    next_retry_at = 'infinity'::timestamptz,
                    payload = (o.payload - 'steered_run_id' - 'due_at')
                        || jsonb_build_object('task_run_id', %(task_run_id)s::text)
                WHERE o.hook_outbox_id = ANY(%(ids)s::uuid[])
                  AND {_TASK_STEER_SQL}
                  AND o.payload->>'task_id' = %(task_id)s
                  AND {fence_sql}
                  AND EXISTS (SELECT 1 FROM owner)
                RETURNING o.hook_outbox_id
                """,
                {
                    **params,
                    "ids": job_ids,
                    "thread_id": thread_id,
                    "task_id": task_id,
                    "task_run_id": task_run_id,
                    "okey": steer_ordering_key(thread_id, task_id),
                },
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def hand_off_task_resumes(
    job_ids: List[str],
    *,
    run_id: str,
    thread_id: str,
    task_id: str,
    task_run_id: str,
) -> List[str]:
    """Hand the task steers ``run_id`` holds to resume a task with to
    ``task_run_id``, the run the resume admitted: back on the task's chain,
    held by that run, so its first model call confirms them once the message
    carrying them is checkpointed, and its ending settles them if it never
    gets there. ``resumed_by`` marks them for that settle to count as a
    refusal by ``run_id``, and the confirm to close as ``resumed``.

    All or nothing, gated like admission on the run's row FOR SHARE: a run
    that ended or was stopped takes none, and neither does one that would
    get only some of them, since the run opens with them all."""
    if not job_ids:
        return []
    ids = list(dict.fromkeys(job_ids))
    params = {
        "ids": ids,
        "fence": run_id,
        "thread_id": thread_id,
        "task_id": task_id,
        "task_run_id": task_run_id,
        "okey": steer_ordering_key(thread_id, task_id),
    }
    held = (
        f"o.hook_outbox_id = ANY(%(ids)s::uuid[]) AND {_TASK_STEER_SQL}"
        f" AND o.payload->>'task_id' = %(task_id)s AND {_TASK_FENCES['held']}"
    )
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    SELECT 1 FROM subagent_runs
                    WHERE task_run_id = %(task_run_id)s::uuid
                      AND thread_id = %(thread_id)s::uuid
                      AND task_id = %(task_id)s
                      AND status = 'in_progress'
                      AND cancel_requested_at IS NULL
                    FOR SHARE
                    """,
                    params,
                )
                if await cur.fetchone() is None:
                    return []
                await cur.execute(
                    f"SELECT o.hook_outbox_id FROM hook_outbox o WHERE {held}"
                    " FOR UPDATE",
                    params,
                )
                if len(await cur.fetchall()) != len(ids):
                    return []
                await cur.execute(
                    f"""
                    UPDATE hook_outbox o
                    SET ordering_key = %(okey)s,
                        payload = (o.payload - 'due_at') || jsonb_build_object(
                            'task_run_id', %(task_run_id)s::text,
                            'steered_run_id', %(task_run_id)s::text,
                            'resumed_by', %(fence)s::text)
                    WHERE {held}
                    RETURNING o.hook_outbox_id
                    """,
                    params,
                )
                return [str(r[0]) for r in await cur.fetchall()]


async def list_resumable_task_steers(
    thread_id: str, run_id: str, *, limit: int = 50
) -> List[Dict[str, Any]]:
    """Task steers waiting on the thread for a turn to resume their task,
    oldest first, less those ``run_id`` already failed to resume: a run that
    could not resume a task gets no second try at it, the next turn does."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT o.hook_outbox_id, o.hook_type, o.run_id, o.payload,
                       o.created_at
                FROM hook_outbox o
                WHERE o.ordering_key = %(okey)s
                  AND {_steer_sql(_TAKEABLE_STEER_SQL)}
                  AND {_steer_sql(_TARGET_SQL)} = 'task'
                  AND {_RESUMABLE_BY_RUN_SQL}
                ORDER BY o.created_at, o.hook_outbox_id
                LIMIT %(limit)s
                """,
                {"okey": steer_ordering_key(thread_id), "run_id": run_id, "limit": limit},
            )
            return [dict(r) for r in await cur.fetchall()]


async def release_task_resumes(
    job_ids: List[str], *, run_id: str, max_refusals: int, counted: bool = True
) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Give back task steers ``run_id`` held but could not resume their task
    with, counting the refusal on each row. A row refused ``max_refusals``
    times is closed instead (returned to the user, dropped for an agent), so
    a task that never resumes cannot keep a steer, or the turns posted for
    it, coming back. A refusal that lifts by itself (``counted`` False) is
    not counted and closes nothing. Returns ``(released ids, returned
    entries)``."""
    if not job_ids:
        return [], []
    params = {"ids": job_ids, "fence": run_id, "max": max_refusals}
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                held = (
                    "o.hook_outbox_id = ANY(%(ids)s::uuid[]) AND "
                    + _TASK_FENCES["held"]
                )
                returned = (
                    await _close_task_steers(
                        cur, f"{held} AND {_AT_REFUSAL_CAP_SQL}", params
                    )
                    if counted
                    else []
                )
                refusals = f"'resume_refusals', {_REFUSALS_SQL}," if counted else ""
                await cur.execute(
                    f"""
                    UPDATE hook_outbox o
                    SET payload = (o.payload - 'steered_run_id')
                        || jsonb_build_object(
                            {refusals}
                            'resume_refused_by', %(fence)s::text)
                    WHERE {_TASK_STEER_SQL} AND {held}
                    RETURNING o.hook_outbox_id
                    """,
                    params,
                )
                released = [str(r["hook_outbox_id"]) for r in await cur.fetchall()]
    return released, returned


async def list_returned_task_steers(
    thread_id: str, task_id: str, task_run_id: str
) -> List[Dict[str, Any]]:
    """The user's steers ``task_run_id``'s stop or ending gave back, oldest
    first: ``[{content, input_id, timestamp}]``, for a task cancel asked
    again."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT o.payload FROM hook_outbox o
                WHERE o.conversation_thread_id = %s::uuid
                  AND o.hook_type = 'steer'
                  AND o.payload->>'target' = 'task'
                  AND o.payload->>'task_id' = %s
                  AND o.payload->>'outcome' = 'returned'
                  AND o.payload->>'returned_run_id' = %s::text
                ORDER BY o.created_at, o.hook_outbox_id
                """,
                (thread_id, task_id, task_run_id),
            )
            return [
                {
                    "content": (r["payload"] or {}).get("content") or "",
                    "input_id": (r["payload"] or {}).get("input_id"),
                    "timestamp": (r["payload"] or {}).get("timestamp"),
                }
                for r in await cur.fetchall()
            ]


async def task_steer_position(job_id: str) -> int:
    """Where a task steer stands among those waiting on its chain, for a
    resend of one already accepted; 0 once it was read or settled."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT COUNT(*) FROM hook_outbox o, hook_outbox j
                WHERE j.hook_outbox_id = %s::uuid
                  AND {_steer_sql(_LIVE_STEER_SQL, "j")}
                  AND o.ordering_key = j.ordering_key
                  AND {_TASK_STEER_SQL}
                  AND (o.created_at, o.hook_outbox_id)
                      <= (j.created_at, j.hook_outbox_id)
                """,
                (job_id,),
            )
            row = await cur.fetchone()
            return int(row[0]) if row else 0


async def list_steer_jobs(job_ids: List[str]) -> List[Dict[str, Any]]:
    """Steer rows by id: ``[{hook_outbox_id, payload}]``."""
    if not job_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT hook_outbox_id, payload FROM hook_outbox"
                " WHERE hook_outbox_id = ANY(%s::uuid[]) AND hook_type = 'steer'",
                (job_ids,),
            )
            return [dict(r) for r in await cur.fetchall()]
