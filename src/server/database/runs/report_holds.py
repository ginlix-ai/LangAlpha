"""Report-backs and alerts a live turn takes in (SQL layer): the ones it may
take now, its hold on them until the message carrying them is checkpointed,
their close or release after, and the recently delivered ones a client that
missed a wake reads back.
"""

from typing import Any, Dict, List, Mapping, Sequence, Set

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.agent_messages import AGENT_MESSAGE_HOOK
from src.server.database.runs._outbox_sql import _THREAD_REPORT_TYPES_SQL, _hook_types
from src.server.database.runs.alerts import sql_list
from src.server.database.runs.alerts import table as alert_table
from src.server.database.runs.hook_jobs import MENTION_RUN_META, MIXED_CALL_SET_SQL
from src.server.database.runs.outbox import _watch_clear_insert_sql
from src.server.database.thread_posts import MENTION_HOOK

#: The reports a turn takes in that are owed an answer somewhere else than a
#: call the turn answers (``hold_steered_report_jobs``).
_OWED_ELSEWHERE_SQL = sql_list((MENTION_HOOK, AGENT_MESSAGE_HOOK))
#: Of the held rows ``held``, for the run whose id is the parameter: the ones
#: its closing text may speak to that are no part of answering its call.
#: Besides those owed elsewhere, any report of work the run did not begin (a
#: task of an earlier turn, a hand-off's report, an alert), which is the
#: owner's own business and stays out of a group chat.
_NOT_THE_CALLS_SQL = (
    f"(hook_type IN {_OWED_ELSEWHERE_SQL} OR run_id IS DISTINCT FROM %s::uuid)"
)


async def list_steerable_report_jobs(
    thread_id: str, *, limit: int = 10
) -> List[Dict[str, Any]]:
    """Report-backs and alerts owed to a thread that no executor or turn
    holds, oldest first: only alerts something here delivers."""
    alerts = alert_table()
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT hook_outbox_id, hook_type, run_id, conversation_thread_id,
                       payload, created_at
                FROM hook_outbox
                WHERE ((ordering_key = %s
                        AND hook_type IN {_THREAD_REPORT_TYPES_SQL})
                       OR (ordering_key = ANY(%s)
                           AND hook_type IN {alerts.running_types_sql}))
                  AND {alerts.steerable_report_sql}
                ORDER BY created_at, hook_outbox_id
                LIMIT %s
                """,
                (str(thread_id), alerts.ordering_keys(thread_id, running=True), limit),
            )
            return [dict(row) for row in await cur.fetchall()]


async def steerable_alert_senders(
    thread_id: str, senders: Mapping[str, str]
) -> Set[str]:
    """Which of ``senders``, each naming the alert type it stands for, have
    a notice waiting for the thread's live turn to take in; a run waiting on
    its background tasks asks this between polls.

    Only a parked one counts: nothing makes it claimable while the turn
    lives, so the trigger this answer injects finds it at the next model
    call. A due one may be claimed by the drainer before that call, leaving
    the trigger with no alert; its executor parks it behind the live turn,
    and a later poll counts it."""
    alerts = alert_table()
    types = sorted({t for t in senders.values() if t in alerts.running})
    if not types:
        return set()
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT DISTINCT hook_type FROM hook_outbox
                WHERE ordering_key = ANY(%s) AND hook_type = ANY(%s)
                  AND {alerts.steerable_report_sql}
                  AND next_retry_at = 'infinity'::timestamptz
                """,
                ([alerts.alerts[t].ordering_key(str(thread_id)) for t in types], types),
            )
            found = {r[0] for r in await cur.fetchall()}
    return {sender for sender, t in senders.items() if t in found}


async def held_notice_jobs(job_ids: List[str], run_id: str) -> List[Dict[str, Any]]:
    """The report jobs among ``job_ids`` that ``run_id`` holds for its live
    turn, oldest first, for the confirm to stamp each notice whose delivery
    is stamped on a row of its own before it closes them."""
    if not job_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT hook_outbox_id, hook_type, payload, created_at
                FROM hook_outbox
                WHERE hook_outbox_id = ANY(%s::uuid[])
                  AND {alert_table().report_types_sql} AND status = 'pending'
                  AND payload->>'steered_run_id' = %s::text
                ORDER BY created_at, hook_outbox_id
                """,
                ([str(i) for i in job_ids], run_id),
            )
            return [dict(r) for r in await cur.fetchall()]


async def close_unowed_held_alerts(job_ids: List[str], run_id: str) -> List[str]:
    """Close the alert jobs ``run_id`` just held whose notice stopped being
    owed between the offer's read and the hold; returns the ids closed.

    The turn must not show what that already settled: a delivery elsewhere,
    a target that moved on, or a cancel that ends a wakeup outright (a
    forced one, such as archive). A wakeup cancel that commits before a hold
    closes the job, which the hold then misses, and one after finds it held
    and too late."""
    if not job_ids:
        return []
    alerts = alert_table()
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET status = 'done', completed_at = NOW(), next_retry_at = NULL
                WHERE o.hook_outbox_id = ANY(%s::uuid[])
                  AND o.hook_type IN {alerts.types_sql} AND o.status = 'pending'
                  AND o.payload->>'steered_run_id' = %s::text
                  AND NOT {alerts.owed_sql}
                RETURNING o.hook_outbox_id
                """,
                ([str(i) for i in job_ids], run_id),
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def hold_steered_report_jobs(job_ids: List[str], *, run_id: str) -> List[str]:
    """Park report-backs and alerts a live turn is taking in as a steer,
    stamped with its run; returns the ids won.

    The same ``pending`` gate the drainer's claim takes, so a job is either
    steered or claimed, never both. Held, not closed: until the message
    carrying it is checkpointed, a turn that dies loses it, so it stays a
    parked report until ``confirm_steered_report_jobs`` closes it. Only
    while the run is ``in_progress``, its row locked: the run's finalize
    commits its terminal UPDATE and its release of parked reports together,
    so a hold that commits first is released by that finalize, and a
    finalize that commits first leaves the hold nothing to take.

    A run that takes in words owed an answer elsewhere (a call, another
    agent's message), or a report of work it did not begin, never posts its
    closing text as a group chat's answer, since it may answer them: the
    same statement marks the call's stamp
    (``MIXED_CALL_SET_SQL``), so either both happen or neither.
    """
    if not job_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                WITH owner AS (
                    SELECT 1 FROM conversation_responses
                    WHERE conversation_response_id = %s::uuid
                      AND status = 'in_progress'
                    FOR NO KEY UPDATE
                ), held AS (
                    UPDATE hook_outbox
                    SET next_retry_at = 'infinity'::timestamptz,
                        -- Parked: a due_at left on would let the claim take it.
                        payload = (COALESCE(payload, '{{}}'::jsonb) - 'due_at')
                            || jsonb_build_object('steered_run_id', %s::text)
                    WHERE hook_outbox_id = ANY(%s::uuid[])
                      AND {alert_table().steerable_report_sql}
                      AND EXISTS (SELECT 1 FROM owner)
                    RETURNING hook_outbox_id, hook_type, run_id
                ), mixed AS (
                    UPDATE conversation_responses
                    SET {MIXED_CALL_SET_SQL}
                    WHERE conversation_response_id = %s::uuid
                      AND metadata ? '{MENTION_RUN_META}'
                      AND EXISTS (SELECT 1 FROM held WHERE {_NOT_THE_CALLS_SQL})
                )
                SELECT hook_outbox_id FROM held
                """,
                (run_id, run_id, job_ids, run_id, run_id),
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def release_steered_report_jobs(job_ids: List[str], *, run_id: str) -> List[str]:
    """Give back report-backs ``run_id`` holds but will not deliver; returns
    the ids released.

    They stay parked, as the hold left them, so the run's finalize hands them
    to their executors with the rest of the thread's parked reports, and the
    next live turn may take them in again meanwhile."""
    if not job_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox
                SET payload = payload - 'steered_run_id'
                WHERE hook_outbox_id = ANY(%s::uuid[])
                  AND status = 'pending'
                  AND payload->>'steered_run_id' = %s::text
                  AND {alert_table().report_types_sql}
                RETURNING hook_outbox_id
                """,
                (job_ids, run_id),
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def unhold_run_reports(conn, thread_id: str, run_id: str) -> int:
    """Give back every report-back ``run_id`` holds, on the caller's
    connection, leaving it parked: for a run that ends without reading them
    and keeps the thread's parked reports for the turn that resumes it."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE hook_outbox
            SET payload = payload - 'steered_run_id'
            WHERE status = 'pending'
              AND (conversation_thread_id = %s OR ordering_key = %s)
              AND payload->>'steered_run_id' = %s::text
              AND {alert_table().report_types_sql}
            """,
            (thread_id, str(thread_id), run_id),
        )
        return cur.rowcount


async def confirm_steered_report_jobs(job_ids: List[str], *, run_id: str) -> List[str]:
    """Close the report-backs ``run_id`` holds, once its model step confirms
    the message carrying them is checkpointed; returns the ids won."""
    # No refuse_if_pointer: a held row is parked, so no executor can have
    # claimed it or its run pointer since the turn found no summary of its own.
    return await _close_report_jobs(
        job_ids,
        f"status = 'pending' AND payload->>'steered_run_id' = %s::text"
        f" AND {alert_table().report_types_sql}",
        (run_id,),
        refuse_if_pointer=False,
    )


async def close_unowed_report_jobs(job_ids: List[str]) -> List[str]:
    """Close report-backs nothing is owed for any more, as their executor
    would drop them, while no executor or turn holds them; returns the ids
    won."""
    # An unheld row may have been claimed before, and its run pointer with it.
    return await _close_report_jobs(
        job_ids, alert_table().steerable_report_sql, (), refuse_if_pointer=True
    )


async def _close_report_jobs(
    job_ids: List[str], gate: str, gate_params: tuple, *, refuse_if_pointer: bool
) -> List[str]:
    """An analyst's report closes the way its summary run would: a
    ``watch_clear`` in the same statement releases the pair, at the report's
    own chain position (created_at inherited, as the dead compensation does)
    so it does not queue behind younger jobs. Not an error wake: the live
    turn is the delivery."""
    if not job_ids:
        return []
    clears = _watch_clear_insert_sql(
        "closed",
        suffix="steered_clear",
        error_wake=False,
        refuse_if_pointer=refuse_if_pointer,
    )
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                WITH closed AS (
                    UPDATE hook_outbox
                    SET status = 'done', completed_at = NOW(),
                        next_retry_at = NULL
                    WHERE hook_outbox_id = ANY(%s::uuid[]) AND {gate}
                    RETURNING *
                ),
                clears AS ({clears})
                SELECT hook_outbox_id FROM closed
                """,
                (job_ids, *gate_params),
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def get_recent_notification_run_ids(
    thread_id: str,
    hook_type: str | Sequence[str],
    *,
    window_seconds: int = 900,
    limit: int = 10,
) -> List[str]:
    """Dispatched run ids of recently DONE jobs of a type, or of any of
    several, newest first.

    The durable recents ledger behind wake-miss recovery: once a job closes,
    the slice reads idle and only this list can still name the notification
    run to a client that held no subscription when the wake fired. Done rows
    are never purged, so this needs no companion write path.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT payload->>'dispatched_run_id'
                FROM hook_outbox
                WHERE ordering_key = %s
                  AND hook_type = ANY(%s::varchar[])
                  AND status = 'done'
                  AND payload->>'dispatched_run_id' IS NOT NULL
                  AND completed_at > NOW() - make_interval(secs => %s)
                ORDER BY completed_at DESC
                LIMIT %s
                """,
                (thread_id, _hook_types(hook_type), window_seconds, limit),
            )
            return [str(r[0]) for r in await cur.fetchall()]
