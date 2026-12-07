"""Notifications parked off the clock (SQL layer): follow-up jobs written
deferred, the release a thread's turn ending makes, a claimed job parked back
behind a live or interrupted thread, and one parked while the computer its turn
runs on cannot be reached.
"""

from typing import Any, Dict, List, Optional, Sequence

from psycopg.rows import dict_row

from src.server.contracts.status import RESTART_RESUME_TTL
from src.server.database import pool
from src.server.database.home_stand_in import home_stand_in_could_run_sql
from src.server.database.runs._outbox_sql import (
    _THREAD_REPORT_TYPES_SQL,
    _hook_types,
    _park_uncounted,
    _steer_due_at_sql,
)
from src.server.database.runs.alerts import sql_list as _sql_list
from src.server.database.runs.alerts import table as alert_table
from src.server.database.runs.command_runs import HOOK_TYPE as COMMAND_REPORT_HOOK
from src.server.database.runs.hook_jobs import RESTART_RESUME_HOOK
from src.server.database.runs.outbox import (
    AWAITS_COMPUTER,
    _AT_CEILING_SQL,
    _DEAD_REPORT_BACK_COMPENSATION_SQL,
    _exhaust_alerts,
    _exhaust_steers,
    _fence_params,
    _spent_sql,
    _watch_clear_insert_sql,
)
from src.server.database.ssh_tunnels import (
    awaited_computer_back_sql,
    computer_tunnel_lost_sql,
)
from src.server.utils.pg_sanitize import SafeJson


async def enqueue_compensation_job(
    *,
    run_id: Optional[str],
    thread_id: str,
    hook_type: str,
    payload: Dict[str, Any],
    ordering_key: Optional[str],
    idempotency_key: str,
    defer: bool = False,
    conn=None,
) -> None:
    """Insert a single follow-up job.

    ``defer=True`` inserts the row with ``next_retry_at='infinity'`` — durable
    but never claimable until ``release_deferred_notifications`` flips it due
    (interrupted-root task report-backs wait for the thread's next completed
    finalize). ON CONFLICT DO NOTHING: a retried caller never double-registers.
    ``conn`` joins the caller's transaction — how a job commits atomically
    with the finalize that owes it (subagent report-back).
    """
    if conn is not None:
        async with conn.cursor() as cur:
            await _insert_compensation_job(
                cur, run_id, thread_id, hook_type, payload,
                ordering_key, idempotency_key, defer,
            )
        return
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await _insert_compensation_job(
                cur, run_id, thread_id, hook_type, payload,
                ordering_key, idempotency_key, defer,
            )


async def _insert_compensation_job(
    cur,
    run_id: Optional[str],
    thread_id: str,
    hook_type: str,
    payload: Dict[str, Any],
    ordering_key: Optional[str],
    idempotency_key: str,
    defer: bool,
) -> None:
    await cur.execute(
        """
        INSERT INTO hook_outbox (
            run_id, conversation_thread_id, hook_type,
            payload, ordering_key, idempotency_key, created_at,
            next_retry_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            NOW(),
            CASE WHEN %s THEN 'infinity'::timestamptz ELSE NULL END
        )
        ON CONFLICT (idempotency_key) DO NOTHING
        """,
        (
            run_id,
            thread_id,
            hook_type,
            SafeJson(payload),
            ordering_key,
            idempotency_key,
            defer,
        ),
    )


async def release_deferred_notifications(conn, thread_id: str) -> int:
    """Flip the deferred (``next_retry_at='infinity'``) report-backs and
    alerts owed to a thread due.

    A task report-back and an alert are the thread's own rows; an analyst's
    report-back (``report_back``) belongs to the analyst's thread and is keyed
    on the thread it reports to, so each is matched by its own column. Runs on the
    caller's connection so the release commits atomically with the finalize
    that makes posting safe again (a completed run means no pending HITL
    checkpoint to collide with). A turn's hold goes with the park, so the
    next live turn may take a released report in without waiting on its
    executor. An alert waiting on the thread's next turn (``_exhaust_alerts``)
    that the ending turn did not take in is released too and keeps
    ``exhausted``: its executor wakes the thread if it now can, and holds it
    again if not, so each further try waits on another turn's ending. An
    alert that never wakes the thread (``OutboxAlert.wakes``) is never made due:
    only a hold the ending turn left on it is dropped, so the turn after
    takes it in. A restart's resume parked behind a turn is released too,
    to find that turn ended. So is held, never due, an alert nothing here
    delivers (``alerts``).
    """
    alerts = alert_table()
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE hook_outbox o
            SET next_retry_at = CASE WHEN o.hook_type IN {alerts.silent_types_sql}
                                     THEN o.next_retry_at ELSE NOW() END,
                payload = o.payload - 'steered_run_id'
            WHERE o.status = 'pending'
              AND o.next_retry_at = 'infinity'::timestamptz
              AND (
                (o.hook_type IN {_sql_list(("task_report_back", COMMAND_REPORT_HOOK, RESTART_RESUME_HOOK, *alerts.types))}
                 AND o.conversation_thread_id = %s)
                OR (o.hook_type = 'report_back' AND o.ordering_key = %s)
              )
              AND (o.hook_type NOT IN {alerts.silent_types_sql}
                   OR o.payload ? 'steered_run_id')
            """,
            (thread_id, str(thread_id)),
        )
        return cur.rowcount


async def defer_claimed_job(
    job_id: str,
    *,
    attempts: int,
    max_attempts: int = 5,
    waits_on_user: bool = False,
    wait_s: Optional[int] = None,
) -> Optional[str]:
    """Park a CLAIMED job back to deferred (``next_retry_at='infinity'``).

    For a report-back whose receiving thread is live or interrupted: a live
    turn takes it in as a steer before its next model call, and posting into
    an interrupted one would collide with the pending HITL checkpoint, so the
    job re-parks until the next dead-turn finalize flips it due again. Fenced
    by ``attempts``. At the attempts ceiling the job is parked dead instead
    (a dead report_back with its watch_clear compensation), since a pending
    row below the ceiling blocks its ordering chain and an unclaimable-forever
    deferred row would wedge every later notification on the thread. A steer
    at the ceiling is settled instead (``_exhaust_steers``), and an
    alert held for its thread's next turn (``_exhaust_alerts``),
    which blocks no chain. Returns the new
    status ('pending', 'dead' or 'exhausted'), or None if the fence was lost;
    the caller stops either way and its fenced ack no-ops. A turn's hold on
    the job is dropped: a job its executor holds was never confirmed, so the
    next live turn may take it in again.

    ``waits_on_user`` is for a thread's report held by a card that only the
    user's answer clears: each stop short of it releases the job again, so
    the claim that found the card still waiting is not spent (``waited``).
    Steers and alerts keep their own ceilings.

    ``wait_s`` parks a steer due by its own clock that many seconds on, for a
    wait no ending on its thread lifts (a full computer): the safety net would
    otherwise hand it back on its next scan.
    """
    waits = f"(%(waits)s AND hook_type IN {_THREAD_REPORT_TYPES_SQL})"
    spent = f"({_spent_sql()} - {waits}::int)"
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                fence = _fence_params(job_id, attempts, max_attempts)
                if await _exhaust_steers(cur, _AT_CEILING_SQL, fence):
                    return "exhausted"
                if await _exhaust_alerts(cur, _AT_CEILING_SQL, fence):
                    return "exhausted"
                await cur.execute(
                    f"""
                    WITH parked AS (
                        UPDATE hook_outbox
                        SET status = CASE
                                WHEN {spent} >= %(max)s THEN 'dead' ELSE 'pending'
                            END,
                            next_retry_at = CASE
                                WHEN {spent} >= %(max)s THEN NOW()
                                ELSE 'infinity'::timestamptz
                            END,
                            lease_expires_at = NULL,
                            completed_at = CASE
                                WHEN {spent} >= %(max)s THEN NOW() ELSE completed_at
                            END,
                            payload = (payload - 'steered_run_id' - 'due_at')
                                || CASE WHEN {waits} THEN jsonb_build_object(
                                    'waited',
                                    COALESCE((payload->>'waited')::int, 0) + 1
                                ) ELSE '{{}}'::jsonb END
                                || CASE WHEN hook_type = 'steer'
                                        AND %(wait_s)s::int IS NOT NULL
                                    THEN jsonb_build_object(
                                        'due_at',
                                        NOW() + make_interval(secs => %(wait_s)s::int)
                                    ) ELSE '{{}}'::jsonb END
                        WHERE hook_outbox_id = %(job_id)s AND status = 'claimed'
                          AND attempts = %(attempts)s
                        RETURNING *
                    ),
                    dead_rows AS (
                        SELECT * FROM parked WHERE status = 'dead'
                    ),
                    comp AS ({_DEAD_REPORT_BACK_COMPENSATION_SQL})
                    SELECT status FROM parked
                    """,
                    {**fence, "waits": waits_on_user, "wait_s": wait_s},
                )
                row = await cur.fetchone()
                return row["status"] if row else None


async def park_for_computer(job_id: str, *, attempts: int, computer_id: str) -> bool:
    """Park a CLAIMED notification (``next_retry_at='infinity'``) while the
    computer its turn would run on cannot be reached; False when the fence
    was lost.

    A turn posted now would fail at its connect, with its notice already
    read as delivered. The job stays pending at the head of its chain, so
    the thread's later notifications keep their order behind it, and names
    the computer it waits for, which ``release_for_reachable_computers``
    makes it due again on once it connects. A turn's ending on the thread
    releases it as any parked notification, for its executor to look again.
    The park does not count: a night of looks must not run the job dead.
    """
    return await _park_uncounted(
        job_id,
        attempts=attempts,
        due="'infinity'::timestamptz",
        payload_add=f"jsonb_build_object('{AWAITS_COMPUTER}', %(computer)s::text)",
        params={"computer": computer_id},
    )


# The workspace a notification's turn runs in: that of the thread it runs
# on, which for an analyst's report-back (``report_back``) is the thread it
# reports to, keyed on it, and for every other type its own thread.
_TURN_WORKSPACE_SQL = """(SELECT t.workspace_id FROM conversation_threads t
    WHERE t.conversation_thread_id::text =
          CASE WHEN o.hook_type = 'report_back' THEN o.ordering_key
               ELSE o.conversation_thread_id::text END)"""


# The turn's thread is in the user's Home, which a turn in Home's stand-in can
# run now though the machine Home lives on is still away: its executor posts
# it there.
_STAND_IN_SQL = f"""EXISTS (
    SELECT 1 FROM workspaces ws
    WHERE ws.workspace_id = {_TURN_WORKSPACE_SQL}
      AND {home_stand_in_could_run_sql("ws")})"""


async def release_for_reachable_computers() -> List[Dict[str, Any]]:
    """Make due the notifications parked for a computer that can be reached
    again (``park_for_computer``), or that their turn no longer runs on, or
    that are Home's while Home's stand-in can run them; the rows released.

    The tunnel's liveness, which the gateway writes, is read in the same
    statement, so every worker may run it at once and a row is released
    once. A computer deleted meanwhile releases its jobs too: their
    executors decide what is owed now. So does a restart's resume past its
    TTL, whose executor declines it now rather than when the computer is
    back, so its stop settles and says why. One a live turn holds is left
    to that turn's confirm or ending. A steer is due by its ``due_at``, as
    every pending steer is (``_STEER_DUE_SQL``).
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET next_retry_at = CASE WHEN o.hook_type = 'steer'
                                         THEN o.next_retry_at ELSE NOW() END,
                    payload = CASE WHEN o.hook_type = 'steer'
                                   THEN {_steer_due_at_sql("o.payload", "NOW()")}
                                   ELSE o.payload END - '{AWAITS_COMPUTER}'
                WHERE o.status = 'pending'
                  AND o.next_retry_at = 'infinity'::timestamptz
                  AND o.payload ? '{AWAITS_COMPUTER}'
                  AND NOT (o.payload ? 'steered_run_id')
                  AND ({awaited_computer_back_sql(
                      f"o.payload->>'{AWAITS_COMPUTER}'", _TURN_WORKSPACE_SQL)}
                       OR {_STAND_IN_SQL}
                       OR (o.hook_type = '{RESTART_RESUME_HOOK}'
                           AND o.created_at < NOW() - make_interval(
                               secs => {int(RESTART_RESUME_TTL.total_seconds())})))
                RETURNING o.hook_outbox_id, o.hook_type, o.conversation_thread_id,
                          o.ordering_key
                """
            )
            return [dict(r) for r in await cur.fetchall()]


async def close_for_lost_computers() -> List[Dict[str, Any]]:
    """Give up the notifications parked for a computer whose machine has not
    connected for ``AWAY_GIVE_UP_DAYS`` (``park_for_computer``); the
    rows closed or held, with the status each was left in.

    A machine that never comes back would hold them pending for good, each
    costing every claim's scan. A report-back is closed as not owed, its
    result still on its ledger row for the agent to read; an analyst's
    releases its watch as a dead one does (an error ``watch_clear`` in the
    same statement). A steer settles as one out of attempts does
    (``_exhaust_steers``), so its sender learns it was not delivered. An
    alert (a wake, a price target's notice) is held for its thread's next
    turn instead, as one whose wake was refused is (``_exhaust_alerts``), so
    its notice still reaches the agent; it keeps naming the computer, so a
    machine that does come back still brings its wake. A restart's resume is
    never left this long: its TTL releases it to its executor, which
    declines and settles it (``release_for_reachable_computers``). One a live turn holds
    is left to that turn. Guarded statements in one transaction, so every
    worker may run them at once."""
    parked = (
        "o.status = 'pending'"
        " AND o.next_retry_at = 'infinity'::timestamptz"
        f" AND o.payload ? '{AWAITS_COMPUTER}'"
        " AND NOT (o.payload ? 'steered_run_id')"
        " AND NOT (o.payload ? 'exhausted')"
        " AND "
        + computer_tunnel_lost_sql(f"o.payload->>'{AWAITS_COMPUTER}'")
        # A workspace moved to another computer since is the release's.
        + " AND NOT "
        + awaited_computer_back_sql(f"o.payload->>'{AWAITS_COMPUTER}'", _TURN_WORKSPACE_SQL)
    )
    clears = _watch_clear_insert_sql(
        "closed", suffix="lost_clear", error_wake=True, refuse_if_pointer=True
    )
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                held = await _exhaust_alerts(cur, parked, {})
                steers = await _exhaust_steers(cur, parked, {})
                await cur.execute(
                    f"""
                    WITH closed AS (
                        UPDATE hook_outbox o
                        SET status = 'done', completed_at = NOW(),
                            next_retry_at = NULL,
                            payload = o.payload - '{AWAITS_COMPUTER}'
                        WHERE o.hook_type NOT IN {_sql_list(("steer", RESTART_RESUME_HOOK, *alert_table().types))}
                          AND {parked}
                        RETURNING o.*
                    ),
                    clears AS ({clears})
                    SELECT * FROM closed
                    """
                )
                return [*held, *steers, *(dict(r) for r in await cur.fetchall())]


async def list_open_notification_jobs(
    thread_id: str, hook_type: str | Sequence[str], *, limit: int = 20
) -> List[Dict[str, Any]]:
    """Open (pending, backing off included, or claimed) jobs of a type, or of
    any of several, on a thread's chain, oldest first.

    The read-model behind a watcher thread's ``pending_report_back`` when the
    outbox rows ARE the pending-registry: a job stays open from enqueue
    through the executor's terminal wait, so the reader decides from each
    job's dispatched run whether it is still owed. Deferred rows
    (``next_retry_at='infinity'``) are invisible: their work is parked, not
    in progress.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT hook_outbox_id, hook_type, payload, status
                FROM hook_outbox
                WHERE ordering_key = %s
                  AND hook_type = ANY(%s::varchar[])
                  AND status IN ('pending', 'claimed')
                  AND (next_retry_at IS NULL
                       OR next_retry_at != 'infinity'::timestamptz)
                ORDER BY created_at, hook_outbox_id
                LIMIT %s
                """,
                (thread_id, _hook_types(hook_type), limit),
            )
            return [dict(row) for row in await cur.fetchall()]
