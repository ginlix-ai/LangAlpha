"""Alerts on the outbox (SQL layer): the notices a thread is owed by its own
watchers, held for its next turn when their wake is refused, and the sweeps
that revive or close the ones still waiting.

Every statement reads the alert types and their owed predicates from
``alert_table()`` when it runs, since a pack adds its own.
"""

from typing import Any, Dict, List

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.runs._outbox_sql import _park_uncounted, due_payload_sql, due_retry_sql
from src.server.database.runs.alerts import table as alert_table
from src.server.database.runs.command_runs import NOTICE_HOOK_TYPE as COMMAND_NOTICE_HOOK
from src.server.database.runs.outbox import _exhaust_alerts, waiting_alert_sql
from src.server.database.wakeups.contract import owed_sql as wakeup_owed_sql


def alert_ordering_keys(thread_id: str) -> List[str]:
    """The keys a thread's alerts run under, one per type."""
    return alert_table().ordering_keys(thread_id)


async def exhaust_alert(job_id: str, *, attempts: int) -> bool:
    """Hold a claimed alert whose wake was refused for its thread's next
    turn (``_exhaust_alerts``), fenced to the caller's lease. False when the
    fence was lost: another owner has the job."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            held = await _exhaust_alerts(
                cur,
                "o.hook_outbox_id = %(job_id)s::uuid AND o.status = 'claimed'"
                " AND o.attempts = %(attempts)s",
                {"job_id": job_id, "attempts": attempts},
            )
            return bool(held)


async def hold_alert_for_plan(job_id: str, *, attempts: int, plan_hold: Dict[str, Any]) -> bool:
    """Hold a claimed alert whose wake the Claude plan refused until a minute
    after the plan resets (``_exhaust_alerts`` with ``plan_hold``), fenced to
    the caller's lease. False when the fence was lost."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            held = await _exhaust_alerts(
                cur,
                "o.hook_outbox_id = %(job_id)s::uuid AND o.status = 'claimed'"
                " AND o.attempts = %(attempts)s",
                {"job_id": job_id, "attempts": attempts},
                plan_hold=plan_hold,
            )
            return bool(held)


async def end_plan_hold(job_id: str, *, attempts: int) -> bool:
    """End the Claude plan's hold on a claimed alert that came due
    (``hold_alert_for_plan``), fenced to the caller's lease: from here it is
    an ordinary job again, retried as a fresh one is (its claims so far stop
    counting, ``waited``) and parked as any other, so the listing stops
    saying it waits for the reset. The hold is kept as
    ``plan_waited`` for the wake that delivers it to name. False when the
    fence was lost."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE hook_outbox
                SET payload = (payload - 'plan_hold' - 'exhausted')
                    || jsonb_build_object(
                        'plan_waited', payload->'plan_hold', 'waited', attempts - 1)
                WHERE hook_outbox_id = %s::uuid AND status = 'claimed'
                  AND attempts = %s AND payload ? 'plan_hold'
                """,
                (job_id, attempts),
            )
            return cur.rowcount == 1


async def wait_for_room(job_id: str, *, attempts: int, wait_s: int) -> bool:
    """Make a claimed job due again ``wait_s`` on, fenced to the caller's
    lease, when its turn was refused because the user runs as many Claude
    Code turns at once as they may (``too_many_turns``). Room opens as turns
    on other threads end, which release nothing on this one, so it asks again
    by the clock, and the claim does not count: it waits as long as those
    turns run. A type due by its payload is due by its ``due_at``. A notice refused
    for a suspended account waits the same way, for as long as the suspension
    lasts. False when the fence was lost."""
    later = "NOW() + make_interval(secs => %(wait_s)s::int)"
    return await _park_uncounted(
        job_id,
        attempts=attempts,
        due=due_retry_sql(later),
        payload_add=due_payload_sql("'{}'::jsonb", later),
        params={"wait_s": wait_s},
    )


# How many times ``revive_dead_alerts`` brought the alert ``o`` back. Read
# only as a number, so a value of any other type cannot fail the statement.
_ALERT_REVIVALS_SQL = """(CASE WHEN jsonb_typeof(o.payload->'revived') = 'number'
    THEN (o.payload->>'revived')::int ELSE 0 END)"""


#: How long after it died, and how many times, a dead job is brought back:
#: what :func:`revivable_sql` reads.
REVIVED_WITHIN = {"window": 86400, "max": 2}


def revivable_sql() -> str:
    """Whether the dead job ``o`` may still be made due again, bounded by the
    parameters :data:`REVIVED_WITHIN` names."""
    alerts = alert_table()
    return f"""o.hook_type IN {alerts.revived_types_sql}
        AND COALESCE(o.completed_at, o.created_at)
            > NOW() - make_interval(secs => %(window)s::float)
        AND {_ALERT_REVIVALS_SQL} < %(max)s
        AND {alerts.revived_owed_sql}"""


async def revive_dead_alerts(
    *,
    cooldown_seconds: int = 600,
    window_seconds: int = REVIVED_WITHIN["window"],
    max_revivals: int = REVIVED_WITHIN["max"],
) -> List[Dict[str, Any]]:
    """Make a dead alert, or a dead command report, whose notice is still
    owed due again.

    This build holds an alert rather than dead-lettering it, but a build
    that predates the hold, or one that knows no such job type, kills it at
    the attempts ceiling: across a blue/green cutover the old color's
    drainer nacks a job it cannot run until it dies, and this build never
    tried its wake. Revived due, its executor here tries one, and a refusal
    holds it as any other (at once when its tries are spent).
    Only a row dead for ``cooldown_seconds`` comes back, so an old color
    still draining is less likely to kill it again, and ``revived`` counts
    revivals up to ``max_revivals``, so one it keeps killing stays dead. Only
    rows that died within ``window_seconds`` are read, which keeps the scan
    on the terminal-age index. ``attempts`` is kept, the fence token. A
    single guarded UPDATE, so every worker may run it at once: a second one
    waiting on the row finds it no longer dead. Only an alert something here
    delivers comes back: no executor here would take another."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET status = 'pending',
                    lease_expires_at = NULL,
                    completed_at = NULL,
                    next_retry_at = {due_retry_sql("NOW()", "o")},
                    payload = {due_payload_sql("o.payload - 'steered_run_id' - 'due_at'", "NOW()", "o")}
                        || jsonb_build_object('revived', {_ALERT_REVIVALS_SQL} + 1)
                WHERE o.status = 'dead'
                  AND {revivable_sql()}
                  AND COALESCE(o.completed_at, o.created_at)
                      <= NOW() - make_interval(secs => %(cooldown)s::float)
                RETURNING o.hook_outbox_id, o.conversation_thread_id,
                          o.ordering_key, o.payload
                """,
                {
                    "cooldown": cooldown_seconds,
                    "window": window_seconds,
                    "max": max_revivals,
                },
            )
            return [dict(r) for r in await cur.fetchall()]


# No turn will come on the thread of the job ``o``: it is archived, or its
# workspace was deleted.
NO_TURN_SQL = """EXISTS (
    SELECT 1 FROM conversation_threads c
    LEFT JOIN workspaces w ON w.workspace_id = c.workspace_id
    WHERE c.conversation_thread_id = o.conversation_thread_id
      AND (c.archived_at IS NOT NULL OR w.status = 'deleted')
)"""


# How long a command's notice waits for its thread's next turn.
COMMAND_NOTICE_TTL_DAYS = 7


async def close_unowed_waiting_alerts() -> List[Dict[str, Any]]:
    """Close the alerts no turn will take in: a waiting one whose notice is
    no longer owed (a reminder whose target fired, expired or was cancelled
    since), and any pending one on a thread that is archived or whose
    workspace was deleted, held or merely parked. That includes a command's
    notice held for such a thread's next turn: no executor ever claims one,
    so nothing else would. So is one a week old, for a thread nobody came
    back to: a pending row costs every claim's scan, and a command that old
    no longer bears on the thread's next turn.

    Closed as their executor would drop them, without waiting on a turn the
    thread may never get. A wakeup's notice still owed there, parked or held
    for the Claude plan's reset, is made due instead: its executor ends the wakeup before dropping it, which archive
    and workspace delete only try once, and closing it here would leave the
    wakeup open with its fire lost. One a turn holds is left to that turn's
    confirm or ending. A deleted thread takes its rows with it, and an owner
    who turned the feature off is read at the turn or the claim that would
    show the notice. Guarded UPDATEs, so every worker may run them at once;
    the row lock orders each against a turn's hold and a claim."""
    alerts = alert_table()
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox h SET next_retry_at = NOW()
                WHERE h.hook_outbox_id IN (
                    SELECT o.hook_outbox_id FROM hook_outbox o
                    WHERE o.hook_type = 'wakeup' AND o.status = 'pending'
                      AND (o.next_retry_at = 'infinity'::timestamptz
                           OR o.payload ? 'plan_hold')
                      AND NOT (o.payload ? 'steered_run_id')
                      AND {NO_TURN_SQL} AND {wakeup_owed_sql()}
                    ORDER BY (o.payload ? 'rides'), o.hook_outbox_id
                    FOR UPDATE SKIP LOCKED
                )
                """
            )
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET status = 'done', completed_at = NOW(), next_retry_at = NULL
                WHERE o.hook_type IN {alerts.types_sql}
                  AND o.status = 'pending'
                  AND NOT (o.payload ? 'steered_run_id')
                  AND (
                    ({waiting_alert_sql("o")} AND NOT {alerts.owed_sql})
                    OR ({NO_TURN_SQL}
                        AND (o.hook_type <> 'wakeup' OR NOT {alerts.owed_sql}))
                    OR (o.hook_type = '{COMMAND_NOTICE_HOOK}'
                        AND o.created_at < NOW() - make_interval(days => {COMMAND_NOTICE_TTL_DAYS}))
                  )
                RETURNING o.hook_outbox_id, o.conversation_thread_id,
                          o.ordering_key, o.payload
                """
            )
            return [dict(r) for r in await cur.fetchall()]
