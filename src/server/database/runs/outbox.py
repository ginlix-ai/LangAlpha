"""Hook outbox (SQL layer) — durable post-commit effects of run finalize.

``enqueue_hooks`` writes the rows the decision table in ``hook_jobs`` returns,
on the finalize transaction; the claim/ack/nack trio is the lease protocol the
``HookOutboxDrainer`` runs (committed claims, per-ordering-key FIFO, expired-
lease reclaim as crash recovery, effect-before-ack retry safety).
"""

from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from psycopg.rows import dict_row

from src.server.contracts.handoff_keys import (
    ANALYST_THREAD_FIELD,
    EARLIER_ANALYST_THREAD_FIELD,
)
from src.server.database import pool
# Re-exported so the hook_jobs split stays invisible to every call site.
from src.server.database.runs.hook_jobs import (  # noqa: F401
    AWAITED_COMPUTER_SINCE,
    AWAITS_COMPUTER,
    BurstReleasePayload,
    HookJob,
    NeedsInputWakePayload,
    RESTART_RESUME_HOOK,
    ReportBackPayload,
    SettleNewsPayload,
    UserFeedPayload,
    WatchClearPayload,
    build_finalize_jobs,
    build_finalize_jobs_from_run_row,
)
from src.server.contracts.status import computer_lost_sql
from src.server.database.runs._outbox_sql import (
    _IS_PLATFORM_SQL,
    _IS_USER_SQL,
    _LIVE_STEER_SQL,
    _PAYLOAD_DUE_TYPES_SQL,
    _close_task_steers,
    _end_thread_steers,
    _park_uncounted,
    _repark_thread_steers,
    _steer_due_at_sql,
    _steer_sql,
)
from src.server.database.runs.alerts import sql_list as _sql_list
from src.server.database.runs.alerts import table as alert_table
from src.server.utils.pg_sanitize import SafeJson

# Advisory-lock class (int32) for per-ordering-key claim serialization.
# The two-int lock form is a separate keyspace from the WriterGuard's
# single-bigint locks, so no domain interference is possible.
_OKEY_LOCK_CLASS = 0x484F4F4B  # 'HOOK'


async def enqueue_hooks(
    conn, *, run_id: Optional[str] = None, thread_id: str, jobs: List[HookJob]
) -> None:
    """Write outbox rows on the caller's transaction: a run's finalize, or a
    transition with no run that makes a notice due (a wakeup's fire).

    ON CONFLICT DO NOTHING on idempotency_key: re-finalizing after a lost
    race never double-registers an effect. Each row is dated by the clock,
    not by the transaction, so jobs one transaction writes on a key run in
    the order written. A job with ``delay_seconds`` is first due that long
    after the write, through the same ``next_retry_at`` a nack's backoff sets.
    """
    async with conn.cursor() as cur:
        for job in jobs:
            await cur.execute(
                """
                INSERT INTO hook_outbox (
                    run_id, conversation_thread_id, hook_type,
                    payload, ordering_key, idempotency_key, created_at,
                    next_retry_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp(),
                        -- NULL with no delay: make_interval is strict.
                        clock_timestamp() + make_interval(secs => %s::float8))
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                (
                    run_id,
                    thread_id,
                    job.hook_type,
                    SafeJson(job.payload),
                    job.ordering_key,
                    job.idempotency_key,
                    job.delay_seconds,
                ),
            )


# Due by its own clock (``PAYLOAD_DUE_TYPES``): written, released by a run's
# ending, or backing off a nack.
_PAYLOAD_DUE_SQL = f"""(
    o.hook_type IN {_PAYLOAD_DUE_TYPES_SQL}
    AND o.next_retry_at = 'infinity'::timestamptz
    AND o.payload ? 'due_at'
    AND (o.payload->>'due_at')::timestamptz <= NOW()
)"""

# A parked steer (``next_retry_at='infinity'`` and no ``due_at``) whose owner
# is over and left it to nobody: a lost finalize CAS, a worker lost mid-turn, or a run finalized
# by a build from before steers lived here. A thread steer waits on its
# thread: no live run, and the latest one completed or was cancelled by
# something other than the user, a suspension or a lost computer (a user stop
# returns the user's steers; an error, a suspension's stop or a computer that
# never came back keeps them for the user's next move, an interrupt or a wait
# for the resume). In a shared workspace a thread
# steer also waits until the latest run is its member's own. A
# task steer waits on its task run while on the task's chain; once its run
# ended and moved it to the thread's chain to resume the task, it waits on the
# thread like a thread steer. Its head is then due like any other, so the
# chain behind it moves too. A steer that ran out of attempts
# (``_exhaust_steers``) waits for a run's ending or the user instead: handing
# it straight back to the executor that gave up on it would loop. So does one
# parked for its computer (``park_for_computer``), which waits for that
# computer's return.
_STEER_SAFETY_NET_SQL = f"""(
    o.hook_type = 'steer'
    AND o.next_retry_at = 'infinity'::timestamptz
    AND NOT (o.payload ? 'due_at')
    AND NOT (o.payload ? 'exhausted')
    AND NOT (o.payload ? '{AWAITS_COMPUTER}')
    AND CASE WHEN o.payload->>'target' = 'task'
                  AND o.ordering_key LIKE '%%:task:%%' THEN
        NOT EXISTS (
            SELECT 1 FROM subagent_runs sr
            WHERE sr.task_run_id = (o.payload->>'task_run_id')::uuid
              AND sr.status = 'in_progress'
        )
    ELSE
        NOT EXISTS (
            SELECT 1 FROM conversation_responses lr
            WHERE lr.conversation_thread_id = o.conversation_thread_id
              AND lr.status = 'in_progress'
        )
        AND EXISTS (
            SELECT 1 FROM (
                SELECT lr.status, lr.metadata, lr.user_id
                FROM conversation_responses lr
                WHERE lr.conversation_thread_id = o.conversation_thread_id
                ORDER BY lr.run_seq DESC
                LIMIT 1
            ) latest
            WHERE (latest.status = 'completed'
               OR (latest.status = 'cancelled'
                   AND COALESCE(latest.metadata->>'cancelled_by_user', '')
                       <> 'true'
                   AND COALESCE(latest.metadata->>'stopped_by_suspension', '')
                       <> 'true'
                   -- Its computer was away: its resume takes them in, and
                   -- one that never comes leaves them for the user's move.
                   AND NOT ({computer_lost_sql("latest")})))
              -- A shared thread steer waits for its member, as a personal
              -- one does for its owner: never due on another member turn.
              AND (NOT (o.payload ? 'member')
                   OR latest.user_id = o.payload->>'member')
        )
    END
)"""


# The notices a thread is owed by its own watchers (``alerts``): every
# statement on alerts reads their types and owed predicates from
# ``alert_table()`` when it runs, since a pack adds its own.


def waiting_alert_sql(a: str) -> str:
    """An alert its executor gave up waking the thread for
    (``_exhaust_alerts``), parked until the thread's next turn takes it in or
    a turn's ending makes it due, or held until the Claude plan that refused
    its wake resets (``plan_hold``). Once that hold is due the alert is
    an ordinary pending job again, which blocks its chain while it runs.
    ``a`` is the hook_outbox alias."""
    return (
        f"({a}.hook_type IN {alert_table().types_sql} AND {a}.status = 'pending'"
        f" AND ({a}.next_retry_at = 'infinity'::timestamptz"
        f" OR ({a}.payload ? 'plan_hold' AND {a}.next_retry_at > NOW()))"
        f" AND {a}.payload ? 'exhausted')"
    )


async def claim_outbox_jobs(
    limit: int = 10,
    lease_seconds: int = 60,
    *,
    max_attempts: int = 5,
    excluded_hook_types: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Lease a batch of due jobs: pending-and-due, or claimed with an
    expired lease below the attempts ceiling (crash/stall recovery —
    reclaim IS the startup recovery; at the ceiling only the park sweep
    may touch the row, so a lease expiring between park and claim can't
    mint attempt max+1).

    Ordering keys give per-key MUTUAL EXCLUSION plus best-effort FIFO.
    Two phases inside ONE transaction, because row-version inspection
    alone cannot see an UNCOMMITTED sibling claim (READ COMMITTED): phase
    1 takes a per-key advisory xact lock for each claimable key — any
    in-flight claimer, live-ownership renewal (``extend_job_lease``), or
    teardown guard (``fenced_job_guard``) of that key holds its lock
    until commit, so acquiring it proves every prior mutation of the
    key's ownership is committed; phase 2 then gates on committed state
    under a FRESH statement snapshot: a candidate is blocked while ANY
    same-key row holds a live lease (regardless of age — a job inserted
    by a slow transaction becomes visible with an OLDER created_at than
    an already-claimed sibling), else oldest-first among visible open
    rows. Phase 1 pre-applies the same head-eligibility gate on its own
    (possibly stale) snapshot and walks keys OLDEST ELIGIBLE HEAD FIRST —
    unordered discovery could re-pick the same hot chains every pass
    (their completions keep exposing fresh heads) and starve an eligible
    key forever, where an unserved head only ages until it sorts first.
    The try-locks are taken one key at a time, in that order, until
    ``limit`` acquisitions: PostgreSQL does not guarantee evaluation
    order or count for a volatile function in a LIMIT query, so an
    in-query try-lock could over-acquire far past the limit (advisory
    locks are pool-bounded) with no fairness contract. The discovery
    scan is itself bounded; a pass over a rival-saturated backlog
    under-claims and retries next poll instead of hoarding locks. The
    claim commits before execution; attempts counts leases handed out,
    not completions.

    ``excluded_hook_types`` skips CLAIMING those types this pass (per-type
    in-flight quotas) without disturbing chain discipline: an excluded head
    still blocks its ordering key's later jobs, it just isn't leased.

    A pending steer, agent message or stop notice is due by its payload's
    ``due_at``, never by ``next_retry_at`` (``_PAYLOAD_DUE_SQL``), so a build
    that predates its type never claims it. A parked steer is also due once its
    owner is over and nothing will take it in (``_STEER_SAFETY_NET_SQL``), so
    its release does not hang on any one finalize path running to the end.

    A waiting alert (``waiting_alert_sql``) blocks nothing behind it: it is
    not claimable, and a later notice's wake is the turn that would take it
    in. An alert of a pack that does not run is never claimed: no executor
    here could deliver it, so it waits as it is for a deployment that runs
    the pack.
    """
    excluded = list(excluded_hook_types or [])
    alerts = alert_table()
    excluded += [
        t for t in alerts.types if t not in alerts.running and t not in excluded
    ]
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                    SELECT o.ordering_key AS okey
                    FROM hook_outbox o
                    WHERE o.ordering_key IS NOT NULL
                      AND o.hook_type <> ALL(%s::varchar[])
                      AND (
                        (o.status = 'pending'
                         AND (o.next_retry_at IS NULL
                              OR o.next_retry_at <= NOW()
                              OR {_PAYLOAD_DUE_SQL}
                              OR {_STEER_SAFETY_NET_SQL}))
                        OR (o.status = 'claimed'
                            AND o.lease_expires_at <= NOW()
                            AND {_spent_sql("o")} < %s)
                      )
                      AND NOT EXISTS (
                        SELECT 1 FROM hook_outbox p
                        WHERE p.ordering_key = o.ordering_key
                          AND p.hook_outbox_id <> o.hook_outbox_id
                          AND (
                            (p.status = 'claimed'
                             AND p.lease_expires_at > NOW())
                            OR (
                              ((p.status = 'pending'
                                AND NOT {waiting_alert_sql("p")})
                               OR (p.status = 'claimed'
                                   AND p.lease_expires_at <= NOW()))
                              AND (p.created_at, p.hook_outbox_id)
                                  < (o.created_at, o.hook_outbox_id)
                            )
                          )
                      )
                    GROUP BY o.ordering_key
                    ORDER BY MIN(o.created_at)
                    LIMIT %s
                    """,
                    (excluded, max_attempts, limit * 8),
                )
                candidate_keys = [r["okey"] for r in await cur.fetchall()]

                locked_keys = []
                for okey in candidate_keys:
                    if len(locked_keys) >= limit:
                        break
                    await cur.execute(
                        "SELECT pg_try_advisory_xact_lock(%s, hashtext(%s)) AS locked",
                        (_OKEY_LOCK_CLASS, okey),
                    )
                    row = await cur.fetchone()
                    if row and row["locked"]:
                        locked_keys.append(okey)

                await cur.execute(
                    f"""
                    WITH due AS (
                        SELECT o.hook_outbox_id FROM hook_outbox o
                        WHERE o.hook_type <> ALL(%s::varchar[])
                        AND (
                            (o.status = 'pending'
                             AND (o.next_retry_at IS NULL
                                  OR o.next_retry_at <= NOW()
                                  OR {_PAYLOAD_DUE_SQL}
                                  OR {_STEER_SAFETY_NET_SQL}))
                            OR (o.status = 'claimed'
                                AND o.lease_expires_at <= NOW()
                                AND {_spent_sql("o")} < %s)
                        )
                        AND (
                            o.ordering_key IS NULL
                            OR (
                              o.ordering_key = ANY(%s)
                              AND NOT EXISTS (
                                SELECT 1 FROM hook_outbox p
                                WHERE p.ordering_key = o.ordering_key
                                  AND p.hook_outbox_id <> o.hook_outbox_id
                                  AND (
                                    (p.status = 'claimed'
                                     AND p.lease_expires_at > NOW())
                                    OR (
                                      ((p.status = 'pending'
                                        AND NOT {waiting_alert_sql("p")})
                                       OR (p.status = 'claimed'
                                           AND p.lease_expires_at <= NOW()))
                                      AND (p.created_at, p.hook_outbox_id)
                                          < (o.created_at, o.hook_outbox_id)
                                    )
                                  )
                              )
                            )
                        )
                        ORDER BY o.created_at, o.hook_outbox_id
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE hook_outbox h
                    SET status = 'claimed',
                        attempts = h.attempts + 1,
                        -- clock_timestamp(): NOW() is transaction start, and
                        -- phase 1's advisory-lock waits can consume real time —
                        -- a NOW()-based lease could commit with most (or all)
                        -- of its runway already burned.
                        lease_expires_at =
                            clock_timestamp() + make_interval(secs => %s),
                        -- A claimed job due by its payload is due by its
                        -- lease; psycopg cannot load 'infinity'. Every way
                        -- back to pending writes 'infinity' and its due_at
                        -- again.
                        next_retry_at = CASE
                            WHEN h.next_retry_at = 'infinity'::timestamptz
                                THEN NULL
                            ELSE h.next_retry_at
                        END,
                        -- A claimed job no longer waits for its computer
                        -- (``park_for_computer``): a park of another kind
                        -- must not be released when that computer connects.
                        payload = CASE
                            WHEN h.hook_type IN {_PAYLOAD_DUE_TYPES_SQL}
                                THEN h.payload - 'due_at'
                            ELSE h.payload
                        END - '{AWAITS_COMPUTER}'
                    FROM due
                    WHERE h.hook_outbox_id = due.hook_outbox_id
                    RETURNING h.*
                    """,
                    (excluded, max_attempts, locked_keys, limit, float(lease_seconds)),
                )
                rows = await cur.fetchall()
                return [dict(r) for r in rows]


def _watch_clear_insert_sql(
    source: str, *, suffix: str, error_wake: bool, refuse_if_pointer: bool
) -> str:
    """The ``watch_clear`` an analyst's report_back owes once it leaves the
    open set, inserted from the ``source`` CTE in the same statement.

    A row from before this release names the analyst only under the earlier
    key, so either key matches, and the clear names it under both, which the
    build before this one reads.
    """
    refuse = ",\n               'refuse_if_pointer', true" if refuse_if_pointer else ""
    analyst = (
        f"COALESCE(payload->>'{ANALYST_THREAD_FIELD}', "
        f"payload->>'{EARLIER_ANALYST_THREAD_FIELD}')"
    )
    return f"""
    INSERT INTO hook_outbox (
        run_id, conversation_thread_id, hook_type,
        payload, ordering_key, idempotency_key, created_at
    )
    SELECT run_id, conversation_thread_id, 'watch_clear',
           jsonb_build_object(
               '{ANALYST_THREAD_FIELD}', {analyst},
               '{EARLIER_ANALYST_THREAD_FIELD}', {analyst},
               'error_wake', {"true" if error_wake else "false"},
               'dispatch_gen', payload->'dispatch_gen'{refuse}
           ),
           ordering_key, hook_outbox_id || ':{suffix}', created_at
    FROM {source}
    WHERE hook_type = 'report_back'
      AND payload ?| array['{ANALYST_THREAD_FIELD}', '{EARLIER_ANALYST_THREAD_FIELD}']
    ON CONFLICT (idempotency_key) DO NOTHING
"""


# A dead report_back still owes its watch/cap teardown. The compensation
# INSERT rides the SAME statement as the dead transition (data-modifying
# CTE): the dead commit and the compensation are atomic — no window where
# the row is dead but its cleanup was lost to a crash. created_at is
# INHERITED from the dead row so the compensation occupies its exact chain
# position instead of queueing behind already-pending successors. The
# dispatch generation is inherited too — a gen-less compensation would
# clear unconditionally and could destroy a re-dispatched pair's state.
# refuse_if_pointer: the dead source may have stalled MID-ADMISSION with
# the run pointer already claimed — the dead row holds no lease, so this
# compensation becomes chain head immediately and would otherwise drain
# that pointer under the in-flight route (the round-18 race). A live
# pointer means the admission's own lifecycle owns the teardown.
_DEAD_REPORT_BACK_COMPENSATION_SQL = _watch_clear_insert_sql(
    "dead_rows", suffix="dead_clear", error_wake=True, refuse_if_pointer=True
)


async def park_exhausted_jobs(*, max_attempts: int = 5) -> List[Dict[str, Any]]:
    """Park expired-lease jobs that already burned max_attempts leases as dead.

    Without this, a job whose workers crash before nacking (nack is what
    normally parks dead) is reclaimable forever; the claim ceiling alone
    would instead leave it claimed-expired forever, wedging its ordering
    chain. Dead report_backs get their watch_clear compensation in the
    same atomic statement. A steer is settled instead (``_exhaust_steers``)
    and an alert held for its thread's next turn (``_exhaust_alerts``), in
    the same transaction. Returns the parked rows,
    a steer's or an alert's with the status it was settled to (done, or
    pending).
    """
    expired_at_ceiling = (
        "o.status = 'claimed' AND o.lease_expires_at <= NOW()"
        f" AND {_spent_sql('o')} >= %(max)s"
    )
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                steers = await _exhaust_steers(
                    cur, expired_at_ceiling, {"max": max_attempts}
                )
                alerts = await _exhaust_alerts(
                    cur, expired_at_ceiling, {"max": max_attempts}
                )
                await cur.execute(
                    f"""
                    WITH dead_rows AS (
                        UPDATE hook_outbox
                        SET status = 'dead', lease_expires_at = NULL,
                            completed_at = NOW()
                        WHERE status = 'claimed'
                          AND hook_type NOT IN {_sql_list(("steer", *alert_table().types))}
                          AND lease_expires_at <= NOW()
                          AND {_spent_sql()} >= %s
                        RETURNING *
                    ),
                    comp AS ({_DEAD_REPORT_BACK_COMPENSATION_SQL})
                    SELECT * FROM dead_rows
                    """,
                    (max_attempts,),
                )
                rows = await cur.fetchall()
                return [dict(r) for r in rows] + steers + alerts


#: Attempts after which a dead ``watch_clear`` is not revived. Written into the
#: statement, not bound, since ``idx_hook_outbox_dead`` leaves such rows out by it.
CLEANUP_ATTEMPT_CEILING = 150


async def revive_dead_cleanup_jobs(
    *, cooldown_seconds: int = 600
) -> List[Dict[str, Any]]:
    """Requeue dead terminal-cleanup jobs (watch_clear) for one more lease.

    A dead report_back gets a watch_clear compensation, but a watch_clear
    that itself dead-letters had no successor — the pair state it owes
    (memberships, cap slot, the error wake) would survive untouched to the
    24h origin TTL. Cleanup executors are idempotent and no-op once their
    state is gone, so revival is safe. ``attempts`` is NEVER reset —
    ``(job_id, attempts)`` is the ownership fence, and a reset would remint
    tokens a stale prior owner may still hold; each revival instead grants
    exactly one more lease (the pending claim has no ceiling; the very next
    nack or park re-deads at ``attempts >= max``). The cool-down anchors on
    ``completed_at`` — stamped by every dead transition — because
    ``created_at`` is CHAIN POSITION, not age (migrated rows are backdated
    ~30d), and ``next_retry_at`` predates a park-after-long-lease. The
    attempt ceiling absolutely bounds a poison row's lifetime cost
    (~ceiling leases, one per cool-down ≈ a day at the defaults — past the
    origin TTL, when there is nothing left to clear).

    Runs ahead of every claim, so each queued job waits for it:
    ``idx_hook_outbox_dead`` keeps it off the rows kept as history.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox
                SET status = 'pending', next_retry_at = NOW(),
                    lease_expires_at = NULL, completed_at = NULL
                WHERE status = 'dead'
                  AND hook_type = 'watch_clear'
                  AND attempts < {CLEANUP_ATTEMPT_CEILING}
                  AND COALESCE(completed_at, created_at)
                      <= NOW() - make_interval(secs => %s::float)
                RETURNING hook_outbox_id, hook_type, ordering_key
                """,
                (cooldown_seconds,),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


# Every column but next_retry_at, which psycopg cannot load as 'infinity'.
_PARKED_RETURNING_SQL = """o.hook_outbox_id, o.run_id, o.conversation_thread_id,
    o.hook_type, o.payload, o.ordering_key, o.idempotency_key, o.status,
    o.attempts, o.created_at, o.completed_at"""


async def _exhaust_alerts(
    cur, where: str, params: Dict[str, Any], *, plan_hold: Optional[Dict[str, Any]] = None
) -> List[Dict[str, Any]]:
    """Hold the alerts matching ``where`` for their thread's next turn, in
    the caller's transaction, instead of letting them go dead.

    Parked pending, so a live turn takes the notice in as a report owed to
    the thread, and a turn's ending makes it due for its executor to look
    again. ``exhausted`` stays for good: it keeps the parked row from
    blocking its chain, lets the closing sweep close it once its notice is
    no longer owed, and tells its executor that one more refusal holds it
    again rather than starting a fresh round of retries, so each further
    claim waits on another turn's ending. Leaves ``attempts`` alone, the
    fence token: a pending row has no claim ceiling, and every way back from
    claimed at the ceiling holds it here again. A wakeup's riders
    (``wakeups/riders.py``) are held with it in the same statement, since
    the turn that refused the head would refuse them too; each keeps the
    head it rode (``rode``), whose wake may yet turn out admitted. The head
    is locked before its riders, and they in id order, as the wakeups
    contract orders every lock on a wake's jobs.

    With ``plan_hold`` (its ``reset_at`` and ``window``), the Claude plan
    refused the wake until it resets: the rows are held until a minute after
    that instead, each carrying the hold, which the listing shows and the
    wake that delivers them names. A turn that runs before then takes them
    in as it would any waiting alert. Needs a ``dict_row`` cursor; returns
    the rows as held."""
    retry = "'infinity'::timestamptz"
    hold = "'{}'::jsonb"
    if plan_hold is not None:
        retry = "%(hold_reset_at)s::timestamptz + interval '1 minute'"
        hold = "jsonb_build_object('plan_hold', %(plan_hold)s::jsonb)"
        params = {**params, "hold_reset_at": plan_hold["reset_at"], "plan_hold": SafeJson(plan_hold)}
    await cur.execute(
        f"""
        WITH held AS (
            UPDATE hook_outbox o
            SET status = 'pending',
                lease_expires_at = NULL,
                next_retry_at = {retry},
                payload = (o.payload - 'steered_run_id' - 'due_at' - 'riders' - 'plan_hold')
                    || jsonb_build_object('exhausted', true) || {hold}
            WHERE o.hook_type IN {alert_table().types_sql} AND {where}
            RETURNING {_PARKED_RETURNING_SQL}
        ),
        riders AS (
            UPDATE hook_outbox r
            SET next_retry_at = {retry},
                payload = (r.payload - 'rides' - 'steered_run_id' - 'due_at' - 'plan_hold')
                    || jsonb_build_object(
                        'exhausted', true, 'rode', r.payload->>'rides') || {hold}
            WHERE r.hook_outbox_id IN (
                SELECT x.hook_outbox_id FROM hook_outbox x
                WHERE x.hook_type = 'wakeup' AND x.status = 'pending'
                  -- A rider is on its head's chain. Read through that, so
                  -- the park sweep, which runs this with nothing held on
                  -- nearly every pass, scans no other thread's jobs.
                  AND x.ordering_key IN (
                      SELECT h.ordering_key FROM held h
                      WHERE h.hook_type = 'wakeup')
                  AND x.payload->>'rides' IN (
                      SELECT h.hook_outbox_id::text FROM held h
                      WHERE h.hook_type = 'wakeup')
                ORDER BY x.hook_outbox_id
                FOR UPDATE
            )
        )
        SELECT * FROM held
        """,
        params,
    )
    return [dict(r) for r in await cur.fetchall()]


async def purge_terminal_jobs(
    *, retention_seconds: float, batch_size: int = 5000
) -> int:
    """Delete done/dead rows older than the retention window, one batch.

    Terminal history is only read back within short windows (done-recents
    wake-miss recovery, the dead-revive cool-down/ceiling ≈ a day), so
    anything past the retention window is dead weight that the per-worker
    sweeps would otherwise scan forever. Batched so the first purge on a
    long-lived deployment can't hold a giant delete.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                DELETE FROM hook_outbox
                WHERE hook_outbox_id IN (
                    SELECT hook_outbox_id FROM hook_outbox
                    WHERE status IN ('done', 'dead')
                      AND COALESCE(completed_at, created_at)
                          <= NOW() - make_interval(secs => %s::float)
                    LIMIT %s
                )
                """,
                (retention_seconds, batch_size),
            )
            return cur.rowcount


async def ack_outbox_job(job_id: str, *, attempts: int) -> bool:
    """Mark a claimed job done, fenced to the caller's lease generation.

    ``attempts`` increments on every claim, so it doubles as the fence
    token: a stale owner (lease expired, job reclaimed) matches nothing
    and cannot ack the new owner's claim. False = fence lost; never
    re-open the row.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE hook_outbox
                SET status = 'done', completed_at = NOW()
                WHERE hook_outbox_id = %s AND status = 'claimed'
                  AND attempts = %s
                """,
                (job_id, attempts),
            )
            return cur.rowcount > 0


# A claimed job out of attempts, fenced to the caller's lease.
def _fence_params(job_id: str, attempts: int, max_attempts: int) -> Dict[str, Any]:
    return {"job_id": job_id, "attempts": attempts, "max": max_attempts}


def _spent_sql(a: str = "") -> str:
    """The attempts a job has spent toward the ceiling: its claims, less those
    that do not count (``waited``): a park that found its thread waiting on
    the user (``defer_claimed_job``), a claim the user's Claude Code turn cap
    refused (``wait_for_room``), the claims before a Claude plan hold ended
    (``end_plan_hold``), a park while its computer could not be reached
    (``park_for_computer``), and a claim by a build with no executor for its
    type (``hand_back_unknown_type``). ``attempts`` itself only grows, the fence
    token. ``a`` is the hook_outbox alias, if any."""
    c = f"{a}." if a else ""
    return f"({c}attempts - COALESCE(({c}payload->>'waited')::int, 0))"


_AT_CEILING_SQL = (
    "o.hook_outbox_id = %(job_id)s::uuid AND o.status = 'claimed'"
    f" AND o.attempts = %(attempts)s AND {_spent_sql('o')} >= %(max)s"
)
_NACK_BACKOFF_SQL = (
    f"NOW() + make_interval(secs => LEAST(POWER(2, {_spent_sql()}), 60)::float)"
)


async def nack_outbox_job(
    job_id: str, *, attempts: int, max_attempts: int = 5
) -> Optional[str]:
    """Return a failed claimed job to pending with exponential backoff,
    or park it dead at max_attempts. Fenced by ``attempts`` (see
    ``ack_outbox_job``) so a stale owner can't nack — or dead-letter — the
    reclaiming owner's live lease (a fence-lost nack also never
    compensates a live job). A report_back going dead gets its watch_clear
    compensation in the same atomic statement; a steer at the ceiling is
    settled instead (``_exhaust_steers``), and an alert held
    for its thread's next turn (``_exhaust_alerts``). Returns the new status
    (``'exhausted'`` for either), or None if the fence was lost."""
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
                    WITH bumped AS (
                        UPDATE hook_outbox
                        SET status = CASE
                                WHEN {_spent_sql()} >= %s THEN 'dead'
                                ELSE 'pending'
                            END,
                            -- A job due by its payload backs off in it (see
                            -- _PAYLOAD_DUE_SQL), so a build that cannot run
                            -- it never claims it.
                            next_retry_at = CASE
                                WHEN hook_type IN {_PAYLOAD_DUE_TYPES_SQL}
                                     AND {_spent_sql()} < %s
                                    THEN 'infinity'::timestamptz
                                ELSE {_NACK_BACKOFF_SQL}
                            END,
                            payload = CASE
                                WHEN hook_type IN {_PAYLOAD_DUE_TYPES_SQL}
                                     AND {_spent_sql()} < %s
                                    THEN {_steer_due_at_sql("payload", _NACK_BACKOFF_SQL)}
                                ELSE payload
                            END,
                            lease_expires_at = NULL,
                            completed_at = CASE
                                WHEN {_spent_sql()} >= %s THEN NOW()
                                ELSE completed_at
                            END
                        WHERE hook_outbox_id = %s AND status = 'claimed'
                          AND attempts = %s
                        RETURNING *
                    ),
                    dead_rows AS (
                        SELECT * FROM bumped WHERE status = 'dead'
                    ),
                    comp AS ({_DEAD_REPORT_BACK_COMPENSATION_SQL})
                    SELECT status FROM bumped
                    """,
                    (
                        max_attempts,
                        max_attempts,
                        max_attempts,
                        max_attempts,
                        job_id,
                        attempts,
                    ),
                )
                row = await cur.fetchone()
                return row["status"] if row else None


async def record_executor_presence(hook_types: Sequence[str]) -> None:
    """Record that a live drainer can execute each of ``hook_types`` now
    (``hand_back_unknown_type``). Every drainer writes the same few rows, in
    one order, so two never wait on each other's locks in a cycle."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO hook_executor_presence (hook_type, seen_at)
                SELECT t, NOW() FROM unnest(%s::varchar[]) AS t ORDER BY t
                ON CONFLICT (hook_type) DO UPDATE SET seen_at = EXCLUDED.seen_at
                """,
                (sorted(set(hook_types)),),
            )


async def hand_back_unknown_type(
    job_id: str, *, attempts: int, retry_seconds: int, live_seconds: int
) -> bool:
    """Hand a CLAIMED job whose ``hook_type`` this build has no executor for
    back to pending, due again ``retry_seconds`` on, fenced to the caller's
    lease, while a drainer that can execute it has recorded so within
    ``live_seconds`` (``record_executor_presence``).

    During a rolling or blue/green deploy an older build drains the table
    beside the newer one that wrote the job, and leaves it to that build
    rather than spending an attempt on it: the claim does not count
    (``waited``). The payload is kept as it is, since this build cannot tell
    what it means. False when no live drainer can execute the type (a build
    rolled back, a type retired, a typo) or the fence was lost, for the
    caller to nack it toward dead as any failure."""
    return await _park_uncounted(
        job_id,
        attempts=attempts,
        due="NOW() + make_interval(secs => %(retry_s)s::int)",
        payload_add="'{}'::jsonb",
        params={"retry_s": retry_seconds, "live_s": live_seconds},
        drop=(),
        where=(
            "EXISTS (SELECT 1 FROM hook_executor_presence p"
            " WHERE p.hook_type = hook_outbox.hook_type"
            " AND p.seen_at > NOW() - make_interval(secs => %(live_s)s::int))"
        ),
    )


async def _lock_job_ordering_key(cur, job_id: str) -> bool:
    """Take the per-key advisory xact lock for a job's ordering key (blocking).

    Live ownership may only be established or renewed under the same key
    protocol the claim uses — otherwise an expired owner could revive
    concurrently with a sibling claim the gate admitted on the strength of
    that expiry, putting two same-key jobs live at once. Blocking (not try):
    rivals hold the lock only for a claim transaction or a bounded teardown
    guard. Returns False when the row no longer exists (no key to lock).
    """
    await cur.execute(
        "SELECT ordering_key FROM hook_outbox WHERE hook_outbox_id = %s",
        (job_id,),
    )
    row = await cur.fetchone()
    if row is None:
        return False
    okey = row["ordering_key"]
    if okey is not None:
        await cur.execute(
            "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
            (_OKEY_LOCK_CLASS, okey),
        )
    return True


async def extend_job_lease(job_id: str, lease_seconds: int, *, attempts: int) -> bool:
    """Heartbeat for a long-running effect (report-back POST loop + terminal
    wait): pushes lease expiry out so the row isn't re-offered mid-execution.
    Fenced by ``attempts`` (see ``ack_outbox_job``) AND by lease liveness
    under the per-key advisory lock: an EXPIRED lease can never be renewed —
    once a sibling claimer may have observed the expiry, revival would put
    two same-key jobs live concurrently. ``clock_timestamp()`` (not
    transaction-start NOW(), stale by however long the key lock blocked) is
    the liveness clock. False = fence lost; the executor must stop and do NO
    further teardown, another drainer owns the key."""
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                if not await _lock_job_ordering_key(cur, job_id):
                    return False
                await cur.execute(
                    """
                    UPDATE hook_outbox
                    SET lease_expires_at =
                            clock_timestamp() + make_interval(secs => %s)
                    WHERE hook_outbox_id = %s AND status = 'claimed'
                      AND attempts = %s
                      AND lease_expires_at > clock_timestamp()
                    """,
                    (float(lease_seconds), job_id, attempts),
                )
                return cur.rowcount > 0


@dataclass(frozen=True)
class FencedJob:
    """A job ``fenced_job_guard`` holds: its row as fenced, and the cursor of
    the transaction holding it, for statements that must commit under the
    same fence."""

    row: Dict[str, Any]
    cur: Any


@asynccontextmanager
async def fenced_job_guard(job_id: str, attempts: int, *, lease_seconds: int = 60):
    """Key-lock + row-lock fence for an external teardown: yields the job
    (``FencedJob``) while owned.

    Holds BOTH the per-key advisory xact lock (no sibling claim on the
    ordering key can even be gated while a teardown is in flight — the
    row-lock alone can't block a claim of a DIFFERENT row on the same key)
    and ``SELECT ... FOR UPDATE`` on the job row at our lease generation,
    across the caller's Redis mutations. Ownership additionally requires a
    LIVE lease (``clock_timestamp()``): an expired owner must stand down —
    a sibling claim may already have been admitted on the strength of that
    expiry. On owned exit the lease is renewed with fresh runway so the
    park sweep waiting on the row lock can't dead-letter a job its owner
    is still executing. Yields None (fence lost) when not owned; the
    caller must do NO teardown.
    """
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                owned: Optional[FencedJob] = None
                if await _lock_job_ordering_key(cur, job_id):
                    await cur.execute(
                        """
                        SELECT hook_outbox_id, hook_type, payload, ordering_key
                        FROM hook_outbox
                        WHERE hook_outbox_id = %s AND status = 'claimed'
                          AND attempts = %s
                          AND lease_expires_at > clock_timestamp()
                        FOR UPDATE
                        """,
                        (job_id, attempts),
                    )
                    row = await cur.fetchone()
                    if row is not None:
                        owned = FencedJob(dict(row), cur)
                yield owned
                if owned:
                    await cur.execute(
                        """
                        UPDATE hook_outbox
                        SET lease_expires_at =
                                clock_timestamp() + make_interval(secs => %s)
                        WHERE hook_outbox_id = %s
                        """,
                        (float(lease_seconds), job_id),
                    )


async def requeue_job_with_key(
    job_id: str, *, attempts: int, ordering_key: str, max_attempts: int = 5
) -> Optional[str]:
    """Release a CLAIMED job back to pending under its correct ordering key.

    For a job claimed under a stale key (pre-deploy row that finalized
    unstamped): executing it there would busy-wait concurrently with the
    real chain and can permanently drop its effect at the wait cap, while
    a requeued row simply waits its turn on the chain. Chain position is
    claimed at REQUEUE time (``created_at`` bumps to now): inheriting the
    source chain's timestamp would let an older teardown overtake a
    same-key job that already started — the moment its live lease lapses,
    FIFO would select the older row as head mid-effect. Fenced by
    ``attempts``; immediately due. At the attempts ceiling the job is
    parked dead instead (with its watch_clear compensation) — a pending
    row is claimable without a ceiling, so requeueing there would mint
    attempt max+1 and reuse a fence token the park sweep considers spent.
    Returns the new status ('pending' or 'dead'), or None if the fence was
    lost. The caller must stop executing either way — its fenced ack will
    no-op against the transitioned row.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH bumped AS (
                    UPDATE hook_outbox
                    SET status = CASE
                            WHEN {_spent_sql()} >= %s THEN 'dead' ELSE 'pending'
                        END,
                        ordering_key = %s,
                        created_at = clock_timestamp(),
                        lease_expires_at = NULL, next_retry_at = NOW(),
                        completed_at = CASE
                            WHEN {_spent_sql()} >= %s THEN NOW()
                            ELSE completed_at
                        END
                    WHERE hook_outbox_id = %s AND status = 'claimed'
                      AND attempts = %s
                    RETURNING *
                ),
                dead_rows AS (
                    SELECT * FROM bumped WHERE status = 'dead'
                ),
                comp AS ({_DEAD_REPORT_BACK_COMPENSATION_SQL})
                SELECT status FROM bumped
                """,
                (max_attempts, ordering_key, max_attempts, job_id, attempts),
            )
            row = await cur.fetchone()
            return row["status"] if row else None


async def merge_job_payload(
    job_id: str, patch: Dict[str, Any], *, remove: Optional[List[str]] = None, conn=None
) -> bool:
    """Durably merge keys into a job's payload (e.g. dispatched_run_id after
    the synthetic POST) so a reclaiming drainer resumes instead of re-doing
    the effect. ``remove`` drops keys in the SAME update (a task
    report-back scrubs its inlined result text the moment the dispatched
    run id lands — one atomic step, so a crash can never leave neither).
    Deliberately unfenced: a stale owner's merge carries the same
    request-key-deduped run id the live owner would write — the information
    is true even after the lease was lost. ``conn`` joins the caller's
    transaction, for a merge that must commit with the effect it records."""
    async with pool.get_db_connection(conn) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE hook_outbox
                SET payload =
                    (COALESCE(payload, '{}'::jsonb) || %s::jsonb) - %s::text[]
                WHERE hook_outbox_id = %s
                """,
                (SafeJson(patch), list(remove or []), job_id),
            )
            return cur.rowcount > 0


async def add_to_job_payload_list(job_id: str, key: str, values: List[str]) -> None:
    """Union ``values`` into the string list at ``payload[key]``, against the
    row as it stands, so two owners of a job (one whose lease lapsed) each add
    what they did rather than overwrite the other's."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE hook_outbox
                SET payload = jsonb_set(
                    COALESCE(payload, '{}'::jsonb),
                    ARRAY[%(key)s],
                    (SELECT COALESCE(jsonb_agg(v ORDER BY v), '[]'::jsonb)
                     FROM (SELECT jsonb_array_elements_text(
                                      COALESCE(payload->%(key)s, '[]'::jsonb)) AS v
                           UNION
                           SELECT unnest(%(values)s::text[])) AS s)
                )
                WHERE hook_outbox_id = %(job_id)s
                """,
                {"key": key, "values": list(values), "job_id": job_id},
            )


async def _exhaust_steers(
    cur, where: str, params: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """Settle the live steers matching ``where`` that ran out of attempts, in
    the caller's transaction, as an errored turn settles its own: a chat-app
    steer goes back to its gateway, a task's closes as its stopped run would
    close it, an agent's is dropped, and the user's parks for the user's next
    move. An accepted steer must end with an outcome, never dead. The user's
    keeps ``exhausted`` for good: it only holds the row from the safety net,
    which would hand it straight back to the executor that gave up on it; a
    run's ending still makes it due, and its one more claim either posts the
    turn or exhausts it again. Needs a ``dict_row`` cursor; returns the rows
    as settled."""
    await cur.execute(
        f"""
        SELECT o.hook_outbox_id, o.ordering_key, o.run_id FROM hook_outbox o
        WHERE {_steer_sql(_LIVE_STEER_SQL)} AND {where}
        ORDER BY o.created_at, o.hook_outbox_id
        FOR UPDATE
        """,
        params,
    )
    rows = [dict(r) for r in await cur.fetchall()]
    if not rows:
        return []
    mine = "o.hook_outbox_id = %(id)s::uuid"
    for row in rows:
        p = {
            "id": row["hook_outbox_id"],
            "okey": row["ordering_key"],
            "run_id": str(row["run_id"]) if row["run_id"] else None,
        }
        await _close_task_steers(cur, mine, p)
        await _end_thread_steers(cur, p, f"{mine} AND {_IS_PLATFORM_SQL}", "returned")
        await _end_thread_steers(cur, p, f"{mine} AND NOT {_IS_USER_SQL}", "dropped")
        await _repark_thread_steers(
            cur, p, mine, due=False, claimed_too=True, exhausted=True
        )
    # Not next_retry_at: psycopg cannot load the 'infinity' a parked one has.
    await cur.execute(
        """
        SELECT hook_outbox_id, run_id, conversation_thread_id, hook_type,
               payload, ordering_key, idempotency_key, status, attempts,
               created_at, completed_at
        FROM hook_outbox
        WHERE hook_outbox_id = ANY(%s::uuid[])
        ORDER BY created_at, hook_outbox_id
        """,
        ([r["hook_outbox_id"] for r in rows],),
    )
    return [dict(r) for r in await cur.fetchall()]
