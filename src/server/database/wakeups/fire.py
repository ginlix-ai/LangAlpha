"""Firing the timer wakeups, closing what a pack's kinds left past their
window, and stamping notices delivered. A pack's own fires enqueue their
notices through ``enqueue_notices``."""

from typing import Any, Dict, List, Optional, Sequence, Tuple

from psycopg.rows import dict_row

from src.config import env
from src.server.database.pool import get_db_connection
from src.server.database.runs.hook_jobs import HookJob
from src.server.database.runs.outbox import enqueue_hooks
from src.server.database.wakeups.contract import (
    HOOK_TYPE,
    Notice,
    cols,
    is_uuid,
    normalize,
    notice_job,
    owed_sql,
)


async def enqueue_notices(conn, notices: List[Tuple[Dict[str, Any], Notice, int]]) -> None:
    """Enqueue each row's notice in the order the rows were set, so notices
    that come due together reach the thread in that order: each insert is
    dated by the clock, not by the transaction."""
    for row, notice, seq in sorted(
        notices, key=lambda n: (n[0]["created_at"], str(n[0]["wakeup_id"]))
    ):
        job = notice_job(row, notice, seq)
        jobs = [job]
        # A background alert must reach a phone even when the wake turn is
        # parked. Use its originating run for access checks and navigation.
        if env.APNS_ENABLED and row.get("push_run_id") and row.get("push_body"):
            jobs.append(HookJob(
                hook_type="push",
                idempotency_key=f"push:{job.idempotency_key}",
                ordering_key=f"push:{row['conversation_thread_id']}",
                payload={
                    **{k: v for k, v in job.payload.items() if k != "fire_snapshot"},
                    "workspace_id": str(row["push_workspace_id"]) if row.get("push_workspace_id") else None,
                    "run_id": str(row["push_run_id"]),
                    "wake_body": row["push_body"],
                    "status": "wakeup",
                },
            ))
        await enqueue_hooks(conn, thread_id=str(row["conversation_thread_id"]), jobs=jobs)


async def fire_due_slots(*, limit: int = 50) -> List[Dict[str, Any]]:
    """Consume every slot that has come due, firing or skipping each; the
    rows as consumed, each with the ``seq`` of its slot and whether it
    ``fired``.

    A slot fires unless an earlier fire is still unread and the slot is not
    the series' last, so at most one fire waits per series and the last one
    always arrives to say it is the last. The waiting fire reports the slots
    consumed after it as skipped. Batches repeat until none comes back, so a
    pass after downtime consumes every slot it missed, the middle ones as
    skips, and each batch commits on its own so the other workers' sweeps
    take rows alongside it. ``SKIP LOCKED`` keeps them off each other's rows,
    and the guard on ``fires_done`` keeps a slot from being consumed twice.
    """
    consumed: List[Dict[str, Any]] = []
    while True:
        batch = await _fire_due_batch(limit)
        if not batch:
            return consumed
        consumed.extend(batch)


async def _fire_due_batch(limit: int) -> List[Dict[str, Any]]:
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                # Every right-hand side reads the row as it was, so ``fire`` is
                # one expression repeated rather than a column set first.
                fire = (
                    "NOT (w.last_fired_seq > w.delivered_seq"
                    " AND w.fires_done + 1 < cardinality(w.schedule))"
                )
                await cur.execute(
                    f"""
                    WITH due AS (
                        SELECT wakeup_id, fires_done FROM wakeups
                        WHERE status = 'armed' AND kind IN ('at', 'cron')
                          AND next_fire_at <= NOW()
                        ORDER BY next_fire_at, created_at, wakeup_id
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE wakeups w
                    SET fires_done = w.fires_done + 1,
                        last_fired_seq = CASE WHEN {fire}
                            THEN w.fires_done + 1 ELSE w.last_fired_seq END,
                        last_fired_at = CASE WHEN {fire}
                            THEN w.schedule[w.fires_done + 1] ELSE w.last_fired_at END,
                        next_fire_at = w.schedule[w.fires_done + 2],
                        status = CASE
                            WHEN w.fires_done + 1 < cardinality(w.schedule) THEN w.status
                            WHEN w.kind = 'at' THEN 'fired'
                            ELSE 'finished'
                        END,
                        updated_at = NOW()
                    FROM due
                    WHERE w.wakeup_id = due.wakeup_id
                      AND w.fires_done = due.fires_done
                    RETURNING {cols("w")},
                              w.fires_done AS seq,
                              w.last_fired_seq = w.fires_done AS fired
                    """,
                    (limit,),
                )
                rows = await cur.fetchall()
                await enqueue_notices(conn, [(r, "fire", r["seq"]) for r in rows if r["fired"]])
                return [normalize(r) for r in rows]


async def expire_due_wakeups(kinds: Sequence[str]) -> int:
    """Close the armed wakeups of ``kinds`` (the pack kinds, which alone have
    a window) whose window has passed; how many it closed. No notice: the
    kind told the agent when it would stop watching, and reminded it where
    it reminds.

    ``kinds`` are spliced into the statement, so each is an identifier
    (``src.tools.wakeups.kinds`` refuses any other). Locked in id order, as
    every fire and cancel locks, so a sweep closing several never deadlocks
    with one of them holding some of the same."""
    if not kinds:
        return 0
    if not all(kind.isidentifier() for kind in kinds):
        raise ValueError(f"wakeup kinds must be identifiers: {list(kinds)}")
    listed = ", ".join(f"'{kind}'" for kind in kinds)
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE wakeups
                SET status = 'expired', updated_at = NOW()
                WHERE wakeup_id IN (
                    SELECT wakeup_id FROM wakeups
                    WHERE status = 'armed' AND kind IN ({listed})
                      AND expires_at <= NOW()
                    ORDER BY wakeup_id
                    FOR UPDATE
                )
                """
            )
            return cur.rowcount


async def job_owed(job_id: str) -> bool:
    if not is_uuid(job_id):
        return False
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {owed_sql()} AS owed FROM hook_outbox o
                WHERE o.hook_outbox_id = %s AND o.hook_type = %s
                """,
                (str(job_id), HOOK_TYPE),
            )
            row = await cur.fetchone()
            return bool(row and row["owed"])


async def _stamp_fire(cur, wakeup_id: str, seq: int, run_id: Optional[str]) -> bool:
    # A live turn or a bounded rider batch can take a later notice first.
    # Serialize stamps on this wakeup so closing a gap absorbs every notice
    # already delivered beyond it, even when two turns finish together.
    await cur.execute(
        """
        SELECT delivered_seq, delivered_ahead, kind IN ('at', 'cron') AS timer
        FROM wakeups WHERE wakeup_id = %s FOR UPDATE
        """,
        (wakeup_id,),
    )
    row = await cur.fetchone()
    if not row or seq <= row["delivered_seq"] or seq in row["delivered_ahead"]:
        return False
    through = row["delivered_seq"]
    ahead = set(row["delivered_ahead"])
    if row["timer"]:
        # Timer sequences count scheduled slots, including intentional skips.
        through = seq
    else:
        ahead.add(seq)
        while through + 1 in ahead:
            through += 1
            ahead.remove(through)
    await cur.execute(
        """
        UPDATE wakeups SET delivered_seq = %s, delivered_ahead = %s::integer[],
            delivered_at = NOW(), delivered_run_id = %s, updated_at = NOW()
        WHERE wakeup_id = %s
        """,
        (through, sorted(ahead), run_id, wakeup_id),
    )
    return True


async def mark_delivered(
    wakeup_id: str, notice: Notice, seq: int, run_id: Optional[str]
) -> bool:
    """Stamp a notice delivered to ``run_id``; False when it already was.

    Never guarded on status: a delivery is a fact, and a wakeup cancelled
    after its notice reached the model was still delivered.
    """
    if not is_uuid(wakeup_id):
        return False
    async with get_db_connection() as conn:
        async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
            if notice == "fire":
                return await _stamp_fire(cur, str(wakeup_id), seq, run_id)
            await cur.execute(
                """
                UPDATE wakeups
                SET lapse_delivered_at = NOW(), lapse_delivered_run_id = %s,
                    updated_at = NOW()
                WHERE wakeup_id = %s AND lapse_delivered_at IS NULL
                """,
                (run_id, str(wakeup_id)),
            )
            return cur.rowcount == 1
