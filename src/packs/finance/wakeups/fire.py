"""Firing finance's wakeups: a price wakeup the price monitor saw met, an
order wakeup whose order filled or ended, and a price wakeup's reminder that
it is about to lapse. Each enqueues its notices in the transaction that
claims the rows, as the timer fires do (``src.server.database.wakeups.fire``)."""

from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

from psycopg.rows import dict_row

from src.server.pack_api.db import get_db_connection
from src.server.pack_api.wakeup_firing import enqueue_notices
from src.server.pack_api.wakeup_rows import (
    WAKEUP_COLUMNS,
    cols,
    normalize,
    pending_sql,
    uuids,
)
from src.server.services.brokerage_orders.models import TERMINAL_STATUSES

# The order states a wakeup reports as its end; a fill short of one is
# reported too, as ``partial``.
_ORDER_ENDS = ", ".join(f"'{status}'" for status in TERMINAL_STATUSES)


async def fire_price_wakeups(
    wakeup_ids: Sequence[str],
    price: float,
    *,
    printed_at: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Claim the price wakeups one print met and enqueue their notices, all
    in one transaction; the fired rows. One missing from them is no longer
    armed: another worker won it, or it was cancelled or lapsed since the
    monitor loaded it.

    ``printed_at``, when the price traded, is the fire's time, since a
    delayed feed prints well before the claim, but never later than the
    claim, so a source whose clock runs ahead cannot date a fire in the
    future. Rows are locked in id order, so two workers claiming overlapping
    hits off one tick queue on each other rather than deadlock.
    """
    ids = uuids(wakeup_ids)
    if not ids:
        return []
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                    UPDATE wakeups
                    SET status = 'fired', fires_done = 1, last_fired_seq = 1,
                        fired_price = %s,
                        last_fired_at = LEAST(COALESCE(%s::timestamptz, NOW()), NOW()),
                        updated_at = NOW()
                    WHERE wakeup_id IN (
                        SELECT wakeup_id FROM wakeups
                        WHERE wakeup_id = ANY(%s::uuid[]) AND kind = 'price'
                          AND {pending_sql()}
                        ORDER BY wakeup_id
                        FOR UPDATE
                    )
                    RETURNING {WAKEUP_COLUMNS}
                    """,
                    (price, printed_at, ids),
                )
                rows = await cur.fetchall()
                await enqueue_notices(conn, [(r, "fire", 1) for r in rows])
                return [normalize(r) for r in rows]


def _order_fires_sql(w: str, a: str) -> str:
    """An order wakeup is due on any fill past what had filled when it was
    set, or on any end. Measured against the stored baseline rather than the
    row's previous value, so the write that moved the order needs no
    before-image and a later read of the same state fires nothing. Continued
    watches freeze each fill in its job so a parked turn cannot hold up a
    later fill or its push."""
    return (
        f"("
        f"COALESCE({a}.filled_qty, 0) > COALESCE({w}.baseline_filled_qty, 0)"
        f" OR {a}.status IN ({_ORDER_ENDS}))"
    )


# The attempt already records whether a placement can be followed by its
# exact submission. Ordinary orders and watch-only attempts stay one-shot.
_FOLLOW_SUBMISSION = "(a.action = 'place' AND NULLIF(a.order_json->>'submission_id', '') IS NOT NULL)"


# Lock screens get the event, never a symbol, account, amount or vendor text.
_PUSH_BODY = {
    "filled": "Order filled",
    "partial": "Order partially filled",
    "partial_cancelled": "Order partially filled, remainder cancelled",
    "cancelled": "Order cancelled",
    "rejected": "Order rejected",
    "failed": "Order failed",
    "expired": "Order expired",
    "partial_expired": "Order partially filled, remainder expired",
}


async def fire_order_wakeups(
    attempt_ids: Optional[Sequence[str]] = None, *, conn=None
) -> List[Dict[str, Any]]:
    """Fire the armed order wakeups on ``attempt_ids`` (every armed one with
    None) whose order filled or ended; the fired rows, each with
    ``order_outcome``, the order as it stood when it fired.

    Reconciliation passes its ``conn`` so its observation and the fire it
    causes commit together; it is the only writer that moves an open order,
    since every other ledger write is guarded on a state no wakeup watches.
    The sweep calls this with None for what that fire cannot see, a wakeup
    set while the observation committed or a fire its savepoint lost, and
    the guard on ``status`` keeps the two, and every worker, to one notice. The order
    can only have left an open state, so ``rejected_by_user`` and
    ``refused``, which no open order reaches, never come up.
    """
    if attempt_ids is not None:
        attempt_ids = uuids(attempt_ids)
        if not attempt_ids:
            return []
    scope = "" if attempt_ids is None else "AND w2.attempt_id = ANY(%(attempts)s::uuid[])"
    async with get_db_connection(conn) as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                    UPDATE wakeups w
                    SET status = CASE WHEN {_FOLLOW_SUBMISSION} AND a.status NOT IN ({_ORDER_ENDS})
                                          THEN 'armed' ELSE 'fired' END,
                        vendor_order_id = COALESCE(a.vendor_order_id, w.vendor_order_id),
                        baseline_filled_qty = GREATEST(w.baseline_filled_qty, a.filled_qty),
                        fires_done = w.fires_done + 1, last_fired_seq = w.last_fired_seq + 1,
                        last_fired_at = NOW(),
                        order_outcome = jsonb_build_object(
                            'outcome', CASE
                                WHEN a.status = 'filled' THEN 'filled'
                                WHEN a.status = 'cancelled'
                                     AND COALESCE(a.filled_qty, 0) > 0
                                    THEN 'partial_cancelled'
                                WHEN a.status = 'cancelled' THEN 'cancelled'
                                WHEN a.status = 'rejected_by_vendor' THEN 'rejected'
                                WHEN a.status = 'expired'
                                     AND COALESCE(a.filled_qty, 0) > 0
                                    THEN 'partial_expired'
                                WHEN a.status = 'expired' THEN 'expired'
                                -- A staged instruction the vendor's own list
                                -- reported confirmed ends with no unlisted
                                -- stamp; one that only left the list keeps it.
                                WHEN a.status = 'handed_off'
                                     AND a.unlisted_at IS NULL THEN 'confirmed'
                                WHEN a.status = 'handed_off' THEN 'handed_off'
                                WHEN a.status IN ({_ORDER_ENDS}) THEN 'failed'
                                ELSE 'partial'
                            END,
                            'status', a.status,
                            'filled_qty', a.filled_qty,
                            'qty', CASE WHEN (a.order_json->>'qty') ~ '^[0-9]+(\\.[0-9]+)?$'
                                        THEN (a.order_json->>'qty')::numeric END,
                            'avg_fill_price', a.avg_fill_price,
                            'reason', a.failure->>'message'),
                        updated_at = NOW()
                    FROM order_attempts a
                    WHERE w.wakeup_id IN (
                            SELECT w2.wakeup_id FROM wakeups w2
                            JOIN order_attempts a2 ON a2.attempt_id = w2.attempt_id
                            WHERE w2.kind = 'order' AND {pending_sql("w2")} {scope}
                              AND {_order_fires_sql("w2", "a2")}
                            ORDER BY w2.wakeup_id
                            FOR UPDATE OF w2
                        )
                      AND a.attempt_id = w.attempt_id
                      AND w.status = 'armed'
                      AND {_order_fires_sql("w", "a")}
                    RETURNING {cols("w")},
                              CASE WHEN {_FOLLOW_SUBMISSION} THEN a.conversation_response_id END AS push_run_id,
                              a.workspace_id AS push_workspace_id, a.mode AS execution_mode
                    """,
                    {"attempts": attempt_ids},
                )
                rows = await cur.fetchall()
                for row in rows:
                    body = _PUSH_BODY.get(row["order_outcome"]["outcome"])
                    if body and row["push_run_id"]:
                        row["push_body"] = "Paper " + body.lower() if row["execution_mode"] == "paper" else body
                await enqueue_notices(conn, [(r, "fire", r["last_fired_seq"]) for r in rows])
                return [normalize(r) for r in rows]


async def claim_due_lapses(*, limit: int = 50) -> List[Dict[str, Any]]:
    """Stamp the price wakeups whose lapse reminder has come due and enqueue
    the reminders; the claimed rows. ``SKIP LOCKED`` lets every worker's
    sweep run at once without two claiming the same row."""
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                    UPDATE wakeups
                    SET warned_at = NOW(), updated_at = NOW()
                    WHERE wakeup_id IN (
                        SELECT wakeup_id FROM wakeups
                        WHERE kind = 'price' AND {pending_sql()}
                          AND warned_at IS NULL AND warn_at <= NOW()
                        ORDER BY warn_at
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING {WAKEUP_COLUMNS}
                    """,
                    (limit,),
                )
                rows = await cur.fetchall()
                await enqueue_notices(conn, [(r, "lapse", 0) for r in rows])
                return [normalize(r) for r in rows]


async def list_armed_price_wakeups(
    thread_ids: Optional[Sequence[str]] = None,
) -> List[Dict[str, Any]]:
    """Armed price wakeups of every thread, or of ``thread_ids`` only: a change
    names the thread it touched, so a monitor re-reads that thread alone."""
    clauses = [pending_sql(), "kind = 'price'"]
    params: List[Any] = []
    if thread_ids is not None:
        clauses.append("conversation_thread_id = ANY(%s::uuid[])")
        params.append(uuids(thread_ids))
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {WAKEUP_COLUMNS} FROM wakeups WHERE {' AND '.join(clauses)}",
                params,
            )
            return [normalize(r) for r in await cur.fetchall()]
