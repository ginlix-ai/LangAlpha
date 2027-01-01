"""The order attempt ledger: the authorization state of every order call.

Every transition is a guarded ``UPDATE ... WHERE status = <from> RETURNING``,
so two workers racing on one attempt cannot both win: the loser gets no row
back and reads that as the refusal it is. Nothing here caches, and no caller
may keep an attempt's state in process memory -- the row is the only truth
about whether a call has already been sent to a vendor.
"""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any, Sequence
from uuid import UUID

from psycopg.rows import dict_row

from src.packs.finance.database.trading_plans import lock_order_approval, plan_in_force
from src.packs.finance.trading_plans import WITHDRAWING
from src.server.pack_api.db import SafeJson, get_db_connection, strip_pg_nul_str
from src.server.pack_api.mcp_catalog import get_catalog_server
from src.server.services.brokerage_capabilities import OrderAction
from src.server.services.brokerage_orders import AttemptStatus, OrderOutcome
from src.server.services.brokerage_orders.models import (
    CREATING_ACTIONS,
    WAKEUP_ACTIONS,
    OPEN_STATUSES,
    TERMINAL_STATUSES,
)
from src.server.services.tool_binding import inputs_from_row, order_policy
from src.server.services.trading_permission import level_of

logger = logging.getLogger(__name__)

# Every column, in one place: the reads all select the whole row and the
# middleware's port shapes it, so a new column reaches every surface at once.
_COLUMNS = """
    attempt_id, user_id, workspace_id, thread_id, conversation_response_id,
    turn_index, message_id, tool_call_id, server, vendor, tool, action, mode,
    account_ref, args, args_sha256, order_json, approval_required, status,
    decided_at,
    decision_message, executed_at, dispatched_at, completed_at, vendor_order_id, route,
    action_url, filled_qty, avg_fill_price, fees, parent_attempt_id,
    result_sha256, failure, created_at, updated_at, unlisted_at, plan_id, plan, rationale
"""

# What a decision means in the ledger's vocabulary.
_DECISIONS = {
    "approve": AttemptStatus.APPROVED,
    "reject": AttemptStatus.REJECTED_BY_USER,
}

# Where a pending confirmation's token is kept on the row: inside ``route``,
# beside the other tokens a later call has to send back. The call that answers
# the confirmation names that token and nothing else, so it is the one way from
# the answer back to the attempt that was asked.
CONFIRM_TOKEN_KEY = "confirm_token"

# Where the broker took the call: from here its status is the order's, not its
# own. ``pending_confirm`` and ``unknown`` are left out: the first still asks
# somebody something, and nobody knows whether the second was taken.
TAKEN_STATUSES: tuple[AttemptStatus, ...] = (
    AttemptStatus.SUBMITTED,
    AttemptStatus.WORKING,
    AttemptStatus.PARTIALLY_FILLED,
    AttemptStatus.FILLED,
    AttemptStatus.CANCELLED,
    AttemptStatus.EXPIRED,
    AttemptStatus.HANDED_OFF,
)


def fill_final(status: AttemptStatus, filled_qty: Decimal | None) -> bool:
    """Whether an answer that ends an order also says how much of it filled.
    One that does not leaves the last fill read, which may be behind."""
    ended = (AttemptStatus.FILLED, AttemptStatus.CANCELLED, AttemptStatus.EXPIRED)
    return status in ended and filled_qty is not None


def renamed_sql(call: str) -> str:
    """``call`` is a change the broker took and answered with a new id for the order.

    The order it changed has ended under the old id, so this is the one row that
    stands for the new one.
    """
    return f"""({call}.action = '{OrderAction.REPLACE}' AND {call}.status = ANY(%(taken)s)
        AND {call}.vendor_order_id <> {call}.order_json ->> 'target_ref')"""


def row_as_json(row: dict[str, Any] | None) -> dict[str, Any] | None:
    """UUIDs as strings at the boundary, so a row is JSON-serializable as read.

    Shared with ``order_reconciliation`` and ``order_history``: the modules make
    different statements against the same table and hand their rows to the same
    readers.
    """
    if row is None:
        return None
    return {k: (str(v) if isinstance(v, UUID) else v) for k, v in row.items()}


async def insert_attempt(
    *,
    user_id: str,
    message_id: str,
    tool_call_id: str,
    vendor: str,
    workspace_id: str | None = None,
    thread_id: str | None = None,
    conversation_response_id: str | None = None,
    turn_index: int | None = None,
    server: str | None = None,
    tool: str | None = None,
    action: str | None = None,
    mode: str | None = None,
    account_ref: str | None = None,
    args: dict[str, Any] | None = None,
    args_sha256: str | None = None,
    order: dict[str, Any] | None = None,
    approval_required: bool = False,
    status: AttemptStatus = AttemptStatus.PROPOSED,
    parent_attempt_id: str | None = None,
    outcome: OrderOutcome | None = None,
    plan_id: str | None = None,
    plan: dict[str, Any] | None = None,
    rationale: dict[str, Any] | None = None,
    conn=None,
) -> dict[str, Any]:
    """Write the attempt for one tool call, or return the one already there.

    Proposing is idempotent by the call's message and id because the node that
    proposes re-runs on every resume: the conflict arm returns the existing row
    without touching its status, so a resume can never walk a consumed attempt
    back to ``proposed``. It leaves ``updated_at`` alone too, because that
    column is the reconciliation sweep's clock and a resume is not a state
    change.

    ``outcome`` writes the row already answered, in its state with its id and
    fills, for a row no call will ever answer; it overrides ``status``. With no
    ``workspace_id`` the row takes its thread's. ``plan_id`` is the trading
    plan that let the order out, ``plan`` what its card says about one, and
    ``rationale`` what the order rests on (``order_rationale.Kept``).
    """
    if outcome is not None:
        status = outcome.status
    async with get_db_connection(conn) as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                INSERT INTO order_attempts (
                    user_id, workspace_id, thread_id, conversation_response_id,
                    turn_index, message_id, tool_call_id, server, vendor, tool,
                    action, mode, account_ref, args, args_sha256, order_json,
                    approval_required, status, parent_attempt_id,
                    plan_id, plan, rationale,
                    vendor_order_id, route, filled_qty, avg_fill_price, fill_final
                ) VALUES (
                    %s,
                    COALESCE(%s::uuid, (
                        SELECT workspace_id FROM conversation_threads
                        WHERE conversation_thread_id = %s::uuid
                    )),
                    %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s, %s
                )
                ON CONFLICT (user_id, message_id, tool_call_id)
                DO UPDATE SET updated_at = order_attempts.updated_at
                RETURNING {_COLUMNS}
                """,
                (
                    user_id,
                    workspace_id,
                    thread_id,
                    thread_id,
                    conversation_response_id,
                    turn_index,
                    strip_pg_nul_str(message_id),
                    strip_pg_nul_str(tool_call_id),
                    strip_pg_nul_str(server),
                    strip_pg_nul_str(vendor),
                    strip_pg_nul_str(tool),
                    strip_pg_nul_str(action),
                    strip_pg_nul_str(mode),
                    strip_pg_nul_str(account_ref),
                    SafeJson(args) if args is not None else None,
                    strip_pg_nul_str(args_sha256),
                    SafeJson(order) if order is not None else None,
                    approval_required,
                    str(status),
                    parent_attempt_id,
                    plan_id,
                    SafeJson(plan) if plan is not None else None,
                    SafeJson(rationale) if rationale is not None else None,
                    *(
                        (
                            strip_pg_nul_str(outcome.vendor_order_id),
                            SafeJson(dict(outcome.route or {})),
                            outcome.filled_qty,
                            outcome.avg_fill_price,
                            fill_final(outcome.status, outcome.filled_qty),
                        )
                        if outcome is not None
                        else (None, None, None, None, None)
                    ),
                ),
            )
            return row_as_json(await cur.fetchone())  # type: ignore[return-value]


async def insert_watch(
    *,
    user_id: str,
    thread_id: str,
    server: str,
    vendor: str,
    tool: str,
    account_ref: str,
    order: dict[str, Any],
    outcome: OrderOutcome,
) -> dict[str, Any]:
    """Record an order placed elsewhere that this thread watches, as its read
    found it, or return the row already watching it.

    Keyed by the order itself (thread, vendor, account and order id) rather
    than by a call, since nothing was called: the same order watched twice in
    one thread is one row. Written settled as far as the read goes, since
    nothing will ever answer for it but the reconciler's next read.
    """
    return await insert_attempt(
        user_id=user_id,
        thread_id=thread_id,
        message_id=f"{OrderAction.WATCH}:{thread_id}",
        tool_call_id=f"{vendor}:{account_ref}:{outcome.vendor_order_id}",
        server=server,
        vendor=vendor,
        tool=tool,
        action=str(OrderAction.WATCH),
        mode=order.get("mode"),
        account_ref=account_ref,
        order=order,
        outcome=outcome,
    )


async def decide_attempt(
    attempt_id: str, decision: str, message: str | None = None
) -> dict[str, Any] | None:
    """Record the user's verdict, or None when the row was not still proposed.

    Guarded on ``proposed`` so a stale resume, a duplicated answer or a second
    worker cannot re-decide an attempt that has already moved.
    """
    status = _DECISIONS.get(decision)
    if status is None:
        raise ValueError(f"unknown order decision {decision!r}")
    # A rejection ends the order here: no vendor will ever answer for it, so
    # the verdict is also the completion and the receipt has to say when.
    completed = status is AttemptStatus.REJECTED_BY_USER
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE order_attempts
                   SET status = %s,
                       decided_at = NOW(),
                       decision_message = %s,
                       completed_at = CASE WHEN %s THEN NOW() ELSE completed_at END,
                       updated_at = NOW()
                 WHERE attempt_id = %s AND status = 'proposed'
                RETURNING {_COLUMNS}
                """,
                (str(status), strip_pg_nul_str(message), completed, attempt_id),
            )
            return row_as_json(await cur.fetchone())


async def consume_attempt(attempt_id: str) -> dict[str, Any] | None:
    """Take the single execution an approval buys, or None if it is spent.

    This is the consume-once. A retry after a worker loss, a replayed frame and
    a second concurrent handler all reach this statement, and exactly one of
    them finds the row ``approved``.

    Every attempt is judged again first, under the lock whatever turns asking
    or trading off holds. An approval a user gave outlives neither no longer
    trading nor the order itself, and one let out unasked needs what let it
    out to stand. A refusal cannot see one proposed
    after its snapshot, by another worker while its write is open or by a turn
    whose tools predate it, and such an attempt can wait behind another order's
    approval card and resume under tools that ask, which the per-call re-read
    lets through.
    """
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            if await _refused_on_second_look(cur, attempt_id):
                return None
            await cur.execute(
                f"""
                UPDATE order_attempts
                   SET status = 'submitting',
                       executed_at = NOW(),
                       updated_at = NOW()
                 WHERE attempt_id = %s AND status = 'approved'
                RETURNING {_COLUMNS}
                """,
                (attempt_id,),
            )
            return row_as_json(await cur.fetchone())


async def claim_dispatch(attempt_id: str) -> str | None:
    """Mark the frame as leaving the host, once; None if it already has.

    The relay calls this between verifying the execution token and sending.
    ``consume_attempt`` spends the approval before the frame is built; this
    spends the frame itself, so a duplicate of one signed request inside the
    token's lifetime finds the claim taken and never reaches the vendor.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE order_attempts
                   SET dispatched_at = NOW(),
                       updated_at = NOW()
                 WHERE attempt_id = %s
                   AND status = 'submitting'
                   AND dispatched_at IS NULL
                RETURNING attempt_id
                """,
                (attempt_id,),
            )
            row = await cur.fetchone()
            return str(row["attempt_id"]) if row else None


async def reopen_dispatch(attempt_id: str) -> str | None:
    """Hand back a claimed dispatch whose frame the vendor answered by asking
    for input: the attempt's status after, or None if there was none to hand
    back.

    The vendor ran nothing for that frame, so the attempt is again one whose
    frame has not left: its continuation claims the dispatch as the frame
    that can run, and a second copy of that one is refused as any is. A
    refusal that waited on the frame (``_AWAITS_DISPATCH``: the connection
    changed, or orders like it started asking, while it was out) lands here
    instead, since the attempt is now known to have run nothing.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE order_attempts
                   SET dispatched_at = CASE WHEN failure->>'code' = ANY(%(held)s)
                                            THEN dispatched_at END,
                       status = CASE WHEN failure->>'code' = ANY(%(held)s)
                                     THEN 'refused' ELSE status END,
                       completed_at = CASE WHEN failure->>'code' = ANY(%(held)s)
                                           THEN NOW() ELSE completed_at END,
                       updated_at = NOW()
                 WHERE attempt_id = %(attempt_id)s
                   AND status = 'submitting'
                   AND dispatched_at IS NOT NULL
                RETURNING status
                """,
                {"held": list(_AWAITS_DISPATCH), "attempt_id": attempt_id},
            )
            row = await cur.fetchone()
            return str(row["status"]) if row else None


async def _refuse_unsent(
    cur, failure: dict[str, Any], where: str, params: tuple, waiting: Sequence[str]
) -> list[str]:
    """Refuse the attempts ``where`` names that no frame carries, and mark the
    ones whose frame is out with the vendor; the ids refused.

    A frame that is out may run, so the refusal cannot settle it; but if the
    vendor answers it with a question, the attempt has run nothing and its
    continuation would carry the order under what changed. ``reopen_dispatch``
    reads the mark and refuses it there; any other answer overwrites it.

    One statement, so a hand-back cannot fall between refusing and marking:
    a row ``reopen_dispatch`` changes under it is read again as that
    statement left it, refused if it is no longer out and marked if it is.
    """
    await cur.execute(
        f"""
        UPDATE order_attempts
           SET status = CASE WHEN dispatched_at IS NULL THEN 'refused' ELSE status END,
               failure = %s,
               decided_at = CASE WHEN dispatched_at IS NULL
                                 THEN COALESCE(decided_at, NOW()) ELSE decided_at END,
               completed_at = CASE WHEN dispatched_at IS NULL
                                   THEN NOW() ELSE completed_at END,
               updated_at = NOW()
         WHERE {where}
           AND (status = ANY(%s)
                OR (status = 'submitting'
                    AND (dispatched_at IS NULL OR failure IS NULL)))
        RETURNING attempt_id, status
        """,
        (SafeJson(failure), *params, list(waiting)),
    )
    return [
        str(row["attempt_id"])
        for row in await cur.fetchall()
        if row["status"] == "refused"
    ]


async def complete_attempt(
    attempt_id: str, outcome: OrderOutcome, result_sha256: str | None = None
) -> dict[str, Any] | None:
    """Settle a consumed attempt with the vendor's answer.

    Guarded on ``submitting``: only the worker that consumed the attempt can
    complete it, and a late second answer for the same call is dropped rather
    than allowed to overwrite the first.

    The fill columns COALESCE rather than assign: a vendor that answers a
    placement with no fill yet must not blank a number some later read already
    put on the row.

    A confirm that learns the order id also writes it onto the call that
    started its chain, in the same statement. A placement held for a
    confirmation can be answered with no id, since nothing reaches the market
    until the confirm releases it, and that placement is the row the sweep
    reads and an order wakeup finds. Written separately, a failure between the
    two writes left the released order with no id to read it by and nothing to
    retry the write. Only onto a row of the same user that holds no id, so a
    second worker finishing the same tail changes nothing and an id the
    placement's own answer named is never replaced; its status stays for the
    read to settle.
    """
    failure = outcome.failure.to_json() if outcome.failure is not None else None
    route = dict(outcome.route)
    if outcome.confirm_token:
        route[CONFIRM_TOKEN_KEY] = outcome.confirm_token
    # Only a terminal answer dates the attempt: a state the vendor can still
    # move, ``unknown`` included, would date the order to the answer we could
    # not read rather than to the one that settled it.
    completed = outcome.status in TERMINAL_STATUSES
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH settled AS (
                UPDATE order_attempts
                   SET status = %s,
                       vendor_order_id = COALESCE(%s, vendor_order_id),
                       -- Cast: psycopg binds a Json wrapper as ``json`` and
                       -- COALESCE has no common type with a ``jsonb`` column.
                       route = COALESCE(%s::jsonb, route),
                       action_url = COALESCE(%s, action_url),
                       filled_qty = COALESCE(%s, filled_qty),
                       avg_fill_price = COALESCE(%s, avg_fill_price),
                       fill_final = %s,
                       fees = COALESCE(%s::jsonb, fees),
                       order_json = CASE WHEN %s::text IS NULL THEN order_json
                           ELSE COALESCE(order_json, '{{}}'::jsonb)
                               || jsonb_build_object('currency', %s::text) END,
                       result_sha256 = COALESCE(%s, result_sha256),
                       failure = %s,
                       completed_at = CASE WHEN %s THEN NOW() ELSE completed_at END,
                       updated_at = NOW()
                 WHERE attempt_id = %s AND status = 'submitting'
                RETURNING {_COLUMNS}
                ), handed_up AS (
                UPDATE order_attempts AS root
                   SET vendor_order_id = settled.vendor_order_id,
                       updated_at = NOW()
                  FROM settled
                 WHERE settled.action = '{OrderAction.CONFIRM}'
                   AND root.attempt_id = settled.parent_attempt_id
                   AND root.user_id = settled.user_id
                   AND root.vendor_order_id IS NULL
                   AND btrim(COALESCE(settled.vendor_order_id, '')) <> ''
                )
                SELECT {_COLUMNS} FROM settled
                """,
                (
                    str(outcome.status),
                    strip_pg_nul_str(outcome.vendor_order_id),
                    SafeJson(route) if route else None,
                    strip_pg_nul_str(outcome.action_url),
                    outcome.filled_qty,
                    outcome.avg_fill_price,
                    fill_final(outcome.status, outcome.filled_qty),
                    SafeJson(outcome.fees.to_json()) if outcome.fees else None,
                    outcome.price_currency, outcome.price_currency,
                    strip_pg_nul_str(result_sha256),
                    SafeJson(failure) if failure is not None else None,
                    completed,
                    attempt_id,
                ),
            )
            return row_as_json(await cur.fetchone())


async def refuse_attempt(
    attempt_id: str, reason: str, *, code: str | None = None, conn=None
) -> dict[str, Any] | None:
    """End an attempt that never reached a vendor, naming why.

    ``reason`` is worded for the agent. ``code`` is what the app words for a
    person, in their own language.

    The absence of an answer is one of these: an interrupt that came back
    without a decision for this attempt is refused, never approved.
    """
    if conn is None:
        async with get_db_connection() as own:
            return await refuse_attempt(attempt_id, reason, code=code, conn=own)
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            UPDATE order_attempts
               SET status = 'refused',
                   failure = %s,
                   decided_at = COALESCE(decided_at, NOW()),
                   completed_at = NOW(),
                   updated_at = NOW()
             WHERE attempt_id = %s AND status IN ('proposed', 'approved')
            RETURNING {_COLUMNS}
            """,
            (
                SafeJson({"kind": "policy", "code": code, "message": reason}),
                attempt_id,
            ),
        )
        return row_as_json(await cur.fetchone())


_CONNECTION_CHANGED = {
    "kind": "policy",
    "code": "connection_changed",
    "message": (
        "the brokerage connection changed after this order was proposed, so it "
        "was not sent; propose it again"
    ),
}


async def refuse_attempts_on_connection_change(
    user_id: str, server: str, *, conn
) -> list[str]:
    """Refuse this user's orders at ``server`` that no frame has carried yet.

    A reconnect can put another brokerage login behind the same row, and the
    relay matches an order by its arguments, not by the account it was shown
    for. Run inside the connection write's transaction: the relay reads the
    bearer before it claims the dispatch, so a bearer from the new login always
    meets a refused row. A dispatched row may be held by the vendor and is
    reconciliation's to settle, unless the vendor answers it with a question:
    it is marked so its hand-back refuses it (``_refuse_unsent``).
    """
    async with conn.cursor(row_factory=dict_row) as cur:
        refused = await _refuse_unsent(
            cur,
            _CONNECTION_CHANGED,
            "user_id = %s AND server = %s",
            (user_id, server),
            ("proposed", "approved"),
        )
    if refused:
        logger.info(
            "[ORDERS] user=%s server=%s: connection changed, refused attempts %s",
            user_id, server, refused,
        )
    return refused


_APPROVAL_CHANGED = {
    "kind": "policy",
    "code": "approval_changed",
    "message": (
        "orders like this one started asking for approval after it was "
        "proposed, so it was not sent; propose it again"
    ),
}


_PLAN_ENDED = {
    "kind": "policy",
    "code": "plan_ended",
    "message": (
        "the trading plan this order went out under ended before it was sent, "
        "so it was not sent; propose it again"
    ),
}

_HOLDINGS_OLD = {
    "kind": "policy",
    "code": "holdings_old",
    "message": (
        "what the account holds was read too long before this sell could go "
        "out, so it was not sent; propose it again"
    ),
}

#: How long a sell may rest on what the account was read to hold. One that
#: waited behind another order's card may since have become a short sale.
_HOLDINGS_LAST = "30 seconds"

TRADING_DISABLED = "trading_disabled"
_TRADING_DISABLED = {
    "kind": "policy",
    "code": TRADING_DISABLED,
    "message": (
        "the user's trading permission is set to No trading, so new orders and "
        "changes are not sent, even ones the user asks for here"
    ),
}


# The refusals that wait on a frame out with the vendor (``_refuse_unsent``).
_AWAITS_DISPATCH = (
    _CONNECTION_CHANGED["code"],
    _APPROVAL_CHANGED["code"],
    _PLAN_ENDED["code"],
    TRADING_DISABLED,
)


def trading_disabled(action: object) -> str | None:
    """What a call is refused with where trading is off, None for one that
    only takes an order back."""
    return None if action in WITHDRAWING else _TRADING_DISABLED["message"]


async def _refused_on_second_look(cur, attempt_id: str) -> bool:
    """Refuse an approved attempt that what the user has set since no longer
    lets out; whether it did.

    Read after the lock, so the policy is either what the last write that
    tightened it committed, or that write is waiting on this consume and its
    refusal will find the attempt unsent.
    """
    await cur.execute(
        "SELECT user_id, server, vendor, tool, action, approval_required, plan_id, "
        "COALESCE(order_json->>'approval_mode', mode) AS judged_as, "
        "plan->>'held_at' AS held_at "
        "FROM order_attempts WHERE attempt_id = %s AND status = 'approved'",
        (attempt_id,),
    )
    found = await cur.fetchone()
    if found is None:
        return False
    await lock_order_approval(cur, found["user_id"])
    row = await get_catalog_server(
        found["user_id"], found["server"] or "", conn=cur.connection
    )
    failure = await _second_look(cur, found, row)
    if failure is None:
        return False
    await cur.execute(
        """
        UPDATE order_attempts
           SET status = 'refused',
               failure = %s,
               decided_at = COALESCE(decided_at, NOW()),
               completed_at = NOW(),
               updated_at = NOW()
         WHERE attempt_id = %s AND status = 'approved'
        """,
        (SafeJson(failure), attempt_id),
    )
    return True


async def _second_look(
    cur, found: dict[str, Any], row: dict[str, Any] | None
) -> dict[str, Any] | None:
    """What refuses ``found`` under its connection's ``row`` as it reads now."""
    levels = level_of(row)
    if levels.of(found["judged_as"]).blocks and trading_disabled(found["action"]):
        return _TRADING_DISABLED
    if found["approval_required"]:
        return None
    inputs = inputs_from_row(row)
    policy = order_policy(
        found["vendor"],
        found["tool"] or "",
        order_approval=inputs.order_approval,
    )
    if policy is None or not policy.approval:
        return None
    if not found["plan_id"]:
        return _APPROVAL_CHANGED
    if found["judged_as"] not in inputs.preapproval:
        return _APPROVAL_CHANGED
    if not await plan_in_force(cur, str(found["plan_id"])):
        return _PLAN_ENDED
    if not found["held_at"]:
        return None
    # Judged here rather than where it was read, which was before the lock.
    await cur.execute(
        "SELECT %s::timestamptz < clock_timestamp() - %s::interval AS old",
        (found["held_at"], _HOLDINGS_LAST),
    )
    return _HOLDINGS_OLD if (await cur.fetchone())["old"] else None


async def refuse_disabled_attempts(
    user_id: str, modes: Sequence[str], *, conn
) -> list[str]:
    """Refuse every order in ``modes`` that no frame has carried, asked about
    or not, except one that only takes an order back: the user turned trading
    off. Run inside that write, under the approval lock."""
    async with conn.cursor(row_factory=dict_row) as cur:
        refused = await _refuse_unsent(
            cur,
            _TRADING_DISABLED,
            "user_id = %s AND COALESCE(order_json->>'approval_mode', mode) = ANY(%s)"
            " AND NOT (COALESCE(action, '') = ANY(%s))",
            (user_id, list(modes), [str(a) for a in WITHDRAWING]),
            ("proposed", "approved"),
        )
    if refused:
        logger.info("[ORDERS] user=%s: trading turned off, refused %s", user_id, refused)
    return refused


async def refuse_plan_attempts(
    user_id: str, plan_ids: Sequence[str], *, conn
) -> list[str]:
    """Refuse the orders these plans let out that no frame has carried. Run
    inside the write that ends the plans, under the approval lock."""
    async with conn.cursor(row_factory=dict_row) as cur:
        refused = await _refuse_unsent(
            cur,
            _PLAN_ENDED,
            "user_id = %s AND plan_id = ANY(%s::uuid[])",
            (user_id, list(plan_ids)),
            ("approved",),
        )
    if refused:
        logger.info("[ORDERS] user=%s: plan ended, refused %s", user_id, refused)
    return refused


async def refuse_unasked_attempts(
    user_id: str,
    modes: Sequence[str],
    *,
    server: str | None = None,
    planned: bool = True,
    conn,
) -> list[str]:
    """Refuse this user's unasked orders in ``modes`` that no frame has carried.

    An order proposed while its mode did not ask is approved on the spot, and
    one waiting behind another order's approval card is still unsent when the
    user turns asking back on. The resume finds that attempt already approved,
    and the call's own re-read stops only a call whose tools still say it does
    not ask: a resume built on the new answer passes it, and nothing would put
    it to the user. Run inside the write that turns asking on; ``server``
    narrows it to one connection's switch, and ``planned`` False leaves those a
    trading plan let out, at a level that still takes plans. Under the lock ``consume_attempt``
    takes, so an attempt this statement cannot see is judged there instead.
    """
    async with conn.cursor(row_factory=dict_row) as cur:
        await lock_order_approval(cur, user_id)
        refused = await _refuse_unsent(
            cur,
            _APPROVAL_CHANGED,
            "user_id = %s AND NOT approval_required"
            " AND COALESCE(order_json->>'approval_mode', mode) = ANY(%s)"
            " AND (%s::text IS NULL OR server = %s)"
            " AND (%s OR plan_id IS NULL)",
            (user_id, list(modes), server, server, planned),
            ("approved",),
        )
    if refused:
        logger.info(
            "[ORDERS] user=%s server=%s: approval turned on, refused attempts %s",
            user_id, server, refused,
        )
    return refused


_THREAD_DELETED = {
    "kind": "policy",
    "code": "thread_deleted",
    "message": "the thread this order was proposed in was deleted, so it was not sent",
}


async def refuse_attempts_on_thread_delete(thread_id: str, *, conn=None) -> list[str]:
    """Refuse the orders a deleted thread still held for a verdict or a call.

    With the thread gone no card can answer a proposal and no run can spend an
    approval, and the sweep never lapses a proposal whose run is waiting on the
    user. Run on the delete's fenced session, so no run on the thread can be
    admitted between this and the delete.
    """

    async def _execute(conn) -> list[str]:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE order_attempts
                   SET status = 'refused',
                       failure = %s,
                       decided_at = COALESCE(decided_at, NOW()),
                       completed_at = NOW(),
                       updated_at = NOW()
                 WHERE thread_id = %s AND status IN ('proposed', 'approved')
                RETURNING attempt_id
                """,
                (SafeJson(_THREAD_DELETED), thread_id),
            )
            return [str(row["attempt_id"]) for row in await cur.fetchall()]

    if conn is not None:
        refused = await _execute(conn)
    else:
        async with get_db_connection() as own:
            refused = await _execute(own)
    if refused:
        logger.info(
            "[ORDERS] thread=%s: deleted, refused attempts %s", thread_id, refused
        )
    return refused


_TURN_REPLACED = {
    "kind": "policy",
    "code": "turn_replaced",
    "message": (
        "the turn this order was proposed in was edited or regenerated, so it "
        "was not sent"
    ),
}


async def refuse_attempts_on_fork(
    thread_id: str, from_turn: int, *, conn
) -> list[str]:
    """Refuse the orders still waiting under the turns a fork is about to delete.

    The ledger keeps no foreign key to the response row, so these rows outlive
    it where no sweep reaches them: an abandoned proposal is found through its
    run's row, and an approval never lapses while a proposal shares its run.
    Run in the fork's transaction and before its truncation: the subquery reads
    the rows the truncation deletes, and a fork that rolls back takes the
    refusal with it.
    """
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            UPDATE order_attempts
               SET status = 'refused',
                   failure = %s,
                   decided_at = COALESCE(decided_at, NOW()),
                   completed_at = NOW(),
                   updated_at = NOW()
             WHERE status IN ('proposed', 'approved')
               AND conversation_response_id IN (
                     SELECT conversation_response_id FROM conversation_responses
                      WHERE conversation_thread_id = %s AND turn_index >= %s
                   )
            RETURNING attempt_id
            """,
            (SafeJson(_TURN_REPLACED), thread_id, from_turn),
        )
        refused = [str(row["attempt_id"]) for row in await cur.fetchall()]
    if refused:
        logger.info(
            "[ORDERS] thread=%s turn>=%s: turn replaced, refused attempts %s",
            thread_id, from_turn, refused,
        )
    return refused


async def find_attempt_id(
    user_id: str, message_id: str, tool_call_id: str, *, conn=None
) -> str | None:
    """The attempt already written for one call, by the key a proposal
    conflicts on, or None."""
    if conn is None:
        async with get_db_connection() as own:
            return await find_attempt_id(user_id, message_id, tool_call_id, conn=own)
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT attempt_id FROM order_attempts
             WHERE user_id = %s AND message_id = %s AND tool_call_id = %s
            """,
            (
                user_id,
                strip_pg_nul_str(message_id),
                strip_pg_nul_str(tool_call_id),
            ),
        )
        row = await cur.fetchone()
    return str(row["attempt_id"]) if row else None


async def get_attempt(attempt_id: str) -> dict[str, Any] | None:
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_COLUMNS} FROM order_attempts WHERE attempt_id = %s",
                (attempt_id,),
            )
            return row_as_json(await cur.fetchone())


async def fetch_attempt_status(attempt_id: str) -> dict[str, Any] | None:
    """The narrow read the relay makes on every order frame.

    Deliberately not ``get_attempt``: the relay decides on the status and the
    call's identity, and reading the whole row would put the redacted arguments
    and the normalized order on a path that has no use for either.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT attempt_id, user_id, status, tool, tool_call_id,
                       vendor, args_sha256
                  FROM order_attempts
                 WHERE attempt_id = %s
                """,
                (attempt_id,),
            )
            return row_as_json(await cur.fetchone())


async def latest_attempt_for_vendor_order(
    user_id: str, vendor: str, vendor_order_id: str, *, account_ref: str | None, follow_changes: bool
) -> str | None:
    """The attempt of this user's that placed the order a vendor order id names, or None.

    An amend names an order somebody already placed, and this is what turns
    that name back into the attempt that placed it, so a cancel and its
    placement read as one order's history rather than two unrelated rows. The
    account is part of that name: an order id is unique only within one.

    Some brokers give an order a new id when it is changed, and only the
    replace learned that one. With ``follow_changes`` the answer for it is the
    placement that was changed, and without it None. Whichever call got the id
    last is asked, since an id can come round again.
    """
    if not (vendor_order_id or "").strip() or not (vendor or "").strip():
        return None
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT CASE WHEN action = ANY(%(creating)s) THEN attempt_id
                            WHEN %(follow)s THEN parent_attempt_id END
                  FROM order_attempts AS call
                 WHERE user_id = %(user)s AND vendor = %(vendor)s
                   AND account_ref IS NOT DISTINCT FROM %(account)s
                   AND vendor_order_id = %(order)s
                   AND (action = ANY(%(creating)s) OR {renamed_sql("call")})
                 ORDER BY created_at DESC, attempt_id DESC
                 LIMIT 1
                """,
                {
                    "user": user_id,
                    "vendor": vendor,
                    "account": account_ref,
                    "order": vendor_order_id,
                    "creating": [str(a) for a in CREATING_ACTIONS],
                    "taken": [str(s) for s in TAKEN_STATUSES],
                    "follow": follow_changes,
                },
            )
            row = await cur.fetchone()
    return str(row[0]) if row and row[0] else None


async def latest_attempt_for_confirm_token(
    user_id: str, vendor: str, confirm_token: str, *, account_ref: str | None
) -> str | None:
    """The attempt a confirm answers, at the root of its chain, or None.

    The newest of this user's rows whose answer raised ``confirm_token``,
    whatever its action: a placement, a replace and a cancel can each be held
    for a confirmation. A confirm can itself be answered with the next one, and
    then the row found is that confirm; its parent is the call that started the
    chain, and one step reaches it because every confirm is written already
    linked to that root.
    """
    if not (confirm_token or "").strip() or not (vendor or "").strip():
        return None
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT CASE
                         WHEN action = %s AND parent_attempt_id IS NOT NULL
                         THEN parent_attempt_id
                         ELSE attempt_id
                       END
                  FROM order_attempts
                 WHERE user_id = %s AND vendor = %s
                   AND account_ref IS NOT DISTINCT FROM %s
                   AND route ->> %s = %s
                 ORDER BY created_at DESC, attempt_id DESC
                 LIMIT 1
                """,
                (
                    str(OrderAction.CONFIRM),
                    user_id,
                    vendor,
                    account_ref,
                    CONFIRM_TOKEN_KEY,
                    confirm_token,
                ),
            )
            row = await cur.fetchone()
    return None if row is None else str(row[0])


async def thread_awaits_order(thread_id: str) -> bool:
    """Whether the thread holds an order still waiting on the user's verdict,
    which is what an answer to its pending interrupt would decide."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM order_attempts
                     WHERE thread_id = %s AND status = 'proposed'
                       AND approval_required
                )
                """,
                (thread_id,),
            )
            row = await cur.fetchone()
    return bool(row and row[0])


async def find_open_thread_order(
    thread_id: str,
    vendor_order_id: str,
    *,
    brokerage: str | None = None,
    account_ref: str | None = None,
) -> dict[str, Any] | None:
    """The open order this thread placed, staged or watches under
    ``vendor_order_id``, the latest if the id was used twice: what an order
    wakeup follows. With ``brokerage`` and ``account_ref``, only a row at that
    connection (named or by vendor) and account, since an id is unique only
    within its account. Without them, only an order this thread placed or
    staged: a bare id names one, and a watch under the same id is another
    account's order."""
    actions = WAKEUP_ACTIONS if brokerage is not None else CREATING_ACTIONS
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_COLUMNS} FROM order_attempts
                 WHERE thread_id = %(thread)s AND vendor_order_id = %(order)s
                   AND action = ANY(%(actions)s) AND status = ANY(%(open)s)
                   AND (%(brokerage)s::text IS NULL OR %(brokerage)s IN (server, vendor))
                   AND (%(account)s::text IS NULL OR btrim(account_ref) = %(account)s)
                 ORDER BY created_at DESC
                 LIMIT 1
                """,
                {
                    "thread": thread_id,
                    "order": vendor_order_id,
                    "actions": [str(a) for a in actions],
                    "open": [str(s) for s in OPEN_STATUSES],
                    "brokerage": brokerage,
                    "account": account_ref,
                },
            )
            return row_as_json(await cur.fetchone())
