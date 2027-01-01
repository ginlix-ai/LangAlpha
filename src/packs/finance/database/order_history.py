"""The order ledger as its owner reads it back: one row per order.

``order_attempts`` holds one row per *call*, which is what authorizing them
needs. Read back as it stands, one order is several rows that all say
"filled": a replace, a cancel or a confirm the broker took carries the id of
the order it acted on, and the reconciler settles it to that order's state. So
such a call is read under its order here, and the order's own row is the only
one that says how it stands. A call that failed, or still waits on somebody,
has something of its own to say and keeps its row.

Reads only. Every transition is in ``order_attempts`` and
``order_reconciliation``.
"""

from __future__ import annotations

from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import datetime
from typing import Any, Literal, NamedTuple
from uuid import UUID

from psycopg.rows import dict_row

from src.packs.finance.database.order_attempts import (
    CONFIRM_TOKEN_KEY,
    TAKEN_STATUSES,
    renamed_sql,
    row_as_json,
)
from src.server.pack_api.db import get_db_connection
from src.server.pack_api.wakeup_rows import pending_sql
from src.server.services.brokerage_capabilities import OrderAction
from src.server.services.brokerage_orders import AttemptStatus
from src.server.services.brokerage_orders.models import (
    CREATING_ACTIONS,
    TERMINAL_STATUSES,
    WAKEUP_ACTIONS,
)

PAGE_SIZE = 50
_MAX_PAGE_SIZE = 200

# What the list is filtered by: whether an order can still move and, if not,
# whether it traded. Handed off is its own answer, since the order went on from
# the broker's own app and nothing here knows whether it filled there.
OrderState = Literal["open", "filled", "unfilled", "handed_off"]

# What ``src.server.models.orders`` draws a row from as the ledger holds it;
# ``_SELECT`` adds what the row alone does not know.
_COLUMNS = ", ".join(
    f"call.{column}"
    for column in """
    attempt_id user_id workspace_id thread_id conversation_response_id server
    vendor tool action mode account_ref order_json approval_required
    decided_at decision_message executed_at dispatched_at
    vendor_order_id route action_url parent_attempt_id failure created_at
    unlisted_at plan_id plan rationale
    """.split()
)

_AMENDING = (OrderAction.REPLACE, OrderAction.CANCEL, OrderAction.UNSTAGE)

# A question the broker asked about a change or a cancel, that nothing has
# answered. The sweep reads the order such a call names, finds it as it was and
# writes that state on the call, which says nothing about the question; so the
# call is read as still asking until its token is answered or the order ends. A
# placement is left out: its order being there is the answer.
#
# moomoo also takes a confirm that names the order and no question, which
# answers what was asked before it. Before is when each was sent: a row is
# written when its call is proposed, and an approval can hold one back past
# calls proposed after it.
_ANSWERED = f"""EXISTS (
        SELECT 1 FROM order_attempts AS answer
         WHERE answer.user_id = call.user_id AND answer.vendor = call.vendor
           AND answer.account_ref IS NOT DISTINCT FROM call.account_ref
           AND answer.action = '{OrderAction.CONFIRM}'
           AND (answer.order_json ->> 'target_ref' = call.route ->> '{CONFIRM_TOKEN_KEY}'
                OR (answer.order_json ->> 'target_ref' = call.vendor_order_id
                    AND answer.dispatched_at > call.dispatched_at))
           AND (answer.status = ANY(%(taken)s) OR answer.status = '{AttemptStatus.PENDING_CONFIRM}'))"""
_ASKING = f"""(
    call.action = ANY(%(asked)s) AND NOT (call.status = ANY(%(terminal)s))
    AND call.route ->> '{CONFIRM_TOKEN_KEY}' IS NOT NULL AND NOT {_ANSWERED})"""

# A confirm the broker answered with one more question, since answered too. It
# never learned the order's id, so nothing will settle it, and it is done.
_PASSED_ON = f"""(
    call.action = '{OrderAction.CONFIRM}' AND call.status = '{AttemptStatus.PENDING_CONFIRM}'
    AND call.route ->> '{CONFIRM_TOKEN_KEY}' IS NOT NULL AND {_ANSWERED})"""



def _same_order(order: str, row: str) -> str:
    """``row`` is about the order ``order`` stands for.

    The broker's id ties them, within one account. It can come round again:
    IBKR numbers its instructions from 100 and names no account, so the next
    account's first draft has the last one's id. A change was written with the
    placement it acts on, so it is never about a change of another placement,
    and a placement is an order of its own, never about a change. Anything else
    is about another order where one of the two had ended before the other was
    made.
    """
    return f"""(
        {row}.user_id = {order}.user_id AND {row}.vendor = {order}.vendor
        AND {row}.vendor_order_id = {order}.vendor_order_id
        AND {row}.account_ref IS NOT DISTINCT FROM {order}.account_ref
        AND CASE WHEN {row}.parent_attempt_id IS NOT NULL AND {row}.action = ANY(%(amending)s)
                      AND {order}.action = ANY(%(creating)s)
                 THEN {row}.parent_attempt_id = {order}.attempt_id
                 WHEN {order}.action = '{OrderAction.REPLACE}' AND ({row}.action = ANY(%(creating)s)
                      OR ({row}.parent_attempt_id IS NOT NULL AND {row}.action = ANY(%(amending)s)
                          AND {row}.parent_attempt_id IS DISTINCT FROM {order}.parent_attempt_id))
                 THEN FALSE
                 ELSE COALESCE({order}.completed_at >= {row}.created_at, TRUE)
                      AND COALESCE({row}.completed_at >= {order}.created_at, TRUE) END)"""


# The order's row is the call that placed it or, for one placed
# elsewhere, whichever watch of it was written last. A change that got a new id
# is the row for that id, and speaks for the calls that name it. Read from both
# ends, so a call left out of the list is one its order's row speaks for.
_TOLD_BY_ORDER = f"""
    {_same_order("placed", "call")} AND CASE
        WHEN call.action = ANY(%(amending)s)
            THEN call.status = ANY(%(taken)s) AND (placed.action = ANY(%(owning)s)
                OR ({renamed_sql("placed")} AND call.order_json ->> 'target_ref' = placed.vendor_order_id))
        WHEN call.action = '{OrderAction.WATCH}' THEN placed.action = ANY(%(creating)s) OR (
            placed.action = '{OrderAction.WATCH}'
            AND (placed.updated_at, placed.attempt_id) > (call.updated_at, call.attempt_id))
        ELSE FALSE END
"""

# A confirm only moves the call it answers along, so that call's row speaks for
# it: until the question is answered while it still says it is asking, and after
# once it has moved on.
_TOLD_BY_QUESTIONED = f"""
    call.action = '{OrderAction.CONFIRM}' AND parent.attempt_id IS NOT NULL AND CASE
        WHEN {_ASKING} THEN parent.status = '{AttemptStatus.PENDING_CONFIRM}'
            OR parent.status = ANY(%(terminal)s)
        WHEN call.status = '{AttemptStatus.PENDING_CONFIRM}' THEN TRUE
        ELSE call.status = ANY(%(taken)s) AND parent.status <> '{AttemptStatus.PENDING_CONFIRM}' END
"""

# ``parent`` and ``root`` find the order a call acts on. A confirm's parent is
# the call it answered, which can itself be a cancel or a replace, and then the
# order is that call's parent; every confirm is written linked to the root of
# its chain, so one step further is enough. One that named only an order placed
# elsewhere was written with no parent, and answered the last question asked
# about that order before it was sent.
#
# ``further`` is the most any other call on the same order saw filled, where
# that is past what the order's own row knows. A broker can report a fill only
# in its answer to the cancel, and drop the order from its list before a read.
# Every report is of the order's running total, so the largest one stands and
# they are never added up; its price and fees go with it.
#
# ``settled`` is how the order ended, where a watch of it, or the change that got
# it a new id, says it has not. A watch nothing waits on is no longer read, and a
# broker can stop answering for an id once its order ends: a cancel sent since is
# then the only row that learns the order is over.
_FROM = f"""
    order_attempts AS call
    LEFT JOIN order_attempts AS parent
      ON parent.user_id = call.user_id AND parent.attempt_id = COALESCE(call.parent_attempt_id, (
        SELECT asked.attempt_id FROM order_attempts AS asked
         WHERE call.action = '{OrderAction.CONFIRM}' AND call.parent_attempt_id IS NULL
           AND asked.user_id = call.user_id AND asked.vendor = call.vendor
           AND asked.vendor_order_id = call.order_json ->> 'target_ref'
           AND asked.account_ref IS NOT DISTINCT FROM call.account_ref
           AND asked.route ->> '{CONFIRM_TOKEN_KEY}' IS NOT NULL
           AND asked.dispatched_at < call.dispatched_at
         ORDER BY asked.dispatched_at DESC LIMIT 1))
    LEFT JOIN order_attempts AS root
      ON root.attempt_id = parent.parent_attempt_id AND root.user_id = call.user_id
    LEFT JOIN LATERAL (
        SELECT other.filled_qty, other.avg_fill_price, other.fees
          FROM order_attempts AS other
         WHERE (call.action = ANY(%(owning)s) OR {renamed_sql("call")})
           AND {_same_order("call", "other")}
           AND other.filled_qty > COALESCE(call.filled_qty, 0)
         ORDER BY other.filled_qty DESC, other.updated_at DESC LIMIT 1
    ) AS further ON TRUE
    LEFT JOIN LATERAL (
        SELECT other.status, other.completed_at
          FROM order_attempts AS other
         WHERE (call.action = '{OrderAction.WATCH}' OR {renamed_sql("call")})
           AND NOT (call.status = ANY(%(terminal)s))
           AND {_same_order("call", "other")}
           AND other.status = ANY(%(taken)s) AND other.status = ANY(%(terminal)s)
         ORDER BY other.updated_at DESC LIMIT 1
    ) AS settled ON TRUE
"""
_STATUS = "COALESCE(settled.status, call.status)"
_TARGET = "COALESCE(root.order_json, parent.order_json)"
_FILLED = "COALESCE(further.filled_qty, call.filled_qty)"

# A watch is read back only while a wakeup waits on it. Once none does, its
# status is only how the order stood then, unless something else still reads
# the same order: another thread's watch, or a change or cancel sent since.
_FOLLOWING = f"""order_attempts AS live
         WHERE {_same_order("call", "live")}
           AND NOT (live.status = ANY(%(terminal)s))
           AND CASE WHEN live.action = '{OrderAction.WATCH}' THEN EXISTS (
                   SELECT 1 FROM wakeups AS w WHERE w.attempt_id = live.attempt_id AND {pending_sql("w")})
               ELSE live.status = ANY(%(taken)s) END"""
_FOLLOWED = f"EXISTS (SELECT 1 FROM {_FOLLOWING})"
_IS_OPEN = f"""(NOT ({_STATUS} = ANY(%(terminal)s)) AND NOT {_PASSED_ON}
    AND (COALESCE(call.action, '') <> '{OrderAction.WATCH}' OR {_FOLLOWED}))"""

# The call a watched order was last heard of through, among those that keep it
# followed. It can be on another connection than the watch.
_HEARD = f"""LATERAL (
        SELECT live.server, live.updated_at FROM {_FOLLOWING}
           AND call.action = '{OrderAction.WATCH}'
         ORDER BY live.updated_at DESC, live.attempt_id LIMIT 1)"""

# A fill is a fact however the order ended: one cancelled with 40 of 100 done
# bought 40.
_STATE: dict[OrderState, str] = {
    "open": _IS_OPEN,
    "filled": f"""({_STATUS} = '{AttemptStatus.FILLED}' OR (
        {_STATUS} = ANY(%(terminal)s) AND {_STATUS} <> '{AttemptStatus.HANDED_OFF}'
        AND {_FILLED} > 0))""",
    "unfilled": f"""({_STATUS} = ANY(%(terminal)s)
        AND {_STATUS} NOT IN ('{AttemptStatus.FILLED}', '{AttemptStatus.HANDED_OFF}')
        AND COALESCE({_FILLED}, 0) = 0)""",
    "handed_off": f"{_STATUS} = '{AttemptStatus.HANDED_OFF}'",
}

_SELECT = f"""
    SELECT {_COLUMNS},
           CASE WHEN settled.status IS NULL AND {_ASKING} THEN '{AttemptStatus.PENDING_CONFIRM}'
                WHEN {_PASSED_ON} THEN '{AttemptStatus.SUBMITTED}' ELSE {_STATUS} END AS status,
           COALESCE(settled.completed_at, call.completed_at) AS completed_at,
           {_FILLED} AS filled_qty,
           CASE WHEN further.filled_qty IS NULL THEN call.avg_fill_price
                ELSE further.avg_fill_price END AS avg_fill_price,
           CASE WHEN further.filled_qty IS NULL THEN call.fees ELSE further.fees END AS fees,
           {_IS_OPEN} AS is_open, {_TARGET} AS target_order_json,
           GREATEST(call.updated_at, heard.updated_at) AS updated_at,
           COALESCE(heard.server, call.server) AS read_server
      FROM {_FROM} LEFT JOIN {_HEARD} AS heard ON TRUE
"""

# An edit can reuse a turn number. Resolve the original response only for the
# rows on this page, so a replacement is never highlighted as the trade.
#
# ``placed`` is read again from the ledger: the page's status is the one shown,
# and a call the list left out has to be found under the order that spoke for it.
_READ = f"""
    SELECT page.*,
           (SELECT r.turn_index FROM conversation_responses AS r
             WHERE r.conversation_response_id = page.conversation_response_id
               AND r.conversation_thread_id = page.thread_id) AS turn_index,
           (SELECT jsonb_agg(jsonb_build_object(
                       'attempt_id', call.attempt_id, 'action', call.action,
                       'order_json', call.order_json, 'dispatched_at', call.dispatched_at,
                       'plan', call.plan, 'rationale', call.rationale
                   ) ORDER BY call.dispatched_at, call.created_at, call.attempt_id)
              FROM order_attempts AS placed JOIN order_attempts AS call ON {_TOLD_BY_ORDER}
             WHERE placed.attempt_id = page.attempt_id
               AND call.action = ANY(%(amending)s) AND NOT {_ASKING}) AS amendments
      FROM page
"""

_PARAMS: dict[str, Any] = {
    "terminal": [str(s) for s in TERMINAL_STATUSES],
    "amending": [str(a) for a in _AMENDING],
    "asked": [str(a) for a in (*_AMENDING, OrderAction.CONFIRM)],
    "owning": [str(a) for a in WAKEUP_ACTIONS],
    "taken": [str(s) for s in TAKEN_STATUSES],
    "creating": [str(a) for a in CREATING_ACTIONS],
}


class Keyset(NamedTuple):
    """The last row of a page, in the terms the list is ordered by."""

    is_open: bool
    created_at: datetime
    attempt_id: str


def decode_cursor(cursor: str | None) -> Keyset | None:
    """The keyset a cursor names, or None for none.

    The token is base64url because the timestamp in it carries a ``+`` for its
    UTC offset, and an unencoded ``+`` in a query string arrives as a space.
    Malformed raises instead of falling back to no keyset: serving page one
    again for a cursor the caller believed in is an infinite loop, not an error
    they can see.
    """
    if not cursor:
        return None
    try:
        raw = urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        is_open, created, attempt_id = raw.split("|")
        return Keyset(
            {"1": True, "0": False}[is_open],
            datetime.fromisoformat(created),
            str(UUID(attempt_id)),
        )
    except (KeyError, ValueError) as exc:
        raise ValueError("malformed cursor") from exc


def encode_cursor(last: Keyset) -> str:
    raw = f"{int(last.is_open)}|{last.created_at.isoformat()}|{last.attempt_id}"
    return urlsafe_b64encode(raw.encode()).decode().rstrip("=")


async def list_orders(
    user_id: str,
    *,
    vendor: str | None = None,
    mode: str | None = None,
    state: OrderState | None = None,
    asset_class: str | None = None,
    symbol: str | None = None,
    cursor: str | None = None,
    limit: int = PAGE_SIZE,
) -> tuple[list[dict[str, Any]], str | None]:
    """One page of a user's orders, plus the next cursor.

    The ones that can still move come first, then the rest, each newest first:
    an order can rest for weeks, and a page of today's would leave it out.
    Keyset rather than OFFSET, since a row inserted mid-scroll would otherwise
    shift every page after it.
    """
    limit = max(1, min(int(limit or PAGE_SIZE), _MAX_PAGE_SIZE))
    after = decode_cursor(cursor)
    where = [
        "call.user_id = %(user)s",
        f"""({_ASKING} OR NOT EXISTS (
            SELECT 1 FROM order_attempts AS placed WHERE {_TOLD_BY_ORDER}))""",
        f"({_TOLD_BY_QUESTIONED}) IS NOT TRUE",
    ]
    if vendor:
        where.append("call.vendor = %(vendor)s")
    if mode:
        where.append("call.mode = %(mode)s")
    if state:
        where.append(_STATE[state])
    if asset_class:
        # An amend names no instrument, so its class is its order's.
        where.append(f"COALESCE({_TARGET}, call.order_json) ->> 'asset_class' = %(asset_class)s")
    if symbol:
        # An option goes by its underlying, as a reader asks for it, and a
        # combo by its legs': a symbol, or a code such as
        # ``US.AAPL260116C00150000``. Legs that give only the vendor's contract
        # ids name no ticker to match.
        where.append(
            f"""(%(symbol)s IN (
                COALESCE({_TARGET}, call.order_json) #>> '{{instrument,symbol}}',
                COALESCE({_TARGET}, call.order_json) #>> '{{instrument,underlying}}',
                COALESCE({_TARGET}, call.order_json) #>> '{{instrument,pair}}')
                OR EXISTS (
                    SELECT 1 FROM jsonb_path_query(
                        COALESCE({_TARGET}, call.order_json), '$.instrument.legs[*]') AS leg
                     WHERE %(symbol)s IN (
                        leg ->> 'symbol',
                        regexp_replace(
                            regexp_replace(leg ->> 'code', '^[^.]+[.]', ''),
                            '[0-9]{{6}}[CP][0-9]+$', ''))))"""
        )
    if after:
        where.append(
            f"({_IS_OPEN}, call.created_at, call.attempt_id)"
            " < (%(is_open)s, %(created_at)s, %(attempt_id)s)"
        )
    async with get_db_connection() as conn:
        async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
            # The planner prices every row's lookups as if each were a scan, and
            # past that price Postgres compiles the statement first: a second of
            # compiling for 60 ms of reading, at 10,000 calls.
            await cur.execute("SET LOCAL jit = off")
            await cur.execute(
                f"""
                WITH page AS (
                    {_SELECT}
                     WHERE {" AND ".join(where)}
                     ORDER BY is_open DESC, call.created_at DESC, call.attempt_id DESC
                     LIMIT %(limit)s
                )
                {_READ}
                ORDER BY page.is_open DESC, page.created_at DESC, page.attempt_id DESC
                """,
                {
                    **_PARAMS,
                    "user": user_id,
                    "vendor": vendor,
                    "mode": mode,
                    "asset_class": asset_class,
                    "symbol": symbol,
                    "limit": limit + 1,
                    **(after._asdict() if after else {}),
                },
            )
            rows: list[dict[str, Any]] = [row_as_json(row) for row in await cur.fetchall()]  # type: ignore[misc]
    if len(rows) <= limit:
        return rows, None
    last = rows[limit - 1]
    return rows[:limit], encode_cursor(
        Keyset(last["is_open"], last["created_at"], last["attempt_id"])
    )


async def get_order(user_id: str, attempt_id: str) -> dict[str, Any] | None:
    """One attempt of this user's as the list reads it, whichever call it was."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH page AS (
                    {_SELECT}
                     WHERE call.attempt_id = %(attempt)s AND call.user_id = %(user)s
                )
                {_READ}
                """,
                {**_PARAMS, "attempt": attempt_id, "user": user_id},
            )
            return row_as_json(await cur.fetchone())


async def order_facets(user_id: str) -> dict[str, Any]:
    """The values each filter takes across everything the user ever ordered.

    Off the whole ledger, since a page can say what it holds and never what it
    lacks: a broker used only last year would have no filter to find it by.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COALESCE(array_agg(DISTINCT vendor), '{}') AS vendors,
                       COALESCE(array_agg(DISTINCT mode) FILTER (WHERE mode IS NOT NULL), '{}') AS modes,
                       COALESCE(array_agg(DISTINCT order_json ->> 'asset_class')
                           FILTER (WHERE order_json ->> 'asset_class' IS NOT NULL
                                   AND parent_attempt_id IS NULL), '{}') AS asset_classes,
                       COALESCE(bool_or(status = 'handed_off'), FALSE) AS handed_off
                  FROM order_attempts WHERE user_id = %s
                """,
                (user_id,),
            )
            return await cur.fetchone()  # type: ignore[return-value]
