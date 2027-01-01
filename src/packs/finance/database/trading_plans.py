"""Storage for trading plans, and the one place an order is held to them.

Every transition is a guarded ``UPDATE``, as the order ledger's are. Whether a
plan covers an order is asked and answered under the user's approval lock, in
the transaction that writes the order's attempt: two orders judged side by side
would each find the same room left in the plan.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from psycopg.rows import dict_row

from src.packs.finance.trading_plans import (
    MAY_SHORT,
    NEVER_OUT,
    SIZED,
    WITHDRAWING,
    Miss,
    OrderChain,
    PlacedCall,
    PlanStatus,
    PlanTerms,
    Used,
    used_by,
    why_not,
)
from src.server.pack_api.db import SafeJson, get_db_connection, strip_pg_nul_str
from src.server.services.brokerage_capabilities import OrderAction, OrderMode
from src.server.services.brokerage_orders import AttemptStatus, BrokerOrder, adapter_for

logger = logging.getLogger(__name__)

_COLUMNS = """
    plan_id, user_id, workspace_id, thread_id, name, reason, mode, terms,
    proposed_terms, expires_at, status, status_reason, decision_message,
    decided_at, created_at, updated_at, files
"""

#: The most ended plans one listing reads, newest first. One an order can still
#: go out under is always listed, since the list is where the user stops it.
_ENDED_LISTED = 100

# Salted so the key cannot collide with another per-user lock.
_APPROVAL_LOCK_KEY_PREFIX = "orders:approval:"


async def lock_order_approval(cur, user_id: str) -> None:
    """The lock between whatever decides that an order may go out unasked (a
    level, a switch, a plan and what is left of it) and the order that does;
    it holds until the transaction ends."""
    await cur.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (_APPROVAL_LOCK_KEY_PREFIX + user_id,),
    )


def plan_mode(mode: object) -> str:
    """The kind of money a plan is written for: an instruction staged at the
    brokerage is real money's."""
    return "paper" if mode == OrderMode.PAPER else "live"


def _row(row: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {k: (str(v) if isinstance(v, UUID) else v) for k, v in row.items()}


# -- a plan's life -----------------------------------------------------------


async def propose_plan(
    *,
    user_id: str,
    message_id: str,
    tool_call_id: str,
    name: str,
    reason: str,
    terms: PlanTerms,
    workspace_id: str | None,
    thread_id: str | None,
    run_id: str | None,
    files: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Write the plan one call proposes, or return the one already there: the
    node that proposes runs again on every resume.

    Its limits start with short sales off, whatever was asked: only the user
    turns them on.
    """
    asked = terms.to_json()
    stored = {**asked, "allow_short": False}
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                INSERT INTO trading_plans
                    (user_id, message_id, tool_call_id, name, reason, mode, terms,
                     proposed_terms, expires_at, workspace_id, thread_id,
                     conversation_response_id, files)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT ON CONSTRAINT trading_plans_call_key
                DO UPDATE SET updated_at = trading_plans.updated_at
                RETURNING {_COLUMNS}
                """,
                (
                    user_id,
                    strip_pg_nul_str(message_id),
                    strip_pg_nul_str(tool_call_id),
                    strip_pg_nul_str(name),
                    strip_pg_nul_str(reason),
                    terms.mode,
                    SafeJson(stored),
                    SafeJson(asked),
                    terms.expires_at,
                    workspace_id,
                    thread_id,
                    run_id,
                    SafeJson(list(files)) if files else None,
                ),
            )
            return _row(await cur.fetchone())  # type: ignore[return-value]


async def edit_plan(
    user_id: str, plan_id: str, terms: PlanTerms
) -> dict[str, Any] | None:
    """Change the limits of a plan still waiting on the user, None once it is
    not: what a user approved is never changed under them."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE trading_plans
                   SET terms = %s, expires_at = %s, updated_at = NOW()
                 WHERE plan_id = %s AND user_id = %s AND status = 'proposed'
                   AND mode = %s
                RETURNING {_COLUMNS}
                """,
                (SafeJson(terms.to_json()), terms.expires_at, plan_id, user_id, terms.mode),
            )
            return _row(await cur.fetchone())


async def move_plan(
    user_id: str,
    plan_id: str,
    to: PlanStatus,
    *,
    reason: str | None = None,
    message: str | None = None,
    approved: PlanTerms | None = None,
) -> dict[str, Any] | None:
    """Take a plan to ``to``, or None when it is not in a state that leads there.

    ``approved`` is the user's yes to a proposal, with the limits they had on
    screen: those come into force, whatever was saved to the plan since.

    Under the approval lock, so an order judged under the plan either has its
    attempt written before the plan stops, and is refused here if it has not
    left, or is judged after and finds it stopped. A plan becomes active only
    at a level that takes plans, which is read here and not where it was
    proposed: the user may have changed it while the card waited.
    """
    from src.packs.finance.database.order_attempts import refuse_plan_attempts
    from src.packs.finance.database.trading_permission import read_levels

    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await lock_order_approval(cur, user_id)
            if to is PlanStatus.ACTIVE:
                await cur.execute(
                    "SELECT mode FROM trading_plans WHERE plan_id = %s AND user_id = %s",
                    (plan_id, user_id),
                )
                found = await cur.fetchone()
                levels = await read_levels(cur, user_id)
                if found is None or not levels.of(found["mode"]).takes_plans:
                    return None
            decides = to in (PlanStatus.ACTIVE, PlanStatus.REJECTED, PlanStatus.REFUSED)
            await cur.execute(
                f"""
                UPDATE trading_plans
                   SET status = %(to)s,
                       status_reason = %(reason)s,
                       terms = COALESCE(%(terms)s::jsonb, terms),
                       expires_at = CASE WHEN %(terms)s::jsonb IS NULL THEN expires_at
                                         ELSE %(expires)s END,
                       decision_message = COALESCE(%(message)s, decision_message),
                       decided_at = CASE WHEN %(decides)s
                                         THEN COALESCE(decided_at, NOW()) ELSE decided_at END,
                       updated_at = NOW()
                 WHERE plan_id = %(plan)s AND user_id = %(user)s
                   AND status = ANY(%(from)s)
                   AND mode = COALESCE(%(mode)s, mode)
                RETURNING {_COLUMNS}
                """,
                {
                    "to": str(to),
                    "reason": reason,
                    "message": strip_pg_nul_str(message),
                    "decides": decides,
                    "plan": plan_id,
                    "user": user_id,
                    "from": [str(s) for s in _LEADS_FROM[to]]
                    if approved is None
                    else [str(PlanStatus.PROPOSED)],
                    "terms": SafeJson(approved.to_json()) if approved else None,
                    "expires": approved.expires_at if approved else None,
                    "mode": approved.mode if approved else None,
                },
            )
            row = _row(await cur.fetchone())
            if row is not None and to in (PlanStatus.PAUSED, PlanStatus.STOPPED):
                await refuse_plan_attempts(user_id, [plan_id], conn=conn)
            return row


_LEADS_FROM = {
    PlanStatus.ACTIVE: (PlanStatus.PROPOSED, PlanStatus.PAUSED),
    PlanStatus.PAUSED: (PlanStatus.ACTIVE,),
    PlanStatus.STOPPED: (PlanStatus.ACTIVE, PlanStatus.PAUSED),
    PlanStatus.REJECTED: (PlanStatus.PROPOSED,),
    PlanStatus.REFUSED: (PlanStatus.PROPOSED,),
}


async def pause_plans(user_id: str, mode: str, *, conn) -> list[str]:
    """Pause the user's active plans for ``mode``: they moved to a level that
    takes none. Only the user puts one back, so raising the level again later
    revives nothing they have forgotten. Run under the approval lock, in the
    write that changes the level."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            UPDATE trading_plans
               SET status = 'paused', status_reason = 'level', updated_at = NOW()
             WHERE user_id = %s AND mode = %s AND status = 'active'
            RETURNING plan_id
            """,
            (user_id, mode),
        )
        return [str(row["plan_id"]) for row in await cur.fetchall()]


async def refuse_proposed_plans(
    where: str, params: Sequence[Any], reason: str, *, conn=None
) -> list[str]:
    """End the plans ``where`` names that no answer can reach any more, so no
    later answer brings one into force. ``where`` is this package's own SQL."""
    async with get_db_connection(conn) as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE trading_plans p
                   SET status = 'refused', status_reason = %s,
                       decided_at = NOW(), updated_at = NOW()
                 WHERE p.status = 'proposed' AND {where}
                RETURNING p.plan_id
                """,
                (reason, *params),
            )
            refused = [str(row["plan_id"]) for row in await cur.fetchall()]
    if refused:
        logger.info("[PLANS] %s: refused proposed plans %s", reason, refused)
    return refused


# -- reading them ------------------------------------------------------------


async def get_plan(user_id: str, plan_id: str) -> dict[str, Any] | None:
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_COLUMNS} FROM trading_plans WHERE plan_id = %s AND user_id = %s",
                (plan_id, user_id),
            )
            row = _row(await cur.fetchone())
            return (await _with_used(cur, [row]))[0] if row else None


async def plan_row(cur, plan_id: str) -> dict[str, Any] | None:
    """A plan as stored, in the caller's transaction."""
    await cur.execute(
        f"SELECT {_COLUMNS} FROM trading_plans WHERE plan_id = %s", (plan_id,)
    )
    return _row(await cur.fetchone())


async def find_plan(
    user_id: str, message_id: str, tool_call_id: str
) -> dict[str, Any] | None:
    """The plan one call proposed, by the key a proposal conflicts on."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_COLUMNS} FROM trading_plans
                 WHERE user_id = %s AND message_id = %s AND tool_call_id = %s
                """,
                (user_id, strip_pg_nul_str(message_id), strip_pg_nul_str(tool_call_id)),
            )
            return _row(await cur.fetchone())


async def list_plans(
    user_id: str,
    statuses: Collection[PlanStatus],
    *,
    workspace_id: str | None = None,
) -> list[dict[str, Any]]:
    """The user's plans in ``statuses``, newest first, each with what its
    orders have ``used``. With ``workspace_id``, those that hold there."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_COLUMNS} FROM trading_plans
                 WHERE user_id = %(user)s AND status = ANY(%(statuses)s)
                   AND (%(workspace)s::uuid IS NULL OR {_HOLDS_IN})
                   AND (status IN ('active', 'paused') OR plan_id IN (
                          SELECT plan_id FROM trading_plans
                           WHERE user_id = %(user)s
                             AND status NOT IN ('active', 'paused')
                           ORDER BY created_at DESC, plan_id LIMIT {_ENDED_LISTED}))
                 ORDER BY created_at DESC, plan_id
                """,
                {
                    "user": user_id,
                    "statuses": [str(s) for s in statuses],
                    "workspace": workspace_id,
                },
            )
            rows = [_row(row) for row in await cur.fetchall()]
            return await _with_used(cur, rows)


#: The clock's time, not the transaction's: one that waited for the lock may
#: have started before the plan ran out.
_IN_FORCE = """(status = 'active'
                AND (expires_at IS NULL OR expires_at > clock_timestamp()))"""

#: A plan holds where it was approved unless the user widened it. A plan with
#: no workspace of its own holds in none until they do.
_HOLDS_IN = """(NOT COALESCE((terms ->> 'this_workspace_only')::boolean, TRUE)
                 OR workspace_id = %(workspace)s::uuid)"""


async def _with_used(cur, rows: list[Any]) -> list[dict[str, Any]]:
    chains = await _chains(cur, [row["plan_id"] for row in rows])
    return [{**row, "used": used_by(chains[row["plan_id"]])} for row in rows]


async def _chains(cur, plan_ids: Sequence[str]) -> dict[str, list[OrderChain]]:
    """Every order each plan let out, or let a change to out, with all of its
    changes, whoever approved them: a user who approves a larger size by hand
    has used that much more of the plan."""
    chains: dict[str, list[OrderChain]] = defaultdict(list)
    if not plan_ids:
        return chains
    await cur.execute(
        """
        SELECT mine.of_plan, mine.root_id, a.attempt_id, a.parent_attempt_id,
               a.plan_id, a.action, a.status, a.order_json, a.vendor_order_id,
               a.filled_qty, a.avg_fill_price, a.fill_final
          FROM (SELECT DISTINCT plan_id AS of_plan,
                       COALESCE(parent_attempt_id, attempt_id) AS root_id
                  FROM order_attempts
                 WHERE plan_id = ANY(%(plans)s::uuid[]) AND action = ANY(%(sized)s)
               ) mine
          JOIN order_attempts a
            ON a.attempt_id = mine.root_id OR a.parent_attempt_id = mine.root_id
         WHERE a.action = ANY(%(sized)s)
         ORDER BY a.parent_attempt_id NULLS FIRST, a.created_at, a.attempt_id
        """,
        {"plans": list(plan_ids), "sized": [str(a) for a in SIZED]},
    )
    found: dict[tuple[str, str], list[PlacedCall]] = defaultdict(list)
    for row in await cur.fetchall():
        found[str(row["of_plan"]), str(row["root_id"])].append(PlacedCall.from_row(row))
    for (plan_id, _), calls in found.items():
        if any(call.plan_id == plan_id and call.took for call in calls):
            chains[plan_id].append(OrderChain(tuple(calls)))
    return chains


async def _chain_of(cur, user_id: str, root_id: str | None) -> OrderChain | None:
    """The order a change names with the changes before it, None when the
    ledger does not hold it."""
    if not root_id:
        return None
    await cur.execute(
        """
        SELECT attempt_id, parent_attempt_id, plan_id, action, status, order_json,
               vendor_order_id, filled_qty, avg_fill_price, fill_final
          FROM order_attempts
         WHERE user_id = %(user)s AND action = ANY(%(sized)s)
           AND (attempt_id = %(root)s::uuid OR parent_attempt_id = %(root)s::uuid)
         ORDER BY parent_attempt_id NULLS FIRST, created_at, attempt_id
        """,
        {"user": user_id, "root": root_id, "sized": [str(a) for a in SIZED]},
    )
    calls = tuple(PlacedCall.from_row(row) for row in await cur.fetchall())
    return OrderChain(calls) if calls and calls[0].attempt_id == str(root_id) else None


# -- whether one covers an order ---------------------------------------------


@dataclass(frozen=True)
class Held:
    """How much of what an order sells its account holds free to sell, by the
    brokerage's own answer, and when that was asked for."""

    free: Decimal
    asked_at: datetime
    #: The size of the order a change is to, as the brokerage has it. None for
    #: an order of its own, and for one the brokerage did not list.
    resting: Decimal | None = None


@dataclass(frozen=True)
class Answer:
    """What the user's plans say about an order: the ``plan`` that lets it
    out, or the one that came closest and the ``miss`` that stopped it."""

    plan_id: str
    name: str
    miss: Miss | None = None
    #: The order as it would stand, where knowing what is held of it could
    #: still let it out.
    sells: BrokerOrder | None = None
    #: When what let it out was read, for a sell that rests on what is held.
    held_at: datetime | None = None

    def to_json(self) -> dict[str, Any]:
        said: dict[str, Any] = {"plan_id": self.plan_id, "name": self.name}
        if self.miss is not None:
            said["miss"] = {"code": self.miss.code, "params": self.miss.params}
        if self.held_at is not None:
            said["held_at"] = self.held_at.isoformat()
        return said


async def ask_plans(
    cur,
    *,
    user_id: str,
    workspace_id: str | None,
    server: str | None,
    action: str | None,
    order: BrokerOrder | None,
    parent_id: str | None,
    held: Held | None = None,
) -> Answer | None:
    """Whether one of the user's plans covers this order whole; None with no
    plan to ask. The answer that lets an order out is asked for under
    :func:`lock_order_approval`.

    Only a call whose size the plan can count is judged by its limits. A
    cancellation goes out where the order it takes back went out under a plan
    still in force, and anything else a brokerage takes, its own confirmation
    of an order included, is the user's to answer.
    """
    if order is None or not workspace_id:
        return None
    if action in WITHDRAWING:
        return await _takes_back(cur, user_id, workspace_id, parent_id)
    if action not in SIZED:
        return None
    await cur.execute(
        f"""
        SELECT plan_id, name, terms FROM trading_plans
         WHERE user_id = %(user)s AND mode = %(mode)s AND {_IN_FORCE} AND {_HOLDS_IN}
         ORDER BY created_at, plan_id
        """,
        {"user": user_id, "mode": plan_mode(order.mode), "workspace": workspace_id},
    )
    plans = [_row(row) for row in await cur.fetchall()]
    if not plans:
        return None
    this = PlacedCall(
        attempt_id="",
        action=str(action),
        status=AttemptStatus.APPROVED,
        order=order,
        parent_id=parent_id,
    )
    chain, before = OrderChain((this,)), None
    if action == OrderAction.REPLACE:
        before = await _chain_of(cur, user_id, parent_id)
        if before is None or before.undecided:
            return Answer(plans[0]["plan_id"], plans[0]["name"], Miss("unread", 0))
        chain = OrderChain((*before.calls, this))
    asked = chain.stands.model_copy(
        update={"mode": order.mode, "account_ref": order.account_ref}
    )
    chains = await _chains(cur, [plan["plan_id"] for plan in plans])
    closes = await _closes(cur, user_id, asked, chain, before, held)
    nearest: Answer | None = None
    for plan in plans:
        others = [c for c in chains[plan["plan_id"]] if c.root_id != chain.root_id]
        terms, after = PlanTerms.model_validate(plan["terms"]), used_by([*others, chain])
        miss = why_not(
            terms,
            asked,
            brokerage=server,
            after=after,
            # What the user let out by hand may have been a short sale they
            # meant, which a change to it would go on with.
            closes=closes
            and (before is None or all(c.plan_id == plan["plan_id"] for c in before.calls if c.took)),
        )
        unsure = miss is not None and miss.code == MAY_SHORT and held is None
        rests = miss is None and held is not None and not terms.allow_short
        answer = Answer(
            plan["plan_id"],
            plan["name"],
            miss,
            sells=asked if unsure else None,
            held_at=held.asked_at if rests else None,
        )
        if miss is None:
            return answer
        if nearest is None or miss.rank > nearest.miss.rank:
            nearest = answer
    return nearest


#: Approved, and not yet the brokerage's to count.
_UNSENT = (
    AttemptStatus.APPROVED,
    AttemptStatus.SUBMITTING,
    AttemptStatus.PENDING_CONFIRM,
)

#: How far behind an answer about holdings may be the orders sent before it.
_LAG = "5 seconds"


async def _closes(
    cur,
    user_id: str,
    asked: BrokerOrder,
    chain: OrderChain,
    before: OrderChain | None,
    held: Held | None,
) -> bool:
    """Whether a sell is known to give up only what its account holds.

    What is ``held`` was read before the lock, so sells the brokerage may not
    have counted by then come off it here.
    """
    if asked.side != "sell":
        return False
    vendor = adapter_for(asked.vendor)
    if vendor is None:
        return False
    if vendor.sells_only_what_is_held(chain.calls[0].order):
        return True
    if held is None or asked.qty is None or asked.instrument is None:
        return False
    # The order being changed keeps its own hold on what it sells, as far as
    # the ledger and the brokerage both have it: either may have missed an edit.
    kept = Decimal(0)
    if before is not None and before.stands.qty is not None and held.resting is not None:
        kept = min(before.stands.qty, held.resting)
    if (more := asked.qty - kept) <= 0:
        return True
    await cur.execute(
        """
        SELECT COALESCE(SUM((order_json ->> 'qty')::numeric), 0) AS qty,
               COALESCE(BOOL_OR(action <> %(place)s OR order_json ->> 'qty' IS NULL), FALSE)
                   AS unclear
          FROM order_attempts
         WHERE user_id = %(user)s AND vendor = %(vendor)s AND account_ref = %(account)s
           AND action = ANY(%(sized)s)
           AND (status = ANY(%(unsent)s)
                OR (NOT status = ANY(%(never)s)
                    AND updated_at > %(asked_at)s::timestamptz - %(lag)s::interval))
           AND (action <> %(place)s
                OR (order_json ->> 'side' = 'sell'
                    AND order_json -> 'instrument' = %(instrument)s::jsonb))
        """,
        {
            "user": user_id,
            "vendor": asked.vendor,
            "account": asked.account_ref,
            "sized": [str(a) for a in SIZED],
            "place": str(OrderAction.PLACE),
            "unsent": [str(s) for s in _UNSENT],
            "never": [str(s) for s in NEVER_OUT],
            "asked_at": held.asked_at,
            "lag": _LAG,
            "instrument": SafeJson(asked.instrument.to_json()),
        },
    )
    unseen = await cur.fetchone()
    return not unseen["unclear"] and more <= held.free - unseen["qty"]


async def _takes_back(
    cur, user_id: str, workspace_id: str, parent_id: str | None
) -> Answer | None:
    """The plan the order went out under, while it holds here."""
    if not parent_id:
        return None
    await cur.execute(
        f"""
        SELECT plan_id, name FROM trading_plans
         WHERE plan_id = (SELECT plan_id FROM order_attempts
                           WHERE attempt_id = %(order)s AND user_id = %(user)s)
           AND {_IN_FORCE} AND {_HOLDS_IN}
        """,
        {"order": parent_id, "user": user_id, "workspace": workspace_id},
    )
    row = _row(await cur.fetchone())
    return Answer(row["plan_id"], row["name"]) if row else None


async def plan_in_force(cur, plan_id: str) -> bool:
    """Whether the plan an order was let out under still lets it out. Its
    limits need no second look: they are never changed once approved, and the
    order has held its own room in them since it was judged."""
    await cur.execute(
        f"SELECT 1 FROM trading_plans WHERE plan_id = %s AND {_IN_FORCE}",
        (plan_id,),
    )
    return await cur.fetchone() is not None


async def plan_left(plan_id: str) -> tuple[PlanTerms, Used] | None:
    """A plan's limits and what its orders have taken, for the note an order's
    result ends with."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT terms FROM trading_plans WHERE plan_id = %s", (plan_id,))
            row = await cur.fetchone()
            if row is None:
                return None
            chains = await _chains(cur, [plan_id])
            return PlanTerms.model_validate(row["terms"]), used_by(chains[plan_id])


async def thread_awaits_plan(thread_id: str) -> bool:
    """Whether the thread holds a plan still waiting on the user, which an
    answer to its pending interrupt would decide."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT EXISTS (SELECT 1 FROM trading_plans "
                "WHERE thread_id = %s AND status = 'proposed')",
                (thread_id,),
            )
            row = await cur.fetchone()
    return bool(row and row[0])
