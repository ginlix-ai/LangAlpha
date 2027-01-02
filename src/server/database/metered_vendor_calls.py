"""The relay's record of paid vendor calls, from the hold at admission to the
charge on a thread.

Postgres rather than Redis, unlike the file mount's per-call reports, because
a row here is money owed: losing one to a cache eviction is unbilled usage.
A row is collected (``collected_at``) in the transaction that writes its
usage row, so it is charged exactly once, at the ``credits`` it stores: its
units priced at the price per unit times the ``rate`` it was admitted at.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from decimal import Decimal
from typing import Any, NamedTuple

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import advisory_key

logger = logging.getLogger(__name__)

# How much earlier than the balance read a charge still counts against it.
# ``collected_at`` is stamped by the charging transaction's last statement,
# so a charge is visible to the auth service within one commit of its stamp;
# this covers that commit, the round trip carrying the read's age here, and
# the skew between the clocks of the worker that read and the one reserving.
_READ_MARGIN_S = 1.0

# Float slack on a comparison in credits: a price like 0.001 a unit has no
# exact binary form, so a call that fits the balance exactly would otherwise
# be refused by a rounding error.
_CREDITS_SLACK = 1e-9
# A page may spend its daily limit to the last credit, where ``_fit`` leaves
# some of a balance over.
_TO_THE_LAST = 1e-6

# A row as charged: what it cost, and the thread it lands on with that
# thread's workspace, NULL when the thread is unknown or gone.
_CHARGED = """
    RETURNING m.id, m.vendor, m.tool, m.vendor_credits::float AS vendor_credits,
              m.credits, m.call_id,
              m.thread_id::text AS thread_id,
              (SELECT t.workspace_id::text FROM conversation_threads t
               WHERE t.conversation_thread_id = m.thread_id) AS thread_workspace_id
"""


def _priced(units: str, price: str) -> str:
    """SQL pricing ``units`` vendor units of row ``m`` in our credits, as
    every row is priced: whole units, at ``price`` a unit, at the row's own
    ``rate``."""
    return f"CEIL({units}) * {price} * m.rate"


class Reservation(NamedTuple):
    """What ``reserve`` or ``confirm`` decided: its verdict, the hold's id
    when admitted, the hold's size in the vendor's units, which is the call's
    estimate from here on (smaller than asked when it was shrunk to fit), and
    the credits the balance has left after the hold, None with no balance to
    check."""

    verdict: str
    hold_id: int | None = None
    units: float = 0.0
    left: float | None = None


def _credits(units: float, price: float, rate: float) -> Decimal:
    """The price of ``units`` vendor units in our credits, rounded up to whole
    units as a call is charged, at ``rate`` (``_priced`` in Python). Exact
    decimals, so a usage row's credits are the rows' sum to the digit."""
    return Decimal(math.ceil(units)) * Decimal(str(price)) * Decimal(str(rate))


def _known_prices(prices: Mapping[str, float]) -> dict[str, float]:
    """``prices`` less any that is not a positive finite number."""
    return {v: p for v, p in prices.items() if _price(p) is not None}


async def _spent(
    cur,
    *,
    user_id: str,
    vendor: str,
    balance_read_at: float | None,
    legacy_prices: Mapping[str, float],
) -> tuple[float, float]:
    """Under the user's lock: ``vendor``'s calls not yet charged, in its units
    (the cap's figure), and the credits counted against a balance read at
    ``balance_read_at``: every vendor's uncharged calls, and those charged
    since the read (see ``reserve``).

    A row with no stored credits (written before rows stored them, or by an
    older build still running) is counted at its units' price in
    ``legacy_prices``, as its charge will price it: the platform's figure
    leaves it out, so counted as 0 it would be debt no check sees."""
    await cur.execute(
        f"""
        SELECT
            COALESCE(SUM(CEIL(m.vendor_credits))
                FILTER (WHERE m.collected_at IS NULL AND m.vendor = %(vendor)s), 0)
                ::float8 AS owed,
            COALESCE(SUM(COALESCE(
                m.credits,
                {_priced("m.vendor_credits", "(%(prices)s::jsonb ->> m.vendor)::numeric")},
                0
            )), 0)::float8 AS spent
        FROM metered_vendor_calls m,
             (SELECT clock_timestamp() - make_interval(secs => %(age)s) AS read_at)
                 AS balance
        WHERE m.user_id = %(user_id)s
          AND (m.collected_at IS NULL OR m.collected_at >= balance.read_at)
        """,
        {
            "user_id": user_id,
            "vendor": vendor,
            "prices": Jsonb(_known_prices(legacy_prices)),
            "age": None
            if balance_read_at is None
            else max(0.0, time.time() - balance_read_at) + _READ_MARGIN_S,
        },
    )
    row = await cur.fetchone() or {}
    return float(row.get("owed") or 0), float(row.get("spent") or 0)


def _fit(
    estimate: float, *, allowed: float, spent: float, unit_price: float, shrink: bool
) -> tuple[str, float]:
    """Whether a call of ``estimate`` units at ``unit_price`` credits a unit
    fits ``allowed`` with ``spent`` already against it: ``ok`` with the units
    to hold, else ``exhausted`` or ``exceeds`` (``reserve``'s verdicts).

    A paid hold must leave some credits over. The platform denies a balance
    used up to its limit, so the near-limit check refuses a hold that leaves
    exactly 0; checked here as well, the call is refused (or, when it may
    shrink, held a unit smaller) the same way when that check gets no
    verdict."""
    # Checked in the units a call is charged, its credits rounded up, so a
    # fractional price is never admitted on headroom its charge lacks.
    units = math.ceil(estimate)
    left = allowed - spent
    if spent > 0 and left <= _CREDITS_SLACK:
        return "exhausted", 0.0
    if units == 0:
        return ("ok", estimate) if left >= -_CREDITS_SLACK else ("exceeds", 0.0)
    if shrink:
        # The most whole units that cost less than what is left.
        fit = math.ceil(left / unit_price - _CREDITS_SLACK) - 1
        if fit < 1:
            return "exhausted", 0.0
        return "ok", float(fit) if fit < units else estimate
    if units * unit_price >= left - _CREDITS_SLACK:
        return "exceeds", 0.0
    return "ok", estimate


async def page_spent(user_id: str, tag: str, *, conn: AsyncConnection | None = None) -> float:
    """What a page's paid calls cost over the last 24 hours, in our credits,
    the ones still held counted at their hold."""
    async with get_db_connection(conn) as owned, owned.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT COALESCE(SUM(credits), 0)::float8 AS spent FROM metered_vendor_calls
            WHERE call_id = %s AND user_id = %s AND created_at > NOW() - INTERVAL '24 hours'
            """,
            (tag, user_id),
        )
        row = await cur.fetchone()
        return float(row["spent"]) if row else 0.0


async def reserve(
    *,
    user_id: str,
    computer_id: str | None,
    workspace_id: str | None,
    call_id: str | None,
    thread_id: str | None,
    vendor: str,
    tool: str,
    estimate: float,
    owed_cap: float,
    allowed: float | None,
    price: float,
    rate: float = 1.0,
    shrink: bool = False,
    balance_read_at: float | None = None,
    legacy_prices: Mapping[str, float] | None = None,
    on_hold: Callable[[int], None] | None = None,
    page_limit: float | None = None,
) -> Reservation:
    """Admit one paid call against what the user owes but has not been
    charged, and hold its price while it runs.

    The verdict is ``ok``, ``charges_pending`` (with no ``allowed``,
    ``vendor``'s uncharged spend is at ``owed_cap`` or this call would take it
    past), ``exhausted`` (the user's uncharged spend already uses up
    ``allowed``, or a call that may shrink has room for no whole unit that
    leaves credits over) or ``exceeds`` (this call would use up ``allowed``
    or take it past, see ``_fit``, or with no ``allowed`` it alone is over
    ``owed_cap``), or ``page_limit`` (``call_id`` is a page's tag, and this
    call would pass the ``page_limit`` credits the user lets it spend in a
    day; checked here, under the lock, so two calls at once cannot both take
    what is left).

    The balance is the user's, whatever vendor spends it: ``allowed`` is in
    our credits, None for no limit, and every vendor's uncharged calls count
    against it at the credits each row stores; a row that stores none is
    counted at its vendor's price in ``legacy_prices`` (``vendor``'s own
    ``price`` when not given). ``price`` is ``vendor``'s price per unit in
    our credits, and this call's units cost it times ``rate``, the rate the
    platform returned, which the row keeps so its settle bills at the rate
    it was admitted at. With a balance the balance alone bounds the call:
    ``owed_cap``, the calling vendor's in its units, bounds only a user with
    no balance to check, for whom it is all that limits what the deployment
    is out if their next turn never comes.

    ``shrink`` is for a vendor that enforces the ceiling it is sent: the
    hold is then the estimate or the most whole units that leave credits
    over, whichever is less, so a call is held at what the user can pay
    rather than refused for a cap it may never reach. The hold's size comes back as
    ``units``.

    Every admitted call gets a hold, a free one too: it is what a command's
    result waits on. One lock per user makes the check and the hold one step
    across vendors, so calls made at once, to any vendor, each see the
    others' holds. ``on_hold`` gets the hold's id before the commit, for a
    caller cancelled while it commits.

    ``balance_read_at`` is when the read of ``allowed`` began, in wall-clock
    seconds (``time.time()``), so a figure read on another worker, or cached
    from an earlier read, carries its own instant. A call charged since then
    (by any worker, between that read and this lock) is no longer owed but
    may be missing from ``allowed``, so it is counted against ``allowed``
    too. The instant is carried into the database's clock as an age taken
    under the lock, so the comparison is with ``collected_at`` in one clock,
    less ``_READ_MARGIN_S``, which also covers the skew between two workers'
    clocks.
    """
    # A negative hold would offset what the user owes and let other calls
    # past the balance and the cap.
    if not (math.isfinite(estimate) and estimate >= 0):
        raise ValueError(f"a hold needs a finite estimate of at least 0, not {estimate!r}")
    if not (math.isfinite(rate) and rate > 0):
        raise ValueError(f"a hold needs a finite rate above 0, not {rate!r}")
    if not (math.isfinite(price) and price > 0):
        raise ValueError(f"a hold needs a finite price above 0 for {vendor!r}, not {price!r}")
    left: float | None = None
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (advisory_key("metered_vendor_owed", user_id),),
            )
            if page_limit is not None and call_id is not None:
                verdict, estimate = _fit(
                    estimate,
                    allowed=page_limit + _TO_THE_LAST,
                    spent=await page_spent(user_id, call_id, conn=conn),
                    unit_price=price * rate,
                    shrink=shrink,
                )
                if verdict != "ok":
                    return Reservation("page_limit")
            units, held = math.ceil(estimate), estimate
            # The cap: this vendor's calls not yet charged, in its units.
            # Against the balance, in credits: what every vendor's calls owe,
            # and what was charged after the balance was read.
            owed, spent = await _spent(
                cur,
                user_id=user_id,
                vendor=vendor,
                balance_read_at=balance_read_at,
                legacy_prices=legacy_prices or {vendor: price},
            )
            if allowed is None:
                if owed >= owed_cap:
                    return Reservation("charges_pending")
                if owed + units > owed_cap:
                    # Alone over the cap, the call can never pass: a smaller
                    # one might. Otherwise it passes once earlier calls are
                    # charged.
                    return Reservation("exceeds" if units > owed_cap else "charges_pending")
            else:
                verdict, held = _fit(
                    estimate, allowed=allowed, spent=spent, unit_price=price * rate, shrink=shrink
                )
                if verdict != "ok":
                    return Reservation(verdict)
                left = allowed - spent - float(_credits(held, price, rate))
            await cur.execute(
                """
                INSERT INTO metered_vendor_calls
                    (user_id, computer_id, workspace_id, call_id, thread_id,
                     vendor, tool, vendor_credits, credits, rate, status)
                VALUES (%s, %s::uuid, %s::uuid, %s, %s::uuid, %s, %s, %s, %s, %s, 'held')
                RETURNING id
                """,
                (
                    user_id, computer_id, workspace_id, call_id, thread_id,
                    vendor, tool, held, _credits(held, price, rate), Decimal(str(rate)),
                ),
            )
            hold_id = int((await cur.fetchone())["id"])
            if on_hold is not None:
                on_hold(hold_id)
            return Reservation("ok", hold_id, held, left)


async def confirm(
    hold_id: int,
    *,
    user_id: str,
    vendor: str,
    allowed: float,
    price: float,
    shrink: bool,
    balance_read_at: float,
    legacy_prices: Mapping[str, float] | None = None,
) -> Reservation:
    """Check a written hold again, as ``reserve`` checks a call, against a
    balance read after the hold committed, with every other live call against
    it: kept, shrunk to what is left (``shrink`` as for ``reserve``),
    or deleted with ``reserve``'s refusal. Priced at the hold's own rate,
    which its settle bills at; ``legacy_prices`` as for ``reserve``.

    The read has every model turn that took credits before the hold was
    written. Its answer alone is not enough: a figure the auth service could
    not count paid calls into, or one whose lanes absorb part of them, can
    allow a hold that does not fit what ``allowed`` says is left."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (advisory_key("metered_vendor_owed", user_id),),
            )
            await cur.execute(
                """
                SELECT vendor_credits::float8 AS units,
                       COALESCE(credits, 0)::float8 AS credits, rate::float8 AS rate
                FROM metered_vendor_calls WHERE id = %s AND status = 'held'
                """,
                (hold_id,),
            )
            hold = await cur.fetchone()
            if hold is None:
                raise LookupError(f"hold {hold_id} is gone before its call was sent")
            _, spent = await _spent(
                cur,
                user_id=user_id,
                vendor=vendor,
                balance_read_at=balance_read_at,
                legacy_prices=legacy_prices or {vendor: price},
            )
            others = spent - hold["credits"]
            verdict, held = _fit(
                hold["units"],
                allowed=allowed,
                spent=others,
                unit_price=price * hold["rate"],
                shrink=shrink,
            )
            if verdict != "ok":
                await cur.execute("DELETE FROM metered_vendor_calls WHERE id = %s", (hold_id,))
                return Reservation(verdict)
            credits = _credits(held, price, hold["rate"])
            if held < hold["units"]:
                await cur.execute(
                    "UPDATE metered_vendor_calls SET vendor_credits = %s, credits = %s"
                    " WHERE id = %s",
                    (held, credits, hold_id),
                )
            return Reservation("ok", hold_id, held, allowed - others - float(credits))


async def stamp_collected(conn: AsyncConnection, ids: Sequence[int]) -> None:
    """Restamp rows this transaction charged with the time of its last
    statement. ``NOW()`` is when the transaction began, but the auth service
    sees the charge only once it commits, which is what a balance read races
    (see ``reserve``). Called last, on the charging transaction's connection.
    """
    if ids:
        await conn.execute(
            "UPDATE metered_vendor_calls SET collected_at = clock_timestamp()"
            " WHERE id = ANY(%s) AND collected_at IS NOT NULL",
            (list(ids),),
        )


async def mark_job(hold_id: int, job_ref: str, credits: float | None) -> None:
    """Name the job a held call reports on before it settles, so that if its
    settle never lands the sweep still nets it against the job's polls.

    ``credits`` is the job's running total as the reply reported it, None
    when it reported none. It replaces the estimate on the hold because the
    sweep nets a held row's ``vendor_credits`` against what the job charged:
    left at the estimate (one credit for a crawl poll), the job's growth this
    poll reported would be lost with its settle. The row's ``credits`` stay
    the hold's: a running total is not what this poll costs, and the balance
    check keeps counting what the call was admitted at until it settles."""
    async with get_db_connection() as conn:
        await conn.execute(
            "UPDATE metered_vendor_calls SET job_ref = %s,"
            " vendor_credits = COALESCE(%s, vendor_credits)"
            " WHERE id = %s AND status = 'held'",
            (job_ref, credits, hold_id),
        )


async def release(hold_id: int) -> None:
    """Drop a hold whose call cost nothing: refused, failed, never sent."""
    async with get_db_connection() as conn:
        await conn.execute(
            "DELETE FROM metered_vendor_calls WHERE id = %s AND status = 'held'",
            (hold_id,),
        )


async def settle(
    conn: AsyncConnection,
    hold_id: int,
    *,
    credits: float | None,
    job_ref: str | None,
    price: float | None,
    page_limit: float | None = None,
) -> dict[str, Any] | None:
    """Settle a hold on the caller's connection: at ``credits`` when the reply
    said what the call cost, else at its estimate. A row whose thread exists
    is collected here, so the usage row the caller writes in the same
    transaction is its only charge. Returns the row as charged, or None when
    nothing is owed: the hold is gone (taken as stale), or the call cost
    nothing.

    ``price`` is the vendor's price per unit in our credits; the row's
    ``credits`` become its charged units at that price times the ``rate`` it
    stored at admission, so a call settling after the rate changed bills at
    the rate it was admitted at. None leaves the row unpriced, which its
    charge refuses rather than bill nothing.

    With ``job_ref`` the cost is the job's running total, so only its growth
    over what the job's earlier rows recorded is kept. The advisory lock
    serializes two polls of one job landing on different workers, which
    would otherwise both read the old total and bill the same growth twice.

    ``page_limit`` is the daily limit a page's call was admitted under. A call
    that cost more than its hold is charged in full up to that limit and no
    further, so the limit holds and a page cannot run dear calls at a cheap
    one's price.
    """
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT user_id, vendor, call_id, vendor_credits::float AS estimate,
                   credits::float AS credits, rate::float AS rate
            FROM metered_vendor_calls WHERE id = %s AND status = 'held'
            FOR UPDATE
            """,
            (hold_id,),
        )
        hold = await cur.fetchone()
        if hold is None:
            return None
        cost = hold["estimate"] if credits is None else credits
        if job_ref is not None:
            await cur.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (advisory_key("metered_vendor_job", hold["user_id"], hold["vendor"], job_ref),),
            )
            await cur.execute(
                """
                SELECT COALESCE(SUM(vendor_credits), 0)::float AS seen
                FROM metered_vendor_calls
                WHERE user_id = %s AND vendor = %s AND job_ref = %s
                  AND id <> %s AND status <> 'held'
                """,
                (hold["user_id"], hold["vendor"], job_ref, hold_id),
            )
            seen = await cur.fetchone()
            cost -= seen["seen"] if seen else 0.0
        if page_limit is not None and price and cost > hold["estimate"]:
            # After the row lock, where ``reserve`` takes this first: it only
            # inserts, so neither can wait on the other's row.
            await cur.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (advisory_key("metered_vendor_owed", hold["user_id"]),),
            )
            others = await page_spent(hold["user_id"], hold["call_id"], conn=conn) - hold["credits"]
            room = math.floor((page_limit + _TO_THE_LAST - others) / (price * hold["rate"]))
            billed = max(hold["estimate"], min(cost, room))
            logger.warning(
                "[metered] a page's %s call held at %s cost %s; charged %s",
                hold["vendor"], hold["estimate"], cost, billed,
            )
            cost = billed
        if cost <= 0:
            await cur.execute("DELETE FROM metered_vendor_calls WHERE id = %s", (hold_id,))
            return None
        await cur.execute(
            f"""
            UPDATE metered_vendor_calls m
            SET vendor_credits = %(cost)s, job_ref = %(job_ref)s, status = %(status)s,
                credits = {_priced("%(cost)s::numeric", "%(price)s::numeric")},
                collected_at = CASE WHEN EXISTS (
                    SELECT 1 FROM conversation_threads t
                    WHERE t.conversation_thread_id = m.thread_id) THEN NOW() END
            WHERE m.id = %(id)s
            {_CHARGED}
            """,
            {
                "cost": cost,
                "job_ref": job_ref,
                "status": "estimated" if credits is None else "settled",
                "price": _price(price),
                "id": hold_id,
            },
        )
        return await cur.fetchone()


def _price(price: float | None) -> Decimal | None:
    """A price per unit as the ledger multiplies it: exact, None when unknown
    or not a positive finite number."""
    if price is None or not (math.isfinite(price) and price > 0):
        return None
    return Decimal(str(price))


# What the owed sweeps take: everything not yet charged except a hold still
# in flight. A hold whose call never settled it (the worker died mid-call) is
# charged at its estimate once it is older than the caller's
# ``stale_after_s``, which the relay sizes to outlast every call
# (``metering.STALE_HOLD_S``).
_OWED = """
    m.user_id = %s AND m.collected_at IS NULL
    AND (m.status <> 'held' OR m.created_at < NOW() - make_interval(secs => %s))
"""


async def has_owed(user_id: str, *, stale_after_s: float) -> bool:
    """Whether ``user_id`` has anything for :func:`take_owed` to take: one
    indexed probe, so a turn with nothing owed pays only this."""
    async with get_db_connection() as conn:
        cur = await conn.execute(
            f"SELECT EXISTS (SELECT 1 FROM metered_vendor_calls m WHERE {_OWED})",
            (user_id, stale_after_s),
        )
        row = await cur.fetchone()
        return bool(row and row[0])


async def owed_users(
    *, older_than_s: float, limit: int, after: str | None = None
) -> list[dict[str, Any]]:
    """Users with a row owed for longer than ``older_than_s`` (a stale hold,
    or a settled call no thread took), by ``user_id`` past ``after``, each
    with their most recently active thread and its workspace, for a call
    whose own thread and workspace have none left to land on. A user with no
    thread at all is left out: their calls wait for their first turn.

    One range scan of ``metered_vendor_calls_uncollected`` finds them, so a
    pass with nothing owed reads nothing else."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT o.user_id, f.thread_id, f.workspace_id
                FROM (
                    SELECT DISTINCT user_id FROM metered_vendor_calls
                    WHERE collected_at IS NULL
                      AND created_at < NOW() - make_interval(secs => %(age)s)
                      AND (%(after)s::text IS NULL OR user_id > %(after)s)
                ) o
                CROSS JOIN LATERAL (
                    SELECT t.conversation_thread_id::text AS thread_id,
                           t.workspace_id::text AS workspace_id
                    FROM workspaces w
                    JOIN conversation_threads t ON t.workspace_id = w.workspace_id
                    WHERE w.user_id = o.user_id AND w.status <> 'deleted'
                      AND t.archived_at IS NULL
                    ORDER BY t.updated_at DESC NULLS LAST
                    LIMIT 1
                ) f
                ORDER BY o.user_id
                LIMIT %(limit)s
                """,
                {"age": older_than_s, "after": after, "limit": limit},
            )
            return list(await cur.fetchall())


async def _net_stale_jobs(
    cur,
    user_id: str,
    owed: list[dict[str, Any]],
    prices: Mapping[str, float],
    *,
    skip_locked: bool = False,
) -> set[int]:
    """Net the stale holds that name a vendor job against what the job has
    charged, as a settle nets a poll's running total. Each job's holds are
    taken together, oldest first, so each counts the ones before it, and
    under the job's lock, so a poll settling meanwhile is either seen whole
    or waits for this sweep. A hold netted to nothing is dropped, as a settle
    drops a poll that added nothing; one netted to less is repriced at
    ``prices`` and its own rate. A job whose vendor ``prices`` has no price
    for is left untouched, holds and stored credits as they were, with each
    hold's ``priced`` set false so the take leaves it owed: netted, its
    credits could not be written, and the balance check would count it as
    nothing. ``skip_locked`` passes over a job whose lock another
    transaction holds, leaving its holds owed.
    Returns the ids not to take: dropped, or passed over."""
    untaken: set[int] = set()
    jobs: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in owed:
        if row["status"] == "held" and row["job_ref"] is not None:
            jobs.setdefault((row["vendor"], row["job_ref"]), []).append(row)
    for (vendor, job_ref), holds in sorted(jobs.items()):
        price = _price(prices.get(vendor))
        if price is None:
            for hold in holds:
                hold["priced"] = False
            continue
        key = advisory_key("metered_vendor_job", user_id, vendor, job_ref)
        if skip_locked:
            await cur.execute("SELECT pg_try_advisory_xact_lock(%s) AS locked", (key,))
            if not (await cur.fetchone())["locked"]:
                untaken.update(hold["id"] for hold in holds)
                continue
        else:
            await cur.execute("SELECT pg_advisory_xact_lock(%s)", (key,))
        await cur.execute(
            """
            SELECT COALESCE(SUM(vendor_credits), 0)::float AS charged
            FROM metered_vendor_calls
            WHERE user_id = %s AND vendor = %s AND job_ref = %s AND status <> 'held'
            """,
            (user_id, vendor, job_ref),
        )
        charged = (await cur.fetchone())["charged"]
        for hold in sorted(holds, key=lambda r: (r["created_at"], r["id"])):
            cost = hold["vendor_credits"] - charged
            if cost <= 0:
                await cur.execute("DELETE FROM metered_vendor_calls WHERE id = %s", (hold["id"],))
                untaken.add(hold["id"])
                continue
            await cur.execute(
                "UPDATE metered_vendor_calls m SET vendor_credits = %s, status = 'estimated',"
                f" credits = {_priced('%s::numeric', '%s::numeric')}"
                " WHERE m.id = %s",
                (cost, cost, price, hold["id"]),
            )
            hold["priced"] = True
            charged += cost
    return untaken


async def take_owed(
    conn: AsyncConnection,
    user_id: str,
    *,
    stale_after_s: float,
    vendors: Collection[str],
    legacy_prices: Mapping[str, float],
    skip_locked: bool = False,
) -> list[dict[str, Any]]:
    """Take what ``user_id`` spent that no settle charged: calls with no
    thread known or whose thread is gone, and holds gone stale, at their
    estimate. On the caller's connection, so the charge it writes commits
    with the take; a call still in flight keeps its hold for its own settle.

    A stale hold is charged at the credits its hold stored, the estimate at
    the rate it was admitted at; a row from before rows stored credits is
    priced from its units at ``legacy_prices``, where a price that is not
    above 0 is none. Only a row of a metered vendor (``vendors``) with a
    price is taken: any other stays owed, logged, until its meter or price is back,
    and never holds up the rest of the user's rows.

    Each row also names the workspace the call ran in and its most recently
    active thread (``workspace_thread_id``), NULL when it has none left, for
    a call whose own thread is unknown or gone to land on.

    Locks in the order a settle does, rows before a job's lock: every row
    taken is locked first, by id, and only those rows are taken, so a hold
    turning stale midway is never locked after a job lock its settle may
    hold while waiting on that row. ``skip_locked`` passes over rows another
    transaction holds (a settle, a turn's own take) instead of waiting on
    them, and likewise a job whose lock one holds, for a background sweep
    that should never queue behind live work; what it skips is still owed for
    the next pass.
    """
    prices = _known_prices(legacy_prices)
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT m.id, m.vendor, m.job_ref, m.status, m.created_at,
                   m.vendor_credits::float AS vendor_credits,
                   m.credits IS NOT NULL AS priced
            FROM metered_vendor_calls m
            WHERE {_OWED}
            ORDER BY m.id
            FOR UPDATE{" SKIP LOCKED" if skip_locked else ""}
            """,
            (user_id, stale_after_s),
        )
        owed = list(await cur.fetchall())
        if not owed:
            return []
        untaken = await _net_stale_jobs(cur, user_id, owed, prices, skip_locked=skip_locked)
        taken: list[int] = []
        left: set[str] = set()
        for row in owed:
            if row["id"] in untaken:
                continue
            if row["vendor"] in vendors and (row["priced"] or row["vendor"] in prices):
                taken.append(row["id"])
            else:
                left.add(row["vendor"])
        if left:
            logger.error(
                "[metered_vendor_calls] calls of %s stay owed with no meter or no price: %s",
                user_id,
                sorted(left),
            )
        if not taken:
            return []
        await cur.execute(
            f"""
            UPDATE metered_vendor_calls m
            SET collected_at = NOW(),
                status = CASE WHEN m.status = 'held' THEN 'estimated' ELSE m.status END,
                credits = COALESCE(
                    m.credits,
                    {_priced("m.vendor_credits", "(%s::jsonb ->> m.vendor)::numeric")}
                )
            WHERE m.id = ANY(%s) AND m.collected_at IS NULL
            {_CHARGED},
              m.workspace_id::text AS workspace_id,
              (SELECT t.conversation_thread_id::text
               FROM conversation_threads t
               JOIN workspaces w ON w.workspace_id = t.workspace_id
               WHERE t.workspace_id = m.workspace_id AND t.archived_at IS NULL
                 AND w.user_id = m.user_id AND w.status <> 'deleted'
               ORDER BY t.updated_at DESC NULLS LAST
               LIMIT 1) AS workspace_thread_id
            """,
            (Jsonb(prices), taken),
        )
        return list(await cur.fetchall())


async def calls_of(user_id: str, call_id: str) -> list[dict[str, Any]]:
    """The paid calls ``user_id``'s command running under ``call_id`` made,
    held or charged. By user too: the sandbox picks its call ids."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT vendor, tool, vendor_credits::float AS vendor_credits, credits, status
                FROM metered_vendor_calls WHERE call_id = %s AND user_id = %s ORDER BY id
                """,
                (call_id, user_id),
            )
            return list(await cur.fetchall())


async def job_counts_of_threads(
    thread_ids: Sequence[str], user_id: str
) -> list[dict[str, Any]]:
    """The paid calls ``user_id`` made for ``thread_ids`` by vendor and tool,
    held ones left out. A crawl's polls share its job, so a job counts once,
    as the tool that started it."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT vendor, tool, COUNT(*)::int AS count
                FROM (
                    SELECT vendor, (ARRAY_AGG(tool ORDER BY id))[1] AS tool
                    FROM metered_vendor_calls
                    WHERE thread_id = ANY(%s::uuid[]) AND user_id = %s AND status <> 'held'
                    GROUP BY vendor, COALESCE(job_ref, id::text)
                ) jobs
                GROUP BY vendor, tool
                ORDER BY count DESC, tool
                """,
                (list(thread_ids), user_id),
            )
            return list(await cur.fetchall())
