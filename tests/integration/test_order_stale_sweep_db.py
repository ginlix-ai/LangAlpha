"""Which attempts the reconciliation sweep takes, against real Postgres.

The gate is a predicate over two clocks and a stamp the same statement writes,
so a stubbed cursor shows only that the SQL says it. Here the rows show it: a
read that settles nothing writes only ``swept_at``, and that stamp is what has
to keep every pass in the fleet from asking the vendor the same question again.
"""

from __future__ import annotations

import json
import uuid
from datetime import timedelta

import pytest
import pytest_asyncio

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

POLL_INTERVAL = 60

# Both populations the sweep reads, each as its own turn leaves it and long
# past the windows ``updated_at`` opens, so the read clock is all that differs.
_POPULATIONS = {
    "open": {"status": "working", "vendor_order_id": "staged-0001"},
    "unanswered": {"status": "submitting", "vendor_order_id": None},
}


@pytest_asyncio.fixture(loop_scope="session")
async def user_id(patched_get_db_connection, test_db_pool):
    user_id = f"stale-sweep-test-{uuid.uuid4().hex[:12]}"
    try:
        yield user_id
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "DELETE FROM order_attempts WHERE user_id = %s", (user_id,)
            )


async def _attempt(
    db_conn,
    user_id: str,
    *,
    status: str,
    vendor_order_id: str | None,
    swept_ago: timedelta | None,
) -> str:
    cur = await db_conn.execute(
        """
        INSERT INTO order_attempts
            (user_id, message_id, tool_call_id, server, vendor, action, status,
             vendor_order_id, executed_at, dispatched_at, updated_at, swept_at)
        VALUES (%s, %s, %s, 'broker', 'ibkr', 'stage', %s, %s,
                NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour',
                NOW() - INTERVAL '1 hour', NOW() - %s::interval)
        RETURNING attempt_id::text AS id
        """,
        (
            user_id,
            uuid.uuid4().hex,
            uuid.uuid4().hex,
            status,
            vendor_order_id,
            swept_ago,
        ),
    )
    return (await cur.fetchone())["id"]


@pytest.mark.parametrize("population", sorted(_POPULATIONS))
async def test_a_row_asked_about_within_the_poll_interval_is_not_taken(
    population, user_id, db_conn
):
    from src.packs.finance.database.order_reconciliation import list_stale_attempts

    shape = _POPULATIONS[population]
    recent = await _attempt(
        db_conn, user_id, swept_ago=timedelta(seconds=10), **shape
    )
    lapsed = await _attempt(
        db_conn, user_id, swept_ago=timedelta(seconds=POLL_INTERVAL * 2), **shape
    )
    never = await _attempt(db_conn, user_id, swept_ago=None, **shape)

    async def _take() -> set[str]:
        rows = await list_stale_attempts(
            submitting_grace_seconds=120,
            open_after_seconds=POLL_INTERVAL,
            resweep_after_seconds=POLL_INTERVAL,
            limit=500,
        )
        return {row["attempt_id"] for row in rows if row["user_id"] == user_id}

    # Asked ten seconds ago and left open: nothing about it has been written
    # since, which is exactly the row the updated_at windows alone let through.
    assert await _take() == {lapsed, never}

    cur = await db_conn.execute(
        """
        SELECT attempt_id::text AS id FROM order_attempts
         WHERE user_id = %s AND swept_at > NOW() - INTERVAL '5 seconds'
        """,
        (user_id,),
    )
    # Taking a row is asking about it, so the take is what stamps it.
    assert {row["id"] for row in await cur.fetchall()} == {lapsed, never}
    # And the stamp holds them off: a sibling worker's pass straight after
    # finds nothing to read, the one just held off included.
    assert await _take() == set()

    # Held off, not dropped: once its interval has run out it comes round.
    await db_conn.execute(
        "UPDATE order_attempts SET swept_at = NOW() - %s::interval"
        " WHERE attempt_id = %s::uuid",
        (timedelta(seconds=POLL_INTERVAL * 2), recent),
    )
    assert await _take() == {recent}


@pytest.mark.parametrize("status,order_id", [("filled", "001"), ("rejected_by_vendor", None)])
async def test_submission_followed_to_terminal_answer(user_id, db_conn, status, order_id):
    """A submitted order can be tracked before it has a broker order id."""
    from src.packs.finance.database.order_reconciliation import list_stale_attempts
    from src.server.services.brokerage_orders.base import SubmissionStatus
    from src.server.services.brokerage_orders.models import AttemptStatus, BrokerOrder, OrderOutcome
    from src.server.services.orders.reconcile import OrderReconciler, PassReport
    from src.server.services.orders.status_read import Listing
    from psycopg.types.json import Jsonb

    attempt = await _attempt(
        db_conn, user_id, status="submitted", vendor_order_id=None, swept_ago=None,
    )
    await _attempt(db_conn, user_id, status="submitted", vendor_order_id=None, swept_ago=None)
    order = BrokerOrder(vendor="demo", account_ref="a", submission_id="signal-1")
    await db_conn.execute(
        """UPDATE order_attempts SET account_ref = 'a', vendor = 'demo',
            action = 'place', order_json = %s WHERE attempt_id = %s""",
        (Jsonb(order.to_json()), attempt),
    )
    rows = await list_stale_attempts(
        submitting_grace_seconds=120, open_after_seconds=60, resweep_after_seconds=60, limit=500,
    )
    [selected] = [row for row in rows if row["user_id"] == user_id]
    assert selected["attempt_id"] == attempt
    submission = SubmissionStatus(
        "a", "signal-1", OrderOutcome(status=AttemptStatus(status), vendor_order_id=order_id)
    )
    await OrderReconciler()._record(
        selected, BrokerOrder.from_json(selected["order_json"]),
        Listing([], complete=False, submission=submission),
        {}, [], None, None, PassReport(),
    )
    cur = await db_conn.execute(
        "SELECT status, vendor_order_id, completed_at FROM order_attempts WHERE attempt_id = %s",
        (attempt,),
    )
    final = await cur.fetchone()
    assert final["status"] == status and final["vendor_order_id"] == order_id
    assert final["completed_at"] is not None


@pytest.mark.parametrize(
    "execution,approval_mode,refused_by",
    [
        ("paper", "live", "live"),
        ("live", "paper", "paper"),
        ("paper", None, "paper"),
        ("live", None, "live"),
    ],
)
async def test_revocation_uses_the_approval_mode_recorded_at_proposal(
    user_id, db_conn, monkeypatch, execution, approval_mode, refused_by
):
    from unittest.mock import AsyncMock, Mock

    from src.packs.finance.database.order_attempts import get_attempt, refuse_unasked_attempts
    from src.server.services.brokerage_capabilities import OrderMode
    from src.server.services.brokerage_orders.models import BrokerOrder
    from src.server.services.egress.order_ledger import OrderAttemptLedger
    from src.server.services.tool_binding import OrderPolicy, order_payload

    ledger = OrderAttemptLedger(user_id=user_id)
    parsed = BrokerOrder(vendor="demo", account_ref="a", action="cancel", mode=execution)
    monkeypatch.setattr(ledger, "_parse_request", Mock(return_value=parsed))
    monkeypatch.setattr(ledger, "_verified_account", AsyncMock(return_value=(OrderMode(execution), "Example")))
    policy = OrderPolicy(
        action=None if approval_mode else "cancel", mode=approval_mode or execution, approval=False,
    )
    stamp = {
        "server": "broker",
        "vendor": "demo",
        "order": order_payload(policy),
        "approval": policy.approval,
        "parameters": ["account", "action"],
    }
    proposal = await ledger.propose(
        "turn", "call", "trade", stamp, {"account": "a", "action": "cancel"}
    )
    row = await get_attempt(proposal.attempt_id)
    assert row["status"] == "approved"
    assert row["mode"] == execution
    if approval_mode is None:
        assert "approval_mode" not in row["order_json"]
    else:
        assert row["order_json"]["approval_mode"] == approval_mode

    other = "paper" if refused_by == "live" else "live"
    assert not await refuse_unasked_attempts(user_id, [other], conn=db_conn)
    assert await refuse_unasked_attempts(user_id, [refused_by], conn=db_conn) == [proposal.attempt_id]


@pytest.mark.parametrize("submitted", [{"submission_id": "exact"}, {}])
async def test_a_larger_fill_cannot_inherit_a_partial_average(user_id, db_conn, submitted):
    from decimal import Decimal

    from src.packs.finance.database.order_attempts import get_attempt
    from src.packs.finance.database.order_reconciliation import Observation, record_observation
    from src.server.services.brokerage_orders.models import AttemptStatus

    attempt = await _attempt(db_conn, user_id, swept_ago=None, **_POPULATIONS["open"])
    await db_conn.execute(
        """UPDATE order_attempts SET action = 'place',
           order_json = %s::jsonb WHERE attempt_id = %s""",
        (json.dumps({"qty": "10", **submitted}), attempt),
    )
    await record_observation(
        attempt, AttemptStatus.WORKING,
        Observation(
            status=AttemptStatus.PARTIALLY_FILLED, filled_qty=Decimal(3),
            avg_fill_price=Decimal("27.50"), price_currency="USD",
            fees={"amount": "1.50", "currency": "HKD"},
        ),
    )
    partial = await get_attempt(attempt)
    assert partial["order_json"]["currency"] == "USD"
    assert partial["fees"]["currency"] == "HKD" and partial["avg_fill_price"]
    await record_observation(
        attempt, AttemptStatus.PARTIALLY_FILLED,
        Observation(status=AttemptStatus.FILLED, filled_qty=Decimal(10)),
    )
    final = await get_attempt(attempt)
    assert str(final["filled_qty"]) == "10"
    assert final["avg_fill_price"] is None and final["fees"] is None
    assert final["order_json"].get("submission_id") == submitted.get("submission_id")
