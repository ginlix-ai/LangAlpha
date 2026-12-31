"""What the two writes that record a fill bind, in the order the SQL reads them.

Both are positional, and the two columns most likely to be swapped hold the same
type and are almost always both NULL at the moment a placement is answered -- so
a reordered bind would put a price in a quantity column and stay invisible until
the first order that actually filled. The database suite also checks the resulting values.

Reconciliation's write binds the instrument twice: once to decide whether there
is anything to patch and once to patch with. It also derives its own guard, so
the states it names are asserted here rather than taken from a caller.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import pytest

from src.packs.finance.database.order_attempts import complete_attempt
from src.packs.finance.database.order_reconciliation import Observation, record_observation
from src.server.services.brokerage_orders import AttemptStatus, Money, OrderOutcome

ATTEMPT = "11111111-1111-4111-8111-111111111111"
INSTRUMENT = {"kind": "equity", "symbol": "AAPL", "venue": None}


class _Cursor:
    def __init__(self):
        self.sql = ""
        self.params: tuple = ()
        self.rowcount = 1

    async def execute(self, sql, params=None):
        self.sql = sql
        self.params = tuple(params or ())

    async def fetchone(self):
        return {"attempt_id": ATTEMPT}


@pytest.fixture
def cursor(request):
    cur = _Cursor()

    @asynccontextmanager
    async def _cursor(**_kwargs):
        yield cur

    @asynccontextmanager
    async def _transaction():
        yield None

    class _Conn:
        cursor = staticmethod(_cursor)
        transaction = staticmethod(_transaction)

    @asynccontextmanager
    async def _db():
        yield _Conn()

    module = getattr(request, "param", "order_reconciliation")
    with (
        patch(f"src.packs.finance.database.{module}.get_db_connection", new=_db),
        patch(
            "src.packs.finance.database.order_reconciliation.fire_order_wakeups",
            new=AsyncMock(return_value=[]),
        ),
    ):
        yield cur


def _json_params(cursor: _Cursor) -> list:
    """The bound values, with psycopg's Json wrappers unwrapped."""
    return [getattr(p, "obj", p) for p in cursor.params]


@pytest.mark.asyncio
async def test_the_settling_write_binds_the_fill_and_the_instrument_twice(cursor):
    await record_observation(
        ATTEMPT,
        AttemptStatus.WORKING,
        Observation(
            status=AttemptStatus.FILLED,
            vendor_order_id="900001",
            filled_qty=Decimal("10"),
            avg_fill_price=Decimal("318.62"),
            fees={"amount": "0.35", "currency": "USD"},
            instrument=INSTRUMENT,
            price_currency="HKD",
        ),
    )

    params = _json_params(cursor)
    assert params[:2] == ["filled", "900001"]
    # route, failure, then the learned facts, then completed / id / guard. The
    # quantity is bound five times: the floor it may not fall below, then the
    # two comparisons for the average and the fees, both measured with it.
    assert params[4:-6] == [
        Decimal("10"),
        Decimal("10"),
        Decimal("318.62"),
        Decimal("10"),
        Decimal("10"),
        {"amount": "0.35", "currency": "USD"},
        Decimal("10"),
        {"instrument": INSTRUMENT, "currency": "HKD"},
        {"instrument": INSTRUMENT, "currency": "HKD"},
        True,  # the end came with its fill
    ]
    # Terminal, so the same statement dates the attempt, and the guard is the
    # set the write derived rather than one a caller chose.
    assert params[-6] is True
    # The vendor named the order, so a listing that once lacked it is cleared.
    assert params[-5] is False
    assert params[-4] == ATTEMPT
    assert set(params[-3]) == {
        "submitting", "unknown", "submitted", "pending_confirm",
        "working", "partially_filled",
    }
    assert "|| %s::jsonb" in cursor.sql


@pytest.mark.asyncio
async def test_a_read_naming_the_same_state_only_enriches_and_never_completes(cursor):
    await record_observation(
        ATTEMPT,
        AttemptStatus.PARTIALLY_FILLED,
        Observation(status=AttemptStatus.PARTIALLY_FILLED, filled_qty=Decimal("7")),
    )

    params = _json_params(cursor)
    assert params[4:-6] == [
        Decimal("7"), Decimal("7"), None, Decimal("7"), Decimal("7"), None, Decimal("7"), None, None,
        False,  # not an end
    ]
    # GREATEST, so a vendor snapshot older than the row cannot walk a recorded
    # fill backwards, and a NULL still leaves the column alone. The average and
    # the fees are gated on that same quantity, so a snapshot behind the row
    # cannot restate the larger fill at the smaller one's average.
    assert "filled_qty = GREATEST(%s, filled_qty)" in cursor.sql
    assert "WHEN %s < filled_qty THEN avg_fill_price" in cursor.sql
    assert "WHEN %s < filled_qty THEN fees" in cursor.sql
    # Not terminal, so nothing dates the attempt, and the guard is the state
    # the pass read: the row may only be enriched where it still stands.
    assert params[-6] is False
    assert params[-5] is False
    assert params[-4] == ATTEMPT
    assert params[-3] == ["partially_filled"]


@pytest.mark.asyncio
async def test_a_read_naming_a_state_clears_a_lost_answers_failure(cursor):
    """Assigned, not COALESCEd: an open row's failure is only ever a lost answer's."""
    await record_observation(
        ATTEMPT, AttemptStatus.UNKNOWN, Observation(status=AttemptStatus.WORKING)
    )

    assert _json_params(cursor)[3] is None
    assert "failure = %s::jsonb" in cursor.sql


@pytest.mark.asyncio
async def test_an_absence_may_only_settle_the_row_it_was_read_from(cursor):
    """``failed`` from a missing listing is held to one state, not to its rank.

    It shares the top rank with ``filled``, so rank alone would let it overtake
    every open state, including a ``submitted`` the attempt's own call wrote in
    the window between the sweep's select and this write. That would terminalize
    an order the brokerage accepted, and unrecoverably, since nothing overtakes a
    terminal in turn. So the guard names the status the sweep actually read.
    """
    await record_observation(
        ATTEMPT,
        AttemptStatus.SUBMITTING,
        Observation(
            status=AttemptStatus.FAILED,
            reason="not_found",
            from_absence=True,
            failure={"kind": "reconciliation", "code": "not_found"},
        ),
    )

    params = _json_params(cursor)
    # One state, the observed one. Without the narrowing this arrives as the
    # whole of ``forward_from(failed)``, which carries submitted and working.
    assert params[-3] == ["submitting"]
    assert "WHERE attempt_id = %s AND status = ANY(%s)" in cursor.sql
    # And it keeps the stamp dating the first listing that lacked the order.
    assert params[-5] is True
    assert "unlisted_at = CASE WHEN %s THEN unlisted_at END" in cursor.sql


@pytest.mark.asyncio
async def test_an_end_on_two_lists_holds_to_the_stamp_it_was_read_with(cursor):
    """A sibling that listed the order since the select cleared the stamp.

    The status cannot show that, since the row is still ``submitted``, so the
    write names the stamp too and lands nowhere once it has gone.
    """
    stamp = datetime(2026, 10, 21, 12, 0, 0, 123456, tzinfo=UTC)
    await record_observation(
        ATTEMPT,
        AttemptStatus.SUBMITTED,
        Observation(
            status=AttemptStatus.HANDED_OFF, from_absence=True, unlisted_at=stamp
        ),
    )

    params = _json_params(cursor)
    assert "AND (%s::timestamptz IS NULL OR unlisted_at = %s)" in cursor.sql
    assert params[-3] == ["submitted"]
    assert params[-2] == params[-1] == stamp


@pytest.mark.asyncio
async def test_a_vendors_own_answer_still_overtakes_every_open_state(cursor):
    """The narrowing is on absence, not on terminals: a real fill still lands."""
    await record_observation(
        ATTEMPT, AttemptStatus.SUBMITTING, Observation(status=AttemptStatus.FILLED)
    )

    # A row that moved to working while the read was in flight is still settled
    # by it, because the vendor said so rather than failed to mention it.
    assert "working" in _json_params(cursor)[-3]
    # And no stamp to hold it to.
    assert _json_params(cursor)[-2] is None


@pytest.mark.parametrize("cursor", ["order_attempts"], indirect=True)
@pytest.mark.asyncio
async def test_the_completing_write_binds_the_fill_the_vendor_answered(cursor):
    await complete_attempt(
        ATTEMPT,
        OrderOutcome(
            status=AttemptStatus.FILLED,
            vendor_order_id="900001",
            filled_qty=Decimal("10"),
            avg_fill_price=Decimal("318.62"),
            price_currency="HKD",
            fees=Money(amount=Decimal("0.35"), currency="USD"),
        ),
        "cafe",
    )

    params = _json_params(cursor)
    assert params[:2] == ["filled", "900001"]
    # route, action_url, then the fill, then the result hash.
    assert params[4:11] == [
        Decimal("10"),
        Decimal("318.62"),
        True,
        {"amount": "0.35", "currency": "USD"},
        "HKD", "HKD",
        "cafe",
    ]
    assert params[-1] == ATTEMPT
