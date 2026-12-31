"""Orders held to a trading plan, against real Postgres.

Whether an order goes out unasked is answered in the transaction that writes
its attempt, so what is tested here is that transaction: two orders at once
cannot both take the last of a plan, what an order did not fill comes back,
and nothing the user has since tightened lets one through.
"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from psycopg.rows import dict_row, tuple_row

from tests.unit.packs.finance.test_trading_plans import NO_LIMITS

pytestmark = [
    pytest.mark.integration,
    pytest.mark.pack("finance"),
    pytest.mark.asyncio(loop_scope="session"),
]

PLACE, REPLACE, CANCEL = "trading_order_place", "trading_order_replace", "trading_order_cancel"
STAMP_ACTIONS = {PLACE: "place", REPLACE: "replace", CANCEL: "cancel"}
APPLE = {
    **NO_LIMITS,
    "mode": "live", "sides": ["buy"], "symbols": ["AAPL"], "max_buy_price": 400,
    "max_quantity": 100,
}


#: A plan that sells Apple, and says nothing of short sales.
SELLS = {"sides": ["sell"], "max_buy_price": None, "min_sell_price": 400, "max_quantity": 500}


class _Trader:
    """One user with a moomoo connection, and the turns that trade for them."""

    def __init__(self, user_id: str, workspace_id: str, pool) -> None:
        self.user_id, self.workspace_id, self.pool = user_id, workspace_id, pool

    async def set_level(self, **levels: str) -> None:
        from src.packs.finance.database.trading_permission import set_trading_permission
        from src.server.services.trading_permission import TradingPermission

        await set_trading_permission(
            self.user_id,
            **{k: TradingPermission(v) for k, v in levels.items()},
        )

    async def approve(self, name: str = "Apple", *, workspace_id: str | None = None, **terms: Any) -> str:
        from src.packs.finance.database import trading_plans as db
        from src.packs.finance.trading_plans import PlanStatus, PlanTerms

        plan = await db.propose_plan(
            user_id=self.user_id, message_id=str(uuid.uuid4()), tool_call_id="c",
            name=name, reason="because", terms=PlanTerms(**{**APPLE, **terms}),
            workspace_id=workspace_id or self.workspace_id, thread_id=None, run_id=None,
        )
        assert await db.move_plan(self.user_id, plan["plan_id"], PlanStatus.ACTIVE)
        return plan["plan_id"]

    async def allow_short(self, **terms: Any) -> str:
        """A plan whose card the user ticked short sales on."""
        from src.packs.finance.database import trading_plans as db
        from src.packs.finance.trading_plans import PlanStatus, PlanTerms

        asked = PlanTerms(**{**APPLE, **SELLS, "allow_short": True, **terms})
        plan = await db.propose_plan(
            user_id=self.user_id, message_id=str(uuid.uuid4()), tool_call_id="c", name="Apple",
            reason="because", terms=asked, workspace_id=self.workspace_id, thread_id=None, run_id=None,
        )
        assert plan["proposed_terms"]["allow_short"] and not plan["terms"]["allow_short"]
        assert await db.move_plan(self.user_id, plan["plan_id"], PlanStatus.ACTIVE, approved=asked)
        return plan["plan_id"]

    async def sell(self, qty: int, price: float = 410, **over: Any):
        return await self.buy(qty, price, **{"side": "SELL", **over})

    async def move(self, plan_id: str, to: str):
        from src.packs.finance.database.trading_plans import move_plan
        from src.packs.finance.trading_plans import PlanStatus

        return await move_plan(self.user_id, plan_id, PlanStatus(to), reason="user")

    async def send(self, tool: str = PLACE, *, workspace_id: str | None = None, **args: Any):
        """One order call as a turn proposes it; its attempt's row."""
        from src.packs.finance.database.order_attempts import get_attempt

        proposed = await self.ledger(workspace_id).propose(
            str(uuid.uuid4()), "call", tool,
            {
                "vendor": "moomoo", "server": "moomoo", "tool": tool, "approval": True,
                "preapproval": True, "order": {"action": STAMP_ACTIONS[tool], "mode": "live"},
                "parameters": ["acc_id", *args],
            },
            {"acc_id": "77", **args},
        )
        return await get_attempt(proposed.attempt_id)

    async def buy(self, qty: int, price: float = 390, **over: Any):
        return await self.send(
            **{"code": "US.AAPL", "side": "BUY", "qty": qty, "price": price, "order_type": "LIMIT", **over}
        )

    def ledger(self, workspace_id: str | None = None):
        from src.server.services.egress.order_ledger import OrderAttemptLedger

        return OrderAttemptLedger(
            user_id=self.user_id, workspace_id=workspace_id or self.workspace_id
        )

    async def settle(self, attempt: dict, status: str, **columns: Any) -> None:
        sets = "".join(f", {name} = %s" for name in columns)
        async with self.pool.connection() as conn:
            await conn.execute(
                f"UPDATE order_attempts SET status = %s{sets} WHERE attempt_id = %s",
                (status, *columns.values(), attempt["attempt_id"]),
            )

    async def read(self, attempt: dict, status: str, **learned: Any) -> None:
        """What a later look at the brokerage says of it."""
        from src.packs.finance.database.order_reconciliation import Observation, record_observation
        from src.server.services.brokerage_orders import AttemptStatus

        seen = Observation(status=AttemptStatus(status), **learned)
        current = AttemptStatus((await self.status(attempt))[0])
        assert await record_observation(attempt["attempt_id"], current, seen)

    async def status(self, attempt: dict) -> tuple[str, str | None]:
        from src.packs.finance.database.order_attempts import get_attempt

        row = await get_attempt(attempt["attempt_id"])
        return row["status"], (row["failure"] or {}).get("code")


def _miss(attempt: dict) -> str | None:
    """Why an order asked, None for one that went out."""
    if not attempt["approval_required"]:
        assert attempt["status"] == "approved" and attempt["plan_id"]
        return None
    assert attempt["status"] == "proposed" and attempt["plan_id"] is None
    return ((attempt["plan"] or {}).get("miss") or {}).get("code") or "no plan"


@pytest_asyncio.fixture(loop_scope="session")
async def trader(seed_workspace, test_db_pool, monkeypatch, patched_get_db_connection):
    """A user at Approve plans. Every module's pool is the test one."""
    from src.packs.finance.database import order_attempts, trading_permission, trading_plans
    from src.server.database import mcp_servers
    from src.server.services.egress import order_ledger

    @asynccontextmanager
    async def _connection(conn=None):
        if conn is not None:
            yield conn
            return
        async with test_db_pool.connection() as own:
            # Rows as the app's pool returns them, not as the test pool's dicts.
            own.row_factory = tuple_row
            try:
                yield own
            finally:
                own.row_factory = dict_row

    for module in (order_attempts, trading_permission, trading_plans, order_ledger, mcp_servers):
        monkeypatch.setattr(module, "get_db_connection", _connection)
    user_id = str(seed_workspace["user_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO user_mcp_servers (user_id, name, transport, url) "
            "VALUES (%s, 'moomoo', 'http', 'https://mcp.moomoo.com/mcp')",
            (user_id,),
        )
    who = _Trader(user_id, str(seed_workspace["workspace_id"]), test_db_pool)
    await who.set_level(live="plan_first")
    try:
        yield who
    finally:
        async with test_db_pool.connection() as conn:
            for table in ("order_attempts", "trading_plans", "trading_permission_events"):
                await conn.execute(f"DELETE FROM {table} WHERE user_id = %s", (user_id,))


async def test_an_order_inside_the_plan_goes_out_and_the_rest_ask(trader):
    assert _miss(await trader.buy(60)) == "no plan"
    plan_id = await trader.approve()

    inside = await trader.buy(60)
    assert _miss(inside) is None
    assert (inside["plan_id"], inside["plan"]["name"]) == (plan_id, "Apple")
    above = await trader.buy(10, price=412)
    assert _miss(above) == "buy_price"
    assert above["plan"]["miss"]["params"] == {"asked": "412", "limit": "400", "currency": "USD"}
    assert _miss(await trader.buy(41)) == "quantity"
    assert _miss(await trader.buy(10, code="US.TSLA")) == "symbol"
    assert _miss(await trader.buy(10, order_type="MARKET")) == "no_limit_price"
    assert _miss(await trader.buy(40)) is None


async def test_orders_sent_together_cannot_share_the_last_of_a_plan(trader):
    await trader.approve()

    sent = await asyncio.gather(*(trader.buy(60) for _ in range(6)))

    assert sorted(_miss(a) or "out" for a in sent) == ["out", *["quantity"] * 5]


async def test_what_did_not_fill_comes_back(trader):
    await trader.approve()
    first = await trader.buy(100)
    await trader.settle(first, "working")
    await trader.read(first, "working", filled_qty=Decimal(0))
    assert _miss(await trader.buy(1)) == "quantity"
    await trader.read(first, "cancelled", filled_qty=Decimal(30))

    assert _miss(await trader.buy(71)) == "quantity"
    assert _miss(await trader.buy(70)) is None


async def test_an_order_that_ended_without_saying_what_filled_keeps_its_room(trader):
    """Nothing had filled when it was last read, which is not when it ended."""
    await trader.approve()
    first = await trader.buy(100)
    await trader.settle(first, "working")
    await trader.read(first, "partially_filled", filled_qty=Decimal(10))
    await trader.read(first, "cancelled")

    assert _miss(await trader.buy(1)) == "quantity"


async def test_a_change_is_held_to_the_plan_and_a_cancellation_goes_out(trader):
    await trader.approve()
    first = await trader.buy(60)
    await trader.settle(first, "working", vendor_order_id="v1")
    ref = {"order_id": "v1", "exchange": "US"}

    assert _miss(await trader.send(REPLACE, **ref, qty=101, price=390)) == "quantity"
    assert _miss(await trader.send(REPLACE, **ref, qty=60, price=401)) == "buy_price"
    more = await trader.send(REPLACE, **ref, qty=80, price=395)
    assert _miss(more) is None
    # Counted once, at the larger size.
    assert _miss(await trader.buy(21)) == "quantity"
    assert _miss(await trader.buy(20)) is None
    assert _miss(await trader.send(CANCEL, **ref)) is None
    # Nobody here placed this one, so a plan has nothing to say about it.
    assert _miss(await trader.send(CANCEL, order_id="other", exchange="US")) == "no plan"
    assert _miss(await trader.send(REPLACE, order_id="other", exchange="US", qty=1, price=1)) == "unread"


async def test_each_change_is_judged_and_counted_on_top_of_the_ones_before(trader):
    await trader.approve(max_buy_price=None, max_quantity=None, max_value=4000)
    first = await trader.buy(10, price=100)
    await trader.settle(first, "working", vendor_order_id="v1")
    ref = {"order_id": "v1", "exchange": "US"}
    size = await trader.send(REPLACE, **ref, qty=20)
    assert _miss(size) is None
    await trader.settle(size, "submitted", vendor_order_id="v1")
    assert _miss(await trader.send(REPLACE, **ref, price=201)) == "value"
    price = await trader.send(REPLACE, **ref, price=199)
    assert _miss(price) is None
    await trader.settle(price, "submitted", vendor_order_id="v1")

    # 20 shares at 199 leave 20 dollars.
    assert _miss(await trader.buy(1, price=21)) == "value"
    assert _miss(await trader.buy(1, price=20)) is None


async def test_a_change_under_a_plan_takes_the_whole_order_the_user_had_approved(trader):
    from src.packs.finance.database.trading_plans import get_plan

    by_hand = await trader.buy(60)
    await trader.settle(by_hand, "working", vendor_order_id="v1")
    plan_id = await trader.approve()
    change = await trader.send(REPLACE, order_id="v1", exchange="US", price=395)
    assert _miss(change) is None
    assert (await get_plan(trader.user_id, plan_id))["used"].quantity == 60
    assert _miss(await trader.buy(41)) == "quantity"

    # Turned down, it leaves the order as the user approved it, outside the plan.
    await trader.settle(change, "rejected_by_vendor")
    assert _miss(await trader.buy(100)) is None


async def test_a_plan_holds_only_where_it_was_approved_unless_widened(trader):
    elsewhere = str(uuid.uuid4())
    await trader.approve()
    assert _miss(await trader.buy(1)) is None
    ledger = trader.ledger(elsewhere)
    assert ledger.ids["workspace_id"] == elsewhere

    async def buy_elsewhere():
        return await trader.send(
            workspace_id=elsewhere, code="US.AAPL", side="BUY", qty=1, price=390, order_type="LIMIT"
        )

    # Its attempt is written with a workspace nothing else holds.
    assert _miss(await buy_elsewhere()) == "no plan"
    await trader.approve(this_workspace_only=False)
    assert _miss(await buy_elsewhere()) is None


@pytest.mark.parametrize("to", ["paused", "stopped"])
async def test_ending_a_plan_stops_the_order_it_let_out_but_did_not_send(trader, to):
    plan_id = await trader.approve()
    waiting = await trader.buy(10)

    await trader.move(plan_id, to)

    assert await trader.status(waiting) == ("refused", "plan_ended")
    assert _miss(await trader.buy(10)) == "no plan"


async def test_a_stricter_level_pauses_plans_and_only_the_user_resumes_one(trader):
    from src.packs.finance.database.order_attempts import consume_attempt
    from src.packs.finance.database.trading_plans import get_plan

    plan_id = await trader.approve()
    waiting = await trader.buy(10)

    await trader.set_level(live="approve_each")
    assert await trader.status(waiting) == ("refused", "approval_changed")
    assert await trader.move(plan_id, "active") is None, "the level takes no plans"
    await trader.set_level(live="plan_first")
    plan = await get_plan(trader.user_id, plan_id)
    assert (plan["status"], plan["status_reason"]) == ("paused", "level")
    assert _miss(await trader.buy(10)) == "no plan"

    assert await trader.move(plan_id, "active")
    again = await trader.buy(10)
    assert _miss(again) is None
    assert (await consume_attempt(again["attempt_id"]))["status"] == "submitting"


async def test_no_trading_refuses_what_waits_and_what_is_new_except_a_cancellation(trader):
    asked = await trader.buy(10)
    cancel = await trader.send(CANCEL, order_id="v9", exchange="US")

    await trader.set_level(live="no_trading")

    assert await trader.status(asked) == ("refused", "trading_disabled")
    assert await trader.status(cancel) == ("proposed", None)
    new = await trader.buy(10)
    assert await trader.status(new) == ("refused", "trading_disabled")


async def test_a_paper_level_leaves_the_live_one_and_its_plans_alone(trader):
    from src.packs.finance.database.trading_permission import current_levels

    await trader.approve()
    await trader.set_level(paper="no_trading")

    levels = await current_levels(trader.user_id)
    assert (levels.live.value, levels.paper.value) == ("plan_first", "no_trading")
    assert _miss(await trader.buy(10)) is None


async def test_a_plan_is_settled_once_answered(trader):
    from src.packs.finance.database.trading_plans import edit_plan, move_plan
    from src.packs.finance.trading_plans import PlanStatus, PlanTerms

    plan_id = await trader.approve()
    wider = PlanTerms(**{**APPLE, "max_quantity": 5000})

    assert await edit_plan(trader.user_id, plan_id, wider) is None
    assert await move_plan(trader.user_id, plan_id, PlanStatus.ACTIVE, approved=wider) is None
    assert await edit_plan("someone-else", plan_id, wider) is None
    assert _miss(await trader.buy(101)) == "quantity"


async def test_a_yes_puts_the_limits_the_user_saw_in_force(trader):
    from src.packs.finance.database import trading_plans as db
    from src.packs.finance.trading_plans import PlanStatus, PlanTerms

    seen, saved_since = PlanTerms(**APPLE), PlanTerms(**{**APPLE, "max_quantity": 5000})
    plan = await db.propose_plan(
        user_id=trader.user_id, message_id=str(uuid.uuid4()), tool_call_id="c", name="Apple",
        reason="because", terms=seen, workspace_id=trader.workspace_id, thread_id=None, run_id=None,
    )
    assert await db.edit_plan(trader.user_id, plan["plan_id"], saved_since)
    paper = PlanTerms(**{**APPLE, "mode": "paper"})
    assert await db.move_plan(trader.user_id, plan["plan_id"], PlanStatus.ACTIVE, approved=paper) is None

    row = await db.move_plan(trader.user_id, plan["plan_id"], PlanStatus.ACTIVE, approved=seen)

    assert row["terms"]["max_quantity"] == "100"
    assert _miss(await trader.buy(101)) == "quantity"


async def test_a_cancellation_goes_out_only_where_and_while_the_plan_holds(trader):
    plan_id = await trader.approve()
    order = await trader.buy(10)
    await trader.settle(order, "working", vendor_order_id="v1")
    ref = {"order_id": "v1", "exchange": "US"}

    assert _miss(await trader.send(CANCEL, workspace_id=str(uuid.uuid4()), **ref)) == "no plan"
    assert _miss(await trader.send(CANCEL, **ref)) is None
    async with trader.pool.connection() as conn:
        await conn.execute(
            "UPDATE trading_plans SET expires_at = NOW() - interval '1 minute' WHERE plan_id = %s",
            (plan_id,),
        )
    # Let out, it would be refused as it left, and so would every try after it.
    assert _miss(await trader.send(CANCEL, **ref)) == "no plan"


async def test_a_change_over_one_nobody_answered_for_asks(trader):
    await trader.approve()
    order = await trader.buy(10)
    await trader.settle(order, "working", vendor_order_id="v1")
    ref = {"order_id": "v1", "exchange": "US"}
    first = await trader.send(REPLACE, **ref, qty=20)
    await trader.settle(first, "unknown")
    assert _miss(await trader.send(REPLACE, **ref, price=380)) == "unread"


async def test_a_plan_in_force_is_listed_however_many_came_after(trader, monkeypatch):
    from src.packs.finance.database import trading_plans as db
    from src.packs.finance.trading_plans import PlanStatus

    monkeypatch.setattr(db, "_ENDED_LISTED", 2)
    oldest = await trader.approve("Oldest")
    for _ in range(3):
        await trader.move(await trader.approve(), "stopped")

    listed = await db.list_plans(trader.user_id, tuple(PlanStatus))

    assert [p["status"] for p in listed] == ["stopped", "stopped", "active"]
    assert listed[-1]["plan_id"] == oldest


async def test_the_connections_own_switch_outranks_a_plan(trader):
    await trader.approve()
    async with trader.pool.connection() as conn:
        await conn.execute(
            "UPDATE user_mcp_servers SET order_approval = '{\"live\": true}' WHERE user_id = %s",
            (trader.user_id,),
        )
    assert _miss(await trader.buy(10)) == "no plan"


class _Account:
    """What moomoo says the account holds, and how often it was asked."""

    def __init__(self) -> None:
        self.free: int | None = 100
        #: The orders it lists, by id: the size each stands at, and its state.
        self.orders: dict[str, tuple[int, str]] = {}
        self.reads: list[str] = []
        #: Its order list fails while its positions are still on the way.
        self.fails, self.ended = False, 0

    async def reader(self, user_id: str, server: str, *, reader: str, **_kw: Any):
        from src.server.services.brokerage_orders import (
            AttemptStatus,
            OrderOutcome,
            VendorOrder,
            adapter_for,
        )
        from src.server.services.orders.status_read import Listing, StatusReader

        account = self

        class _Reader(StatusReader):
            @asynccontextmanager
            async def client(self):
                yield None

            async def read(self, client, query):
                if account.fails:
                    await asyncio.sleep(0.05)
                    raise RuntimeError("the list did not come")
                return Listing(
                    [
                        VendorOrder(ref, OrderOutcome(status=AttemptStatus(state)), qty=Decimal(qty))
                        for ref, (qty, state) in account.orders.items()
                    ],
                    complete=True,
                )

            async def read_body(self, query):
                account.reads.append(query.tool)
                if account.fails:
                    try:
                        await asyncio.sleep(5)
                    finally:
                        account.ended += 1
                if account.free is None:
                    raise RuntimeError("the brokerage did not answer")
                return {"s": "ok", "d": [
                    {"code": "US.AAPL", "position_side": "LONG", "can_sell_qty": str(account.free)}
                ]}

        return _Reader(user_id, server, "moomoo", adapter_for("moomoo"), {}, reader)


@pytest.fixture
def account(monkeypatch) -> _Account:
    from src.server.services.orders import status_read

    held = _Account()
    monkeypatch.setattr(status_read, "status_reader", held.reader)
    return held


async def test_a_sell_goes_out_only_for_what_the_account_holds(trader, account):
    await trader.approve(**SELLS)

    assert _miss(await trader.sell(101)) == "may_short"
    assert _miss(await trader.sell(100)) is None
    # The brokerage has not seen that one yet, so its answer still says 100.
    assert _miss(await trader.sell(1)) == "may_short"


async def test_sells_sent_together_cannot_share_what_is_held(trader, account):
    await trader.approve(**SELLS)

    sent = await asyncio.gather(*(trader.sell(60) for _ in range(5)))

    assert sorted(_miss(a) or "out" for a in sent) == [*["may_short"] * 4, "out"]


async def test_a_sell_the_brokerage_has_counted_is_not_taken_off_twice(trader, account):
    await trader.approve(**SELLS)
    first = await trader.sell(60)
    await trader.settle(first, "working")
    account.free = 40
    async with trader.pool.connection() as conn:
        await conn.execute(
            "UPDATE order_attempts SET updated_at = NOW() - INTERVAL '1 minute' WHERE attempt_id = %s",
            (first["attempt_id"],),
        )

    assert _miss(await trader.sell(41)) == "may_short"
    assert _miss(await trader.sell(40)) is None


async def test_a_sell_asks_when_what_is_held_cannot_be_read(trader, account):
    await trader.approve(**SELLS)
    account.free = None
    assert _miss(await trader.sell(1)) == "may_short"


async def test_what_is_held_is_read_only_where_it_is_all_that_is_in_the_way(trader, account):
    await trader.approve(**SELLS)
    assert _miss(await trader.sell(10, price=399)) == "sell_price"
    assert _miss(await trader.buy(10)) == "side"
    assert account.reads == []


async def test_short_sales_go_out_once_the_user_allows_them(trader, account):
    await trader.approve(**SELLS)
    assert _miss(await trader.sell(10, side="SELL_SHORT")) == "short"
    await trader.allow_short()
    assert _miss(await trader.sell(10, side="SELL_SHORT")) is None
    assert _miss(await trader.sell(300)) is None
    assert account.reads == [], "nothing to check where a short sale is allowed"


async def test_a_change_to_a_sell_adds_no_more_than_is_held(trader, account):
    await trader.approve(**SELLS)
    first = await trader.sell(60)
    await trader.settle(first, "working", vendor_order_id="v1")
    account.free, account.orders = 40, {"v1": (60, "working")}
    async with trader.pool.connection() as conn:
        await conn.execute(
            "UPDATE order_attempts SET updated_at = NOW() - INTERVAL '1 minute' WHERE attempt_id = %s",
            (first["attempt_id"],),
        )
    ref = {"order_id": "v1", "exchange": "US"}

    assert _miss(await trader.send(REPLACE, **ref, qty=101, price=410)) == "may_short"
    assert _miss(await trader.send(REPLACE, **ref, qty=100, price=410)) is None


@pytest.mark.parametrize("listed", [{"v1": (20, "working")}, {"v1": (60, "cancelled")}, {}])
async def test_a_change_counts_on_no_more_than_the_brokerage_says_the_order_holds(
    trader, account, listed
):
    """Cut to 20 in the brokerage's own app, and the other 40 sold there."""
    await trader.approve(**SELLS)
    first = await trader.sell(60)
    await trader.settle(first, "working", vendor_order_id="v1")
    account.free, account.orders = 0, listed
    change = await trader.send(REPLACE, order_id="v1", exchange="US", qty=60, price=405)
    assert _miss(change) == "may_short"


async def test_a_sell_kept_waiting_is_not_sent_on_what_was_held_before(trader, account):
    from src.packs.finance.database.order_attempts import consume_attempt

    await trader.approve(**SELLS)
    prompt, kept = await trader.sell(10), await trader.sell(10)
    async with trader.pool.connection() as conn:
        await conn.execute(
            "UPDATE order_attempts SET plan = jsonb_set(plan, '{held_at}',"
            " to_jsonb(NOW() - INTERVAL '1 minute')) WHERE attempt_id = %s",
            (kept["attempt_id"],),
        )

    assert (await consume_attempt(prompt["attempt_id"]))["status"] == "submitting"
    assert await consume_attempt(kept["attempt_id"]) is None
    assert await trader.status(kept) == ("refused", "holdings_old")


async def test_what_was_held_is_judged_when_the_sell_is_let_go(trader, account):
    """Not when it was looked up, before a wait on the approval lock."""
    from src.packs.finance.database.order_attempts import consume_attempt
    from src.packs.finance.database.trading_plans import lock_order_approval

    await trader.approve(**SELLS)
    kept = await trader.sell(10)
    async with trader.pool.connection() as conn:
        await conn.execute(
            "UPDATE order_attempts SET plan = jsonb_set(plan, '{held_at}',"
            " to_jsonb(NOW() - INTERVAL '29 seconds')) WHERE attempt_id = %s",
            (kept["attempt_id"],),
        )
    async with trader.pool.connection() as conn, conn.transaction():
        async with conn.cursor() as cur:
            await lock_order_approval(cur, trader.user_id)
            waiting = asyncio.create_task(consume_attempt(kept["attempt_id"]))
            await asyncio.sleep(1.5)
    assert await waiting is None
    assert await trader.status(kept) == ("refused", "holdings_old")


async def test_a_read_that_fails_leaves_no_other_running(trader, account):
    await trader.approve(**SELLS)
    first = await trader.sell(60)
    await trader.settle(first, "working", vendor_order_id="v1")
    account.fails = True
    change = await trader.send(REPLACE, order_id="v1", exchange="US", qty=60, price=405)
    assert _miss(change) == "may_short"
    assert account.ended == 1


async def test_a_short_the_user_allowed_can_wait(trader, account):
    await trader.allow_short()
    assert "held_at" not in (await trader.sell(10))["plan"]


async def test_a_change_to_a_sell_the_user_approved_by_hand_asks(trader, account):
    """It may be a short sale they meant, which the plan says nothing of."""
    by_hand = await trader.sell(60)
    await trader.settle(by_hand, "working", vendor_order_id="v1")
    await trader.approve(**SELLS)
    change = await trader.send(REPLACE, order_id="v1", exchange="US", qty=60, price=405)
    assert _miss(change) == "may_short"


async def test_a_money_limit_leaves_every_sell_to_the_user(trader, account):
    await trader.approve(**SELLS | {"max_value": 100, "min_sell_price": None})
    assert _miss(await trader.sell(100, price=1)) == "sell_value"
