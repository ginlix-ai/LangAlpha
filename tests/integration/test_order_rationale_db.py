"""What an order rested on, against real Postgres: written once with the
attempt, held to the user's rule in the same transaction, and read back by
the history, whatever happened to the originals since."""

# The fixtures come from the trading plan suite; each test takes them by name.
# ruff: noqa: F811

from __future__ import annotations

import uuid
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from src.packs.finance import order_rationale
from tests.integration.test_trading_plans_db import (  # noqa: F401
    CANCEL,
    PLACE,
    REPLACE,
    STAMP_ACTIONS,
    trader,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.pack("finance"),
    pytest.mark.asyncio(loop_scope="session"),
]

ORDER = {"code": "US.AAPL", "side": "BUY", "qty": 10, "price": 390, "order_type": "LIMIT"}
FILE = {
    "name": "Apple.md", "mime_type": "text/markdown", "size": 2, "sha256": "ab" * 32,
    "saved_at": "2026-12-31T18:00:00+00:00", "path": "Apple.md", "shared": False,
    "source": "drive", "space_id": "s1", "folder": "personal", "entry_id": "e1", "seq": 3, "memo": True,
}


@pytest_asyncio.fixture(loop_scope="session")
async def desk(trader, monkeypatch, test_db_pool):
    from src.packs.finance.database import order_history

    monkeypatch.setattr(order_history, "get_db_connection", test_db_pool.connection)
    keep = AsyncMock(side_effect=lambda _u, _w, paths, **_k: [FILE] if paths else [])
    monkeypatch.setattr(order_rationale, "keep_files", keep)
    trader.keep = keep
    return trader


async def _rule(who, **rules: str) -> None:
    from src.packs.finance.database.trading_permission import set_trading_permission
    from src.server.services.trading_permission import RationaleRule

    await set_trading_permission(who.user_id, **{k: RationaleRule(v) for k, v in rules.items()})


async def _send(who, rationale: Any = None, tool: str = PLACE, message: str | None = None, **args: Any):
    from src.packs.finance.database.order_attempts import get_attempt

    args = {"acc_id": "77", **(args or ORDER)}
    proposed = await who.ledger().propose(
        message or str(uuid.uuid4()), "call", tool,
        {
            "vendor": "moomoo", "server": "moomoo", "tool": tool, "approval": True,
            "preapproval": True, "order": {"action": STAMP_ACTIONS[tool], "mode": "live"},
            "parameters": list(args),
        },
        args, rationale,
    )
    return await get_attempt(proposed.attempt_id), proposed


async def test_a_resume_shows_what_the_first_pass_kept(desk):
    message = str(uuid.uuid4())
    rationale = {"reason": "Trim before earnings.", "files": ["Apple.md"]}
    first, shown = await _send(desk, rationale, message=message)
    assert first["rationale"] == {"reason": "Trim before earnings.", "files": [FILE]}
    assert shown.summary["rationale"]["files"][0]["seq"] == 3

    desk.keep.reset_mock()
    again, _ = await _send(desk, rationale, message=message)
    assert again["attempt_id"] == first["attempt_id"] and again["rationale"] == first["rationale"]
    desk.keep.assert_not_awaited()


async def test_a_recorded_order_is_not_judged_again_when_the_rule_changes(desk):
    """The user may have approved the card as it stood, and what the order
    keeps is what the first pass kept, never the call read a second time."""
    await _rule(desk, live_rationale="off")
    message = str(uuid.uuid4())
    first, _ = await _send(desk, {"reason": "why", "files": ["Apple.md"]}, message=message)
    desk.keep.assert_not_awaited()
    await _rule(desk, live_rationale="required")
    again, asked = await _send(desk, {"reason": "why", "files": ["Apple.md"]}, message=message)
    assert again["attempt_id"] == first["attempt_id"] and asked.awaiting_decision
    assert again["rationale"] is None and "rationale" not in asked.summary
    desk.keep.assert_not_awaited()


async def test_a_refusal_is_written_with_its_order_or_not_at_all(desk, monkeypatch):
    from src.server.services.egress import order_ledger

    await _rule(desk, live_rationale="required")
    message = str(uuid.uuid4())
    real = order_ledger.refuse_attempt
    monkeypatch.setattr(order_ledger, "refuse_attempt", AsyncMock(side_effect=ConnectionError))
    with pytest.raises(ConnectionError):
        await _send(desk, message=message)
    assert await desk.ledger().find(message, "call") is None
    monkeypatch.setattr(order_ledger, "refuse_attempt", real)
    row, _ = await _send(desk, message=message)
    assert (row["status"], row["failure"]["code"]) == ("refused", "reason_required")


async def test_a_required_reason_holds_new_orders_and_no_cancellation(desk):
    await _rule(desk, live_rationale="required")
    for rationale in (None, {"files": ["Apple.md"]}):
        row, asked = await _send(desk, rationale)
        assert (row["status"], row["failure"]["code"]) == ("refused", "reason_required")
        assert "order_rationale.reason" in row["failure"]["message"]
        assert not asked.awaiting_decision

    placed, asked = await _send(desk, {"reason": "Adding on the dip."})
    assert placed["status"] == "proposed" and asked.awaiting_decision
    await desk.settle(placed, "working", vendor_order_id="9001")

    change, _ = await _send(desk, tool=REPLACE, order_id="9001", price=380)
    assert change["status"] == "proposed"
    # It goes on under its order's reason, which the order's own row holds.
    assert change["parent_attempt_id"] == placed["attempt_id"]
    assert change["rationale"] is None
    # Nothing a rationale says holds back a withdrawal.
    desk.keep.side_effect = order_rationale.Refused("gone.md was not attached")
    for rationale in (None, {"files": ["gone.md"]}, {"reason": 3}):
        cancel, _ = await _send(desk, rationale, tool=CANCEL, order_id="9001")
        assert cancel["status"] == "proposed" and cancel["rationale"] is None


async def test_the_rule_for_paper_says_nothing_of_real_money(desk):
    await _rule(desk, paper_rationale="required")
    row, _ = await _send(desk)
    assert row["status"] == "proposed"


async def test_turned_off_nothing_is_kept(desk):
    await _rule(desk, live_rationale="off")
    desk.keep.side_effect = order_rationale.Refused("gone.md was not attached")
    for rationale in ({"reason": "why"}, {"files": ["gone.md"]}, {"reason": 3}):
        row, _ = await _send(desk, rationale)
        assert row["status"] == "proposed" and row["rationale"] is None


async def test_a_file_that_cannot_be_kept_stops_the_order_with_why(desk):
    desk.keep.side_effect = order_rationale.Refused("gone.md was not attached: no file there")
    row, asked = await _send(desk, {"reason": "x", "files": ["gone.md"]})
    assert (row["status"], row["failure"]["code"]) == ("refused", "rationale_refused")
    assert "gone.md" in row["failure"]["message"] and not asked.awaiting_decision


async def test_an_order_under_a_plan_keeps_that_plans_thesis(desk):
    plan_id = await desk.approve()
    row, _ = await _send(desk, {"reason": "Second buy."})
    assert row["plan_id"] == plan_id and not row["approval_required"]
    assert row["rationale"]["reason"] == "Second buy."
    assert row["rationale"]["plan"] == {
        "plan_id": plan_id, "name": "Apple", "reason": "because", "edited": False, "files": [],
    }


async def test_an_order_keeps_the_plan_it_names_beside_the_one_that_let_it_out(desk):
    ended = await desk.approve()
    await desk.move(ended, "stopped")
    plan_id = await desk.approve()
    row, _ = await _send(desk, {"reason": "Second buy.", "plan_id": ended})
    assert row["plan_id"] == row["plan"]["plan_id"] == plan_id
    assert row["rationale"]["plan"]["plan_id"] == ended


async def test_a_cancellation_under_a_plan_carries_no_rationale(desk):
    plan_id = await desk.approve()
    placed, _ = await _send(desk, {"reason": "First buy."})
    await desk.settle(placed, "working", vendor_order_id="9003")
    cancel, _ = await _send(desk, tool=CANCEL, order_id="9003")
    assert cancel["plan_id"] == plan_id and cancel["rationale"] is None


async def test_following_a_plan_never_lets_an_order_out(desk):
    plan_id = await desk.approve()
    past, asked = await _send(desk, {"plan_id": plan_id}, **{**ORDER, "qty": 500})
    assert past["status"] == "proposed" and past["plan_id"] is None and asked.awaiting_decision
    assert past["rationale"]["plan"]["plan_id"] == plan_id

    await desk.move(plan_id, "stopped")
    ended, asked = await _send(desk, {"plan_id": plan_id})
    assert ended["status"] == "proposed" and ended["plan_id"] is None and asked.awaiting_decision
    assert ended["rationale"]["plan"]["name"] == "Apple"


async def test_another_persons_plan_cannot_be_followed(desk):
    row, _ = await _send(desk, {"plan_id": str(uuid.uuid4())})
    assert (row["status"], row["failure"]["code"]) == ("refused", "rationale_refused")


async def test_the_history_reads_it_back_with_each_changes_own(desk):
    from src.packs.finance.database.order_history import list_orders
    from src.server.models.orders import attempt_row_to_response

    placed, _ = await _send(desk, {"reason": "First.", "files": ["Apple.md"]})
    await desk.settle(placed, "working", vendor_order_id="9002")
    change, _ = await _send(desk, {"reason": "Lower."}, tool=REPLACE, order_id="9002", price=380)
    await desk.settle(change, "working", vendor_order_id="9002")

    rows, _ = await list_orders(desk.user_id, symbol="AAPL")
    (order,) = [attempt_row_to_response(r) for r in rows]
    assert order.rationale.reason == "First." and order.rationale.files[0].name == "Apple.md"
    assert [a.rationale.reason for a in order.amendments] == ["Lower."]
    assert (await list_orders(desk.user_id, symbol="MSFT"))[0] == []


async def test_changing_a_rule_leaves_the_levels_and_their_history_alone(desk):
    from src.packs.finance.database.trading_permission import current_levels

    async with desk.pool.connection() as conn:
        count = "SELECT count(*) AS n FROM trading_permission_events WHERE user_id = %s"
        before = (await (await conn.execute(count, (desk.user_id,))).fetchone())["n"]
    was = await current_levels(desk.user_id)
    await _rule(desk, live_rationale="required")
    await desk.set_level(paper="approve_each")
    now = await current_levels(desk.user_id)
    assert (now.live, now.live_rationale.value, now.paper_rationale.value) == (was.live, "required", "optional")
    async with desk.pool.connection() as conn:
        after = (await (await conn.execute(count, (desk.user_id,))).fetchone())["n"]
    assert after == before + 1  # the level's own change
