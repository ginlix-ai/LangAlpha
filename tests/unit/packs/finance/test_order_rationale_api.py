"""Reading back what an order rested on: only its owner opens a file, only one
the order named, and only while a shared original is still within reach; and
the agent's own answer names neither the account nor the brokerage's ids."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import Response
from httpx import ASGITransport, AsyncClient

from src.packs.finance import order_rationale_api as subject
from tests.conftest import create_test_app

pytestmark = [pytest.mark.pack("finance"), pytest.mark.asyncio]

ORDER = "11111111-2222-4333-8444-555555555555"
PLAN = "66666666-2222-4333-8444-555555555555"


def _file(sha: str, **over) -> dict:
    return {
        "name": f"{sha}.md", "mime_type": "text/markdown", "size": 2, "sha256": sha,
        "saved_at": "2026-12-31T18:00:00+00:00", "path": f"notes/{sha}.md", "shared": False,
        "source": "drive", "space_id": "s1", "folder": "personal", "entry_id": f"e-{sha}",
        "seq": 3, "memo": True, **over,
    }


def _row(**over) -> dict:
    return {
        "attempt_id": ORDER, "server": "moomoo", "vendor": "moomoo", "tool": "trading_order_place",
        "action": "place", "mode": "live", "account_ref": "12345678",
        "order_json": {
            "instrument": {"kind": "equity", "symbol": "AAPL"}, "side": "sell", "qty": "40",
            "order_type": "limit", "limit_price": "345", "currency": "USD",
        },
        "status": "filled", "approval_required": False, "vendor_order_id": "900104",
        "dispatched_at": datetime(2026, 12, 31, tzinfo=timezone.utc),
        "created_at": datetime(2026, 12, 31, tzinfo=timezone.utc),
        "filled_qty": Decimal("40"), "avg_fill_price": Decimal("345.10"),
        "rationale": {
            "reason": "Trim account 12345678 before earnings.",
            "files": [_file("a1"), _file("b2", shared=True, space_id="s2")],
            "plan": {"plan_id": PLAN, "name": "Trim", "reason": "why", "edited": False, "files": [_file("c3", memo=False)]},
        },
        **over,
    }


@pytest_asyncio.fixture
async def desk(monkeypatch):
    state = SimpleNamespace(
        order=AsyncMock(return_value=_row()),
        listed=AsyncMock(return_value=([_row()], "next")),
        plan=AsyncMock(return_value={"files": [_file("p9")]}),
        reaches=AsyncMock(return_value=True),
        now=AsyncMock(return_value=SimpleNamespace(path="moved.md", seq=5)),
        kept=AsyncMock(side_effect=lambda *a, **k: Response(b"ok")),
    )
    monkeypatch.setattr(subject.order_history, "get_order", state.order)
    monkeypatch.setattr(subject.order_history, "list_orders", state.listed)
    monkeypatch.setattr(subject, "get_plan", state.plan)
    monkeypatch.setattr(subject, "still_reaches", state.reaches)
    monkeypatch.setattr(subject, "drive_now", state.now)
    monkeypatch.setattr(subject, "kept_file", state.kept)
    app = create_test_app(subject.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        state.get = client.get
        yield state


async def test_an_order_opens_its_own_files_and_its_plans(desk):
    for sha in ("a1", "b2", "c3"):
        assert (await desk.get(f"/api/v1/orders/{ORDER}/files/{sha}")).status_code == 200
    assert desk.kept.await_args.args == ("finance", "test-user-123", "c3")
    await desk.get(f"/api/v1/orders/{ORDER}/files/a1", params={"download": "true"})
    assert desk.kept.await_args.kwargs["download"] is True


async def test_a_file_the_order_did_not_name_is_not_found(desk):
    assert (await desk.get(f"/api/v1/orders/{ORDER}/files/p9")).status_code == 404
    desk.kept.assert_not_awaited()


async def test_someone_elses_order_or_plan_is_not_found(desk):
    desk.order.return_value = desk.plan.return_value = None
    for path in (
        f"orders/{ORDER}/files", f"orders/{ORDER}/files/a1", f"users/me/past-orders/{ORDER}",
        f"users/me/trading-plans/{PLAN}/files", f"users/me/trading-plans/{PLAN}/files/p9",
    ):
        assert (await desk.get(f"/api/v1/{path}")).status_code == 404, path
    desk.kept.assert_not_awaited()


async def test_a_brokerages_own_id_is_told_where_the_right_one_is(desk):
    answer = await desk.get("/api/v1/users/me/past-orders/70001")
    assert answer.status_code == 404 and "`la orders list`" in answer.json()["detail"]
    desk.order.assert_not_awaited()


async def test_a_copy_from_a_shared_place_opens_only_while_it_is_shared(desk):
    desk.reaches.return_value = False
    assert (await desk.get(f"/api/v1/orders/{ORDER}/files/b2")).status_code == 403
    # The user's own copy is theirs whatever became of the original.
    assert (await desk.get(f"/api/v1/orders/{ORDER}/files/a1")).status_code == 200


async def test_a_copy_that_is_also_the_users_own_opens_whoever_shared_the_other(desk):
    row = _row()
    row["rationale"]["files"] = [_file("a1", shared=True, space_id="s2"), _file("a1")]
    desk.order.return_value = row
    desk.reaches.return_value = False
    assert (await desk.get(f"/api/v1/orders/{ORDER}/files/a1")).status_code == 200


async def test_the_agent_reads_each_change_with_its_own_reason(desk):
    at = datetime(2027, 1, 1, tzinfo=timezone.utc)
    desk.order.return_value = _row(amendments=[
        {"attempt_id": PLAN, "action": "replace", "order_json": {"qty": "40", "limit_price": "350.00"},
         "dispatched_at": at, "rationale": {"reason": "In 12345678, a stronger price.", "files": [_file("d4")]}},
        {"attempt_id": PLAN, "action": "cancel", "order_json": {}, "dispatched_at": at, "rationale": None},
    ])
    change, cancel = (await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")).json()["changes"]
    assert (change["action"], change["terms"]) == ("replace", "40 at 350")
    assert change["reason"] == "In ending 5678, a stronger price." and change["files"][0]["version"] == "memo v3"
    assert (cancel["terms"], cancel["reason"]) == ("", None)


async def test_the_agent_hears_which_plan_let_an_order_out_and_which_each_call_follows(desk):
    """An order can follow one plan and go out under another, and a change can
    follow its own."""
    other = {"plan_id": ORDER, "name": "Ladder", "reason": "Scale out.", "edited": False, "files": []}
    at = datetime(2027, 1, 1, tzinfo=timezone.utc)
    desk.order.return_value = _row(
        plan={"plan_id": ORDER, "name": "Ladder"},
        amendments=[
            {"attempt_id": PLAN, "action": "replace", "order_json": {"qty": "40"}, "dispatched_at": at,
             "rationale": {"plan": plan}}
            for plan in (other, _row()["rationale"]["plan"])
        ],
    )
    body = (await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")).json()
    assert (body["approval"], body["sent_under"], body["plan"]["name"]) == ("sent under a trading plan", "Ladder", "Trim")
    own, same = body["changes"]
    assert own["plan"]["reason"] == "Scale out." and same["plan"] is None


@pytest.mark.parametrize(
    ("order", "terms"),
    [
        ({"qty": "40", "limit_price": "350", "stop_price": "345"}, "40 at 350, stop 345"),
        ({"stop_price": "345.50"}, "stop 345.5"),
        ({"qty": "40", "order_type": "market", "time_in_force": "gtc"}, "40, market, gtc"),
        ({"qty": "40", "order_type": "limit", "limit_price": "350"}, "40 at 350"),
        ({"notional": {"amount": "500.00", "currency": "USD"}, "limit_price": "350"}, "500 USD at 350"),
    ],
)
async def test_a_change_says_everything_it_asked_for_and_what_let_it_out(desk, order, terms):
    """The plan that let a change out need not be the one it follows."""
    at = datetime(2027, 1, 1, tzinfo=timezone.utc)
    desk.order.return_value = _row(amendments=[
        {"attempt_id": PLAN, "action": "replace", "order_json": order, "dispatched_at": at,
         "plan": plan, "rationale": None}
        for plan in ({"plan_id": ORDER, "name": "Ladder"}, {"plan_id": ORDER, "name": "Ladder", "miss": {"code": "side"}})
    ])
    under, outside = (await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")).json()["changes"]
    assert under["terms"] == terms
    assert (under["sent_under"], outside["sent_under"]) == ("Ladder", None)


@pytest.mark.parametrize(
    ("asked", "summary"),
    [
        ({"target_ref": "9", "qty": "12", "limit_price": "350"}, "replace: sell 12 AAPL, limit $350.00, at moomoo"),
        ({"target_ref": "9", "order_type": "market"}, "replace: sell 40 AAPL, market, at moomoo"),
        ({"target_ref": "9", "notional": {"amount": "500", "currency": "USD"}, "instrument": {"kind": "option", "option_id": "x"}},
         "replace: sell $500.00 AAPL, limit $345.00, at moomoo"),
    ],
)
async def test_a_change_still_asked_about_says_which_order_it_is_for(desk, asked, summary):
    """Its own row is listed until the brokerage takes it, and names that order by id alone."""
    desk.order.return_value = _row(
        action="replace", status="pending_confirm", order_json=asked, target_order_json=_row()["order_json"]
    )
    assert (await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")).json()["summary"] == summary


async def test_an_order_placed_elsewhere_is_not_one_never_sent(desk):
    desk.order.return_value = _row(action="watch", dispatched_at=None)
    body = (await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")).json()
    assert body["approval"] == "placed outside the app"


async def test_a_plan_opens_its_files_and_says_how_they_stand(desk):
    assert (await desk.get(f"/api/v1/users/me/trading-plans/{PLAN}/files/p9")).status_code == 200
    items = (await desk.get(f"/api/v1/users/me/trading-plans/{PLAN}/files")).json()["items"]
    assert items == [{"space_id": "s1", "entry_id": "e-p9", "path": "moved.md", "seq": 5}]


async def test_a_file_that_cannot_be_looked_for_is_left_out(desk):
    async def now(_user, space, entry):
        if space == "s2":
            return None
        return SimpleNamespace(path=None, seq=None) if entry == "e-a1" else SimpleNamespace(path="c.md", seq=1)

    desk.now.side_effect = now
    items = (await desk.get(f"/api/v1/orders/{ORDER}/files")).json()["items"]
    assert {i["entry_id"]: i["path"] for i in items} == {"e-a1": None, "e-c3": "c.md"}


async def test_two_versions_of_one_file_are_looked_for_once(desk):
    row = _row()
    row["rationale"]["plan"]["files"] = [_file("a0", entry_id="e-a1", seq=1)]
    desk.order.return_value = row
    items = (await desk.get(f"/api/v1/orders/{ORDER}/files")).json()["items"]
    assert [i["entry_id"] for i in items] == ["e-a1", "e-b2"]


async def test_the_agent_hears_which_workspace_a_file_is_in(desk):
    """Its orders come from every workspace, and a path alone would be read in
    the one it is asking from."""
    row = _row()
    row["rationale"]["files"] = [
        _file("a1", source="workspace", workspace_id="w7", space_id=None, folder=None, entry_id=None, memo=False),
        _file("b2", workspace_id="w8", folder="org"),
    ]
    desk.order.return_value = row
    files = (await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")).json()["files"]
    assert [(f["path"], f["workspace_id"]) for f in files] == [
        ("notes/a1.md", "w7"), (".agents/drive/org/notes/b2.md", None),
    ]


async def test_the_agents_answer_names_no_account_and_no_brokerage_id(desk):
    listed = await desk.get("/api/v1/users/me/past-orders", params={"symbol": " aapl "})
    assert desk.listed.await_args.kwargs["symbol"] == "AAPL"
    one = await desk.get(f"/api/v1/users/me/past-orders/{ORDER}")
    assert "12345678" not in listed.text + one.text and "900104" not in listed.text + one.text
    body = one.json()
    assert body["reason"] == "Trim account ending 5678 before earnings."
    assert body["approval"] == "sent without asking"
    assert body["filled"] == "40 at 345.1"
    assert body["files"][0] == {
        "name": "a1.md", "version": "memo v3", "path": ".agents/drive/personal/notes/a1.md", "workspace_id": None,
    }
    assert body["plan"]["files"][0]["version"] == "saved 2026-12-31 18:00 UTC"
    assert listed.json()["next_cursor"] == "next"
