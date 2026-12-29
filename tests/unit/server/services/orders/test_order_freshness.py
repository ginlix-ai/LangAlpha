"""When an open order's status is told as old, and whose it is to put right."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.config.models import OrderReconcileConfig
from src.server.services.orders.freshness import stale_reasons

pytestmark = pytest.mark.asyncio

_CONNECTIONS = "src.server.services.orders.freshness.list_connections"
_MOOMOO = "https://mcp.moomoo.com/mcp"


def _row(status="working", *, minutes=1, **overrides):
    return {
        "attempt_id": "a1",
        "read_server": "moomoo",
        "vendor": "moomoo",
        "action": "place",
        "status": status,
        "is_open": True,
        "vendor_order_id": "9001",
        "dispatched_at": datetime.now(timezone.utc),
        "order_json": {},
        "updated_at": datetime.now(timezone.utc) - timedelta(minutes=minutes),
        **overrides,
    }


def _connection(status="connected", *, name="moomoo", url=_MOOMOO):
    return {"server_name": name, "server_url": url, "status": status}


async def _reason(row, *connections):
    with patch(_CONNECTIONS, new=AsyncMock(return_value=list(connections))):
        return (await stale_reasons("u1", [row])).get("a1")


@pytest.mark.parametrize("status", ["submitted", "working", "partially_filled", "pending_confirm", "unknown"])
async def test_an_order_read_as_usual_says_nothing(status):
    assert await _reason(_row(status), _connection()) is None


@pytest.mark.parametrize("status", ["revoked", "needs_reauth"])
async def test_a_lost_connection_is_said_at_once(status):
    assert await _reason(_row(minutes=0), _connection(status)) == "disconnected"


async def test_a_connection_still_serving_its_token_is_not_lost():
    assert await _reason(_row(), _connection("refresh_ambiguous")) is None


async def test_a_removed_connection_is_lost():
    webull = _connection(name="webull", url="https://api.webull.com/mcp")
    assert await _reason(_row(), webull) == "disconnected"


async def test_a_broker_connected_again_under_another_name_is_not_asked_for_twice():
    """And nothing reads the order through that one, however new its status is."""
    assert await _reason(_row(minutes=0), _connection(name="my_moomoo")) == "unanswered"


async def test_silence_on_a_working_connection_is_said_once_it_lasts():
    assert await _reason(_row(minutes=5), _connection()) is None
    assert await _reason(_row(minutes=60), _connection()) == "unanswered"


async def test_the_wait_grows_with_a_slower_sweep():
    config = OrderReconcileConfig(interval_seconds=600, open_after_seconds=600)
    with patch("src.server.services.orders.freshness.get_order_reconcile_config", return_value=config):
        assert await _reason(_row(minutes=60), _connection()) is None
        assert await _reason(_row(minutes=120), _connection()) == "unanswered"


@pytest.mark.parametrize(
    "row",
    [
        pytest.param({"status": "proposed", "vendor_order_id": None}, id="waits on the user"),
        pytest.param({"status": "approved", "vendor_order_id": None}, id="not sent yet"),
        pytest.param({"status": "submitting", "dispatched_at": None}, id="never left"),
        pytest.param({"status": "pending_confirm", "vendor_order_id": None}, id="asks the user"),
        pytest.param({"status": "submitted", "action": "exercise"}, id="no brokerage lists it"),
        pytest.param({"status": "working", "is_open": False}, id="followed no more"),
        pytest.param({"status": "filled", "is_open": False}, id="over"),
    ],
)
async def test_an_order_the_brokerage_cannot_move_is_never_old(row):
    """And costs the page no look at the connections."""
    connections = AsyncMock(return_value=[_connection("revoked")])
    with patch(_CONNECTIONS, new=connections):
        assert await stale_reasons("u1", [_row(minutes=600, **row)]) == {}
    connections.assert_not_awaited()


@pytest.mark.parametrize(
    "row",
    [
        pytest.param({"status": "submitting", "vendor_order_id": None}, id="answer lost"),
        pytest.param({"status": "unknown", "vendor_order_id": None}, id="answer unreadable"),
        pytest.param(
            {"status": "submitted", "vendor_order_id": None, "order_json": {"submission_id": "s1"}},
            id="known by its submission",
        ),
        pytest.param({"status": "submitted", "vendor_order_id": None}, id="taken without a number"),
    ],
)
async def test_an_order_with_no_number_can_be_old_all_the_same(row):
    assert await _reason(_row(minutes=60, **row), _connection()) == "unanswered"
