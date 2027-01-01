"""What finance's services owe the server that starts and stops them."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.packs.finance import pack as finance


@pytest.mark.asyncio
async def test_feeds_opened_by_something_else_are_stopped_too():
    """The real-time proxy opens feeds of its own on the same class."""
    started, opened_elsewhere = MagicMock(), MagicMock()
    for feed in (started, opened_elsewhere):
        feed.start, feed.stop = AsyncMock(), AsyncMock()

    with (
        patch(
            "src.server.services.market_data_feed.DEFAULT_WS_FEEDS",
            [("stock", "second", "realtime")],
        ),
        patch(
            "src.server.services.market_data_feed.MarketDataFeed.get_instance",
            return_value=started,
        ),
        patch(
            "src.server.services.market_data_feed.MarketDataFeed.all_instances",
            return_value=[started, opened_elsewhere],
        ),
    ):
        async with finance._market_data_feeds():
            started.start.assert_awaited_once()
            opened_elsewhere.stop.assert_not_awaited()

    started.stop.assert_awaited_once()
    opened_elsewhere.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_service_that_failed_to_start_is_still_stopped():
    monitor = MagicMock()
    monitor.start = AsyncMock(side_effect=RuntimeError("redis is down"))
    monitor.stop = AsyncMock()

    with patch(
        "src.server.services.price_monitor.PriceMonitorService.get_instance",
        return_value=monitor,
    ):
        async with finance._price_monitor():
            pass

    monitor.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_the_mark_warm_up_is_cancelled_and_awaited_on_exit():
    """Awaited, so its lock is released before the server closes Redis."""
    released = asyncio.Event()

    async def warm(_sources):
        try:
            await asyncio.Event().wait()
        finally:
            released.set()

    with (
        patch(
            "src.config.settings.is_brokerage_marks_warm_on_startup_enabled",
            return_value=True,
        ),
        patch("src.server.services.brand_icons.warm_marks", warm),
    ):
        async with finance._brokerage_marks():
            await asyncio.sleep(0)
            assert not released.is_set()

    assert released.is_set()


@pytest.mark.asyncio
async def test_no_mark_warm_up_where_the_setting_is_off():
    with (
        patch(
            "src.config.settings.is_brokerage_marks_warm_on_startup_enabled",
            return_value=False,
        ),
        patch("src.server.services.brand_icons.warm_marks") as warm,
    ):
        async with finance._brokerage_marks():
            pass

    warm.assert_not_called()


def test_services_are_listed_so_the_logo_client_closes_last():
    """The server stops them in reverse: the warm-up first, the client last."""
    services = finance.PACK.server.services

    assert services[0] is finance._logo_client
    assert services[-1] is finance._brokerage_marks
    assert services.index(finance._market_data_feeds) < services.index(
        finance._price_monitor
    )


def test_the_boot_check_reads_the_routing_ruleset():
    with patch("src.data_client.registry.read_routing_ruleset") as read:
        for check in finance.PACK.server.boot_checks:
            check()

    read.assert_called_once_with()


def test_the_market_target_job_has_its_executor():
    """Without it a price alert's delivery fails every attempt until dead."""
    from src.packs.finance.database.market_targets import HOOK_TYPE
    from src.server.ports import outbox as outbox_port
    from src.server.services.market_targets.delivery import execute_market_target

    with patch.dict(outbox_port._EXECUTORS, clear=True):
        for register in finance.PACK.server.outbox_executors:
            register()

        assert outbox_port._EXECUTORS[HOOK_TYPE] is execute_market_target


@pytest.mark.asyncio
async def test_a_drain_stops_the_price_monitor():
    """It starts turns, and a drain can come long before shutdown."""
    monitor = MagicMock()
    monitor.stop = AsyncMock()

    with patch(
        "src.server.services.price_monitor.PriceMonitorService.get_instance",
        return_value=monitor,
    ):
        for _name, stop in finance.PACK.server.turn_starters:
            await stop()

    monitor.stop.assert_awaited_once()


@pytest.mark.parametrize("user_id", ["u-1", None])
def test_a_turns_order_ledger_is_finances_turn_input_where_it_has_a_user(user_id):
    from src.packs import TurnIds, turn_inputs
    from src.server.services.egress.order_ledger import OrderAttemptLedger

    ids = TurnIds(
        user_id=user_id,
        workspace_id="ws-1",
        thread_id="t-1",
        run_id="r-1",
        turn_index=2,
        runs_in="stand-in",
    )
    with patch("src.packs.load_packs", return_value=(finance.PACK,)):
        inputs = turn_inputs(ids)

    if user_id is None:
        assert inputs == {}
        return
    ledger = inputs["finance"]
    assert isinstance(ledger, OrderAttemptLedger)
    assert vars(ledger) == {
        "_user_id": "u-1",
        "_workspace_id": "ws-1",
        "_thread_id": "t-1",
        "_run_id": "r-1",
        "_turn_index": 2,
        "_runs_in": "stand-in",
    }
