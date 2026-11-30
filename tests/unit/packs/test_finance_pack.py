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


def test_services_stop_in_the_reverse_of_their_start():
    """The logo client closes last and the warm-up is cancelled first."""
    services = finance.PACK.server().services

    assert services[0] is finance._logo_client
    assert services[-1] is finance._brokerage_marks
    assert services.index(finance._market_data_feeds) < services.index(
        finance._price_monitor
    )
