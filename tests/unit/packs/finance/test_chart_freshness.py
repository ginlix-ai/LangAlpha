"""A chart is not called late for minutes nobody traded in."""

import asyncio
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import pytest
from market_protocol import AssetClass, Tier, to_canonical

from src.data_client import freshness as freshness_mod
from src.packs.finance import chart_freshness

ET = ZoneInfo("America/New_York")
MIDDAY = datetime(2026, 12, 8, 11, 40, 20, tzinfo=ET)
EVENING = datetime(2026, 12, 8, 20, 30, tzinfo=ET)
QUIET_SINCE = MIDDAY.replace(minute=34, second=0)
REF = to_canonical("GOOD", asset_class=AssetClass.EQUITY)

pytestmark = pytest.mark.asyncio


def _bars(last: datetime) -> list[dict]:
    """Two bars ending at *last*, newest first as a provider may serve them."""
    return [
        {"time": int(at.timestamp() * 1000), "close": close}
        for at, close in ((last, 8.85), (last - timedelta(minutes=9), 8.80))
    ]


async def _measure(row, *, last=QUIET_SINCE, now=MIDDAY, interval="1min", tier=Tier.REALTIME):
    """The chart's freshness with *row* as the quote; None is no answer in time."""
    within = AsyncMock(return_value=None if row is None else ([(REF, row)] if row else [], None))
    with patch.object(chart_freshness, "QuoteCacheService") as service, \
         patch.object(freshness_mod, "_now", return_value=now):
        service.get_instance.return_value.quotes_within = within
        measured = await chart_freshness.measure_chart(
            "GOOD", interval, _bars(last), ref=REF, tier=tier, source="stub", user_id="u",
        )
    return measured, within


@pytest.mark.parametrize("interval, last, on_the_clock", [
    ("1min", QUIET_SINCE, "delayed"),
    ("1min", MIDDAY.replace(hour=10, minute=0, second=0), "stale"),
    ("1hour", MIDDAY.replace(hour=9, minute=0, second=0), "delayed"),
])
async def test_a_chart_ending_at_the_newest_minute_traded_is_not_called_late(interval, last, on_the_clock):
    f, _ = await _measure({"last_minute_close": 9.99}, last=last, interval=interval)
    assert f.label == on_the_clock
    f, _ = await _measure({"last_minute_close": 8.85}, last=last, interval=interval)
    # Never "live": a later minute can trade at the same price.
    assert (f.label, f.measured, f.lag_s) == ("unknown", False, None)
    assert (f.actual_latest, f.source, f.interval) == (int(last.timestamp() * 1000), "stub", interval)


async def test_a_session_that_ended_on_a_quiet_stretch_is_not_called_incomplete():
    last = MIDDAY.replace(hour=15, minute=25, second=0)
    f, _ = await _measure({"last_minute_close": 9.99}, last=last, now=EVENING)
    assert f.label == "incomplete"
    f, _ = await _measure({"last_minute_close": 8.85}, last=last, now=EVENING)
    assert (f.label, f.closed) == ("unknown", True)


@pytest.mark.parametrize("row", [
    {"last_minute_close": 8.90},  # a newer minute traded
    {"last_minute_close": None},
    {"last_minute_close": "8.85"},
    {"price": 8.85},  # a provider that does not state it
    {},
    None,
])
async def test_with_nothing_to_say_otherwise_the_chart_reads_late(row):
    f, _ = await _measure(row)
    assert (f.label, f.lag_s) == ("delayed", 300)


@pytest.mark.parametrize("tier, last", [
    (Tier.DELAYED_15M, MIDDAY.replace(minute=24, second=0)),
    (Tier.REALTIME, MIDDAY.replace(minute=39, second=0)),
])
async def test_the_quote_is_read_only_for_a_realtime_chart_about_to_read_late(tier, last):
    f, within = await _measure({"last_minute_close": 8.85}, last=last, tier=tier)
    assert f.label == ("delayed" if tier == Tier.DELAYED_15M else "live")
    within.assert_not_awaited()


async def test_a_chart_that_stops_waiting_leaves_the_shared_quote_to_others():
    from src.server.services.cache.quote_cache_service import QuoteCacheService

    service, release = QuoteCacheService.get_instance(), asyncio.Event()

    async def slow_batch(request, user_id):
        await release.wait()
        return {key: {"symbol": "GOOD", "price": 8.85} for _, key in request}, None

    cache = AsyncMock()
    cache.mget = AsyncMock(side_effect=lambda keys: [None] * len(keys))
    with patch.object(service, "_fetch_batch", slow_batch), \
         patch("src.server.services.cache.quote_cache_service.get_cache_client", return_value=cache), \
         patch("src.server.services.cache.quote_cache_service.fill_quote_names", AsyncMock()):
        chart = asyncio.create_task(service.quotes_within([REF], "u", 0.02))
        await asyncio.sleep(0)
        page = asyncio.create_task(service.get_quotes([REF], "u"))
        assert await chart is None
        release.set()
        assert [row["price"] for _, row in await asyncio.wait_for(page, 1)] == [8.85]
