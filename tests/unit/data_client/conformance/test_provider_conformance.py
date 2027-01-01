"""FMP's bar reads over live captures, and the WebSocket bar over a real frame."""

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from market_protocol import OhlcvBar
from market_protocol.calendars import get_calendar
from market_protocol.enums import MarketPhase
from src.data_client.fmp.data_source import FMPDataSource


@asynccontextmanager
async def _fmp_client(**answers):
    yield SimpleNamespace(**{name: AsyncMock(return_value=rows) for name, rows in answers.items()})


@pytest.mark.asyncio
async def test_fmp_hk_bars_open_inside_the_session_ascending(fmp_hk_raw):
    """FMP stamps bars with Hong Kong wall-clock strings and no timezone,
    newest first."""
    client = _fmp_client(get_intraday_chart=fmp_hk_raw["data"])
    with patch("src.data_client.fmp.data_source.FMPClient", return_value=client):
        bars = await FMPDataSource().get_intraday("0700.HK", "1hour")

    assert len(bars) == len(fmp_hk_raw["data"])
    cal = get_calendar("XHKG")
    times = [b["time"] for b in bars]
    assert times == sorted(times)
    for ms in times:
        at = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
        assert cal.phase_at(at) != MarketPhase.CLOSED, ms


@pytest.mark.asyncio
async def test_fmp_vodl_bars_are_in_pounds(fmp_vodl_daily_raw):
    client = _fmp_client(get_stock_price=fmp_vodl_daily_raw["data"])
    with patch("src.data_client.fmp.data_source.FMPClient", return_value=client):
        bars = await FMPDataSource().get_daily("VOD.L")

    assert len(bars) == len(fmp_vodl_daily_raw["data"])
    assert all(0.1 < b["close"] < 10 for b in bars), "VOD must be pounds, not pence"


def test_ws_forming_bar_golden():
    """WS role split: the parsed upstream bar becomes a protocol
    record with is_final=False and ts_event = window OPEN (Polygon `s`)."""
    from src.server.services.market_data_feed import parse_ws_bar

    frame = '{"ev":"AM","sym":"AAPL","o":100.0,"h":101.0,"l":99.5,"c":100.5,"v":1200,"s":1782000000000,"e":1782000060000}'
    parsed = parse_ws_bar(frame)
    assert parsed == {
        "symbol": "AAPL", "time": 1782000000000, "open": 100.0,
        "high": 101.0, "low": 99.5, "close": 100.5, "volume": 1200,
    }
    # Today's parser already anchors on `s` (window open) — the protocol
    # record is a field-faithful lift:
    record = OhlcvBar.model_validate({**parsed, "is_final": False})
    assert record.ts_event == 1782000000000
    assert record.is_final is False
