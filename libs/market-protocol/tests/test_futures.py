"""The commodity codes' own trading hours."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from market_protocol import to_canonical
from market_protocol.calendars import get_calendar
from market_protocol.symbology import _seed_registry

NY = ZoneInfo("America/New_York")
COMMODITIES = [k for k, row in _seed_registry().items() if str(row.get("calendar_id")).startswith("FUT-")]


def _cal(symbol: str):
    return get_calendar(to_canonical(symbol).calendar_id)


@pytest.mark.parametrize(("symbol", "at", "phase"), [
    ("GCUSD", "2026-12-28 17:30", "closed"),
    ("GCUSD", "2026-12-28 18:00", "regular"),
    ("GCUSD", "2026-12-27 18:00", "regular"),  # Sunday evening
    ("BZUSD", "2026-12-28 17:30", "regular"),  # Brent trades through the Globex halt
    ("BZUSD", "2026-12-18 18:30", "closed"),  # Friday evening
    ("BZUSD", "2026-11-27 15:30", "closed"),
    ("DXUSD", "2026-12-20 18:30", "regular"),  # Sunday opens two hours sooner
    ("DXUSD", "2026-12-21 18:30", "closed"),
    ("DCUSD", "2026-12-18 15:00", "closed"),  # Friday
    ("DCUSD", "2026-12-17 15:00", "regular"),
    ("ZCUSX", "2026-11-26 21:00", "closed"),  # Thanksgiving evening
    ("ZCUSX", "2026-11-27 09:30", "regular"),
    ("ZCUSX", "2026-01-19 21:00", "regular"),  # a Monday holiday's evening
    ("CTUSX", "2026-11-27 07:59", "closed"),
    ("CTUSX", "2026-11-27 08:00", "regular"),
    ("ZCUSX", "2026-12-28 03:00", "regular"),
    ("ZCUSX", "2026-12-28 09:00", "lunch"),
    ("ZCUSX", "2026-12-28 14:19", "regular"),
    ("ZCUSX", "2026-12-28 14:20", "closed"),
    ("ZCUSX", "2026-12-28 20:00", "regular"),
    ("ZCUSX", "2026-11-27 13:30", "closed"),  # the early close after Thanksgiving
    ("ZRUSD", "2026-12-28 03:00", "lunch"),
    ("KCUSX", "2026-12-28 04:00", "closed"),
    ("KCUSX", "2026-12-28 13:29", "regular"),
    ("KCUSX", "2026-12-28 13:30", "closed"),
    ("LEUSX", "2026-12-28 15:00", "closed"),
    ("GCUSD", "2026-11-26 11:00", "regular"),  # Thanksgiving morning
    ("KCUSX", "2026-11-26 11:00", "closed"),
])
def test_a_product_trades_its_own_hours(symbol, at, phase):
    assert _cal(symbol).phase_at(datetime.fromisoformat(at).replace(tzinfo=NY)) == phase


@pytest.mark.parametrize("symbol", COMMODITIES)
def test_a_daily_bar_stamped_at_new_york_midnight_is_its_own_day(symbol):
    day = date(2026, 12, 15)
    midnight = int(datetime(2026, 12, 15, tzinfo=NY).timestamp() * 1000)
    assert _cal(symbol).trade_date_of(midnight) == day
    assert _cal(symbol).trade_date_start_ms(day) == midnight
