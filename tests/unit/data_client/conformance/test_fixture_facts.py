"""What the live captures show, so the tests that read them stay meaningful.

These assert facts about the *fixtures*, not about the code. If a fixture is
re-captured and one of these breaks, upstream behavior changed and the source
that reads it must be revisited.
"""

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from market_protocol.calendars import get_calendar
from market_protocol.enums import MarketPhase

ET = ZoneInfo("America/New_York")


class TestFmpHkIntradayRaw:
    def test_read_as_et_lands_outside_session(self, fmp_hk_raw):
        """Reading the venue's wall clock as New York's would shift every bar
        out of the HK session, so the source's session check can fail."""
        cal = get_calendar("XHKG")
        misplaced = 0
        for row in fmp_hk_raw["data"]:
            as_et = datetime.strptime(row["date"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=ET)
            if cal.phase_at(as_et) == MarketPhase.CLOSED:
                misplaced += 1
        assert misplaced == len(fmp_hk_raw["data"])

    def test_rows_are_descending(self, fmp_hk_raw):
        dates = [row["date"] for row in fmp_hk_raw["data"]]
        assert dates == sorted(dates, reverse=True)


class TestYfinanceHkIntraday:
    def test_epochs_land_inside_xhkg_sessions(self, yf_hk_1h):
        """Our calendar against real exchange data: every bar anchor falls
        inside an XHKG session, regular or lunch."""
        cal = get_calendar("XHKG")
        for row in yf_hk_1h["data"]:
            at = datetime.fromtimestamp(row["ts_utc_ms"] / 1000, tz=timezone.utc)
            assert cal.phase_at(at) != MarketPhase.CLOSED, row["iso"]


class TestFmpVodlDaily:
    def test_prices_are_pence(self, fmp_vodl_daily_raw):
        """VOD.L arrives in GBp (about 100, a price of about £1)."""
        assert fmp_vodl_daily_raw["data"][0]["close"] > 10

    def test_daily_rows_are_date_only(self, fmp_vodl_daily_raw):
        assert all(" " not in row["date"] for row in fmp_vodl_daily_raw["data"])
