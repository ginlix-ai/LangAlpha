"""A series' own header labels it; the publisher table fills only what it leaves unsaid."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from market_protocol import AssetClass, FeedScope, PriceTreatment, Tier, to_canonical

import src.data_client.normalize as normalize
from src.data_client.normalize import (
    StatedLineage,
    series_in_progress,
    series_labels,
    series_lineage,
    stated_lineage,
)

AAPL = to_canonical("AAPL")
MOUTAI = to_canonical("600519.SH")
GSPC = to_canonical("^GSPC")
# An unadjusted end-of-day series from one venue's book.
RAW_EOD_VENUE = StatedLineage(PriceTreatment.RAW, Tier.EOD, FeedScope.VENUE)


def _freeze(monkeypatch, moment: datetime) -> None:
    class _Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return moment if tz is None else moment.astimezone(tz)

    monkeypatch.setattr(normalize, "datetime", _Frozen)


def test_a_header_states_what_it_carries_and_nothing_else():
    assert stated_lineage(
        {"publisher": "acme", "price_treatment": "raw", "tier": "eod", "feed_scope": "venue"}
    ) == RAW_EOD_VENUE
    assert stated_lineage({"price_treatment": "raw", "tier": None}) == StatedLineage(PriceTreatment.RAW)
    for silent in (None, {}, {"publisher": "acme"}, {"tier": None}, "raw"):
        assert stated_lineage(silent) is None


@pytest.mark.parametrize(
    "header",
    [{"tier": "delayed_30m"}, {"tier": "EOD"}, {"price_treatment": "adjusted"}, {"feed_scope": ""}],
)
def test_a_value_the_protocol_does_not_know_refuses_the_series(header):
    # Read as unsaid, the table would fill it: realtime for an unlisted publisher.
    with pytest.raises(ValueError, match="unknown"):
        stated_lineage(header)


def test_what_a_series_states_wins_over_its_publishers_row():
    # A publisher no table lists, stating raw and end of day.
    assert series_lineage("acme", AAPL, RAW_EOD_VENUE) == (PriceTreatment.RAW, Tier.EOD)
    # A listed publisher's series stating another treatment keeps the row's tier.
    assert series_lineage("tushare", MOUTAI, StatedLineage(PriceTreatment.RAW)) == (
        PriceTreatment.RAW, Tier.DELAYED_15M,
    )


@pytest.mark.parametrize("publisher", ["langalpha-data", "fmp", "yfinance", "tushare", "acme", None])
@pytest.mark.parametrize("ref", [AAPL, MOUTAI, GSPC, None])
def test_a_series_stating_nothing_keeps_the_table(publisher, ref):
    assert series_lineage(publisher, ref, None) == series_lineage(publisher, ref)


def test_an_unlisted_publisher_stating_nothing_keeps_the_legacy_fallback():
    assert series_lineage("acme", AAPL) == (PriceTreatment.SPLIT_ADJUSTED, Tier.REALTIME)


def test_the_stated_tier_decides_when_the_newest_bar_settles(monkeypatch):
    # 15:10 Shanghai: tushare's declared 15-minute delay still has the day
    # forming; a series stating end of day is settled at the close.
    _freeze(monkeypatch, datetime(2026, 11, 4, 15, 10, tzinfo=ZoneInfo("Asia/Shanghai")))
    assert series_in_progress("tushare", MOUTAI, "2026-11-04", "1day") is True
    assert series_in_progress("tushare", MOUTAI, "2026-11-04", "1day", RAW_EOD_VENUE) is False
    # Mid-session too: an end-of-day series holds only ended sessions.
    _freeze(monkeypatch, datetime(2026, 11, 4, 11, 0, tzinfo=ZoneInfo("Asia/Shanghai")))
    assert series_in_progress("acme", MOUTAI, "2026-11-04", "1day", RAW_EOD_VENUE) is False
    assert series_in_progress("acme", MOUTAI, "2026-11-04", "1day") is True


def test_series_labels_name_the_stated_treatment():
    assert series_labels("tushare", MOUTAI, "1day", None, RAW_EOD_VENUE) == {"price_treatment": "raw"}
    assert series_labels("tushare", MOUTAI, "1day", None) == {"price_treatment": "dividend_adjusted"}


def test_the_cn_intraday_note_is_unchanged():
    assert "FMP" in series_labels("fmp", MOUTAI, "1hour", None)["volume_note"]
    assert series_labels("fmp", to_canonical("AAPL", asset_class=AssetClass.EQUITY), "1hour", None) == {
        "price_treatment": "split_adjusted"
    }


@pytest.mark.asyncio
async def test_the_chain_hands_on_what_a_series_stated():
    # A source standing for a publisher no table lists, stating its lineage.
    from src.data_client.base import FetchResult, stated_of
    from src.data_client.market_data_provider import MarketDataProvider, ProviderEntry

    class Acme:
        async def get_daily(self, symbol, **_):
            return FetchResult(bars=[{"time": 1, "close": 1.0}], lineage=RAW_EOD_VENUE)

    chain = MarketDataProvider([ProviderEntry("acme", Acme(), {"all"})])
    for fetched in (await chain.get_daily_with_source("AAPL"), await chain.get_daily_from("acme", "AAPL")):
        bars, source, truncated = fetched
        assert (len(bars), source, truncated) == (1, "acme", False)
        assert stated_of(fetched) == RAW_EOD_VENUE
        assert series_lineage(source, AAPL, stated_of(fetched)) == (PriceTreatment.RAW, Tier.EOD)


@pytest.mark.parametrize("how", ["copy", "deepcopy", "pickle"])
def test_a_chain_answer_survives_a_copy_with_its_lineage(how):
    import copy
    import pickle

    from src.data_client.base import SeriesFetch

    fetched = SeriesFetch([{"time": 1}], "acme", True, RAW_EOD_VENUE)
    twin = {
        "copy": copy.copy, "deepcopy": copy.deepcopy,
        "pickle": lambda f: pickle.loads(pickle.dumps(f)),
    }[how](fetched)
    assert twin == fetched and twin.lineage == RAW_EOD_VENUE
