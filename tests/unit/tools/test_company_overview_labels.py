"""Regressions from an AAPL overview taken on its FY26 Q4 report day.

FMP's filings search ignored ``formType`` (an 8-K and Form 4s printed as
10-Qs), its stable earnings rows carry no ``fiscalDateEnding`` (every fiscal
label read N/A), its actual EPS is on the consensus basis, and the last
after-hours trade headlined a closed market unlabeled.
"""

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from market_protocol import MarketPhase
from src.tools.market_data import company, company_quote, earnings
from src.tools.market_data.company import CompanyInputs, _company_text
from src.tools.market_data.company_quote import _extended_session, quote_lines
from src.tools.market_data.display import _symbol_currency, resolve_listing
from src.tools.market_data.quote_format import close_settled
from src.tools.market_data.earnings import join_earnings
from src.data_client.fmp.analyst import price_targets
from src.data_client.report_periods import report_period_ends
from src.tools.market_data.fiscal_periods import fiscal_period_lookup
from src.tools.market_data.sec_filings import _rows
from src.tools.market_data.segments import SegmentBreakdown


def test_each_report_maps_to_the_quarter_it_announced():
    reports = ["2027-02-04", "2026-11-02", "2026-07-30", "2026-04-30"]
    ends = ["2026-09-26", "2026-06-27", "2026-03-28"]
    assert report_period_ends(reports, ends) == {
        "2026-11-02": "2026-09-26",
        "2026-07-30": "2026-06-27",
        "2026-04-30": "2026-03-28",
    }


def test_an_annual_report_after_the_next_quarter_ends_keeps_its_own_quarter():
    # A-shares publish the annual report in late April, after Q1 has ended and
    # days before the Q1 report.
    reports = ["2025-10-25", "2026-04-17", "2026-04-24"]
    ends = ["2025-09-30", "2025-12-31", "2026-03-31"]
    assert report_period_ends(reports, ends, annual_ends=["2025-12-31"]) == {
        "2025-10-25": "2025-09-30",
        "2026-04-17": "2025-12-31",
        "2026-04-24": "2026-03-31",
    }


def test_a_statement_older_than_the_earnings_history_shifts_no_quarter():
    # JPM reports two weeks after quarter end; the 2025-10-14 report is missing.
    reports = ["2026-01-13", "2026-04-14"]
    ends = ["2025-09-30", "2025-12-31", "2026-03-31"]
    assert report_period_ends(reports, ends) == {
        "2026-01-13": "2025-12-31",
        "2026-04-14": "2026-03-31",
    }


def test_a_report_whose_statement_is_not_out_borrows_no_earlier_quarter():
    # The 2026-11-02 report's statement is missing: the 2026-06-27 quarter was
    # announced on 2026-07-30, so the newer report stays unmatched.
    assert report_period_ends(["2026-11-02", "2026-07-30"], ["2026-06-27"]) == {
        "2026-07-30": "2026-06-27",
    }


def test_filings_keep_only_exact_periodic_forms_once_each():
    payload = {"hits": {"hits": [
        {"_id": "0000320193-26-000020:a.htm", "_source": {
            "form": "10-Q", "file_date": "2026-07-31", "period_ending": "2026-06-27"}},
        {"_id": "0000320193-26-000020:ex31.htm", "_source": {
            "form": "10-Q", "file_date": "2026-07-31", "period_ending": "2026-06-27"}},
        {"_id": "0000320193-26-000024:a.htm", "_source": {
            "form": "8-K", "file_date": "2026-11-02"}},
        {"_id": "0000320193-26-000030:a.htm", "_source": {
            "form": "10-Q/A", "file_date": "2026-08-15", "period_ending": "2026-06-27"}},
        {"_id": "0000320193-25-000079:a.htm", "_source": {
            "form": "10-K", "file_date": "2025-10-31", "period_ending": "2025-09-27"}},
    ]}}
    assert [(r["form"], r["filingDate"], r["periodOfReport"]) for r in _rows(payload)] == [
        ("10-Q", "2026-07-31", "2026-06-27"),
        ("10-K", "2025-10-31", "2025-09-27"),
    ]


def test_a_closed_market_still_names_the_extended_hours_trade():
    def label(status, last=329.03, late_change=-9.29):
        snap = {"price": 338.32, "last_trade_price": last, "market_status": status,
                "late_trading_change": late_change}
        named = _extended_session(snap, resolve_listing("AAPL")[0])
        return named and named[0]

    assert label("closed") == "Last Extended-Hours"
    assert label("late_trading") == "After-Hours"
    assert not label("open")
    # A snapshot that names no session (CN, yfinance, FMP rows) is not guessed at.
    assert not label(None)
    assert not label("closed", last=338.32)
    # An odd-lot print off the close, with no late-session move, is no extended trade.
    assert not label("closed", last=338.31, late_change=0.0)
    assert not label("closed", last=float("nan"))


@pytest.fixture
def report_day(monkeypatch):
    """The AAPL report day, so the 2027-02-04 report stays upcoming."""

    class _ReportDay(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 3, tzinfo=tz)

    monkeypatch.setattr(earnings, "datetime", _ReportDay)


def test_a_report_without_its_statement_is_named_by_its_distance_from_one_with(report_day):
    income = [
        {"date": "2026-09-26", "period": "Q4", "fiscalYear": "2026", "epsDiluted": 2.10,
         "reportedCurrency": "USD"},
        {"date": "2026-06-27", "period": "Q3", "fiscalYear": "2026", "epsDiluted": 2.02,
         "reportedCurrency": "USD"},
    ]
    rows = [
        {"date": "2027-02-04", "epsActual": None, "epsEstimated": 2.88},
        {"date": "2026-11-02", "epsActual": 2.05, "epsEstimated": 1.99},
        {"date": "2026-07-30", "epsActual": 2.02, "epsEstimated": 1.89},
        {"date": "2026-04-30", "epsActual": 2.01, "epsEstimated": 1.95},  # older than the statements
    ]
    reports = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency="USD")
    assert [(r.date, r.period, r.diluted_eps) for r in reports] == [
        ("2027-02-04", "Q1 FY2027", None),
        ("2026-11-02", "Q4 FY2026", 2.10),
        ("2026-07-30", "Q3 FY2026", 2.02),
        ("2026-04-30", "Q2 FY2026", None),
    ]
    # Another currency's statement EPS is no comparison, so it stays out, per statement.
    other = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency="TWD")
    assert all(r.diluted_eps is None for r in other)
    income[1]["reportedCurrency"] = "EUR"
    mixed = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency="USD")
    assert [r.diluted_eps for r in mixed] == [None, 2.10, None, None]


def test_a_half_yearly_reporters_next_report_is_the_next_half():
    income = [
        {"date": "2026-06-30", "period": "Q2", "fiscalYear": "2026"},
        {"date": "2025-12-31", "period": "Q4", "fiscalYear": "2025"},
        {"date": "2025-06-30", "period": "Q2", "fiscalYear": "2025"},
    ]
    rows = [
        {"date": "2099-03-05", "epsActual": None},
        {"date": "2026-07-24", "epsActual": 0.31},
        {"date": "2026-03-06", "epsActual": 0.29},
        {"date": "2025-07-25", "epsActual": 0.28},
        {"date": "2024-11-03", "epsActual": None},  # a past row never filled in
    ]
    reports = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency=None)
    assert [(r.date, r.period) for r in reports] == [
        ("2099-03-05", "Q4 FY2026"),
        ("2026-07-24", "Q2 FY2026"),
        ("2026-03-06", "Q4 FY2025"),
        ("2025-07-25", "Q2 FY2025"),
    ]


def test_a_row_that_names_its_quarter_keeps_it_even_on_a_shared_day(report_day):
    # LangAlpha Data's CN rows: 000568.SZ put its FY2025 annual and Q1 FY2026 out
    # on one day, each naming its quarter and carrying the statement's basic EPS.
    income = [
        {"date": "2026-03-31", "period": "Q1", "fiscalYear": "2026", "epsDiluted": 2.52,
         "reportedCurrency": "CNY"},
        {"date": "2025-12-31", "period": "Q4", "fiscalYear": "2025", "epsDiluted": 0.05,
         "reportedCurrency": "CNY"},
    ]
    rows = [
        {"date": "2026-04-29", "fiscalDateEnding": "2026-03-31", "epsActual": 2.52, "kind": "report"},
        {"date": "2026-04-29", "fiscalDateEnding": "2025-12-31", "epsActual": 0.0464, "kind": "report"},
    ]
    reports = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency="CNY")
    assert [(r.period, r.eps_actual, r.diluted_eps) for r in reports] == [
        ("Q1 FY2026", 2.52, 2.52),
        ("Q4 FY2025", 0.0464, 0.05),
    ]
    text = "\n".join(earnings.earnings_lines(reports, "CNY"))
    assert "EPS (basic, reported)" in text and "consensus" not in text


def test_two_unnamed_reports_on_one_day_are_not_guessed_apart(report_day):
    income = [
        {"date": "2026-03-31", "period": "Q1", "fiscalYear": "2026"},
        {"date": "2025-12-31", "period": "Q4", "fiscalYear": "2025"},
        {"date": "2025-09-30", "period": "Q3", "fiscalYear": "2025"},
    ]
    rows = [
        {"date": "2026-04-29", "epsActual": 2.52},
        {"date": "2026-04-29", "epsActual": 0.05},
        {"date": "2025-10-31", "epsActual": 2.11},
    ]
    reports = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency=None)
    assert [(r.date, r.period) for r in reports] == [("2025-10-31", "Q3 FY2025")]


def test_a_leap_year_annual_report_on_april_30_still_pairs():
    assert report_period_ends(["2028-04-30"], ["2027-12-31"], annual_ends=["2027-12-31"]) == {
        "2028-04-30": "2027-12-31"
    }


def test_a_report_four_months_after_an_interim_end_is_not_that_interims():
    # Q2's report is missing and Q3's statement is not out yet: the Q3 report,
    # 122 days after the Q2 end, must not take Q2's label and diluted EPS.
    assert report_period_ends(["2026-04-30", "2026-10-30"], ["2026-03-31", "2026-06-30"]) == {
        "2026-04-30": "2026-03-31",
    }


def test_a_missing_report_does_not_make_a_quarterly_issuer_half_yearly(report_day):
    income = [
        {"date": d, "period": p, "fiscalYear": "2026"}
        for d, p in [("2026-09-30", "Q3"), ("2026-06-30", "Q2"), ("2026-03-31", "Q1")]
    ]
    # The Q2 report is missing from the history, so the matched ends are half a year apart.
    rows = [
        {"date": "2027-01-28", "epsActual": None},
        {"date": "2026-10-29", "epsActual": 1.1},
        {"date": "2026-04-30", "epsActual": 1.0},
    ]
    reports = join_earnings(rows, income, fiscal_period_lookup(income), eps_currency=None)
    assert reports[0].period == "Q4 FY2026"


def _inputs(symbol, *, quote=None, snapshot=None, profile=None):
    ref, _ = resolve_listing(symbol)
    return CompanyInputs(
        symbol=symbol, ref=ref, cur=_symbol_currency(ref), profile=profile or {}, name=symbol, name_en=None,
        income=[], earnings=[], cash_flow=[], performance=None, metrics=None, ratios=None,
        price_target=None, ratings=None, quote=quote, segments=SegmentBreakdown(None, None),
        stmt_cur=None, cash_flow_cur=None, fiscal={}, snapshot=snapshot,
    )


def _quote_text(symbol, **kw):
    return "\n".join(quote_lines(_inputs(symbol, **kw)))


def test_a_pence_listing_provider_quote_keeps_the_places_a_pence_move_needs():
    text = _quote_text("VOD.L", quote={
        "price": 1.172, "change": 0.0035, "changePercentage": 0.3,
        "yearLow": 0.85235, "yearHigh": 1.32072,
    })
    assert "**Price:** £1.1720 (+0.0035 / +0.30%)" in text
    assert "£0.8524 - £1.3207" in text


def test_a_pence_listing_snapshot_keeps_the_places_a_pence_move_needs(monkeypatch):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.CLOSED)
    text = _quote_text("VOD.L", snapshot={
        "price": 1.172, "change": 0.0035, "change_percent": 0.3,
        "regular_trading_change": 0.0035, "regular_trading_change_percent": 0.3,
        "open": 1.168, "previous_close": 1.1685, "low": 1.16, "high": 1.18,
    })
    assert "**Regular Close:** £1.1720 (+0.0035 / +0.300%)" in text
    assert "**Day Change (from prev close):** +0.0035 / +0.300%" in text


def test_a_pence_listing_headline_price_matches_its_quote_block():
    quote = {"price": 1.172, "change": 0.0035, "changePercentage": 0.3}
    text = _company_text(_inputs("VOD.L", quote=quote, profile={"price": 1.172}))
    assert "Current Price: £1.1720" in text
    assert "**Price:** £1.1720" in text


@pytest.mark.parametrize("phase, freshness, label", [
    (MarketPhase.REGULAR, {"label": "live", "measured": True}, "Last Price"),
    (MarketPhase.LUNCH, {"label": "live", "measured": True}, "Last Price"),
    (MarketPhase.CLOSED, {"label": "delayed", "measured": True, "closed": True}, "Last Price"),
    (MarketPhase.CLOSED, {"label": "live", "measured": True, "closed": True}, "Regular Close"),
    (MarketPhase.POST, {"label": "live", "measured": True}, "Regular Close"),
])
def test_the_snapshot_price_is_a_regular_close_only_once_it_settles(monkeypatch, phase, freshness, label):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: phase)
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {"freshness": freshness})
    text = _quote_text("0700.HK", snapshot={"price": 401.6, "tier": "delayed_15m"})
    assert f"**{label}:** HK$401.60" in text


def test_a_sub_dollar_close_keeps_four_places_beside_a_trade_above_a_dollar(monkeypatch):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.POST)
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": "live", "measured": True}})
    snapshot = {"price": 0.9834, "last_trade_price": 1.02, "previous_close": 0.95, "market_status": "late_trading",
                "late_trading_change": 0.0366, "late_trading_change_percent": 3.72, "tier": "realtime"}
    assert "**Regular Close:** $0.9834\n" in _quote_text("SUBD", snapshot=snapshot)
    moved = {**snapshot, "regular_trading_change": 0.0334, "regular_trading_change_percent": 3.516}
    assert "**Regular Close:** $0.9834 (+0.03 / +3.516%)" in _quote_text("SUBD", snapshot=moved)


def test_an_unsettled_session_shows_the_last_trade_and_one_move(monkeypatch):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.REGULAR)
    text = _quote_text("TSM", snapshot={
        "price": 405.30, "last_trade_price": 405.60, "previous_close": 400.0, "market_status": "open",
        "change": 5.30, "change_percent": 1.325, "regular_trading_change": 5.30,
        "regular_trading_change_percent": 1.325, "tier": "realtime",
    })
    assert "**Last Price:** $405.60\n**Day Change (from prev close):** +5.60 / +1.400%" in text
    assert "405.30" not in text


def test_a_pre_market_snapshot_shows_its_trade_not_the_prior_session(monkeypatch):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.PRE)
    snapshot = {
        "last_trade_price": 332.21, "previous_close": 331.9, "market_status": "early_trading",
        "change": 0.31, "change_percent": 0.0934, "early_trading_change": 0.31,
        "early_trading_change_percent": 0.0934, "volume": 149_088, "tier": "realtime",
    }
    prior = {"price": 331.9, "change": -6.42, "changePercentage": -1.9, "open": 325.58, "previousClose": 338.32}
    text = _company_text(_inputs("AAPL", quote=prior, snapshot=snapshot, profile={"price": 331.9}))
    assert "Current Price: $332.21 (extended-hours trade; see Quote)" in text
    assert "**Pre-Market Price:** $332.21\n**Day Change (from prev close):** +0.31 / +0.093%" in text
    assert "| Previous Close | $331.90 |" in text
    assert "**Price:**" not in text and "325.58" not in text and "338.32" not in text


@pytest.mark.parametrize("label", ["delayed", "live"])
def test_pre_market_and_summary_use_the_same_last_close(monkeypatch, label):
    from unittest.mock import patch

    from src.tools.market_data.quote_format import format_quote_line

    at = datetime(2026, 12, 11, 8, 1, tzinfo=_ET)
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.PRE)
    monkeypatch.setattr(company_quote, "get_market_session", lambda: ("PRE_MARKET", at))
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": label, "measured": True, "closed": False}})
    snapshot = {
        "symbol": "NVDA", "market_status": "early_trading", "tier": "delayed_15m",
        "last_trade_price": 125.71, "last_trade_at": _ms(at) - 900_000,
        "regular_close": 125.57, "previous_close": 132.82, "regular_trading_change": -7.25,
        "regular_trading_change_percent": -5.4585, "open": 130.74,
        "price": 125.57, "change": -7.25, "change_percent": -5.46,
    }
    text = _quote_text("NVDA", snapshot=snapshot)
    assert "**Pre-Market Price:** $125.71" in text
    assert "+0.14 / +0.111%" in text
    assert "**Last regular session**" in text
    assert "**Regular Close:** $125.57 (-7.25 / -5.458%)" in text
    assert "| Open | $130.74 |" in text
    assert "| Previous Close | $125.57 |" in text
    assert "$125.71  +0.11% today" in format_quote_line(snapshot, at=at)
    with patch.object(company, "datetime") as clock:
        clock.now.return_value = at
        quote = company._artifact_quote(_inputs("NVDA", snapshot=snapshot))
    assert quote["price"] == 125.71
    assert quote["change"] == pytest.approx(0.14)
    assert quote["changePct"] == pytest.approx(0.14 / 125.57 * 100)
    assert (quote["regularClose"], quote["regularChange"]) == (125.57, -7.25)


def test_a_pre_market_status_with_no_pre_market_trade_yet_is_no_pre_market_price(monkeypatch):
    # Right after the pre-market opens, the last trade can still be the day before's.
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.PRE)
    # A past day's pre-market print: one read off the wall clock lands
    # overnight when the suite runs at night, and is named for that session.
    earlier = _ms(datetime(2026, 12, 4, 8, 0, tzinfo=_ET))
    snapshot = {
        "last_trade_price": 332.21, "last_trade_at": earlier, "previous_close": 331.9,
        "market_status": "early_trading", "change": 0.31, "change_percent": 0.0934, "tier": "realtime",
    }
    prior = {"price": 331.9, "change": -6.42, "changePercentage": -1.9, "open": 325.58, "previousClose": 338.32}
    text = _company_text(_inputs("AAPL", quote=prior, snapshot=snapshot, profile={"price": 331.9}))
    assert "**Last Price:** $332.21" in text
    assert "Pre-Market Price" not in text


def test_a_closed_market_still_settling_names_only_an_extended_trade(monkeypatch):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.CLOSED)
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": "delayed", "measured": True, "closed": True}})
    snapshot = {"price": 338.32, "last_trade_price": 338.32, "previous_close": 331.9,
                "market_status": "closed", "tier": "delayed_15m"}
    assert "**Last Price:** $338.32" in _quote_text("AAPL", snapshot=snapshot)
    late = {**snapshot, "last_trade_price": 329.03, "late_trading_change": -9.29}
    assert "**Last Extended-Hours Price:** $329.03" in _quote_text("AAPL", snapshot=late)
    odd_lot = {**snapshot, "last_trade_price": 338.31, "late_trading_change": 0.0, "market_status": "late_trading"}
    assert "**Last Price:** $338.31" in _quote_text("AAPL", snapshot=odd_lot)


def test_a_us_quote_whose_trade_is_older_than_the_live_window_says_when_it_printed(monkeypatch):
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.PRE)
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": "live", "measured": True}})
    thin = int(datetime(2026, 11, 6, 9, 4, 20, tzinfo=timezone.utc).timestamp() * 1000)
    snapshot = {"last_trade_price": 1939.86, "last_trade_at": thin, "previous_close": 1950.0,
                "market_status": "early_trading", "early_trading_change": -10.14, "tier": "realtime"}
    assert "| **Price as of:** 2026-11-06 04:04:20 ET" in _quote_text("MKL", snapshot=snapshot)
    fresh = {**snapshot, "last_trade_at": int(datetime.now(timezone.utc).timestamp() * 1000)}
    assert "Price as of" not in _quote_text("MKL", snapshot=fresh)


# Monday 2026-12-07 22:00 ET: the US overnight session for Tuesday's trade date.
_ET = ZoneInfo("America/New_York")
_NIGHT = datetime(2026, 12, 7, 22, 0, tzinfo=_ET)


def _ms(moment):
    return int(moment.timestamp() * 1000)


@pytest.fixture
def overnight(monkeypatch):
    """The quote section read at ``_NIGHT``, on a row measured current."""
    from src.tools.market_data import quote_format
    from src.tools.market_data.utils import get_market_session

    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: MarketPhase.OVERNIGHT)
    monkeypatch.setattr(company_quote, "get_market_session", lambda now=None: get_market_session(now or _NIGHT))
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": "live", "measured": True, "closed": False}})
    monkeypatch.setattr(company_quote, "holds_last_print", lambda snap, ref: quote_format.holds_last_print(snap, ref, _NIGHT))
    monkeypatch.setattr(company_quote, "price_clock", lambda snap, ref, fresh: quote_format.price_clock(snap, ref, fresh, _NIGHT))
    monkeypatch.setattr(company, "build_live_stamp", lambda snaps, asset_class=None: None)


# A row that has rolled to Tuesday's trade date and one that still carries Monday's.
_TRADED = {"last_trade_price": 181.5, "last_trade_at": _ms(_NIGHT) - 60_000, "as_of": _ms(_NIGHT) - 60_000,
           "volume": 1_234_567, "tier": "realtime"}
_ROLLED = {**_TRADED, "previous_close": 180.0, "change": 1.5, "change_percent": 0.833,
           "market_status": "overnight_trading"}
_MONDAY = {**_TRADED, "price": 180.0, "previous_close": 177.0, "change": 3.0, "change_percent": 1.695,
           "regular_trading_change": 3.0, "regular_trading_change_percent": 1.695,
           "late_trading_change": 0.4, "late_trading_change_percent": 0.222,
           "open": 178.0, "high": 181.0, "low": 177.5, "market_status": "overnight_trading"}


def test_an_overnight_trade_is_named_with_its_move_from_the_close(overnight):
    text = _company_text(_inputs("NVDA", snapshot=_ROLLED, profile={"price": 181.5}))
    assert "Current Price: $181.50 (overnight trade; see Quote)" in text
    assert "### Real-Time Quote\n**Market Status:** Overnight | **As of:** 22:00 ET\n" in text
    assert "**Overnight Price:** $181.50\n**Day Change (from prev close):** +1.50 / +0.833%" in text


def test_an_overnight_trade_beside_the_regular_close_reads_the_session_change(overnight):
    snapshot = {**_MONDAY, "overnight_trading_change": 1.5, "overnight_trading_change_percent": 0.833}
    text = _quote_text("NVDA", snapshot=snapshot)
    assert (
        "**Regular Close:** $180.00 (+3.00 / +1.695%)\n"
        "**Overnight Price:** $181.50 (+1.50 / +0.833% from close)\n"
        "**Day Change (from prev close):** +3.00 / +1.695%"
    ) in text
    # The day's figures stay the regular session's.
    assert "| Day Range | $177.50 - $181.00 |" in text


def test_an_overnight_trade_without_the_session_change_is_measured_from_the_close(overnight):
    # A data service that neither names the session nor sends its change.
    snapshot = {**_MONDAY, "market_status": "closed"}
    text = _quote_text("NVDA", snapshot=snapshot)
    assert "**Market Status:** Overnight" in text
    assert "**Overnight Price:** $181.50 (+1.50 / +0.83% from close)" in text
    assert "0.222" not in text


def test_a_listing_with_no_overnight_trade_keeps_its_last_print(overnight):
    after_hours = _ms(datetime(2026, 12, 7, 19, 58, tzinfo=_ET))
    snapshot = {**_MONDAY, "last_trade_price": 180.4, "last_trade_at": after_hours, "as_of": after_hours}
    text = _quote_text("NVDA", snapshot=snapshot)
    assert text.startswith(
        "### Quote (no overnight trade)\n"
        "**Market Status:** Overnight | **As of:** 22:00 ET | **Price as of:** 2026-12-07 19:58:00 ET\n"
    )
    assert "**Last Extended-Hours Price:** $180.40 (+0.40 / +0.222% from close)" in text
    assert "Overnight Price" not in text


def test_a_regular_only_row_overnight_still_names_the_venues_session(overnight):
    # The daily-bar fallback: Monday's close, marked closed because it quotes
    # no overnight trade. The venue is still in its overnight session.
    close = _ms(datetime(2026, 12, 7, 16, 0, tzinfo=_ET))
    snapshot = {"price": 180.0, "previous_close": 177.0, "change": 3.0, "change_percent": 1.695,
                "market_status": "closed", "regular_only": True, "source": "daily", "tier": "eod",
                "as_of": close}
    text = _quote_text("NVDA", snapshot=snapshot)
    assert "**Market Status:** Overnight | **As of:** 22:00 ET" in text
    assert "Market Closed" not in text


@pytest.mark.parametrize("printed", [
    datetime(2026, 12, 7, 15, 59, 50, tzinfo=_ET),
    datetime(2026, 12, 7, 16, 0, tzinfo=_ET),
    # The closing cross, reported a moment after the bell.
    datetime(2026, 12, 7, 16, 0, 5, tzinfo=_ET),
])
@pytest.mark.parametrize("status", ["overnight_trading", "closed"])
def test_a_rolled_row_whose_last_trade_was_in_regular_hours_names_no_extended_trade(overnight, printed, status):
    snapshot = {**_ROLLED, "last_trade_price": 180.0, "last_trade_at": _ms(printed), "as_of": _ms(printed),
                "change": 0.0, "change_percent": 0.0, "market_status": status}
    text = _company_text(_inputs("NVDA", snapshot=snapshot, profile={"price": 180.0}))
    assert "Current Price: $180.00\n" in text
    assert "**Last Price:** $180.00\n" in text
    assert "Extended-Hours" not in text and "extended-hours" not in text


@pytest.mark.parametrize("late_change, named", [(1.0, "After-Hours"), (None, None)])
def test_a_print_just_after_the_bell_is_the_cross_unless_the_late_move_confirms_it(late_change, named):
    snap = {"price": 100.0, "last_trade_price": 101.0, "market_status": "late_trading",
            "last_trade_at": _ms(datetime(2026, 12, 7, 16, 0, 5, tzinfo=_ET)),
            "late_trading_change": late_change}
    got = _extended_session(snap, resolve_listing("NVDA")[0])
    assert (got and got[0]) == named


def test_a_rolled_row_whose_last_trade_was_after_hours_still_names_it(overnight):
    after_hours = _ms(datetime(2026, 12, 7, 19, 58, tzinfo=_ET))
    snapshot = {**_ROLLED, "last_trade_price": 180.4, "last_trade_at": after_hours, "as_of": after_hours,
                "change": 0.4, "change_percent": 0.222}
    text = _company_text(_inputs("NVDA", snapshot=snapshot, profile={"price": 180.4}))
    assert "Current Price: $180.40 (extended-hours trade; see Quote)" in text
    assert "**Last Extended-Hours Price:** $180.40\n**Day Change (from prev close):** +0.40 / +0.222%" in text


@pytest.mark.parametrize("status", [None, "absent"])
def test_a_row_that_names_no_session_is_served_under_the_listings_overnight(overnight, status):
    # The listing's phase names the session, as the quote cache serves it, so
    # the status line and the price lines agree.
    snapshot = {**_MONDAY, "market_status": None}
    if status == "absent":
        del snapshot["market_status"]
    text = _company_text(_inputs("NVDA", snapshot=snapshot, profile={"price": 181.5}))
    assert "**Market Status:** Overnight" in text
    assert "Current Price: $181.50 (overnight trade; see Quote)" in text
    assert "**Overnight Price:** $181.50 (+1.50 / +0.83% from close)" in text


@pytest.mark.parametrize("label, heading", [
    ("stale", "### Quote (stale)"),
    ("delayed", "### Quote (delayed 15m)"),
])
def test_a_row_held_overnight_is_still_named_by_its_freshness(overnight, monkeypatch, label, heading):
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": label, "measured": True, "closed": False}})
    friday = _ms(datetime(2026, 12, 4, 19, 58, tzinfo=_ET))
    snapshot = {**_ROLLED, "last_trade_price": 180.4, "last_trade_at": friday, "as_of": friday}
    text = _quote_text("NVDA", snapshot=snapshot)
    assert text.startswith(
        f"{heading}\n**Market Status:** Overnight | **As of:** 22:00 ET | **Price as of:** 2026-12-04 19:58:00 ET\n"
    )


def test_a_quiet_realtime_quote_is_titled_by_its_age():
    seven_ago = int(datetime.now(timezone.utc).timestamp() * 1000) - 7 * 60_000
    delayed = {"label": "delayed", "measured": True, "closed": False, "actual_latest": seven_ago}
    assert company_quote._quote_heading(delayed, tier="realtime") == "### Quote (last price 7m ago)"
    assert company_quote._quote_heading(delayed, tier="delayed_15m") == "### Quote (delayed 15m)"


def test_an_overnight_close_is_settled():
    assert close_settled(MarketPhase.OVERNIGHT, {"label": "live", "measured": True, "closed": False})


def test_a_foreign_quote_says_when_its_price_printed():
    close = int(datetime(2026, 7, 1, 7, tzinfo=timezone.utc).timestamp() * 1000)
    text = _quote_text("600519.SH", snapshot={"price": 1446.44, "as_of": close, "tier": "realtime"})
    assert "| **Price as of:** 2026-07-01 15:00:00 UTC+8" in text


def test_a_sub_dollar_quote_keeps_four_places():
    quote = {"price": 0.3734, "change": 0.0123, "changePercentage": 3.4}
    text = _company_text(_inputs("SUBD", quote=quote, profile={"price": 0.3734}))
    assert "Current Price: $0.3734" in text
    assert "**Price:** $0.3734 (+0.0123 / +3.40%)" in text


def test_each_detail_figure_takes_its_own_precision():
    quote = {"price": 0.3734, "change": 0.0123, "changePercentage": 3.4, "yearLow": 0.21, "yearHigh": 12.0}
    text = _quote_text("SUBD", quote=quote)
    assert "| 52-Week Range | $0.2100 - $12.00 |" in text


def test_a_us_quote_keeps_two_places():
    text = _quote_text("AAPL", quote={"price": 331.9, "change": 1.25, "changePercentage": 0.38})
    assert "**Price:** $331.90 (+1.25 / +0.38%)" in text


def test_an_unknown_venue_prints_earnings_and_statements_with_no_currency():
    report = earnings.EarningsReport(
        date="2026-08-07", eps_actual=4.12, eps_estimate=3.64, revenue_actual=171.09e9,
        revenue_estimate=160.72e9, period="Q2 FY2026", diluted_eps=None,
    )
    inp = _inputs("PETR4.SA")
    inp.earnings = [report, report]
    inp.cash_flow = [{"date": "2026-06-30", "operatingCashFlow": 59.7e9}]
    text = _company_text(inp)
    assert "**EPS (consensus basis):** 4.12 actual vs 3.64 estimate" in text
    assert "**Revenue:** 171.09B actual vs 160.72B estimate" in text
    assert "| 59.70B |" in text
    assert "$" not in text


def test_a_us_class_share_keeps_its_dollars_in_earnings():
    report = earnings.EarningsReport(
        date="2026-08-07", eps_actual=4.12, eps_estimate=3.64, revenue_actual=None,
        revenue_estimate=None, period="Q2 FY2026", diluted_eps=None,
    )
    inp = _inputs("BRK.B")
    inp.earnings = [report]
    assert "**EPS (consensus basis):** $4.12 actual vs $3.64 estimate" in _company_text(inp)


def test_recent_price_targets_list_each_firm_and_its_target():
    inputs = _inputs("AAPL")
    inputs.price_targets = price_targets([
        {"publishedDate": "2026-11-04T07:35:00.000Z", "analystCompany": "Firm A", "priceTarget": 380,
         "adjPriceTarget": 380, "priceWhenPosted": 331.9},
        {"publishedDate": "2026-10-30T12:00:00.000Z", "analystCompany": "Firm B", "priceTarget": 821,
         "adjPriceTarget": 410.5, "priceWhenPosted": 390.2},
    ], 0, "America/New_York")
    text = "\n".join(company._analyst_lines(inputs))
    assert "| 2026-11-04 | Firm A | $380.00 |" in text
    assert "| 2026-10-30 | Firm B | $410.50 |" in text
    assert "N/A" not in text


# Before the open a row may still be Monday's, or have rolled to Tuesday's
# trade date with nothing printed, or rolled and traded: the producer then
# fills ``regular_close`` (and ``price``) from the night's print. Monday
# closed at 233.45; the night's trade is 235.30.
_NIGHT_PRINT = _ms(datetime(2026, 12, 7, 22, 15, tzinfo=_ET))
_BEFORE_OPEN_ROWS = {
    "unrolled": {"price": 233.45, "regular_close": 233.45, "previous_close": 230.0,
                 "regular_trading_change": 3.45, "regular_trading_change_percent": 1.5},
    "rolled": {"price": None, "regular_close": None, "previous_close": 233.45},
    "rolled_and_traded": {"price": 235.3, "regular_close": 235.3, "previous_close": 233.45},
}


@pytest.fixture(params=[(datetime(2026, 12, 7, 22, 30, tzinfo=_ET), MarketPhase.OVERNIGHT),
                        (datetime(2026, 12, 8, 5, 0, tzinfo=_ET), MarketPhase.PRE)],
                ids=["22:30", "05:00"])
def before_open(request, monkeypatch):
    from src.tools.market_data import quote_format
    from src.tools.market_data.utils import get_market_session

    at, phase = request.param
    monkeypatch.setattr(company_quote, "venue_phase", lambda ref: phase)
    monkeypatch.setattr(company_quote, "get_market_session", lambda now=None: get_market_session(now or at))
    monkeypatch.setattr(company_quote, "stamp_quote", lambda snap, ref=None: {
        "freshness": {"label": "live", "measured": True, "closed": False}})
    monkeypatch.setattr(company_quote, "holds_last_print", lambda snap, ref: quote_format.holds_last_print(snap, ref, at))
    monkeypatch.setattr(company_quote, "price_clock", lambda snap, ref, fresh: quote_format.price_clock(snap, ref, fresh, at))
    monkeypatch.setattr(company, "build_live_stamp", lambda snaps, asset_class=None: None)
    return "overnight_trading" if phase is MarketPhase.OVERNIGHT else "early_trading"


@pytest.mark.parametrize("shape", list(_BEFORE_OPEN_ROWS))
def test_before_the_open_the_close_is_the_last_official_one_and_the_night_trade_is_named(before_open, shape):
    snapshot = {
        **_BEFORE_OPEN_ROWS[shape], "market_status": before_open, "last_trade_price": 235.3,
        "last_trade_at": _NIGHT_PRINT, "as_of": _NIGHT_PRINT, "tier": "realtime",
        "change": 1.85, "change_percent": 0.792,
        "overnight_trading_change": 1.85, "overnight_trading_change_percent": 0.792,
    }
    text = _company_text(_inputs("NVDA", snapshot=snapshot, profile={"price": 235.3}))
    assert "Current Price: $235.30 (overnight trade; see Quote)" in text
    assert "**Regular Close:** $233.45" in text
    assert "**Overnight Price:** $235.30 (+1.85 / +0.792% from close)" in text
    assert "**Regular Close:** $235.30" not in text
