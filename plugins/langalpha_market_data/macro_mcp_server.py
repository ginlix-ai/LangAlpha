#!/usr/bin/env python3
"""Macro MCP Server.

FMP indicators, rates and calendars use the shared market-data contract.
The server converts rates to fractions and scaled observations to absolute
amounts. The units map identifies the scale of each field.

Tools:
- get_economic_indicator: Time series for GDP, CPI, unemployment, etc.
- get_economic_calendar: Upcoming macro events with prior/estimate/actual values
- get_treasury_rates: Full yield curve (1M to 30Y)
- get_market_risk_premium: Risk premium by country for CAPM/WACC
- get_earnings_calendar: All companies reporting in a date range
"""

# NOTE: Tool docstrings in this file are hand-tuned agent prompt surface (parsed
# into agent prompts and generated sandbox wrappers) and are content-pinned by
# tests/unit/mcp_servers/test_agent_contract.py. Read mcp_servers/AGENT_CONTRACT.md
# before editing; intentional changes must regenerate agent_docstring_lock.json.

from __future__ import annotations

try:
    import _bootstrap  # noqa: F401 - put the repository root on sys.path
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers import _bootstrap  # noqa: F401

from typing import Annotated, Optional

from pydantic import Field

from data_client.fmp import get_fmp_client, fmp_lifespan
from mcp_servers._dates import calendar_days, rates_days, upcoming_days
from mcp_servers._envelope import chronological, error_from_exception, limit_error, make_error, make_response
from mcp_servers._market import NormalizedMarketServer
from mcp_servers._inputs import READ_ONLY
from mcp_servers._schemas import (
    BOOL,
    NULLABLE_STR,
    OBJECT,
    RECORDS,
    STR,
    STR_LIST,
    TRUNCATED,
    TRUNCATED_LATEST,
    described,
    market_envelope_schema,
    output_model,
)


mcp = NormalizedMarketServer("MacroMCP", lifespan=fmp_lifespan)

_SOURCE = "fmp"
_CLIENT_UNAVAILABLE = "FMP client is unavailable"
_UPSTREAM_FAILED = "FMP request failed"

# The tool documents these two names, but FMP serves the series under others and
# answers the documented ones with a non-JSON error. Every other name is FMP's own.
_FMP_INDICATOR_NAMES = {
    "federalFundsRate": "federalFunds",
    "nonFarmPayrolls": "totalNonfarmPayroll",
}

# What FMP's series are, by FMP name. FMP serves FRED's US series under bare
# names and sends rows of date and value only; each entry here is the series
# the name resolves to, checked against FRED's latest values.
_SERIES = {
    "GDP": {
        "description": "Gross domestic product, nominal (a level, not growth)",
        "unit": "billions of US dollars",
        "frequency": "quarterly",
        "adjustment": "seasonally adjusted annual rate",
    },
    "CPI": {
        "description": "Consumer price index, all urban consumers, all items (an index level, not a rate of change)",
        "unit": "index, 1982-1984 = 100",
        "frequency": "monthly",
        "adjustment": "seasonally adjusted",
    },
    "unemploymentRate": {
        "description": "Civilian unemployment rate",
        "unit": "percent",
        "frequency": "monthly",
        "adjustment": "seasonally adjusted",
    },
    "federalFunds": {
        "description": "Effective federal funds rate, monthly average (not the target range)",
        "unit": "percent",
        "frequency": "monthly",
        "adjustment": "not seasonally adjusted",
    },
    "inflationRate": {
        "description": "10-year breakeven inflation rate, implied by Treasury yields (market-implied; not CPI inflation)",
        "unit": "percent",
        "frequency": "daily",
        "adjustment": "not seasonally adjusted",
    },
    "retailSales": {
        "description": "Retail sales excluding food services",
        "unit": "millions of US dollars",
        "frequency": "monthly",
        "adjustment": "seasonally adjusted",
    },
    "consumerSentiment": {
        "description": "University of Michigan consumer sentiment index",
        "unit": "index, 1966 Q1 = 100",
        "frequency": "monthly",
        "adjustment": "not seasonally adjusted",
    },
    "totalNonfarmPayroll": {
        "description": "Total nonfarm payroll employment (a level, not the monthly change)",
        "unit": "thousands of persons",
        "frequency": "monthly",
        "adjustment": "seasonally adjusted",
    },
}

# Resolve familiar names locally and leave other provider series available.
def _indicator_key(name: str) -> str:
    return name.lower().replace("_", "").replace("-", "").replace(" ", "")


_KNOWN_INDICATORS = {_indicator_key(name): name for name in (*_SERIES, *_FMP_INDICATOR_NAMES)}
_PERIOD_MONTHS = {"monthly": 1, "quarterly": 3}


def _missing_periods(rows: list, months: int) -> list[str]:
    """First days of the periods absent between a series' observations, oldest first."""
    indices = set()
    for row in rows:
        try:
            indices.add(int(row["date"][:4]) * 12 + int(row["date"][5:7]) - 1)
        except (KeyError, TypeError, ValueError):
            continue
    ordered = sorted(indices)
    missing = [
        index
        for earlier, later in zip(ordered, ordered[1:])
        for index in range(earlier + months, later, months)
    ]
    return [f"{index // 12}-{index % 12 + 1:02d}-01" for index in missing]


_OUT_GET_ECONOMIC_INDICATOR = output_model(
    "GetEconomicIndicatorOut",
    market_envelope_schema(
        RECORDS,
        echo={
            "data_type": STR,
            "indicator": described(STR, "Echoed indicator name."),
            "limit_reached": described(BOOL, "Returned the requested count. Older data may exist."),
            "truncated": described(BOOL, "The 64-window cap stopped the search before limit."),
            "next_to_date": described(STR, "Inclusive end for the next older range."),
            "series": described(
                OBJECT,
                "What the series is: description, country, unit, frequency, adjustment. "
                "Absent for a series not described here.",
            ),
            "missing_periods": described(
                STR_LIST,
                "First days of monthly or quarterly periods that fall between the observations "
                "returned but that FMP has no observation for (present only when there are some).",
            ),
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_economic_indicator(
    indicator: Annotated[str, Field(examples=[
        "GDP", "CPI", "unemploymentRate", "federalFundsRate", "inflationRate"
    ])],
    limit: int = 50,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_ECONOMIC_INDICATOR:
    """US economic indicator levels. Without start_date, four empty years end the search.

    Args:
        indicator: "GDP", "CPI", "unemploymentRate", "federalFundsRate", "inflationRate"
            (10Y breakeven, not CPI), "retailSales", "consumerSentiment",
            "nonFarmPayrolls".
        limit: Positive count (default 50).
        start_date: Inclusive YYYY-MM-DD period start.
        end_date: Inclusive YYYY-MM-DD (default today).

    Returns:
        dict: {count, data, units, source, data_type, indicator, series?, missing_periods?,
        truncated?}. Rows {date, value} start with the oldest period.
        Rates are fractions, USD and persons absolute. CPI is an index.
        YoY % = 100 * (value / same month a year ago - 1). missing_periods lists gaps. If limit_reached, increase limit for older rows.
        If truncated, repeat with end_date=next_to_date. On error: {error: <code>, detail, indicator}.
    """
    indicator = _KNOWN_INDICATORS.get(_indicator_key(indicator), indicator.strip())
    if not indicator:
        return make_error("invalid_argument", "Pass an indicator such as GDP or CPI.")
    if refused := limit_error(limit, indicator=indicator):
        return refused
    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return make_error("client_unavailable", _CLIENT_UNAVAILABLE, indicator=indicator)

    try:
        fmp_name = _FMP_INDICATOR_NAMES.get(indicator, indicator)
        bounds = {}
        if start_date or end_date:
            lo, hi = rates_days(start_date, end_date)
            bounds = {"from_date": lo, "to_date": hi}
        data = await client.get_economic_indicators(fmp_name, limit=limit, **bounds)
        if not isinstance(data, list):
            return make_error("upstream_error", _UPSTREAM_FAILED, indicator=indicator)

        extra: dict = {}
        if len(data) == limit:
            extra["limit_reached"] = True
        if next_day := getattr(data, "next_to_date", None):
            extra["next_to_date"] = next_day
        series = _SERIES.get(fmp_name)
        if series:
            extra["series"] = {"country": "US", **series}
            months = _PERIOD_MONTHS.get(series["frequency"])
            if months and (missing := _missing_periods(data, months)):
                extra["missing_periods"] = missing

        return make_response(
            chronological(data),
            source=_SOURCE,
            data_type="economic_indicator",
            truncated=getattr(data, "truncated", False),
            indicator=indicator,
            **extra,
        )

    except Exception as e:  # noqa: BLE001
        return error_from_exception(e, _UPSTREAM_FAILED, indicator=indicator)


_OUT_GET_ECONOMIC_CALENDAR = output_model(
    "GetEconomicCalendarOut",
    market_envelope_schema(
        RECORDS,
        frame=("timezone",),
        echo={
            "data_type": STR,
            "start_date": NULLABLE_STR, "from_date": NULLABLE_STR,
            "end_date": NULLABLE_STR, "to_date": NULLABLE_STR,
            "truncated": TRUNCATED_LATEST,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_economic_calendar(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_ECONOMIC_CALENDAR:
    """Fetch economic events, such as Fed meetings, jobs reports, and CPI releases.

    Reads about two years at most.

    Args:
        start_date: "YYYY-MM-DD" (default: yesterday UTC, or 7 days before an
            earlier end_date).
        end_date: "YYYY-MM-DD" (default: 7 days after start_date).

    Returns:
        dict: {count, data, units, source, data_type, timezone, start_date, end_date,
        truncated?}. data is a list of events, oldest first: date, country, event,
        currency, previous, estimate, actual, change, change_fraction, impact,
        unit. Use each row’s unit for levels and change. change_fraction is relative
        to previous. actual and both changes are null before release. UTC date
        "YYYY-MM-DDTHH:MM:SS". truncated: true if a size cap cut the latest dates.
        On error: {error: <code>, detail}.
    """
    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return make_error("client_unavailable", _CLIENT_UNAVAILABLE)

    try:
        lo, hi = upcoming_days(start_date, end_date)
        data = await client.get_economic_calendar(from_date=lo, to_date=hi)
        truncated = getattr(data, "truncated", False)
        # An unreleased event has no change to measure; FMP sends 0.
        if isinstance(data, list):
            data = [
                {**event, "change": None, "changePercentage": None}
                if event.get("actual") is None and (event.get("change") is not None or event.get("changePercentage") is not None)
                else event
                for event in data
            ]

        if not isinstance(data or [], list):
            # FMP answers some refusals with a 200 and an error object, not rows.
            return make_error("upstream_error", _UPSTREAM_FAILED)

        return make_response(
            chronological(data or []),
            source=_SOURCE,
            data_type="economic_calendar",
            truncated=truncated,
            timezone="UTC",
            start_date=lo,
            end_date=hi,
            from_date=lo,
            to_date=hi,
        )

    except Exception as e:  # noqa: BLE001
        return error_from_exception(e, _UPSTREAM_FAILED)


_OUT_GET_TREASURY_RATES = output_model(
    "GetTreasuryRatesOut",
    market_envelope_schema(
        RECORDS,
        echo={
            "data_type": STR,
            "start_date": NULLABLE_STR, "from_date": NULLABLE_STR,
            "end_date": NULLABLE_STR, "to_date": NULLABLE_STR,
            "truncated": TRUNCATED,
            "timed_out": described(BOOL, "The time budget ended the read after complete windows."),
            "next_to_date": described(STR, "Inclusive end for the next older range."),
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_treasury_rates(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_TREASURY_RATES:
    """US Treasury yields for a risk-free rate or yield curve.
    Up to 128 windows of 90 days, four at a time. One request per uncached
    window, up to nine attempts including transient errors and 429 retries.

    Args:
        start_date: Start date "YYYY-MM-DD" (default: recent data).
        end_date: End date "YYYY-MM-DD" (default: today).

    Returns:
        dict: {count, data, units, source, data_type, start_date, end_date, truncated?}.
        Daily rows, oldest first. date is "YYYY-MM-DD". Rates are fractions
        (year_10_rate=0.045 means 4.5%). Fields are month_{1,2,3,6}_rate
        and year_{1,2,3,5,7,10,20,30}_rate. truncated means the newest
        11,520 days fit. timed_out means the 100s budget kept fewer windows.
        For either, keep start_date and repeat with end_date=next_to_date. On error: {error: <code>, detail}.
    """
    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return make_error("client_unavailable", _CLIENT_UNAVAILABLE)

    try:
        lo, hi = rates_days(start_date, end_date)
        data = await client.get_treasury_rates(from_date=lo, to_date=hi)

        if not isinstance(data or [], list):
            # FMP answers some refusals with a 200 and an error object, not rows.
            return make_error("upstream_error", _UPSTREAM_FAILED)

        extra = {}
        if next_day := getattr(data, "next_to_date", None):
            extra["next_to_date"] = next_day
        if getattr(data, "timed_out", False):
            extra["timed_out"] = True
        return make_response(
            chronological(data or []),
            source=_SOURCE,
            data_type="treasury_rates",
            truncated=getattr(data, "truncated", False),
            start_date=lo,
            end_date=hi,
            from_date=lo,
            to_date=hi,
            **extra,
        )

    except TimeoutError:
        return make_error("upstream_error", "Treasury request timed out. Retry a shorter range.")
    except Exception as e:  # noqa: BLE001
        return error_from_exception(e, _UPSTREAM_FAILED)


_RISK_PREMIUM_METHOD = (
    "Damodaran's country risk premium table (rating-based), republished by FMP without a date"
)

_OUT_GET_MARKET_RISK_PREMIUM = output_model(
    "GetMarketRiskPremiumOut",
    market_envelope_schema(
        RECORDS,
        echo={
            "data_type": STR,
            "method": described(STR, "What the premiums are and who publishes them."),
            "as_of": described(NULLABLE_STR, "Date of the table; null because FMP does not date it."),
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_market_risk_premium() -> _OUT_GET_MARKET_RISK_PREMIUM:
    """Fetch market risk premium by country for CAPM/WACC — get the equity risk
    premium for a DCF cost of equity, or compare premiums across markets.

    Returns:
        dict: {count, data, units, source, data_type, method, as_of}. data is a list of
        country records; count is the record total. Fields: country, continent,
        country_risk_premium, total_equity_risk_premium. Premiums are fractions
        (0.055 = 5.5%). as_of is null: cite method (the source table) and report the figure
        as undated. On error: {error: <code>, detail}.
    """
    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return make_error("client_unavailable", _CLIENT_UNAVAILABLE)

    try:
        data = await client.get_market_risk_premium()

        return make_response(
            data or [],
            source=_SOURCE,
            data_type="market_risk_premium",
            method=_RISK_PREMIUM_METHOD,
            as_of=None,
        )

    except Exception as e:  # noqa: BLE001
        return error_from_exception(e, _UPSTREAM_FAILED)


_OUT_GET_EARNINGS_CALENDAR = output_model(
    "GetEarningsCalendarOut",
    market_envelope_schema(
        RECORDS,
        echo={"data_type": STR, "start_date": STR, "end_date": STR, "from_date": STR, "to_date": STR, "truncated": TRUNCATED_LATEST},
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_earnings_calendar(
    start_date: Annotated[str, Field(examples=["2025-10-27"])],
    end_date: Annotated[str, Field(examples=["2025-10-31"])],
) -> _OUT_GET_EARNINGS_CALENDAR:
    """Fetch the earnings calendar for all companies reporting in a date range —
    build a catalyst calendar.

    Reads about a month in peak season. Rows carry no market cap; yf_market
    get_earnings_calendar ranks US listings by it.

    Args:
        start_date: "YYYY-MM-DD".
        end_date: "YYYY-MM-DD".

    Returns:
        dict: {count, data, units, source, data_type, start_date, end_date, truncated?}. data
        is a list of reporter records, oldest first. Fields: symbol, date,
        eps_actual, eps_estimated, revenue_actual, revenue_estimated, last_updated.
        Amounts are in each listing's own currency, not converted (a suffixed
        symbol such as 7203.T is non-US): compare only within one currency. date
        is "YYYY-MM-DD". truncated: true if a size cap cut the latest dates. On
        error: {error: <code>, detail}.
    """
    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return make_error("client_unavailable", _CLIENT_UNAVAILABLE)

    try:
        lo, hi = calendar_days(start_date, end_date)
        data = await client.get_earnings_calendar_by_date(from_date=lo, to_date=hi)

        if not isinstance(data or [], list):
            # FMP answers some refusals with a 200 and an error object, not rows.
            return make_error("upstream_error", _UPSTREAM_FAILED)

        return make_response(
            chronological(data or []),
            source=_SOURCE,
            data_type="earnings_calendar",
            truncated=getattr(data, "truncated", False),
            start_date=start_date,
            end_date=end_date,
            from_date=start_date,
            to_date=end_date,
        )

    except Exception as e:  # noqa: BLE001
        return error_from_exception(e, _UPSTREAM_FAILED)


if __name__ == "__main__":
    mcp.run(transport="stdio")
