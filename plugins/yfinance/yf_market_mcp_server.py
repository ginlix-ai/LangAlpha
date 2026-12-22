"""YFinance Market MCP Server.

Market-level tools — search, screener, calendars, market status, and
sector/industry data — wrapped in the standard market-data envelope
(see mcp_servers/AGENT_CONTRACT.md).
"""

# NOTE: Tool docstrings in this file are hand-tuned agent prompt surface (parsed
# into agent prompts and generated sandbox wrappers) and are content-pinned by
# tests/unit/mcp_servers/test_agent_contract.py. Read mcp_servers/AGENT_CONTRACT.md
# before editing; intentional changes must regenerate agent_docstring_lock.json.

from __future__ import annotations

try:
    import _bootstrap  # noqa: F401 - add the repository root for script launch
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers import _bootstrap  # noqa: F401

from datetime import datetime, timedelta
from typing import Annotated
from zoneinfo import ZoneInfo

import pandas as pd
import yfinance as yf
from pydantic import Field

from mcp_servers._envelope import limit_error, make_error, make_response, page_error
from mcp_servers._inputs import READ_ONLY
from mcp_servers._schemas import (
    BOOL,
    INT,
    NULLABLE_INT,
    NULLABLE_STR,
    OBJECT,
    RECORDS,
    STR,
    described,
    market_envelope_schema,
    output_model,
)
from mcp_servers._yf_common import (
    clean_value,
    parse_day,
    serialize_records,
    yahoo_error,
)
from mcp_servers._yf_output import YahooServer, major_prices

SOURCE = "yfinance"

# Yahoo caps a calendar page at 100 rows, and the calendar covers US listings.
_CALENDAR_ROWS = 100
_CALENDAR_ZONE = "America/New_York"

# A quote whose last regular-session trade is older than the newest one in the
# result by more than this did not trade in the session the rest are ranked on.
# Sessions on different continents sit well inside it.
_STALE_AFTER_SECONDS = 18 * 3600


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------

mcp = YahooServer("YFinanceMarketMCP")


def _build_equity_query(filter_dict: dict) -> yf.EquityQuery:
    """Recursively build an EquityQuery from a filter dict."""
    operator = filter_dict["operator"].upper()
    operands = filter_dict["operands"]

    # Nested filter dicts (for AND/OR) vs. leaf operands.
    if operands and isinstance(operands[0], dict):
        nested = [_build_equity_query(op) for op in operands]
        return yf.EquityQuery(operator, nested)

    return yf.EquityQuery(operator, operands)


_OUT_SEARCH_TICKERS = output_model(
    "SearchTickersOut",
    market_envelope_schema(
        {**OBJECT, "properties": {"quotes": RECORDS, "news": RECORDS}}
    ),
)


@mcp.tool(annotations=READ_ONLY)
def search_tickers(
    query: Annotated[str, Field(examples=["Apple"])],
    limit: int = 8,
    news_count: int = 5,
) -> _OUT_SEARCH_TICKERS:
    """Look up tickers and related news by free-text keyword. Use to resolve a
    company name to symbols or scan headlines.

    Args:
        query: Keyword — company name or symbol, e.g. "apple", "AAPL".
        limit: Max ticker quotes to return (default 8).
        news_count: Max news articles to return (default 5).

    Returns:
        dict: {count, data, units, source}. data is {quotes: [...], news: [...]}, both
        snake_case and in Yahoo's relevance order; quote dicts carry a
        `symbol` key plus name/exchange fields, news dicts are snake_case article
        records. count is quotes + news. On error: {error, detail} with error
        upstream_error.
    """
    if error := limit_error(limit):
        return error
    if news_count < 0:
        return make_error("invalid_argument", "news_count cannot be negative.")
    try:
        s = yf.Search(query, max_results=limit, news_count=news_count)
        return make_response(
            {
                "quotes": [major_prices(clean_value(q)) for q in s.quotes],
                "news": [clean_value(a) for a in s.news],
            },
            source=SOURCE,
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Ticker search", e)


_OUT_GET_MARKET_STATUS = output_model(
    "GetMarketStatusOut",
    market_envelope_schema(OBJECT, frame=("timezone",), echo={"market": STR}),
)


@mcp.tool(annotations=READ_ONLY)
def get_market_status(
    market: Annotated[
        str,
        Field(
            json_schema_extra={
                "enum": [
                    "US",
                    "GB",
                    "ASIA",
                    "EUROPE",
                    "RATES",
                    "COMMODITIES",
                    "CURRENCIES",
                    "CRYPTOCURRENCIES",
                ]
            }
        ),
    ] = "US",
) -> _OUT_GET_MARKET_STATUS:
    """Current status and index summary for a market. Use to check whether a
    market is open and read headline index moves.
    Markets: US, GB, ASIA, EUROPE, RATES, COMMODITIES, CURRENCIES,
    CRYPTOCURRENCIES.

    Args:
        market: Market code (see above; default "US").

    Returns:
        dict: {market, timezone, count, data, units, source}. data is
        {status, summary}, both snake_case: status holds open/close times
        ("YYYY-MM-DDTHH:MM:SS" in `timezone`) and timezone fields, summary is
        keyed by exchange/index with price and change fields. count is 1. On
        error: {error, detail} with error upstream_error.
    """
    try:
        m = yf.Market(market)
        status = m.status
        zone = None
        if isinstance(status, dict):
            status = dict(status)
            zone = (status.get("timezone") or {}).get("$text")
            if zone:
                for key in ("open", "close"):
                    if isinstance(status.get(key), datetime):
                        status[key] = (
                            status[key]
                            .astimezone(ZoneInfo(zone))
                            .strftime("%Y-%m-%dT%H:%M:%S")
                        )
        summary = clean_value(m.summary)
        if isinstance(summary, dict):
            for quote in summary.values():
                if isinstance(quote, dict):
                    major_prices(quote)
        return make_response(
            {"status": clean_value(status), "summary": summary},
            source=SOURCE,
            timezone=zone or "UTC",
            market=market,
            count=1,
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Market status", e, market=market)


_PAGE = {
    "offset": INT,
    "next_offset": NULLABLE_INT,
    "end_unverified": described(
        BOOL,
        "No further offset, but Yahoo did not confirm the end. Live pages may shift.",
    ),
}
_SCREEN = {**OBJECT, "properties": {"quotes": RECORDS, "total": INT}}


def _page_cursor(offset: int, count: int, limit: int, total: int | None = None) -> dict:
    """Use upstream counts before filtering. A live offset is not a snapshot."""
    end = offset + count
    if end == total:
        return {"next_offset": None}
    if count >= limit or (count and total is not None and end < total):
        return {"next_offset": end}
    return {"next_offset": None, "end_unverified": True}


def _screen_page(result, offset, limit, **echo):
    quotes = result.get("quotes", [])
    for quote in quotes:
        major_prices(quote)
    total = result.get("total")
    if type(total) is not int or total < 0:
        result.pop("total", None)
        total = None
    return make_response(
        result,
        source=SOURCE,
        count=len(quotes),
        offset=offset,
        **_page_cursor(offset, len(quotes), limit, total),
        **echo,
    )


_OUT_SCREEN_STOCKS = output_model(
    "ScreenStocksOut", market_envelope_schema(_SCREEN, echo=_PAGE)
)


@mcp.tool(annotations=READ_ONLY)
def screen_stocks(
    filters: Annotated[
        list[dict],
        Field(examples=[[{"operator": "gt", "operands": ["percentchange", 3]}]]),
    ],
    sort_field: str = "percentchange",
    sort_asc: bool = False,
    limit: int = 25,
    offset: int = 0,
) -> _OUT_SCREEN_STOCKS:
    """Screen equities with Yahoo filters. Operators: gt, lt, gte, lte, eq, btwn,
    is-in, and, or. Top-level filters use AND. For a gain above 3% use
    {"operator": "gt", "operands": ["percentchange", 3]}.

    Args:
        filters: List of {operator, operands} dicts.
        sort_field: Yahoo field (default "percentchange").
        sort_asc: Ascending if True (default False).
        limit: Max rows (default 25, max 250).
        offset: Follow next_offset until null. Live pages may repeat or skip rows.
            end_unverified means Yahoo did not confirm the end.

    Returns:
        dict: {count, data, units, source, offset, next_offset}. data.quotes
        follows sort_field. Quotes may include change_fraction. stale_price
        flags trades over 18h behind this page's newest trade. Across pages,
        recompute using the latest regular_market_time (epoch seconds).
        Freshness is unknown without a timestamp. On error: {error, detail}.
    """
    if error := page_error(limit, offset, 250):
        return error
    if not filters:
        return make_error(
            "invalid_argument", "Pass at least one {operator, operands} filter."
        )
    try:
        if len(filters) == 1:
            query = _build_equity_query(filters[0])
        else:
            query = _build_equity_query({"operator": "AND", "operands": filters})
    except (KeyError, ValueError, TypeError, IndexError) as e:
        return make_error("invalid_argument", f"Invalid screen query: {str(e)[:300]}")
    except Exception as exc:
        return yahoo_error("Screen query", exc)
    try:
        result = clean_value(
            yf.screen(
                query, sortField=sort_field, sortAsc=sort_asc, size=limit, offset=offset
            )
        )
        quotes = result.get("quotes", []) if isinstance(result, dict) else []
        traded = [
            q["regularMarketTime"]
            for q in quotes
            if isinstance(q.get("regularMarketTime"), (int, float))
        ]
        newest = max(traded, default=None)
        for q in quotes:
            last = q.get("regularMarketTime")
            if (
                newest is not None
                and isinstance(last, (int, float))
                and newest - last > _STALE_AFTER_SECONDS
            ):
                q["stale_price"] = True
        return _screen_page(result, offset, limit)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Stock screen", e)


_OUT_GET_PREDEFINED_SCREEN = output_model(
    "GetPredefinedScreenOut",
    market_envelope_schema(_SCREEN, echo={"screen_name": STR, **_PAGE}),
)


@mcp.tool(annotations=READ_ONLY)
def get_predefined_screen(
    screen_name: Annotated[
        str,
        Field(
            examples=["day_gainers"],
            json_schema_extra={"enum": list(yf.PREDEFINED_SCREENER_QUERIES)},
        ),
    ],
    limit: int = 25,
    offset: int = 0,
) -> _OUT_GET_PREDEFINED_SCREEN:
    """Run a named Yahoo predefined screener. Use for common ready-made scans
    (day_gainers, day_losers, most_actives, most_shorted_stocks,
    undervalued_growth_stocks, growth_technology_stocks, ...); an unknown name
    returns the full list of valid names in `supported`.

    Args:
        screen_name: A Yahoo predefined screener name (see above).
        limit: Maximum results per page (1–250).
        offset: Follow next_offset until null. Live pages may repeat or skip rows.
            end_unverified means Yahoo did not confirm the end.

    Returns:
        dict: {screen_name, count, data, units, source, offset, next_offset}.
        data.quotes may include change_fraction.
        count is the number returned. On an unknown name:
        {error: invalid_argument, detail, supported}. On upstream failure:
        {error: upstream_error, detail}.
    """
    try:
        if screen_name not in yf.PREDEFINED_SCREENER_QUERIES:
            return make_error(
                "invalid_argument",
                f"Unknown predefined screen '{screen_name}'.",
                supported=list(yf.PREDEFINED_SCREENER_QUERIES.keys()),
            )
        if error := page_error(limit, offset, 250):
            return error
        result = clean_value(yf.screen(screen_name, count=limit, offset=offset))
        return _screen_page(result, offset, limit, screen_name=screen_name)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Predefined screen", e)


_OUT_GET_EARNINGS_CALENDAR = output_model(
    "GetEarningsCalendarOut",
    market_envelope_schema(
        RECORDS,
        frame=("timezone",),
        echo={
            "start_date": STR,
            "end_date": STR,
            "start": STR,
            "end": STR,
            "truncated": BOOL,
            **_PAGE,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_calendar(
    start_date: Annotated[str, Field(examples=["2025-10-27"])],
    end_date: Annotated[str, Field(examples=["2025-10-31"])],
    limit: int = _CALENDAR_ROWS,
    offset: int = 0,
) -> _OUT_GET_EARNINGS_CALENDAR:
    """US earnings announcements within a date range.

    Args:
        start_date: Inclusive YYYY-MM-DD.
        end_date: Inclusive YYYY-MM-DD.
        limit: Maximum results per page (1–100).
        offset: Number of upstream rows to skip.

    Returns:
        dict: {start_date, end_date, timezone, count, data, units, source,
        offset, truncated?, next_offset}. Rows {symbol, company, market_cap,
        event_start_date, timing, eps_estimated, eps_actual, surprise_fraction}
        by market cap descending within each page. Times are local to timezone.
        Follow next_offset until null, even on filtered-empty pages.
        end_unverified means Yahoo did not confirm the end. Live pages may
        repeat or skip rows. On error: {error, detail}.
    """
    bounds = dict(
        start_date=start_date,
        end_date=end_date,
        start=start_date,
        end=end_date,
        offset=offset,
    )
    if error := page_error(limit, offset, _CALENDAR_ROWS):
        return error
    try:
        first = parse_day(start_date)
        after = parse_day(end_date) + timedelta(days=1)
        if first >= after:
            raise ValueError
    except (ValueError, OverflowError):
        return make_error(
            "invalid_argument",
            "Use YYYY-MM-DD dates with start_date <= end_date.",
            **bounds,
        )
    try:
        # Yahoo reads end as midnight, so the last day needs the day after;
        # the default query is also the 12 most active names, newest day first.
        cal = yf.Calendars(start=first.isoformat(), end=after.isoformat())
        rows = cal.get_earnings_calendar(
            filter_most_active=False, limit=limit, offset=offset, force=True
        )
        cut = _page_cursor(offset, len(rows), limit)
        if cut["next_offset"] is not None:
            cut["truncated"] = True  # Legacy calendar clients check this flag.
        if rows.empty:
            return make_response(
                [], source=SOURCE, timezone=_CALENDAR_ZONE, **bounds, **cut
            )
        rows = rows[rows["Event Start Date"] < pd.Timestamp(after, tz="UTC")]
        rows = rows.assign(
            **{
                "Event Start Date": rows["Event Start Date"].dt.tz_convert(
                    _CALENDAR_ZONE
                )
            }
        ).sort_values("Marketcap", ascending=False)
        return make_response(
            serialize_records(rows),
            source=SOURCE,
            timezone=_CALENDAR_ZONE,
            **bounds,
            **cut,
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Earnings calendar",
            e,
            **bounds,
        )


_OUT_GET_SECTOR_INFO = output_model(
    "GetSectorInfoOut",
    market_envelope_schema(
        {
            **OBJECT,
            "properties": {
                "overview": OBJECT,
                "top_companies": RECORDS,
                "top_etfs": OBJECT,
                "industries": RECORDS,
            },
        },
        echo={"sector": STR},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_sector_info(
    sector: Annotated[
        str,
        Field(
            examples=["technology"],
            json_schema_extra={
                "enum": [
                    "technology",
                    "financial-services",
                    "healthcare",
                    "consumer-cyclical",
                    "industrials",
                    "communication-services",
                    "consumer-defensive",
                    "energy",
                    "basic-materials",
                    "real-estate",
                    "utilities",
                ]
            },
        ),
    ],
) -> _OUT_GET_SECTOR_INFO:
    """Overview of a market sector — top companies, ETFs, and its industries.
    Use for sector-level context and constituents.
    Sector keys: technology, healthcare, financial-services, consumer-cyclical,
    industrials, communication-services, consumer-defensive, energy,
    basic-materials, real-estate, utilities.

    Args:
        sector: One of the keys above.

    Returns:
        dict: {sector, count, data, units, source}. data is {overview, top_companies,
        top_etfs, industries}: overview and top_etfs are snake_case dicts,
        top_companies and industries are lists of snake_case records. count is
        top_companies + industries. On error: {error, detail} with error
        upstream_error.
    """
    try:
        s = yf.Sector(sector)
        overview = s.overview
        if overview is None:
            return make_error(
                "upstream_error", "Yahoo returned no sector overview.", sector=sector
            )
        top_companies = serialize_records(s.top_companies)
        industries = serialize_records(s.industries)
        return make_response(
            {
                "overview": clean_value(overview),
                "top_companies": top_companies,
                "top_etfs": clean_value(s.top_etfs) or {},
                "industries": industries,
            },
            source=SOURCE,
            sector=sector,
            count=len(top_companies) + len(industries),
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Sector info", e, sector=sector)


_OUT_GET_INDUSTRY_INFO = output_model(
    "GetIndustryInfoOut",
    market_envelope_schema(
        {
            **OBJECT,
            "properties": {
                "overview": OBJECT,
                "top_performing_companies": RECORDS,
                "top_growth_companies": RECORDS,
                "sector": NULLABLE_STR,
                "sector_name": NULLABLE_STR,
            },
        },
        echo={"industry": STR},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_industry_info(
    industry: Annotated[
        str, Field(examples=["software-infrastructure", "semiconductors"])
    ],
) -> _OUT_GET_INDUSTRY_INFO:
    """Overview of an industry — top performing and top growth companies plus
    its parent sector. Use for industry-level context and constituents.

    Args:
        industry: Yahoo industry key, e.g. "software-infrastructure".

    Returns:
        dict: {industry, count, data, units, source}. data is {overview,
        top_performing_companies, top_growth_companies, sector,
        sector_name}. Parent sector fields may be null. The company lists are
        snake_case records (name, ytd_return, last_price/target_price or
        growth_estimate). count is top_performing + top_growth. On error:
        {error, detail} with error upstream_error.
    """
    try:
        i = yf.Industry(industry)
        overview = i.overview
        if overview is None:
            return make_error(
                "upstream_error",
                "Yahoo returned no industry overview.",
                industry=industry,
            )
        top_performing = serialize_records(i.top_performing_companies)
        top_growth = serialize_records(i.top_growth_companies)
        return make_response(
            {
                "overview": clean_value(overview),
                "top_performing_companies": top_performing,
                "top_growth_companies": top_growth,
                "sector": i.sector_key,
                "sector_name": i.sector_name,
            },
            source=SOURCE,
            industry=industry,
            count=len(top_performing) + len(top_growth),
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Industry info",
            e,
            industry=industry,
        )


if __name__ == "__main__":
    mcp.run(transport="stdio")
