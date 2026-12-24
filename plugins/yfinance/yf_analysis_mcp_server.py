"""YFinance Analysis MCP Server.

Analyst data, holdings, insider activity, news, ESG, and estimate tools,
wrapped in the standard market-data envelope (see
mcp_servers/AGENT_CONTRACT.md).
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

from datetime import datetime, timezone
from typing import Literal

import yfinance as yf
from yfinance.exceptions import YFRateLimitError

from mcp_servers._envelope import limit_error, make_error, make_response
from mcp_servers._inputs import READ_ONLY, Ticker
from mcp_servers._schemas import OBJECT, RECORDS, market_envelope_schema, output_model
from mcp_servers._yf_common import boundary, clean_value, serialize_records, yahoo_error
from mcp_servers._yf_output import YahooServer, major_prices

SOURCE = "yfinance"


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------

mcp = YahooServer("YFinanceAnalysisMCP")


_OUT_GET_ANALYST_RECOMMENDATIONS = output_model(
    "GetAnalystRecommendationsOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_analyst_recommendations(symbol: Ticker) -> _OUT_GET_ANALYST_RECOMMENDATIONS:
    """Aggregated analyst recommendation counts by period. Use to gauge the
    buy/hold/sell balance over recent periods.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {period, strong_buy, buy, hold, sell, strong_sell} in Yahoo's
        order (period "0m" current, "-1m", "-2m", "-3m"). Empty data means none
        published. On error: {error, detail, symbol} with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        data = serialize_records(yf.Ticker(yf_symbol).recommendations)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Analyst recommendations",
            e,
            symbol=symbol,
        )


_OUT_GET_SUSTAINABILITY_DATA = output_model(
    "GetSustainabilityDataOut", market_envelope_schema(OBJECT, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_sustainability_data(symbol: Ticker) -> _OUT_GET_SUSTAINABILITY_DATA:
    """Legacy ESG lookup. Yahoo stopped publishing sustainability scores.

    Args:
        symbol: Symbol, e.g. "AAPL".

    Returns:
        dict: {error: not_found, detail, symbol}. Use issuer disclosures for ESG data.
    """
    return make_error(
        "not_found",
        "Yahoo retired ESG scores. Use issuer disclosures.",
        symbol=boundary(symbol)[0],
    )


_OUT_GET_INSTITUTIONAL_HOLDERS = output_model(
    "GetInstitutionalHoldersOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_institutional_holders(symbol: Ticker) -> _OUT_GET_INSTITUTIONAL_HOLDERS:
    """Top institutional holders of a stock. Use to see which institutions hold
    the largest positions.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {date_reported, holder, shares, value, pct_held} in Yahoo's order
        (largest holders first); date_reported is "YYYY-MM-DD". Empty data means
        none reported. On error: {error, detail, symbol} with error
        upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        data = serialize_records(yf.Ticker(yf_symbol).institutional_holders)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Institutional holders",
            e,
            symbol=symbol,
        )


_OUT_GET_MUTUALFUND_HOLDERS = output_model(
    "GetMutualfundHoldersOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_mutualfund_holders(symbol: Ticker) -> _OUT_GET_MUTUALFUND_HOLDERS:
    """Top mutual-fund holders of a stock. Use to see the largest fund
    positions.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {date_reported, holder, shares, value, pct_held} in Yahoo's order
        (largest first); date_reported is "YYYY-MM-DD". Empty data means none
        reported. On error: {error, detail, symbol} with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        data = serialize_records(yf.Ticker(yf_symbol).mutualfund_holders)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Mutual fund holders",
            e,
            symbol=symbol,
        )


_OUT_GET_INSIDER_TRANSACTIONS = output_model(
    "GetInsiderTransactionsOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_insider_transactions(symbol: Ticker) -> _OUT_GET_INSIDER_TRANSACTIONS:
    """Recent insider buy/sell transactions. Use to track insider activity.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {start_date, insider, position, url, transaction, text, shares,
        value, ownership} in Yahoo's order (most recent first); start_date is
        "YYYY-MM-DD". Empty data means none reported. On error:
        {error, detail, symbol} with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        data = serialize_records(yf.Ticker(yf_symbol).insider_transactions)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Insider transactions",
            e,
            symbol=symbol,
        )


_OUT_GET_INSIDER_ROSTER = output_model(
    "GetInsiderRosterOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_insider_roster(symbol: Ticker) -> _OUT_GET_INSIDER_ROSTER:
    """Current insiders and their holdings. Use to see who the insiders are and
    their share positions.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {name, position, url, most_recent_transaction,
        latest_transaction_date, shares_owned_directly,
        shares_owned_indirectly, ...} in Yahoo's order; date fields are
        "YYYY-MM-DD". Empty data means none reported. On error:
        {error, detail, symbol} with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        data = serialize_records(yf.Ticker(yf_symbol).insider_roster_holders)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Insider roster", e, symbol=symbol)


def _search_news(yf_symbol: str, count: int) -> list[dict]:
    """News from Yahoo's search endpoint, in the shape ``get_news`` returns.

    yfinance reads news from an endpoint Yahoo has stopped serving (it answers
    404, which yfinance 1.x raises as ``YFDataException``; older releases
    returned an empty list), while search still carries headlines. Each item
    is reshaped into the ``content`` layout the primary endpoint used, so
    callers see one format. Search cannot filter by tab.
    """
    try:
        items = yf.Search(yf_symbol, news_count=count, max_results=0).news
    except YFRateLimitError:
        raise
    except Exception:  # noqa: BLE001 - the caller decides what no result means
        return []
    articles = []
    for item in items or []:
        published = item.get("providerPublishTime")
        articles.append(
            {
                "id": item.get("uuid"),
                "relatedTickers": item.get("relatedTickers"),
                "content": {
                    "title": item.get("title"),
                    "contentType": item.get("type"),
                    "pubDate": datetime.fromtimestamp(
                        published, timezone.utc
                    ).isoformat()
                    if isinstance(published, (int, float))
                    else None,
                    "provider": {"displayName": item.get("publisher")},
                    "canonicalUrl": {"url": item.get("link")},
                },
            }
        )
    return articles


def _fetch_news(yf_symbol: str, count: int, tab: str) -> list[dict]:
    """Ticker news, from search when the news endpoint is down or empty.

    Press releases and unknown tabs have no search equivalent, so their errors
    stand; an outage that search cannot cover also re-raises rather than
    reading as no articles.
    """
    ticker = yf.Ticker(yf_symbol)
    if tab.lower() not in ("news", "all"):
        return ticker.get_news(count=count, tab=tab)
    try:
        articles = ticker.get_news(count=count, tab=tab)
    except YFRateLimitError:
        raise
    except Exception:  # noqa: BLE001
        articles = _search_news(yf_symbol, count)
        if not articles:
            raise
        return articles
    return articles or _search_news(yf_symbol, count)


_OUT_GET_NEWS = output_model(
    "GetNewsOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_news(
    symbol: Ticker,
    limit: int = 10,
    tab: Literal["news", "all", "press releases"] = "news",
) -> _OUT_GET_NEWS:
    """Latest news articles for a stock. Use to pull recent headlines and
    coverage.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".
        limit: Number of articles (default 10).
        tab: One of "news", "all", or "press releases".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        article dicts in Yahoo's order (most recent first); each has nested
        `content` with title, publisher, url, and publish-date fields (exact
        shape varies by article). content.finance.stock_tickers
        [{symbol}] lists the tickers an article covers (related_tickers on the
        search fallback); check them before treating an item as about this
        ticker. Empty data means no articles. On error: {error, detail, symbol}
        with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    if error := limit_error(limit, symbol=symbol):
        return error
    try:
        articles = _fetch_news(yf_symbol, limit, tab)
        data = [clean_value(item) for item in articles or []]
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("News", e, symbol=symbol)


_OUT_GET_ANALYST_PRICE_TARGETS = output_model(
    "GetAnalystPriceTargetsOut",
    market_envelope_schema(OBJECT, frame=("symbol", "currency")),
)


@mcp.tool(annotations=READ_ONLY)
def get_analyst_price_targets(symbol: Ticker) -> _OUT_GET_ANALYST_PRICE_TARGETS:
    """Analyst consensus and current price for a stock.

    Args:
        symbol: Symbol, e.g. "AAPL".

    Returns:
        dict: {symbol, currency?, count, data, units, source}. data is one record
        {current, low, high, mean, median} in major currency units. If currency
        is missing, prices retain provider units. Verify the scale before
        comparing. Empty data means no targets. On error: {error, detail, symbol}.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        targets = stock.analyst_price_targets
        if not targets:
            return make_response({}, source=SOURCE, symbol=symbol, count=0)
        try:
            currency = stock.info.get("currency")
        except Exception:
            currency = None
        prices = clean_value(targets)
        if isinstance(currency, str) and currency:
            prices["currency"] = currency
            major_prices(prices, {"current", "high", "low", "mean", "median"})
        return make_response(
            prices,
            source=SOURCE,
            symbol=symbol,
            currency=prices.pop("currency", None),
            count=1,
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Analyst price targets",
            e,
            symbol=symbol,
        )


_OUT_GET_UPGRADES_DOWNGRADES = output_model(
    "GetUpgradesDowngradesOut",
    market_envelope_schema(RECORDS, frame=("symbol", "timezone")),
)


@mcp.tool(annotations=READ_ONLY)
def get_upgrades_downgrades(symbol: Ticker) -> _OUT_GET_UPGRADES_DOWNGRADES:
    """History of analyst rating changes (upgrades/downgrades). Use to track
    how the sell-side rating evolved.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, timezone, count, data, units, source}. data is a list of
        snake_case records {grade_date, firm, to_grade, from_grade, action} in
        Yahoo's order (most recent first); grade_date is "YYYY-MM-DDTHH:MM:SS"
        in `timezone`. Empty data means none reported. On error:
        {error, detail, symbol} with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        grades = yf.Ticker(yf_symbol).upgrades_downgrades
        return make_response(
            serialize_records(grades), source=SOURCE, symbol=symbol, timezone="UTC"
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Upgrades/downgrades",
            e,
            symbol=symbol,
        )


_OUT_GET_EARNINGS_HISTORY = output_model(
    "GetEarningsHistoryOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_history(symbol: Ticker) -> _OUT_GET_EARNINGS_HISTORY:
    """Historical EPS estimate vs. actual with surprise. Use to review recent
    earnings beats/misses. Same data as get_earnings_data (fundamentals server).

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {quarter, eps_estimated, eps_actual, eps_difference,
        surprise_fraction, methodology?} in Yahoo's order (oldest first); quarter
        is "YYYY-MM-DD". methodology (gaap or normalized, a non-GAAP basis) is
        the basis of every EPS figure; do not compare across bases. Empty data
        means none reported. On error: {error, detail, symbol} with error
        upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        data = serialize_records(yf.Ticker(yf_symbol).earnings_history)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Earnings history", e, symbol=symbol)


def _flag_stale_periods(
    records: list[dict],
    ends: dict[str, str],
    reported: str | None,
    stale_keys: tuple[str, ...],
) -> list[dict]:
    """Add each period's end date and null the year-ago figures Yahoo left behind.

    Right after a company reports, Yahoo moves period labels and estimates
    forward but not the year-ago actuals: AAPL's next quarter (Dec-2026) was
    set against Sep-2025, a +57% growth that is really +2%. A period already
    reported, or sharing its end with another quarter or another year, still
    carries the old basis.
    """
    for rec in records:
        period = rec.get("period")
        end = ends.get(period)
        if not end:
            continue
        rec["period_end"] = end
        kind = period[-1:]
        shares_end = any(
            other != period and other[-1:] == kind and other_end == end
            for other, other_end in ends.items()
        )
        if (reported and end <= reported) or shares_end:
            rec.update({key: None for key in stale_keys})
            rec["year_ago_stale"] = True
    return records


def _annotate_periods(
    stock: yf.Ticker, records: list[dict], stale_keys: tuple[str, ...]
) -> list[dict]:
    cached = getattr(getattr(stock, "_analysis", None), "_earnings_trend", None) or {}
    # yfinance < 1.8 caches the trend list itself; 1.8 keys it by EPS methodology
    # and a computer keeps the yfinance it was built with, so both can run this file.
    trend = (
        cached
        if isinstance(cached, list)
        else (cached.get(None) or {}).get("trend", [])
    )
    ends = {item["period"]: item["endDate"] for item in trend if item.get("endDate")}
    try:
        history = stock.earnings_history
        reported = str(history.index.max())[:10] if not history.empty else None
    except Exception:  # noqa: BLE001 - the end dates alone still help
        reported = None
    return _flag_stale_periods(records, ends, reported, stale_keys)


_OUT_GET_EARNINGS_ESTIMATES = output_model(
    "GetEarningsEstimatesOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_estimates(symbol: Ticker) -> _OUT_GET_EARNINGS_ESTIMATES:
    """Forward EPS estimates by period.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records, one per period {period (0q, +1q, 0y, +1y), period_end?,
        number_of_analysts, avg, low, high, year_ago_eps, growth, methodology?,
        year_ago_stale?} in Yahoo's period order; growth is a fraction (0.07
        = 7%). methodology (gaap or normalized, a non-GAAP basis) is the basis
        of every EPS figure; do not compare across bases. year_ago_stale: true
        when the year-ago basis is out of date; year_ago_eps and growth are then
        null and period_end may still name the period just reported. Empty
        data means none published. On error: {error, detail, symbol} with error
        upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        data = _annotate_periods(
            stock, serialize_records(stock.earnings_estimate), ("yearagoeps", "growth")
        )
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Earnings estimates", e, symbol=symbol)


_OUT_GET_REVENUE_ESTIMATES = output_model(
    "GetRevenueEstimatesOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_revenue_estimates(symbol: Ticker) -> _OUT_GET_REVENUE_ESTIMATES:
    """Forward revenue estimates by period. Use for consensus revenue for coming
    quarters and years.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records, one per period {period (0q, +1q, 0y, +1y), period_end?,
        number_of_analysts, avg, low, high, year_ago_revenue, growth,
        year_ago_stale?} in Yahoo's period order; growth is a fraction (0.07
        = 7%). year_ago_stale: true when the year-ago basis is out of date;
        year_ago_revenue and growth are then null and period_end may still
        name the period just reported. Empty data means none published. On
        error: {error, detail, symbol} with error upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        data = _annotate_periods(
            stock,
            serialize_records(stock.revenue_estimate),
            ("yearagorevenue", "growth"),
        )
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Revenue estimates", e, symbol=symbol)


_OUT_GET_GROWTH_ESTIMATES = output_model(
    "GetGrowthEstimatesOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_growth_estimates(symbol: Ticker) -> _OUT_GET_GROWTH_ESTIMATES:
    """Growth estimates for the stock vs. the index.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records, one per period {period (0q, +1q, 0y, +1y, LTG), period_end?,
        stock_trend, index_trend, year_ago_stale?} in Yahoo's period order; the
        trends are fractions (0.07 = 7%). year_ago_stale: true when the
        year-ago basis is out of date; stock_trend is then null and period_end
        may still name the period just reported. Empty data means none
        published. On error: {error, detail, symbol} with error
        upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        data = _annotate_periods(
            stock, serialize_records(stock.growth_estimates), ("stocktrend",)
        )
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Growth estimates", e, symbol=symbol)


_OUT_GET_MAJOR_HOLDERS = output_model(
    "GetMajorHoldersOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_major_holders(symbol: Ticker) -> _OUT_GET_MAJOR_HOLDERS:
    """Ownership breakdown (insider %, institution %, etc.). Use for a
    high-level ownership summary.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {breakdown, value, unit}: value is a fraction (0.66 = 66%) for
        *PercentHeld rows and a count for *Count rows. Empty data means
        unavailable. On error: {error, detail, symbol} with error
        upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        holders = yf.Ticker(yf_symbol).major_holders
        if holders is not None:
            holders = holders.rename_axis("breakdown")
        data = serialize_records(holders)
        return make_response(data, source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Major holders", e, symbol=symbol)


if __name__ == "__main__":
    mcp.run(transport="stdio")
