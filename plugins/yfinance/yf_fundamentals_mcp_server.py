#!/usr/bin/env python3
"""YFinance Fundamentals MCP Server.

Financial statements, earnings, company info, and valuations via yfinance,
wrapped in the standard market-data envelope (see
mcp_servers/AGENT_CONTRACT.md).

Tools:
- get_income_statement / get_balance_sheet / get_cash_flow: statements
- get_company_info: company metadata
- get_earnings_dates: upcoming/past earnings with EPS estimate vs actual
- get_earnings_data: historical EPS actual vs estimate
- compare_financials / compare_valuations / get_multiple_stocks_earnings: multi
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

from typing import Annotated, Literal

import pandas as pd
import yfinance as yf
from pydantic import BeforeValidator, Field

from mcp_servers._envelope import make_error, make_response
from mcp_servers._inputs import READ_ONLY, Ticker, Tickers
from mcp_servers._schemas import (
    BOOL,
    ERRORS,
    INT,
    OBJECT,
    OBJECTS_BY_KEY,
    RECORDS,
    RECORDS_BY_KEY,
    STR,
    STR_LIST,
    TRUNCATED,
    described,
    market_envelope_schema,
    output_model,
)
from mcp_servers._yf_common import (
    boundary,
    clean_value,
    format_datetime,
    income_statement,
    minor_unit,
    serialize_records,
    unique_tickers,
    yahoo_error,
)
from mcp_servers._yf_output import YahooServer, major_prices

SOURCE = "yfinance"

# Wording drift from the shared ``ERRORS`` descriptor, pinned here so the
# published bytes stay stable; unify the two the next time schemas may move.
_ERRORS = described(ERRORS, "Error envelopes for symbols omitted from data.")


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def _period(value):
    # Old wrappers send a boolean under the quarterly alias, including False.
    return ("quarter" if value else "annual") if isinstance(value, bool) else value


Period = Annotated[Literal["quarter", "annual"], BeforeValidator(_period)]


def _serialize_dataframe(df: pd.DataFrame, limit: int) -> tuple[list[dict], int]:
    """Yahoo stores periods as columns, sometimes with entirely empty dates."""
    frame = df.dropna(axis=1, how="all").sort_index(axis=1)
    rows = [
        {"date": format_datetime(day), **clean_value(series.to_dict())}
        for day, series in frame.iloc[:, -limit:].items()
    ]
    return rows, len(frame.columns)


def _financial_currency(stock: yf.Ticker) -> str | None:
    """ISO code the statements are reported in; None when Yahoo does not say.

    It can differ from the quote currency (TSM trades in USD and reports in
    TWD, 0700.HK trades in HKD and reports in CNY).
    """
    try:
        code = stock.info.get("financialCurrency")
    except Exception:  # noqa: BLE001 - the statement is still worth returning
        return None
    return code if isinstance(code, str) and code else None


_CROSS_CURRENCY_KEYS = (
    "priceToBook",
    "priceToSalesTrailing12Months",
    "enterpriseToEbitda",
    "enterpriseToRevenue",
    "enterpriseValue",
)


def _same_currency(a: str | None, b: str | None) -> bool:
    if not a or not b:
        return True
    return (minor_unit(a) or (a,))[0].upper() == (minor_unit(b) or (b,))[0].upper()


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------

mcp = YahooServer("YFinanceFundamentalsMCP")


# ---------------------------------------------------------------------------
# Single-ticker tools
# ---------------------------------------------------------------------------


def _statement(symbol: str, kind: str, period: str, limit: int) -> dict:
    period = _period(period)
    if period not in ("annual", "quarter") or limit < 1:
        return make_error(
            "invalid_argument", "Use annual or quarter and a positive limit."
        )
    quarterly = period == "quarter"
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        if kind == "income":
            df = income_statement(stock, quarterly)
        elif kind == "balance":
            df = stock.quarterly_balance_sheet if quarterly else stock.balance_sheet
        else:
            df = stock.quarterly_cashflow if quarterly else stock.cashflow
        if df is None or df.empty:
            return make_error(
                "not_found", f"No {kind} statement for {symbol}.", symbol=symbol
            )
        data, available = _serialize_dataframe(df, limit)
        result = make_response(
            data,
            source=SOURCE,
            symbol=symbol,
            count=len(data),
            truncated=available > limit,
            period=period,
            limit=limit,
            quarterly=quarterly,
            currency=_financial_currency(stock),
        )
        if available > limit:
            result["available_periods"] = available
        return result
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Financial statement", e, symbol=symbol)


_STATEMENT_ECHO = {
    "period": STR,
    "quarterly": BOOL,
    "limit": INT,
    "truncated": TRUNCATED,
}
_SINGLE_STATEMENT_ECHO = {
    **_STATEMENT_ECHO,
    "available_periods": described(
        INT, "When truncated, repeat with this limit to include all older periods."
    ),
}


_OUT_GET_INCOME_STATEMENT = output_model(
    "GetIncomeStatementOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "currency"),
        echo=_SINGLE_STATEMENT_ECHO,
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_income_statement(
    symbol: Ticker, period: Period = "quarter", limit: int = 10
) -> _OUT_GET_INCOME_STATEMENT:
    """Income statement. Dates are YYYY-MM-DD, oldest first.

    Args:
        symbol: Symbol, e.g. "AAPL".
        period: quarter or annual.
        limit: Most recent periods per symbol, up to Yahoo's available history.

    Returns:
        dict: {symbol, currency?, period, count, data, units, source}. data is a
        list of {date, revenue, net_income, eps, ...} in reporting currency.
        If truncated, older periods were omitted. Repeat with limit=available_periods.
        On error: {error, detail, symbol}.
    """
    return _statement(symbol, "income", period, limit)


_OUT_GET_BALANCE_SHEET = output_model(
    "GetBalanceSheetOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "currency"),
        echo=_SINGLE_STATEMENT_ECHO,
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_balance_sheet(
    symbol: Ticker, period: Period = "quarter", limit: int = 10
) -> _OUT_GET_BALANCE_SHEET:
    """Balance sheet. Dates are YYYY-MM-DD, oldest first.

    Args:
        symbol: Symbol, e.g. "AAPL".
        period: quarter or annual.
        limit: Most recent periods per symbol, up to Yahoo's available history.

    Returns:
        dict: {symbol, currency?, period, count, data, units, source}. data is a
        list of {date, total_assets, total_debt, ...} in reporting currency.
        If truncated, older periods were omitted. Repeat with limit=available_periods.
        On error: {error, detail, symbol}.
    """
    return _statement(symbol, "balance", period, limit)


_OUT_GET_CASH_FLOW = output_model(
    "GetCashFlowOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "currency"),
        echo=_SINGLE_STATEMENT_ECHO,
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_cash_flow(
    symbol: Ticker, period: Period = "quarter", limit: int = 10
) -> _OUT_GET_CASH_FLOW:
    """Cash flow statement. Dates are YYYY-MM-DD, oldest first.

    Args:
        symbol: Symbol, e.g. "AAPL".
        period: quarter or annual.
        limit: Most recent periods per symbol, up to Yahoo's available history.

    Returns:
        dict: {symbol, currency?, period, count, data, units, source}. data is a
        list of {date, operating_cash_flow, capital_expenditure, ...} in reporting currency.
        If truncated, older periods were omitted. Repeat with limit=available_periods.
        On error: {error, detail, symbol}.
    """
    return _statement(symbol, "cash", period, limit)


_OUT_GET_COMPANY_INFO = output_model(
    "GetCompanyInfoOut", market_envelope_schema(OBJECT, frame=("symbol", "currency"))
)


@mcp.tool(annotations=READ_ONLY)
def get_company_info(symbol: Ticker) -> _OUT_GET_COMPANY_INFO:
    """Company profile, sector, valuation and trading statistics.

    Args:
        symbol: Symbol, e.g. "AAPL".

    Returns:
        dict: {symbol, currency?, count, data, units, source}. data is one
        record with short_name, sector, industry, market_cap, trailing_pe,
        forward_pe, dividend_yield, long_business_summary and other Yahoo
        fields. Quote prices use major currency units. Check financial_currency
        for reported figures and units before using additional fields.
        On error: {error, detail, symbol} with error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        info = yf.Ticker(yf_symbol).info
        if not info:
            return make_error(
                "not_found", f"No company info for {symbol}.", symbol=symbol
            )

        cleaned = major_prices(
            {k: v for k, v in clean_value(info).items() if v is not None}
        )
        return make_response(
            cleaned,
            source=SOURCE,
            symbol=symbol,
            currency=cleaned.get("currency"),
            count=1,
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Company info", e, symbol=symbol)


_OUT_GET_EARNINGS_DATES = output_model(
    "GetEarningsDatesOut", market_envelope_schema(RECORDS, frame=("symbol", "timezone"))
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_dates(symbol: Ticker) -> _OUT_GET_EARNINGS_DATES:
    """Earnings announcement dates with EPS estimate vs. actual. Use for the
    earnings schedule and recent surprises.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, timezone, count, data, units, source}. data is a list of
        snake_case records {earnings_date, eps_estimated, eps_actual,
        surprise_fraction} ordered oldest first (future dates included, with null
        eps_actual/surprise_fraction); earnings_date is "YYYY-MM-DDTHH:MM:SS" in
        `timezone`; surprise_fraction is a fraction (0.067 = 6.7%). On error:
        {error, detail, symbol} with error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        dates = yf.Ticker(yf_symbol).earnings_dates
        if dates is None or dates.empty:
            return make_error(
                "not_found", f"No earnings dates for {symbol}.", symbol=symbol
            )
        return make_response(
            serialize_records(dates.sort_index()),
            source=SOURCE,
            symbol=symbol,
            timezone=str(dates.index.tz),
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Earnings dates", e, symbol=symbol)


_OUT_GET_EARNINGS_DATA = output_model(
    "GetEarningsDataOut", market_envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_data(symbol: Ticker) -> _OUT_GET_EARNINGS_DATA:
    """Historical EPS estimate vs. actual per quarter. Use to review earnings
    beats/misses. Same data as get_earnings_history (analysis server).

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, units, source}. data is a list of snake_case
        records {quarter, eps_estimated, eps_actual, eps_difference,
        surprise_fraction, methodology?} in Yahoo's order (oldest first); quarter
        is "YYYY-MM-DD"; surprise_fraction is a fraction (0.067 = 6.7%).
        methodology (gaap or normalized, a non-GAAP basis) is the basis of
        every EPS figure; do not compare across bases. On error:
        {error, detail, symbol} with error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        earnings = yf.Ticker(yf_symbol).earnings_history
        if earnings is None or earnings.empty:
            return make_error(
                "not_found", f"No earnings data for {symbol}.", symbol=symbol
            )
        return make_response(serialize_records(earnings), source=SOURCE, symbol=symbol)
    except Exception as e:  # noqa: BLE001
        return yahoo_error("Earnings data", e, symbol=symbol)


# ---------------------------------------------------------------------------
# Multi-ticker tools
# ---------------------------------------------------------------------------


_OUT_COMPARE_FINANCIALS = output_model(
    "CompareFinancialsOut",
    market_envelope_schema(
        RECORDS_BY_KEY,
        echo={
            "statement_type": STR,
            **_STATEMENT_ECHO,
            "available_periods_by_symbol": described(
                {"type": "object", "additionalProperties": INT},
                "Total periods available for each symbol that lost older periods.",
            ),
            "currencies": described(
                OBJECT, "Reporting currency per symbol, where Yahoo declares one."
            ),
            "successful_tickers": STR_LIST,
            "errors": _ERRORS,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
def compare_financials(
    symbols: Tickers,
    statement_type: Annotated[
        str, Field(json_schema_extra={"enum": ["income", "balance", "cash"]})
    ] = "income",
    period: Period = "quarter",
    limit: int = 10,
) -> _OUT_COMPARE_FINANCIALS:
    """Compare financial statements across symbols. Dates are YYYY-MM-DD, oldest first.

    Args:
        symbols: Symbols, e.g. ["AAPL", "MSFT"].
        statement_type: income, balance or cash.
        period: quarter or annual.
        limit: Most recent periods per symbol, up to Yahoo's available history.

    Returns:
        dict: {statement_type, period, currencies, count, data, units, source,
        successful_tickers, errors?}. data maps symbol to a list of dated
        records like the single-symbol tools. currencies maps each symbol to
        its reporting currency. count totals periods across distinct symbols.
        Check errors for missing symbols. If truncated, available_periods_by_symbol maps only
        symbols missing older periods to their full counts. Retry those symbols
        with limit set to the largest count. On error: {error, detail}.
    """
    period = _period(period)
    if period not in ("annual", "quarter") or limit < 1:
        return make_error(
            "invalid_argument", "Use annual or quarter and a positive limit."
        )
    quarterly = period == "quarter"
    if statement_type == "cashflow":
        statement_type = "cash"
    if statement_type not in ("income", "balance", "cash"):
        return make_error(
            "invalid_argument",
            "statement_type must be one of income, balance, cash.",
            supported=["income", "balance", "cash"],
        )

    data: dict[str, list[dict]] = {}
    currencies: dict[str, str] = {}
    cut: dict[str, int] = {}
    errors: list[dict] = []
    total = 0

    for ticker in unique_tickers(symbols):
        result = _statement(ticker, statement_type, period, limit)
        if "error" in result:
            errors.append(result)
            continue
        symbol = result["symbol"]
        data[symbol] = result["data"]
        total += result["count"]
        if result.get("truncated"):
            cut[symbol] = result["available_periods"]
        if currency := result.get("currency"):
            currencies[symbol] = currency

    result = make_response(
        data,
        source=SOURCE,
        count=total,
        truncated=bool(cut),
        statement_type=statement_type,
        period=period,
        limit=limit,
        quarterly=quarterly,
        currencies=currencies,
        successful_tickers=list(data.keys()),
    )
    if cut:
        result["available_periods_by_symbol"] = cut
    if errors:
        result["errors"] = errors
    return result


_OUT_COMPARE_VALUATIONS = output_model(
    "CompareValuationsOut",
    market_envelope_schema(
        OBJECTS_BY_KEY,
        echo={"successful_tickers": STR_LIST, "errors": _ERRORS},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def compare_valuations(symbols: Tickers) -> _OUT_COMPARE_VALUATIONS:
    """Valuation multiples across several stocks for side-by-side comparison.

    Args:
        symbols: Symbols, e.g. ["AAPL", "MSFT", "GOOGL"].

    Returns:
        dict: {count, data, units, source, successful_tickers, errors?}. data is keyed
        by canonical symbol → metrics: currency, financial_currency,
        trailing_pe, forward_pe, price_to_book,
        price_to_sales_trailing12_months, enterprise_to_ebitda,
        enterprise_to_revenue, peg_ratio, dividend_yield (fraction),
        payout_ratio (fraction), market_cap, enterprise_value, beta,
        fifty_two_week_high/low, fifty_day_average, two_hundred_day_average,
        current_price. price_to_book, price_to_sales_*, enterprise_* are null
        when currency differs from financial_currency. Failed symbols are
        omitted, listed in errors as {error, detail, symbol}.
    """
    valuation_keys = [
        "trailingPE",
        "forwardPE",
        "priceToBook",
        "priceToSalesTrailing12Months",
        "enterpriseToEbitda",
        "enterpriseToRevenue",
        "pegRatio",
        "dividendYield",
        "payoutRatio",
        "marketCap",
        "enterpriseValue",
        "beta",
        "fiftyTwoWeekHigh",
        "fiftyTwoWeekLow",
        "fiftyDayAverage",
        "twoHundredDayAverage",
        "currentPrice",
    ]

    data: dict[str, dict] = {}
    errors: list[dict] = []

    for ticker in unique_tickers(symbols):
        symbol, yf_symbol, _ = boundary(ticker)
        try:
            info = yf.Ticker(yf_symbol).info
            if not info:
                errors.append(
                    make_error("not_found", f"No info for {symbol}.", symbol=symbol)
                )
                continue

            currency = info.get("currency")
            financial_currency = info.get("financialCurrency")
            valuations = {
                "currency": currency,
                "financial_currency": financial_currency,
            }
            mixed = not _same_currency(currency, financial_currency)
            for key in valuation_keys:
                val = info.get(key)
                if val is None or (isinstance(val, float) and val != val):
                    valuations[key] = None
                elif mixed and key in _CROSS_CURRENCY_KEYS:
                    valuations[key] = None
                else:
                    valuations[key] = val

            data[symbol] = major_prices(valuations)
        except Exception as e:  # noqa: BLE001
            errors.append(yahoo_error("Valuation", e, symbol=symbol))

    result = make_response(
        data,
        source=SOURCE,
        count=len(data),
        successful_tickers=list(data.keys()),
    )
    if errors:
        result["errors"] = errors
    return result


_OUT_GET_MULTIPLE_STOCKS_EARNINGS = output_model(
    "GetMultipleStocksEarningsOut",
    market_envelope_schema(
        OBJECTS_BY_KEY,
        echo={"successful_tickers": STR_LIST, "errors": _ERRORS},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_multiple_stocks_earnings(
    symbols: Tickers,
) -> _OUT_GET_MULTIPLE_STOCKS_EARNINGS:
    """Historical earnings (EPS estimate vs. actual) for several stocks at once.

    Args:
        symbols: Symbols, e.g. ["AAPL", "MSFT", "GOOGL"].

    Returns:
        dict: {count, data, units, source, successful_tickers, errors?}. data is keyed
        by canonical symbol → {count, earnings}; each earnings is a list of
        snake_case records {quarter, eps_estimated, eps_actual, eps_difference,
        surprise_fraction, methodology?} in Yahoo's order (oldest first), quarter
        "YYYY-MM-DD", surprise_fraction a fraction (0.067 = 6.7%). methodology
        (gaap or normalized, a non-GAAP basis) is the basis of every EPS
        figure; do not compare across bases. Top-level
        count is total earnings records across symbols. Failed/empty symbols
        are omitted and listed in errors as {error, detail, symbol}.
    """
    data: dict[str, dict] = {}
    errors: list[dict] = []
    total = 0

    for ticker in unique_tickers(symbols):
        symbol, yf_symbol, _ = boundary(ticker)
        try:
            earnings = yf.Ticker(yf_symbol).earnings_history
            if earnings is None or earnings.empty:
                errors.append(
                    make_error(
                        "not_found",
                        f"No earnings data for {symbol}.",
                        symbol=symbol,
                    )
                )
                continue
            records = serialize_records(earnings)
            data[symbol] = {"count": len(records), "earnings": records}
            total += len(records)
        except Exception as e:  # noqa: BLE001
            errors.append(yahoo_error("Earnings", e, symbol=symbol))

    result = make_response(
        data,
        source=SOURCE,
        count=total,
        successful_tickers=list(data.keys()),
    )
    if errors:
        result["errors"] = errors
    return result


if __name__ == "__main__":
    mcp.run(transport="stdio")
