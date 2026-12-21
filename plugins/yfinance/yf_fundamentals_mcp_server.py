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

from mcp_servers._market import MarketDataServer

import json

import pandas as pd
import yfinance as yf

from mcp_servers._envelope import make_error, make_response
from mcp_servers._inputs import READ_ONLY, Ticker, Tickers
from mcp_servers._schemas import (
    BOOL,
    ERRORS,
    OBJECT,
    OBJECTS_BY_KEY,
    RECORDS,
    STR,
    STR_LIST,
    described,
    envelope_schema,
    output_model,
)
from mcp_servers._yf_common import (
    boundary,
    format_datetime,
    income_statement,
    minor_unit,
    safe_detail,
    serialize_records,
)

SOURCE = "yfinance"

# Wording drift from the shared ``ERRORS`` descriptor, pinned here so the
# published bytes stay stable; unify the two the next time schemas may move.
_ERRORS = described(ERRORS, "Error envelopes for symbols omitted from data.")


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def _serialize_dataframe(df: pd.DataFrame) -> dict:
    """Statement DataFrame → {metric: {date: value}}; date keys newest first."""
    if df is None or df.empty:
        return {}
    df = df.copy()
    if isinstance(df.index, pd.DatetimeIndex):
        df.index = df.index.strftime("%Y-%m-%d")
    if isinstance(df.columns, pd.DatetimeIndex):
        df.columns = df.columns.strftime("%Y-%m-%d")
    return json.loads(df.to_json(orient="index"))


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

mcp = MarketDataServer("YFinanceFundamentalsMCP")


# ---------------------------------------------------------------------------
# Single-ticker tools
# ---------------------------------------------------------------------------


_OUT_GET_INCOME_STATEMENT = output_model(
    "GetIncomeStatementOut",
    envelope_schema(
        OBJECTS_BY_KEY,
        frame=("symbol", "currency"),
        echo={"quarterly": BOOL},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_income_statement(
    symbol: Ticker, quarterly: bool = True
) -> _OUT_GET_INCOME_STATEMENT:
    """Income statement (revenue, expenses, margins, net income). Use for
    profitability and top-line trends.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".
        quarterly: Quarterly if True, else annual.

    Returns:
        dict: {symbol, currency?, quarterly, count, data, source}. data is
        Yahoo-native {metric: {date: value}}, metric names Yahoo-native
        (e.g. "Total Revenue", "Net Income"); date keys "YYYY-MM-DD" newest
        first; values in `currency`, the reporting currency (may differ from
        the trading one), null where missing. count is the number of metrics.
        On error: {error, detail, symbol} with error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        df = income_statement(stock, quarterly)
        if df is None or df.empty:
            return make_error(
                "not_found", f"No income statement for {symbol}.", symbol=symbol
            )
        data = _serialize_dataframe(df)
        return make_response(
            data,
            source=SOURCE,
            symbol=symbol,
            count=len(data),
            quarterly=quarterly,
            currency=_financial_currency(stock),
        )
    except Exception as e:  # noqa: BLE001
        return make_error(
            "upstream_error", safe_detail("Income statement", e), symbol=symbol
        )


_OUT_GET_BALANCE_SHEET = output_model(
    "GetBalanceSheetOut",
    envelope_schema(
        OBJECTS_BY_KEY,
        frame=("symbol", "currency"),
        echo={"quarterly": BOOL},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_balance_sheet(symbol: Ticker, quarterly: bool = True) -> _OUT_GET_BALANCE_SHEET:
    """Balance sheet (assets, liabilities, equity). Use for leverage, liquidity,
    and capital-structure analysis.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".
        quarterly: Quarterly if True, else annual.

    Returns:
        dict: {symbol, currency?, quarterly, count, data, source}. data is
        Yahoo-native {metric: {date: value}}, metric names Yahoo-native
        (e.g. "Total Assets", "Total Debt"); date keys "YYYY-MM-DD" newest
        first; values in `currency`, the reporting currency (may differ from
        the trading one), null where missing. count is the number of metrics.
        On error: {error, detail, symbol} with error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        df = stock.quarterly_balance_sheet if quarterly else stock.balance_sheet
        if df is None or df.empty:
            return make_error(
                "not_found", f"No balance sheet for {symbol}.", symbol=symbol
            )
        data = _serialize_dataframe(df)
        return make_response(
            data,
            source=SOURCE,
            symbol=symbol,
            count=len(data),
            quarterly=quarterly,
            currency=_financial_currency(stock),
        )
    except Exception as e:  # noqa: BLE001
        return make_error(
            "upstream_error", safe_detail("Balance sheet", e), symbol=symbol
        )


_OUT_GET_CASH_FLOW = output_model(
    "GetCashFlowOut",
    envelope_schema(
        OBJECTS_BY_KEY,
        frame=("symbol", "currency"),
        echo={"quarterly": BOOL},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_cash_flow(symbol: Ticker, quarterly: bool = True) -> _OUT_GET_CASH_FLOW:
    """Cash flow statement (operating, investing, financing). Use for cash
    generation and capex analysis.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".
        quarterly: Quarterly if True, else annual.

    Returns:
        dict: {symbol, currency?, quarterly, count, data, source}. data is
        Yahoo-native {metric: {date: value}}, metric names Yahoo-native
        (e.g. "Operating Cash Flow", "Capital Expenditure"); date keys
        "YYYY-MM-DD" newest first; values in `currency`, the reporting
        currency (may differ from the trading one), null where missing. count
        is the number of metrics. On error: {error, detail, symbol} with
        error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        df = stock.quarterly_cashflow if quarterly else stock.cashflow
        if df is None or df.empty:
            return make_error(
                "not_found", f"No cash flow statement for {symbol}.", symbol=symbol
            )
        data = _serialize_dataframe(df)
        return make_response(
            data,
            source=SOURCE,
            symbol=symbol,
            count=len(data),
            quarterly=quarterly,
            currency=_financial_currency(stock),
        )
    except Exception as e:  # noqa: BLE001
        return make_error(
            "upstream_error", safe_detail("Cash flow", e), symbol=symbol
        )


_OUT_GET_COMPANY_INFO = output_model(
    "GetCompanyInfoOut", envelope_schema(OBJECT, frame=("symbol", "currency"))
)


@mcp.tool(annotations=READ_ONLY)
def get_company_info(symbol: Ticker) -> _OUT_GET_COMPANY_INFO:
    """Company profile and key statistics. Use for sector/industry, market cap,
    valuation ratios, and business summary.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, currency?, count, data, source}. data is one Yahoo-native
        record — a flat dict of Yahoo `info` fields (e.g. shortName, sector,
        industry, marketCap, trailingPE, forwardPE, dividendYield,
        longBusinessSummary); field names are Yahoo-native, price-scale fields
        are unconverted, and None values are dropped. currency is Yahoo's
        declared trading currency (a minor-unit label like GBp on some venues),
        omitted when Yahoo declares none; count is 1. On error:
        {error, detail, symbol} with error not_found|upstream_error.
    """
    symbol, yf_symbol, _ = boundary(symbol)
    try:
        info = yf.Ticker(yf_symbol).info
        if not info:
            return make_error(
                "not_found", f"No company info for {symbol}.", symbol=symbol
            )

        cleaned = {}
        for key, value in info.items():
            if value is None:
                continue
            if isinstance(value, float) and value != value:  # NaN
                continue
            if hasattr(value, "isoformat"):
                cleaned[key] = format_datetime(value)
            else:
                cleaned[key] = value

        return make_response(
            cleaned,
            source=SOURCE,
            symbol=symbol,
            currency=info.get("currency"),
            count=1,
        )
    except Exception as e:  # noqa: BLE001
        return make_error(
            "upstream_error", safe_detail("Company info", e), symbol=symbol
        )


_OUT_GET_EARNINGS_DATES = output_model(
    "GetEarningsDatesOut", envelope_schema(RECORDS, frame=("symbol", "timezone"))
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_dates(symbol: Ticker) -> _OUT_GET_EARNINGS_DATES:
    """Earnings announcement dates with EPS estimate vs. actual. Use for the
    earnings schedule and recent surprises.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, timezone, count, data, source}. data is a list of
        Yahoo-native records {earnings_date, eps_estimate, reported_eps,
        surprise_pct} ordered newest first (future dates included, with null
        reported_eps/surprise_pct); earnings_date is "YYYY-MM-DD HH:MM:SS" in
        `timezone`; surprise_pct is in percent (6.7 = 6.7%). On error:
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
            serialize_records(dates),
            source=SOURCE,
            symbol=symbol,
            timezone=str(dates.index.tz),
        )
    except Exception as e:  # noqa: BLE001
        return make_error(
            "upstream_error", safe_detail("Earnings dates", e), symbol=symbol
        )


_OUT_GET_EARNINGS_DATA = output_model(
    "GetEarningsDataOut", envelope_schema(RECORDS, frame=("symbol",))
)


@mcp.tool(annotations=READ_ONLY)
def get_earnings_data(symbol: Ticker) -> _OUT_GET_EARNINGS_DATA:
    """Historical EPS estimate vs. actual per quarter. Use to review earnings
    beats/misses. Same data as get_earnings_history (analysis server).

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, count, data, source}. data is a list of Yahoo-native
        records {quarter, epsestimate, epsactual, epsdifference,
        surprisepercent, methodology?} in Yahoo's order (oldest first); quarter
        is "YYYY-MM-DD"; surprisepercent is a fraction (0.067 = 6.7%).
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
        return make_response(
            serialize_records(earnings), source=SOURCE, symbol=symbol
        )
    except Exception as e:  # noqa: BLE001
        return make_error(
            "upstream_error", safe_detail("Earnings data", e), symbol=symbol
        )


# ---------------------------------------------------------------------------
# Multi-ticker tools
# ---------------------------------------------------------------------------


_OUT_COMPARE_FINANCIALS = output_model(
    "CompareFinancialsOut",
    envelope_schema(
        OBJECTS_BY_KEY,
        echo={
            "statement_type": STR,
            "quarterly": BOOL,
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
    statement_type: str = "income",
    quarterly: bool = True,
) -> _OUT_COMPARE_FINANCIALS:
    """Financial statements for several companies for side-by-side comparison.

    Args:
        symbols: Symbols, e.g. ["AAPL", "MSFT", "GOOGL"].
        statement_type: "income", "balance", or "cashflow".
        quarterly: Quarterly if True, else annual.

    Returns:
        dict: {statement_type, quarterly, currencies, count, data, source,
        successful_tickers, errors?}. data is keyed by canonical symbol →
        Yahoo-native {metric: {date: value}} (date keys "YYYY-MM-DD" newest
        first, Yahoo-native metric names, null where missing); currencies maps
        each symbol to its values' currency; count is total metrics across
        symbols. Failed/empty symbols are omitted and listed in errors as
        {error, detail, symbol}. On a bad statement_type:
        {error: invalid_argument, detail, supported}.
    """
    if statement_type not in ("income", "balance", "cashflow"):
        return make_error(
            "invalid_argument",
            "statement_type must be one of income, balance, cashflow.",
            supported=["income", "balance", "cashflow"],
        )

    data: dict[str, dict] = {}
    currencies: dict[str, str] = {}
    errors: list[dict] = []
    total = 0

    for ticker in symbols:
        symbol, yf_symbol, _ = boundary(ticker)
        try:
            stock = yf.Ticker(yf_symbol)
            if statement_type == "income":
                df = income_statement(stock, quarterly)
            elif statement_type == "balance":
                df = stock.quarterly_balance_sheet if quarterly else stock.balance_sheet
            else:
                df = stock.quarterly_cashflow if quarterly else stock.cashflow

            if df is None or df.empty:
                errors.append(
                    make_error(
                        "not_found",
                        f"No {statement_type} statement for {symbol}.",
                        symbol=symbol,
                    )
                )
                continue

            serialized = _serialize_dataframe(df)
            data[symbol] = serialized
            total += len(serialized)
            currency = _financial_currency(stock)
            if currency:
                currencies[symbol] = currency
        except Exception as e:  # noqa: BLE001
            errors.append(
                make_error(
                    "upstream_error",
                    safe_detail("Financial statement", e),
                    symbol=symbol,
                )
            )

    result = make_response(
        data,
        source=SOURCE,
        count=total,
        statement_type=statement_type,
        quarterly=quarterly,
        currencies=currencies,
        successful_tickers=list(data.keys()),
    )
    if errors:
        result["errors"] = errors
    return result


_OUT_COMPARE_VALUATIONS = output_model(
    "CompareValuationsOut",
    envelope_schema(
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
        dict: {count, data, source, successful_tickers, errors?}. data is keyed
        by canonical symbol → metrics: currency, financial_currency,
        trailing_p_e, forward_p_e, price_to_book,
        price_to_sales_trailing12_months, enterprise_to_ebitda,
        enterprise_to_revenue, peg_ratio, dividend_yield (percent),
        payout_ratio (fraction), market_cap, enterprise_value, beta,
        fifty_two_week_high/low, fifty_day_average, two_hundred_day_average,
        current_price. price_to_book, price_to_sales_*, enterprise_* are null
        when currency differs from financial_currency. Failed symbols are
        omitted, listed in errors as {error, detail, symbol}.
    """
    valuation_keys = [
        "trailingPE", "forwardPE", "priceToBook", "priceToSalesTrailing12Months",
        "enterpriseToEbitda", "enterpriseToRevenue", "pegRatio",
        "dividendYield", "payoutRatio", "marketCap", "enterpriseValue",
        "beta", "fiftyTwoWeekHigh", "fiftyTwoWeekLow", "fiftyDayAverage",
        "twoHundredDayAverage", "currentPrice",
    ]

    data: dict[str, dict] = {}
    errors: list[dict] = []

    for ticker in symbols:
        symbol, yf_symbol, _ = boundary(ticker)
        try:
            info = yf.Ticker(yf_symbol).info
            if not info:
                errors.append(
                    make_error(
                        "not_found", f"No info for {symbol}.", symbol=symbol
                    )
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
                snake_key = "".join(
                    ["_" + c.lower() if c.isupper() else c for c in key]
                ).lstrip("_")
                if val is None or (isinstance(val, float) and val != val):
                    valuations[snake_key] = None
                elif mixed and key in _CROSS_CURRENCY_KEYS:
                    valuations[snake_key] = None
                else:
                    valuations[snake_key] = val

            data[symbol] = valuations
        except Exception as e:  # noqa: BLE001
            errors.append(
                make_error(
                    "upstream_error", safe_detail("Valuation", e), symbol=symbol
                )
            )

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
    envelope_schema(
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
        dict: {count, data, source, successful_tickers, errors?}. data is keyed
        by canonical symbol → {count, earnings}; each earnings is a list of
        Yahoo-native records {quarter, epsestimate, epsactual, epsdifference,
        surprisepercent, methodology?} in Yahoo's order (oldest first), quarter
        "YYYY-MM-DD", surprisepercent a fraction (0.067 = 6.7%). methodology
        (gaap or normalized, a non-GAAP basis) is the basis of every EPS
        figure; do not compare across bases. Top-level
        count is total earnings records across symbols. Failed/empty symbols
        are omitted and listed in errors as {error, detail, symbol}.
    """
    data: dict[str, dict] = {}
    errors: list[dict] = []
    total = 0

    for ticker in symbols:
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
            errors.append(
                make_error(
                    "upstream_error", safe_detail("Earnings", e), symbol=symbol
                )
            )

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
