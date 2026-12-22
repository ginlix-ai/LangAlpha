"""YFinance Price MCP Server.

Stock OHLCV history and dividend/split history via yfinance, wrapped in the
standard market-data envelope (see mcp_servers/AGENT_CONTRACT.md).

Tools:
- get_stock_history: OHLCV history for one ticker
- get_multiple_stocks_history: OHLCV history for several tickers
- get_dividends_and_splits: dividend + split history for one ticker
- get_multiple_stocks_dividends: dividend history for several tickers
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

import json
import math
from typing import Annotated, Any, Optional

import pandas as pd
import yfinance as yf
from market_protocol import AssetClass, InstrumentRef, PriceTreatment, to_canonical
from pydantic import Field

from data_client.normalize import series_labels
from mcp_servers._envelope import make_error, make_response, normalize_interval
from mcp_servers._inputs import READ_ONLY, Ticker, Tickers
from mcp_servers._schemas import (
    BOOL,
    ERRORS,
    IN_PROGRESS,
    INT,
    OBJECT,
    OBJECTS_BY_KEY,
    PRICE_TREATMENT,
    RECORDS,
    STR,
    STR_LIST,
    described,
    market_envelope_schema,
    output_model,
)
from mcp_servers._yf_common import (
    boundary,
    format_datetime,
    minor_unit,
    parse_day,
    yahoo_error,
)
from mcp_servers._yf_output import YahooServer

SOURCE = "yfinance"

# Canonical interval → yfinance spelling for the upstream call.
_YF_INTERVAL = {
    "1min": "1m",
    "5min": "5m",
    "15min": "15m",
    "30min": "30m",
    "1hour": "1h",
    "1day": "1d",
    "1week": "1wk",
    "1month": "1mo",
}
# yfinance-native granularities with no canonical equivalent — passed through
# and echoed verbatim. (4hour is canonical but yfinance has no such bar.)
_YF_NATIVE_INTERVALS = frozenset({"2m", "90m", "5d", "3mo"})
_SUPPORTED_INTERVALS = ["1day", "1hour", "5min"] + sorted(
    (set(_YF_INTERVAL) | _YF_NATIVE_INTERVALS) - {"1day", "1hour", "5min"}
)
HistoryInterval = Annotated[
    str, Field(json_schema_extra={"enum": _SUPPORTED_INTERVALS})
]
Duration = Annotated[str, Field(examples=["1y", "5d", "1mo", "ytd", "max"])]

# ---------------------------------------------------------------------------
# Boundary + serialization helpers
# ---------------------------------------------------------------------------


def _ref(ticker: str) -> Optional[InstrumentRef]:
    try:
        return to_canonical(ticker)
    except Exception:  # noqa: BLE001
        return None


def _series_labels(ticker: str, history: list[dict], interval: str) -> dict[str, str]:
    """:func:`series_labels` for *history*. Its history is auto-adjusted for
    dividends, so what yfinance's declaration calls split-adjusted is
    dividend-adjusted here."""
    newest = history[-1]["date"] if history else None
    labels = series_labels(SOURCE, _ref(ticker), interval, newest)
    if labels["price_treatment"] == PriceTreatment.SPLIT_ADJUSTED.value:
        labels["price_treatment"] = PriceTreatment.DIVIDEND_ADJUSTED.value
    return labels


def _index_tz(index: Any) -> Optional[str]:
    """IANA zone name of a tz-aware pandas index, else None."""
    tz = getattr(index, "tz", None)
    return str(tz) if tz is not None else None


def _resolve_interval(
    interval: str,
) -> tuple[Optional[str], Optional[str], Optional[dict]]:
    """Map a caller interval to ``(yfinance_spelling, echo_spelling, error)``.

    ``echo_spelling`` is the canonical vocab when one exists, else the native
    yfinance spelling. On an unsupported interval the first two are None and the
    third is a ready-to-return error envelope.
    """
    raw = (interval or "").strip().lower()
    canon = normalize_interval(raw)
    if canon in _YF_INTERVAL:
        return _YF_INTERVAL[canon], canon, None
    if raw in _YF_NATIVE_INTERVALS:
        return raw, raw, None
    return (
        None,
        None,
        make_error(
            "unsupported_interval",
            f"Interval '{interval}' is not supported by yfinance.",
            supported=_SUPPORTED_INTERVALS,
        ),
    )


def _declared_currency(stock: Any) -> Optional[str]:
    """yfinance's own declared quote currency for the last price fetch.

    Prefers ``history_metadata`` (populated by the same chart response — no
    extra network); falls back to ``info.currency`` only when metadata is
    absent. Returns None when nothing usable is found.
    """
    meta = getattr(stock, "history_metadata", None)
    if isinstance(meta, dict):
        cur = meta.get("currency")
        if isinstance(cur, str) and cur:
            return cur
    try:
        cur = stock.info.get("currency")
    except Exception:  # noqa: BLE001 - an unknown symbol raises KeyError here
        cur = None
    return cur if isinstance(cur, str) and cur else None


def _price_scale(
    stock: Any, ref_currency: Optional[str]
) -> tuple[Optional[str], float, bool]:
    """Return currency, divisor and whether Yahoo confirms the scale.

    A venue gives a currency label but cannot tell us whether Yahoo quoted
    pounds or pence. Keep the label for compatibility when the scale is unknown.
    """
    declared = _declared_currency(stock)
    if minor := minor_unit(declared):
        return minor[0], float(minor[1]), True
    currency = ref_currency or declared
    return currency, 1.0, bool(declared and declared == currency)


_OHLC_COLUMNS = ("Open", "High", "Low", "Close")


def _round_price(value: float) -> float:
    """Six significant digits, never fewer than two decimals.

    Yahoo sends float32-grade values, so the digits past the sixth are noise,
    while a fixed two decimals flattens sub-dollar quotes: an FX day range of
    30 pips and DOGE's 7.4 to 7.6 cent move would both read as one price.
    """
    if value == 0 or not math.isfinite(value):
        return value
    return round(value, max(2, 5 - math.floor(math.log10(abs(value)))))


def _as_paid_dividends(dividends: pd.Series, splits: pd.Series) -> pd.Series:
    """Dividends per share as declared on their date.

    yfinance divides each dividend by every split that came after it (AAPL's
    1987 dividends read 0.0005 against 0.12 paid), so multiplying those splits
    back gives the amount paid. Splits are listed beside these amounts, and
    applying them to adjusted amounts would count each one twice.
    """
    factors = [(idx, float(ratio)) for idx, ratio in splits.items() if ratio > 0]
    paid = []
    for idx, amount in dividends.items():
        later = math.prod(r for split_date, r in factors if split_date > idx)
        paid.append(float(amount) * later)
    return pd.Series(paid, index=dividends.index, dtype="float64")


def _dividend_records(
    dividends: pd.Series, splits: pd.Series, divisor: float
) -> list[dict]:
    return [
        {"date": idx.strftime("%Y-%m-%d"), "amount": _round_price(val / divisor)}
        for idx, val in _as_paid_dividends(dividends, splits).items()
    ]


def _serialize_history(df: pd.DataFrame, price_divisor: float = 1.0) -> list[dict]:
    """OHLCV DataFrame → list of record dicts, ascending (oldest first).

    Date is exchange-local "%Y-%m-%d" for daily+ bars and
    "%Y-%m-%dT%H:%M:%S" for intraday bars (those carrying a time component).
    ``price_divisor`` converts minor-unit quotes to major units (prices and
    dividend amounts only — never volume or split ratios).

    Bars with any NaN OHLC value are dropped: yfinance appends a placeholder
    row for an in-progress or dataless session, and a priceless bar is not a
    real observation (NaN is also not valid JSON). A missing volume on an
    otherwise-priced bar is coerced to 0 rather than dropped.
    """
    if df is None or df.empty:
        return []

    ohlc = [c for c in _OHLC_COLUMNS if c in df.columns]
    if ohlc:
        df = df.dropna(subset=ohlc)
    if df.empty:
        return []

    records = []
    for idx, row in df.iterrows():
        dt_str = format_datetime(idx)
        volume = row["Volume"]
        record = {
            "date": dt_str,
            "open": _round_price(float(row["Open"]) / price_divisor),
            "high": _round_price(float(row["High"]) / price_divisor),
            "low": _round_price(float(row["Low"]) / price_divisor),
            "close": _round_price(float(row["Close"]) / price_divisor),
            "volume": int(volume) if pd.notna(volume) else 0,
        }
        if "Dividends" in df.columns:
            record["dividends"] = _round_price(float(row["Dividends"]) / price_divisor)
        if "Stock Splits" in df.columns:
            record["splits"] = float(row["Stock Splits"])
        records.append(record)

    return records


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------

mcp = YahooServer("YFinancePriceMCP")


def _window(period, start_date, end_date):
    start, end = start_date, end_date
    if start is None and end is None:
        window = {"period": period}
    else:
        try:
            if not start or not end or parse_day(start) >= parse_day(end):
                raise ValueError
        except ValueError:
            return make_error(
                "invalid_argument",
                "Supply YYYY-MM-DD dates with start_date before end_date.",
            )
        window = {"start": start, "end": end}

    return window


def _bounds(window):
    if "start" in window:
        return dict(start_date=window["start"], end_date=window["end"])
    return window


def _read_history(
    ticker: str, yf_interval: str, interval: str, window: dict
) -> tuple[str, dict]:
    """Both history tools use the same exchange-local bars and price scale."""
    symbol, yf_symbol, currency = boundary(ticker)
    try:
        stock = yf.Ticker(yf_symbol)
        df = stock.history(interval=yf_interval, **window)
        currency, divisor, verified = _price_scale(stock, currency)
        bars = _serialize_history(df, divisor)
        ref = _ref(ticker)
        asset = ref.asset_class if ref else None
        price = "currency" if verified else "provider"
        if asset == AssetClass.INDEX:
            price = "index"
        units = dict.fromkeys(("open", "high", "low", "close"), price)
        units.update(
            volume="shares"
            if asset in (AssetClass.EQUITY, AssetClass.FUND)
            else "provider",
            dividends="currency_per_share" if verified else "provider",
            splits="multiple",
        )
        entry = {
            "count": len(bars),
            "data": bars,
            "units": units,
            **_series_labels(ticker, bars, interval),
        }
        if currency:
            entry["currency"] = currency
        if tz := _index_tz(df.index):
            entry["timezone"] = tz
        return symbol, entry
    except Exception as exc:  # noqa: BLE001
        return symbol, yahoo_error("Price history request", exc, symbol=symbol)


_OUT_GET_STOCK_HISTORY = output_model(
    "GetStockHistoryOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "interval", "currency", "timezone"),
        echo={
            "period": STR,
            "start_date": STR,
            "end_date": STR,
            "price_treatment": PRICE_TREATMENT,
            "in_progress": IN_PROGRESS,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_stock_history(
    symbol: Ticker,
    period: Duration = "1y",
    interval: HistoryInterval = "1day",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_STOCK_HISTORY:
    """OHLCV bars for one stock.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".
        period: 1d,5d,1mo,3mo,6mo,1y,2y,5y,10y,ytd,max.
        interval: 1min|5min|15min|30min|1hour|1day|1week|1month (native
            2m|90m|5d|3mo accepted; 4hour unsupported).
        start_date: Inclusive YYYY-MM-DD. Both dates override period.
        end_date: Exclusive YYYY-MM-DD.

    Returns:
        dict: {symbol, interval, period or start_date/end_date, currency?,
        timezone?, count, data, units, source, price_treatment, in_progress?}.
        Bars {date, open, high, low, close, volume, dividends?, splits?} oldest
        first, exchange-local YYYY-MM-DD[THH:MM:SS]. Check units: provider
        means scale unverified even with currency. price_treatment is raw or
        dividend_adjusted. in_progress names the forming bar. On error: {error, detail}.
    """
    yf_interval, echo_interval, err = _resolve_interval(interval)
    if err is not None:
        return {**err, "symbol": boundary(symbol)[0]}
    window = _window(period, start_date, end_date)
    if "error" in window:
        return window
    symbol, entry = _read_history(symbol, yf_interval, echo_interval, window)
    if "error" in entry:
        return entry
    if not entry["count"]:
        return make_error(
            "not_found",
            f"No price history for {symbol} (interval={echo_interval}).",
            symbol=symbol,
        )
    return make_response(
        source=SOURCE, symbol=symbol, interval=echo_interval, **_bounds(window), **entry
    )


# MCP sends the data twice (structured and escaped text). Leave room for
# formatting, metadata and the retry list under the client's 16 MiB ceiling.
_HISTORY_BYTES = 4 * 1024 * 1024


def _newest_that_fit(entry: dict, excess: int) -> dict | None:
    """Drop the shortest prefix that covers the excess, including JSON separators."""
    bars = entry["data"]
    for dropped, bar in enumerate(bars, 1):
        count = len(bars) - dropped
        if not count:
            break
        excess -= len(json.dumps(bar)) + 2
        if excess <= len(str(len(bars))) - len(str(count)):
            return {**entry, "count": count, "data": bars[dropped:]}
    return None


def _batch_units(data: dict, prefix: str = "") -> dict:
    units = {"count": "count"}
    for series in data.values():
        for key, unit in series["units"].items():
            path = prefix + key
            if units.setdefault(path, unit) != unit:
                units[path] = "per_row"
    return units


def _history_batch(
    tickers: list[str], yf_interval: str, interval: str, window: dict
) -> dict:
    # Keep the first request spelling for each canonical key, including on retries.
    unique = {}
    for ticker in tickers:
        unique.setdefault(boundary(ticker)[0], ticker)
    tickers = list(unique.values())
    data, errors, cut = {}, [], {}
    budget = _HISTORY_BYTES
    for i, ticker in enumerate(tickers):
        symbol, entry = _read_history(ticker, yf_interval, interval, window)
        failed = "error" in entry
        # json.dumps escapes non-ASCII, so its length is the encoded byte count.
        size = len(json.dumps(entry if failed else {symbol: entry}))
        if size > budget:
            cut = {
                "remaining_tickers": tickers[i:],
                "hint": "Retry remaining_tickers with the same interval and dates or period.",
            }
            if (
                not data
                and not failed
                and (partial := _newest_that_fit(entry, size - budget))
            ):
                data[symbol] = partial
                cut = {
                    "remaining_tickers": tickers[i + 1 :],
                    "partial_symbol": symbol,
                    "earliest_returned": partial["data"][0]["date"],
                    "hint": (
                        f"Fetch older {ticker} bars in shorter start_date/end_date ranges. "
                        "Retry remaining_tickers separately with the original arguments."
                    ),
                }
            break
        budget -= size
        if failed:
            errors.append(entry)
        else:
            data[symbol] = entry

    result = make_response(
        data,
        source=SOURCE,
        interval=interval,
        count=sum(v["count"] for v in data.values()),
        truncated=bool(cut),
        **_bounds(window),
        **cut,
    )
    if "start" in window:
        result.update(window)  # Existing scripts page by start/end.
    result["units"] = _batch_units(data, prefix="data.")
    if errors:
        result["errors"] = errors
    return result


_OUT_GET_MULTIPLE_STOCKS_HISTORY = output_model(
    "GetMultipleStocksHistoryOut",
    market_envelope_schema(
        OBJECTS_BY_KEY,
        frame=("interval",),
        echo={
            "period": STR,
            "start_date": STR,
            "end_date": STR,
            "start": STR,
            "end": STR,
            "errors": ERRORS,
            "truncated": described(BOOL, "True when the reply size cut the batch."),
            "remaining_tickers": described(STR_LIST, "Input tickers still to fetch."),
            "partial_symbol": described(
                STR, "Canonical key of the series with older bars omitted."
            ),
            "earliest_returned": described(
                STR, "First exchange-local timestamp kept for partial_symbol."
            ),
            "hint": STR,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_multiple_stocks_history(
    symbols: Tickers,
    period: Duration = "1y",
    interval: HistoryInterval = "1day",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_MULTIPLE_STOCKS_HISTORY:
    """OHLCV history for several stocks.

    Args:
        symbols: Symbols, e.g. ["AAPL", "MSFT", "0700.HK"].
        period: 1d,5d,1mo,3mo,6mo,1y,2y,5y,10y,ytd,max.
        interval: 1min|5min|15min|30min|1hour|1day|1week|1month or 2m|90m|5d|3mo.
        start_date: Inclusive YYYY-MM-DD. Both dates override period.
        end_date: Exclusive YYYY-MM-DD.

    Returns:
        dict: {interval, count, data, units, source, period or start_date/end_date}.
        Each symbol maps to {count, units, currency?, timezone?, price_treatment,
        in_progress?, data}. Bars {date, open, high, low, close, volume, dividends?,
        splits?} oldest first, exchange-local YYYY-MM-DD[THH:MM:SS].
        Per symbol, provider in units means scale unverified.
        If truncated, retry remaining_tickers. partial_symbol keeps bars
        from earliest_returned. See hint. errors lists {symbol, error, detail}.
        Invalid interval: {error, detail, supported}.
    """
    yf_interval, echo_interval, err = _resolve_interval(interval)
    if err is not None:
        return err

    window = _window(period, start_date, end_date)
    if "error" in window:
        return window

    # Even a retry list must fit if the first series fills the budget.
    if len(json.dumps([symbols, window])) > 256 * 1024:
        return make_error("invalid_argument", "Split symbols into smaller batches.")
    return _history_batch(symbols, yf_interval, echo_interval, window)


_OUT_GET_DIVIDENDS_AND_SPLITS = output_model(
    "GetDividendsAndSplitsOut",
    market_envelope_schema(
        OBJECT,
        frame=("symbol", "currency", "timezone"),
        echo={"dividend_count": INT, "split_count": INT},
    ),
)


@mcp.tool(annotations=READ_ONLY)
def get_dividends_and_splits(symbol: Ticker) -> _OUT_GET_DIVIDENDS_AND_SPLITS:
    """Full dividend and stock-split history for one ticker.

    Args:
        symbol: Symbol — US "AAPL", HK "0700.HK", A-share "600519.SH".

    Returns:
        dict: {symbol, currency?, timezone?, count, data, units, source,
        dividend_count, split_count}. data is
        {dividends: [{date, amount}], splits: [{date, ratio}]}, each ascending
        (oldest first); date is exchange-local "YYYY-MM-DD"; amount is per
        share as paid, before later splits. Check units: currency_per_share
        uses major units, provider means scale unverified. ratio is the split
        factor (4.0 = 4-for-1); count is dividends + splits. On error:
        {error, detail, symbol} — not_found | upstream_error.
    """
    symbol, yf_symbol, currency = boundary(symbol)
    try:
        stock = yf.Ticker(yf_symbol)
        dividends_series = stock.dividends
        if dividends_series is None:
            return make_error(
                "not_found", f"No dividend data for {symbol}.", symbol=symbol
            )
        splits_series = stock.splits
        resp_currency, divisor, verified = _price_scale(stock, currency)

        dividends = _dividend_records(dividends_series, splits_series, divisor)
        splits = [
            {"date": idx.strftime("%Y-%m-%d"), "ratio": float(val)}
            for idx, val in splits_series.items()
        ]

        tz = _index_tz(dividends_series.index) or _index_tz(splits_series.index)
        return make_response(
            {"dividends": dividends, "splits": splits},
            source=SOURCE,
            symbol=symbol,
            currency=resp_currency,
            timezone=tz,
            units={
                "dividends.amount": "currency_per_share" if verified else "provider",
                "splits.ratio": "multiple",
            },
            dividend_count=len(dividends),
            split_count=len(splits),
        )
    except Exception as e:  # noqa: BLE001
        return yahoo_error(
            "Dividend/split request",
            e,
            symbol=symbol,
        )


_OUT_GET_MULTIPLE_STOCKS_DIVIDENDS = output_model(
    "GetMultipleStocksDividendsOut",
    market_envelope_schema(OBJECTS_BY_KEY, echo={"errors": ERRORS}),
)


@mcp.tool(annotations=READ_ONLY)
def get_multiple_stocks_dividends(
    symbols: Tickers,
) -> _OUT_GET_MULTIPLE_STOCKS_DIVIDENDS:
    """Dividend history for several stocks in one call. Use to compare payout
    histories across tickers.

    Args:
        symbols: Symbols, e.g. ["AAPL", "MSFT", "JNJ"].

    Returns:
        dict: {count, data, units, source, errors?}. data is keyed by canonical symbol
        → {count, currency?, units, dividends}; each dividends is a list of
        {date, amount} ascending (oldest first), date exchange-local
        "YYYY-MM-DD", amount per share as paid, before later splits. Check
        each symbol's units: currency_per_share uses major units, provider
        means scale unverified. count is the total dividends across
        symbols. Failed symbols are omitted from data and listed in errors as
        {error, detail, symbol}.
    """
    per_ticker: dict[str, Any] = {}
    errors: list[dict] = []
    total = 0

    for t in symbols:
        symbol, yf_symbol, currency = boundary(t)
        try:
            stock = yf.Ticker(yf_symbol)
            if stock.dividends is None:
                errors.append(
                    make_error(
                        "not_found", f"No dividend data for {symbol}.", symbol=symbol
                    )
                )
                continue
            resp_currency, divisor, verified = _price_scale(stock, currency)
            dividends = _dividend_records(stock.dividends, stock.splits, divisor)
            entry = {
                "count": len(dividends),
                "dividends": dividends,
                "units": {
                    "dividends.amount": "currency_per_share" if verified else "provider"
                },
            }
            if resp_currency:
                entry["currency"] = resp_currency
            per_ticker[symbol] = entry
            total += len(dividends)
        except Exception as e:  # noqa: BLE001
            errors.append(
                yahoo_error(
                    "Dividend request",
                    e,
                    symbol=symbol,
                )
            )

    result = make_response(
        per_ticker, source=SOURCE, count=total, units=_batch_units(per_ticker)
    )
    if errors:
        result["errors"] = errors
    return result


if __name__ == "__main__":
    mcp.run(transport="stdio")
