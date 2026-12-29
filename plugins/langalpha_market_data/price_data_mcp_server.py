#!/usr/bin/env python3
"""Price Data MCP Server.

Provides normalized OHLCV time series data and short sale analytics via MCP.

Design goals:
- Small, stable tool surface (high PTC value)
- Standard agent-facing envelope (see mcp_servers/AGENT_CONTRACT.md)
- Can run in sandbox (stdio) for OSS/dev
- Can be deployed externally (http/sse) for production

Tools:
- get_stock_data: stock OHLCV
- get_asset_data: stock/commodity/crypto/forex OHLCV
- get_short_data: short interest (bi-monthly) and short volume (daily)

Symbols are resolved at the boundary through market_protocol (canonical
identity, currency, timezone); prices are returned in major currency units
(GBX/pence venues converted to pounds).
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

import asyncio
import logging
import os
import re
from collections.abc import Callable
from datetime import datetime, timedelta, timezone as _tz
from typing import Annotated, Any, Literal, NamedTuple, Optional

import httpx
from pydantic import Field

from data_client.fmp import close_fmp_client, get_fmp_client
from data_client.lifespan import closing_lifespan
from data_client.langalpha_data import (
    DAILY_INTERVALS,
    close_langalpha_data_mcp_client,
    get_langalpha_data_mcp_client,
)
from data_client.base import IntervalNotSupported
from data_client.market_data_provider import market_matches, symbol_market
from data_client.normalize import (
    StatedLineage,
    listing_currency,
    minor_unit_places,
    normalize_bars,
    populated,
    publisher_of,
    scale_price,
    series_labels,
)
from data_client.langalpha_data.bars_source import NAME as BARS_SOURCE_NAME
from data_client.langalpha_data.bars_source import LangAlphaDataBarsSource
from data_client.langalpha_data.cn_source import LangAlphaDataCnSource
from data_client.langalpha_data.directory import NameDirectory
from market_protocol import (
    InstrumentRef,
    index_families,
    is_family_index,
    market_of,
    to_canonical,
    to_legacy_api,
    to_request_spelling,
    venue_markets,
)
from market_protocol.enums import AssetClass
from market_protocol.symbology import FUTURES_MIC

try:
    from _envelope import (
        STOCK_INTERVALS,
        cooldown_fields,
        error_from_exception,
        error_from_upstream,
        make_error,
        make_response,
        chronological,
        limit_error,
        resolve_interval,
    )
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers._envelope import (
        STOCK_INTERVALS,
        cooldown_fields,
        error_from_exception,
        error_from_upstream,
        make_error,
        make_response,
        chronological,
        limit_error,
        resolve_interval,
    )

from mcp_servers._asset_class import COMMODITIES, AssetClassError, pair_class, price_places, symbol_in_class
from mcp_servers._dates import (
    NEW_YORK,
    Bounds,
    DATE_BOUNDS,
    DateBoundError,
    calendar_days,
    daily_days,
    intraday_window,
    whole_daily_days,
)
from mcp_servers._inputs import READ_ONLY, StockInterval, Ticker
from data_client.market_units import bar_output
from mcp_servers._market import NormalizedMarketServer
from mcp_servers._schemas import (
    BAR_LABELS,
    FALLBACK_FROM,
    INCOMPLETE,
    OBJECT,
    RECORDS,
    STR,
    TRUNCATED,
    described,
    market_envelope_schema,
    record_sections,
    output_model,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Clients
# ---------------------------------------------------------------------------


_langalpha_data = get_langalpha_data_mcp_client()

# FMP commodity/crypto/forex intraday coverage is narrower than stocks.
_ASSET_TYPES = ["stock", "commodity", "crypto", "forex"]
_ASSET_INTERVALS = ("1min", "5min", "1hour", "1day")
AssetInterval = Annotated[
    str,
    Field(json_schema_extra={
        "enum": list(STOCK_INTERVALS),
        "x-enum-by": {
            "asset_class": {k: list(_ASSET_INTERVALS) for k in _ASSET_TYPES if k != "stock"}
        },
    }),
]

#: Calendar days of daily bars an undated CN request gets. The CN source would
#: fill two years, the window its live cache entry covers; an agent's undated
#: question is about the recent tape, and FMP's own undated window keeps the
#: other listings about as short.
_CN_DEFAULT_DAILY_DAYS = 90

#: Family indexes the US tier serves: the known families homed on a US venue.
_US_INDEX_FAMILIES = frozenset(
    ref.index_family for ref in index_families() if market_of(ref) == "us"
)


_lifespan = closing_lifespan(close_langalpha_data_mcp_client, close_fmp_client)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


_Resolved = tuple[str, str, Optional[str], Optional[str], Optional[InstrumentRef]]


def _resolve(symbol: str, asset_class: Optional[AssetClass] = None) -> _Resolved:
    """Resolve a caller symbol via the protocol registry.

    Returns ``(display, legacy, currency, timezone, ref)``: the spelling the
    tool answers with, the legacy provider spelling, ISO-4217 price currency,
    IANA timezone, and the ref itself. Falls back to the raw symbol with unknown
    currency/tz and no ref. A family index answers as ``^GSPC``, never its
    family name: a bare ``SPX`` sent back would read as a stock listing.
    """
    try:
        ref = to_canonical(symbol, asset_class=asset_class)
        return to_request_spelling(ref), to_legacy_api(ref), listing_currency(ref), ref.tz, ref
    except Exception:  # noqa: BLE001
        return symbol, symbol, None, None, None


def _display_rows(
    rows: list[dict], symbol: str, *, intraday: bool, places: int = 0
) -> list[dict]:
    """Raw provider rows → ascending ``{date, open, high, low, close, volume}``.

    Timestamps are localized to *symbol*'s exchange timezone; price fields are
    shifted to major units (``places`` = 2 for GBX/pence venues). Volume is a
    share count and never scaled.
    """
    normalized = normalize_bars(rows, symbol, intraday=intraday)  # descending
    normalized.reverse()  # ascending, oldest-first (contract)
    if places:
        for row in normalized:
            for field in ("open", "high", "low", "close"):
                row[field] = scale_price(row[field], places)
    return normalized


def _series_labels(
    env: dict, ref: Optional[InstrumentRef], interval: str,
    stated: Optional[StatedLineage] = None,
) -> dict:
    """:func:`series_labels` for an ascending envelope, by what its series
    *stated* else by what its source declares."""
    newest = env["data"][-1]["date"] if env["data"] else None
    return series_labels(env["source"], ref, interval, newest, stated)


def _labelled(env: dict, ref: Optional[InstrumentRef], stated: Optional[StatedLineage] = None) -> dict:
    """*env* with its series labels."""
    return {**env, **_series_labels(env, ref, env["interval"], stated)}


_names = NameDirectory(_langalpha_data.get_instruments_v2, deadline=2.0)
_cn = LangAlphaDataCnSource(_langalpha_data)

#: Markets the protocol bars leg never takes, which another path here reads
#: (the US tier; CN daily, and CN intraday on the usual order). The one
#: place they are left out: the finance pack forwards the chain's markets
#: as they are.
_NOT_BARS_MARKETS = frozenset({"us", "cn"})


def _bars_markets(value: Optional[str], name: str = "LANGALPHA_DATA_BARS_*_MARKETS") -> frozenset[str]:
    """Market codes from a comma-separated list; none from an unset value,
    which the plugin's ``${VAR}`` leaves unexpanded. ``all`` and ``non-us``
    read as the venue markets they cover, the markets another path here
    reads are left out, and a token no listing routes to is refused."""
    if not value or value.startswith("${"):
        return frozenset()
    tokens = {t for t in re.split(r"[,\s]+", value.strip().lower()) if t}
    venues = venue_markets()
    groups = {t for t in tokens if t in {"all", "non-us"}}
    refused = tokens - groups - venues
    if refused:
        logger.warning("%s: ignoring %s, which name no venue market", name, ", ".join(sorted(refused)))
    markets = {m for m in venues if m in tokens or market_matches(groups, m)}
    return frozenset(markets - _NOT_BARS_MARKETS)


_DailyBounds = Callable[[Optional[str], Optional[str], Bounds], tuple[Optional[str], Optional[str]]]


class _Leg(NamedTuple):
    """A LangAlpha Data protocol source read ahead of the usual order, which
    answers when it has no rows or fails."""

    #: Its chain name: credited when its series names no publisher, and
    #: named in ``fallback_from`` and in an error.
    name: str
    source: LangAlphaDataBarsSource
    #: Whether it reads a listing ``(resolved, intraday)``. It reads one by
    #: the market the backend's chain reads its spelling as, so both send a
    #: listing to the same source (a family index, spelled bare, is the US
    #: chain's there too).
    takes: Callable[[_Resolved, bool], bool]
    #: A daily read's ``(start, end)`` from the caller's bounds, refusing bad
    #: ones before the source is asked so they never read as its failure.
    daily_bounds: _DailyBounds
    #: How its log lines name it.
    label: str


def _cn_daily_bounds(
    start_date: Optional[str], end_date: Optional[str], names: Bounds,
) -> tuple[Optional[str], Optional[str]]:
    """The caller's window, else one running back from the end it gave (or today)."""
    daily_days(start_date, end_date, names)
    if start_date:
        return start_date, end_date
    try:
        end = datetime.strptime((end_date or "")[:10], "%Y-%m-%d")
    except ValueError:
        end = datetime.now(_tz.utc)
    return (end - timedelta(days=_CN_DEFAULT_DAILY_DAYS)).strftime("%Y-%m-%d"), end_date


def _legs(
    bars: Optional[LangAlphaDataBarsSource],
    daily_markets: frozenset[str],
    intraday_markets: frozenset[str],
) -> tuple[_Leg, ...]:
    """The protocol bars source for the markets it is given daily and
    intraday, then CN A-share daily bars (the CN minute history is short, so
    CN intraday stays on the usual order)."""
    legs = []
    if bars is not None:
        legs.append(_Leg(
            BARS_SOURCE_NAME, bars,
            lambda r, intraday: r[4] is not None
            and symbol_market(r[1]) in (intraday_markets if intraday else daily_markets),
            whole_daily_days, "Protocol bars",
        ))
    legs.append(_Leg(
        "tushare", _cn,
        lambda r, intraday: not intraday and symbol_market(r[1]) == "cn",
        _cn_daily_bounds, "LangAlpha Data CN daily",
    ))
    return tuple(legs)


def _configured_legs() -> tuple[_Leg, ...]:
    """The legs for the markets the deployment's chain reads from the protocol
    bars source first, which the finance pack sets from that chain per
    capability; unset, every read takes its usual path."""
    daily, intraday = (
        _bars_markets(os.environ.get(name), name)
        for name in ("LANGALPHA_DATA_BARS_DAILY_MARKETS", "LANGALPHA_DATA_BARS_INTRADAY_MARKETS")
    )
    bars = LangAlphaDataBarsSource(_langalpha_data, markets=daily | intraday) if daily | intraday else None
    return _legs(bars, daily, intraday)


_LEGS = _configured_legs()


def _http_miss(exc: httpx.HTTPError) -> str:
    """The error class, and the status when there was one; never the URL."""
    if isinstance(exc, httpx.HTTPStatusError):
        return f"{type(exc).__name__} {exc.response.status_code}"
    return type(exc).__name__


async def _fetch_stock_series(
    symbol: str,
    interval: str,
    start_date: Optional[str],
    end_date: Optional[str],
) -> tuple[Optional[dict], Optional[dict]]:
    """Fetch stock OHLCV: LangAlpha Data (CN daily, then US) → FMP fallback (global).

    Returns ``(make_response_kwargs, None)`` on success or ``(None, error)``.
    The success kwargs carry canonical ``symbol``/``interval``, ``currency``,
    ``timezone``, ``data`` (ascending), the resolved ``source``, and for
    CN and HK listings the local-language ``name``, whichever source served
    the bars.
    """
    # A bare ticker is the listing (COMP the stock, not the Nasdaq Composite);
    # only an index spelling (^GSPC, I:SPX, SPX.INDEX) asks for index bars.
    resolved = _resolve(symbol, asset_class=AssetClass.EQUITY)
    ref = resolved[4]
    if ref and ref.asset_class in (AssetClass.CRYPTO, AssetClass.FX):
        # Explicit pair spellings resolve even with an equity hint. The stock
        # endpoint silently returns no bars for these.
        # A coin whose ticker is also a currency code (MNTUSD) reads as FX in the ref.
        asset = "forex" if pair_class(symbol) == "forex" else "crypto"
        return await _fetch_asset_series(symbol, asset, interval, start_date, end_date)
    (name, _), (ok, err) = await asyncio.gather(
        _names.display_names(resolved[1]),
        _fetch_stock_bars(resolved, interval, start_date, end_date),
    )
    if ok is not None:
        if ref and ref.asset_class == AssetClass.INDEX:
            ok["asset_class"] = "index"
        if name:
            ok["name"] = name
    return ok, err


async def _fetch_stock_bars(
    resolved: _Resolved,
    interval: str,
    start_date: Optional[str],
    end_date: Optional[str],
) -> tuple[Optional[dict], Optional[dict]]:
    display, legacy, currency, timezone, ref = resolved
    canonical, err = resolve_interval(interval, STOCK_INTERVALS, symbol=display)
    if err is not None:
        return None, err

    intraday = canonical not in DAILY_INTERVALS
    if intraday and (not start_date or not end_date):
        return None, make_error(
            "invalid_argument",
            "start_date and end_date are required for intraday intervals "
            "(YYYY-MM-DD or YYYY-MM-DD HH:MM).",
            symbol=display,
            interval=canonical,
        )

    names = DATE_BOUNDS
    leg = next((leg for leg in _LEGS if leg.takes(resolved, intraday)), None)
    if leg is None:
        return await _fetch_chain_bars(resolved, canonical, start_date, end_date, names)
    return await _fetch_leg_bars(leg, resolved, canonical, start_date, end_date, names)


async def _fetch_leg_bars(
    leg: _Leg,
    resolved: _Resolved,
    canonical: str,
    start_date: Optional[str],
    end_date: Optional[str],
    names: Bounds,
) -> tuple[Optional[dict], Optional[dict]]:
    """Bars from *leg*, credited to the publisher the series states; no data
    or an interval it has no schema for goes to the usual order unnamed, and
    a failure (a treatment it cannot serve included) goes there named."""
    display, legacy, currency, timezone, ref = resolved
    is_index = ref is not None and ref.asset_class is AssetClass.INDEX
    window = None
    try:
        if canonical in DAILY_INTERVALS:
            lo, hi = leg.daily_bounds(start_date, end_date, names)
            fetched = await leg.source.get_daily(legacy, lo, hi, is_index=is_index)
        else:
            window = intraday_window(start_date, end_date, timezone, names=names)
            fetched = await leg.source.get_intraday(
                legacy, canonical, window.from_day, window.to_day, is_index=is_index,
            )
    except DateBoundError as e:
        return None, error_from_exception(e, "FMP fetch failed.", symbol=display, interval=canonical)
    except IntervalNotSupported:
        return await _fetch_chain_bars(resolved, canonical, start_date, end_date, names)
    except httpx.HTTPError as exc:
        # An upstream miss (a 503, a 429, a dropped connection) is expected and
        # the usual order answers instead, so one line is enough.
        failed = _http_miss(exc)
        logger.warning("%s unavailable for %s: %s", leg.label, display, failed)
    except Exception as exc:  # noqa: BLE001 - the usual order answers instead
        failed = type(exc).__name__
        logger.warning("%s failed for %s", leg.label, display, exc_info=True)
    else:
        rows = fetched.bars
        if window is not None:
            rows = [r for r in rows if window.start_ms <= r["time"] <= window.end_ms]
        if rows:
            return _labelled({
                "data": _display_rows(rows, legacy, intraday=window is not None),
                "source": publisher_of(leg.name, fetched.lineage),
                "symbol": display,
                "interval": canonical,
                "currency": currency,
                "timezone": timezone,
                # A cap cutting an end and sessions missing inside the window
                # are two facts (``AGENT_CONTRACT.md``), each named as such.
                "truncated": fetched.truncated,
                "incomplete": fetched.incomplete,
            }, ref, fetched.lineage), None
        return await _fetch_chain_bars(resolved, canonical, start_date, end_date, names)
    # A failed read is not a miss: the usual order's rows name it, and with
    # none the read is an error.
    ok, err = await _fetch_chain_bars(resolved, canonical, start_date, end_date, names)
    if ok is not None and ok["data"]:
        return {**ok, "fallback_from": leg.name}, None
    if err is not None:
        return None, {**err, "detail": f"{leg.name} failed ({failed}) and {err['detail']}"}
    return None, make_error(
        "upstream_error",
        f"{leg.name} failed ({failed}) and FMP has no rows for this listing",
        symbol=display,
        interval=canonical,
    )


async def _fetch_chain_bars(
    resolved: _Resolved,
    canonical: str,
    start_date: Optional[str],
    end_date: Optional[str],
    names: Bounds,
) -> tuple[Optional[dict], Optional[dict]]:
    """Bars from LangAlpha Data's US tier, else FMP, in the shape of ``_fetch_stock_bars``."""
    display, legacy, currency, timezone, ref = resolved
    intraday = canonical not in DAILY_INTERVALS

    # A daily window is read here, in the caller's words, before the US tier
    # is asked: that tier reads only a whole window, so an undated read gets
    # the one FMP would serve it and reaches the same source as a dated one.
    if not intraday:
        try:
            start_date, end_date = whole_daily_days(start_date, end_date, names)
        except DateBoundError as e:
            return None, error_from_exception(
                e, "FMP fetch failed.", symbol=display, interval=canonical
            )

    # The legacy spelling of a family index is bare (GSPC), which every vendor
    # reads as a stock ticker: FMP takes the request spelling (^GSPC), Massive
    # its I:SPX index ticker.
    family = ref is not None and is_family_index(ref)
    fmp_symbol = display

    # LangAlpha Data's US tier: US equities, and US family indexes on the index
    # market. A foreign family index has no tier and goes straight to FMP, as
    # does one the protocol does not know, which it homes on a US venue only
    # by default.
    if not family:
        langalpha_data_result = await _langalpha_data.fetch_stock_data(legacy, canonical, start_date, end_date)
    elif ref.index_family in _US_INDEX_FAMILIES:
        langalpha_data_result = await _langalpha_data.fetch_stock_data(
            f"I:{ref.index_family}", canonical, start_date, end_date, market="index"
        )
    else:
        langalpha_data_result = None
    # What this read answers when FMP has no rows for it.
    miss: Optional[tuple[Optional[dict], Optional[dict]]] = None
    if isinstance(langalpha_data_result, dict):
        status = langalpha_data_result.get("status")
        err = error_from_upstream(
            langalpha_data_result.get("error", "LangAlpha Data request failed"),
            status=status,
            retry_after=langalpha_data_result.get("retry_after"),
            symbol=display,
            interval=canonical,
        )
        if status not in (401, 403, 429):
            return None, err
        # FMP has its own credentials and quota. Keep the original refusal
        # and any cooldown unless FMP can answer with rows.
        logger.warning("LangAlpha Data refused %s (%s): %s", display, status, err["detail"])
        miss = None, err
    elif langalpha_data_result is not None:
        # Already-normalized display rows, descending → flip to ascending.
        tier = _labelled({
            "data": list(reversed(langalpha_data_result.bars)),
            "source": "langalpha-data",
            "symbol": display,
            "interval": canonical,
            "currency": currency,
            "timezone": timezone,
            "truncated": langalpha_data_result.truncated,
        }, ref)
        if populated(langalpha_data_result.bars):
            return tier, None
        # No bars is a miss too: Massive answers a range older than its history
        # with none (AAPL in 1995), which FMP still holds. The empty answer
        # stands unless FMP returns rows.
        miss = tier, None

    # FMP fallback (all markets; converts GBX/pence to pounds).
    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return miss or (None, make_error(
            "client_unavailable",
            "FMP client unavailable (FMP_API_KEY not configured).",
            symbol=display,
        ))

    places = minor_unit_places(legacy) or price_places(legacy, "commodity")
    window = None
    try:
        # An intraday bound FMP would drop, or a reversed window, is refused
        # here, as the hosted tools refuse it (mcp_servers/_dates.py). The
        # LangAlpha Data tier above sends both on to this read rather than
        # answering them.
        if canonical in DAILY_INTERVALS:
            rows = await client.get_stock_price(fmp_symbol, from_date=start_date, to_date=end_date)
        else:
            window = intraday_window(start_date, end_date, timezone, names=names)
            rows = await client.get_intraday_chart(
                fmp_symbol, canonical, from_date=window.from_day, to_date=window.to_day
            )
    except Exception as e:  # noqa: BLE001
        return miss or (None, error_from_exception(
            e, "FMP fetch failed.", symbol=display, interval=canonical
        ))
    if not isinstance(rows or [], list):
        # FMP answers some failures with a 200 and an error object, not rows.
        return miss or (None, make_error(
            "upstream_error", "FMP fetch failed.", symbol=display, interval=canonical
        ))
    truncated = getattr(rows, "truncated", False)
    if window is not None:
        rows = window.rows(rows or [])

    data = _display_rows(rows or [], legacy, intraday=intraday, places=places)
    if miss and not data:
        return miss
    return _labelled({
        "data": data,
        "source": "fmp",
        "symbol": display,
        "interval": canonical,
        "currency": currency,
        "timezone": timezone,
        "truncated": truncated,
    }, ref), None


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------

mcp = NormalizedMarketServer("PriceDataMCP", lifespan=_lifespan)


_NAME_ECHO = described(STR, "Local-language company name; CN and HK listings only, omitted elsewhere.")

_OUT_GET_STOCK_DATA = output_model(
    "GetStockDataOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "interval", "currency", "timezone"),
        echo={
            **BAR_LABELS, "name": _NAME_ECHO, "truncated": TRUNCATED, "incomplete": INCOMPLETE,
            "fallback_from": FALLBACK_FROM, "asset_class": STR,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_stock_data(
    symbol: Ticker,
    interval: StockInterval = "1day",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_STOCK_DATA:
    """Fetch OHLCV price bars for a stock.

    Intervals: 1min|5min|15min|30min|1hour|4hour|1day. Intraday needs start_date
    and end_date.

    Args:
        symbol: Ticker — US "AAPL", HK "0700.HK", A-share "600519.SH", LSE "VOD.L".
        interval: See above.
        start_date: "YYYY-MM-DD[ HH:MM]".
        end_date: Same format.

    Returns:
        dict: {symbol, interval, currency?, timezone, count, data, units, source,
        price_treatment, name?, in_progress?, truncated?, incomplete?}. data:
        list of {date, open, high, low, close, volume} ascending (oldest first);
        date exchange-local "YYYY-MM-DD[THH:MM:SS]"; prices in `currency` major
        units. price_treatment: raw|split_adjusted|dividend_adjusted.
        in_progress: date of a forming last bar; some daily feeds omit it.
        truncated: true if a size cap cut the oldest bars. incomplete: true if
        bars in the window are missing. On error: {error: <code>, detail}.
    """
    env, err = await _fetch_stock_series(symbol, interval, start_date, end_date)
    if err is not None:
        return err
    return bar_output("get_stock_data", make_response(**env))


_OUT_GET_ASSET_DATA = output_model(
    "GetAssetDataOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "interval", "currency", "timezone"),
        echo={
            "asset_class": STR, "asset_type": STR, **BAR_LABELS, "name": _NAME_ECHO,
            "truncated": TRUNCATED, "incomplete": INCOMPLETE, "fallback_from": FALLBACK_FROM,
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_asset_data(
    symbol: Annotated[str, Field(examples=["BTCUSD"])],
    asset_class: Annotated[str, Field(examples=["crypto"], json_schema_extra={"enum": _ASSET_TYPES})],
    interval: AssetInterval = "1day",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> _OUT_GET_ASSET_DATA:
    """OHLCV bars by asset class.

    Args:
        symbol: Commodity "GCUSD", crypto "BTCUSD", forex "EURUSD".
        asset_class: stock|commodity|crypto|forex.
        interval: 1min|5min|1hour|1day. Stocks add 15min|30min|4hour.
            Intraday needs both dates.
        start_date: "YYYY-MM-DD[ HH:MM]".
        end_date: Same format.

    Returns:
        dict: {symbol, asset_class, interval, currency?, timezone, count, data, units,
        source, price_treatment, name?, in_progress?, truncated?, incomplete?}.
        data: list of {date, open, high, low, close, volume} ascending; date
        exchange-local "YYYY-MM-DD[THH:MM:SS]"; prices in `currency` major
        units. price_treatment: raw|split_adjusted|dividend_adjusted.
        in_progress: date of a forming last bar. truncated: true if a size cap
        cut the oldest bars. incomplete: true if bars in the window are missing.
        On error: {error: <code>, detail}.
    """
    at = asset_class.lower().strip()
    if at not in _ASSET_TYPES:
        return make_error(
            "invalid_argument",
            f"Invalid asset_class {asset_class!r}.",
            supported=_ASSET_TYPES,
        )

    try:
        symbol = symbol_in_class(symbol, at)
    except AssetClassError as exc:
        held = {"supported": list(COMMODITIES)} if at == "commodity" else {}
        return error_from_exception(exc, "Invalid symbol.", symbol=symbol, **held)

    if at == "stock":
        env, err = await _fetch_stock_series(symbol, interval, start_date, end_date)
    else:
        env, err = await _fetch_asset_series(symbol, at, interval, start_date, end_date)
    if err is not None:
        return err
    env["asset_type"] = env.setdefault("asset_class", at)
    return bar_output("get_asset_data", make_response(**env))


async def _fetch_asset_series(
    symbol: str, at: str, interval: str, start_date: str | None, end_date: str | None,
) -> tuple[dict | None, dict | None]:
    # commodity / crypto / forex — FMP direct (the provider chain and LangAlpha Data
    # cover equities/indexes only). Currency + timezone from canonical identity.
    hint = {"crypto": AssetClass.CRYPTO, "forex": AssetClass.FX}.get(at)
    display, _legacy, currency, timezone, ref = _resolve(symbol, asset_class=hint)
    # FMP spells a pair as one run (BTCUSD, EURUSD), however the caller did,
    # so the BTC-USD this tool answers with can be sent back.
    pair = ref is not None and ref.asset_class in (AssetClass.CRYPTO, AssetClass.FX)
    fmp_symbol = ref.symbol.replace("-", "") if pair else symbol
    if at == "commodity" and ref is not None:
        # A commodity keeps CME Globex hours, settling at its 16:00 Chicago halt,
        # and adjusts for nothing. FMP labels it in New York time, the zone the
        # ref keeps.
        ref = ref.model_copy(update={"mic": FUTURES_MIC, "calendar_id": FUTURES_MIC})
    canonical, err = resolve_interval(interval, _ASSET_INTERVALS, symbol=display)
    if err is not None:
        return None, err

    intraday = canonical not in DAILY_INTERVALS
    if intraday and (not start_date or not end_date):
        return None, make_error(
            "invalid_argument",
            "start_date and end_date are required for intraday intervals "
            "(YYYY-MM-DD or YYYY-MM-DD HH:MM).",
            symbol=display,
            interval=canonical,
        )

    try:
        client = await get_fmp_client()
    except Exception:  # noqa: BLE001
        return None, make_error(
            "client_unavailable",
            "FMP client unavailable (FMP_API_KEY not configured).",
            symbol=display,
        )

    window = None
    try:
        if canonical in DAILY_INTERVALS:
            lo, hi = daily_days(start_date, end_date)
            if at == "commodity":
                rows = await client.get_commodity_price(symbol, from_date=lo, to_date=hi)
            elif at == "crypto":
                rows = await client.get_crypto_price(fmp_symbol, from_date=lo, to_date=hi)
            else:
                rows = await client.get_forex_price(fmp_symbol, from_date=lo, to_date=hi)
        elif at == "commodity":
            # FMP labels a commodity in New York time, the zone its envelope
            # states, so its labels stand.
            window = intraday_window(start_date, end_date, NEW_YORK)
            rows = await client.get_commodity_intraday_chart(
                symbol, canonical, from_date=window.from_day, to_date=window.to_day
            )
        else:
            # FMP labels a pair in New York time too, but its envelope states
            # UTC: the window is read there and the labels rewritten into it.
            window = intraday_window(start_date, end_date, timezone, labels=NEW_YORK)
            if at == "crypto":
                rows = await client.get_crypto_intraday_chart(
                    fmp_symbol, canonical, from_date=window.from_day, to_date=window.to_day
                )
            else:
                rows = await client.get_forex_intraday_chart(
                    fmp_symbol, canonical, from_date=window.from_day, to_date=window.to_day
                )
    except Exception as e:  # noqa: BLE001
        return None, error_from_exception(
            e, "FMP fetch failed.", symbol=display, interval=canonical
        )
    truncated = getattr(rows, "truncated", False)
    if not isinstance(rows or [], list):
        return None, make_error("upstream_error", "FMP fetch failed.", symbol=display, interval=canonical)
    if window is not None:
        rows = window.rows(rows)

    env = {
        "data": _display_rows(rows or [], symbol, intraday=intraday, places=price_places(symbol, at)),
        "source": "fmp",
        "symbol": display,
        "interval": canonical,
        "currency": currency,
        "timezone": timezone,
        "truncated": truncated,
        "asset_class": at,
    }
    return _labelled(env, ref), None


_OUT_GET_SHORT_DATA = output_model(
    "GetShortDataOut",
    market_envelope_schema(
        record_sections("short_interest", "short_volume"),
        frame=("symbol", "timezone"),
        echo={
            "data_type": STR,
            "errors": described(
                OBJECT, "Per-section upstream errors on partial success."
            ),
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_short_data(
    symbol: Ticker,
    data_type: Literal["short_interest", "short_volume", "both"] = "both",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    limit: int = 20,
) -> _OUT_GET_SHORT_DATA:
    """Fetch short interest and/or short volume for a US stock.

    Short interest is FINRA bi-monthly (settlement_date); short volume is daily
    off-exchange (date).

    Args:
        symbol: Stock ticker, e.g. "AAPL".
        data_type: "short_interest", "short_volume", or "both" (default).
        start_date: "YYYY-MM-DD" start filter (optional).
        end_date: "YYYY-MM-DD" end filter (optional).
        limit: Max records per section (default 20, max 50000).

    Returns:
        dict: {symbol, timezone, count, data, units, source, data_type}. data is a dict
        of {short_interest, short_volume} lists (requested sections only), oldest
        first. Interest uses settlement_date. Volume uses date and
        short_volume_fraction (0.433 = 43.3%). Partial failures appear
        in an `errors` map. On error: {error: <code>, detail}.
    """
    display, legacy, _currency, timezone, ref = _resolve(symbol, asset_class=AssetClass.EQUITY)

    if refused := limit_error(limit, 50_000, symbol=display):
        return refused

    try:
        start_date, end_date = calendar_days(start_date, end_date)
    except DateBoundError as exc:
        return error_from_exception(exc, "Invalid short data dates.", symbol=display)

    # FINRA's figures cover US listings only, so another market's listing would
    # read as one with no short activity. A venue the protocol does not know stays.
    if ref is not None and market_of(ref) not in ("us", "other"):
        return make_error(
            "invalid_argument",
            f"Short data covers US listings only; {display} is not one.",
            symbol=display,
            data_type=data_type,
        )

    if not await _langalpha_data.ensure():
        return make_error(
            "client_unavailable",
            "Short data needs LangAlpha Data, which is not configured on this deployment.",
            symbol=display,
        )

    raw = await _langalpha_data.fetch_short_data(
        legacy, data_type=data_type, from_date=start_date, to_date=end_date, limit=limit,
    )

    data: dict[str, list] = {}
    errors: dict[str, str] = {}
    for section in ("short_interest", "short_volume"):
        if section in raw:
            field = "settlement_date" if section == "short_interest" else "date"
            data[section] = chronological(raw[section], field)
        if f"{section}_error" in raw:
            errors[section] = raw[f"{section}_error"]

    if not data and raw.get("rate_limited"):
        return error_from_upstream(
            "; ".join(errors.values()), status=429, retry_after=raw.get("retry_after"),
            symbol=display, data_type=data_type,
        )
    if not data:
        return make_error(
            "upstream_error",
            "; ".join(errors.values()) or "No short data returned.",
            symbol=display,
            data_type=data_type,
        )

    extra: dict[str, Any] = {"data_type": data_type}
    if errors:
        extra["errors"] = errors
        if raw.get("rate_limited"):
            extra.update(cooldown_fields(raw.get("retry_after")))
    return make_response(
        data,
        source="langalpha-data",
        symbol=display,
        timezone=timezone,
        **extra,
    )


if __name__ == "__main__":
    mcp.run(transport="stdio")
