"""Yahoo's side of the symbol boundary for this package.

Yahoo resolves Shanghai only as ``.SS``, where everything outside this package
writes ``.SH``. Every symbol handed to yfinance goes through one of these
helpers, so a new call site cannot forget the respell; a row Yahoo returns
goes back through ``display_spelling`` before it leaves the package.
"""

from __future__ import annotations

import logging
from typing import Any

import yfinance as yf
from market_protocol import AssetClass, to_canonical, vendor_spelling


logger = logging.getLogger(__name__)


class _CookieCacheWithA3:
    """yfinance's cookie cache, less an entry without the ``A3`` cookie.

    yfinance reads the cached cookie's ``A3`` without checking it is there, so
    one saved without it fails every request in every later process with
    ``KeyError: 'A3'``. Such an entry reads as a miss and is deleted. The cache
    stays: yfinance refetches the cookie on every request without it. The
    sandbox servers carry the same guard in ``mcp_servers/_yf_common.py``,
    since this package is mirrored into sandboxes where that one may not import.
    """

    checks_a3 = True

    def __init__(self, inner):
        self._inner = inner

    def lookup(self, strategy):
        entry = self._inner.lookup(strategy)
        try:
            next(iter(entry["cookie"].values()))["/"]["A3"]
        except (TypeError, KeyError, StopIteration, AttributeError):
            if entry is not None:
                self._inner.store(strategy, None)  # a None store deletes the row
            return None
        return entry

    def store(self, strategy, cookie):
        self._inner.store(strategy, cookie)


def _guard_cookie_cache() -> None:
    try:
        from yfinance import cache
        current = cache.get_cookie_cache()
        if not getattr(current, "checks_a3", False):
            cache._CookieCacheManager._Cookie_cache = _CookieCacheWithA3(current)
    except (ImportError, AttributeError):
        pass  # a release that moved the cache; the load it guards moved with it


_guard_cookie_cache()


# Index families Yahoo lists under a venue suffix instead of a caret: a
# ``^HSTECH`` request finds nothing.
_SUFFIXED_INDEXES = {"^HSTECH": "HSTECH.HK"}


def yahoo_symbol(symbol: str, *, is_index: bool = False) -> str:
    """Yahoo's spelling of *symbol*; a bare index gets its caret (``^GSPC``).

    A venue-suffixed index (``000300.SS``) is already a Yahoo symbol and never
    takes a caret. A rate is ``EURUSD=X`` and a coin ``BTC-USD``, however it
    arrives: on Yahoo the pair spelling ``EUR-USD`` is a defunct coin.
    """
    s = vendor_spelling(symbol)
    if is_index:
        s = s if s.startswith("^") or "." in s else f"^{s}"
        return _SUFFIXED_INDEXES.get(s, s)
    try:
        ref = to_canonical(s)
    except ValueError:
        return s  # a spelling the protocol refuses still gets to ask Yahoo
    if ref.asset_class is AssetClass.FX:
        return f"{ref.symbol.replace('-', '')}=X"
    if ref.asset_class is AssetClass.CRYPTO:
        return ref.symbol
    return _SUFFIXED_INDEXES.get(s, s)


def yahoo_ticker(symbol: str) -> yf.Ticker:
    return yf.Ticker(yahoo_symbol(symbol))


def yahoo_symbol_search(symbol: str, **kwargs) -> yf.Search:
    """A search keyed on a ticker; a free-text name query calls ``yf.Search`` as typed."""
    return yf.Search(yahoo_symbol(symbol), **kwargs)


def yahoo_quotes(symbols: list[str]) -> dict[str, dict[str, Any]]:
    """One quote-only read for Yahoo spellings. A missing row leaves the chart intact."""
    try:
        # Use the same session and crumb as Ticker.info, without requesting
        # company profiles and valuation history for each listing.
        from yfinance.data import YfData

        payload = YfData().get_raw_json(
            "https://query1.finance.yahoo.com/v7/finance/quote",
            params={
                "symbols": ",".join(symbols),
                "formatted": "false",
                "fields": (
                    "regularMarketTime,regularMarketPrice,regularMarketPreviousClose,"
                    "regularMarketOpen,regularMarketDayHigh,regularMarketDayLow,regularMarketVolume,"
                    "preMarketTime,preMarketPrice"
                ),
            },
            timeout=5,
        )
        requested = set(symbols)
        return {
            row["symbol"]: row for row in payload["quoteResponse"]["result"]
            if isinstance(row, dict) and isinstance(row.get("symbol"), str) and row["symbol"] in requested
        }
    except Exception:
        logger.warning("yfinance.snapshot.no_quotes | count=%d", len(symbols), exc_info=True)
        return {}
