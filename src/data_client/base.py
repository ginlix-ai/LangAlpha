"""Abstract data source protocols.

All OHLCV data sources (FMP, LangAlpha Data) implement :class:`MarketDataSource`
so that cache services and routes are backend-agnostic.

News sources implement :class:`NewsDataSource` for the news feed layer.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, TypedDict

from .normalize import StatedLineage, publisher_of


class IntervalNotSupported(ValueError):
    """The source has no bars of the asked width, whatever the symbol.

    A provider chain skips such a source instead of reading its refusal as the
    covering source failing.
    """


# A country's own exchanges, in the screen filters' exchange names (FMP's, which
# every screen source takes). FMP's `country` is the issuer's domicile, so a US
# screen also ranked Visa's Buenos Aires line in pesos, and Yahoo's is where a
# line lists, so a GB screen also returned Cboe Europe copies of UK lines. A
# country screen names these exchanges instead, the ones the symbology knows,
# so each row's currency is known from its suffix. India keeps to NSE: its
# companies list on BSE as well, which would show each one twice.
SCREEN_HOME_EXCHANGES: dict[str, tuple[str, ...]] = {
    "US": ("NYSE", "NASDAQ", "AMEX", "CBOE"),
    "CN": ("SHH", "SHZ"),
    "HK": ("HKSE",),
    "GB": ("LSE",),
    "JP": ("JPX",),
    "CA": ("TSX",),
    "AU": ("ASX",),
    "DE": ("XETRA",),
    "FR": ("PAR",),
    "NL": ("AMS",),
    "IT": ("MIL",),
    "ES": ("BME",),
    "CH": ("SIX",),
    "KR": ("KSC", "KOE"),
    "TW": ("TAI",),
    "SG": ("SES",),
    "IN": ("NSE",),
}


@dataclass
class FetchResult:
    """Return type for data sources that can signal truncation.

    Data sources may return this instead of a plain ``list[dict]`` to
    indicate that the upstream response hit its bar limit and the result
    is likely incomplete.
    """

    bars: list[dict[str, Any]]
    # A size cap cut an end of the window.
    truncated: bool = False
    # Sessions inside the window are missing (a refetch that failed, a hole
    # the source names); not a cap, and names no end.
    incomplete: bool = False
    # What the series' own header stated about it; None for a source whose
    # answer states nothing, which its publisher's declaration then labels.
    lineage: StatedLineage | None = None


class SeriesFetch(tuple):
    """A chain's answer: ``(bars, source, truncated)``, unpacking as it always
    has, with the ``lineage`` the series stated about itself (None: nothing)."""

    lineage: StatedLineage | None

    def __new__(
        cls, bars: list[dict[str, Any]], source: str, truncated: bool,
        lineage: StatedLineage | None = None,
    ) -> "SeriesFetch":
        fetched = super().__new__(cls, (bars, source, truncated))
        fetched.lineage = lineage
        return fetched

    def __getnewargs__(self) -> tuple:
        # tuple's own passes the tuple as one argument, which copy and pickle
        # would hand to __new__.
        return (*self, self.lineage)


def stated_of(fetched: tuple) -> StatedLineage | None:
    """The lineage a chain answer's series stated; None for a plain tuple."""
    return getattr(fetched, "lineage", None)


def credited_to(fetched: tuple) -> str | None:
    """Who published a chain answer's series: the publisher it stated, else
    the chain entry that served it."""
    return publisher_of(fetched[1], stated_of(fetched))


class MarketDataSource(Protocol):
    """Unified interface for OHLCV price data fetching."""

    async def get_intraday(
        self,
        symbol: str,
        interval: str,
        from_date: str | None = None,
        to_date: str | None = None,
        is_index: bool = False,
        user_id: str | None = None,
    ) -> list[dict[str, Any]] | FetchResult:
        """Return intraday OHLCV bars.

        Each dict has: ``{time, open, high, low, close, volume}``
        where ``time`` is Unix milliseconds (int).
        May return a :class:`FetchResult` to signal truncation.
        *user_id* is forwarded to the upstream service for access-control.
        """
        ...

    async def get_daily(
        self,
        symbol: str,
        from_date: str | None = None,
        to_date: str | None = None,
        is_index: bool = False,
        user_id: str | None = None,
    ) -> list[dict[str, Any]] | FetchResult:
        """Return daily OHLCV bars.

        Each dict has: ``{time, open, high, low, close, volume}``
        where ``time`` is Unix milliseconds (int).
        May return a :class:`FetchResult` to signal truncation.
        *user_id* is forwarded to the upstream service for access-control.
        """
        ...

    async def get_snapshots(
        self,
        symbols: list[str],
        asset_type: str = "stocks",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return real-time snapshot data for multiple symbols."""
        ...

    async def get_market_status(
        self,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Return current market status."""
        ...

    async def close(self) -> None:
        """Release resources held by the data source."""
        ...


class NewsDataSource(Protocol):
    """Unified interface for news article fetching."""

    async def get_news(
        self,
        tickers: list[str] | None = None,
        limit: int = 20,
        published_after: str | None = None,
        published_before: str | None = None,
        cursor: str | None = None,
        order: str | None = None,
        sort: str | None = None,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Return ``{results: list[dict], count: int, next_cursor: str|None}``."""
        ...

    async def get_news_article(
        self, article_id: str, user_id: str | None = None
    ) -> dict[str, Any] | None:
        """Return a single article by ID, or ``None`` if not found."""
        ...

    async def close(self) -> None:
        """Release resources held by the data source."""
        ...


class FinancialDataSource(Protocol):
    """Fundamental financial data (statements, analyst, earnings, etc.)."""

    async def get_company_profile(self, symbol: str) -> list[dict[str, Any]]: ...
    async def get_realtime_quote(self, symbol: str) -> list[dict[str, Any]]: ...
    async def get_income_statements(
        self, symbol: str, period: str = "quarter", limit: int = 8
    ) -> list[dict[str, Any]]: ...
    async def get_cash_flows(
        self, symbol: str, period: str = "quarter", limit: int = 8
    ) -> list[dict[str, Any]]: ...
    async def get_key_metrics(self, symbol: str) -> list[dict[str, Any]]: ...
    async def get_financial_ratios(self, symbol: str) -> list[dict[str, Any]]: ...
    async def get_price_performance(self, symbol: str) -> list[dict[str, Any]]: ...
    async def get_analyst_price_targets(
        self, symbol: str
    ) -> list[dict[str, Any]]: ...
    async def get_analyst_ratings(self, symbol: str) -> list[dict[str, Any]]: ...
    async def get_earnings_history(
        self, symbol: str, limit: int = 10
    ) -> list[dict[str, Any]]: ...
    async def get_revenue_by_segment(
        self, symbol: str, segment_type: str = "product", **kwargs: Any
    ) -> list[dict[str, Any]]: ...
    async def screen_stocks(self, **filters: Any) -> list[dict[str, Any]]: ...
    async def search_stocks(
        self, query: str, limit: int = 50
    ) -> list[dict[str, Any]]: ...
    async def close(self) -> None: ...


class MoverRow(TypedDict):
    """One market mover, as every :class:`MarketIntelSource` hands it over."""

    symbol: str
    #: The price its change was measured at.
    price: float | None
    change: float | None
    change_percent: float | None
    volume: float | None
    #: Money traded in the session: volume at the session's average price.
    traded_value: float | None
    #: When ``price`` traded, Unix ms.
    traded_at: int | None


class MarketIntelSource(Protocol):
    """Market intelligence: options, short interest, float, movers."""

    async def get_options_chain(
        self, underlying: str, user_id: str | None = None, **filters: Any
    ) -> dict[str, Any]: ...
    async def get_options_ohlcv(
        self,
        options_ticker: str,
        from_date: str | None = None,
        to_date: str | None = None,
        interval: str = "1hour",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]: ...
    async def get_short_interest(
        self, symbol: str, limit: int = 500, sort: str = "settlement_date.asc", user_id: str | None = None,
    ) -> list[dict[str, Any]]: ...
    async def get_short_volume(
        self, symbol: str, limit: int = 500, sort: str = "date.asc", user_id: str | None = None,
    ) -> list[dict[str, Any]]: ...
    async def get_float_shares(
        self, symbol: str, user_id: str | None = None
    ) -> dict[str, Any]: ...
    async def get_movers(
        self, direction: str = "gainers", user_id: str | None = None
    ) -> list[MoverRow]: ...
    async def close(self) -> None: ...


# Backward-compatible alias
PriceDataProvider = MarketDataSource
