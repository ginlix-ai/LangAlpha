"""REST client for LangAlpha Data aggregates API."""

from __future__ import annotations

import logging
from typing import Any

import httpx

from .pagination import follow_cursor, unique_by_time
from .symbols import stock_ticker
from .v2_routes import LangAlphaDataV2Routes, path_segment

logger = logging.getLogger(__name__)

# LangAlpha Data's service auth needs a user id beside the token. Reads that belong
# to no user (fundamentals, the name directory, feed polls) name the service.
SERVICE_USER_ID = "langalpha-service"


class LangAlphaDataClient(LangAlphaDataV2Routes):
    """Low-level httpx client for ``GET /api/v1/data/aggregates``."""

    def __init__(self, base_url: str, service_token: str = ""):
        self.base_url = base_url.rstrip("/")
        headers: dict[str, str] = {}
        if service_token:
            headers["X-Service-Token"] = service_token
        self.http = httpx.AsyncClient(
            base_url=self.base_url,
            headers=headers,
            timeout=30.0,
        )

    def _user_headers(self, user_id: str | None) -> dict[str, str]:
        return {"X-User-Id": user_id or SERVICE_USER_ID}

    # Maximum pages to follow when auto-paginating (safety bound).
    _MAX_PAGES = 10

    async def get_aggregates(
        self,
        market: str,
        symbol: str,
        timespan: str = "day",
        multiplier: int = 1,
        from_date: str | None = None,
        to_date: str | None = None,
        limit: int = 5000,
        user_id: str | None = None,
        sort: str = "desc",
    ) -> tuple[list[dict[str, Any]], bool]:
        """Fetch OHLCV bars for a single symbol, auto-paginating if needed.

        ``GET /api/v1/data/aggregates/{market}/{symbol}``

        When the upstream response contains a ``next_cursor``, follows it
        automatically (up to ``_MAX_PAGES`` total requests) so the caller
        always receives the complete result set.

        ``sort`` defaults to ``"desc"`` so page-ceiling truncation drops the
        oldest bars rather than the recent tail. Results are sorted back to
        ascending before return.

        Returns ``(results, truncated)`` where *truncated* is ``True`` when
        the page ceiling was hit while more data was available.
        """
        params: dict[str, Any] = {
            "timespan": timespan,
            "multiplier": multiplier,
            "limit": limit,
            "sort": sort,
        }
        if from_date:
            params["from"] = from_date
        if to_date:
            params["to"] = to_date

        headers = self._user_headers(user_id)
        if market == "stock":
            symbol = stock_ticker(symbol)
        url = f"/api/v1/data/aggregates/{path_segment(market)}/{path_segment(symbol)}"

        async def fetch_page(page_params: dict[str, Any]) -> dict[str, Any]:
            resp = await self.http.get(url, params=page_params, headers=headers)
            resp.raise_for_status()
            return resp.json()

        bars, truncated = await follow_cursor(
            fetch_page, params, max_pages=self._MAX_PAGES,
            label=f"get_aggregates {symbol} {timespan}",
        )
        # Sort ascending; callers (lightweight-charts, cache watermark, delta-merge) depend on it.
        bars = unique_by_time(bars)
        if sort == "desc":
            bars.sort(key=lambda b: b.get("time", 0))
        return bars, truncated

    async def get_news(
        self,
        ticker: str | None = None,
        limit: int = 20,
        published_after: str | None = None,
        published_before: str | None = None,
        cursor: str | None = None,
        order: str | None = None,
        sort: str | None = None,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Fetch news articles.

        ``GET /api/v1/data/news``
        """
        params: dict[str, Any] = {"limit": limit}
        if ticker:
            params["ticker"] = stock_ticker(ticker)
        if published_after:
            params["published_utc.gte"] = published_after
        if published_before:
            params["published_utc.lte"] = published_before
        if cursor:
            params["cursor"] = cursor
        if order:
            params["order"] = order
        if sort:
            params["sort"] = sort

        resp = await self.http.get(
            "/api/v1/data/news",
            params=params,
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_snapshots(
        self,
        asset_type: str,
        symbols: list[str],
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch batch snapshots for multiple symbols.

        ``GET /api/v1/data/snapshots/{asset_type}?symbols=AAPL,TSLA``

        Returns the ``results`` array from the response envelope.
        """
        # asset_type is interpolated into the request path; reject anything
        # that could smuggle path segments alongside the service token.
        if asset_type not in ("stocks", "indices", "options"):
            raise ValueError(f"invalid asset_type: {asset_type!r}")
        resp = await self.http.get(
            f"/api/v1/data/snapshots/{asset_type}",
            params={"symbols": ",".join(
                map(stock_ticker, symbols) if asset_type == "stocks" else symbols
            )},
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        body = resp.json()
        # Response envelope: {"request_id": ..., "status": ..., "results": [...]}
        if isinstance(body, dict):
            return body.get("results", [])
        return body

    async def get_market_status(
        self,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Fetch current market status.

        ``GET /api/v1/data/marketstatus/now``
        """
        resp = await self.http.get(
            "/api/v1/data/marketstatus/now",
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_options_contracts(
        self,
        underlying_ticker: str,
        contract_type: str | None = None,
        expiration_date: str | None = None,
        expiration_date_gte: str | None = None,
        expiration_date_lte: str | None = None,
        strike_price_gte: float | None = None,
        strike_price_lte: float | None = None,
        order: str | None = None,
        sort: str | None = None,
        limit: int = 10,
        cursor: str | None = None,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Fetch options contracts for an underlying ticker.

        ``GET /api/v1/data/options/contracts``
        """
        params: dict[str, Any] = {
            "underlying_ticker": stock_ticker(underlying_ticker),
            "limit": limit,
        }
        if contract_type:
            params["contract_type"] = contract_type
        if expiration_date:
            params["expiration_date"] = expiration_date
        if expiration_date_gte:
            params["expiration_date.gte"] = expiration_date_gte
        if expiration_date_lte:
            params["expiration_date.lte"] = expiration_date_lte
        if strike_price_gte is not None:
            params["strike_price.gte"] = strike_price_gte
        if strike_price_lte is not None:
            params["strike_price.lte"] = strike_price_lte
        if order:
            params["order"] = order
        if sort:
            params["sort"] = sort
        if cursor:
            params["cursor"] = cursor

        resp = await self.http.get(
            "/api/v1/data/options/contracts",
            params=params,
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_option_contract(
        self,
        options_ticker: str,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Fetch a single options contract by ticker.

        ``GET /api/v1/data/options/contracts/{options_ticker}``
        """
        resp = await self.http.get(
            f"/api/v1/data/options/contracts/{path_segment(options_ticker)}",
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_short_interest(
        self,
        symbol: str,
        limit: int = 500,
        sort: str = "settlement_date.asc",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch short interest data for a symbol.

        ``GET /api/v1/data/stocks/short-interest``

        Results are returned ascending by settlement date (default sort).
        Use ``[-1]`` for the latest.
        """
        resp = await self.http.get(
            "/api/v1/data/stocks/short-interest",
            params={"ticker": stock_ticker(symbol), "limit": limit, "sort": sort},
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        body = resp.json()
        return body.get("results", [])

    async def get_short_volume(
        self,
        symbol: str,
        limit: int = 500,
        sort: str = "date.asc",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch short volume data for a symbol.

        ``GET /api/v1/data/stocks/short-volume``

        Results are returned ascending by date (default sort).
        Use ``[-1]`` for the latest.
        """
        resp = await self.http.get(
            "/api/v1/data/stocks/short-volume",
            params={"ticker": stock_ticker(symbol), "limit": limit, "sort": sort},
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        body = resp.json()
        return body.get("results", [])

    async def get_float(
        self,
        symbol: str,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        """Fetch float data for a symbol.

        ``GET /api/v1/data/stocks/float``

        Returns the first result dict (or empty dict if none).
        """
        resp = await self.http.get(
            "/api/v1/data/stocks/float",
            params={"ticker": stock_ticker(symbol)},
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        body = resp.json()
        results = body.get("results", []) if isinstance(body, dict) else []
        return results[0] if results else {}

    async def get_movers(
        self,
        direction: str = "gainers",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch market movers (gainers or losers).

        ``GET /api/v1/data/snapshots/movers/{direction}``
        """
        resp = await self.http.get(
            f"/api/v1/data/snapshots/movers/{path_segment(direction)}",
            headers=self._user_headers(user_id),
        )
        resp.raise_for_status()
        body = resp.json()
        # The route answers under ``tickers``, as the vendor's movers endpoint
        # does, not under the ``results`` the other snapshot routes use. A body
        # without it is a broken contract, not a quiet market: defaulting to an
        # empty list is how reading the wrong key went unnoticed.
        tickers = body.get("tickers") if isinstance(body, dict) else None
        if not isinstance(tickers, list):
            raise ValueError("movers response has no tickers list")
        return tickers

    async def _v2_get(
        self, path: str, params: dict[str, Any] | None = None, *, user_id: str | None = None
    ) -> httpx.Response:
        return await self.http.get(path, params=params, headers=self._user_headers(user_id))

    async def close(self) -> None:
        await self.http.aclose()
