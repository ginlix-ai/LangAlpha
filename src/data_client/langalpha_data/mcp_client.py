"""LangAlpha Data client for MCP servers running in Daytona sandboxes.

Authenticates with the short-lived token the server writes into the sandbox
and replaces before it runs out; the sandbox never refreshes it itself. This
is the sandbox counterpart to :class:`LangAlphaDataClient` (which uses service
tokens on the host).
"""

from __future__ import annotations

import json
import logging
import os
from datetime import date, datetime, timedelta, tzinfo
from pathlib import Path
from typing import Any

import httpx

from ..base import FetchResult
from ..market_data_provider import is_us_symbol
from ..normalize import normalize_bars, symbol_timezone, symbol_trade_date
from ..retry import retry_after
from .pagination import follow_cursor, unique_by_time
from .symbols import stock_ticker
from .v2_routes import LangAlphaDataV2Routes, path_segment

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Interval mapping (shared with MCP server for validation)
# ---------------------------------------------------------------------------

LANGALPHA_DATA_INTERVAL_MAP: dict[str, str] = {
    "1min": "1/minute",
    "5min": "5/minute",
    "15min": "15/minute",
    "30min": "30/minute",
    "1hour": "1/hour",
    "4hour": "4/hour",
    "1day": "1/day",
    "1week": "1/week",
    "1month": "1/month",
}

DAILY_INTERVALS: set[str] = {"daily", "1day"}

# ---------------------------------------------------------------------------
# Date/time utilities
# ---------------------------------------------------------------------------


def split_date_time(value: str | None) -> tuple[str | None, str | None]:
    """Split ``'YYYY-MM-DD HH:MM'`` into ``(date, time)``.

    Returns ``(date_part, time_part)``.  *time_part* is ``None`` for
    date-only values or midnight (``00:00``).
    """
    if not value:
        return None, None
    normalized = value.replace("T", " ")
    if " " in normalized:
        parts = normalized.split(" ", 1)
        time_part = parts[1].strip()
        if time_part.replace(":", "").replace("0", "") == "":
            return parts[0], None
        return parts[0], time_part
    return value, None


_BAR_LABEL = "%Y-%m-%d %H:%M:%S"


def _day(value: str | None) -> date | None:
    # The day an FMP daily read takes from a bound: its first ten characters.
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def _bound(value: str | None, zone: tzinfo) -> datetime | None:
    # A bound that does not read is None, and the read falls back: this tier
    # refuses nothing, the FMP read that follows does, in the hosted words.
    if not value:
        return None
    try:
        moment = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    if moment.tzinfo is not None:
        moment = moment.astimezone(zone).replace(tzinfo=None)
    return moment


def _wall_ms(moment: datetime, zone: tzinfo) -> int:
    """Unix ms of a wall-clock *moment* read in *zone*."""
    return int(moment.replace(tzinfo=zone).timestamp() * 1000)


def intraday_bounds(
    start_date: str | None, end_date: str | None, zone: tzinfo
) -> tuple[datetime | None, datetime | None]:
    """An intraday window as wall-clock bounds in *zone*, start inclusive, stop exclusive.

    Read as the FMP reads read it (``mcp_servers._dates.intraday_window``): a
    bare day spans the whole day and a time counts to the second.
    """
    start = _bound(start_date, zone)
    stop = _bound(end_date, zone)
    if stop is not None:
        bare = len(end_date.strip()) <= 10
        stop += timedelta(days=1) if bare else timedelta(seconds=1)
    return start, stop


def filter_bars_by_time(
    bars: list[dict],
    start: datetime | None,
    stop: datetime | None,
) -> list[dict]:
    """Keep the normalized bars that open in ``[start, stop)``. No-op if both are None."""
    if start is None and stop is None:
        return bars
    filtered = []
    for bar in bars:
        try:
            opened = datetime.strptime(bar.get("date", ""), _BAR_LABEL)
        except (TypeError, ValueError):
            filtered.append(bar)
            continue
        if start is not None and opened < start:
            continue
        if stop is not None and opened >= stop:
            continue
        filtered.append(bar)
    return filtered


# ---------------------------------------------------------------------------
# Token file helpers
# ---------------------------------------------------------------------------

# Token file path. The host injects LANGALPHA_DATA_TOKEN_FILE with the exact path it
# uploaded to (_token_file_path = <work_dir>/_internal/.mcp_tokens.json), so the
# reader never has to guess. $HOME is NOT reliable here: Daytona sandboxes run as
# root ($HOME=/root) while the working dir is /home/workspace, so keying off $HOME
# read from the wrong place and the client always reported "not configured".
# The fallback mirrors SandboxLayout.default().mcp_tokens. It is spelled out
# because this module ships into the sandbox, where the host package is not
# importable; a unit test holds it equal to the layout object. GINLIX_TOKEN_FILE is
# the variable's former name, which a sandbox created before the rename still carries.
TOKEN_FILE = Path(
    os.environ.get("LANGALPHA_DATA_TOKEN_FILE")
    or os.environ.get("GINLIX_TOKEN_FILE")
    or "/home/workspace/_internal/.mcp_tokens.json"
)

# Declared User-Agent for every sandbox→LangAlpha Data request. Set explicitly
# so the traffic is self-identifying at the edge and does not depend on
# httpx's default UA — a generic client UA can be swept up by
# upstream bot mitigation, which would silently break the data path.
_USER_AGENT = "langalpha-sandbox/1.0"


def _load_tokens() -> dict:
    try:
        return json.loads(TOKEN_FILE.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def _token_stamp() -> tuple[int, int, int] | None:
    """Which token file is on disk. The server replaces it whole (a rename),
    so a new token is a new inode even within the same mtime tick."""
    try:
        st = TOKEN_FILE.stat()
    except OSError:
        return None
    return (st.st_ino, st.st_mtime_ns, st.st_size)


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------

_MAX_PAGES = 10  # Up to 500k bars (10 × 50k)


class LangAlphaDataMCPClient(LangAlphaDataV2Routes):
    """Sandbox-side LangAlpha Data client with token-file auth.

    Reads the token file again whenever it changes, so a token the server
    writes after this process started, or writes in place of one running out,
    is used from the next request on.
    """

    def __init__(self) -> None:
        self._http: httpx.AsyncClient | None = None
        self._stamp: tuple[int, int, int] | None = None

    # -- lifecycle -----------------------------------------------------------

    async def ensure(self) -> bool:
        """Ensure the HTTP client is initialized.  Returns availability."""
        stamp = _token_stamp()
        if self._http is None or stamp != self._stamp:
            self._load(stamp)
        return self._http is not None

    def _load(self, stamp: tuple[int, int, int] | None) -> None:
        tokens = _load_tokens()
        langalpha_data_url = (
            tokens.get("langalpha_data_url")
            # The key's former name, in a token file an earlier build wrote.
            or tokens.get("ginlix_data_url")
            or os.getenv("LANGALPHA_DATA_URL", "")
        )
        access_token = tokens.get("access_token", "")
        if not (langalpha_data_url and access_token):
            # Nothing usable on disk: a client already built keeps the token
            # it has, which may well still work.
            return
        self._stamp = stamp
        base_url = langalpha_data_url.rstrip("/")
        if self._http is None:
            self._http = httpx.AsyncClient(
                base_url=base_url,
                headers={"User-Agent": _USER_AGENT},
                timeout=30.0,
            )
        elif str(self._http.base_url).rstrip("/") != base_url:
            self._http.base_url = base_url
        self._http.headers["Authorization"] = f"Bearer {access_token}"

    async def close(self) -> None:
        if self._http:
            await self._http.aclose()
            self._http = None
            self._stamp = None

    # -- HTTP ----------------------------------------------------------------

    @staticmethod
    def _error_dict(action: str, e: Exception) -> dict:
        """Sanitized error dict for tool output; never embeds raw exception text.

        HTTP errors surface the status and response detail (parseable by the
        MCP servers' status→code mapper); anything else only the exception
        type — stringified httpx errors embed the request URL.
        """
        if isinstance(e, httpx.HTTPStatusError):
            try:
                detail = e.response.json().get("detail", e.response.text)
            except Exception:  # noqa: BLE001
                detail = e.response.text
            detail = str(detail)[:300]  # length-cap: never relay a full upstream body
            error = {"error": f"LangAlpha Data error ({e.response.status_code}): {detail}"}
            if e.response.status_code == 429:
                wait = retry_after(e.response.headers.get("Retry-After"))
                if wait is not None:
                    return {**error, "retry_after": wait}
            return error
        return {"error": f"{action} failed ({type(e).__name__})"}

    async def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Make a LangAlpha Data request, retried once on a 401 that a token
        written while it was in flight may answer."""
        if not await self.ensure():
            raise RuntimeError("LangAlpha Data client not initialized")
        assert self._http is not None
        sent = self._http.headers.get("Authorization")
        resp = await self._http.request(method, url, **kwargs)
        if resp.status_code != 401:
            return resp
        self._load(_token_stamp())
        if self._http.headers.get("Authorization") == sent:
            return resp
        return await self._http.request(method, url, **kwargs)

    async def _v2_get(
        self, path: str, params: dict[str, Any] | None = None, *, user_id: str | None = None
    ) -> httpx.Response:
        # The sandbox token already names the user; ``user_id`` is a host header.
        if not await self.ensure():
            # A transport error, so v2 callers' soft-miss handling covers it.
            raise httpx.TransportError("LangAlpha Data client not configured")
        return await self.request("GET", path, params=params)

    # -- shared helpers ------------------------------------------------------

    async def _fetch_paginated_bars(
        self, url: str, params: dict[str, Any],
    ) -> FetchResult:
        """Every bar of an aggregates cursor walk, one per timestamp, and whether it was cut.

        Later pages keep the first page's params: the route requires ``from``
        and ``to`` on every call, so a cursor alone is rejected. The walk runs
        newest first, so one the page cap ends loses the oldest bars, not the
        newest.
        """

        async def fetch_page(page_params: dict[str, Any]) -> dict[str, Any]:
            resp = await self.request("GET", url, params=page_params)
            resp.raise_for_status()
            return resp.json()

        bars, truncated = await follow_cursor(
            fetch_page, {**params, "sort": "desc"}, max_pages=_MAX_PAGES, label=url,
        )
        return FetchResult(unique_by_time(bars), truncated)

    # -- data fetching -------------------------------------------------------

    async def fetch_stock_data(
        self,
        symbol: str,
        interval: str,
        start_date: str | None = None,
        end_date: str | None = None,
        *,
        market: str = "stock",
    ) -> FetchResult | dict | None:
        """Fetch stock OHLCV from LangAlpha Data with auto-pagination.

        ``market`` is the aggregates route's market segment: ``index`` takes
        Massive's own index ticker (``I:SPX``), which the US-listing gate on
        stock symbols would not recognize.

        Returns:
            ``FetchResult``: Normalized OHLCV bars, newest first, on success;
            ``truncated`` when the page cap left the oldest bars unread.
            ``dict``: Error dict on HTTP/validation error.
            ``None``: Not available (non-US symbol, no client, unsupported
            interval, a window it cannot read or one that ends before it
            starts, network error) — caller should fall back.
        """
        if market == "stock" and not is_us_symbol(symbol):
            return None

        if not await self.ensure():
            return None

        interval_lower = interval.lower()
        langalpha_data_interval = LANGALPHA_DATA_INTERVAL_MAP.get(interval_lower)
        if interval_lower in DAILY_INTERVALS:
            langalpha_data_interval = "1/day"
        if not langalpha_data_interval:
            return None

        intraday = interval_lower not in DAILY_INTERVALS
        if intraday:
            start, stop = intraday_bounds(start_date, end_date, symbol_timezone(symbol))
            if start is None or stop is None or start >= stop:
                return None
            # The route takes days in the bars' zone, which a bound with an
            # offset need not share. A stock's days are trade dates: from the
            # overnight open (21:00 New York) the evening's bars are the next
            # day's, so the window asks for the trade dates its bounds fall
            # in. That can reach earlier or later than the window; the bars
            # are cut to it below.
            last = stop - timedelta(microseconds=1)
            if market == "stock":
                zone = symbol_timezone(symbol)
                from_day = symbol_trade_date(symbol, _wall_ms(start, zone)).isoformat()
                to_day = symbol_trade_date(symbol, _wall_ms(last, zone)).isoformat()
            else:
                from_day, to_day = start.date().isoformat(), last.date().isoformat()
        else:
            first, last = _day(start_date), _day(end_date)
            if first is None or last is None or first > last:
                return None
            from_day, to_day = first.isoformat(), last.isoformat()

        multiplier, timespan = langalpha_data_interval.split("/")
        params: dict[str, Any] = {
            "multiplier": multiplier,
            "timespan": timespan,
            "limit": 50000,
            "from": from_day,
            "to": to_day,
        }

        try:
            ticker = stock_ticker(symbol) if market == "stock" else symbol
            fetched = await self._fetch_paginated_bars(
                f"/api/v1/data/aggregates/{path_segment(market)}/{path_segment(ticker)}", params,
            )
            normalized = normalize_bars(fetched.bars, symbol, intraday=intraday)
            if intraday:
                normalized = filter_bars_by_time(normalized, start, stop)
            return FetchResult(normalized, fetched.truncated)
        except httpx.HTTPStatusError as e:
            error = self._error_dict("Stock data fetch", e)
            status = e.response.status_code
            if 400 <= status < 500 and (status != 429 or "retry_after" in error):
                # The status rides along so the caller routes on it, not on
                # whatever the detail text happens to say.
                return {**error, "status": status}
            logger.warning("%s for %s", error["error"], symbol)
            return None
        except Exception:
            logger.debug("LangAlpha Data fetch failed for %s", symbol, exc_info=True)
            return None

    async def fetch_options_chain(
        self,
        underlying_ticker: str,
        contract_type: str | None = None,
        expiration_date_gte: str | None = None,
        expiration_date_lte: str | None = None,
        strike_price_gte: float | None = None,
        strike_price_lte: float | None = None,
        limit: int = 50,
    ) -> dict:
        """Fetch options contracts with auto-pagination.

        Returns a dict with a ``results`` list of contracts and ``truncated``
        (more matched than *limit*), or an error dict.
        """
        if not await self.ensure():
            return {"error": "Options data needs LangAlpha Data, which is not configured on this deployment."}

        page_size = min(limit, 1000)
        params: dict[str, Any] = {
            "underlying_ticker": stock_ticker(underlying_ticker),
            "limit": page_size,
        }
        if contract_type:
            params["contract_type"] = contract_type
        if expiration_date_gte:
            params["expiration_date.gte"] = expiration_date_gte
        if expiration_date_lte:
            params["expiration_date.lte"] = expiration_date_lte
        if strike_price_gte is not None:
            params["strike_price.gte"] = strike_price_gte
        if strike_price_lte is not None:
            params["strike_price.lte"] = strike_price_lte

        try:
            async def _fetch_page(p: dict) -> dict:
                resp = await self.request(
                    "GET", "/api/v1/data/options/contracts", params=p,
                )
                resp.raise_for_status()
                return resp.json()

            results, truncated = await follow_cursor(_fetch_page, params, limit=limit)
            return {"results": results, "truncated": truncated}
        except Exception as e:  # noqa: BLE001
            return self._error_dict("Options chain fetch", e)

    async def fetch_options_prices(
        self,
        options_ticker: str,
        from_date: str | None = None,
        to_date: str | None = None,
        interval: str = "1day",
    ) -> FetchResult | dict:
        """Fetch OHLCV bars for an options contract.

        Returns normalized OHLCV bars, newest first, on success (``truncated``
        when the page cap left the oldest bars unread), or an error dict.
        """
        if not await self.ensure():
            return {"error": "Options data needs LangAlpha Data, which is not configured on this deployment."}

        interval_lower = interval.lower()
        langalpha_data_interval = LANGALPHA_DATA_INTERVAL_MAP.get(interval_lower)
        if interval_lower in DAILY_INTERVALS:
            langalpha_data_interval = "1/day"
        if not langalpha_data_interval:
            return {"error": f"Unsupported interval: {interval}"}

        multiplier, timespan = langalpha_data_interval.split("/")
        params: dict[str, Any] = {
            "multiplier": multiplier,
            "timespan": timespan,
            "limit": 50000,
        }
        if from_date:
            params["from"] = from_date
        if to_date:
            params["to"] = to_date

        try:
            fetched = await self._fetch_paginated_bars(
                f"/api/v1/data/aggregates/option/{path_segment(options_ticker)}", params,
            )
            intraday = interval_lower not in DAILY_INTERVALS
            normalized = normalize_bars(fetched.bars, options_ticker, intraday=intraday)
            return FetchResult(normalized, fetched.truncated)
        except Exception as e:  # noqa: BLE001
            return self._error_dict("Options prices fetch", e)

    async def fetch_options_snapshot(
        self,
        options_tickers: str | list[str],
    ) -> dict:
        """Fetch options contract snapshots from LangAlpha Data.

        Accepts a single ticker string or a list of tickers.
        Returns a dict with ``data`` list of snapshot results, or an error dict.
        """
        if not await self.ensure():
            return {"error": "Options data needs LangAlpha Data, which is not configured on this deployment."}

        if isinstance(options_tickers, str):
            options_tickers = [options_tickers]

        try:
            resp = await self.request(
                "GET",
                "/api/v1/data/snapshots/options",
                params={"symbols": ",".join(options_tickers)},
            )
            resp.raise_for_status()
            body = resp.json()
            results = [
                r for r in body.get("results", [])
                if r.get("error") != "NOT_FOUND"
            ]
            return {"count": len(results), "data": results, "source": "langalpha-data"}
        except Exception as e:  # noqa: BLE001
            return self._error_dict("Options snapshot fetch", e)

    async def fetch_short_data(
        self,
        symbol: str,
        data_type: str = "both",
        from_date: str | None = None,
        to_date: str | None = None,
        limit: int = 20,
    ) -> dict:
        """Fetch short interest and/or short volume data."""
        if not await self.ensure():
            return {"error": "Short data needs LangAlpha Data, which is not configured on this deployment."}

        result: dict[str, Any] = {"symbol": symbol, "source": "langalpha-data"}

        def failed(section: str, action: str, exc: Exception) -> None:
            failure = self._error_dict(action, exc)
            result[f"{section}_error"] = failure["error"]
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 429:
                result["rate_limited"] = True
                if "retry_after" in failure:
                    result["retry_after"] = max(result.get("retry_after", 0), failure["retry_after"])

        if data_type in ("short_interest", "both"):
            params: dict[str, Any] = {
                "ticker": stock_ticker(symbol),
                "limit": limit,
                "sort": "settlement_date.desc",
            }
            if from_date:
                params["settlement_date.gte"] = from_date
            if to_date:
                params["settlement_date.lte"] = to_date
            try:
                resp = await self.request(
                    "GET", "/api/v1/data/stocks/short-interest", params=params,
                )
                resp.raise_for_status()
                result["short_interest"] = resp.json().get("results", [])
            except Exception as e:  # noqa: BLE001
                failed("short_interest", "Short interest fetch", e)

        if data_type in ("short_volume", "both"):
            params = {
                "ticker": stock_ticker(symbol),
                "limit": limit,
                "sort": "date.desc",
            }
            if from_date:
                params["date.gte"] = from_date
            if to_date:
                params["date.lte"] = to_date
            try:
                resp = await self.request(
                    "GET", "/api/v1/data/stocks/short-volume", params=params,
                )
                resp.raise_for_status()
                result["short_volume"] = resp.json().get("results", [])
            except Exception as e:  # noqa: BLE001
                failed("short_volume", "Short volume fetch", e)

        return result
