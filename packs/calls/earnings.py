"""Earnings calls: who reports when, which calls have a transcript, and the
transcript itself.

A pack reaches the base only through its pack API, so it reads Financial
Modeling Prep's stable API itself rather than through the base's data client.
``EarningsSource`` is the seam: a deployment on another vendor writes one
and returns it from ``source()``. Answers are cached in the shared cache,
never in process memory, since the next request may land on another worker.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import asdict, dataclass
from datetime import date
from typing import Any, Protocol

import httpx

from src.server.pack_api.cache import get_cache_client

logger = logging.getLogger(__name__)

_FMP = "https://financialmodelingprep.com/stable"
_TIMEOUT = httpx.Timeout(15.0, connect=5.0)
_SYMBOL = re.compile(r"^[A-Z0-9.\-^=]{1,20}$")

#: How long each answer is kept: the calendar moves daily, a transcript never.
_TTL_CALENDAR = 6 * 3600
_TTL_DATES = 6 * 3600
_TTL_TRANSCRIPT = 30 * 86400
_TTL_SEARCH = 86400


class SourceMissing(RuntimeError):
    """No earnings data source is configured on this server."""


class SourceFailed(RuntimeError):
    """The source did not answer; the words say how."""


@dataclass(frozen=True)
class Company:
    symbol: str
    name: str
    exchange: str | None = None


@dataclass(frozen=True)
class EarningsEvent:
    symbol: str
    date: str
    eps_estimated: float | None = None
    eps_actual: float | None = None
    revenue_estimated: float | None = None
    revenue_actual: float | None = None


@dataclass(frozen=True)
class CallRef:
    symbol: str
    year: int
    quarter: int
    date: str | None

    @property
    def label(self) -> str:
        return f"Q{self.quarter} {self.year}"


class EarningsSource(Protocol):
    async def search(self, query: str) -> list[Company]: ...
    async def events(self, symbol: str) -> list[EarningsEvent]: ...
    async def calls(self, symbol: str) -> list[CallRef]: ...
    async def transcript(self, symbol: str, year: int, quarter: int) -> str | None: ...


def normalize_symbol(value: str) -> str:
    symbol = value.strip().upper()
    if not _SYMBOL.fullmatch(symbol):
        raise ValueError(f"{value!r} is not a ticker")
    return symbol


def _float(value: Any) -> float | None:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


class FMPEarnings:
    def __init__(self, api_key: str) -> None:
        self._key = api_key

    async def _get(self, path: str, params: dict[str, Any]) -> Any:
        try:
            async with httpx.AsyncClient(timeout=_TIMEOUT) as client:
                response = await client.get(f"{_FMP}/{path}", params={**params, "apikey": self._key})
        except httpx.HTTPError as e:
            raise SourceFailed(f"the earnings source could not be reached ({type(e).__name__})") from e
        if response.status_code in (401, 403):
            raise SourceFailed("the earnings source refused this server's key or plan")
        if response.status_code == 429:
            raise SourceFailed("the earnings source is rate limiting this server; try again shortly")
        if response.status_code >= 400:
            raise SourceFailed(f"the earnings source answered {response.status_code}")
        data = response.json()
        if isinstance(data, dict) and ("Error Message" in data or "error" in data):
            raise SourceFailed("the earnings source refused the request")
        return data

    async def _cached(self, key: str, ttl: int, read: Any) -> Any:
        cache = get_cache_client()
        try:
            hit = await cache.get(key)
        except Exception:  # noqa: BLE001 - a cache outage only costs a read
            hit = None
        if hit is not None:
            return hit
        value = await read()
        try:
            await cache.set(key, value, ttl=ttl)
        except Exception:  # noqa: BLE001
            logger.debug("calls.earnings.cache_set_failed", extra={"key": key})
        return value

    async def search(self, query: str) -> list[Company]:
        query = query.strip()[:40]
        if not query:
            return []

        async def read() -> list[dict[str, Any]]:
            rows = await self._get("search-symbol", {"query": query, "limit": 10})
            if not rows:
                rows = await self._get("search-name", {"query": query, "limit": 10})
            return [
                {"symbol": r.get("symbol"), "name": r.get("name") or r.get("symbol"),
                 "exchange": r.get("exchange") or r.get("exchangeShortName")}
                for r in rows or [] if r.get("symbol")
            ]

        rows = await self._cached(f"calls:search:{query.lower()}", _TTL_SEARCH, read)
        return [Company(**r) for r in rows]

    async def events(self, symbol: str) -> list[EarningsEvent]:
        async def read() -> list[dict[str, Any]]:
            rows = await self._get("earnings", {"symbol": symbol, "limit": 12})
            return [
                asdict(EarningsEvent(
                    symbol=symbol, date=str(r.get("date"))[:10],
                    eps_estimated=_float(r.get("epsEstimated")), eps_actual=_float(r.get("epsActual")),
                    revenue_estimated=_float(r.get("revenueEstimated")),
                    revenue_actual=_float(r.get("revenueActual")),
                ))
                for r in rows or [] if r.get("date")
            ]

        rows = await self._cached(f"calls:events:{symbol}", _TTL_CALENDAR, read)
        return [EarningsEvent(**r) for r in rows]

    async def calls(self, symbol: str) -> list[CallRef]:
        async def read() -> list[dict[str, Any]]:
            rows = await self._get("earning-call-transcript-dates", {"symbol": symbol})
            out = []
            for r in rows or []:
                try:
                    out.append({"symbol": symbol, "year": int(r.get("fiscalYear") or r["year"]),
                                "quarter": int(r["quarter"]), "date": (str(r.get("date"))[:10] or None)})
                except (KeyError, TypeError, ValueError):
                    continue
            return sorted(out, key=lambda c: (c["year"], c["quarter"]), reverse=True)

        rows = await self._cached(f"calls:dates:{symbol}", _TTL_DATES, read)
        return [CallRef(**r) for r in rows]

    async def transcript(self, symbol: str, year: int, quarter: int) -> str | None:
        async def read() -> str:
            rows = await self._get("earning-call-transcript", {"symbol": symbol, "year": year, "quarter": quarter})
            return "\n\n".join(str(r.get("content") or "") for r in rows or []).strip()

        text = await self._cached(f"calls:transcript:{symbol}:{year}:{quarter}", _TTL_TRANSCRIPT, read)
        return text or None


def source() -> EarningsSource:
    """This server's earnings source. Raises ``SourceMissing``."""
    key = os.getenv("FMP_API_KEY")
    if not key:
        raise SourceMissing("set FMP_API_KEY on the server to read earnings calls")
    return FMPEarnings(key)


async def upcoming(symbols: list[str], start: date, end: date) -> list[EarningsEvent]:
    """Each symbol's earnings dates within [start, end], soonest first.

    A symbol the source cannot answer for is left out rather than failing the
    calendar, so one delisted ticker does not blank a week.
    """
    src = source()
    found: list[EarningsEvent] = []
    for symbol in symbols:
        try:
            events = await src.events(symbol)
        except SourceFailed as e:
            logger.info("calls.earnings.symbol_failed", extra={"symbol": symbol, "error": str(e)})
            continue
        found.extend(e for e in events if start.isoformat() <= e.date <= end.isoformat())
    return sorted(found, key=lambda e: (e.date, e.symbol))
