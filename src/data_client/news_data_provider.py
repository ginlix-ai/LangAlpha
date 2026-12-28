"""Composite news data provider with per-market sequential fallback."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any

from .base import NewsDataSource
from .market_data_provider import market_matches, symbol_market
from .news_merge import merge_news

logger = logging.getLogger(__name__)


@dataclass(frozen=True, eq=False)
class NewsEntry:
    """One source of the chain and the markets whose tickers it is asked for."""

    name: str
    source: NewsDataSource
    markets: frozenset[str] = frozenset({"all"})


class NewsDataProvider:
    """Tries each news source in order, falling back on failure.

    A source answers a ticker it does not cover with an empty feed, which is no
    failure and would end the chain. So each ticker is asked only of the sources
    whose ``markets`` cover it, and a list spanning several is merged (``merge_news``).
    """

    def __init__(self, entries: list[NewsEntry]) -> None:
        self._entries = entries

    def led_by(self, entry: NewsEntry) -> NewsDataProvider:
        """This chain with *entry* asked first."""
        return NewsDataProvider([entry, *self._entries])

    async def get_news(self, **kwargs: Any) -> dict[str, Any]:
        tickers = kwargs.get("tickers")
        if not tickers:
            return await self._first(self._entries, kwargs)

        groups: dict[tuple[NewsEntry, ...], list[str]] = {}
        for ticker in tickers:
            market = symbol_market(ticker)
            covering = tuple(e for e in self._entries if market_matches(e.markets, market))
            if covering:
                groups.setdefault(covering, []).append(ticker)
            else:
                logger.debug("news.uncovered | ticker=%s market=%s", ticker, market)
        pages = await asyncio.gather(*(
            self._first(entries, {**kwargs, "tickers": group})
            for entries, group in groups.items()
        ), return_exceptions=True)
        # One market's outage costs the others' stories nothing (``_first`` logged
        # it). With no story to show, it must not read as a day with no news.
        failures = [p for p in pages if isinstance(p, BaseException)]
        pages = [p for p in pages if not isinstance(p, BaseException)]
        if failures and not any(page["results"] for page in pages):
            raise failures[0]
        if len(groups) == 1:
            return pages[0]

        merged = merge_news(
            [page["results"] for page in pages],
            tickers=tickers,
            limit=kwargs.get("limit") or 20,
            newest_first=(kwargs.get("order") or "").lower() != "asc",
        )
        # A cursor belongs to one source, so a merged feed has none.
        return {"results": merged, "count": len(merged), "next_cursor": None}

    async def _first(
        self, entries: list[NewsEntry] | tuple[NewsEntry, ...], kwargs: dict[str, Any]
    ) -> dict[str, Any]:
        last_exc: Exception | None = None
        for entry in entries:
            try:
                page = await entry.source.get_news(**kwargs)
                if entry is not self._entries[0]:
                    # The next page is asked of the first source, which cannot
                    # read another one's cursor.
                    page = {**page, "next_cursor": None}
                return page
            except Exception as exc:
                logger.warning("news.fallback | source=%s err=%s", entry.name, exc)
                last_exc = exc
        raise last_exc  # type: ignore[misc]

    async def get_news_article(
        self, article_id: str, user_id: str | None = None
    ) -> dict[str, Any] | None:
        """Try each source until one returns the article."""
        for entry in self._entries:
            try:
                result = await entry.source.get_news_article(article_id, user_id=user_id)
                if result is not None:
                    return result
            except Exception as exc:
                logger.warning("news.article_fallback | source=%s err=%s", entry.name, exc)
        return None

    async def close(self) -> None:
        for entry in self._entries:
            try:
                await entry.source.close()
            except Exception:
                logger.warning("news.close | source=%s failed", entry.name, exc_info=True)

    @property
    def source_names(self) -> list[str]:
        return [entry.name for entry in self._entries]
