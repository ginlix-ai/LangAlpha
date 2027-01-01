"""News data source backed by FMP (Financial Modeling Prep)."""

from __future__ import annotations

import hashlib
import logging
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from ..news_merge import in_window, instant
from .fmp_client import FMPClient

logger = logging.getLogger(__name__)

# FMP lists the newest first and returns at most this many at once, so a window
# or oldest first is cut from one full page.
_FULL_PAGE = 250

# The zone of FMP's times, which carry none, and of the days it filters by.
_NEW_YORK = ZoneInfo("America/New_York")


def _utc(text: str) -> str:
    try:
        at = datetime.fromisoformat(text)
    except ValueError:
        return text
    at = at if at.tzinfo else at.replace(tzinfo=_NEW_YORK)
    return at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _day(bound: str | None) -> str | None:
    at = instant(bound)
    return at and at.astimezone(_NEW_YORK).date().isoformat()


def _article_id(article: dict[str, Any]) -> str:
    """Derive a stable ID from the article URL (FMP doesn't provide one)."""
    url = article.get("url") or article.get("link") or ""
    return hashlib.sha256(url.encode()).hexdigest()[:16]


def _normalize_article(raw: dict[str, Any]) -> dict[str, Any]:
    """Map FMP article schema → common NewsArticle dict."""
    return {
        "id": _article_id(raw),
        "title": raw.get("title", ""),
        "author": None,
        "description": raw.get("text", raw.get("content", "")),
        "published_at": _utc(raw.get("publishedDate") or raw.get("date") or ""),
        "article_url": raw.get("url", raw.get("link", "")),
        "image_url": raw.get("image"),
        "source": {
            "name": raw.get("site", raw.get("publisher", raw.get("source", ""))),
            "logo_url": None,
            "homepage_url": None,
            "favicon_url": None,
        },
        "tickers": [raw["symbol"]] if raw.get("symbol") else [],
        "keywords": [],
        "sentiments": None,
    }


class FMPNewsSource:
    """Fetches news from FMP as a fallback provider."""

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
        oldest_first = (order or "").lower() == "asc"
        whole_page = published_after or published_before or oldest_first
        count = max(limit, _FULL_PAGE) if whole_page else limit
        async with FMPClient(shared_connections=True) as client:
            if tickers:
                raw = await client.get_stock_news(
                    tickers=",".join(tickers),
                    limit=count,
                    from_date=_day(published_after),
                    to_date=_day(published_before),
                )
            else:
                raw = await client.get_general_news(limit=count)

        articles = raw if isinstance(raw, list) else []
        results = in_window(
            [_normalize_article(a) for a in articles], published_after, published_before
        )
        results = (results[::-1] if oldest_first else results)[:limit]

        return {
            "results": results,
            "count": len(results),
            "next_cursor": None,  # FMP uses page-based; no cursor support
        }

    async def get_news_article(
        self, article_id: str, user_id: str | None = None
    ) -> dict[str, Any] | None:
        """Fetch recent articles and return the one matching *article_id*."""
        try:
            async with FMPClient(shared_connections=True) as client:
                raw = await client.get_general_news(limit=50)
            articles = raw if isinstance(raw, list) else []
            for a in articles:
                normalized = _normalize_article(a)
                if normalized["id"] == article_id:
                    return normalized
        except Exception:
            logger.warning("news.fmp.article_lookup_failed", exc_info=True)
        return None

    async def close(self) -> None:
        pass  # FMPClient is used as context manager per-request
