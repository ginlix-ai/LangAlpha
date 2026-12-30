"""NewsDataSource implementation backed by yfinance.

Free fallback provider — used when both LangAlpha Data and FMP are unavailable.
"""

from __future__ import annotations

import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

from ..news_merge import in_window, merge_news
from .yahoo import yahoo_symbol_search, yahoo_ticker

logger = logging.getLogger(__name__)


_DEFAULT_NEWS_TICKERS = ["SPY", "QQQ", "AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "TSLA"]

# Shared by every request, so many long lists at once still ask Yahoo for only
# this many symbols at a time.
_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="yahoo-news")

# How long one request waits for its symbols. Fifty answer in about two seconds;
# a hung Yahoo holds each lookup for up to a minute.
_DEADLINE_S = 10.0

# Yahoo lists the newest and filters by nothing, so a window or oldest first is
# cut from this many of them.
_SCAN = 50


def _normalize(item: dict[str, Any], symbol: str) -> dict[str, Any] | None:
    # yfinance >= 0.2.31 nests data under 'content'
    content = item.get("content", item)
    title = content.get("title")
    uuid = item.get("id") or item.get("uuid") or content.get("id") or ""
    if not title or not uuid:
        return None

    # Publish time: ISO string in new format, epoch int in old
    publish_time = content.get("pubDate") or content.get("displayTime")
    if not publish_time:
        raw_ts = content.get("providerPublishTime")
        if raw_ts and isinstance(raw_ts, (int, float)):
            publish_time = datetime.fromtimestamp(raw_ts, tz=timezone.utc).isoformat()

    # Publisher name
    provider = content.get("provider")
    publisher = (
        provider.get("displayName", "") if isinstance(provider, dict)
        else content.get("publisher", "")
    )

    # Article URL
    canonical = content.get("canonicalUrl")
    article_url = (
        canonical.get("url") if isinstance(canonical, dict)
        else content.get("link")
    )

    # Thumbnail
    thumbnail = content.get("thumbnail")
    image_url = None
    if isinstance(thumbnail, dict):
        resolutions = thumbnail.get("resolutions", [])
        if resolutions and isinstance(resolutions[0], dict):
            image_url = resolutions[0].get("url")

    return {
        "id": uuid,
        "title": title,
        "text": None,
        "article_url": article_url,
        "published_at": publish_time or "",
        "source": {
            "name": publisher,
            "logo_url": None,
            "homepage_url": None,
            "favicon_url": None,
        },
        "tickers": [symbol],
        "image_url": image_url,
        "author": None,
        "description": content.get("summary") or content.get("description"),
        "keywords": [],
        "sentiments": [],
    }


def _symbol_news(symbol: str, limit: int, give_up_at: float) -> list[dict[str, Any]]:
    news: list[dict[str, Any]] = []
    feed_failure: Exception | None = None
    try:
        news = yahoo_ticker(symbol).get_news(count=limit)
    except Exception as exc:
        feed_failure = exc
    if not news:
        left = give_up_at - time.monotonic()
        if left <= 0:  # nobody is waiting any more, and others want the thread
            raise feed_failure or TimeoutError("Yahoo news lookup")
        # Yahoo's per-ticker feed has gone dark before, which yfinance returns as
        # []. Search still answers then, though only for a code without a suffix.
        news = yahoo_symbol_search(
            symbol, news_count=limit, max_results=0, timeout=left
        ).news or []
        if feed_failure and not news:
            raise feed_failure  # search finding nothing does not say there is nothing
    return [a for item in news[:limit] if (a := _normalize(item, symbol))]


async def _fetch_news(
    tickers: list[str] | None,
    limit: int,
    published_after: str | None = None,
    published_before: str | None = None,
    order: str | None = None,
) -> dict[str, Any]:
    symbols = tickers if tickers else _DEFAULT_NEWS_TICKERS
    loop = asyncio.get_running_loop()
    newest_first = (order or "").lower() != "asc"
    whole_feed = published_after or published_before or not newest_first
    count = max(limit, _SCAN) if whole_feed else limit
    give_up_at = time.monotonic() + _DEADLINE_S
    lookups = [
        loop.run_in_executor(_pool, _symbol_news, symbol, count, give_up_at)
        for symbol in symbols
    ]
    try:
        done, _ = await asyncio.wait(lookups, timeout=_DEADLINE_S)
    finally:
        # One already running keeps its thread until Yahoo answers or times out;
        # one still queued leaves the queue to the other requests.
        for lookup in lookups:
            lookup.cancel()
    feeds: list[list[dict[str, Any]]] = []
    failures: list[BaseException] = []
    for symbol, lookup in zip(symbols, lookups):
        failure = lookup.exception() if lookup in done else TimeoutError("Yahoo news lookup")
        if failure is None:
            feeds.append(in_window(lookup.result(), published_after, published_before))
        else:
            logger.warning("yfinance.news.failed | symbol=%s", symbol, exc_info=failure)
            failures.append(failure)
    if failures and not any(feeds):
        raise failures[0]  # an outage, which must not read as a day with no news

    articles = merge_news(feeds, tickers=symbols, limit=limit, newest_first=newest_first)
    return {
        "results": articles,
        "count": len(articles),
        "next_cursor": None,
    }


class YFinanceNewsSource:
    """News data source backed by Yahoo Finance (yfinance library)."""

    async def get_news(
        self,
        tickers: list[str] | None = None,
        limit: int = 10,
        published_after: str | None = None,
        published_before: str | None = None,
        cursor: str | None = None,
        order: str | None = None,
        sort: str | None = None,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        # Publication time is the one sort there is, and the feed has no cursor.
        return await _fetch_news(tickers, limit, published_after, published_before, order)

    async def get_news_article(
        self,
        article_id: str,
        user_id: str | None = None,
    ) -> dict[str, Any] | None:
        return None  # yfinance has no article detail endpoint

    async def close(self) -> None:
        pass
