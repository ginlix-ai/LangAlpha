"""Unit tests for NewsCacheService's by-id lookup.

Each cached list's articles are also written one per key, so a lookup by id is
a single GET and never walks the keyspace.
"""

from __future__ import annotations

import pytest

from src.server.services.cache.news_cache_service import (
    NewsCacheService,
    news_article_key,
)

_GET_CACHE = "src.server.services.cache.news_cache_service.get_cache_client"


class _StubCache:
    """In-memory stand-in for RedisCacheClient (values are decoded dicts)."""

    def __init__(self) -> None:
        self.store: dict[str, dict] = {}
        self.ttls: dict[str, int | None] = {}
        self.gets: list[str] = []

    async def scan_keys(self, pattern: str) -> list[str]:
        raise AssertionError("a by-id lookup must not scan the keyspace")

    async def get(self, key: str):
        self.gets.append(key)
        return self.store.get(key)

    async def set_many(self, items) -> bool:
        for key, value, ttl in items:
            self.store[key] = value
            self.ttls[key] = ttl
        return True


@pytest.mark.asyncio
async def test_cached_list_articles_resolve_by_id_in_one_read(monkeypatch):
    article = {"id": "abc", "title": "Top story", "article_url": "https://x/a"}
    cache = _StubCache()
    monkeypatch.setattr(_GET_CACHE, lambda: cache)
    svc = NewsCacheService()

    await svc.set({"results": [{"id": "zzz"}, article]}, provider="tickertick", limit=50)
    found = await svc.get_article_by_id("abc")

    assert found == article
    assert cache.gets == [news_article_key("abc")]
    assert cache.ttls[news_article_key("abc")] == cache.ttls["news:tickertick:general:50"]


@pytest.mark.asyncio
async def test_a_shorter_lived_list_does_not_shorten_an_articles_by_id_lifetime(monkeypatch):
    from src.server.services.cache import news_cache_service as mod

    article = {"id": "abc", "title": "Top story"}
    cache = _StubCache()
    monkeypatch.setattr(_GET_CACHE, lambda: cache)
    svc = NewsCacheService()

    await svc.set({"results": [article]}, limit=20)
    await svc.set({"results": [article]}, tickers=["AAPL"], limit=20)

    assert cache.ttls[news_article_key("abc")] == max(mod._GENERAL_TTL, mod._TICKER_TTL)
    assert await svc.get_article_by_id("abc") == article


@pytest.mark.asyncio
async def test_get_article_by_id_miss_returns_none(monkeypatch):
    cache = _StubCache()
    monkeypatch.setattr(_GET_CACHE, lambda: cache)
    await NewsCacheService().set({"results": [{"id": "zzz"}]}, limit=20)

    assert await NewsCacheService().get_article_by_id("abc") is None


@pytest.mark.asyncio
async def test_oversized_id_is_not_looked_up(monkeypatch):
    cache = _StubCache()
    monkeypatch.setattr(_GET_CACHE, lambda: cache)

    assert await NewsCacheService().get_article_by_id("a" * 1000) is None
    assert cache.gets == []


@pytest.mark.asyncio
async def test_lock_helpers_degrade_when_client_unavailable(monkeypatch):
    # get_cache_client() blowing up (e.g. pool not ready on a cold start) must
    # not propagate: acquire_lock returns None so the single-flight leader falls
    # back to a direct fetch instead of 500-ing every concurrent waiter, and
    # release_lock stays a no-op.
    def _boom():
        raise RuntimeError("cache client unavailable")

    monkeypatch.setattr(_GET_CACHE, _boom)
    svc = NewsCacheService()
    assert await svc.acquire_lock("newslock:k", "tok", 30_000) is None
    await svc.release_lock("newslock:k", "tok")  # must not raise
