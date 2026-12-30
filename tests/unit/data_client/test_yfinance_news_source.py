"""yfinance news: search is the fallback when Ticker.news comes back empty."""

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

import pytest

from src.data_client.yfinance import news_source
from src.data_client.yfinance.news_source import _fetch_news

_SEARCH_ITEM = {
    "uuid": "abc",
    "title": "Headline",
    "publisher": "Wire",
    "link": "https://example.com/a",
    "providerPublishTime": 1700000000,
}


def _patched(ticker_news, search_news):
    ticker = MagicMock()
    ticker.get_news.return_value = ticker_news
    search = MagicMock()
    search.news = search_news
    return (
        patch("src.data_client.yfinance.yahoo.yf.Ticker", return_value=ticker),
        patch("src.data_client.yfinance.yahoo.yf.Search", return_value=search),
    )


@pytest.mark.asyncio
async def test_empty_ticker_news_falls_back_to_search():
    ticker_patch, search_patch = _patched([], [_SEARCH_ITEM])
    with ticker_patch, search_patch:
        result = await _fetch_news(["AAPL"], limit=5)
    assert result["count"] == 1
    article = result["results"][0]
    assert article["id"] == "abc"
    assert article["title"] == "Headline"
    assert article["article_url"] == "https://example.com/a"
    assert article["source"]["name"] == "Wire"
    assert article["published_at"].startswith("2023-11-14")
    assert article["tickers"] == ["AAPL"]


@pytest.mark.asyncio
async def test_ticker_news_wins_over_search():
    primary = {"id": "p1", "content": {"title": "Primary"}}
    ticker_patch, search_patch = _patched([primary], [_SEARCH_ITEM])
    with ticker_patch, search_patch as search:
        result = await _fetch_news(["AAPL"], limit=5)
    assert [a["id"] for a in result["results"]] == ["p1"]
    search.assert_not_called()


def _search_by_symbol(answers):
    """Yahoo's search, answering each symbol with its news or its exception."""
    def search(symbol, **_kwargs):
        if isinstance(answers[symbol], Exception):
            raise answers[symbol]
        return MagicMock(news=answers[symbol])

    return patch("src.data_client.yfinance.yahoo.yf.Search", side_effect=search)


@pytest.mark.asyncio
async def test_a_failing_symbol_costs_the_others_nothing():
    ticker_patch, _ = _patched([], [])
    with ticker_patch, _search_by_symbol({"AAPL": RuntimeError("down"), "MSFT": [_SEARCH_ITEM]}):
        result = await _fetch_news(["AAPL", "MSFT"], limit=5)
    assert [a["tickers"] for a in result["results"]] == [["MSFT"]]


@pytest.mark.asyncio
async def test_an_outage_is_an_error_not_an_empty_feed():
    ticker_patch, _ = _patched([], [])
    with ticker_patch, _search_by_symbol({"AAPL": RuntimeError("down"), "MSFT": []}):
        for symbols in (["AAPL"], ["AAPL", "MSFT"]):
            with pytest.raises(RuntimeError):
                await _fetch_news(symbols, limit=5)


@pytest.mark.asyncio
async def test_a_failed_feed_with_an_empty_search_is_an_error():
    """Search finds nothing by a suffixed code, so its silence proves nothing."""
    ticker_patch, search_patch = _patched([], [])
    with ticker_patch as ticker, search_patch:
        ticker.return_value.get_news.side_effect = TimeoutError()
        with pytest.raises(TimeoutError):
            await _fetch_news(["1810.HK"], limit=5)


@pytest.mark.asyncio
async def test_a_story_on_two_symbols_is_listed_once_naming_both():
    ticker_patch, search_patch = _patched([], [_SEARCH_ITEM])
    with ticker_patch, search_patch:
        result = await _fetch_news(["AAPL", "MSFT"], limit=5)
    assert [a["tickers"] for a in result["results"]] == [["AAPL", "MSFT"]]


@pytest.mark.asyncio
async def test_a_hung_lookup_is_left_behind_at_the_deadline(monkeypatch):
    release, asked = threading.Event(), []

    def lookup(symbol, _limit, _give_up_at):
        asked.append(symbol)
        if symbol != "MSFT":
            release.wait(10)
        return [{"id": symbol, "published_at": "", "tickers": [symbol]}]

    pool = ThreadPoolExecutor(max_workers=2)
    monkeypatch.setattr(news_source, "_pool", pool)
    monkeypatch.setattr(news_source, "_DEADLINE_S", 0.2)
    monkeypatch.setattr(news_source, "_symbol_news", lookup)
    try:
        # MSFT answers; the next two hang on both threads, so AMZN never starts.
        result = await _fetch_news(["MSFT", "AAPL", "TSLA", "AMZN"], limit=5)
        assert [a["id"] for a in result["results"]] == ["MSFT"]
        with pytest.raises(TimeoutError):
            await _fetch_news(["NVDA"], limit=5)
        await asyncio.sleep(0)  # the loop hands a cancel on to the pool a tick later
    finally:
        release.set()
        pool.shutdown()
    assert sorted(asked) == ["AAPL", "MSFT", "TSLA"]  # what was queued left the queue


@pytest.mark.asyncio
async def test_a_window_and_an_order_are_applied_here():
    """Yahoo filters by neither, and a wider list is read to cut the window from."""
    rows = [
        {**_SEARCH_ITEM, "uuid": day, "content": {"title": day, "pubDate": f"2026-12-{day}T12:00:00Z"}}
        for day in ("28", "19", "15", "11", "02")
    ]
    ticker_patch, search_patch = _patched(rows, [])
    with ticker_patch as ticker, search_patch:
        result = await _fetch_news(
            ["1810.HK"], 2, published_after="2026-12-10", published_before="2026-12-20", order="asc"
        )
    assert [a["title"] for a in result["results"]] == ["11", "15"]
    ticker.return_value.get_news.assert_called_once_with(count=50)


@pytest.mark.asyncio
async def test_an_outage_beside_stories_outside_the_window_is_an_outage():
    ticker_patch, _ = _patched([], [])
    late = {**_SEARCH_ITEM, "providerPublishTime": 1798416000}  # 2026-12-28
    with ticker_patch, _search_by_symbol({"AAPL": RuntimeError("down"), "MSFT": [late]}):
        with pytest.raises(RuntimeError):
            await _fetch_news(["AAPL", "MSFT"], 5, published_before="2026-12-20")


def test_a_lookup_past_its_deadline_skips_the_second_call():
    ticker_patch, search_patch = _patched([], [_SEARCH_ITEM])
    with ticker_patch, search_patch as search, pytest.raises(TimeoutError):
        news_source._symbol_news("AAPL", 5, give_up_at=0.0)
    search.assert_not_called()
