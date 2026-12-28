"""The news chain asks each ticker only of the sources that cover its market."""

from unittest.mock import AsyncMock

import pytest

from src.data_client.news_data_provider import NewsDataProvider, NewsEntry
from src.data_client.news_merge import merge_news


def _source(*articles):
    source = AsyncMock()
    source.get_news.return_value = {
        "results": list(articles), "count": len(articles), "next_cursor": "c",
    }
    return source


def _article(article_id, published_at, *tickers):
    return {"id": article_id, "published_at": published_at, "tickers": list(tickers)}


def _entry(name, source, *markets):
    return NewsEntry(name, source, frozenset(markets or {"all"}))


def _asked(source):
    return source.get_news.await_args.kwargs["tickers"]


@pytest.mark.asyncio
async def test_a_ticker_skips_the_sources_that_do_not_cover_its_market():
    us, everywhere = _source(), _source(_article("hk", "2026-12-27T00:00:00Z"))
    chain = NewsDataProvider([_entry("us", us, "us"), _entry("all", everywhere)])

    page = await chain.get_news(tickers=["1810.HK", "000001.SZ"], limit=5)

    us.get_news.assert_not_awaited()
    assert _asked(everywhere) == ["1810.HK", "000001.SZ"]
    assert [a["id"] for a in page["results"]] == ["hk"]


@pytest.mark.asyncio
async def test_a_mixed_list_is_split_and_merged_by_instant():
    us = _source(_article("us", "2026-12-27T01:00:00Z"))
    # 08:30 in Shanghai is 00:30Z: later as text, earlier in time.
    everywhere = _source(_article("cn", "2026-12-27T08:30:00+08:00"))
    chain = NewsDataProvider([_entry("us", us, "us"), _entry("all", everywhere)])

    page = await chain.get_news(tickers=["AAPL", "600519.SS"], limit=5)

    assert (_asked(us), _asked(everywhere)) == (["AAPL"], ["600519.SS"])
    assert [a["id"] for a in page["results"]] == ["us", "cn"]
    assert page["next_cursor"] is None


@pytest.mark.asyncio
async def test_a_busy_ticker_leaves_the_others_their_share():
    us = _source(*(_article(f"us{i}", f"2026-12-27T{23 - i:02}:00:00Z", "AAPL") for i in range(10)))
    everywhere = _source(
        *(_article(f"hk{i}", f"2026-12-2{6 - i}T00:00:00Z", "1810.HK") for i in range(5)),
        _article("cn", "2026-08-01T00:00:00Z", "000001.SZ"),
    )
    chain = NewsDataProvider([_entry("us", us, "us"), _entry("all", everywhere)])

    page = await chain.get_news(tickers=["AAPL", "1810.HK", "000001.SZ"], limit=6)

    assert [a["id"] for a in page["results"]] == ["us0", "us1", "us2", "hk0", "hk1", "cn"]


def test_a_share_is_kept_whatever_spelling_a_source_uses():
    feed = [
        _article("a1", "2026-12-27T02:00:00Z", "AAPL"),
        _article("a2", "2026-12-27T01:00:00Z", "AAPL"),
        _article("sh", "2026-12-01T00:00:00Z", "600519.SH"),
    ]
    merged = merge_news([feed], tickers=["AAPL", "600519.SS"], limit=2)
    assert [a["id"] for a in merged] == ["a1", "sh"]


@pytest.mark.asyncio
async def test_a_failing_leader_falls_back_to_the_chain():
    leader, chain_source = _source(), _source(_article("a", "2026-12-27T00:00:00Z"))
    leader.get_news.side_effect = RuntimeError("429")
    chain = NewsDataProvider([_entry("chain", chain_source)])

    page = await chain.led_by(_entry("lead", leader, "us")).get_news(tickers=["AAPL"], limit=5)

    assert [a["id"] for a in page["results"]] == ["a"]
    assert page["next_cursor"] is None  # the next page asks the leader, not this source


@pytest.mark.asyncio
async def test_one_market_failing_costs_the_others_nothing():
    us, everywhere = _source(_article("us", "2026-12-27T00:00:00Z")), _source()
    everywhere.get_news.side_effect = TimeoutError()
    chain = NewsDataProvider([_entry("us", us, "us"), _entry("hk", everywhere, "hk")])

    page = await chain.get_news(tickers=["AAPL", "1810.HK"], limit=5)
    assert [a["id"] for a in page["results"]] == ["us"]

    with pytest.raises(TimeoutError):
        await chain.get_news(tickers=["1810.HK"], limit=5)

    # Nor is an outage beside a market with no stories a day with no news.
    us.get_news.return_value = {"results": [], "count": 0, "next_cursor": None}
    with pytest.raises(TimeoutError):
        await chain.get_news(tickers=["AAPL", "1810.HK"], limit=5)


@pytest.mark.asyncio
async def test_a_story_two_markets_carry_keeps_both_tickers():
    us = _source(_article("same", "2026-12-27T00:00:00Z", "BABA"))
    hk = _source(_article("same", "2026-12-27T00:00:00Z", "9988.HK"))
    chain = NewsDataProvider([_entry("us", us, "us"), _entry("hk", hk, "hk")])

    page = await chain.get_news(tickers=["BABA", "9988.HK"], limit=5)

    assert [a["tickers"] for a in page["results"]] == [["BABA", "9988.HK"]]


@pytest.mark.asyncio
async def test_the_general_feed_ignores_markets():
    us = _source(_article("general", "2026-12-27T00:00:00Z"))
    page = await NewsDataProvider([_entry("us", us, "us")]).get_news(limit=5)
    assert page["next_cursor"] == "c"


@pytest.mark.asyncio
async def test_a_named_source_answers_alone_when_no_chain_can_be_built(monkeypatch):
    from src.data_client import registry

    source = _source(_article("a", "2026-12-27T00:00:00Z", "AAPL"))
    monkeypatch.setattr(registry, "get_news_source", AsyncMock(return_value=source))
    monkeypatch.setattr(
        registry, "get_news_data_provider", AsyncMock(side_effect=RuntimeError("no source"))
    )

    named = await registry.get_ticker_news_source("tickertick")
    page = await named.get_news(tickers=["AAPL"], limit=5)
    assert [a["id"] for a in page["results"]] == ["a"]

    # Alone, it is still asked only for the markets it covers.
    source.get_news.reset_mock()
    assert (await named.get_news(tickers=["1810.HK"], limit=5))["results"] == []
    source.get_news.assert_not_awaited()
