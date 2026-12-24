"""Bocha search adapter: the request built from a SearchRequest, and the response mapped back.

The vendor API is stubbed; fixtures use neutral placeholder hosts.
"""

import json

import httpx
import pytest

from src.tools.web import search
from src.tools.web.providers import bocha
from src.tools.web.types import SearchRequest, WebErrorType, WebToolError


def _page(url: str, summary: str = "text", **extra):
    return {"name": "Title", "url": url, "summary": summary, "siteName": "Site", **extra}


def _ai(pages, cards=()):
    messages = [{"content_type": "webpage", "content": json.dumps({"value": pages})}]
    messages += [{"content_type": kind, "content": json.dumps(items)} for kind, items in cards]
    return {"code": 200, "log_id": "log", "messages": messages}


def _web(pages):
    return {"code": 200, "data": {"webPages": {"value": pages}}}


def _endpoint(call):
    return call["url"].rsplit("/", 1)[1]


@pytest.mark.asyncio
async def test_default_is_ai_search_with_freshness_bucket_and_hosts(vendor):
    api = vendor(bocha, _ai([_page("https://a.example/x", datePublished="2026-10-28T08:00:00+08:00")]))
    req = SearchRequest(query="q", time_range="w", include_domains=("a.example",))
    resp = await bocha.search_adapter.search(req, {})
    assert _endpoint(api.calls[0]) == "ai-search"
    assert api.calls[0]["headers"] == {"Authorization": "Bearer test-key"}
    assert api.body == {
        "query": "q", "count": 10, "include": "a.example",
        "answer": False, "stream": False, "freshness": "oneWeek",
    }
    assert resp.search_type == "ai-search"
    assert resp.results[0].source == "Site"
    assert resp.results[0].published_date == "2026-10-28T08:00:00+08:00"


@pytest.mark.asyncio
async def test_date_bound_uses_web_search_with_both_ends(vendor, frozen_now):
    api = vendor(bocha, _web([]))
    req = SearchRequest(
        query="q", start_date="2026-01-01", exclude_domains=("b.example", "c.example/blog"),
    )
    await bocha.search_adapter.search(req, {})
    assert _endpoint(api.calls[0]) == "web-search"
    # Today in Beijing, a day ahead of UTC at the frozen time.
    assert api.body["freshness"] == "2026-01-01..2026-12-17"
    assert api.body["summary"] is True
    # A host/path exclusion is enforced by the service, never widened to its host.
    assert api.body["exclude"] == "b.example"

    await bocha.search_adapter.search(SearchRequest(query="q", end_date="2025-06-30"), {})
    assert api.body["freshness"] == "1990-01-01..2025-06-30"


@pytest.mark.asyncio
async def test_sites_it_cannot_filter_ask_for_a_larger_page(vendor):
    api = vendor(bocha, _ai([
        _page("https://www.b.example/x"),
        _page("https://a.example/news/1"),
        _page("https://a.example/blog/1"),
        _page("https://c.example/y"),
        _page("https://c.example/z"),
    ]))
    req = SearchRequest(
        query="q", max_results=2,
        include_domains=("a.example/news", "c.example"), exclude_domains=("b.example",),
    )
    resp = await bocha.search_adapter.search(req, {})
    assert _endpoint(api.calls[0]) == "ai-search"
    assert api.body["count"] == 6
    assert api.body["include"] == "a.example|c.example"
    assert "exclude" not in api.body
    finished = search._finish(req, bocha.search_adapter, resp)
    assert [r.url for r in finished.results] == ["https://a.example/news/1", "https://c.example/y"]
    assert finished.ignored == ()


@pytest.mark.asyncio
async def test_cards_and_urls(vendor):
    card = {"name": "Quote", "url": "https://q.example/1", "summary": "# price: 1"}
    vendor(bocha, _ai([_page("https://user@d.example/p")], [("stock_v2", [card])]))
    resp = await bocha.search_adapter.search(SearchRequest(query="q"), {})
    assert resp.results[0].url == "https://d.example/p"
    assert resp.extras == ({
        "type": "card", "kind": "stock_v2", "title": "Quote",
        "url": "https://q.example/1", "content": "# price: 1",
    },)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("req", "reply"),
    [
        (SearchRequest(query="q"), {"code": 200, "log_id": "l"}),
        (SearchRequest(query="q", end_date="2026-01-01"), {"code": 200, "data": {}}),
    ],
)
async def test_a_response_without_its_result_list_is_a_provider_error(vendor, req, reply):
    vendor(bocha, reply)
    with pytest.raises(WebToolError) as raised:
        await bocha.search_adapter.search(req, {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content",
    [
        pytest.param("{not json", id="not-json"),
        pytest.param(json.dumps({"other": []}), id="no-value"),
        pytest.param(json.dumps({"value": {"a": 1}}), id="value-not-a-list"),
        pytest.param(json.dumps([]), id="not-an-object"),
        pytest.param(None, id="no-content"),
    ],
)
async def test_an_unreadable_page_list_is_a_provider_error(vendor, content):
    vendor(bocha, {"code": 200, "messages": [{"content_type": "webpage", "content": content}]})
    with pytest.raises(WebToolError) as raised:
        await bocha.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.asyncio
async def test_an_empty_page_list_or_cards_alone_is_an_answer(vendor):
    vendor(bocha, _ai([]))
    resp = await bocha.search_adapter.search(SearchRequest(query="q"), {})
    assert resp.results == () and resp.extras == ()

    card = {"name": "FX", "url": "https://q.example/fx", "summary": "# rate: 7.1"}
    vendor(bocha, {"code": 200, "messages": [{"content_type": "exchange_v2", "content": json.dumps([card])}]})
    resp = await bocha.search_adapter.search(SearchRequest(query="q"), {})
    assert resp.results == ()
    assert [e["kind"] for e in resp.extras] == ["exchange_v2"]


@pytest.mark.asyncio
async def test_403_is_an_exhausted_balance(monkeypatch, http):
    monkeypatch.setenv("BOCHA_API_KEY", "test-key")
    http(lambda request: httpx.Response(403, json={"code": 403, "msg": "no money"}))
    with pytest.raises(WebToolError) as raised:
        await bocha.search_adapter.search(SearchRequest(query="q"), {})
    error = raised.value.error
    assert error.type is WebErrorType.BUDGET_EXCEEDED
    assert error.retryable and error.provider_fault


@pytest.mark.asyncio
async def test_business_error_code_raises(vendor):
    vendor(bocha, {"code": 500, "msg": "boom"})
    with pytest.raises(WebToolError) as raised:
        await bocha.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR
