"""DeepSeek search adapter (filters as query operators) and fetch adapter.

The vendor API is stubbed; fixtures use neutral placeholder hosts.
"""

import httpx
import pytest

from src.tools.web import search
from src.tools.web.providers import deepseek
from src.tools.web.types import FetchRequest, SearchRequest, WebErrorType, WebToolError


@pytest.mark.asyncio
async def test_filters_ride_in_the_query(vendor):
    api = vendor(deepseek, {"results": []})
    req = SearchRequest(
        query="q " * 100,  # past the old 128-char cap; the API takes 10,000
        start_date="2026-01-01", end_date="2026-02-01",
        include_domains=("a.example", "b.example/path"), exclude_domains=("c.example",),
        language="ja",
    )
    await deepseek.search_adapter.search(req, {})
    assert api.calls[0]["headers"] == {"Authorization": "Bearer test-key"}
    assert api.body["query"] == (
        f"{req.query} after:2026-01-01 before:2026-02-01 "
        "(site:a.example OR site:b.example/path) -site:c.example lang:ja"
    )
    assert api.body["count"] == 10


@pytest.mark.asyncio
async def test_time_range_becomes_an_after_date_in_beijing(vendor, frozen_now):
    api = vendor(deepseek, {"results": []})
    await deepseek.search_adapter.search(SearchRequest(query="q", time_range="w"), {})
    # Frozen at 2026-12-16 20:00 UTC, which is the 17th in Beijing.
    assert api.body["query"] == "q after:2026-12-10"


@pytest.mark.asyncio
async def test_the_last_hour_asks_for_the_last_day(real_engines, vendor, frozen_now):
    real_engines(default="deepseek")
    api = vendor(deepseek, {"results": []})
    response, _, _ = await search.run_search(SearchRequest(query="q", time_range="h"), "deepseek")
    # 04:00 on the 17th in Beijing: an hour back is still the 17th, which
    # would cover four hours, not the day the note promises.
    assert api.body["query"] == "q after:2026-12-16"
    assert search.HOUR_WIDENED in response.notes


@pytest.mark.asyncio
async def test_unsupported_filters_stay_out_of_the_query(vendor):
    api = vendor(deepseek, {"results": []})
    await deepseek.search_adapter.search(SearchRequest(query="q", topic="news", country="US"), {})
    assert api.body["query"] == "q"


@pytest.mark.asyncio
async def test_passages_collapse_to_one_result_per_page(vendor):
    vendor(deepseek, {"results": [
        {"title": "A", "url": "https://a.example/p#1", "summary": "first",
         "date": "2026-10-27T16:00:00+00:00", "site_name": "A"},
        {"title": "A", "url": "https://a.example/p#2", "summary": "second"},
        {"title": "B", "url": "https://b.example/q", "summary": "s",
         "date": "2026-10-27T03:30:00+00:00"},
    ]})
    resp = await deepseek.search_adapter.search(SearchRequest(query="q"), {})
    assert [r.url for r in resp.results] == ["https://a.example/p", "https://b.example/q"]
    assert resp.results[0].content == "first"
    assert resp.results[0].published_date == "2026-10-28"
    assert resp.results[1].published_date == "2026-10-27T11:30:00+08:00"
    assert resp.results[0].source == "A"


@pytest.mark.asyncio
async def test_only_a_search_with_results_is_billed(vendor):
    vendor(deepseek, {"results": []}, {"results": [{"title": "A", "url": "https://a.example/"}]})
    assert (await deepseek.search_adapter.search(SearchRequest(query="q"), {})).billed is False
    assert (await deepseek.search_adapter.search(SearchRequest(query="q"), {})).billed is True


@pytest.mark.asyncio
async def test_a_response_without_results_is_a_provider_error(vendor):
    vendor(deepseek, {"error": "x"})
    with pytest.raises(WebToolError) as raised:
        await deepseek.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.asyncio
async def test_fetch_maps_page_and_per_url_errors(monkeypatch):
    monkeypatch.setenv("DEEPSEEK_API_KEY", "test-key")

    async def fake(method, url, *, json_body, **kwargs):
        if json_body["url"].endswith("missing"):
            request = httpx.Request("POST", url)
            raise httpx.HTTPStatusError(
                "404", request=request, response=httpx.Response(404, request=request)
            )
        return {"title": "T", "content": "# Page\n\nBody text here."}

    monkeypatch.setattr(deepseek, "request_json", fake)
    resp = await deepseek.DeepSeekFetchAdapter().fetch(
        FetchRequest(urls=["https://a.example/ok", "https://a.example/missing"]), {}
    )
    ok, missing = resp.results
    assert ok.ok and ok.title == "T"
    assert missing.error.type is WebErrorType.EMPTY


@pytest.mark.asyncio
async def test_fetch_without_key_is_retryable(monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    resp = await deepseek.DeepSeekFetchAdapter().fetch(FetchRequest(urls=["https://a.example/"]), {})
    assert resp.results[0].error.retryable
