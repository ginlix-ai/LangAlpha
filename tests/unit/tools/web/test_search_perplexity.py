"""How a SearchRequest reaches Perplexity's /search body."""

import httpx
import pytest

from src.tools.web import search
from src.tools.web.providers import perplexity
from src.tools.web.types import FetchAttempt, SearchRequest, WebErrorType, WebToolError

REPLY = {"id": "r1", "results": [
    {"title": "A", "url": "https://a.example/x", "snippet": "first", "date": "2026-12-01"},
    {"title": "B", "url": "https://b.example/y", "snippet": "second"},
]}


@pytest.mark.asyncio
async def test_filters_map_to_the_api(vendor):
    api = vendor(perplexity, REPLY)
    response = await perplexity.search_adapter.search(
        SearchRequest(
            query="q",
            max_results=50,
            start_date="2026-09-01",
            end_date="2026-10-31",
            include_domains=("sec.gov",),
            exclude_domains=("bloomberg.com/opinion",),
            country="JP",
            language="zh",
        ),
        {"search_type": "fast"},
    )
    body = api.body
    assert api.calls[0]["headers"] == {"Authorization": "Bearer test-key", "X-Pplx-Integration": "langalpha"}
    assert body["search_type"] == "fast"
    assert body["max_results"] == 20
    assert body["search_after_date_filter"] == "09/01/2026"
    assert body["search_before_date_filter"] == "10/31/2026"
    assert "search_recency_filter" not in body
    assert body["search_domain_filter"] == ["sec.gov", "-bloomberg.com/opinion"]
    assert (body["country"], body["search_language_filter"]) == ("JP", ["zh"])
    assert [r.url for r in response.results] == ["https://a.example/x", "https://b.example/y"]
    assert response.results[0].published_date == "2026-12-01"
    assert response.ignored == ()


@pytest.mark.asyncio
async def test_recency(vendor):
    api = vendor(perplexity, REPLY)
    await perplexity.search_adapter.search(SearchRequest(query="q", time_range="w"), {})
    assert api.body["search_recency_filter"] == "week"
    assert api.body["search_type"] == "web"


@pytest.mark.asyncio
async def test_a_response_without_results_is_a_provider_error(vendor):
    vendor(perplexity, {"id": "r1", "error": "x"})
    with pytest.raises(WebToolError) as raised:
        await perplexity.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [
        [{"url": 123, "snippet": "x"}],
        [{"url": "https://a.com", "snippet": 123}],
    ],
)
async def test_a_malformed_result_fails_over_and_bills_only_the_engine_that_served(
    real_engines, http, rows
):
    tracker = real_engines("perplexity", "serper", default="serper")

    def handler(request):
        if request.url.host == "api.perplexity.ai":
            return httpx.Response(200, json={"id": "r1", "results": rows})
        return httpx.Response(200, json={"organic": [
            {"title": "B", "link": "https://b.example/", "snippet": "s"},
        ]})

    http(handler)
    response, _, attempts = await search.run_search(SearchRequest(query="q"), "perplexity")
    assert response.provider == "serper"
    assert attempts == [FetchAttempt("perplexity", "provider_error"), FetchAttempt("serper", "ok")]
    assert tracker.usage == {"SerperSearchTool": 1}
    assert search._breakers["perplexity"].failure_count == 1
