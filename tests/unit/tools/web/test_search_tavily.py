"""How a SearchRequest reaches Tavily's /search body, and what comes back.

Response rows follow the API's live shape (RFC 1123 ``published_date``,
chunks joined with ``[...]``).
"""

import pytest

from src.tools.web import search
from src.tools.web.providers import tavily
from src.tools.web.types import SearchRequest, WebErrorType, WebToolError

REPLY = {
    "request_id": "req-1",
    "results": [
        {"title": "A", "url": "https://a.example/x", "content": "first [...] more",
         "score": 0.8, "published_date": "Wed, 28 Oct 2026 00:00:00 GMT",
         "favicon": "https://a.example/favicon.ico"},
        {"title": "B", "url": "https://b.example/y", "content": "second",
         "published_date": "Wed, 28 Oct 2026 18:00:18 GMT"},
        {"title": "C", "url": "https://c.example/z", "content": "third", "published_date": None},
    ],
}


@pytest.mark.asyncio
async def test_filters_map_to_the_api(vendor):
    api = vendor(tavily, REPLY)
    response = await tavily.search_adapter.search(
        SearchRequest(
            query="q",
            max_results=50,
            start_date="2026-10-01",
            end_date="2026-10-31",
            include_domains=("sec.gov", "cnbc.com/2026"),
            exclude_domains=("yahoo.com",),
            country="JP",
            language="ja",
        ),
        {"search_depth": "advanced"},
    )
    call = api.calls[0]
    body = call["body"]
    assert call["url"] == "https://api.tavily.com/search"
    assert call["headers"] == {"Authorization": "Bearer test-key"}
    assert body["search_depth"] == "advanced"
    assert body["chunks_per_source"] == 2
    assert body["max_results"] == 20
    assert body["topic"] == "general"
    assert body["include_published_date"] is True
    assert (body["start_date"], body["end_date"]) == ("2026-10-01", "2026-10-31")
    assert body["filter_by_published_date"] is True
    assert "time_range" not in body
    assert body["include_domains"] == ["sec.gov", "cnbc.com/2026"]
    assert body["exclude_domains"] == ["yahoo.com"]
    assert body["country"] == "japan"
    assert (body["language"], body["filter_by_language"]) == ("ja", True)
    assert "include_images" not in body
    assert response.ignored == ()
    assert response.search_type == "advanced"
    assert response.ui == {"request_id": "req-1"}


@pytest.mark.asyncio
async def test_results_carry_dates(vendor):
    api = vendor(tavily, REPLY)
    response = await tavily.search_adapter.search(SearchRequest(query="q"), {})
    first, second, third = response.results
    assert first.published_date == "2026-10-28"
    assert second.published_date == "2026-10-28T18:00:18+00:00"
    assert third.published_date is None
    assert first.favicon == "https://a.example/favicon.ico"
    assert first.as_dict() == {
        "type": "page", "title": "A", "url": "https://a.example/x",
        "content": "first [...] more", "date": "2026-10-28",
    }
    body = api.body
    assert body["search_depth"] == "basic"
    assert body["chunks_per_source"] == 3
    assert "filter_by_published_date" not in body


@pytest.mark.asyncio
async def test_hour_asks_for_a_day(real_engines, vendor):
    real_engines(default="tavily")
    api = vendor(tavily, REPLY)
    response, _, _ = await search.run_search(SearchRequest(query="q", time_range="h"), "tavily")
    assert api.body["time_range"] == "day"
    assert api.body["filter_by_published_date"] is True
    assert search.HOUR_WIDENED in response.notes


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("req", "depth"),
    [
        (SearchRequest(query="q", topic="news", country="JP"), "basic"),  # news takes no country
        (SearchRequest(query="q", country="JP"), "fast"),  # fast refuses country with a 400
        (SearchRequest(query="q", country="HK"), "basic"),  # not in the API's list
    ],
)
async def test_country_reported_where_the_api_cannot_take_it(vendor, req, depth):
    api = vendor(tavily, REPLY)
    response = await tavily.search_adapter.search(req, {"search_depth": depth})
    assert "country" not in api.body
    assert response.ignored == ("country",)


@pytest.mark.asyncio
async def test_ultra_fast_takes_no_chunk_count(vendor):
    api = vendor(tavily, REPLY)
    await tavily.search_adapter.search(
        SearchRequest(query="q", topic="news", time_range="w"), {"search_depth": "ultra-fast"}
    )
    assert "chunks_per_source" not in api.body
    assert (api.body["topic"], api.body["time_range"]) == ("news", "week")


@pytest.mark.asyncio
async def test_a_response_without_results_is_a_provider_error(vendor):
    vendor(tavily, {"request_id": "r"})
    with pytest.raises(WebToolError) as raised:
        await tavily.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.asyncio
async def test_missing_key_is_retryable(monkeypatch):
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    with pytest.raises(WebToolError) as raised:
        await tavily.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.retryable
