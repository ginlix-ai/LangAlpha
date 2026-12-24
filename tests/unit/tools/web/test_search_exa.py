"""The Exa /search payload built from a SearchRequest, and what comes back."""

import pytest

from src.tools.web.providers import exa
from src.tools.web.types import SearchRequest, WebErrorType, WebToolError

EMPTY = {"results": [], "costDollars": {"total": 0.007}}


@pytest.mark.asyncio
async def test_every_filter_maps_to_its_native_field(vendor):
    api = vendor(exa, EMPTY)
    req = SearchRequest(
        query="Toyota earnings", topic="news", start_date="2026-10-01", end_date="2026-10-31",
        include_domains=("reuters.com",), exclude_domains=("reuters.com/markets",),
        country="JP", language="ja",
    )
    await exa.search_adapter.search(req, {"search_type": "lite"})

    body = api.body
    assert api.calls[0]["headers"] == {"x-api-key": "test-key"}
    assert body["type"] == "lite"
    assert body["category"] == "news"
    assert body["startPublishedDate"] == "2026-10-01T00:00:00.000Z"
    assert body["endPublishedDate"] == "2026-10-31T23:59:59.999Z"
    assert body["includeDomains"] == ["reuters.com"]
    assert body["excludeDomains"] == ["reuters.com/markets"]
    assert body["userLocation"] == "JP"
    assert "code JP" in body["objective"] and "code ja" in body["objective"]
    assert body["contents"] == {"highlights": {"maxCharacters": exa._HIGHLIGHT_CHARS}}
    # Steered, not filtered.
    assert "language" not in exa.search_adapter.supports


@pytest.mark.asyncio
async def test_plain_query_sends_no_filters_and_at_most_ten_results(vendor):
    api = vendor(exa, EMPTY)
    resp = await exa.search_adapter.search(SearchRequest(query="nvidia", max_results=50), {})

    body = api.body
    assert body["type"] == "auto"
    # Every result past ten is billed extra.
    assert body["numResults"] == 10
    for key in ("category", "startPublishedDate", "endPublishedDate", "includeDomains",
                "excludeDomains", "userLocation", "objective"):
        assert key not in body
    assert resp.ui["cost_dollars"] == {"total": 0.007}


@pytest.mark.asyncio
async def test_time_range_becomes_a_start_date(vendor, frozen_now):
    api = vendor(exa, EMPTY)
    await exa.search_adapter.search(SearchRequest(query="fed", time_range="w"), {})
    assert api.body["startPublishedDate"] == "2026-12-09T20:00:00.000Z"


@pytest.mark.asyncio
async def test_highlights_are_the_result_content(vendor):
    vendor(exa, {"results": [{
        "title": "T", "url": "https://a.example/x", "highlights": ["one", None, "two"],
        "publishedDate": "2026-11-17T00:00:00.000Z", "author": "",
    }]})
    resp = await exa.search_adapter.search(SearchRequest(query="q"), {})
    (result,) = resp.results
    assert result.as_dict()["content"] == "one\n\ntwo"
    assert result.published_date == "2026-11-17"
    assert result.author is None


@pytest.mark.asyncio
async def test_a_response_without_results_is_a_provider_error(vendor):
    vendor(exa, {"requestId": "r"})
    with pytest.raises(WebToolError) as raised:
        await exa.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.parametrize(
    ("seconds", "hours"), [(None, None), (0, 0), (-1, -1), (600, 0), (7200, 2), (10**9, 720)]
)
def test_fetch_cache_age_in_hours(seconds, hours):
    assert exa._max_age_hours(seconds) == hours
