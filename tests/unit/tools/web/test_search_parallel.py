"""The Parallel /v1/search payload built from a SearchRequest, and what comes back."""

from datetime import datetime, timezone

import pytest

from src.tools.web import search
from src.tools.web.providers import _shared, parallel
from src.tools.web.types import SearchRequest, WebErrorType, WebToolError

EMPTY = {"results": []}


@pytest.mark.asyncio
async def test_every_filter_maps_to_its_native_field(vendor):
    api = vendor(parallel, EMPTY)
    req = SearchRequest(
        query="Toyota earnings", topic="news", start_date="2026-10-01", end_date="2026-10-31",
        include_domains=("reuters.com",), exclude_domains=("reuters.com/markets",),
        country="JP", language="ja",
    )
    resp = await parallel.search_adapter.search(req, {"mode": "basic"})

    body = api.body
    assert api.calls[0]["headers"] == {"x-api-key": "test-key"}
    assert body["search_queries"] == ["Toyota earnings"]
    assert body["objective"].startswith("Toyota earnings ")
    assert "news" in body["objective"] and "2026-10-31" in body["objective"]
    assert body["mode"] == "basic"
    assert body["max_chars_total"] == 10 * parallel._CHARS_PER_RESULT
    assert body["advanced_settings"] == {
        "max_results": 10,
        "location": "jp",
        "source_policy": {
            "include_domains": ["reuters.com"],
            "exclude_domains": ["reuters.com/markets"],
            "after_date": "2026-10-01",
        },
    }
    assert resp.ignored == ()
    assert search._finish(req, parallel.search_adapter, resp).ignored == ("topic", "language")


@pytest.mark.asyncio
async def test_a_plain_query_is_sent_once_and_whole(vendor):
    api = vendor(parallel, EMPTY)
    query = "what did the central bank say about rates " * 8
    await parallel.search_adapter.search(SearchRequest(query=query.strip(), max_results=50), {})
    assert api.body["search_queries"] == [query.strip()]
    assert "objective" not in api.body
    # Every result past ten is billed extra.
    assert api.body["advanced_settings"]["max_results"] == 10


@pytest.mark.asyncio
async def test_unlisted_country_is_steered_and_reported(vendor):
    api = vendor(parallel, EMPTY)
    resp = await parallel.search_adapter.search(SearchRequest(query="tax", country="VN"), {})
    assert "location" not in api.body["advanced_settings"]
    assert "code VN" in api.body["objective"]
    assert resp.ignored == ("country",)


@pytest.mark.asyncio
async def test_location_warning_reports_country(vendor):
    vendor(parallel, {"results": [], "warnings": [
        {"type": "input_validation_warning", "message": "Unsupported location 'jp'"},
    ]})
    resp = await parallel.search_adapter.search(SearchRequest(query="q", country="JP"), {})
    assert resp.ignored == ("country",)


@pytest.mark.asyncio
async def test_end_date_is_enforced_on_dated_results_and_not_reported_ignored(vendor):
    vendor(parallel, {"results": [
        {"url": "https://a.example/in", "excerpts": ["x", None], "publish_date": "2026-10-20"},
        {"url": "https://a.example/late", "excerpts": ["x"], "publish_date": "2026-11-02"},
        {"url": "https://a.example/undated", "excerpts": ["x"]},
    ]})
    req = SearchRequest(query="fomc", end_date="2026-10-31")
    resp = search._finish(req, parallel.search_adapter, await parallel.search_adapter.search(req, {}))
    assert [r.url for r in resp.results] == ["https://a.example/in", "https://a.example/undated"]
    assert resp.results[0].excerpts == ("x",)
    assert resp.ignored == ()


@pytest.mark.asyncio
async def test_a_response_without_results_is_a_provider_error(vendor):
    vendor(parallel, {"search_id": "s"})
    with pytest.raises(WebToolError) as raised:
        await parallel.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.parametrize(
    ("req", "mode"),
    [
        (SearchRequest(query="Nvidia revenue"), "turbo"),
        (SearchRequest(query="トヨタ 決算"), "turbo"),
        (SearchRequest(query="Toyota 決算", language="ja"), "turbo"),
        (SearchRequest(query="Toyota 決算"), "fast"),
        (SearchRequest(query="宁德时代 三季报"), "fast"),
        (SearchRequest(query="삼성전자 실적"), "fast"),
        (SearchRequest(query="Nvidia revenue", language="de"), "fast"),
        (SearchRequest(query="Nvidia", include_domains=("reuters.com/markets",)), "fast"),
    ],
)
@pytest.mark.asyncio
async def test_turbo_falls_back_to_fast_where_it_cannot_serve(vendor, req, mode):
    api = vendor(parallel, EMPTY)
    resp = await parallel.search_adapter.search(req, {"mode": "turbo"})
    assert api.body["mode"] == mode == resp.search_type


@pytest.mark.asyncio
async def test_the_last_hour_asks_for_the_last_day(real_engines, vendor, monkeypatch):
    early = datetime(2026, 12, 17, 0, 30, tzinfo=timezone.utc)
    monkeypatch.setattr(_shared, "_clock", lambda tz: early.astimezone(tz))
    real_engines(default="parallel")
    api = vendor(parallel, EMPTY)
    response, _, _ = await search.run_search(SearchRequest(query="q", time_range="h"), "parallel")
    # An hour back from 00:30 is still the 17th: thirty minutes, not a day.
    assert api.body["advanced_settings"]["source_policy"] == {"after_date": "2026-12-16"}
    assert search.HOUR_WIDENED in response.notes
