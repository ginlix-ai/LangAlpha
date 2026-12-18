"""How a SearchRequest reaches Serper's request, and what comes back.

Response rows follow the API's live shape: Google's display dates
("Oct 28, 2026", "3 days ago"), opaque ``google.com/goto`` links Google
substitutes for some results under ``site:``, no snippets on /news.
"""

from datetime import datetime, timezone

import httpx
import pytest

from src.tools.web import search
from src.tools.web.providers import serper
from src.tools.web.providers._shared import url_on_sites
from src.tools.web.types import SearchRequest, WebErrorType, WebToolError

ORGANIC = {
    "organic": [
        {"title": "A", "link": "https://www.cnbc.com/2026/10/02/a.html", "snippet": "first",
         "date": "Oct 2, 2026", "position": 1},
        {"title": "Leak", "link": "https://www.youtube.com/watch?v=x", "snippet": "video"},
        {"title": "Opaque", "link": "https://www.google.com/goto?url=CAES", "snippet": "s",
         "date": "3 days ago"},
        {"title": "B", "link": "https://www.reuters.com/markets/b", "snippet": "second",
         "date": "2 Oct 2025"},
    ],
    "topStories": [
        {"title": "S", "link": "https://www.cnbc.com/2026/12/10/s.html", "source": "CNBC",
         "date": "5 hours ago", "imageUrl": "https://img.example/s.jpg"},
    ],
    "knowledgeGraph": {"title": "NVIDIA", "type": "Company", "description": "Chips.",
                       "attributes": {"CEO": "Someone"}},
    "peopleAlsoAsk": [
        {"question": "Why?", "snippet": "Because.", "link": "https://www.cnbc.com/why"},
        {"question": "Elsewhere?", "snippet": "No.", "link": "https://other.example/q"},
    ],
    "relatedSearches": [{"query": "nvidia q3"}],
    "answerBox": {"answer": "42"},
    "credits": 1,
}

NEWS = {
    "news": [
        {"title": "N1", "link": "https://www.nbcnews.com/n1", "date": "1 week ago",
         "source": "NBC News", "imageUrl": "https://img.example/n1.jpg"},
        {"title": "N2", "link": "https://www.forbes.com/n2", "date": "2 days ago",
         "source": "Forbes"},
    ],
    "credits": 1,
}


@pytest.mark.asyncio
async def test_general_search_with_sites_dates_and_country(vendor, frozen_now):
    api = vendor(serper, ORGANIC)
    req = SearchRequest(
        query="Tesla deliveries",
        max_results=50,
        start_date="2026-10-01",
        end_date="2026-10-31",
        include_domains=("cnbc.com", "reuters.com/markets"),
        country="GB",
        language="ja",
    )
    response = await serper.search_adapter.search(req, {})
    call = api.calls[0]
    assert call["url"] == "https://google.serper.dev/search"
    assert call["headers"] == {"X-API-KEY": "test-key"}
    assert call["body"] == {
        "q": "Tesla deliveries (site:cnbc.com OR site:reuters.com/markets)",
        "num": 10,
        "hl": "en",
        "tbs": "cdr:1,cd_min:10/1/2026,cd_max:10/31/2026",
        "gl": "gb",
    }
    # Google's opaque redirects name no page and are dropped here.
    assert "https://www.google.com/goto?url=CAES" not in [r.url for r in response.results]
    story = response.results[-1]
    assert (story.result_type, story.source) == ("news", "CNBC")
    # Under a site filter, a knowledge graph and an answer box naming no page
    # cannot be checked and are dropped.
    assert [e["type"] for e in response.extras] == [
        "people_also_ask", "people_also_ask", "related_searches",
    ]
    assert response.ui["answer_box"] is None
    assert response.ui["knowledge_graph"] is None
    assert response.ui["related_searches"] == ["nvidia q3"]

    # site: lets the odd off-site page through and Google's date range leaks:
    # the search service enforces both.
    finished = search._finish(req, serper.search_adapter, response)
    assert [r.url for r in finished.results] == ["https://www.cnbc.com/2026/10/02/a.html"]
    assert finished.results[0].published_date == "2026-10-02"
    assert [e.get("question") for e in finished.extras if e["type"] == "people_also_ask"] == ["Why?"]
    assert finished.ignored == ("language",)
    # The panel shows only the stories the results kept: none in October here.
    assert finished.ui["top_stories"] == []


@pytest.mark.asyncio
async def test_without_site_filters_every_extra_is_kept(vendor):
    vendor(serper, ORGANIC)
    response = await serper.search_adapter.search(SearchRequest(query="q"), {})
    assert response.extras[0] == {
        "type": "knowledge_graph", "title": "NVIDIA", "entity_type": "Company",
        "description": "Chips.", "attributes": {"CEO": "Someone"},
    }
    assert response.ui["answer_box"] == {"answer": "42"}
    assert response.ui["knowledge_graph"]["title"] == "NVIDIA"


OFF_SITE_EXTRAS = {
    "organic": [{"title": "A", "link": "https://www.cnbc.com/a", "snippet": "first"}],
    "topStories": [{"title": "S", "link": "https://www.reuters.com/s", "source": "Reuters"}],
    "knowledgeGraph": {"title": "NVIDIA", "type": "Company", "website": "https://www.nvidia.com/",
                       "description": "Chips.", "descriptionLink": "https://en.wikipedia.org/wiki/Nvidia"},
    "answerBox": {"title": "NVIDIA", "snippet": "42", "link": "https://en.wikipedia.org/wiki/Nvidia"},
}


@pytest.mark.asyncio
async def test_extras_and_ui_fields_keep_to_the_sites_asked_for(vendor, real_engines):
    real_engines(default="serper")
    vendor(serper, OFF_SITE_EXTRAS)
    tool = search.get_web_search_tool(max_search_results=5, provider="serper")
    content, artifact = await tool.coroutine(query="q", include_domains=["cnbc.com"])
    assert [item["url"] for item in content] == ["https://www.cnbc.com/a"]
    assert [card["url"] for card in artifact["results"]] == ["https://www.cnbc.com/a"]
    assert artifact["answer_box"] is None
    assert artifact["knowledge_graph"] is None
    assert artifact["top_stories"] == []


@pytest.mark.asyncio
async def test_a_knowledge_graph_on_an_allowed_site_is_kept(vendor):
    vendor(serper, OFF_SITE_EXTRAS)
    req = SearchRequest(query="q", include_domains=("nvidia.com",))
    response = await serper.search_adapter.search(req, {})
    finished = search._finish(req, serper.search_adapter, response)
    assert [(e["type"], e["url"]) for e in finished.extras] == [
        ("knowledge_graph", "https://www.nvidia.com/"),
    ]
    assert response.ui["knowledge_graph"]["title"] == "NVIDIA"


@pytest.mark.asyncio
@pytest.mark.parametrize("sites", [
    {"include_domains": ("nvidia.com",)},
    {"exclude_domains": ("wikipedia.org",)},
])
async def test_a_description_from_an_off_site_source_is_dropped(vendor, sites):
    """The entity's own site passes, but its description came from Wikipedia."""
    vendor(serper, OFF_SITE_EXTRAS)
    req = SearchRequest(query="q", **sites)
    response = await serper.search_adapter.search(req, {})
    finished = search._finish(req, serper.search_adapter, response)
    (kg,) = [e for e in finished.extras if e["type"] == "knowledge_graph"]
    assert kg["url"] == "https://www.nvidia.com/"
    assert "description" not in kg and "description_link" not in kg
    ui_kg = response.ui["knowledge_graph"]
    assert ui_kg["website"] == "https://www.nvidia.com/"
    assert "description" not in ui_kg and "descriptionLink" not in ui_kg
    assert "wikipedia" not in repr(finished.extras) + repr(response.ui)


@pytest.mark.asyncio
async def test_an_exhausted_balance_is_out_of_credit_and_counts(real_engines, http):
    """Serper answers an empty balance with 400 "Not enough credits"."""
    real_engines("serper", default="serper")
    http(lambda request: httpx.Response(400, json={"message": "Not enough credits", "statusCode": 400}))
    tool = search.get_web_search_tool(max_search_results=5, provider="serper")
    content, _ = await tool.coroutine(query="q")
    assert content == (
        "Web search failed: Serper is out of credit. "
        "Retrying will not help: tell the user web search is unavailable."
    )
    for leaked in ("Not enough credits", "budget_exceeded", "HTTP", "400"):
        assert leaked not in content
    assert search._breakers["serper"].failure_count == 1


@pytest.mark.asyncio
async def test_another_400_is_a_refused_request_that_does_not_count(real_engines, http):
    real_engines("serper", default="serper")
    http(lambda request: httpx.Response(400, json={"message": "Query too long", "statusCode": 400}))
    with pytest.raises(WebToolError) as raised:
        await serper.search_adapter.search(SearchRequest(query="q"), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR
    tool = search.get_web_search_tool(max_search_results=5, provider="serper")
    content, _ = await tool.coroutine(query="q")
    assert content == (
        "Web search failed: Serper refused this request. "
        "A shorter or simpler query may work; the same one will not."
    )
    assert search._breakers["serper"].failure_count == 0


@pytest.mark.asyncio
async def test_open_ended_date_and_exclusions(vendor):
    api = vendor(serper, ORGANIC)
    await serper.search_adapter.search(
        SearchRequest(query="q", start_date="2026-12-01", exclude_domains=("yahoo.com",)), {}
    )
    assert api.body["tbs"] == "cdr:1,cd_min:12/1/2026"
    assert api.body["q"] == "q -site:yahoo.com"
    assert "gl" not in api.body


@pytest.mark.asyncio
async def test_news_uses_the_news_endpoint_without_operators(vendor):
    api = vendor(serper, NEWS)
    req = SearchRequest(query="Fed", topic="news", time_range="w", exclude_domains=("forbes.com",))
    response = await serper.search_adapter.search(req, {})
    call = api.calls[0]
    assert call["url"] == "https://google.serper.dev/news"
    # Any site: operator breaks /news, so exclusions are applied to the rows.
    assert call["body"] == {"q": "Fed", "num": 10, "hl": "en", "tbs": "qdr:w"}
    finished = search._finish(req, serper.search_adapter, response)
    assert [r.url for r in finished.results] == ["https://www.nbcnews.com/n1"]
    hit = finished.results[0]
    assert (hit.result_type, hit.source, hit.content) == ("news", "NBC News", "")
    # Google rounds weeks; that date stays as Google wrote it.
    assert hit.published_date == "1 week ago"
    assert finished.search_type == "news"
    assert finished.ignored == ()


@pytest.mark.asyncio
async def test_news_kept_to_named_sites_searches_the_web(vendor):
    api = vendor(serper, ORGANIC)
    response = await serper.search_adapter.search(
        SearchRequest(query="Fed", topic="news", include_domains=("cnbc.com",)), {}
    )
    assert api.calls[0]["url"] == "https://google.serper.dev/search"
    assert api.body["q"] == "Fed site:cnbc.com"
    assert response.ignored == ("topic",)


@pytest.mark.asyncio
@pytest.mark.parametrize(("topic", "reply"), [("general", NEWS), ("news", ORGANIC)])
async def test_a_response_without_its_result_list_is_a_provider_error(vendor, topic, reply):
    vendor(serper, reply)
    with pytest.raises(WebToolError) as raised:
        await serper.search_adapter.search(SearchRequest(query="q", topic=topic), {})
    assert raised.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Oct 28, 2026", "2026-10-28"),
        ("2 Oct 2025", "2025-10-02"),
        ("2025/02/04", "2025-02-04"),
        ("3 days ago", "2026-12-14"),
        ("5 hours ago", "2026-12-16T19:10:00+00:00"),
        ("5 minutes ago", "2026-12-17T00:05:00+00:00"),
        ("17 minutes ago", "2026-12-16T23:53:00+00:00"),
        ("1 week ago", "1 week ago"),
        ("", None),
        (None, None),
    ],
)
def test_dates(raw, expected):
    now = datetime(2026, 12, 17, 0, 10, tzinfo=timezone.utc)
    assert serper._date(raw, now) == expected


@pytest.mark.parametrize(
    ("url", "domains", "expected"),
    [
        ("https://www.cnbc.com/a", ("cnbc.com",), True),
        ("https://markets.cnbc.com/a", ("cnbc.com",), True),
        ("https://notcnbc.com/a", ("cnbc.com",), False),
        ("https://www.reuters.com/markets/us/x", ("reuters.com/markets",), True),
        ("https://www.reuters.com/marketsfoo", ("reuters.com/markets",), False),
        ("https://www.reuters.com/world/x", ("reuters.com/markets",), False),
        ("https://WWW.SEC.gov/Archives/edgar/x", ("sec.gov/Archives",), True),
        ("https://www.sec.gov/archives/edgar/x", ("sec.gov/Archives",), False),
    ],
)
def test_domain_match(url, domains, expected):
    assert url_on_sites(url, domains) is expected


@pytest.mark.asyncio
async def test_a_date_bounded_search_leaves_out_todays_answer_box_and_knowledge_graph(vendor):
    vendor(serper, OFF_SITE_EXTRAS)
    req = SearchRequest(query="q", start_date="2025-01-01", end_date="2025-03-31")
    response = await serper.search_adapter.search(req, {})
    assert [e["type"] for e in response.extras if e["type"] == "knowledge_graph"] == []
    assert response.ui["answer_box"] is None
    assert response.ui["knowledge_graph"] is None


@pytest.mark.asyncio
async def test_top_stories_reach_the_panel_on_an_undated_search(vendor):
    vendor(serper, {
        "organic": [],
        "topStories": [{"title": "S", "link": "https://www.reuters.com/s", "source": "Reuters",
                        "imageUrl": "https://img.example/s.jpg"}],
    })
    response = await serper.search_adapter.search(SearchRequest(query="q"), {})
    assert response.ui["top_stories"][0]["image_url"] == "https://img.example/s.jpg"


@pytest.mark.parametrize(
    "url, redirect",
    [
        ("https://www.google.com/url?q=x", True),
        ("https://google.com/goto?x", True),
        ("https://notgoogle.com/url", False),
        ("https://www.google.com/search", False),
    ],
)
def test_only_googles_own_redirects_count(url, redirect):
    assert serper._redirect(url) is redirect


@pytest.mark.asyncio
async def test_the_panel_keeps_only_the_top_stories_the_results_kept(vendor, monkeypatch):
    from datetime import datetime, timezone

    from src.tools.web.providers import _shared

    now = datetime(2026, 12, 16, 20, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(_shared, "_clock", lambda tz: now.astimezone(tz))
    vendor(serper, {
        "organic": [],
        "topStories": [
            {"title": "Fresh", "link": "https://www.reuters.com/fresh", "date": "10 minutes ago"},
            {"title": "Stale", "link": "https://www.reuters.com/stale", "date": "5 hours ago"},
            {"title": "Redirect", "link": "https://www.google.com/url?q=x", "date": "5 minutes ago"},
        ],
    })
    req = SearchRequest(query="q", time_range="h")
    response = await serper.search_adapter.search(req, {})
    finished = search._finish(req, serper.search_adapter, response)
    assert [s["url"] for s in finished.ui["top_stories"]] == ["https://www.reuters.com/fresh"]


@pytest.mark.asyncio
async def test_the_panel_shows_a_returned_story_once_and_none_past_the_count(vendor):
    vendor(serper, {
        "organic": [{"title": "A", "link": "https://www.cnbc.com/a", "snippet": "x"}],
        "topStories": [
            {"title": "Kept", "link": "https://www.reuters.com/s"},
            {"title": "Kept again", "link": "https://www.reuters.com/s"},
            {"title": "Past the count", "link": "https://www.reuters.com/t"},
        ],
    })
    req = SearchRequest(query="q", max_results=2)
    finished = search._finish(req, serper.search_adapter, await serper.search_adapter.search(req, {}))
    assert [r.url for r in finished.results] == ["https://www.cnbc.com/a", "https://www.reuters.com/s"]
    assert [s["title"] for s in finished.ui["top_stories"]] == ["Kept"]
