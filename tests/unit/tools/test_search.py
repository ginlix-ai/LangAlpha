"""Tests for the unified WebSearch pipeline (src/tools/web/search.py).

Provider adapters are faked here; each adapter's own request mapping is
pinned in tests/unit/tools/web/test_search_<provider>.py.
"""

import logging
import time

import pytest
from langsmith.run_helpers import tracing_context
from langsmith.run_trees import RunTree

import src.tools.web.search as search
from src.tools.web.breaker import CircuitState
from src.tools.web.manifest import CAPABILITY_SEARCH, providers_with_capability
from src.tools.web.types import (
    SEARCH_FILTERS,
    FetchAttempt,
    SearchRequest,
    SearchResponse,
    SearchResult,
    WebError,
    WebErrorType,
    WebToolError,
)
from src.utils.tracking.tool_usage import (
    ToolUsageTracker,
    get_tool_tracker,
    start_tool_tracking,
    stop_tool_tracking,
)


class _NullClient:
    def create_run(self, **kwargs):
        return None

    def update_run(self, **kwargs):
        return None


class FakeAdapter:
    """Records each request; answers with ``results`` or raises ``error``."""

    def __init__(self, name):
        self.name = name
        self.supports = frozenset(SEARCH_FILTERS)
        self.finest_window = "h"
        self.date_zone = None
        self.error = None
        self.results = (
            SearchResult(title="T", url=f"https://{name}.example/a", content="body", published_date="2026-12-01"),
        )
        self.extras = ()
        self.ignored = ()
        self.ui = {}
        self.billed = True
        self.calls = []

    async def search(self, req, native_params):
        self.calls.append((req, native_params))
        if isinstance(self.error, BaseException):
            raise self.error
        if self.error is not None:
            raise WebToolError(self.error)
        return SearchResponse(
            results=self.results, provider=self.name, ignored=self.ignored,
            extras=self.extras, ui=self.ui, billed=self.billed,
        )


_SEARCH_KEYS = [spec.env_key for spec in providers_with_capability(CAPABILITY_SEARCH).values()]


@pytest.fixture
def engines(monkeypatch):
    """Fake adapters for serper (the user's engine) and tavily (the default),
    only those two with keys, fresh breakers, and usage tracking on."""
    monkeypatch.setattr(search, "get_search_api", lambda: "tavily")
    monkeypatch.setattr(search, "get_search_depth", lambda: "standard")
    monkeypatch.setattr(search.settings, "HOST_MODE", "oss")
    monkeypatch.setattr(search, "_breakers", {})
    fakes = {"serper": FakeAdapter("serper"), "tavily": FakeAdapter("tavily")}
    monkeypatch.setattr(search, "_adapter", fakes.get)
    for key in _SEARCH_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("SERPER_API_KEY", "k")
    monkeypatch.setenv("TAVILY_API_KEY", "k")
    start_tool_tracking()
    yield fakes
    stop_tool_tracking()


def _usage():
    return dict(get_tool_tracker().usage)


def _status_error(status, message="no"):
    return WebError(type=WebErrorType.PROVIDER_ERROR, message=message, http_status=status)


def _traced_run():
    return RunTree(name="WebSearch", run_type="tool", client=_NullClient())


# ---------------------------------------------------------------------------
# Registry and the default engine
# ---------------------------------------------------------------------------


class TestRegistry:
    def test_every_manifest_search_provider_has_an_adapter(self):
        for name in providers_with_capability(CAPABILITY_SEARCH):
            adapter = search._adapter(name)
            assert adapter is not None and adapter.name == name
            assert adapter.finest_window in ("h", "d")
            assert adapter.date_zone is None or adapter.date_zone.utcoffset(None) is not None
            assert adapter.supports <= set(SEARCH_FILTERS)

    def test_a_provider_without_a_search_module_has_no_adapter(self):
        assert search._adapter("nope") is None
        assert search._adapter("inhouse") is None

    def test_unknown_user_engine_falls_back_to_default(self, engines, caplog):
        with caplog.at_level(logging.WARNING):
            tool = search.get_web_search_tool(max_search_results=5, provider="nope")
        assert tool.name == "WebSearch"
        assert "falling back to default" in caplog.text

    def test_unsupported_default_raises(self, monkeypatch):
        monkeypatch.setattr(search, "get_search_api", lambda: "nope")
        with pytest.raises(ValueError, match="Unsupported search engine"):
            search.get_web_search_tool(max_search_results=5)

    def test_one_schema_for_every_engine(self, engines):
        schemas = {
            name: search.get_web_search_tool(max_search_results=5, provider=name).args
            for name in engines
        }
        assert len({str(s) for s in schemas.values()}) == 1


class TestResolveEngine:
    def test_a_named_engine_with_a_key_runs(self, engines):
        assert search.resolve_engine("serper") == "serper"

    def test_a_named_engine_without_a_key_gives_way_to_one_with_a_key(self, engines, monkeypatch):
        monkeypatch.delenv("TAVILY_API_KEY")
        assert search.resolve_engine("tavily") == "serper"
        assert search.resolve_engine("tavily", autodetect=False) == "tavily"

    def test_no_key_anywhere_keeps_the_named_engine(self, engines, monkeypatch):
        monkeypatch.delenv("TAVILY_API_KEY")
        monkeypatch.delenv("SERPER_API_KEY")
        assert search.resolve_engine("tavily") == "tavily"

    def test_the_runtime_default_is_the_same_resolution(self, engines, monkeypatch):
        from src.server.agent_runtime.part import default_engine

        monkeypatch.delenv("TAVILY_API_KEY")
        assert default_engine({"search_api": "tavily"}) == "serper"
        assert default_engine({}, autodetect=False) == "tavily"

    @pytest.mark.parametrize(("configured", "engine"), [(None, "tavily"), ("", "tavily"), ("exa", "exa")])
    def test_a_null_or_empty_search_api_is_the_default(self, monkeypatch, configured, engine):
        from src.config import tool_settings

        monkeypatch.setattr(tool_settings, "_get_agent_config_dict", lambda: {"search_api": configured})
        assert tool_settings.get_search_api() == engine

    @pytest.mark.parametrize(("mode", "default"), [("oss", "serper"), ("platform", "tavily")])
    def test_only_a_self_hosted_server_autodetects_the_default(self, engines, monkeypatch, mode, default):
        from src.config import settings

        monkeypatch.setattr(settings, "HOST_MODE", mode)
        monkeypatch.delenv("TAVILY_API_KEY")
        assert search._default_engine() == default

    @pytest.mark.asyncio
    async def test_a_hosted_default_without_a_key_is_not_swapped(self, engines, monkeypatch):
        """A hosted deployment that names tavily with no tavily key fails
        over to tavily (and says so), never to an engine it did not name."""
        from src.config import settings

        monkeypatch.setattr(settings, "HOST_MODE", "platform")
        monkeypatch.delenv("TAVILY_API_KEY")
        engines["exa"] = FakeAdapter("exa")
        engines["exa"].error = _status_error(502)
        monkeypatch.setenv("EXA_API_KEY", "k")
        with pytest.raises(search.SearchFailed) as raised:
            await search.run_search(SearchRequest(query="q"), "exa")
        assert raised.value.attempts == [
            FetchAttempt("exa", "provider_error"), FetchAttempt("tavily", "no_key"),
        ]
        assert engines["serper"].calls == []

    @pytest.mark.asyncio
    async def test_failover_goes_to_the_resolved_default(self, engines, monkeypatch):
        """The deployment names tavily, which has no key: serper is the
        default, so a failing exa fails over to serper."""
        monkeypatch.delenv("TAVILY_API_KEY")
        engines["exa"] = FakeAdapter("exa")
        engines["exa"].error = _status_error(502)
        monkeypatch.setenv("EXA_API_KEY", "k")
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "exa")
        assert response.provider == "serper"
        assert [a.provider for a in attempts] == ["exa", "serper"]


# ---------------------------------------------------------------------------
# Request validation
# ---------------------------------------------------------------------------


class TestBuildRequest:
    def build(self, **kw):
        return search.build_request(query=kw.pop("query", "q"), max_results=10, **kw)

    def test_a_date_bound_clears_any_time_range(self):
        req = self.build(time_range="w", default_time_range="m", start_date="2026-01-02")
        assert req.time_range is None and req.start_date == "2026-01-02"
        assert self.build(default_time_range="month").time_range == "m"

    @pytest.mark.parametrize(
        "kw, message",
        [
            ({"start_date": "01/02/2026"}, "start_date must be a date as YYYY-MM-DD"),
            ({"end_date": "2026-02-30"}, "end_date must be a date"),
            ({"start_date": "2026-03-01", "end_date": "2026-02-01"}, "is after end_date"),
            ({"country": "Japan"}, "two-letter ISO 3166-1"),
            ({"language": "english"}, "two-letter ISO 639-1"),
            ({"include_domains": [f"s{i}.com" for i in range(21)]}, "at most 20"),
            # A site with no host would run the search unrestricted.
            ({"include_domains": ["/"]}, "takes sites such as 'sec.gov'"),
            ({"exclude_domains": ["/reports"]}, "takes sites such as 'sec.gov'"),
            ({"include_domains": ["sec.gov Archives"]}, "takes sites such as 'sec.gov'"),
            ({"language": "-en"}, "two-letter ISO 639-1"),
            ({"query": "  "}, "query is empty"),
        ],
    )
    def test_argument_mistakes_are_refused(self, kw, message):
        with pytest.raises(ValueError, match=message):
            self.build(**kw)

    def test_sites_locale_and_topic_are_normalized(self):
        req = self.build(
            include_domains=["https://www.SEC.gov/", "sec.gov", "reuters.com/markets"],
            exclude_domains=["-bloomberg.com", "sec.gov"],
            country="uk",
            language="zh-CN",
            topic="news",
        )
        assert req.include_domains == ("sec.gov", "reuters.com/markets")
        # A site both included and excluded is included.
        assert req.exclude_domains == ("bloomberg.com",)
        assert (req.country, req.language, req.topic) == ("GB", "zh", "news")
        assert req.requested() == ("topic", "include_domains", "exclude_domains", "country", "language")

    @pytest.mark.parametrize("order", [["sec.gov", "SEC.gov"], ["SEC.gov", "sec.gov"]])
    def test_a_site_differing_only_in_host_case_is_one_site(self, order):
        assert self.build(include_domains=order).include_domains == ("sec.gov",)

    @pytest.mark.parametrize(
        ("url", "matched"),
        [
            ("https://example.com/reports/q3", True),
            ("https://example.com:443/reports/q3", True),
            ("https://example.com:8443/reports/q3", True),
            ("https://ir.example.com/reports/q3", True),
            ("https://example.com/Reports/q3", False),
            ("https://example.com/news/q3", False),
        ],
    )
    @pytest.mark.parametrize(
        "site", ["https://example.com:443/reports", "example.com:8443/reports", "Example.com/reports"]
    )
    def test_a_site_matches_by_host_whatever_its_port(self, site, url, matched):
        from src.tools.web.providers._shared import url_on_sites

        sites = self.build(include_domains=[site]).include_domains
        assert sites == ("example.com/reports",)
        assert url_on_sites(url, sites) is matched

    def test_a_path_keeps_its_case(self):
        req = self.build(include_domains=["https://www.SEC.gov/Archives/edgar/"])
        assert req.include_domains == ("sec.gov/Archives/edgar",)


# ---------------------------------------------------------------------------
# Routing, failover and billing
# ---------------------------------------------------------------------------


class TestRunSearch:
    @pytest.mark.asyncio
    async def test_success_bills_the_level_that_served(self, engines):
        response, level, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "serper"
        assert attempts == [FetchAttempt("serper", "ok")]
        assert _usage() == {"SerperSearchTool": 1}

    @pytest.mark.asyncio
    async def test_an_unbilled_search_records_nothing(self, engines):
        engines["serper"].billed = False
        await search.run_search(SearchRequest(query="q"), "serper")
        assert _usage() == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "counted"),
        [
            pytest.param(WebError(type=WebErrorType.TIMEOUT, message="slow"), True, id="timeout"),
            pytest.param(_status_error(401), True, id="key-refused"),
            pytest.param(_status_error(502), True, id="outage"),
            pytest.param(
                WebError(type=WebErrorType.BUDGET_EXCEEDED, message="credits", http_status=400),
                True, id="out-of-credit-400",
            ),
            # Arguments are valid by the time a vendor sees them, so a refused
            # request still fails over, but says nothing of the engine's health.
            pytest.param(_status_error(400), False, id="bare-400"),
            pytest.param(_status_error(413), False, id="413"),
            pytest.param(_status_error(414), False, id="414"),
            pytest.param(_status_error(422), False, id="422"),
        ],
    )
    async def test_a_provider_failure_fails_over_and_bills_only_the_default(
        self, engines, error, counted
    ):
        engines["serper"].error = error
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "tavily"
        assert [a.provider for a in attempts] == ["serper", "tavily"]
        assert set(_usage()) == {"TavilySearchTool:standard"}
        assert search._breakers["serper"].failure_count == int(counted)

    @pytest.mark.asyncio
    async def test_refused_requests_never_open_the_breaker(self, engines):
        engines["serper"].error = _status_error(413)
        for _ in range(5):
            await search.run_search(SearchRequest(query="q"), "serper")
        engines["serper"].error = None
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "serper"
        assert attempts == [FetchAttempt("serper", "ok")]

    @pytest.mark.asyncio
    async def test_an_outage_opens_the_breaker(self, engines):
        engines["serper"].error = _status_error(503)
        for _ in range(5):
            await search.run_search(SearchRequest(query="q"), "serper")
        assert search._breakers["serper"].is_open()
        engines["serper"].error = None
        _, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert attempts[0] == FetchAttempt("serper", "circuit_open")

    @pytest.mark.asyncio
    async def test_an_unreadable_response_fails_over(self, engines):
        engines["serper"].error = TypeError("'NoneType' object is not subscriptable")
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "tavily"
        assert attempts[0] == FetchAttempt("serper", "provider_error")
        assert search._breakers["serper"].failure_count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "result",
        [
            SearchResult(title="T", url=123, content="x"),
            SearchResult(title=None, url="https://a.example/", content="x"),
            SearchResult(title="T", url="https://a.example/", content=["x"]),
            SearchResult(title="T", url="https://a.example/", excerpts=("x", 1)),
        ],
    )
    async def test_a_result_with_malformed_fields_is_unreadable(self, engines, result):
        engines["serper"].results = (result,)
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "tavily"
        assert attempts[0] == FetchAttempt("serper", "provider_error")
        assert _usage() == {"TavilySearchTool:standard": 1}
        assert search._breakers["serper"].failure_count == 1

    @pytest.mark.asyncio
    async def test_a_url_that_does_not_parse_under_a_site_filter_is_unreadable(self, engines):
        engines["serper"].results = (_result("https://[bad/x"),)
        req = SearchRequest(query="q", include_domains=("serper.example",))
        response, _, attempts = await search.run_search(req, "serper")
        assert response.provider == "tavily"
        assert attempts[0] == FetchAttempt("serper", "provider_error")

    @pytest.mark.asyncio
    async def test_a_missing_key_fails_over_without_a_call(self, engines, monkeypatch):
        monkeypatch.delenv("SERPER_API_KEY")
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "tavily"
        assert attempts[0] == FetchAttempt("serper", "no_key")
        assert engines["serper"].calls == []

    @pytest.mark.asyncio
    async def test_a_keyless_default_keeps_the_error_of_the_engine_called(self, engines, monkeypatch):
        # Autodetect passes over a keyless default, but a key can go between
        # the resolution and the call.
        monkeypatch.setattr(search, "_default_engine", lambda: "exa")
        engines["exa"] = FakeAdapter("exa")  # no key
        engines["serper"].error = _status_error(502)
        with pytest.raises(search.SearchFailed) as raised:
            await search.run_search(SearchRequest(query="q"), "serper")
        assert raised.value.provider == "serper"
        assert raised.value.error.http_status == 502
        assert raised.value.attempts == [
            FetchAttempt("serper", "provider_error"), FetchAttempt("exa", "no_key"),
        ]

    @pytest.mark.asyncio
    async def test_an_open_breaker_is_skipped_and_keeps_the_real_error(self, engines):
        breaker = search._breaker("tavily")
        breaker.state, breaker.last_failure_time = CircuitState.OPEN, time.time()
        engines["serper"].error = WebError(type=WebErrorType.RATE_LIMITED, message="slow down")
        with pytest.raises(search.SearchFailed) as raised:
            await search.run_search(SearchRequest(query="q"), "serper")
        assert engines["tavily"].calls == []
        assert raised.value.provider == "serper"
        assert raised.value.error.type is WebErrorType.RATE_LIMITED
        assert raised.value.attempts[-1] == FetchAttempt("tavily", "circuit_open")

    @pytest.mark.asyncio
    async def test_a_date_that_overflows_reads_as_unreadable_and_fails_over(self, engines):
        engines["serper"].error = OverflowError("date value out of range")
        response, _, attempts = await search.run_search(SearchRequest(query="q"), "serper")
        assert response.provider == "tavily"
        assert attempts[0] == FetchAttempt("serper", "provider_error")

    @pytest.mark.asyncio
    async def test_the_default_engine_does_not_fail_over_to_itself(self, engines):
        engines["tavily"].error = _status_error(503)
        with pytest.raises(search.SearchFailed) as raised:
            await search.run_search(SearchRequest(query="q"), "tavily")
        assert raised.value.attempts == [FetchAttempt("tavily", "provider_error")]
        assert _usage() == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("deployment_depth, served", [("standard", "basic"), ("deep", "advanced")])
    async def test_the_fallback_runs_at_the_deployments_depth(
        self, engines, monkeypatch, deployment_depth, served
    ):
        """The plan allowed ``deep`` on Serper, which says nothing of the default engine's ``deep``."""
        monkeypatch.setattr(search, "get_search_depth", lambda: deployment_depth)
        engines["serper"].error = _status_error(503)
        _, level, _ = await search.run_search(SearchRequest(query="q"), "serper", "deep")
        assert level.name == deployment_depth
        assert engines["tavily"].calls[0][1] == {"search_depth": served}

    @pytest.mark.asyncio
    async def test_the_users_engine_runs_at_the_users_level(self, engines, monkeypatch):
        monkeypatch.setattr(search, "get_search_depth", lambda: "standard")
        _, level, _ = await search.run_search(SearchRequest(query="q"), "tavily", "deep")
        assert level.name == "deep"
        assert engines["tavily"].calls[0][1] == {"search_depth": "advanced"}


# ---------------------------------------------------------------------------
# What the service enforces and reports, whichever engine served
# ---------------------------------------------------------------------------


def _result(url, day=None):
    return SearchResult(title="T", url=url, content="body", published_date=day)


class TestShaping:
    @pytest.mark.asyncio
    async def test_a_cut_result_says_so_once_and_how_to_read_the_rest(self, engines):
        engines["serper"].results = (
            SearchResult(title="Long", url="https://a.example/long", content="word " * 1000),
            # Excerpts are what the model reads, so they are what gets cut.
            SearchResult(
                title="Long too", url="https://a.example/long2", content="short",
                excerpts=("word " * 400, "word " * 400),
            ),
            SearchResult(title="Short", url="https://a.example/short", content="body"),
        )
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, _ = await tool.coroutine(query="q")
        pages = [c for c in content if c.get("type") != "note"]
        assert pages[0]["content"].endswith(" …") and pages[2]["content"] == "body"
        assert [c["text"] for c in content if c.get("type") == "note"] == [search.CUT_NOTE]

    @pytest.mark.asyncio
    async def test_a_cut_item_with_no_url_is_told_apart(self, engines):
        """A card with no URL is still capped; the note says it has no more to fetch."""
        engines["serper"].extras = ({"type": "card", "title": "Quote", "content": "row " * 1000},)
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, _ = await tool.coroutine(query="q")
        (card,) = [c for c in content if c.get("type") == "card"]
        assert card["content"].endswith(" …")
        (note,) = [c["text"] for c in content if c.get("type") == "note"]
        assert "no URL has no more to fetch" in note

    @pytest.mark.asyncio
    async def test_nothing_cut_adds_no_note(self, engines):
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, _ = await tool.coroutine(query="q")
        assert not [c for c in content if c.get("type") == "note"]


class TestEnforcement:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "time_range, finest, kept",
        [
            ("w", "h", ["today", "yesterday", "in", "undated"]),
            # An hour on an engine that can only do a day is checked as the last day.
            ("h", "h", ["today", "undated"]),
            ("h", "d", ["today", "yesterday", "undated"]),
        ],
    )
    async def test_a_time_range_drops_dated_results_before_it(
        self, engines, monkeypatch, time_range, finest, kept
    ):
        from datetime import datetime, timezone

        from src.tools.web.providers import _shared

        now = datetime(2026, 12, 16, 20, 0, tzinfo=timezone.utc)
        monkeypatch.setattr(_shared, "_clock", lambda tz: now.astimezone(tz))
        engines["serper"].finest_window = finest
        engines["serper"].results = (
            _result("https://a.example/today", "2026-12-16"),
            _result("https://a.example/yesterday", "2026-12-15"),
            _result("https://a.example/in", "2026-12-10"),
            _result("https://a.example/out", "2026-12-01"),
            _result("https://a.example/undated"),
        )
        req = SearchRequest(query="q", time_range=time_range)
        response, _, _ = await search.run_search(req, "serper")
        assert [r.url.rsplit("/", 1)[1] for r in response.results] == kept

    @pytest.mark.asyncio
    async def test_a_rolling_window_checks_a_timestamp_to_the_minute(self, engines, monkeypatch):
        from datetime import datetime, timezone

        from src.tools.web.providers import _shared

        now = datetime(2026, 12, 16, 20, 0, tzinfo=timezone.utc)
        monkeypatch.setattr(_shared, "_clock", lambda tz: now.astimezone(tz))
        engines["serper"].results = (
            _result("https://a.example/fresh", "2026-12-16T19:30:00+00:00"),
            _result("https://a.example/stale", "2026-12-16T15:00:00+00:00"),
            _result("https://a.example/today", "2026-12-16"),
        )
        response, _, _ = await search.run_search(SearchRequest(query="q", time_range="h"), "serper")
        assert [r.url.rsplit("/", 1)[1] for r in response.results] == ["fresh", "today"]

    @pytest.mark.asyncio
    async def test_under_a_site_filter_an_extra_naming_no_page_is_dropped(self, engines):
        engines["serper"].results = (_result("https://www.sec.gov/a"),)
        engines["serper"].extras = (
            {"type": "card", "title": "Quote", "content": "600519: 1,520.00"},
            {"type": "people_also_ask", "question": "Q?", "url": "https://www.sec.gov/b"},
            {"type": "people_also_ask", "question": "Q?", "url": "https://other.example/c"},
            {"type": "related_searches", "queries": ["a", "b"]},
        )
        sited, _, _ = await search.run_search(
            SearchRequest(query="q", include_domains=("sec.gov",)), "serper"
        )
        assert [e["type"] for e in sited.extras] == ["people_also_ask", "related_searches"]
        open_search, _, _ = await search.run_search(SearchRequest(query="q"), "serper")
        assert len(open_search.extras) == 4

    @pytest.mark.asyncio
    async def test_a_date_window_drops_dated_results_outside_it_and_keeps_undated(self, engines):
        engines["serper"].results = (
            _result("https://a.example/in", "2026-10-02"),
            _result("https://a.example/before", "2025-10-02"),
            _result("https://a.example/after", "2026-11-01T09:00:00+00:00"),
            _result("https://a.example/undated"),
            _result("https://a.example/vague", "1 week ago"),
        )
        req = SearchRequest(query="q", start_date="2026-10-01", end_date="2026-10-31")
        response, _, _ = await search.run_search(req, "serper")
        assert [r.url for r in response.results] == [
            "https://a.example/in", "https://a.example/undated", "https://a.example/vague",
        ]

    @pytest.mark.parametrize(
        ("published", "kept"),
        [
            # Beijing's Nov 1 is Oct 31 in UTC: either zone's date may be the engine's.
            ("2026-11-01T00:30:00+08:00", True),
            ("2026-11-01T09:00:00+08:00", False),
            # UTC's Oct 1 starts the window; this one is Sep 30 in both readings.
            ("2026-09-30T23:30:00+00:00", False),
            ("2026-09-30T20:30:00-04:00", True),
            ("2026-10-31T23:59:00", True),
            ("2026-11-01", False),
            ("2026-10-01", True),
        ],
    )
    def test_a_date_window_reads_an_offset_timestamp_in_either_zone(self, published, kept):
        req = SearchRequest(query="q", start_date="2026-10-01", end_date="2026-10-31")
        assert search._in_window(published, req) is kept

    @pytest.mark.parametrize(
        "provider, kept",
        # 2026-10-31 16:30 UTC is already 2026-11-01 in Beijing.
        [("exa", True), ("deepseek", False), ("bocha", False), ("perplexity", True)],
    )
    def test_a_date_window_follows_the_zone_the_engine_filters_in(self, provider, kept):
        req = SearchRequest(query="q", end_date="2026-10-31")
        zone = search._adapter(provider).date_zone
        assert search._in_window("2026-11-01T00:30:00+08:00", req, zone) is kept
        # The same instant written in UTC reads the same way.
        assert search._in_window("2026-10-31T16:30:00+00:00", req, zone) is kept

    @pytest.mark.asyncio
    async def test_sites_are_enforced_on_results_and_extras_with_path_case(self, engines):
        engines["serper"].results = (
            _result("https://www.sec.gov/Archives/edgar/a"),
            _result("https://www.sec.gov/archives/edgar/b"),
            _result("https://www.sec.gov/Archives/edgar/a#part"),
            _result(""),
            _result("https://www.sec.gov/Archives/edgar/old/c"),
        )
        engines["serper"].extras = (
            {"type": "people_also_ask", "question": "?", "url": "https://sec.gov/Archives/edgar/x"},
            {"type": "people_also_ask", "question": "?", "url": "https://elsewhere.example/x"},
            {"type": "related_searches", "queries": ["q2"]},
        )
        req = SearchRequest(
            query="q", include_domains=("sec.gov/Archives/edgar",),
            exclude_domains=("sec.gov/Archives/edgar/old",),
        )
        response, _, _ = await search.run_search(req, "serper")
        assert [r.url for r in response.results] == ["https://www.sec.gov/Archives/edgar/a"]
        assert [e.get("url") for e in response.extras] == ["https://sec.gov/Archives/edgar/x", None]

    @pytest.mark.asyncio
    async def test_results_are_cut_to_the_count_asked_for(self, engines):
        engines["serper"].results = tuple(_result(f"https://a.example/{i}") for i in range(30))
        response, _, _ = await search.run_search(SearchRequest(query="q", max_results=5), "serper")
        assert len(response.results) == 5

    @pytest.mark.asyncio
    async def test_unapplied_filters_merge_static_and_dynamic_in_order(self, engines):
        engines["serper"].supports = frozenset({"topic", "time_range", "country"})
        engines["serper"].ignored = ("country",)
        req = SearchRequest(query="q", topic="news", time_range="w", country="JP", language="ja")
        response, _, _ = await search.run_search(req, "serper")
        assert response.ignored == ("country", "language")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("finest", "noted"), [("d", True), ("h", False)])
    async def test_an_hour_on_a_day_engine_asks_for_a_day_and_is_noted(self, engines, finest, noted):
        engines["serper"].finest_window = finest
        response, _, _ = await search.run_search(SearchRequest(query="q", time_range="h"), "serper")
        assert engines["serper"].calls[0][0].time_range == finest
        assert (search.HOUR_WIDENED in response.notes) is noted


# ---------------------------------------------------------------------------
# The tool: content, artifact, trace
# ---------------------------------------------------------------------------


class TestWebSearchTool:
    @pytest.mark.asyncio
    async def test_results_and_artifact(self, engines):
        engines["serper"].ignored = ("country",)
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, artifact = await tool.coroutine(query="q", country="JP")

        assert content[0]["url"] == "https://serper.example/a"
        assert content[0]["date"] == "2026-12-01"
        assert content[-1] == {
            "type": "note",
            "text": "This search engine cannot filter by country; these results are not filtered by it.",
        }
        assert artifact["search_engine"] == "serper"
        assert artifact["ignored_filters"] == ["country"]
        assert artifact["results"][0] == {
            "title": "T", "url": "https://serper.example/a", "favicon": "", "snippet": "body",
        }
        assert "attempts" not in artifact
        assert engines["serper"].calls[0][0].max_results == 5

    @pytest.mark.asyncio
    async def test_the_providers_ui_fields_cannot_overwrite_the_core_keys(self, engines):
        engines["serper"].ui = {
            "type": "x", "query": "x", "results": [], "search_engine": "x", "answer_box": {"a": 1},
        }
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        _, artifact = await tool.coroutine(query="q")
        assert (artifact["type"], artifact["query"], artifact["search_engine"]) == (
            "web_search", "q", "serper",
        )
        assert len(artifact["results"]) == 1
        assert artifact["answer_box"] == {"a": 1}

    @pytest.mark.asyncio
    async def test_each_result_is_clipped_once_and_the_card_reads_the_same_text(self, engines):
        engines["serper"].results = (
            SearchResult(title="T", url="https://a.example/", excerpts=("x" * 1000, "y" * 1000)),
        )
        engines["serper"].extras = ({"type": "card", "url": "", "content": "z" * 4000},)
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, artifact = await tool.coroutine(query="q")
        text = content[0]["content"]
        assert text.startswith("x" * 1000) and len(text) <= search._RESULT_TEXT_MAX + 2
        assert artifact["results"][0]["snippet"] == text[:300]
        assert len(content[1]["content"]) <= search._RESULT_TEXT_MAX + 2

    @pytest.mark.asyncio
    async def test_a_failover_is_in_the_artifact_and_the_trace(self, engines):
        engines["serper"].error = _status_error(502)
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        run = _traced_run()
        with tracing_context(parent=run):
            _, artifact = await tool.coroutine(query="q")
        assert artifact["attempts"] == [
            {"provider": "serper", "outcome": "provider_error"},
            {"provider": "tavily", "outcome": "ok"},
        ]
        assert run.metadata["search_attempts"] == artifact["attempts"]
        assert run.metadata["tool_provider"] == "tavily"

    @pytest.mark.asyncio
    async def test_no_results_reads_as_text(self, engines):
        engines["serper"].results = ()
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, artifact = await tool.coroutine(query="q")
        assert content == "No results for 'q'."
        assert artifact["total_results"] == 0

    @pytest.mark.asyncio
    async def test_a_transient_failure_is_an_errored_run_worth_retrying(self, engines):
        engines["tavily"].error = _status_error(502, message='{"detail": "upstream body"}')
        tool = search.get_web_search_tool(max_search_results=5, provider="tavily")
        run = _traced_run()
        with tracing_context(parent=run):
            content, artifact = await tool.coroutine(query="q")
        assert content == "Web search failed: Tavily returned an error. Retrying in a minute may work."
        assert artifact["error"] == content
        assert run.metadata["tool_outcome"] == "error"
        assert run.metadata["tool_provider"] == "tavily"

    @pytest.mark.asyncio
    async def test_a_failure_names_every_engine_tried(self, engines):
        engines["serper"].error = WebError(type=WebErrorType.FORBIDDEN, message="bad key", http_status=401)
        engines["tavily"].error = WebError(type=WebErrorType.TIMEOUT, message="read timeout")
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, _ = await tool.coroutine(query="q")
        assert content == (
            "Web search failed: Serper rejected our API key; Tavily timed out. "
            "Retrying in a minute may work."
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "tavily, advice",
        [
            # Both engines refused this request: waiting does not change it.
            (WebError(type=WebErrorType.PROVIDER_ERROR, message="too long", http_status=413),
             "Tavily refused this request. A shorter or simpler query may work; the same one will not."),
            # The other engine may recover, so a retry can still work.
            (WebError(type=WebErrorType.TIMEOUT, message="read timeout"),
             "Tavily timed out. Retrying in a minute may work."),
        ],
    )
    async def test_a_refused_request_is_told_to_change_not_wait(self, engines, tavily, advice):
        engines["serper"].error = WebError(type=WebErrorType.PROVIDER_ERROR, message="bad", http_status=400)
        engines["tavily"].error = tavily
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        content, _ = await tool.coroutine(query="q")
        assert content == f"Web search failed: Serper refused this request; {advice}"

    @pytest.mark.asyncio
    async def test_an_argument_mistake_is_a_correction_not_a_failed_run(self, engines):
        tool = search.get_web_search_tool(max_search_results=5, provider="serper")
        run = _traced_run()
        with tracing_context(parent=run):
            content, artifact = await tool.coroutine(query="q", start_date="last week")
        assert content == (
            "start_date must be a date as YYYY-MM-DD, got 'last week'. Correct it and search again."
        )
        assert "tool_outcome" not in run.metadata
        assert engines["serper"].calls == []
        assert _usage() == {}


# ---------------------------------------------------------------------------
# Tests for ToolUsageTracker
# ---------------------------------------------------------------------------


class TestToolUsageTracker:
    """Tests for the ToolUsageTracker used by search tool wrappers."""

    def test_record_usage_increments(self):
        tracker = ToolUsageTracker()
        tracker.record_usage("SerperSearchTool", count=1)
        tracker.record_usage("SerperSearchTool", count=2)
        assert tracker.usage["SerperSearchTool"] == 3

    def test_get_summary(self):
        tracker = ToolUsageTracker()
        tracker.record_usage("ToolA", count=5)
        summary = tracker.get_summary()
        assert isinstance(summary, dict)
        assert summary["ToolA"] == 5

    def test_reset_clears_usage(self):
        tracker = ToolUsageTracker()
        tracker.record_usage("ToolA", count=3)
        tracker.reset()
        assert tracker.get_summary() == {}

    def test_zero_count_not_recorded(self):
        tracker = ToolUsageTracker()
        tracker.record_usage("ToolA", count=0)
        assert "ToolA" not in tracker.usage

    def test_repr(self):
        tracker = ToolUsageTracker()
        tracker.record_usage("A", 2)
        tracker.record_usage("B", 3)
        r = repr(tracker)
        assert "tools=2" in r
        assert "total_calls=5" in r


class TestToolTrackingContextVar:
    """Tests for start/stop/get tool tracking via ContextVar."""

    def test_start_and_get(self):
        tracker = start_tool_tracking()
        assert get_tool_tracker() is tracker
        # Cleanup
        stop_tool_tracking()

    def test_stop_returns_summary(self):
        tracker = start_tool_tracking()
        tracker.record_usage("SearchTool", 2)
        summary = stop_tool_tracking()
        assert summary == {"SearchTool": 2}
        # After stop, tracker should be gone
        assert get_tool_tracker() is None

    def test_stop_without_start_returns_none(self):
        # Ensure no tracker is active
        stop_tool_tracking()
        result = stop_tool_tracking()
        assert result is None

