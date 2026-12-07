"""Tests for src/tools/search.py — search engine selection and tool creation.

Tests the get_web_search_tool factory function's routing logic, depth
resolution, and tracking-name assignment, plus the ToolUsageTracker used by
search tool wrappers.
"""

import logging
from unittest.mock import MagicMock, patch

import httpx
import pytest
from langsmith.run_helpers import tracing_context
from langsmith.run_trees import RunTree

from src.utils.tracking.tool_usage import (
    ToolUsageTracker,
    start_tool_tracking,
    stop_tool_tracking,
    get_tool_tracker,
)


# ---------------------------------------------------------------------------
# Provider registry consistency
# ---------------------------------------------------------------------------


class TestProviderRegistry:
    def test_every_manifest_provider_has_a_builder(self):
        """The manifest is the provider registry; every search-capable entry
        must have a matching builder (and no orphan builders)."""
        from src.tools.web.manifest import CAPABILITY_SEARCH, providers_with_capability
        from src.tools.web.search import _PROVIDER_BUILDERS

        assert set(providers_with_capability(CAPABILITY_SEARCH)) == set(_PROVIDER_BUILDERS)


# ---------------------------------------------------------------------------
# Helpers for routing tests
# ---------------------------------------------------------------------------


def _make_provider_module():
    """Build a mock provider module exposing build_web_search_tool.

    Returns ``(mock_build, mock_module)``; the caller installs the module in
    sys.modules under the right import path.
    """
    mock_build = MagicMock(return_value=MagicMock(name="tool_fn"))
    mock_module = MagicMock(build_web_search_tool=mock_build)
    return mock_build, mock_module


# ---------------------------------------------------------------------------
# Tests for get_web_search_tool routing
# ---------------------------------------------------------------------------


class TestGetWebSearchToolRouting:
    """Tests for get_web_search_tool engine selection routing."""

    def test_serper_engine_calls_serper_builder(self):
        """When the deployment default is serper, the serper builder runs."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()

        with (
            patch("src.tools.web.search.get_search_api", return_value="serper"),
            patch.dict("sys.modules", {"src.tools.web.providers.serper": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool
            result = get_web_search_tool(max_search_results=5, time_range="w")

        mock_build.assert_called_once_with(
            max_results=5, default_time_range="w", verbose=True
        )
        mock_create.assert_called_once()
        assert result == mock_tool

    def test_unsupported_engine_raises(self):
        """An unknown deployment-default engine string raises ValueError."""
        with patch("src.tools.web.search.get_search_api", return_value="unknown_engine"):
            from src.tools.web.search import get_web_search_tool
            with pytest.raises(ValueError, match="Unsupported search engine"):
                get_web_search_tool(max_search_results=5)

    def test_tavily_engine_calls_tavily_builder_with_default_depth(self):
        """Tavily without an explicit depth gets the manifest default level's
        native params (standard → search_depth='basic')."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()

        with (
            patch("src.tools.web.search.get_search_api", return_value="tavily"),
            patch.dict("sys.modules", {"src.tools.web.providers.tavily": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool),
        ):
            from src.tools.web.search import get_web_search_tool
            result = get_web_search_tool(
                max_search_results=10, time_range="m", verbose=False
            )

        mock_build.assert_called_once_with(
            max_results=10, default_time_range="m", verbose=False, search_depth="basic"
        )
        assert result is mock_tool


# ---------------------------------------------------------------------------
# Tests for the per-user `provider` override
# ---------------------------------------------------------------------------


class TestGetWebSearchToolProviderOverride:
    """The ``provider`` arg overrides the deployment default per request.

    A valid engine selects that provider's builder; an unknown string logs a
    warning and falls back to the deployment default; ``None`` is a no-op so
    the default engine is used. Provider modules read API keys lazily at call
    time, so building the tools needs no API keys (the modules are mocked here
    regardless, to assert which builder ran).
    """

    def test_provider_serper_selects_serper_builder(self):
        """provider='serper' (default engine is tavily) routes to serper."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="tavily"),
            patch.dict("sys.modules", {"src.tools.web.providers.serper": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            result = get_web_search_tool(max_search_results=5, provider="serper")

        mock_build.assert_called_once_with(
            max_results=5, default_time_range=None, verbose=True
        )
        # Single-depth providers keep the bare tracking key.
        assert mock_create.call_args.kwargs["tracking_name"] == "SerperSearchTool"
        assert mock_create.call_args.kwargs["name"] == "WebSearch"
        assert result is mock_tool

    def test_provider_tavily_selects_tavily_builder(self):
        """provider='tavily' (default engine is serper) routes to tavily."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="serper"),
            patch.dict("sys.modules", {"src.tools.web.providers.tavily": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            result = get_web_search_tool(max_search_results=7, provider="tavily")

        mock_build.assert_called_once_with(
            max_results=7, default_time_range=None, verbose=True, search_depth="basic"
        )
        # Multi-depth providers get a depth-qualified tracking key.
        assert mock_create.call_args.kwargs["tracking_name"] == "TavilySearchTool:standard"
        assert result is mock_tool

    def test_provider_bocha_selects_bocha_builder(self):
        """provider='bocha' (default engine is tavily) routes to bocha."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="tavily"),
            patch.dict("sys.modules", {"src.tools.web.providers.bocha": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            result = get_web_search_tool(max_search_results=3, provider="bocha")

        mock_build.assert_called_once_with(
            max_results=3, default_time_range=None, verbose=True
        )
        assert mock_create.call_args.kwargs["tracking_name"] == "BochaSearchTool"
        assert result is mock_tool

    def test_invalid_provider_falls_back_to_default_and_warns(self, caplog):
        """An unknown provider string logs a warning and falls back to the
        deployment default engine — it must not raise."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="serper"),
            patch.dict("sys.modules", {"src.tools.web.providers.serper": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
            caplog.at_level(logging.WARNING, logger="src.tools.web.search"),
        ):
            from src.tools.web.search import get_web_search_tool

            result = get_web_search_tool(
                max_search_results=5, provider="not-a-real-engine"
            )

        # Fell back to the default (serper) branch.
        assert mock_create.call_args.kwargs["tracking_name"] == "SerperSearchTool"
        assert result is mock_tool
        # And warned about the unknown provider.
        assert any(
            "not-a-real-engine" in rec.getMessage() for rec in caplog.records
        )

    def test_manifest_provider_without_builder_falls_back(self, caplog):
        """A provider present in the manifest but missing from
        _PROVIDER_BUILDERS (deployment-edited manifest ahead of the module)
        degrades to the default engine instead of raising per request."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        builders = {"serper": __import__("src.tools.web.search", fromlist=["x"])._PROVIDER_BUILDERS["serper"]}
        with (
            patch("src.tools.web.search.get_search_api", return_value="serper"),
            patch("src.tools.web.search._PROVIDER_BUILDERS", builders),
            patch.dict("sys.modules", {"src.tools.web.providers.serper": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
            caplog.at_level(logging.WARNING, logger="src.tools.web.search"),
        ):
            from src.tools.web.search import get_web_search_tool

            # "tavily" is in the manifest, but not in the patched builders.
            result = get_web_search_tool(max_search_results=5, provider="tavily")

        assert mock_create.call_args.kwargs["tracking_name"] == "SerperSearchTool"
        assert result is mock_tool
        assert any("tavily" in rec.getMessage() for rec in caplog.records)

    def test_provider_none_uses_default_engine(self):
        """provider=None behaves exactly as before — the default engine is used
        with no fallback warning."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="tavily"),
            patch.dict("sys.modules", {"src.tools.web.providers.tavily": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            result = get_web_search_tool(max_search_results=5, provider=None)

        mock_build.assert_called_once_with(
            max_results=5, default_time_range=None, verbose=True, search_depth="basic"
        )
        assert mock_create.call_args.kwargs["tracking_name"] == "TavilySearchTool:standard"
        assert result is mock_tool


# ---------------------------------------------------------------------------
# Tests for the per-user `depth` override
# ---------------------------------------------------------------------------


class TestGetWebSearchToolDepth:
    """``depth`` selects a manifest level: native params flow to the builder
    and the tracking name is depth-qualified for multi-depth providers."""

    @pytest.mark.parametrize(
        ("depth", "expected_native", "expected_tracking"),
        [
            ("ultra_fast", "ultra-fast", "TavilySearchTool:ultra_fast"),
            ("fast", "fast", "TavilySearchTool:fast"),
            ("standard", "basic", "TavilySearchTool:standard"),
            ("deep", "advanced", "TavilySearchTool:deep"),
        ],
    )
    def test_tavily_depth_levels(self, depth, expected_native, expected_tracking):
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="tavily"),
            patch.dict("sys.modules", {"src.tools.web.providers.tavily": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            get_web_search_tool(max_search_results=5, depth=depth)

        assert mock_build.call_args.kwargs["search_depth"] == expected_native
        assert mock_create.call_args.kwargs["tracking_name"] == expected_tracking

    def test_unknown_depth_falls_back_to_provider_default(self):
        """A depth the provider doesn't offer degrades to its default level."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="tavily"),
            patch.dict("sys.modules", {"src.tools.web.providers.tavily": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            get_web_search_tool(max_search_results=5, depth="warp9")

        assert mock_build.call_args.kwargs["search_depth"] == "basic"
        assert mock_create.call_args.kwargs["tracking_name"] == "TavilySearchTool:standard"

    def test_depth_ignored_for_single_depth_provider(self):
        """Single-depth providers ignore the depth name and keep the bare
        tracking key (no native depth params exist for them)."""
        mock_build, mock_module = _make_provider_module()
        mock_tool = MagicMock()
        with (
            patch("src.tools.web.search.get_search_api", return_value="serper"),
            patch.dict("sys.modules", {"src.tools.web.providers.serper": mock_module}),
            patch("src.tools.web.search.create_logged_tool", return_value=mock_tool) as mock_create,
        ):
            from src.tools.web.search import get_web_search_tool

            get_web_search_tool(max_search_results=5, depth="deep")

        mock_build.assert_called_once_with(
            max_results=5, default_time_range=None, verbose=True
        )
        assert mock_create.call_args.kwargs["tracking_name"] == "SerperSearchTool"


# ---------------------------------------------------------------------------
# Tests for per-request builders (cross-user race fix)
# ---------------------------------------------------------------------------


class TestPerRequestBuilders:
    """Builders return fresh tools with independent closure state per call."""

    def test_tavily_builder_returns_fresh_tools(self):
        from src.tools.web.providers.tavily import build_web_search_tool

        t1 = build_web_search_tool(max_results=1, search_depth="basic")
        t2 = build_web_search_tool(max_results=2, search_depth="advanced")
        assert t1 is not t2

    def test_serper_builder_returns_fresh_tools(self):
        from src.tools.web.providers.serper import build_web_search_tool

        assert build_web_search_tool() is not build_web_search_tool()

    def test_bocha_builder_returns_fresh_tools(self):
        from src.tools.web.providers.bocha import build_web_search_tool

        assert build_web_search_tool() is not build_web_search_tool()

    def test_exa_builder_returns_fresh_tools(self):
        from src.tools.web.providers.exa import build_web_search_tool

        assert build_web_search_tool() is not build_web_search_tool()

    def test_parallel_builder_returns_fresh_tools(self):
        from src.tools.web.providers.parallel import build_web_search_tool

        assert build_web_search_tool() is not build_web_search_tool()

    @pytest.mark.asyncio
    async def test_missing_tavily_api_key_is_a_per_call_error(self, monkeypatch):
        """The API wrapper is created lazily inside the tool call, so a
        missing key surfaces as an error result — never a build-time raise."""
        monkeypatch.delenv("TAVILY_API_KEY", raising=False)
        from src.tools.web.providers.tavily import build_web_search_tool

        tool = build_web_search_tool(max_results=1)  # must not raise
        content, artifact = await tool.coroutine(query="anything")
        assert "error" in artifact
        assert isinstance(content, str)

    @pytest.mark.asyncio
    async def test_missing_exa_api_key_is_a_per_call_error(self, monkeypatch):
        monkeypatch.delenv("EXA_API_KEY", raising=False)
        from src.tools.web.providers.exa import build_web_search_tool

        tool = build_web_search_tool(max_results=1)  # must not raise
        content, artifact = await tool.coroutine(query="anything")
        assert "error" in artifact
        assert isinstance(content, str)

    @pytest.mark.asyncio
    async def test_missing_parallel_api_key_is_a_per_call_error(self, monkeypatch):
        monkeypatch.delenv("PARALLEL_API_KEY", raising=False)
        from src.tools.web.providers.parallel import build_web_search_tool

        tool = build_web_search_tool(max_results=1)  # must not raise
        content, artifact = await tool.coroutine(objective="anything")
        assert "error" in artifact
        assert isinstance(content, str)


class _NullClient:
    def create_run(self, **kwargs):
        return None

    def update_run(self, **kwargs):
        return None


def _exa_status(status):
    request = httpx.Request("POST", "https://api.exa.example/search")
    return httpx.HTTPStatusError(
        "refused", request=request, response=httpx.Response(status, request=request, text="no")
    )


_YMD = "Date must be in YYYY-MM-DD format"
_ISO = "Date must be ISO 8601"


class TestWebSearchOutcome:
    """Search has no target site to blame, so every failure is the provider's."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("raised", "error_class"),
        [
            pytest.param(_exa_status(403), "forbidden", id="403"),
            pytest.param(httpx.ReadTimeout("slow"), "timeout", id="timeout"),
            pytest.param(None, "ValueError", id="missing-key"),
        ],
    )
    async def test_every_failure_is_an_errored_run(self, monkeypatch, raised, error_class):
        from src.tools.web.providers import exa

        if raised is None:
            monkeypatch.delenv("EXA_API_KEY", raising=False)
        else:
            monkeypatch.setenv("EXA_API_KEY", "test-key")

            async def refuse(self, **kwargs):
                raise raised

            monkeypatch.setattr(exa.ExaAPI, "search", refuse)
        from src.tools.web.search import get_web_search_tool

        tool = get_web_search_tool(max_search_results=1, provider="exa")
        run = RunTree(name="WebSearch", run_type="tool", client=_NullClient())

        with tracing_context(parent=run):
            _, artifact = await tool.coroutine(query="q")

        assert "error" in artifact
        assert run.metadata["tool_outcome"] == "error"
        assert run.metadata["error_class"] == error_class
        assert run.metadata["tool_provider"] == "exa"

    @pytest.mark.asyncio
    async def test_a_bocha_failure_is_refused_not_an_empty_result(self, monkeypatch):
        """Its API wrapper reports a failure as metadata; the model must not
        read it as a search that found nothing."""
        from src.tools.web.providers import bocha

        monkeypatch.setenv("BOCHA_API_KEY", "test-key")

        async def failing(self, **kwargs):
            return [], {"query": "q", "error": "HTTP error 502: upstream"}

        monkeypatch.setattr(bocha.BochaAPI, "web_search", failing)
        tool = bocha.build_web_search_tool(max_results=1)
        run = RunTree(name="WebSearch", run_type="tool", client=_NullClient())

        with tracing_context(parent=run):
            content, artifact = await tool.coroutine(query="q")

        assert content.startswith("Search failed:")
        assert "HTTP error 502" in artifact["error"]
        assert run.metadata["tool_outcome"] == "error"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("provider", "kwargs", "message"),
        [
            pytest.param("tavily", {"query": "q", "start_date": "last week"}, _YMD, id="tavily"),
            pytest.param("bocha", {"query": "q", "start_date": "last week"}, _YMD, id="bocha"),
            pytest.param(
                "parallel", {"objective": "q", "after_date": "last week"}, _YMD, id="parallel"
            ),
            pytest.param(
                "parallel",
                {"objective": "q", "after_date": "2025-02-30"},
                "Invalid date: 2025-02-30",
                id="parallel-impossible-day",
            ),
            pytest.param(
                "exa", {"query": "q", "start_published_date": "last week"}, _ISO, id="exa-start"
            ),
            pytest.param(
                "exa",
                {"query": "q", "end_published_date": "2025-13-01"},
                "Invalid date: 2025-13-01",
                id="exa-end",
            ),
            pytest.param(
                "exa",
                {"query": "q", "start_published_date": "2025-13"},
                "Invalid date: 2025-13",
                id="exa-month",
            ),
        ],
    )
    async def test_a_malformed_date_is_the_agents_mistake(
        self, monkeypatch, provider, kwargs, message
    ):
        """Refused before any search runs, so the run carries no outcome."""
        from importlib import import_module

        module = import_module(f"src.tools.web.providers.{provider}")
        run = RunTree(name="WebSearch", run_type="tool", client=_NullClient())
        # A search that reached the provider would fail on this missing key.
        monkeypatch.delenv(f"{provider.upper()}_API_KEY", raising=False)

        with tracing_context(parent=run):
            content, artifact = await module.build_web_search_tool(max_results=1).coroutine(**kwargs)

        assert content.startswith(f"Search failed: {message}")
        assert artifact == {"error": content.removeprefix("Search failed: "), "query": "q"}
        assert "tool_outcome" not in run.metadata

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("provider", "kwarg", "value"),
        [
            pytest.param("exa", "start_published_date", "2025-01-01", id="exa-date"),
            pytest.param(
                "exa", "start_published_date", "2025-01-01T00:00:00Z", id="exa-datetime"
            ),
            pytest.param("exa", "end_published_date", "2025-01", id="exa-year-month"),
            pytest.param("exa", "start_published_date", "", id="exa-empty"),
            pytest.param("parallel", "after_date", "2025-01-01", id="parallel-date"),
            pytest.param("parallel", "after_date", "", id="parallel-empty"),
        ],
    )
    async def test_a_valid_date_reaches_the_provider(self, monkeypatch, provider, kwarg, value):
        from importlib import import_module

        module = import_module(f"src.tools.web.providers.{provider}")
        monkeypatch.setenv(f"{provider.upper()}_API_KEY", "test-key")
        reached = []

        async def search(self, **kwargs):
            reached.append(kwargs)
            return [], {}

        api = module.ExaAPI if provider == "exa" else module.ParallelAPI
        monkeypatch.setattr(api, "search", search)
        query = {"objective" if provider == "parallel" else "query": "q"}

        content, artifact = await module.build_web_search_tool(max_results=1).coroutine(
            **query, **{kwarg: value}
        )

        assert reached and content == []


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


class TestTavilyResultCleaning:
    @pytest.mark.asyncio
    async def test_malformed_row_does_not_discard_search(self):
        """One provider row missing fields must not throw away the whole
        (already billed) search via KeyError."""
        from src.tools.web.providers.tavily import TavilySearchWrapper

        wrapper = TavilySearchWrapper.__new__(TavilySearchWrapper)
        cleaned = await wrapper.clean_results_with_images(
            {
                "results": [
                    {
                        "title": "T",
                        "url": "https://site.example/a",
                        "content": "c",
                        "score": 0.5,
                    },
                    {"url": "https://site.example/b"},
                ]
            }
        )
        assert len(cleaned) == 2
        assert cleaned[1]["title"] == ""
        assert cleaned[1]["score"] == 0.0


class TestArtifactProviderContract:
    """Every search artifact must carry search_engine — provenance reads it."""

    def test_tavily_filter_adds_search_engine_and_snippet(self):
        from src.tools.web.providers.tavily import _filter_artifact_for_frontend

        raw = {
            "query": "q",
            "response_time": 1.0,
            "results": [
                {
                    "title": "T",
                    "url": "https://site.example/x",
                    "favicon": "",
                    "content": "body text " * 60,
                    "raw_content": "raw",
                    "score": 0.9,
                }
            ],
        }
        artifact = _filter_artifact_for_frontend(raw)

        assert artifact["type"] == "web_search"
        assert artifact["search_engine"] == "tavily"
        result = artifact["results"][0]
        assert "content" not in result and "raw_content" not in result
        assert "score" not in result
        assert result["snippet"].startswith("body text")
        assert len(result["snippet"]) <= 300

    def test_bocha_filter_adds_search_engine_on_empty_results(self):
        from src.tools.web.providers.bocha import _filter_artifact_for_frontend

        artifact = _filter_artifact_for_frontend(
            {"query": "q", "response_time": 1.0, "total_results": 0, "results": []},
            verbose=False,
        )

        assert artifact["type"] == "web_search"
        assert artifact["search_engine"] == "bocha"
