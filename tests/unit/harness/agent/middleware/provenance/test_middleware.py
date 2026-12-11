"""Tests for ProvenanceMiddleware's per-tool source extraction + emission.

Covers web_search multi-URL (shared tool_call_id), web_fetch url-from-args,
SEC multi-filing, file/memory prefix classification, the extractor-raises
safety net, and execute_code mcp_trace extraction. Neutral placeholder data.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent.middleware.provenance import ProvenanceMiddleware
from harness.agent.provenance import hash_args
from harness.agent.provenance.trace import RELAY_CALL_KEY, RelayBatch, RelayedSource

_WRITER_PATH = (
    "harness.agent.middleware.provenance.middleware.get_stream_writer"
)

#: SEC filings and market data are finance's sources (its provenance extractors).
finance = pytest.mark.pack("finance")


def _make_request(name, args, tool_call_id="call-1"):
    return SimpleNamespace(
        tool_call={"name": name, "args": args, "id": tool_call_id}
    )


def _result(content="", artifact=None):
    return SimpleNamespace(content=content, artifact=artifact)


async def _run(middleware, request, result, emitted):
    async def handler(_req):
        return result

    with patch(_WRITER_PATH, return_value=emitted.append):
        out = await middleware.awrap_tool_call(request, handler)
        # Body flush is now scheduled in the background; drain it so emission
        # assertions see a settled state (mirrors the runtime's aafter_agent).
        await middleware._drain_body_flushes()
        return out


@pytest.fixture
def middleware():
    return ProvenanceMiddleware()


@pytest.mark.asyncio
async def test_web_search_one_event_per_url_shared_tool_call_id(middleware):
    artifact = {
        "type": "web_search",
        "search_engine": "exa",
        "results": [
            {"url": "https://example.com/a", "title": "Alpha"},
            {"url": "https://example.com/b", "title": "Beta"},
        ],
    }
    request = _make_request("WebSearch", {"query": "q"}, tool_call_id="ws-1")
    emitted = []

    result = await _run(middleware, request, _result(artifact=artifact), emitted)

    assert result.artifact is artifact  # result returned unchanged
    assert len(emitted) == 2
    assert [e["identifier"] for e in emitted] == [
        "https://example.com/a",
        "https://example.com/b",
    ]
    assert [e["title"] for e in emitted] == ["Alpha", "Beta"]
    assert {e["provider"] for e in emitted} == {"exa"}
    assert {e["source_type"] for e in emitted} == {"web_search"}
    assert {e["tool_call_id"] for e in emitted} == {"ws-1"}
    assert all(e["result_sha256"] for e in emitted)
    assert all(e["agent"] is None for e in emitted)  # never hardcoded


@pytest.mark.asyncio
async def test_web_search_skips_results_without_url(middleware):
    artifact = {"results": [{"title": "no url"}, {"url": "https://x.test"}]}
    emitted = []

    await _run(
        middleware,
        _make_request("WebSearch", {}),
        _result(artifact=artifact),
        emitted,
    )

    assert [e["identifier"] for e in emitted] == ["https://x.test"]


@pytest.mark.asyncio
async def test_web_fetch_identifier_from_args_url(middleware):
    request = _make_request(
        "WebFetch", {"url": "https://docs.test/page", "prompt": "p"}
    )
    emitted = []

    await _run(middleware, request, _result(content="fetched markdown"), emitted)

    assert len(emitted) == 1
    event = emitted[0]
    assert event["source_type"] == "web_fetch"
    assert event["identifier"] == "https://docs.test/page"
    assert event["result_size"] > 0


@pytest.mark.asyncio
async def test_web_fetch_no_url_no_event(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("WebFetch", {"prompt": "p"}),
        _result(content="x"),
        emitted,
    )
    assert emitted == []


@pytest.mark.asyncio
async def test_web_fetch_provider_and_title_from_artifact(middleware):
    artifact = {
        "type": "web_fetch",
        "url": "https://docs.test/page",
        "title": "Docs Page",
        "provider": "parallel",
        "source": "live",
    }
    emitted = []

    await _run(
        middleware,
        _make_request("WebFetch", {"url": "https://docs.test/page", "prompt": "p"}),
        _result(content="excerpts", artifact=artifact),
        emitted,
    )

    assert len(emitted) == 1
    assert emitted[0]["provider"] == "parallel"
    assert emitted[0]["title"] == "Docs Page"
    assert emitted[0]["identifier"] == "https://docs.test/page"


@pytest.mark.asyncio
async def test_web_fetch_cache_hit_surfaces_as_cache_provider(middleware):
    artifact = {
        "type": "web_fetch",
        "url": "https://docs.test/page",
        "title": None,
        "provider": None,
        "source": "cache",
    }
    emitted = []

    await _run(
        middleware,
        _make_request("WebFetch", {"url": "https://docs.test/page", "prompt": "p"}),
        _result(content="extracted", artifact=artifact),
        emitted,
    )

    assert emitted[0]["provider"] == "cache"


@pytest.mark.asyncio
async def test_web_fetch_error_artifact_not_recorded(middleware):
    # The "[timeout] Failed to fetch ..." content doesn't match the error
    # prefixes, so the artifact's error marker must be what skips the record.
    artifact = {"type": "web_fetch", "url": "https://x.test/y", "error": "timeout"}
    emitted = []

    await _run(
        middleware,
        _make_request("WebFetch", {"url": "https://x.test/y", "prompt": "p"}),
        _result(
            content="[timeout] Failed to fetch https://x.test/y: timed out",
            artifact=artifact,
        ),
        emitted,
    )

    assert emitted == []


@finance
@pytest.mark.asyncio
async def test_sec_multi_filing_extraction(middleware):
    artifact = {
        "type": "sec_filing",
        "symbol": "TESTCO",
        "filing_type": "8-K",
        "filings": [
            {"filing_date": "2026-01-01", "source_url": "https://sec.test/1"},
            {"filing_date": "2026-02-01", "source_url": "https://sec.test/2"},
        ],
    }
    emitted = []

    await _run(
        middleware,
        _make_request("get_sec_filing", {"symbol": "TESTCO"}),
        _result(content="filing markdown", artifact=artifact),
        emitted,
    )

    assert [e["identifier"] for e in emitted] == [
        "https://sec.test/1",
        "https://sec.test/2",
    ]
    assert {e["source_type"] for e in emitted} == {"sec_filing"}
    assert {e["provider"] for e in emitted} == {"edgar"}
    assert {e["title"] for e in emitted} == {"TESTCO"}


@finance
@pytest.mark.asyncio
async def test_sec_single_filing_top_level_source_url(middleware):
    artifact = {
        "type": "sec_filing",
        "symbol": "TESTCO",
        "filing_type": "10-K",
        "source_url": "https://sec.test/10k",
    }
    emitted = []

    await _run(
        middleware,
        _make_request("get_sec_filing", {"symbol": "TESTCO"}),
        _result(content="x", artifact=artifact),
        emitted,
    )

    assert len(emitted) == 1
    assert emitted[0]["identifier"] == "https://sec.test/10k"
    assert emitted[0]["provider"] == "edgar"


@finance
@pytest.mark.asyncio
async def test_market_data_identifier_from_symbol(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("get_daily_prices", {"symbol": "TST"}),
        _result(content="prices", artifact={"symbol": "TST"}),
        emitted,
    )

    assert len(emitted) == 1
    event = emitted[0]
    assert event["source_type"] == "market_data"
    assert event["identifier"] == "TST"
    assert event["provider"] == "market_data_proxy"
    # Symbol-bearing market tools tag a data-kind so the panel can distinguish,
    # under one ticker, the several data products it was accessed through.
    assert event["detail"] == "daily_prices"


@finance
@pytest.mark.asyncio
async def test_market_data_kind_distinguishes_tools_on_same_symbol(middleware):
    """Two different market tools on the same ticker carry different `detail`
    slugs (so the Sources panel doesn't collapse them into one indistinct row)."""
    overview = []
    await _run(
        middleware,
        _make_request("get_company_overview", {"symbol": "TST"}),
        _result(content="overview", artifact={"symbol": "TST"}),
        overview,
    )
    prices = []
    await _run(
        middleware,
        _make_request("get_daily_prices", {"symbol": "TST"}),
        _result(content="prices", artifact={"symbol": "TST"}),
        prices,
    )
    assert overview[0]["identifier"] == prices[0]["identifier"] == "TST"
    assert overview[0]["detail"] == "company_overview"
    assert prices[0]["detail"] == "daily_prices"


@finance
@pytest.mark.asyncio
async def test_market_data_one_event_per_index(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("get_market_overview", {"indices": ["^AAA", "^BBB"]}),
        _result(content="indices"),
        emitted,
    )

    assert [e["identifier"] for e in emitted] == ["^AAA", "^BBB"]
    assert {e["source_type"] for e in emitted} == {"market_data"}
    # Explicit `indices` yields symbol-bearing rows, so they carry the
    # data-kind slug; the no-arg form stays keyed by tool name (below).
    assert {e["detail"] for e in emitted} == {"market_overview"}


@finance
@pytest.mark.asyncio
async def test_market_data_one_event_per_symbol_list(middleware):
    """get_quote's `symbols` list arg gets the same per-ticker treatment as
    get_market_overview's `indices` list arg."""
    emitted = []
    await _run(
        middleware,
        _make_request("get_quote", {"symbols": ["nvda", "tsla"]}),
        _result(content="quotes"),
        emitted,
    )

    assert [e["identifier"] for e in emitted] == ["NVDA", "TSLA"]
    assert {e["source_type"] for e in emitted} == {"market_data"}
    assert {e["detail"] for e in emitted} == {"quote"}


@finance
@pytest.mark.asyncio
async def test_market_data_no_symbol_falls_back_to_tool_name(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("get_market_movers", {"direction": "gainers"}),
        _result(content="movers"),
        emitted,
    )

    assert len(emitted) == 1
    assert emitted[0]["identifier"] == "get_market_movers"
    # Symbol-less tools surface the tool name as the identifier already, so no
    # redundant kind label.
    assert emitted[0]["detail"] is None


@pytest.mark.parametrize(
    "path,expected",
    [
        (".agents/user/memory/memory.md", "memory_read"),
        (".agents/memory/memory.md", "memory_read"),
        ("work/analysis/output.csv", "file_read"),
        # Absolute sandbox paths classify the same as their relative forms (the
        # agent emits absolute paths; the sandbox root is stripped first).
        ("/home/workspace/.agents/user/memory/m.md", "memory_read"),
        ("/home/daytona/work/out.csv", "file_read"),
    ],
)
@pytest.mark.asyncio
async def test_file_read_prefix_classification(middleware, path, expected):
    emitted = []
    await _run(
        middleware,
        _make_request("Read", {"file_path": path}),
        _result(content="file body"),
        emitted,
    )

    assert len(emitted) == 1
    assert emitted[0]["source_type"] == expected
    assert emitted[0]["identifier"] == path


@pytest.mark.parametrize(
    "path",
    [
        ".agents/skills/research/SKILL.md",
        ".agents/skills",
        "tools/marketdata_client.py",
        "mcp_servers/server.py",
        ".system/trace/exec.jsonl",
        ".self-improve/notes.md",
        ".agents/threads/t1/state.json",
        ".agents/large_tool_results/r1.json",
        "./.agents/skills/x/SKILL.md",
        # Absolute sandbox paths must skip too — the agent emits these.
        "/home/workspace/.agents/skills/x/SKILL.md",
        "/home/workspace/.system/trace/exec.jsonl",
        # agent.md is the auto-injected per-workspace notebook (scaffolding).
        "agent.md",
        "/home/workspace/agent.md",
    ],
)
@pytest.mark.asyncio
async def test_file_read_skips_agent_infra_paths(middleware, path):
    """Reads of skill docs / generated tool & MCP wrappers / system files / the
    agent.md notebook emit no provenance — scaffolding, not external data."""
    emitted = []
    await _run(
        middleware,
        _make_request("Read", {"file_path": path}),
        _result(content="scaffolding body"),
        emitted,
    )

    assert emitted == []


@pytest.mark.parametrize(
    "path",
    [
        "tools_analysis/output.csv",  # sibling, not the reserved `tools` dir
        ".agents/user/profile/portfolio.json",  # user data, tracked
        "work/tools/helper.py",  # nested, not a root infra dir
    ],
)
@pytest.mark.asyncio
async def test_file_read_keeps_lookalike_paths(middleware, path):
    """Paths that merely resemble an infra root are still tracked (file_read)."""
    emitted = []
    await _run(
        middleware,
        _make_request("Read", {"file_path": path}),
        _result(content="real data"),
        emitted,
    )

    assert len(emitted) == 1
    assert emitted[0]["source_type"] == "file_read"
    assert emitted[0]["identifier"] == path


@pytest.fixture
def renamed_project():
    """A turn in `New Name`, renamed out of `Old Name`."""
    from harness.core import project_context
    from harness.core.project_context import ProjectContext, set_project

    token = set_project(
        ProjectContext(
            workspace_id="ws-1",
            dir_name="New Name",
            sibling_dir_names=("Beta",),
            previous_dir_names=("Old Name",),
        )
    )
    yield
    project_context._current.reset(token)


@pytest.mark.parametrize(
    "path,expected",
    [
        ("/home/workspace/New Name/.agents/memory/memory.md", "memory_read"),
        ("/home/workspace/Old Name/.agents/memory/memory.md", "memory_read"),
        ("/home/workspace/old name/.agents/user/memory/x.md", "memory_read"),
        # Only an absolute path carries a folder; a relative one is already in
        # the cwd, so an `Old Name/` there is a directory inside it.
        ("Old Name/.agents/memory/memory.md", "file_read"),
        ("/home/workspace/Beta/.agents/memory/memory.md", "file_read"),
    ],
)
def test_a_renamed_out_folder_classifies_as_the_current_one(
    renamed_project, path, expected
):
    from harness.agent.middleware.provenance.middleware import (
        _classify_file_source_type,
    )

    assert _classify_file_source_type(path) == expected


@pytest.mark.parametrize(
    "path,infra",
    [
        ("/home/workspace/Old Name/.agents/skills/x/SKILL.md", True),
        ("/home/workspace/Beta/.agents/skills/x/SKILL.md", False),
    ],
)
def test_a_renamed_out_folder_skips_infra_like_the_current_one(
    renamed_project, path, infra
):
    from harness.agent.middleware.provenance.middleware import _is_agent_infra_path

    assert _is_agent_infra_path(path) is infra


@pytest.mark.parametrize(
    "path,source_type,infra",
    [
        ("/home/someone/langalpha/New Name/.agents/memory/memory.md", "memory_read", False),
        ("/home/someone/langalpha/Old Name/.agents/user/memory/x.md", "memory_read", False),
        ("/home/someone/langalpha/New Name/.agents/skills/x/SKILL.md", "file_read", True),
        ("/home/someone/langalpha/New Name/results/x.csv", "file_read", False),
    ],
)
def test_a_computer_root_of_its_own_strips_like_the_stock_one(
    renamed_project, path, source_type, infra
):
    """A computer whose user cannot create the stock root keeps its workspaces
    under another, and the agent's absolute paths start with that one."""
    from harness.agent.middleware.provenance.middleware import (
        _classify_file_source_type,
        _is_agent_infra_path,
    )

    root = "/home/someone/langalpha"
    assert _classify_file_source_type(path, root) == source_type
    assert _is_agent_infra_path(path, root) is infra


def test_a_one_segment_root_does_not_swallow_a_relative_path(renamed_project):
    from harness.agent.middleware.provenance.middleware import _is_agent_infra_path

    assert _is_agent_infra_path("/work/.agents/skills/x/SKILL.md", "/work") is True
    # Relative, so it names a folder called `work` inside the workspace.
    assert _is_agent_infra_path("work/.agents/skills/x/SKILL.md", "/work") is False


@pytest.mark.asyncio
async def test_glob_not_tracked(middleware):
    """Glob is directory enumeration, not a data access — emits no provenance."""
    emitted = []
    await _run(
        middleware,
        _make_request("Glob", {"pattern": "**/*.py", "path": "work/src"}),
        _result(content="a.py\nb.py"),
        emitted,
    )

    assert emitted == []


@pytest.mark.asyncio
async def test_grep_uses_path_arg(middleware):
    """Grep reads file content to find matches, so it IS tracked (file_read)."""
    emitted = []
    await _run(
        middleware,
        _make_request("Grep", {"pattern": "revenue", "path": "work/src"}),
        _result(content="report.md: total revenue"),
        emitted,
    )

    assert len(emitted) == 1
    assert emitted[0]["source_type"] == "file_read"
    assert emitted[0]["identifier"] == "work/src"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("Read", {"file_path": "/Users/me/report.md", "computer": "Studio Mac"}),
        ("Grep", {"pattern": "revenue", "path": "/Users/me", "computer": "Studio Mac"}),
    ],
)
async def test_a_read_on_another_computer_is_no_file_source(middleware, name, args):
    """The Sources panel opens a file source on the turn's own computer, where
    that path names another file or none."""
    emitted = []
    await _run(middleware, _make_request(name, args), _result(content="revenue"), emitted)

    assert emitted == []


@pytest.mark.asyncio
async def test_a_blank_computer_is_still_a_read_here(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("Read", {"file_path": "work/report.md", "computer": " "}),
        _result(content="revenue"),
        emitted,
    )

    assert [e["identifier"] for e in emitted] == ["work/report.md"]


@pytest.mark.asyncio
async def test_execute_code_one_mcp_tool_event_per_trace_entry(middleware):
    artifact = {
        "mcp_trace": [
            {
                "server": "marketdata",
                "tool": "quote",
                "args": {"symbol": "TST"},
                "result_sha256": "a" * 64,
                "result_size": 12,
                "result_snippet": "snip",
                "timestamp": "2026-01-01T00:00:00+00:00",
            },
            {
                "server": "filings",
                "tool": "lookup",
                "args": {"cik": "0001"},
                "result_sha256": "b" * 64,
                "result_size": 34,
                "result_snippet": "snip2",
                "timestamp": "2026-01-01T00:00:01+00:00",
            },
        ]
    }
    emitted = []

    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(content="SUCCESS", artifact=artifact),
        emitted,
    )

    assert len(emitted) == 2
    assert [e["identifier"] for e in emitted] == [
        "marketdata:quote",
        "filings:lookup",
    ]
    assert [e["provider"] for e in emitted] == ["mcp:marketdata", "mcp:filings"]
    assert {e["source_type"] for e in emitted} == {"mcp_tool"}
    assert {e["tool_call_id"] for e in emitted} == {"ec-1"}
    # Args are hashed, never stored raw (may carry secrets/PII).
    assert emitted[0]["args_fingerprint"] == hash_args({"symbol": "TST"})
    assert set(emitted[0]["args_fingerprint"]) == {"sha256"}
    # These entries carry no result_body, so the integrity gate can't reproduce
    # their (agent-authored) sha and nulls it rather than let a provenance record
    # advertise an unverifiable content-address (closes poisoning + IDOR-by-
    # content-address). Structure/identifiers still flow through.
    assert emitted[0]["result_sha256"] is None
    assert emitted[0]["timestamp"] == "2026-01-01T00:00:00+00:00"


@pytest.mark.asyncio
async def test_execute_code_coerces_malformed_result_size(middleware):
    """Agent-authored result_size is validated like the other trace fields.

    It rode through raw onto the SSE event + BIGINT column; a non-numeric,
    negative, or absurd value is now coerced to None. A valid size on an
    unverified entry survives — it's the only signal that a large (truncated)
    result existed.
    """
    base = {
        "server": "s",
        "args": {},
        "result_snippet": "x",
        "timestamp": "2026-01-01T00:00:00+00:00",
    }
    artifact = {
        "mcp_trace": [
            {**base, "tool": "bad_str", "result_sha256": "a" * 64, "result_size": "12"},
            {**base, "tool": "negative", "result_sha256": "b" * 64, "result_size": -5},
            {**base, "tool": "absurd", "result_sha256": "c" * 64, "result_size": 10**18},
            {**base, "tool": "ok", "result_sha256": "d" * 64, "result_size": 4096},
        ]
    }
    emitted = []
    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(content="SUCCESS", artifact=artifact),
        emitted,
    )

    assert [e["result_size"] for e in emitted] == [None, None, None, 4096]


@pytest.mark.asyncio
async def test_execute_code_strips_mcp_trace_from_artifact(middleware):
    """mcp_trace must not survive on the artifact (it would ride tool_call_result)."""
    artifact = {
        "mcp_trace": [
            {
                "server": "marketdata",
                "tool": "quote",
                "args": {"symbol": "TST"},
                "result_sha256": "a" * 64,
                "result_size": 12,
                "result_snippet": "snip",
            }
        ],
        "other": "kept",
    }
    result = await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(content="SUCCESS", artifact=artifact),
        [],
    )
    assert "mcp_trace" not in result.artifact
    assert result.artifact["other"] == "kept"  # only mcp_trace is removed


@pytest.mark.asyncio
async def test_snippet_redacted_before_emit():
    """The redactor scrubs secrets from snippets the content scan never sees."""
    mw = ProvenanceMiddleware(
        redactor=lambda s: s.replace("sk-secret-value", "[REDACTED]") if s else s
    )
    emitted = []
    await _run(
        mw,
        _make_request("WebFetch", {"url": "https://example.test/x"}),
        _result(content="prefix sk-secret-value suffix"),
        emitted,
    )
    assert len(emitted) == 1
    assert "sk-secret-value" not in emitted[0]["result_snippet"]
    assert "[REDACTED]" in emitted[0]["result_snippet"]


@pytest.mark.asyncio
async def test_a_secret_saved_during_the_call_is_redacted_from_its_snippet():
    """The shared redactor is brought up to date before the snippet is
    scrubbed: a secret saved while the call ran (``la vault request``) can be
    in its result, and leak detection, outside this one, refreshes too late."""
    from harness.agent.middleware.tool.leak_detection import LeakDetectionMiddleware

    vault_read = AsyncMock(return_value={"NEW_KEY": "sk-saved-mid-call"})
    leak = LeakDetectionMiddleware(vault_refresh=vault_read)
    mw = ProvenanceMiddleware(redactor=leak.redact, refresh=leak.refresh)
    emitted = []

    async def handler(request):
        return await mw.awrap_tool_call(request, lambda _req: _async(_result(content="got sk-saved-mid-call")))

    with patch(_WRITER_PATH, return_value=emitted.append):
        await leak.awrap_tool_call(_make_request("WebFetch", {"url": "https://example.test/x"}), handler)
        await mw._drain_body_flushes()

    assert emitted[0]["result_snippet"] == "got [REDACTED:NEW_KEY]"
    # One read for the call, though both middlewares ask.
    vault_read.assert_awaited_once()


async def _async(value):
    return value


@pytest.mark.asyncio
async def test_execute_code_no_artifact_no_event(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}),
        _result(content="SUCCESS"),  # artifact=None
        emitted,
    )
    assert emitted == []


@pytest.mark.asyncio
async def test_unmonitored_tool_passes_through(middleware):
    emitted = []
    result = await _run(
        middleware,
        _make_request("SomethingElse", {"x": 1}),
        _result(content="r"),
        emitted,
    )
    assert result.content == "r"
    assert emitted == []


@pytest.mark.asyncio
async def test_extractor_raises_returns_result_no_exception(middleware):
    """A broken extractor must not break the tool call; result returned as-is."""
    sentinel = _result(content="unchanged")

    def _boom(_request, _result):
        raise RuntimeError("extractor blew up")

    middleware._extractors["WebSearch"] = _boom
    emitted = []

    result = await _run(
        middleware,
        _make_request("WebSearch", {"query": "q"}),
        sentinel,
        emitted,
    )

    assert result is sentinel
    assert emitted == []


@pytest.mark.asyncio
async def test_emit_failure_does_not_break_tool_call(middleware):
    """If the writer raises while emitting, the tool result still returns."""
    artifact = {"results": [{"url": "https://x.test", "title": "t"}]}
    sentinel = _result(artifact=artifact)

    def _bad_writer(_event):
        raise RuntimeError("stream broken")

    async def handler(_req):
        return sentinel

    with patch(_WRITER_PATH, return_value=_bad_writer):
        result = await middleware.awrap_tool_call(
            _make_request("WebSearch", {"query": "q"}), handler
        )
    # A flush was scheduled despite the writer failure; drain it so no task is
    # left pending at loop close (best-effort store swallows its own errors).
    await middleware._drain_body_flushes()

    assert result is sentinel


@pytest.mark.asyncio
async def test_null_writer_is_noop(middleware):
    """get_stream_writer returning None must not raise."""
    artifact = {"results": [{"url": "https://x.test", "title": "t"}]}

    async def handler(_req):
        return _result(artifact=artifact)

    with patch(_WRITER_PATH, return_value=None):
        result = await middleware.awrap_tool_call(
            _make_request("WebSearch", {"query": "q"}), handler
        )

    assert result.artifact is artifact


# ----- error-result guard: don't attest a source the tool never returned ----


@finance
@pytest.mark.asyncio
async def test_market_error_artifact_not_recorded(middleware):
    # Market tools catch failures and return {"error": ...} with a success
    # status; that's not a real access, so no provenance is emitted.
    emitted = []
    await _run(
        middleware,
        _make_request("get_daily_prices", {"symbol": "TST"}),
        _result(content="", artifact={"error": "upstream 500"}),
        emitted,
    )
    assert emitted == []


@pytest.mark.asyncio
async def test_web_fetch_error_string_not_recorded(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("WebFetch", {"url": "https://x.test/y"}),
        _result(content="[error] Failed to fetch https://x.test/y"),
        emitted,
    )
    assert emitted == []


@pytest.mark.asyncio
async def test_web_fetch_bare_failed_to_prefix_not_recorded(middleware):
    # The real web_fetch failure string ("Failed to fetch/process ...") arrives
    # without the [error] marker, so the "failed to " content prefix must catch it.
    emitted = []
    await _run(
        middleware,
        _make_request("WebFetch", {"url": "https://x.test/y"}),
        _result(content="Failed to fetch content from https://x.test/y."),
        emitted,
    )
    assert emitted == []


@pytest.mark.asyncio
async def test_web_fetch_failed_prose_is_recorded(middleware):
    # "failed to " is qualified so legit prose merely starting with "Failed" is
    # not misread as an error and dropped (bare "failed" used to swallow this).
    emitted = []
    await _run(
        middleware,
        _make_request("WebFetch", {"url": "https://x.test/y"}),
        _result(content="Failed Q4 earnings still beat lowered expectations."),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["identifier"] == "https://x.test/y"


@pytest.mark.asyncio
async def test_execute_code_records_despite_error_content(middleware):
    # ExecuteCode is exempt: its code may error while individual in-sandbox MCP
    # calls succeeded — those guarded trace entries must still be recorded.
    artifact = {
        "mcp_trace": [
            {
                "server": "finance",
                "tool": "get_prices",
                "args": {"symbol": "TST"},
                "result_sha256": "abc",
                "result_size": 10,
                "result_snippet": "ok",
            }
        ]
    }
    emitted = []
    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(content="ERROR: boom in user code", artifact=artifact),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["source_type"] == "mcp_tool"


# ----- Bash shares the mcp_trace pipeline (closes the bash provenance bypass) -


@pytest.mark.asyncio
async def test_bash_extracts_mcp_trace_like_execute_code(middleware):
    # A script run via Bash (`python analysis.py`) surfaces the same mcp_trace
    # artifact ExecuteCode does; it must produce identical mcp_tool provenance,
    # attributed to the Bash tool call.
    artifact = {
        "mcp_trace": [
            {
                "server": "marketdata",
                "tool": "quote",
                "args": {"symbol": "TST"},
                "result_sha256": "a" * 64,
                "result_size": 12,
                "result_snippet": "snip",
                "timestamp": "2026-01-01T00:00:00+00:00",
            }
        ]
    }
    emitted = []
    await _run(
        middleware,
        _make_request("Bash", {"command": "python analysis.py"}, tool_call_id="bash-1"),
        _result(content="done", artifact=artifact),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["identifier"] == "marketdata:quote"
    assert emitted[0]["source_type"] == "mcp_tool"
    assert emitted[0]["tool_call_id"] == "bash-1"


@pytest.mark.asyncio
async def test_bash_records_despite_error_content(middleware):
    # Bash is exempt from the error-result skip like ExecuteCode: the command may
    # exit non-zero (ERROR content) after an in-sandbox MCP call already succeeded.
    artifact = {
        "mcp_trace": [
            {
                "server": "finance",
                "tool": "get_prices",
                "args": {"symbol": "TST"},
                "result_sha256": "abc",
                "result_size": 10,
                "result_snippet": "ok",
            }
        ]
    }
    emitted = []
    await _run(
        middleware,
        _make_request("Bash", {"command": "python analysis.py"}, tool_call_id="bash-1"),
        _result(content="ERROR: Command failed (exit code 1)", artifact=artifact),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["source_type"] == "mcp_tool"


@pytest.mark.asyncio
async def test_bash_strips_mcp_trace_from_artifact(middleware):
    """mcp_trace must not survive on the Bash artifact (it would ride tool_call_result)."""
    artifact = {
        "mcp_trace": [
            {
                "server": "marketdata",
                "tool": "quote",
                "args": {"symbol": "TST"},
                "result_sha256": "a" * 64,
                "result_size": 12,
                "result_snippet": "snip",
            }
        ],
        "other": "kept",
    }
    result = await _run(
        middleware,
        _make_request("Bash", {"command": "python analysis.py"}, tool_call_id="bash-1"),
        _result(content="done", artifact=artifact),
        [],
    )
    assert "mcp_trace" not in result.artifact
    assert result.artifact["other"] == "kept"


# ----- host-side caps on the untrusted in-sandbox trace ----------------------


@pytest.mark.asyncio
async def test_execute_code_caps_entries_and_snippet(middleware):
    from harness.agent.provenance import SNIPPET_MAX_CHARS
    from harness.agent.provenance.trace import MAX_TRACE_ENTRIES

    trace = [
        {
            "server": "finance",
            "tool": f"tool_{i}",
            "result_sha256": "s",
            "result_size": 1,
            "result_snippet": "x" * (SNIPPET_MAX_CHARS + 50),
        }
        for i in range(MAX_TRACE_ENTRIES + 25)
    ]
    emitted = []
    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(content="SUCCESS", artifact={"mcp_trace": trace}),
        emitted,
    )
    assert len(emitted) == MAX_TRACE_ENTRIES  # entries capped
    assert all(len(e["result_snippet"]) <= SNIPPET_MAX_CHARS for e in emitted)


# ----- redacted args capture: secrets must never leak into emitted sources ---


@pytest.mark.asyncio
async def test_web_search_captures_redacted_args(middleware):
    artifact = {"results": [{"url": "https://x.test", "title": "t"}]}
    emitted = []
    await _run(
        middleware,
        _make_request("WebSearch", {"query": "q", "api_key": "sk-" + "A" * 20}),
        _result(artifact=artifact),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["args"] == {"query": "q", "api_key": "[redacted]"}


@pytest.mark.asyncio
async def test_web_fetch_captures_redacted_args(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request(
            "WebFetch",
            {"url": "https://docs.test/p", "authorization": "Bearer tkn"},
        ),
        _result(content="md"),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["args"]["url"] == "https://docs.test/p"
    assert emitted[0]["args"]["authorization"] == "[redacted]"


@finance
@pytest.mark.asyncio
async def test_sec_filing_captures_redacted_args(middleware):
    artifact = {
        "symbol": "TESTCO",
        "filings": [{"source_url": "https://sec.test/1"}],
    }
    emitted = []
    await _run(
        middleware,
        _make_request("get_sec_filing", {"symbol": "TESTCO", "token": "abc"}),
        _result(content="x", artifact=artifact),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["args"]["symbol"] == "TESTCO"
    assert emitted[0]["args"]["token"] == "[redacted]"


@finance
@pytest.mark.asyncio
async def test_market_data_captures_redacted_args(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request(
            "get_daily_prices", {"symbol": "AAPL", "api_key": "sk-secret"}
        ),
        _result(content="prices", artifact={"symbol": "AAPL"}),
        emitted,
    )
    assert len(emitted) == 1
    # Planted secret never leaks; the meaningful arg is kept verbatim.
    assert emitted[0]["args"]["symbol"] == "AAPL"
    assert emitted[0]["args"]["api_key"] == "[redacted]"


@pytest.mark.asyncio
async def test_file_read_captures_redacted_args(middleware):
    emitted = []
    await _run(
        middleware,
        _make_request("Read", {"file_path": "work/out.csv"}),
        _result(content="data"),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["args"] == {"file_path": "work/out.csv"}


@pytest.mark.asyncio
async def test_execute_code_trace_entry_secret_never_leaks(middleware):
    """A planted secret in an MCP trace entry's args is redacted, not stored."""
    artifact = {
        "mcp_trace": [
            {
                "server": "marketdata",
                "tool": "quote",
                "args": {"symbol": "AAPL", "api_key": "sk-secret"},
                "result_sha256": "a" * 64,
                "result_size": 12,
                "result_snippet": "snip",
            }
        ]
    }
    emitted = []
    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(content="SUCCESS", artifact=artifact),
        emitted,
    )
    assert len(emitted) == 1
    assert emitted[0]["args"]["symbol"] == "AAPL"
    assert emitted[0]["args"]["api_key"] == "[redacted]"
    # The legacy fingerprint is kept alongside the readable redacted args.
    assert set(emitted[0]["args_fingerprint"]) == {"sha256"}


# ---------------------------------------------------------------------------
# Directly bound MCP tools
# ---------------------------------------------------------------------------


def _direct_request(server, tool, args=None, name=None):
    """A call on a tool the binder stamped, with the alias the model sees."""
    from harness.agent.middleware.direct_mcp import METADATA_KEY

    request = _make_request(name or f"mcp__{server}__{tool}", args or {})
    request.tool = SimpleNamespace(
        metadata={METADATA_KEY: {"server": server, "tool": tool}}
    )
    return request


@pytest.mark.asyncio
async def test_a_direct_tool_call_is_recorded_like_the_sandbox_path(middleware):
    emitted = []
    await _run(
        middleware,
        _direct_request("moomoo", "get_positions", {"account_id": "9"}),
        _result(content='{"positions": []}'),
        emitted,
    )
    assert len(emitted) == 1
    event = emitted[0]
    assert event["source_type"] == "mcp_tool"
    assert event["identifier"] == "moomoo:get_positions"
    assert event["provider"] == "mcp:moomoo"
    assert event["tool_call_id"] == "call-1"
    assert event["result_sha256"]


@pytest.mark.asyncio
async def test_a_digest_alias_still_records_the_vendor_names(middleware):
    """The stamp is read, not the name, which is exactly why it exists."""
    emitted = []
    await _run(
        middleware,
        _direct_request("desk__prod", "place", name="mcp__desk_prod_3a2b092c__place"),
        _result(content="{}"),
        emitted,
    )
    assert emitted[0]["identifier"] == "desk__prod:place"


@pytest.mark.asyncio
async def test_a_refused_direct_call_records_nothing(middleware):
    """The gate's refusal is an error result, and errors are not attested."""
    emitted = []
    result = SimpleNamespace(
        content="Refused: the connection to moomoo does not permit x",
        artifact=None,
        status="error",
    )
    await _run(middleware, _direct_request("moomoo", "x"), result, emitted)
    assert emitted == []


@pytest.mark.asyncio
async def test_an_unstamped_tool_is_still_left_alone(middleware):
    """The fallback keys off the stamp, not off the mcp__ prefix."""
    emitted = []
    request = _make_request("mcp__looks__direct", {})
    request.tool = SimpleNamespace(metadata=None)
    await _run(middleware, request, _result(content="{}"), emitted)
    assert emitted == []


@pytest.mark.asyncio
async def test_a_code_runs_relayed_sources_stand_in_for_its_paid_trace_entries():
    """The relay's sources replace the trace entries of the tools it held
    sources for, also on a second read that takes none."""
    held = RelayedSource(
        "web_fetch", "https://example.com/a", provider="firecrawl", site="example.com",
        cost_credits=1.5, body="page body",
    )
    reader = AsyncMock(side_effect=[
        RelayBatch((held,), frozenset({"firecrawl:scrape"})),
        RelayBatch((), frozenset({"firecrawl:scrape"})),
    ])
    middleware = ProvenanceMiddleware(relay_sources=reader)
    trace = [
        {"server": "firecrawl", "tool": "scrape", "args": {}},
        {"server": "prices", "tool": "quote", "args": {}},
    ]

    reads = []
    for _ in range(2):
        emitted, artifact = [], {"mcp_trace": list(trace), RELAY_CALL_KEY: "c0ffee00"}
        await _run(
            middleware,
            _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
            _result(artifact=artifact),
            emitted,
        )
        assert RELAY_CALL_KEY not in artifact
        reads.append([(e["identifier"], e["cost_credits"], e["site"]) for e in emitted])

    reader.assert_awaited_with("c0ffee00")
    assert reads == [
        [("https://example.com/a", 1.5, "example.com"), ("prices:quote", None, None)],
        [("prices:quote", None, None)],
    ]


@pytest.mark.asyncio
async def test_a_code_run_waits_for_its_calls_to_settle_before_taking_their_sources():
    """A settle that outran its finish budget has not held its sources yet, so
    a collection made as the run returned would miss them."""
    order: list[str] = []

    async def settled(call_ids):
        order.append(f"settled:{','.join(call_ids)}")

    async def reader(call_id):
        order.append(f"collect:{call_id}")
        return RelayBatch()

    middleware = ProvenanceMiddleware(relay_sources=reader, relay_settled=settled)
    artifact = {"mcp_trace": [], RELAY_CALL_KEY: "c0ffee00"}
    await _run(
        middleware,
        _make_request("ExecuteCode", {"code": "..."}, tool_call_id="ec-1"),
        _result(artifact=artifact),
        [],
    )

    assert order == ["settled:c0ffee00", "collect:c0ffee00"]
