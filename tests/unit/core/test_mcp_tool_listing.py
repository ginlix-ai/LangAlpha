"""What each MCP client takes from a server's ``tools/list``: every page of
it, less the tools the server keeps for its own app."""

from __future__ import annotations

import contextlib
import itertools

import pytest
from mcp.client import Client
from mcp.server.lowlevel import Server
from mcp.types import ListToolsResult

from harness.config.core import MCPServerConfig
from harness.core import mcp_schema
from harness.core.mcp_registry import MCPServerConnector
from harness.core.mcp_sanitize import app_only
from harness.core.mcp_schema import list_all_tools
from harness.core.sandbox import mcp_client_runtime as sandbox_client
from src.server.services import mcp_probe
from src.server.services.mcp_app_meta import app_uri, app_visible

APP_ONLY = {"ui": {"visibility": ["app"]}}


def _tool(name: str, meta: dict | None = None, description: str = "") -> dict:
    return {
        "name": name, "description": description,
        "inputSchema": {"type": "object"}, "_meta": meta,
    }


def _pages(pages: dict):
    """The reply to each cursor, from ``{cursor: (tools, next cursor)}``."""
    def reply(cursor):
        tools, following = pages[cursor]
        return {"tools": tools} | ({} if following is None else {"nextCursor": following})
    return reply


PAGED = _pages({
    None: ([_tool("first"), _tool("save_page_state", APP_ONLY)], "2"),
    "2": ([_tool("second")], "3"),
    "3": ([_tool("third")], None),
})


def _endless():
    count = itertools.count()
    return lambda cursor: {"tools": [], "nextCursor": f"page-{next(count)}"}


def _server(reply) -> Server:
    async def on_list_tools(ctx, params) -> ListToolsResult:
        return ListToolsResult.model_validate(reply(params.cursor if params else None))

    return Server("paged", version="1", on_list_tools=on_list_tools)


async def _on_the_host(reply) -> list[str]:
    failure = None
    async with Client(_server(reply)) as client:
        # Raised outside the client, whose task group would wrap it.
        try:
            return [t.name for t in await list_all_tools(client)]
        except RuntimeError as e:
            failure = e
    raise failure


async def _in_the_sandbox(reply) -> list[str]:
    def exchange(request, deadline):
        return {"result": reply(request["params"].get("cursor"))}

    tools = sandbox_client._list_all_tools("paged", {"mode": "legacy"}, exchange)
    # The host drops a repeated name when it sanitizes what the sandbox reports.
    return list(dict.fromkeys(t["name"] for t in tools))


CLIENTS = pytest.mark.parametrize("names", [_on_the_host, _in_the_sandbox])


@CLIENTS
@pytest.mark.asyncio
async def test_an_empty_cursor_is_not_the_end(names):
    pages = {None: ([_tool("a")], ""), "": ([_tool("b")], "x"), "x": ([_tool("c")], None)}
    assert await names(_pages(pages)) == ["a", "b", "c"]


@CLIENTS
@pytest.mark.asyncio
async def test_a_server_that_ignores_cursors_keeps_its_one_page(names, monkeypatch):
    # Its page is counted once: over half the cap is still under it.
    monkeypatch.setattr(mcp_schema, "LIST_MAX_BYTES", 2_000)
    monkeypatch.setattr(sandbox_client, "_REPLY_MAX_BYTES", 2_000)
    page = {"tools": [_tool("a", description="x" * 1_200)], "nextCursor": "x"}
    assert await names(lambda cursor: page) == ["a"]


@CLIENTS
@pytest.mark.parametrize(
    "pages",
    [
        {None: ([_tool("a")], "x"), "x": ([_tool("b")], "x")},
        # Two pages alike in a row, but the cursor is an earlier page's.
        {None: ([_tool("a")], "x"), "x": ([_tool("b")], "y"), "y": ([_tool("b")], "x")},
        # It took a cursor once, so a page it is stuck on is not its whole list.
        {None: ([_tool("a")], "x"), "x": ([_tool("b")], "y"), "y": ([_tool("b")], "y")},
    ],
)
@pytest.mark.asyncio
async def test_a_cursor_that_comes_round_with_other_tools_fails_the_list(names, pages):
    # It said there is more and never reached it, so what was read is not a list.
    with pytest.raises(RuntimeError, match="came round again"):
        await names(_pages(pages))


@CLIENTS
@pytest.mark.asyncio
async def test_a_list_that_never_ends_fails(names):
    with pytest.raises(RuntimeError, match="exceeds 100 pages"):
        await names(_endless())


@CLIENTS
@pytest.mark.asyncio
async def test_a_last_page_past_the_size_cap_fails_the_list(names, monkeypatch):
    monkeypatch.setattr(mcp_schema, "LIST_MAX_BYTES", 2_000)
    monkeypatch.setattr(sandbox_client, "_REPLY_MAX_BYTES", 2_000)
    pages = {None: ([_tool("a")], "x"), "x": ([_tool("b", description="x" * 2_000)], None)}
    with pytest.raises(RuntimeError, match="exceeds 2000"):
        await names(_pages(pages))


@CLIENTS
@pytest.mark.asyncio
async def test_a_list_is_counted_in_bytes(names, monkeypatch):
    monkeypatch.setattr(mcp_schema, "LIST_MAX_BYTES", 2_000)
    monkeypatch.setattr(sandbox_client, "_REPLY_MAX_BYTES", 2_000)
    with pytest.raises(RuntimeError, match="exceeds 2000 bytes"):
        await names(lambda _: {"tools": [_tool("a", description="\u754c" * 1_000)]})


@pytest.mark.asyncio
async def test_the_host_asks_again_whatever_the_server_lets_it_cache():
    lists = iter([[], [_tool("a")]])
    async with Client(_server(lambda _: {"tools": next(lists), "ttlMs": 60_000})) as client:
        assert await list_all_tools(client) == []
        assert [t.name for t in await list_all_tools(client)] == ["a"]


@pytest.mark.parametrize("page", [{}, {"tools": "oops"}, {"tools": [], "nextCursor": 4}, None])
def test_the_sandbox_refuses_a_page_that_is_not_one(page):
    # The SDK validates the host's; the sandbox reads the raw reply.
    replies = iter([{"result": PAGED(None)}, {"result": page}])
    with pytest.raises(RuntimeError, match="malformed tools/list reply"):
        sandbox_client._list_all_tools("paged", {"mode": "legacy"}, lambda *_: next(replies))


@pytest.mark.asyncio
async def test_the_registry_reads_every_page_and_leaves_out_app_tools():
    connector = MCPServerConnector(
        MCPServerConfig(name="paged", transport="http", url="https://example.com/mcp"), quiet=True
    )
    async with Client(_server(PAGED)) as connector.session:
        await connector._discover_tools()

    assert [t.name for t in connector.tools] == ["first", "second", "third"]


async def _probed(monkeypatch, reply):
    async def pin(url):
        return url

    async def preflight(*args):
        return None, "none"

    monkeypatch.setattr(mcp_probe, "pin_public_url", pin)
    monkeypatch.setattr(mcp_probe, "_preflight", preflight)
    monkeypatch.setattr(
        mcp_probe, "pinned_discovery_client", lambda *a, **k: contextlib.nullcontext()
    )
    monkeypatch.setattr(mcp_probe, "streamable_http_client", lambda *a, **k: _server(reply))
    return await mcp_probe.probe_remote_server("https://example.com/mcp", {})


@pytest.mark.asyncio
async def test_the_probe_reads_every_page_and_says_which_tools_it_left_out(monkeypatch):
    outcome = await _probed(monkeypatch, PAGED)

    assert outcome.ok, outcome.error
    assert [t["name"] for t in outcome.tools] == ["first", "second", "third"]
    assert [name for name, _ in outcome.skipped] == ["save_page_state"]
    assert all("meta" not in t for t in outcome.tools)


@pytest.mark.asyncio
async def test_an_unfinished_list_is_a_failed_probe(monkeypatch):
    # A failure keeps the last good snapshot; a short success would replace it.
    outcome = await _probed(monkeypatch, _endless())

    assert not outcome.ok
    assert "exceeds 100 pages" in outcome.error


@pytest.mark.parametrize(
    ("meta", "expected"),
    [
        (APP_ONLY, True),
        ({"ui": {"visibility": []}}, True),
        ({"ui": {"visibility": ["model"]}}, False),
        ({"ui": {"visibility": ["model", "app"]}}, False),
        ({"ui": {"resourceUri": "ui://a/b.html"}}, False),
        ({"ui": {"visibility": "app"}}, False),
        ({"ui": None}, False),
        (None, False),
    ],
)
def test_only_a_visibility_without_the_model_is_app_only(meta, expected):
    assert app_only(meta) is expected


@pytest.mark.parametrize(
    "meta,uri",
    [
        ({"ui": {"resourceUri": "ui://x/view.html"}}, "ui://x/view.html"),
        ({"ui/resourceUri": "ui://x/old.html"}, "ui://x/old.html"),
        ({"ui": {"resourceUri": "https://x.com/view"}}, None),
        ({"ui": "ui://x"}, None),
        (None, None),
    ],
)
def test_a_tool_names_its_page_in_either_spelling_and_only_as_a_ui_address(meta, uri):
    assert app_uri(meta) == uri


def test_a_page_may_call_what_is_not_kept_for_the_model():
    assert app_visible(None)
    assert app_visible(APP_ONLY)
    assert not app_visible({"ui": {"visibility": ["model"]}})
