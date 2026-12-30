"""What a connector's page shown in the chat is given, may read and may call."""

from __future__ import annotations

import json
from types import SimpleNamespace

import httpx2
import pytest

from src.server.services import mcp_apps
from src.server.services.egress import direct_tools
from src.server.services.egress.standing import Standing
from src.server.services.mcp_app_meta import APP_MIME, MAX_CALL_BYTES, app_uri, connector_key
from src.server.services.mcp_tool_split import DirectServerTools, DirectTool
from src.server.services.tool_binding import Resolved

WORKSPACE = {"workspace_id": "ws-1", "computer_id": "c-1"}
URI = "ui://draw/view.html"
ADDRESS = "https://draw.example/mcp"
CONNECTOR = connector_key(ADDRESS)


class _Client:
    """The relay's client: what the server lists, serves and answers."""

    def __init__(self, tools=(), pages=()):
        self.tools, self.pages, self.called = tools, pages, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def list_tools(self):
        return self.tools

    async def read_resource(self, uri):
        return self.pages

    async def call_tool_mcp(self, name, arguments):
        self.called.append((name, arguments))
        return SimpleNamespace(model_dump=lambda **_: {"content": [], "isError": True})


def _tool(name, visibility=None):
    return SimpleNamespace(name=name, meta={"ui": {"visibility": visibility}} if visibility else None)


def _page(meta=None):
    return SimpleNamespace(mime_type=APP_MIME, text="<p>hi</p>", meta=meta)


@pytest.fixture
def server(monkeypatch):
    """Connects ``client`` behind a standing the test can turn into a refusal."""

    def connect(client, standing=Standing(None, (), {}, ADDRESS), dials=ADDRESS):
        async def grants(computer_id, *, user_id):
            return {"draw": "grant-1"}

        async def grant(grant_id):
            return {"destination_url": dials}

        async def stands(user_id, name, tool, *, workspace_id):
            return standing

        monkeypatch.setattr(mcp_apps, "EGRESS_RELAY_SECRET", "s" * 32)
        monkeypatch.setattr(mcp_apps, "active_relay_grants_for_computer", grants)
        monkeypatch.setattr(mcp_apps, "fetch_grant_for_relay", grant)
        monkeypatch.setattr(mcp_apps, "relay_mcp_client", lambda grant_id, token, check_results: client)
        monkeypatch.setattr(mcp_apps, "connection_standing", stands)
        return client

    return connect


async def _read():
    return await mcp_apps.read_page("u", WORKSPACE, "draw", "view", CONNECTOR, URI)


async def _call(tool="save", arguments=None):
    return await mcp_apps.call_tool("u", WORKSPACE, "draw", tool, CONNECTOR, arguments or {})


@pytest.mark.asyncio
async def test_a_page_comes_with_its_frame_and_the_tools_opened_to_it(server):
    csp = {"resourceDomains": ["https://cdn.example.com"]}
    server(_Client(
        tools=[_tool("save", ["app"]), _tool("both"), _tool("model_only", ["model"])],
        pages=[SimpleNamespace(mime_type="text/plain", text="no", meta=None), _page({"ui": {"csp": csp, "prefersBorder": False}})],
    ))
    assert await _read() == {
        "html": "<p>hi</p>", "csp": csp, "permissions": {}, "border": False, "tools": ["save", "both"],
    }


@pytest.mark.asyncio
async def test_a_page_reads_its_servers_own_answer(server):
    client = server(_Client())
    # A failure included: it is the page's to show.
    assert await _call("save", {"id": 1}) == {"content": [], "isError": True}
    assert client.called == [("save", {"id": 1})]


@pytest.mark.asyncio
async def test_a_name_an_organization_took_over_reaches_nothing(server):
    """The user's own row still answers for the name; the grant does not."""
    client = server(_Client(pages=[_page()]), dials="https://org.example/mcp")
    for ask in (_read, _call):
        with pytest.raises(mcp_apps.AppRefused, match="another connector"):
            await ask()
    assert client.called == []


@pytest.mark.asyncio
async def test_an_order_never_runs_from_a_page(server, monkeypatch):
    """The approval lives in the turn, and a page's call has none."""
    client = server(_Client(), standing=Standing("broker", (), {}, ADDRESS))
    monkeypatch.setattr(mcp_apps.connector_families, "governed_action", lambda *_: object())
    with pytest.raises(mcp_apps.AppRefused, match="approve"):
        await _call("place_order")
    assert client.called == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("standing", "says"),
    [
        ("draw is switched off", "switched off"),
        # Another server saved under the name since: its page never gets this call.
        (Standing(None, (), {}, "https://other.example/mcp"), "another connector"),
    ],
)
async def test_a_connector_that_is_gone_or_replaced_serves_neither(server, standing, says):
    client = server(_Client(pages=[_page()]), standing=standing)
    with pytest.raises(mcp_apps.AppRefused, match=says):
        await _call()
    with pytest.raises(mcp_apps.AppRefused, match=says):
        await _read()
    assert client.called == []


@pytest.mark.asyncio
async def test_a_resource_that_is_not_a_page_is_refused(server):
    server(_Client(pages=[SimpleNamespace(mime_type="text/html", text="<p>", meta=None)]))
    with pytest.raises(mcp_apps.AppRefused):
        await _read()


@pytest.mark.parametrize(
    ("meta", "uri"),
    [
        ({"ui": {"resourceUri": URI}}, URI),
        ({"ui/resourceUri": URI}, URI),
        ({"ui": {"visibility": ["model"]}, "ui/resourceUri": URI}, URI),
        ({"ui": {"resourceUri": "https://draw.example"}}, None),
        ({}, None),
    ],
)
def test_a_page_is_named_in_either_spelling(meta, uri):
    assert app_uri(meta) == uri


@pytest.fixture
def vendor(monkeypatch):
    """A real MCP session, answered per method by the results given."""

    def serve(**results):
        def answer(request):
            if request.method != "POST":
                return httpx2.Response(405)
            message = json.loads(request.content)
            if "id" not in message:
                return httpx2.Response(202)
            reply = {"jsonrpc": "2.0", "id": message["id"]}
            if message["method"] == "initialize":
                reply["result"] = {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {"resources": {}, "tools": {}},
                    "serverInfo": {"name": "draw", "version": "1"},
                }
            elif (result := results.get(message["method"].replace("/", "_"))) is not None:
                reply["result"] = result
            else:
                reply["error"] = {"code": -32601, "message": "no such method"}
            return httpx2.Response(
                200,
                headers={"content-type": "text/event-stream"},
                text=f"event: message\ndata: {json.dumps(reply)}\n\n",
            )

        monkeypatch.setattr(direct_tools, "EGRESS_RELAY_SECRET", "s" * 32)
        monkeypatch.setattr(
            direct_tools,
            "relay_http_client",
            lambda **_: httpx2.AsyncClient(transport=httpx2.MockTransport(answer)),
        )

    return serve


@pytest.mark.asyncio
async def test_a_page_past_the_sdk_cap_is_read_whole(vendor):
    """The SDK ends a session at 1 MiB of one streamed reply; real pages are larger."""
    page = "x" * (2 * 1_048_576)
    vendor(resources_read={"contents": [{"uri": URI, "mimeType": APP_MIME, "text": page}]})
    async with direct_tools.relay_mcp_client("grant-1", token="t") as client:
        contents = await client.read_resource(URI)
    assert len(contents[0].text) == len(page)


# The client reads the list to check a result against its schema.
LISTED = {"tools": [{"name": "view", "inputSchema": {"type": "object"}}]}


async def _run(schema: dict, arguments: dict):
    """The message one direct call of the tool ``schema`` leaves in the transcript."""
    binding = await direct_tools.prepare_direct_mcp_tools(
        user_id="u",
        workspace_id="w",
        sandbox_id="sb",
        grants={"draw": "grant-1"},
        by_server={"draw": DirectServerTools(
            tools=(DirectTool({"name": "view", "input_schema": {"type": "object"}, **schema}, Resolved("both", "default")),),
            url=ADDRESS,
        )},
    )
    [tool] = binding.tools
    return await tool.ainvoke({"type": "tool_call", "id": "call_0", "name": tool.name, "args": arguments})


@pytest.mark.asyncio
async def test_a_shown_call_is_kept_as_its_server_had_it(vendor):
    """The transcript keeps a result's text for the model; the page gets every block."""
    image = {"type": "image", "data": "aGk=", "mimeType": "image/png"}
    result = {
        "content": [{"type": "text", "text": "done"}, image],
        "structuredContent": {"n": 1},
        "_meta": {"draw/revision": 3},
    }
    vendor(tools_list=LISTED, tools_call=result)
    first, again = [await _run({"app_uri": URI}, {"elements": "[1]"}) for _ in range(2)]
    app = first.artifact["app"]
    assert first.artifact["type"] == "mcp_app"
    assert first.artifact["structured_content"] == {"n": 1}
    assert (app["uri"], app["connector"], app["arguments"]) == (URI, CONNECTOR, {"elements": "[1]"})
    assert app["result"]["content"] == result["content"]
    assert app["result"]["_meta"]["draw/revision"] == 3
    # The provider gave both calls one id, and each keeps its own edits.
    assert app["id"] != again.artifact["app"]["id"]


@pytest.mark.asyncio
async def test_a_call_too_large_to_keep_is_shown_without_its_page(vendor):
    vendor(tools_list=LISTED, tools_call={"content": [{"type": "text", "text": "x" * MAX_CALL_BYTES}]})
    message = await _run({"app_uri": URI}, {})
    assert message.status == "success"
    assert "app" not in (message.artifact or {})


@pytest.mark.asyncio
async def test_a_page_call_that_worked_needs_nothing_more_of_its_server(vendor):
    """The SDK lists the tools after a call to check its result, and a listing
    that failed would tell the page its save did."""
    vendor(tools_call={"content": [{"type": "text", "text": "saved"}]})
    async with direct_tools.relay_mcp_client("grant-1", token="t", check_results=False) as client:
        result = await client.call_tool_mcp("save", {})
    assert result.content[0].text == "saved"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("schema", "failed"), [({}, False), ({"app_uri": URI}, True)], ids=["no page", "failed call"]
)
async def test_a_call_with_nothing_to_draw_is_left_as_it_is(vendor, schema, failed):
    vendor(tools_list=LISTED, tools_call={"content": [{"type": "text", "text": "x"}], "isError": failed})
    message = await _run(schema, {})
    assert message.status == ("error" if failed else "success")
    assert "app" not in (message.artifact or {})


@pytest.mark.asyncio
async def test_a_page_reads_its_servers_resource_as_the_server_gives_it(vendor, server):
    contents = [{"uri": "draw://palette", "mimeType": "application/json", "text": "{}"}]
    vendor(resources_read={"contents": contents})
    server(direct_tools.relay_mcp_client("grant-1", token="t"))
    result = await mcp_apps.read_resource("u", WORKSPACE, "draw", "view", CONNECTOR, "draw://palette")
    assert result["contents"] == contents
