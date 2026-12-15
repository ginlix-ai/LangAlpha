"""The Marquee server against a stand-in Marquee: what the agent's code reads
back, and the contract its docstrings and errors keep."""

from __future__ import annotations

import ast
import importlib.util
import json
import re
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.pack("institutional")

SERVER = (
    Path(__file__).resolve().parents[4]
    / "packs/institutional/plugins/goldman_sachs_marquee/marquee_mcp_server.py"
)

CATALOG = {
    "results": [
        {
            "id": "FXFORECASTS",
            "name": "GIR FX Forecasts",
            "timeField": "date",
            "symbolDimensions": ["assetId"],
            "nonSymbolDimensions": ["relativePeriod"],
            "fields": {"date": {}, "assetId": {}, "relativePeriod": {}, "fxForecast": {}},
        }
    ]
}


@pytest.fixture
def server(monkeypatch):
    """A fresh module per test: its caches are the process's."""
    spec = importlib.util.spec_from_file_location("marquee_mcp_server_under_test", SERVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("GS_MARQUEE_CLIENT_ID", "id")
    monkeypatch.setenv("GS_MARQUEE_CLIENT_SECRET", "secret")
    return module


def _marquee(server, routes):
    sent = []

    def handle(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        if request.url.path == "/as/token.oauth2":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 3600})
        for (method, path), reply in routes.items():
            if request.method == method and request.url.path == f"/v1{path}":
                return reply(request) if callable(reply) else reply
        return httpx.Response(404, json={"messages": ["no route"]})

    server._client = httpx.AsyncClient(base_url=server.API, transport=httpx.MockTransport(handle))
    return sent


@pytest.mark.asyncio
async def test_a_latest_read_keeps_the_newest_row_of_each_key_and_never_selects_a_key(server):
    trail = [
        {"date": "2026-12-14", "assetId": "MA1", "relativePeriod": "3m", "fxForecast": 0.92},
        {"date": "2026-12-15", "assetId": "MA1", "relativePeriod": "3m", "fxForecast": 0.93},
        {"date": "2026-12-15", "assetId": "MA1", "relativePeriod": "12m", "fxForecast": 0.87},
    ]
    sent = _marquee(
        server,
        {
            ("GET", "/data/catalog"): httpx.Response(200, json=CATALOG),
            ("POST", "/data/FXFORECASTS/last/query"): httpx.Response(200, json={"data": trail}),
            ("POST", "/assets/data/query"): httpx.Response(
                200, json={"results": [{"id": "MA1", "bbid": "USDEUR", "name": "USDEUR"}]}
            ),
        },
    )
    res = await server.query_dataset(
        "FXFORECASTS", {"assetId": "MA1"}, fields=["fxForecast", "assetId"], latest=True
    )
    assert res["count"] == 2
    assert {(r["relativePeriod"], r["fxForecast"]) for r in res["data"]} == {("3m", 0.93), ("12m", 0.87)}
    assert all(r["bbid"] == "USDEUR" for r in res["data"])
    # Marquee refuses a selection that names a key, so only the measure goes.
    query = next(r for r in sent if r.url.path.endswith("/last/query"))
    assert json.loads(query.content)["fields"] == ["fxForecast"]
    assert json.loads(query.content)["where"] == {"assetId": ["MA1"]}


@pytest.mark.asyncio
async def test_a_dataset_the_app_may_not_read_is_auth_failed(server):
    _marquee(
        server,
        {
            ("GET", "/data/catalog"): httpx.Response(200, json=CATALOG),
            ("POST", "/data/FXFORECASTS/last/query"): httpx.Response(
                403, json={"messages": ["Not authorized", "Request: abc"]}
            ),
        },
    )
    res = await server.describe_dataset("FXFORECASTS")
    assert res["error"] == "auth_failed"
    assert "not entitled" in res["detail"]


@pytest.mark.asyncio
async def test_without_credentials_every_tool_says_marquee_is_not_configured(server, monkeypatch):
    # mcp.json passes ${VAR} through spelled as itself when it is unset.
    monkeypatch.setenv("GS_MARQUEE_CLIENT_ID", "${GS_MARQUEE_CLIENT_ID}")
    _marquee(server, {})
    res = await server.search_datasets("fx forecast")
    assert res["error"] == "client_unavailable"


def test_docstrings_keep_the_agent_contract():
    """mcp_servers/AGENT_CONTRACT.md: a Returns: section opening with dict:,
    no Example/Note sections, a moderate length."""
    tree = ast.parse(SERVER.read_text())
    tools = [
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef)
        and any(getattr(d, "func", None) is not None for d in node.decorator_list)
    ]
    assert len(tools) == 7
    for node in tools:
        doc = ast.get_docstring(node) or ""
        assert re.search(r"^Returns:\n\s+dict:", doc, re.MULTILINE), node.name
        assert not re.search(r"^\s*(Examples?|Note):", doc, re.MULTILINE), node.name
        assert len(doc) <= 920, node.name


@pytest.mark.asyncio
async def test_content_is_read_from_gs_publishing_with_the_dates_it_requires(server):
    """Content Services lives on GS Publishing, not Marquee's data host, and
    refuses a read without toDate; records come back as Goldman sends them."""
    records = [{"id": "c1", "title": "Gold: raising the path"}]
    sent = _marquee(server, {("GET", "/content"): httpx.Response(200, json={"data": records})})
    res = await server.list_research_content("2026-12-08", "2026-12-15", limit=5)
    assert res["data"] == records and res["count"] == 1
    request = next(r for r in sent if r.url.path == "/v1/content")
    assert request.url.host == "api.gspublishing.com"
    assert dict(request.url.params) == {
        "fromDate": "2026-12-08",
        "toDate": "2026-12-15",
        "offset": "0",
        "limit": "5",
        "language": "en",
    }


@pytest.mark.asyncio
async def test_an_app_gs_publishing_has_not_entitled_is_told_the_scope_is_not_enough(server):
    # GS Publishing accepts the token, then answers a bare HTML 403.
    _marquee(server, {("GET", "/content"): httpx.Response(403, text="<html>Forbidden</html>")})
    res = await server.list_research_content("2026-12-08", "2026-12-15")
    assert res["error"] == "auth_failed"
    assert "read_content scope alone does not grant it" in res["detail"]


@pytest.mark.asyncio
async def test_a_marquee_service_the_gateway_does_not_route_is_named(server):
    refusal = {
        "messages": [
            "This router is configured to route only to APIs or endpoints tagged with certain tags, "
            "and the API or endpoint for this request is not.",
            "Service ID: mq-widgets",
            "API Title: MarketView Widgets",
        ]
    }
    _marquee(server, {("GET", "/marketview/widgets"): httpx.Response(403, json=refusal)})
    res = await server.search_research_widgets("gold")
    assert res["error"] == "auth_failed"
    assert res["detail"] == "Goldman has not enabled MarketView Widgets for this app; request it on developer.gs.com"


def test_keys_come_from_the_environment_then_from_the_persons_vault(server, monkeypatch, tmp_path):
    """A computer made before the deployment set its keys never sees them in
    its environment; the vault, rewritten in a running computer, still does."""
    vault = tmp_path / ".vault_secrets.json"
    monkeypatch.setattr(server, "VAULT_FILE", vault)
    assert server._credentials() == ("id", "secret")
    monkeypatch.delenv("GS_MARQUEE_CLIENT_ID")
    monkeypatch.delenv("GS_MARQUEE_CLIENT_SECRET")
    assert server._credentials() is None
    vault.write_text(json.dumps({"GS_MARQUEE_CLIENT_ID": "vid", "GS_MARQUEE_CLIENT_SECRET": "vsecret", "OTHER": "x"}))
    assert server._credentials() == ("vid", "vsecret")
    vault.write_text(json.dumps({"GS_MARQUEE_CLIENT_ID": "vid"}))
    assert server._credentials() is None
