"""The whole connect, as LangAlpha's OAuth client walks it, then tool calls.

Dynamic registration, ``/authorize``, the connect page, the PKCE code
exchange, and MCP calls under the token, all through the ASGI app, with the
Exness side served by the signature-checking stand-in.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from cryptography.fernet import Fernet

from brokers.exness_mcp import server as server_mod
from brokers.exness_mcp import trading as t
from brokers.exness_mcp.fake_exness import FakeExness

PUBLIC = "https://exness-mcp.test"
REDIRECT = "http://localhost:8000/api/v1/mcp/oauth/callback"
GATEWAY = "http://127.0.0.1:8766"


@pytest.fixture
def fake(monkeypatch):
    monkeypatch.setenv("EXNESS_MCP_ALLOW_INSECURE_GATEWAY", "1")
    monkeypatch.setattr(t, "_POLL_STEPS_S", (0.0,))
    fake = FakeExness(GATEWAY)
    monkeypatch.setattr(server_mod, "_http", httpx.AsyncClient(transport=httpx.ASGITransport(app=fake.app)))
    return fake


async def _authorize(app):
    """Register and start ``/authorize``: the client, its PKCE verifier and the connect request."""
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=PUBLIC)
    meta = (await http.get("/.well-known/oauth-protected-resource/mcp")).json()
    assert meta["resource"] == f"{PUBLIC}/mcp"
    assert meta["authorization_servers"] == [PUBLIC] or meta["authorization_servers"] == [f"{PUBLIC}/"]

    registered = await http.post(
        "/register",
        json={
            "redirect_uris": [REDIRECT],
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "client_name": "LangAlpha",
        },
    )
    assert registered.status_code == 201, registered.text
    client_id = registered.json()["client_id"]

    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    authorize = await http.get(
        "/authorize",
        params={
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": REDIRECT,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-1",
            "resource": f"{PUBLIC}/mcp",
        },
    )
    assert authorize.status_code == 302, authorize.text
    connect_url = urlsplit(authorize.headers["location"])
    assert connect_url.path == "/connect"
    request_id = parse_qs(connect_url.query)["request"][0]
    return http, client_id, verifier, request_id


async def _token(http, client_id, verifier, done):
    """Follow the connect page's redirect back and trade the code for tokens."""
    assert done.status_code == 302, done.text
    back = urlsplit(done.headers["location"])
    assert f"{back.scheme}://{back.netloc}{back.path}" == REDIRECT
    query = parse_qs(back.query)
    assert query["state"] == ["st-1"]

    token = await http.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "code": query["code"][0],
            "redirect_uri": REDIRECT,
            "client_id": client_id,
            "code_verifier": verifier,
            "resource": f"{PUBLIC}/mcp",
        },
    )
    assert token.status_code == 200, token.text
    return token.json()


async def _connect(app, fake, *, is_demo: bool, account_id: str = "90000001"):
    api_key, private_key = fake.add_account(account_id, is_demo=is_demo)
    http, client_id, verifier, request_id = await _authorize(app)

    page = await http.get(f"/connect?request={request_id}")
    assert page.status_code == 200 and "LangAlpha" in page.text
    assert "https://my.exness.com/pa/settings/api-management" in page.text
    assert "Use the key set on this server" not in page.text  # none is set

    wrong = await http.post(
        "/connect",
        data={"request": request_id, "action": "connect", "account_id": account_id,
              "api_key": api_key, "private_key": "ab" * 64, "gateway": GATEWAY},
    )
    assert wrong.status_code == 400
    assert "ab" * 64 not in wrong.text  # never shown back

    done = await http.post(
        "/connect",
        data={"request": request_id, "action": "connect", "account_id": account_id,
              "api_key": api_key, "private_key": private_key, "gateway": GATEWAY},
    )
    return http, client_id, await _token(http, client_id, verifier, done)


async def _rpc(http, token, method, params=None, rpc_id=1):
    resp = await http.post(
        "/mcp",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2025-06-18",
        },
        json={"jsonrpc": "2.0", "id": rpc_id, "method": method, "params": params or {}},
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _initialized(http, token):
    await _rpc(
        http,
        token,
        "initialize",
        {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}},
    )


@pytest.fixture
def app(tmp_path):
    return server_mod.build_app(PUBLIC, Fernet.generate_key().decode(), str(tmp_path / "exness.db"))


@pytest.mark.asyncio
async def test_a_demo_account_lists_and_trades_only_the_demo_tools(app, fake):
    async with app.router.lifespan_context(app):
        http, _, tokens = await _connect(app, fake, is_demo=True)
        access = tokens["access_token"]
        unauthorized = await http.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert unauthorized.status_code == 401

        await _initialized(http, access)
        names = {tool["name"] for tool in (await _rpc(http, access, "tools/list"))["result"]["tools"]}
        assert "demo_open_position" in names and "open_position" not in names
        assert {"get_account", "get_order_status", "demo_get_order_status"} <= names

        called = await _rpc(
            http,
            access,
            "tools/call",
            {"name": "demo_open_position", "arguments": {"instrument": "EURUSD", "side": "buy", "volume": "0.05"}},
        )
        result = called["result"]
        assert result.get("isError") is not True, result
        body = result.get("structuredContent") or json.loads(result["content"][0]["text"])
        assert body["status"] == "filled" and body["demo"] is True

        # A live tool is refused on a demo account even when called by name.
        refused = await _rpc(
            http,
            access,
            "tools/call",
            {"name": "open_position", "arguments": {"instrument": "EURUSD", "side": "buy", "volume": "0.05"}},
        )
        assert refused["result"]["isError"] is True
        assert len(fake.accounts["90000001"].positions) == 1


@pytest.mark.asyncio
async def test_a_real_account_lists_the_live_tools_and_refreshes(app, fake):
    async with app.router.lifespan_context(app):
        http, client_id, tokens = await _connect(app, fake, is_demo=False, account_id="70000002")
        await _initialized(http, tokens["access_token"])
        names = {tool["name"] for tool in (await _rpc(http, tokens["access_token"], "tools/list"))["result"]["tools"]}
        assert "open_position" in names
        assert not any(name.startswith("demo_") for name in names)

        refreshed = await http.post(
            "/token",
            data={"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id},
        )
        assert refreshed.status_code == 200, refreshed.text
        again = await http.post(
            "/token",
            data={"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id},
        )
        assert again.status_code == 400  # rotated: the old one is spent
        account = await _rpc(
            http, refreshed.json()["access_token"], "tools/call", {"name": "get_account", "arguments": {}}
        )
        body = account["result"].get("structuredContent") or json.loads(account["result"]["content"][0]["text"])
        assert body["account"]["account_id"] == "70000002"


def _set_env_key(monkeypatch, fake, account_id, *, is_demo, password="open-sesame"):
    api_key, private_key = fake.add_account(account_id, is_demo=is_demo)
    monkeypatch.setenv("EXNESS_ACCOUNT_ID", account_id)
    monkeypatch.setenv("EXNESS_API_KEY", api_key)
    monkeypatch.setenv("EXNESS_PRIVATE_KEY", private_key)
    monkeypatch.setenv("EXNESS_GATEWAY", GATEWAY + "/")
    if password:
        monkeypatch.setenv("EXNESS_MCP_CONNECT_PASSWORD", password)
    else:
        monkeypatch.delenv("EXNESS_MCP_CONNECT_PASSWORD", raising=False)
    return api_key, private_key


@pytest.mark.asyncio
async def test_the_environment_key_connects_only_with_the_password(app, fake, monkeypatch):
    api_key, private_key = _set_env_key(monkeypatch, fake, "90000003", is_demo=True)
    async with app.router.lifespan_context(app):
        http, client_id, verifier, request_id = await _authorize(app)
        page = await http.get(f"/connect?request={request_id}")
        assert "Use the key set on this server" in page.text and "90000003" in page.text
        assert api_key not in page.text and private_key not in page.text  # masked, never whole

        wrong = await http.post(
            "/connect", data={"request": request_id, "action": "use_env", "password": "guess"}
        )
        assert wrong.status_code == 400 and "password" in wrong.text

        done = await http.post(
            "/connect", data={"request": request_id, "action": "use_env", "password": "open-sesame"}
        )
        tokens = await _token(http, client_id, verifier, done)
        access = tokens["access_token"]
        await _initialized(http, access)
        names = {tool["name"] for tool in (await _rpc(http, access, "tools/list"))["result"]["tools"]}
        assert "demo_open_position" in names and "open_position" not in names
        account = await _rpc(http, access, "tools/call", {"name": "get_account", "arguments": {}})
        body = account["result"].get("structuredContent") or json.loads(account["result"]["content"][0]["text"])
        assert body["account"]["account_id"] == "90000003"

        # The key is read from the environment at each call: pointed at another
        # account, the connection no longer stands for this one.
        _set_env_key(monkeypatch, fake, "90000004", is_demo=True)
        stale = await _rpc(http, access, "tools/call", {"name": "get_account", "arguments": {}})
        assert stale["result"]["isError"] is True


@pytest.mark.asyncio
async def test_the_environment_key_is_not_offered_without_a_password(app, fake, monkeypatch):
    _set_env_key(monkeypatch, fake, "90000005", is_demo=True, password=None)
    async with app.router.lifespan_context(app):
        http, _, _, request_id = await _authorize(app)
        page = await http.get(f"/connect?request={request_id}")
        assert "Use the key set on this server" not in page.text
        refused = await http.post(
            "/connect", data={"request": request_id, "action": "use_env", "password": ""}
        )
        assert refused.status_code == 400


def test_the_environment_connection_stores_no_key_material(tmp_path, monkeypatch):
    from brokers.exness_mcp.client import env_credentials
    from brokers.exness_mcp.store import Store

    fake = FakeExness(GATEWAY)
    _set_env_key(monkeypatch, fake, "90000006", is_demo=False)
    store = Store(str(tmp_path / "s.db"), Fernet.generate_key().decode())
    creds = env_credentials()
    assert creds is not None and creds.gateway == GATEWAY
    connection_id = store.put_connection(creds, is_demo=False, profile={}, from_env=True)
    (secret,) = store._exec("SELECT secret FROM connections")[0]
    assert json.loads(store._fernet.decrypt(secret.encode())) == {"source": "env"}
    assert store.get_connection(connection_id).creds == creds
    monkeypatch.delenv("EXNESS_API_KEY")
    assert store.get_connection(connection_id) is None
