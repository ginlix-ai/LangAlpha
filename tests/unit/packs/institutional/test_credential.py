"""The pack's remote servers are optional: unset, a kind names what is
missing and its server is turned off at startup; set, every call carries
the credential."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from src.packs.institutional import credential
from src.packs.institutional.credential import BLOOMBERG_BRIDGE, JPM_DATAQUERY
from src.server.pack_api.relay import RelayRejection

pytestmark = pytest.mark.pack("institutional")


def test_an_unset_bridge_is_named_so_the_server_is_turned_off(monkeypatch):
    monkeypatch.delenv("BLOOMBERG_MCP_URL", raising=False)
    monkeypatch.delenv("BLOOMBERG_MCP_TOKEN", raising=False)
    assert BLOOMBERG_BRIDGE.missing() == "BLOOMBERG_MCP_URL and BLOOMBERG_MCP_TOKEN not set"
    monkeypatch.setenv("BLOOMBERG_MCP_URL", "http://10.0.0.5:8765/mcp")
    assert BLOOMBERG_BRIDGE.missing() == "BLOOMBERG_MCP_TOKEN not set"
    with pytest.raises(RelayRejection):
        asyncio.run(BLOOMBERG_BRIDGE.credential_for(None))


def test_a_set_bridge_is_sent_its_token_on_calls_and_discovery(monkeypatch):
    monkeypatch.setenv("BLOOMBERG_MCP_URL", "http://10.0.0.5:8765/mcp")
    monkeypatch.setenv("BLOOMBERG_MCP_TOKEN", "t" * 32)
    assert BLOOMBERG_BRIDGE.missing() is None
    for sent in (
        asyncio.run(BLOOMBERG_BRIDGE.credential_for(None)),
        asyncio.run(BLOOMBERG_BRIDGE.discovery_headers()),
    ):
        assert sent.headers == {"authorization": "Bearer " + "t" * 32}


# J.P. Morgan DataQuery: an OAuth client in the backend, a token on each call.


def _jpm_sign_in(monkeypatch, reply: httpx.Response) -> list[httpx.Request]:
    seen: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return reply

    real = httpx.AsyncClient
    monkeypatch.setattr(credential.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(handle), **kw))
    monkeypatch.setattr(credential, "_jpm_token", None)
    return seen


def test_dataquery_is_off_until_its_client_is_set(monkeypatch):
    monkeypatch.delenv("JPM_DATAQUERY_CLIENT_ID", raising=False)
    monkeypatch.delenv("JPM_DATAQUERY_CLIENT_SECRET", raising=False)
    assert JPM_DATAQUERY.missing() == "JPM_DATAQUERY_CLIENT_ID and JPM_DATAQUERY_CLIENT_SECRET not set"


def test_dataquery_signs_in_once_with_its_audience_and_reuses_the_token(monkeypatch):
    monkeypatch.setenv("JPM_DATAQUERY_CLIENT_ID", "cid")
    monkeypatch.setenv("JPM_DATAQUERY_CLIENT_SECRET", "secret")
    seen = _jpm_sign_in(monkeypatch, httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    assert JPM_DATAQUERY.missing() is None
    first = asyncio.run(JPM_DATAQUERY.credential_for(None))
    again = asyncio.run(JPM_DATAQUERY.discovery_headers())
    assert first.headers == again.headers == {"authorization": "Bearer tok"}
    assert len(seen) == 1
    form = dict(httpx.QueryParams(seen[0].content.decode()))
    assert seen[0].url == "https://authe.jpmorgan.com/as/token.oauth2"
    assert form == {
        "grant_type": "client_credentials",
        "client_id": "cid",
        "client_secret": "secret",
        "aud": "JPMC:URI:RS-06785-DataQueryExternalApi-PROD",
    }


def test_a_refused_sign_in_reads_as_the_deployments_not_a_retry(monkeypatch):
    monkeypatch.setenv("JPM_DATAQUERY_CLIENT_ID", "cid")
    monkeypatch.setenv("JPM_DATAQUERY_CLIENT_SECRET", "wrong")
    _jpm_sign_in(monkeypatch, httpx.Response(401, json={"error": "invalid_client"}))
    with pytest.raises(RelayRejection) as refused:
        asyncio.run(JPM_DATAQUERY.credential_for(None))
    assert refused.value.code == "server_unconfigured"
