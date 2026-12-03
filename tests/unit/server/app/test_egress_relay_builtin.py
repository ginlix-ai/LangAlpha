"""An operator's built-in reached only through the relay (``relay: true``).

Its configured headers are expanded from the backend's environment on every
call and go to the server alone: never to the sandbox, never in a reply.
A variable the deployment has not set refuses the call before anything is
dialled. Its address may sit on a network the operator listed, which only a
platform grant's pin is given.
"""

from __future__ import annotations

import logging
import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config.core import MCPConfig, MCPServerConfig
from src.server.services.egress.builtin_parts import Credential, CredentialKind
from src.utils.egress_guard import pin_public_url as real_pin_public_url
from tests.unit.server.app import test_egress_relay as relay_tests
from tests.unit.server.app.test_egress_relay import _error, _grant, _jwt, _post

# The relay's own harness: every seam it patches, and the app under test.
env = relay_tests.env
client = relay_tests.client

SERVER = "warehouse"
WAREHOUSE_TOKEN = "warehouse-token-value-7c1e"
PRIVATE_HOST = "warehouse.example.com"
PRIVATE_URL = f"http://{PRIVATE_HOST}:9091/mcp"


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": SERVER,
        "transport": "http",
        "url": "https://mcp.vendor-under-test.example/mcp",
        "headers": {"Authorization": "Bearer ${WAREHOUSE_TOKEN}", "X-Scope": "acme"},
        "relay": True,
        **overrides,
    }
    return MCPServerConfig(**fields)


def _serving(server: MCPServerConfig, *, networks: list[str] | None = None, kinds=None):
    """The relay's config reads, as a deployment declaring ``server`` gives them."""
    config = SimpleNamespace(
        mcp=MCPConfig(servers=[server], private_networks=networks or [])
    )
    patches = [
        patch("src.server.runtime.agent_config", config),
        patch(
            "src.server.services.mcp_config.account_disabled_builtins",
            AsyncMock(return_value=frozenset()),
        ),
    ]
    if kinds is not None:
        patches.append(
            patch(
                "src.server.services.egress.builtin_parts.credential_kinds",
                return_value=kinds,
            )
        )
    return patches


def _platform_grant(server: MCPServerConfig) -> dict:
    return _grant(
        kind="platform_mcp",
        connection_id=None,
        server_name=server.name,
        connection_status=None,
        destination_url=server.url,
    )


def _resolving(*addresses: str):
    def _getaddrinfo(host, port, *args, **kwargs):
        return [
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (a, port))
            for a in addresses
        ]

    return patch("socket.getaddrinfo", _getaddrinfo)


class _Stack:
    def __init__(self, patches):
        self.patches = patches

    def __enter__(self):
        for p in self.patches:
            p.start()
        return self

    def __exit__(self, *exc):
        for p in reversed(self.patches):
            p.stop()


@pytest.mark.asyncio
async def test_operator_headers_reach_vendor_not_sandbox(env, client, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_TOKEN", WAREHOUSE_TOKEN)
    server = _server()
    env.grant = _platform_grant(server)

    with _Stack(_serving(server)):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert env.vendor.last.headers["authorization"] == f"Bearer {WAREHOUSE_TOKEN}"
    assert env.vendor.last.headers["x-scope"] == "acme"
    assert WAREHOUSE_TOKEN not in response.text
    assert all(WAREHOUSE_TOKEN not in value for value in response.headers.values())


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, ""])
async def test_unset_header_variable_refused_before_dial(
    env, client, monkeypatch, caplog, value
):
    if value is None:
        monkeypatch.delenv("WAREHOUSE_TOKEN", raising=False)
    else:
        monkeypatch.setenv("WAREHOUSE_TOKEN", value)
    server = _server()
    env.grant = _platform_grant(server)

    with _Stack(_serving(server)), caplog.at_level(logging.WARNING):
        response = await _post(client, token=_jwt())

    assert response.status_code == 503
    assert _error(response) == "credential_unavailable"
    assert response.text == "this server is not configured on this deployment"
    assert env.vendor.sends == 0
    assert "WAREHOUSE_TOKEN" in caplog.text
    assert "WAREHOUSE_TOKEN" not in response.text


@pytest.mark.asyncio
async def test_a_kind_lays_its_headers_over_the_configured_ones(env, client, monkeypatch):
    # The header the kind sets is never expanded: its variable may stand for
    # discovery alone, and be unset, as a vendor account's shared key is.
    monkeypatch.delenv("DISCOVERY_ONLY_KEY", raising=False)
    monkeypatch.setenv("REGION", "eu")
    asked = []

    async def _credential_for(caller):
        asked.append(caller)
        return Credential(headers={"Authorization": "Bearer per-user", "X-Other": "dropped"})

    kind = CredentialKind(sets=frozenset({"authorization"}), credential_for=_credential_for)
    server = _server(
        relay=False,
        auth="acme_ticket",
        headers={"Authorization": "Bearer ${DISCOVERY_ONLY_KEY}", "X-Region": "${REGION}"},
    )
    env.grant = _platform_grant(server)

    with _Stack(_serving(server, kinds={"acme_ticket": kind})):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert env.vendor.last.headers["authorization"] == "Bearer per-user"
    assert env.vendor.last.headers["x-region"] == "eu"
    assert "x-other" not in env.vendor.last.headers
    assert [c.server_name for c in asked] == [SERVER]


@pytest.mark.asyncio
async def test_listed_network_admitted_only_for_platform_grant(env, client, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_TOKEN", WAREHOUSE_TOKEN)
    server = _server(url=PRIVATE_URL)
    env.grant = _platform_grant(server)

    with (
        _Stack(_serving(server, networks=["10.0.0.0/8"])),
        _resolving("10.0.0.5"),
        patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert str(env.vendor.last.url) == "http://10.0.0.5:9091/mcp"
    assert env.vendor.last.headers["host"] == f"{PRIVATE_HOST}:9091"

    # The same server with no list: a private address is refused, unsent.
    sent = env.vendor.sends
    with (
        _Stack(_serving(server)),
        _resolving("10.0.0.5"),
        patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url),
    ):
        response = await _post(client, token=_jwt())
    assert response.status_code == 502
    assert _error(response) == "destination_blocked"
    assert env.vendor.sends == sent


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["oauth_mcp", "header_mcp", "org_mcp"])
async def test_header_and_org_grants_never_take_private_networks(env, client, kind):
    # The list is the operator's for its own built-ins: a user's address, or an
    # organization's, is held to public https whatever it lists.
    env.grant = _grant(
        kind=kind,
        destination_url=PRIVATE_URL.replace("http://", "https://"),
        server_name="own" if kind != "oauth_mcp" else None,
        connection_id=None if kind != "oauth_mcp" else env.grant["connection_id"],
    )

    with (
        _Stack(_serving(_server(), networks=["10.0.0.0/8"])),
        _resolving("10.0.0.5"),
        patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 502
    assert _error(response) == "destination_blocked"
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_builtin_no_longer_relayed_is_refused(env, client, monkeypatch):
    # A deploy that takes ``relay`` off leaves the grant behind for a sync;
    # meanwhile the relay serves no server the config does not route through it.
    monkeypatch.setenv("WAREHOUSE_TOKEN", WAREHOUSE_TOKEN)
    server = _server()
    env.grant = _platform_grant(server)

    with _Stack(_serving(_server(relay=False))):
        response = await _post(client, token=_jwt())

    assert response.status_code == 401
    assert _error(response) == "needs_reauth"
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_kind_only_server_never_takes_the_list(env, client):
    # A vendor's name answering inside a listed range is not the operator's
    # server: only one that set ``relay`` is dialled on the list.
    kind = CredentialKind(
        sets=frozenset({"authorization"}),
        credential_for=AsyncMock(return_value=Credential(headers={"authorization": "Bearer k"})),
    )
    server = _server(relay=False, auth="acme_ticket", headers={}, url="https://mcp.vendor.example/mcp")
    env.grant = _platform_grant(server)

    with (
        _Stack(_serving(server, networks=["10.0.0.0/8"], kinds={"acme_ticket": kind})),
        _resolving("10.0.0.9"),
        patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 502
    assert _error(response) == "destination_blocked"
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_relayed_kind_server_takes_the_list(env, client):
    kind = CredentialKind(
        sets=frozenset({"authorization"}),
        credential_for=AsyncMock(return_value=Credential(headers={"authorization": "Bearer k"})),
    )
    server = _server(auth="acme_ticket", headers={}, url=PRIVATE_URL)
    env.grant = _platform_grant(server)

    with (
        _Stack(_serving(server, networks=["10.0.0.0/8"], kinds={"acme_ticket": kind})),
        _resolving("10.0.0.5"),
        patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert env.vendor.last.headers["authorization"] == "Bearer k"
