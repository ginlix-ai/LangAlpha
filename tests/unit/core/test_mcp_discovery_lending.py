"""Listing a relay-bound built-in's tools with what its credential kind lends.

The lent headers are merged over the configured ones as a call's are, kept to
the names the kind sets, and sent on discovery's pinned dial alone. A kind
with nothing to lend yet leaves the server awaiting a credential, with
nothing dialled, which is not a failure.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncio

import httpx2
import pytest
from structlog.testing import capture_logs

from harness.agent.host import CredentialPending, Host
from harness.config.core import MCPServerConfig
from harness.core.mcp_registry import MCPRegistry, MCPServerConnector
from src.packs import Pack, ServerPart
from src.server.services.egress import refusal_watch
from src.server.pack_api.relay import discovery_wire_headers
from src.server.services.egress.builtin_parts import Credential, CredentialKind
from tests.unit.config.test_mcp_relay_config import _Dialled, _resolving

WORD = "ledger_ticket"
LENT = "lent-token-never-logged-51c0"


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": "ledger",
        "transport": "http",
        "url": "https://ledger.example.com/mcp",
        "auth": WORD,
        "relay": True,
        "headers": {"X-Desk": "${LEDGER_DESK}"},
        **overrides,
    }
    return MCPServerConfig(**fields)


def _lent(**headers: str) -> AsyncMock:
    return AsyncMock(return_value=Credential(headers=headers, version="v7"))


def _kind(lend, told=None) -> CredentialKind:
    return CredentialKind(
        sets=frozenset({"authorization"}),
        credential_for=AsyncMock(return_value=Credential(headers={})),
        discovery_headers=lend,
        discovery_refused=told,
    )


@pytest.fixture
def lending(deploy, monkeypatch):
    """A running pack whose kind lends what the test sets."""
    monkeypatch.setenv("LEDGER_DESK", "acme")

    def _run(lend, told=None) -> None:
        kind = _kind(lend, told)
        deploy("acme", on_disk=[Pack(name="acme", server=ServerPart(credential_kinds=lambda: {WORD: kind}))])

    return _run


def _answering(monkeypatch, status: int) -> _Dialled:
    wire = _Dialled(lambda request: httpx2.Response(status))
    monkeypatch.setattr(MCPServerConnector, "_dial_transport", lambda _self: wire.transport())
    return wire


@pytest.fixture
def dialled(monkeypatch) -> _Dialled:
    return _answering(monkeypatch, 401)


async def _settled() -> None:
    while refusal_watch._running:
        await asyncio.gather(*list(refusal_watch._running.values()), return_exceptions=True)
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_lent_headers_reach_the_pinned_dial_over_the_configured_ones(lending, dialled):
    lending(_lent(Authorization=f"Bearer {LENT}", **{"X-Other": "no"}))
    connector = MCPServerConnector(_server(), quiet=True)

    with _resolving("93.184.216.34"), pytest.raises(Exception):
        await connector.connect(timeout=5)

    sent = dialled.requests[0]
    assert sent.headers["authorization"] == f"Bearer {LENT}"
    assert sent.headers["x-desk"] == "acme"
    assert "x-other" not in sent.headers
    assert sent.url.host == "93.184.216.34"
    assert sent.headers["host"] == "ledger.example.com"
    assert LENT not in (connector.failure_reason or "")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_lent_credential_awaits_another_and_tells_the_kind(
    lending, monkeypatch, status
):
    _answering(monkeypatch, status)
    told = AsyncMock()
    lending(_lent(Authorization=f"Bearer {LENT}"), told)
    connector = MCPServerConnector(_server(), quiet=True)

    with _resolving("93.184.216.34"), capture_logs() as logs, pytest.raises(Exception):
        await connector.connect(timeout=5)
    await _settled()

    assert connector.credential_pending is True
    assert connector.failure_transient is False
    assert connector.failure_reason == (
        f"the credential lent to list its tools was refused (HTTP {status})"
    )
    warned = [line for line in logs if line["log_level"] == "warning"]
    assert [(w["event"], w["server"], w["kind"]) for w in warned] == [
        ("MCP server refused the credential lent for discovery", "ledger", WORD)
    ]
    told.assert_awaited_once()
    lent, told_status = told.await_args.args
    assert (lent.version, told_status) == ("v7", status)
    assert LENT not in repr(logs)


@pytest.mark.asyncio
async def test_any_other_failure_while_lending_is_a_failure(lending, monkeypatch):
    _answering(monkeypatch, 500)
    told = AsyncMock()
    lending(_lent(Authorization=f"Bearer {LENT}"), told)
    connector = MCPServerConnector(_server(), quiet=True)

    with _resolving("93.184.216.34"), pytest.raises(Exception):
        await connector.connect(timeout=5)
    await _settled()

    assert connector.credential_pending is False
    told.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_401_to_the_configured_headers_alone_is_a_failure(lending, dialled, hosting):
    lending(_lent(Authorization=f"Bearer {LENT}"))
    hosting(Host())
    connector = MCPServerConnector(_server(), quiet=True)

    with _resolving("93.184.216.34"), pytest.raises(Exception):
        await connector.connect(timeout=5)

    assert connector.credential_pending is False


@pytest.mark.asyncio
async def test_nothing_to_lend_awaits_a_credential_without_a_dial(lending, dialled):
    lending(AsyncMock(side_effect=CredentialPending("no user has signed in to the ledger yet")))
    connector = MCPServerConnector(_server(), quiet=True)

    with pytest.raises(CredentialPending):
        await connector.connect(timeout=5)

    assert dialled.requests == []
    assert connector.credential_pending is True
    assert connector.failure_transient is False
    assert connector.failure_reason == "awaiting a credential: no user has signed in to the ledger yet"


@pytest.mark.asyncio
async def test_boot_records_a_pending_server_as_awaiting_not_failed(lending, dialled):
    lending(AsyncMock(side_effect=CredentialPending("nobody yet")))
    registry = MCPRegistry(SimpleNamespace(mcp=SimpleNamespace(servers=[_server()])))

    await registry.connect_all(retry_builtin_remote=True)

    assert registry.awaiting_credential == {"ledger": "awaiting a credential: nobody yet"}
    assert registry.failed_builtin_remote == {}
    assert "ledger" not in registry.connectors


@pytest.mark.asyncio
async def test_a_kind_failing_to_lend_is_named_by_type_alone(lending, dialled):
    lending(AsyncMock(side_effect=RuntimeError(f"row held {LENT}")))
    connector = MCPServerConnector(_server(), quiet=True)

    with pytest.raises(RuntimeError):
        await connector.connect(timeout=5)

    assert dialled.requests == []
    assert connector.credential_pending is False
    assert "RuntimeError" in connector.failure_reason
    assert LENT not in connector.failure_reason


@pytest.mark.asyncio
async def test_without_an_application_discovery_sends_the_configured_headers(
    lending, dialled, hosting
):
    lend = _lent(Authorization=f"Bearer {LENT}")
    lending(lend)
    hosting(Host())
    connector = MCPServerConnector(_server(), quiet=True)

    with _resolving("93.184.216.34"), pytest.raises(Exception):
        await connector.connect(timeout=5)

    lend.assert_not_awaited()
    assert "authorization" not in dialled.requests[0].headers
    assert dialled.requests[0].headers["x-desk"] == "acme"


@pytest.mark.asyncio
@pytest.mark.parametrize("lends", [True, False])
async def test_a_packs_discovery_headers_are_what_discovery_dials(lending, dialled, lends):
    lend = _lent(Authorization=f"Bearer {LENT}", **{"X-Other": "no"}) if lends else None
    lending(lend)
    server = _server(headers={"X-Desk": "${LEDGER_DESK}", "Authorization": "Bearer shared"})
    connector = MCPServerConnector(server, quiet=True)

    with _resolving("93.184.216.34"), pytest.raises(Exception):
        await connector.connect(timeout=5)

    expected = await discovery_wire_headers(server, _kind(lend))
    sent = dialled.requests[0].headers
    assert {name: sent[name] for name in expected} == expected
    # Spelt as the connector sends them: a lent merge lower-cases every
    # name, the configured headers alone keep the config's spelling.
    assert expected == (
        {"x-desk": "acme", "authorization": f"Bearer {LENT}"}
        if lends
        else {"X-Desk": "acme", "Authorization": "Bearer shared"}
    )
