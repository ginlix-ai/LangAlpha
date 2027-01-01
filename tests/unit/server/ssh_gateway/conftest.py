"""Fixtures for the tunnel gateway's tests."""

from __future__ import annotations

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.database import ssh_tunnel_health
from src.server.ssh_gateway import login, server

from tests.unit.server.ssh_gateway.gateway_fakes import TUNNEL, _TunnelsDb


@pytest.fixture
def tunnels(monkeypatch: pytest.MonkeyPatch) -> _TunnelsDb:
    fake = _TunnelsDb()
    monkeypatch.setattr(server, "tunnels_db", fake)
    monkeypatch.setattr(login, "tunnels_db", fake)
    # A serving gateway listens for the workers' kicks, which would open a
    # real database connection; a test that needs kicks sets its own.
    monkeypatch.setattr(ssh_tunnel_health, "control_requests", fake.control_requests)
    return fake


@pytest.fixture
def machine(tunnels: _TunnelsDb) -> asyncssh.SSHKey:
    """The key of a machine paired with the tunnel."""
    key = generate_client_key("machine")
    tunnels.tunnel_rows = {TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}}
    return asyncssh.import_private_key(key.private_key)


@pytest.fixture
def keys(tunnels: _TunnelsDb):
    """The dialer's key and a paired machine's, as generated."""
    dialer, machine = (generate_client_key(c) for c in ("dialer", "machine"))
    tunnels.tunnel_rows = {
        TUNNEL: {"tunnel_id": TUNNEL, "public_key": machine.public_key}
    }
    return dialer, machine
