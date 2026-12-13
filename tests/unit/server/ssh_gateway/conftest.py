"""Fixtures for the tunnel gateway's tests."""

from __future__ import annotations

import pytest

from src.server.database import ssh_tunnel_health
from src.server.ssh_gateway import login, server

from tests.unit.server.ssh_gateway.gateway_fakes import _TunnelsDb


@pytest.fixture
def tunnels(monkeypatch: pytest.MonkeyPatch) -> _TunnelsDb:
    fake = _TunnelsDb()
    monkeypatch.setattr(server, "tunnels_db", fake)
    monkeypatch.setattr(login, "tunnels_db", fake)
    # A serving gateway listens for the workers' kicks, which would open a
    # real database connection; a test that needs kicks sets its own.
    monkeypatch.setattr(ssh_tunnel_health, "control_requests", fake.control_requests)
    return fake
