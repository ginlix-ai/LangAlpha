"""Fixtures for the tunnel gateway's tests."""

from __future__ import annotations

import pytest

from src.server.ssh_gateway import server

from tests.unit.server.ssh_gateway.gateway_fakes import _Tunnels


@pytest.fixture
def tunnels(monkeypatch: pytest.MonkeyPatch) -> _Tunnels:
    fake = _Tunnels()
    monkeypatch.setattr(server, "tunnels_db", fake)
    return fake
