"""Fixtures for the tests of an automation's delivery chats, and a server
that runs no pack (``without_finance``)."""

from __future__ import annotations

import httpx
import pytest

from src.config import env
from src.tools.messaging import tools as messaging
from tests.unit.server.services.automations._check_target import FakeCheckTarget


@pytest.fixture(autouse=True)
def _no_gateway_by_default(monkeypatch) -> None:
    """No messaging service unless a test asks for one: whether there is one
    decides what a save checks, so it must not come from the environment."""
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "")
    monkeypatch.delenv("INTERNAL_SERVICE_TOKEN", raising=False)


@pytest.fixture
def check_target(monkeypatch) -> FakeCheckTarget:
    """A deployment with the channel gateway, which checks every chat."""
    fake = FakeCheckTarget()
    transport = httpx.MockTransport(fake.handle)
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "http://gateway.test/api/prefix")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "svc-token")
    monkeypatch.setattr(
        messaging,
        "_client",
        lambda: httpx.AsyncClient(transport=transport),
    )
    return fake


@pytest.fixture
def no_gateway(monkeypatch) -> None:
    """A deployment without the channel gateway."""
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "")
    monkeypatch.delenv("INTERNAL_SERVICE_TOKEN", raising=False)
