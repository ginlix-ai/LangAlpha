"""Fixtures shared by the web provider tests: a stubbed vendor API, a fixed
clock, and the real HTTP path against a mock transport."""

from datetime import datetime, timezone
from functools import partial

import httpx
import pytest

from src.tools.web.manifest import get_web_provider_spec
from src.tools.web.providers import _shared
from src.utils.tracking.tool_usage import ToolUsageTracker, set_tool_tracker

#: The fixed "now" of the ``frozen_now`` fixture: 2026-12-16 in UTC but
#: already 2026-12-17 in Beijing, so a date computed in the wrong zone shows.
FROZEN_NOW = datetime(2026, 12, 16, 20, 0, tzinfo=timezone.utc)


class NullClient:
    """A LangSmith client that sends nothing, for a ``RunTree`` a test reads."""

    def create_run(self, **kwargs):
        return None

    def update_run(self, **kwargs):
        return None


class FakeVendor:
    """Stands in for ``search_json``: records each call, answers with the
    queued replies in order (the last one repeats), raising any that is an
    exception."""

    def __init__(self, replies):
        self.calls = []
        self.replies = list(replies)

    @property
    def body(self):
        return self.calls[-1]["body"]

    async def __call__(
        self, method, url, *, provider, headers=None, json_body=None, params=None,
        timeout=30.0, status_overrides=None,
    ):
        self.calls.append({
            "method": method, "url": url, "headers": headers, "body": json_body,
            "status_overrides": status_overrides,
        })
        reply = self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]
        if isinstance(reply, BaseException):
            raise reply
        return reply


@pytest.fixture
def vendor(monkeypatch):
    """``vendor(module, *replies)`` stubs ``module``'s vendor API and sets its
    key to ``test-key``; returns the ``FakeVendor``."""

    def install(module, *replies):
        fake = FakeVendor(replies or ({},))
        env_key = get_web_provider_spec(module.search_adapter.name).env_key
        monkeypatch.setenv(env_key, "test-key")
        monkeypatch.setattr(module, "search_json", fake)
        return fake

    return install


@pytest.fixture
def frozen_now(monkeypatch):
    """Fix the adapters' clock at ``FROZEN_NOW``."""
    monkeypatch.setattr(_shared, "_clock", lambda tz: FROZEN_NOW.astimezone(tz))
    return FROZEN_NOW


@pytest.fixture
def http(monkeypatch):
    """``http(handler)`` sends the providers' real HTTP calls to an
    ``httpx.MockTransport`` running ``handler``."""
    real = httpx.AsyncClient

    def install(handler):
        monkeypatch.setattr(
            _shared.httpx, "AsyncClient", partial(real, transport=httpx.MockTransport(handler))
        )

    return install


@pytest.fixture
def usage_tracker():
    """The tracker installed for the test, as a turn installs its own."""
    tracker = ToolUsageTracker()
    set_tool_tracker(tracker)
    yield tracker
    set_tool_tracker(None)


@pytest.fixture
def real_engines(monkeypatch, usage_tracker):
    """``real_engines(*keyed, default=...)`` runs the search service over the real
    adapters: only ``keyed`` engines have a key, ``default`` is the
    deployment's engine, breakers start fresh and usage is tracked. Returns
    the usage tracker."""
    from src.tools.web import search
    from src.tools.web.manifest import CAPABILITY_SEARCH, providers_with_capability

    def install(*keyed, default):
        monkeypatch.setattr(search, "get_search_api", lambda: default)
        monkeypatch.setattr(search, "_breakers", {})
        for spec in providers_with_capability(CAPABILITY_SEARCH).values():
            if spec.env_key:
                monkeypatch.delenv(spec.env_key, raising=False)
        for name in keyed:
            monkeypatch.setenv(get_web_provider_spec(name).env_key, "test-key")
        return usage_tracker

    return install
