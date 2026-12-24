"""One audience lookup: held to its time limit, cancellation let through,
and only an unknown answer remembered, briefly.

A source that says nothing useful withholds the server; remembering that for
``UNKNOWN_ROLES_MEMO_S`` keeps an outage from costing a bounded lookup at
every turn start and relayed request. A set of roles is never remembered, so
neither a revocation nor a grant waits on it.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from harness.config.core import MCPServerConfig
from src.server.pack_api.relay import UNKNOWN_ROLES_MEMO_S, AudienceSource
from src.server.services import mcp_audience
from tests.unit.server.services.test_resolve_mcp_config import (
    _audience_base,
    _resolve,
    _roles_source,
)

WORD = "acme_roles"
USER = "user-1"


class Memo:
    """Redis as the memo uses it, on a clock the test moves."""

    def __init__(self) -> None:
        self.now = 0.0
        self.expiry: dict[str, float] = {}

    async def exists(self, key: str) -> int:
        return int(self.expiry.get(key, -1.0) > self.now)

    async def set(self, key: str, value, ex: int) -> None:
        self.expiry[key] = self.now + ex


class Down:
    async def exists(self, key):
        raise ConnectionError("redis is away")

    async def set(self, key, value, ex):
        raise ConnectionError("redis is away")


@pytest.fixture
def memo():
    memo = Memo()
    with patch("src.server.services.mcp_audience._memo", return_value=memo):
        yield memo


def _server() -> MCPServerConfig:
    return MCPServerConfig(
        name="pictures", transport="http", url="https://pictures.example.test/mcp",
        relay=True, headers={"Authorization": "Bearer operator-key"},
        audience={"roles": ["reader"], "role_source": WORD},
    )


def _source(roles):
    return patch(
        "src.server.services.egress.builtin_parts.audience_sources",
        return_value={WORD: AudienceSource(roles=roles)},
    )


@pytest.mark.asyncio
class TestTheLimitHolds:
    async def test_an_answer_past_the_limit_is_discarded(self, memo):
        async def holds_on(user_id):
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                # A driver that finishes what it was doing when cut off.
                await asyncio.sleep(0.05)
            return frozenset({"reader"})

        with (
            _source(holds_on),
            patch("src.server.services.egress.builtin_parts.ROLE_LOOKUP_TIMEOUT_S", 0.05),
        ):
            assert await mcp_audience.admitted(_server(), USER) is False

    async def test_a_sources_own_cancellation_is_unknown(self, memo):
        async def cancelled_inside(user_id):
            raise asyncio.CancelledError()

        with _source(cancelled_inside):
            assert await mcp_audience.admitted(_server(), USER) is False

    async def test_the_callers_cancellation_goes_through(self, memo):
        started = asyncio.Event()

        async def waits(user_id):
            started.set()
            await asyncio.sleep(30)
            return frozenset({"reader"})

        with _source(waits):
            task = asyncio.create_task(mcp_audience.admitted(_server(), USER))
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        # Cancelled, not unknown: nothing remembered for the user.
        assert memo.expiry == {}


@pytest.mark.asyncio
class TestOnlyUnknownIsRemembered:
    async def test_second_resolve_within_window_asks_nothing(self, memo):
        base = _audience_base()
        asked: list[str] = []
        with _roles_source(None, asked):
            first = await _resolve(base, [])
            second = await _resolve(base, [])
            assert asked == [USER]
            assert first.withheld_builtin_names == second.withheld_builtin_names == {"pictures"}
            # Still unknown, so still not kept: the next acquire asks again.
            assert second._audience_unknown is True

            memo.now += UNKNOWN_ROLES_MEMO_S + 1
            await _resolve(base, [])
        assert asked == [USER, USER]

    @pytest.mark.parametrize(
        "held", [frozenset({"reader"}), frozenset()], ids=["admitted", "refused"]
    )
    async def test_a_known_answer_is_never_remembered(self, memo, held):
        base = _audience_base()
        asked: list[str] = []
        with _roles_source({USER: held}, asked):
            await _resolve(base, [])
            await _resolve(base, [])
        assert asked == [USER, USER]
        assert memo.expiry == {}

    async def test_remembered_per_source_and_user(self, memo):
        base = _audience_base()
        asked: list[str] = []
        with _roles_source(None, asked):
            await _resolve(base, [], user_id="user-1")
            await _resolve(base, [], user_id="user-2")
        assert asked == ["user-1", "user-2"]

    async def test_without_redis_every_lookup_asks(self):
        base = _audience_base()
        asked: list[str] = []
        with (
            patch("src.server.services.mcp_audience._memo", return_value=Down()),
            _roles_source(None, asked),
        ):
            first = await _resolve(base, [])
            second = await _resolve(base, [])
        assert asked == [USER, USER]
        assert first.withheld_builtin_names == second.withheld_builtin_names == {"pictures"}

    async def test_redis_off_is_no_memo(self):
        asked: list[str] = []

        async def roles(user_id):
            asked.append(user_id)
            return None

        cache = SimpleNamespace(enabled=False, client=None)
        with (
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
            _source(roles),
        ):
            await mcp_audience.admitted(_server(), USER)
            await mcp_audience.admitted(_server(), USER)
        assert asked == [USER, USER]
