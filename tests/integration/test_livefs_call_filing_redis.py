"""How long a command's filing lasts, on the Redis that expires it.

A process a command left running sends into other conversations under the
command's id. The unit tests run the script on a fake with a clock of its
own, so only here do Redis's expiry, the shipped Lua and the guard that
reads the filing meet: use keeps a filing alive, and one that is gone, or
never was, still starts no run.

Requires a real Redis (``REDIS_URL``); no Postgres.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import Depends, FastAPI
from httpx import ASGITransport, AsyncClient

from harness.core.sandbox.livefs_mount import CallContext
from src.server.database import turn_targets
from src.server.dependencies.principal import CALL_HEADER, Principal, require_scopes
from src.server.services import cli_tokens, membership
from src.server.services.cli_tokens import CliIdentity
from src.server.services.livefs import cache, outcomes

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

CALL = "call-aaaa0001"
UNFILED = "call-bbbb0002"
THREAD = "70000000-0000-4000-8000-000000000001"
OTHER_THREAD = "70000000-0000-4000-8000-000000000002"
#: Left on a key about to expire, in ms: ample for the requests that use it.
NEARLY_GONE = 1500


@pytest_asyncio.fixture(loop_scope="session")
async def redis(monkeypatch):
    redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    if not redis_url.startswith("redis://"):
        pytest.skip("REDIS_URL not set to a real Redis instance")

    from src.utils.cache.redis_cache import RedisCacheClient

    client = RedisCacheClient(url=redis_url, max_connections=10)
    try:
        await client.connect()
    except Exception as exc:
        pytest.skip(f"Redis is not reachable at REDIS_URL: {exc}")
    if not client.enabled or not client.client:
        pytest.skip("Redis client did not initialize")
    monkeypatch.setattr(cache, "get_cache_client", lambda: client)
    yield client.client
    await client.disconnect()


@pytest_asyncio.fixture(loop_scope="session")
async def computer(redis):
    """A fresh computer, so its keys are its own; they go with it."""
    computer_id = str(uuid.uuid4())
    yield computer_id
    if keys := await _keys(redis, computer_id):
        await redis.delete(*keys)


async def _keys(redis, computer_id: str) -> list:
    return [k async for k in redis.scan_iter(match=f"{cache.tag(computer_id)}:*")]


@pytest_asyncio.fixture(loop_scope="session")
async def send(computer, monkeypatch):
    """Send into a thread as ``la`` does on ``computer``; the answer's status."""
    monkeypatch.setattr(
        cli_tokens, "authenticate", AsyncMock(return_value=CliIdentity(computer, "u1"))
    )
    monkeypatch.setattr(membership, "teams_door_open", lambda: False)
    monkeypatch.setattr(turn_targets, "turn_sender", AsyncMock(return_value=None))
    app = FastAPI()

    @app.post("/t/{thread_id}/messages")
    async def messages(
        thread_id: str,
        principal: Principal = Depends(require_scopes("agent:run", own_thread=False)),
    ):
        return {}

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:

        async def _send(thread_id: str, call_id: str = CALL) -> int:
            headers = {"Authorization": f"Bearer lac1.{computer}.s", CALL_HEADER: call_id}
            return (await client.post(f"/t/{thread_id}/messages", headers=headers)).status_code

        yield _send


async def _launch(redis, computer: str) -> str:
    """A command that filed its call and returned, its filing about to
    expire; the filing's key."""
    await outcomes.open_call(computer, CALL, CallContext(thread_id=THREAD))
    await outcomes.collect(computer, CALL, THREAD)
    key = outcomes._context_key(computer, CALL)
    assert await redis.pexpire(key, NEARLY_GONE)
    return key


async def test_a_program_that_goes_on_sending_keeps_its_right_to(redis, computer, send):
    key = await _launch(redis, computer)

    assert await send(OTHER_THREAD) == 200
    await asyncio.sleep(NEARLY_GONE / 1000 + 0.5)

    assert await send(OTHER_THREAD) == 200
    # Renewed, the filing still names the thread it must not send into.
    assert await send(THREAD) == 403
    assert await redis.ttl(key) > 7 * 86400
    # And its late report still reaches the thread that launched it.
    await outcomes.record(computer, CALL, {"op": "write", "path": "a.md", "ok": False})
    assert [o["path"] for o in await outcomes.collect(computer, UNFILED, THREAD)] == ["a.md"]


async def test_a_report_moves_to_the_thread_once_its_command_cannot_collect_it(redis, computer):
    """A cancelled command never collects, so its mark has to lapse by itself."""
    failed = {"op": "write", "path": "a.md", "ok": False}
    await outcomes.open_call(computer, CALL, CallContext(thread_id=THREAD))
    _, open_key, _ = outcomes._keys(computer, CALL, THREAD)
    assert 0 < await redis.ttl(open_key) <= 3600
    await redis.pexpire(open_key, 1)
    await asyncio.sleep(0.05)

    await outcomes.record(computer, CALL, failed)

    assert [o["path"] for o in await outcomes.collect(computer, UNFILED, THREAD)] == ["a.md"]


async def test_a_program_that_stays_quiet_loses_it(redis, computer, send):
    await _launch(redis, computer)
    await asyncio.sleep(NEARLY_GONE / 1000 + 0.5)

    assert await send(OTHER_THREAD) == 403
    assert await _keys(redis, computer) == []


async def test_an_id_no_command_filed_is_refused_and_files_nothing(redis, computer, send):
    assert await send(OTHER_THREAD, UNFILED) == 403
    assert await _keys(redis, computer) == []


async def test_a_token_renews_only_its_own_computers_filing(redis, computer, send):
    other = str(uuid.uuid4())
    key = await _launch(redis, other)
    try:
        assert await send(OTHER_THREAD) == 403
        assert 0 < await redis.pttl(key) <= NEARLY_GONE
        assert await _keys(redis, computer) == []
    finally:
        await redis.delete(key)
