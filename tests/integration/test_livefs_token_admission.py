"""The Redis scripts that decide whether a mount token is live.

Every file operation a computer's mount makes authenticates through them, and
the unit tests run with Redis off, so only here do the scripts themselves run
against the row they mirror: the mirror's drop on revoke, the previous slot it
holds after a rotation, each entry's own expiry, the generation that fences a
row read racing a change, and the computer's rate.

Requires a real Redis and Postgres (``REDIS_URL`` and ``TEST_DB_*``).
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import secrets
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio

from src.server.auth import computer_token_core as core
from src.server.services.livefs import cache as livefs_cache
from src.server.services.livefs import tokens
from src.server.services.livefs.tokens import (
    LivefsAuthError,
    LivefsIdentity,
    LivefsThrottled,
    authenticate,
    mint_token,
    revoke,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest_asyncio.fixture(loop_scope="session")
async def redis(monkeypatch):
    """The livefs services' Redis, pointed at ``REDIS_URL``."""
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
    monkeypatch.setattr(livefs_cache, "get_cache_client", lambda: client)
    yield client.client
    await client.disconnect()


@pytest_asyncio.fixture(loop_scope="session")
async def computer(seed_user, patched_get_db_connection, redis):
    """A running computer under a fresh random id, so its keys are its own."""
    from src.server.database.computer import create_computer

    row = await create_computer(
        seed_user["user_id"],
        kind="daytona",
        name="Cloud computer",
        is_primary=True,
        status="running",
        computer_id=str(uuid.uuid4()),
    )
    cid = str(row["computer_id"])
    yield LivefsIdentity(cid, seed_user["user_id"], row["root_dir"])
    await redis.delete(*tokens.KIND.keys(cid))


@pytest.fixture
def row_reads(monkeypatch) -> list[str]:
    """Each read of the token row, which only a request the mirror could not
    answer makes."""
    reads: list[str] = []
    real = tokens.db.load_token

    async def load_token(computer_id):
        reads.append(computer_id)
        return await real(computer_id)

    monkeypatch.setattr(tokens.db, "load_token", load_token)
    return reads


def _bearer(token: str) -> str:
    return f"Bearer {token}"


async def _refused(authorization: str) -> bool:
    try:
        await authenticate(authorization)
    except LivefsAuthError:
        return True
    return False


async def test_a_revoked_token_is_refused_though_the_mirror_held_it(
    computer, redis, row_reads
):
    minted = await mint_token(computer.computer_id, computer.user_id)
    assert await authenticate(_bearer(minted.token)) == computer
    assert await authenticate(_bearer(minted.token)) == computer
    # The second request was the mirror's alone.
    assert len(row_reads) == 1

    await revoke(computer.computer_id)

    auth_key, _, _ = tokens.KIND.keys(computer.computer_id)
    assert await redis.exists(auth_key) == 0
    assert await _refused(_bearer(minted.token))


@pytest.mark.parametrize(
    ("status", "serves"),
    [("starting", True), ("error", True), ("stopping", False), ("stopped", False)],
)
async def test_a_token_serves_only_while_its_computer_is_in_service(
    computer, redis, test_db_pool, status, serves
):
    """A stop whose revoke failed, or a start reverted to stopped, leaves the
    row in place; the computer's status alone has to end it."""
    minted = await mint_token(computer.computer_id, computer.user_id)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status = %s WHERE computer_id = %s",
            (status, computer.computer_id),
        )
    # What a stop's revoke drops even when its row delete fails.
    await redis.delete(*tokens.KIND.keys(computer.computer_id))

    assert (not await _refused(_bearer(minted.token))) is serves


async def test_the_previous_token_is_admitted_from_the_mirror_after_a_rotation(
    computer, row_reads
):
    """A daemon mid-request holds the token it read before the rewrite, so the
    mirror written back after a rotation carries both slots."""
    old = await mint_token(computer.computer_id, computer.user_id)
    assert await authenticate(_bearer(old.token)) == computer
    new = await mint_token(computer.computer_id, computer.user_id)

    assert await authenticate(_bearer(new.token)) == computer
    reads = len(row_reads)
    assert await authenticate(_bearer(old.token)) == computer
    assert len(row_reads) == reads

    # A second rotation pushes it out of the row, and the mint drops the
    # mirror that still held it.
    await mint_token(computer.computer_id, computer.user_id)
    assert await _refused(_bearer(old.token))


async def test_an_expired_entry_still_in_the_mirror_is_refused(
    computer, redis, row_reads
):
    """The mirror lapses with its longest-lived token, so a shorter one's
    entry outlives it there and the script has to read each entry's expiry."""
    from src.server.database import livefs_tokens as db

    short, long = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    short_until = datetime.now(UTC) + timedelta(seconds=2)
    await db.save_token(
        computer.computer_id, computer.user_id, core.digest(short), short_until
    )
    await db.save_token(
        computer.computer_id,
        computer.user_id,
        core.digest(long),
        datetime.now(UTC) + timedelta(hours=1),
    )
    presented = _bearer(f"{tokens.PREFIX}.{computer.computer_id}.{short}")

    assert await authenticate(presented) == computer
    assert await authenticate(presented) == computer
    assert len(row_reads) == 1

    await asyncio.sleep(
        (short_until - datetime.now(UTC)).total_seconds() + 0.5
    )
    auth_key, _, _ = tokens.KIND.keys(computer.computer_id)
    assert await redis.hexists(auth_key, core.field(core.digest(short)))

    assert await _refused(presented)
    # Refused by the mirror itself: it holds every live token, so an entry
    # past its expiry needs no read of the row, whose expiry is the same.
    assert len(row_reads) == 1


@pytest.mark.parametrize("change", ["revoke", "rotation"])
async def test_a_row_read_racing_a_change_is_not_written_back(
    computer, redis, monkeypatch, change
):
    """A request that read the row before a revoke, or before two mints pushed
    its token out, must not put that token back in the mirror."""
    minted = await mint_token(computer.computer_id, computer.user_id)
    real = tokens.db.load_token

    async def load_then_change(computer_id):
        row = await real(computer_id)
        if change == "revoke":
            await revoke(computer_id)
        else:
            await mint_token(computer_id, computer.user_id)
            await mint_token(computer_id, computer.user_id)
        return row

    monkeypatch.setattr(tokens.db, "load_token", load_then_change)
    # Admitted on the row it read, which said the token was live.
    assert await authenticate(_bearer(minted.token)) == computer

    monkeypatch.setattr(tokens.db, "load_token", real)
    auth_key, gen_key, _ = tokens.KIND.keys(computer.computer_id)
    assert await redis.exists(auth_key) == 0
    assert int(await redis.get(gen_key)) > 0
    assert await _refused(_bearer(minted.token))


async def test_the_request_past_the_burst_is_throttled(
    computer, redis, monkeypatch
):
    # Refill slowed so the loop's own duration cannot move the boundary.
    monkeypatch.setattr(tokens, "KIND", dataclasses.replace(tokens.KIND, rate_per_s=0.01))
    minted = await mint_token(computer.computer_id, computer.user_id)
    _, _, rate_key = tokens.KIND.keys(computer.computer_id)

    # An unknown token spends nothing of the computer's rate.
    forged = f"{tokens.PREFIX}.{computer.computer_id}.{secrets.token_urlsafe(32)}"
    for _ in range(3):
        assert await _refused(_bearer(forged))
    assert await redis.exists(rate_key) == 0

    for _ in range(tokens.KIND.burst):
        assert await authenticate(_bearer(minted.token)) == computer

    with pytest.raises(LivefsThrottled) as throttled:
        await authenticate(_bearer(minted.token))
    assert throttled.value.identity == computer
    assert throttled.value.retry_after >= 1


async def test_finder_failed_revoke_stays_revoked_after_restart(
    computer, redis, monkeypatch
):
    from src.server.database.computer import update_computer_status
    from src.server.services.finder import leases

    cid = computer.computer_id

    async def failed_delete(_):
        raise OSError("unavailable")

    old = await leases.mint(cid, computer.user_id)
    assert await leases.authenticate(_bearer(old.token)) == computer
    await update_computer_status(cid, "stopping")
    monkeypatch.setattr(leases.db, "delete", failed_delete)
    await leases.retire(cid)
    await update_computer_status(cid, "stopped")
    await update_computer_status(cid, "running")

    assert await leases.db.load(cid) is None
    with pytest.raises(core.Refused):
        await leases.authenticate(_bearer(old.token))
    fresh = await leases.mint(cid, computer.user_id)
    assert await leases.authenticate(_bearer(fresh.token)) == computer
    with pytest.raises(core.Refused):
        await leases.authenticate(_bearer(old.token))
    await redis.delete(*leases.KIND.keys(cid))


@pytest.mark.parametrize("finder", [False, True])
async def test_revoke_reports_a_live_mirror_until_retry_succeeds(
    computer, redis, monkeypatch, finder
):
    from src.server.services.finder import leases

    service = leases if finder else tokens
    mint = leases.mint if finder else mint_token
    cid = computer.computer_id
    minted = await mint(cid, computer.user_id)
    bearer = _bearer(minted.token)
    assert await service.authenticate(bearer) == computer

    # Only the revoking worker loses Redis access. Other workers can
    # continue reading the mirror until the background retry succeeds.
    recover = asyncio.Event()
    drop = core.drop_mirror

    async def partitioned(kind, computer_id):
        if asyncio.current_task() in core._dropping:
            await recover.wait()
            return await drop(kind, computer_id)
        return False

    monkeypatch.setattr(core, "drop_mirror", partitioned)
    monkeypatch.setattr(core, "_REVOKE_ATTEMPTS", 1)
    monkeypatch.setattr(core, "_DROP_RETRY_S", 0)
    try:
        with pytest.raises(core.RevocationPending):
            await service.revoke(cid)
        assert await service.authenticate(bearer) == computer
    finally:
        recover.set()
        await asyncio.gather(*core._dropping)
    assert not await redis.exists(service.KIND.keys(cid)[0])
    with pytest.raises(core.Refused if finder else LivefsAuthError):
        await service.authenticate(bearer)


@pytest.mark.parametrize("finder", [False, True])
async def test_startup_ping_failure_does_not_discard_shared_invalidation(
    computer, redis, monkeypatch, finder
):
    from unittest.mock import AsyncMock

    from src.server.services.finder import leases
    from src.utils.cache.redis_cache import RedisCacheClient

    service = leases if finder else tokens
    mint = leases.mint if finder else mint_token
    cid = computer.computer_id
    bearer = _bearer((await mint(cid, computer.user_id)).token)
    assert await service.authenticate(bearer) == computer
    key = service.KIND.keys(cid)[0]
    assert await redis.exists(key)

    # The other worker disabled cached reads after its startup ping failed.
    worker = RedisCacheClient(url=livefs_cache.get_cache_client().url)
    with monkeypatch.context() as patch:
        patch.setattr(type(redis), "ping", AsyncMock(side_effect=ConnectionError()))
        with pytest.raises(ConnectionError):
            await worker.connect()
    assert worker.configured and not worker.enabled
    try:
        with monkeypatch.context() as patch:
            patch.setattr(livefs_cache, "get_cache_client", lambda: worker)
            patch.setattr(core, "_REVOKE_ATTEMPTS", 1)
            patch.setattr(core, "_DROP_RETRY_S", 0)
            with patch.context() as unavailable:
                unavailable.setattr(worker.client, "eval", AsyncMock(side_effect=ConnectionError()))
                with pytest.raises(core.RevocationPending):
                    await service.revoke(cid)
                assert await redis.exists(key)
            await asyncio.wait_for(asyncio.gather(*core._dropping), timeout=5)
    finally:
        await worker.disconnect()
    assert not await redis.exists(key)
    with pytest.raises(core.Refused if finder else LivefsAuthError):
        await service.authenticate(bearer)
