"""A key of ``other_preference`` written whole lands only on the value it was
built from, so a write from a stale read cannot drop another device's change.

The compare is SQL inside the write's own statement, so these run against real
PostgreSQL.
"""

from __future__ import annotations

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

KEY = "app_scopes"


async def _stored(user_id: str):
    from src.server.database.user import get_user_preferences

    row = await get_user_preferences(user_id, cached=False)
    return ((row or {}).get("other_preference") or {}).get(KEY)


async def _write(user_id: str, value, **kwargs) -> None:
    from src.server.database.user import upsert_user_preferences

    await upsert_user_preferences(
        user_id=user_id, other_preference={KEY: value, "beside": value}, **kwargs
    )


async def test_a_write_from_a_stale_read_is_refused_whole(seed_user, patched_get_db_connection):
    from src.server.database.user import PreferenceChanged

    uid = seed_user["user_id"]

    # No row yet: every key reads as absent, so only an expectation of None fits.
    with pytest.raises(PreferenceChanged):
        await _write(uid, {"a": ["x"]}, expect_other_preference={KEY: {"a": []}})
    await _write(uid, {"a": ["x"]}, expect_other_preference={KEY: None})

    # Two devices read {"a": ["x"]}; one revokes, the other adds from its stale copy.
    await _write(uid, {"a": []}, expect_other_preference={KEY: {"a": ["x"]}})
    with pytest.raises(PreferenceChanged) as refused:
        await _write(uid, {"a": ["x"], "b": ["y"]}, expect_other_preference={KEY: {"a": ["x"]}})
    assert refused.value.keys == [KEY]

    from src.server.database.user import get_user_preferences

    other = (await get_user_preferences(uid, cached=False))["other_preference"]
    assert other == {KEY: {"a": []}, "beside": {"a": []}}


async def test_a_write_without_an_expectation_applies_as_before(seed_user, patched_get_db_connection):
    uid = seed_user["user_id"]
    await _write(uid, {"a": ["x"]})
    await _write(uid, {"b": ["y"]})
    assert await _stored(uid) == {"b": ["y"]}


async def test_concurrent_feature_saves_enforce_opt_out_despite_a_stale_cache(
    seed_user, monkeypatch
):
    import asyncio
    from unittest.mock import AsyncMock

    from src.server.database.user import read_feature_overrides
    from src.server.services import features
    from src.server.services.finder import leases

    uid = seed_user["user_id"]
    # Model a cache fill that completes after invalidation. Neither a later
    # write nor an existing Finder lease may trust this pre-save snapshot.
    stale = {"other_preference": {"feature_overrides": {"finder_sync": True, "browser": True}}}
    monkeypatch.setattr(features, "get_user_preferences", AsyncMock(return_value=stale))
    monkeypatch.setattr(features, "invalidate_user_prefs_cache", AsyncMock())

    assert await leases.allowed(uid)
    await asyncio.gather(
        features.set_feature_override(uid, "finder_sync", False),
        features.set_feature_override(uid, "browser", False),
        features.set_feature_override(uid, "bots", False),
    )
    expected = {"finder_sync": False, "browser": False, "bots": False}
    assert await read_feature_overrides(uid) == expected
    assert not await features.user_feature_enabled(uid, "browser")
    assert not await features.user_feature_enabled(uid, "bots")
    assert not (await features.owner_flags(uid))["browser"]
    assert not await leases.allowed(uid)
    listed = {f.key: f for f in await features.list_user_features(uid)}
    assert listed["finder_sync"].user_override is False

    await features.set_feature_override(uid, "browser", None)
    assert await read_feature_overrides(uid) == {"finder_sync": False, "bots": False}
    assert not await leases.allowed(uid)


async def test_a_late_cache_fill_cannot_undo_an_opt_out(seed_user, monkeypatch):
    import os
    from contextlib import asynccontextmanager
    from uuid import uuid4

    from redis import exceptions as redis_errors

    from src.server.database import user
    from src.server.services import features
    from src.utils.cache import redis_cache

    url = os.getenv("REDIS_URL", "")
    if not url.startswith("redis://"):
        pytest.skip("Requires REDIS_URL")
    cache = redis_cache.RedisCacheClient(url=url)
    try:
        await cache.connect()
    except (redis_errors.ConnectionError, redis_errors.TimeoutError):
        await cache.disconnect()
        pytest.skip("Redis unavailable")
    if not cache.enabled or not cache.client:
        pytest.skip("Redis unavailable")
    uid = seed_user["user_id"]
    keys = user._user_prefs_cache_keys(str(uuid4()))
    monkeypatch.setattr(user, "_user_prefs_cache_keys", lambda _: keys)
    monkeypatch.setattr(redis_cache, "get_cache_client", lambda: cache)
    connection = user.get_db_connection

    @asynccontextmanager
    async def overtaken():
        monkeypatch.setattr(user, "get_db_connection", connection)
        async with connection() as conn:
            yield conn
        # The reader has fetched the old value but has not published it yet.
        await features.set_feature_override(uid, "browser", False)

    try:
        monkeypatch.setattr(user, "get_db_connection", overtaken)
        await user.get_user_preferences(uid)
        assert await cache.client.get(keys[0]) is None
        prefs = await user.get_user_preferences(uid)
        assert prefs["other_preference"]["feature_overrides"]["browser"] is False
        assert await cache.client.get(keys[0]) is not None
    finally:
        await cache.client.delete(*keys)
        await cache.disconnect()
