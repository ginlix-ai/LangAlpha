"""The profile cache's reader and its invalidator must address the same key.

They were two copies of the same f-string, one in each function, which is a
silent failure if they ever drift: invalidation would delete a key nothing
reads and the stale profile would serve for a full 24h TTL. The key also
carries a shape version, so a change to the cached dict retires the entries
written under the old shape instead of relying on a manual flush.
"""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.database.user import (
    _USER_PROFILE_SHAPE,
    _user_profile_cache_keys,
    get_user_profile_for_prompt,
    invalidate_user_profile_cache,
)


class _FakeCache:
    """The Redis client's fenced reads and writes, over dicts."""

    def __init__(self, store=None):
        self.enabled = True
        self.store = store or {}
        self.epochs: dict[str, int] = {}
        self.client = MagicMock()
        self.client.mget = AsyncMock(side_effect=self._mget)
        self.bump = AsyncMock(side_effect=self._bump)

    async def _mget(self, keys):
        key, epoch_key = keys
        return [self.store.get(key), self.epochs.get(epoch_key)]

    async def _bump(self, key, ttl, *, also_delete=()):
        self.epochs[key] = self.epochs.get(key, 0) + 1
        for gone in also_delete:
            self.store.pop(gone, None)

    async def set_many_fenced(self, items, *, counter):
        key, expected, _ttl = counter
        if self.epochs.get(key, 0) != expected:
            return False
        self.store.update((k, json.dumps(value).encode()) for k, value, _ in items)
        return True


def _patch_cache(cache):
    return patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache)


def test_key_carries_the_shape_version():
    key, _epoch = _user_profile_cache_keys("user-1")
    assert key == f"user_profile_prompt:v{_USER_PROFILE_SHAPE}:user-1"


def _saved_as(*names):
    """The row reads, each answering the next name saved."""
    return patch(
        "src.server.database.user.get_user_with_preferences",
        AsyncMock(side_effect=[{"user": {"name": name}, "preferences": {}} for name in names]),
    )


@pytest.mark.asyncio
async def test_a_profile_is_read_once_until_it_is_invalidated():
    """The drift guard: what the reader stored is what the invalidator retires."""
    with _patch_cache(_FakeCache()), _saved_as("old", "new"):
        read = [(await get_user_profile_for_prompt("user-1"))["name"] for _ in range(2)]
        await invalidate_user_profile_cache("user-1")
        read.append((await get_user_profile_for_prompt("user-1"))["name"])
    assert read == ["old", "old", "new"]


@pytest.mark.asyncio
async def test_a_read_a_save_overtook_is_not_kept():
    """It would put the old profile back for a day, past the save's own drop."""
    cache = _FakeCache()

    async def overtaken(_user_id):
        await invalidate_user_profile_cache("user-1")
        return {"user": {"name": "old"}, "preferences": {}}

    with _patch_cache(cache):
        with patch("src.server.database.user.get_user_with_preferences", overtaken):
            await get_user_profile_for_prompt("user-1")
        with _saved_as("new"):
            assert (await get_user_profile_for_prompt("user-1"))["name"] == "new"


@pytest.mark.asyncio
async def test_a_worker_of_the_release_before_shares_the_entry():
    """During a rolling deploy it reads the entry as the bare profile, and
    drops it on a save by deleting this key alone."""
    cache, key = _FakeCache(), "user_profile_prompt:v2:user-1"
    with _patch_cache(cache), _saved_as("old", "new"):
        await get_user_profile_for_prompt("user-1")
        assert json.loads(cache.store[key])["name"] == "old"
        del cache.store[key]
        assert (await get_user_profile_for_prompt("user-1"))["name"] == "new"


@pytest.mark.asyncio
async def test_the_profile_carries_no_model_preferences():
    """Model-scoped settings are resolved server-side and stamped on the config,
    so this dict never carries them. It is handed to the prompt renderer, whose
    profile template loops over ``agent_preference`` verbatim."""
    cache = _FakeCache()
    with (
        _patch_cache(cache),
        patch(
            "src.server.database.user.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value={
                "user": {"name": "Ada", "timezone": "UTC", "locale": "en-US"},
                "preferences": {
                    "agent_preference": {"proactive_questions": "auto"},
                    "model_preference": {"prompt_guidance": "lean"},
                },
            },
        ),
    ):
        profile = await get_user_profile_for_prompt("user-1")
    assert set(profile) == {"name", "timezone", "locale", "agent_preference", "investment_profile"}


@pytest.mark.asyncio
async def test_the_profile_carries_the_structured_keys_alone_and_flat():
    """Each becomes its own line of the prompt's profile and its own row when
    it moves; the free-text keys stay in the profile file."""
    cache = _FakeCache()
    with (
        _patch_cache(cache),
        patch(
            "src.server.database.user.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value={
                "user": {"name": "Ada"},
                "preferences": {
                    "risk_preference": {
                        "risk_level": "growth",
                        "risk_tolerance": "high-ish",
                        "drawdown_reaction": "hold",
                    },
                    "investment_preference": {
                        "investor_type": "student",
                        "markets": ["us", "hk"],
                        "approaches": ["technical"],
                        "horizon": "long\nterm",
                        "sectors": [],
                        "brokerages": ["schwab", "other"],
                        "holding_period": "years",
                    },
                    "agent_preference": {
                        "research_depth": "light",
                        "deliverable": "visual",
                        "tone": "terse",
                    },
                },
            },
        ),
    ):
        profile = await get_user_profile_for_prompt("user-1")
    # The agent keys are structured too, but reach the prompt whole: its
    # Agent Preferences section turns them into guidance.
    assert profile["agent_preference"] == {
        "research_depth": "light",
        "deliverable": "visual",
        "tone": "terse",
    }
    # A value from before the key had a vocabulary is kept, folded onto one
    # line; an empty list is no value; a key that lost its vocabulary
    # (``drawdown_reaction``) is free text now and stays in the file.
    assert profile["investment_profile"] == {
        "risk_level": "growth",
        "investor_type": "student",
        "markets": ["us", "hk"],
        "approaches": ["technical"],
        "horizon": "long term",
        "brokerages": ["schwab", "other"],
    }


@pytest.mark.asyncio
async def test_an_entry_from_the_previous_shape_is_not_served():
    """What replaces a manual flush: the old key is simply never addressed."""
    cache = _FakeCache({"user_profile_prompt:user-1": b'{"name": "pre-shape"}'})
    with (
        _patch_cache(cache),
        patch(
            "src.server.database.user.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value={"user": {"name": "fresh"}, "preferences": {}},
        ),
    ):
        profile = await get_user_profile_for_prompt("user-1")
    assert profile["name"] == "fresh"
    assert cache.store["user_profile_prompt:user-1"] == b'{"name": "pre-shape"}'


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_fails", [False, True])
async def test_a_failed_profile_drop_is_retried_once_then_logged(retry_fails, caplog):
    cache = _FakeCache()
    cache.bump.side_effect = [ConnectionError(), TimeoutError() if retry_fails else 1]
    with _patch_cache(cache):
        await invalidate_user_profile_cache("user-1")

    first, retry = cache.bump.await_args_list
    assert first == retry
    errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == (1 if retry_fails else 0)
    assert all("Failed to invalidate profile" in message for message in errors)
