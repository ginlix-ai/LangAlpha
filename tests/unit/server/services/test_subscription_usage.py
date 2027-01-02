"""A ChatGPT plan's use, from the usage endpoint's answer to the route.

The payloads follow the shape codex-rs reads (``RateLimitStatusPayload``); the
weekly-only one is a live account's, with its numbers changed.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from src.server.app import oauth as oauth_app
from src.server.services import subscription_usage as usage
from src.server.services.codex_oauth import plan_name
from src.server.services.codex_usage import plan_reading
from src.server.services.oauth_health import OAuthReauthRequired, OAuthRefreshUnavailable
from src.server.services.oauth_protocol import TokenSet
from src.server.services.oauth_providers import SUBSCRIPTIONS

NOW = datetime(2026, 12, 31, 12, tzinfo=timezone.utc)
SOON, LATER = NOW + timedelta(hours=2), NOW + timedelta(days=5)


def _window(used, seconds, reset):
    return {"used_percent": used, "limit_window_seconds": seconds, "reset_after_seconds": 0, "reset_at": int(reset.timestamp())}


def _payload(primary=None, secondary=None, allowed=True):
    return {
        "plan_type": "plus",
        "rate_limit": {"allowed": allowed, "limit_reached": not allowed, "primary_window": primary, "secondary_window": secondary},
        "credits": {"has_credits": False, "unlimited": False, "balance": "0"},
    }


def test_both_windows_are_read_as_shares():
    reading = plan_reading(_payload(_window(42, 18_000, SOON), _window(7, 604_800, LATER)), NOW)
    assert (reading.five_hour.used, reading.five_hour.resets_at) == (0.42, SOON)
    assert (reading.seven_day.used, reading.seven_day.resets_at) == (0.07, LATER)
    assert reading.limits == []


def test_a_weekly_only_plan_reports_it_in_the_first_slot():
    reading = plan_reading(_payload(_window(23, 604_800, LATER)), NOW)
    assert reading.five_hour is None
    assert reading.seven_day.used == 0.23


@pytest.mark.parametrize("payload", [
    {},
    {"rate_limit": None},
    _payload(),
    _payload(_window(10, 86_400, SOON)),  # a length the meter has no name for
    _payload(_window(None, 18_000, SOON)),
    _payload(_window(100, 18_000, NOW), allowed=False),  # its reset has come
])
def test_what_cannot_be_read_is_left_out(payload):
    reading = plan_reading(payload, NOW)
    assert reading.five_hour is None and reading.seven_day is None and reading.limits == []


def test_a_full_window_is_a_limit_only_where_the_account_is_refused():
    full, half = _window(100, 18_000, SOON), _window(50, 604_800, LATER)
    [held] = plan_reading(_payload(full, half, allowed=False), NOW).limits
    assert (held.window, held.until, held.family) == ("five_hour", SOON, None)
    # Credits carry the account past it.
    assert plan_reading(_payload(full, half), NOW).limits == []


@pytest.mark.parametrize("code, name", [
    ("plus", "Plus"), ("PRO", "Pro"), ("prolite", "Pro"), ("promax", "Pro"),
    ("team", "Business"), ("self_serve_business_prolite", "Business"),
    ("enterprise_cbp_usage_based", "Enterprise"), ("edu_plus", "Edu"),
    ("k12_trial", None), ("", None), (None, None),
])
def test_plan_names(code, name):
    assert plan_name(code) == name


class _Cache:
    def __init__(self):
        self.kept = {}

    async def get(self, key):
        return self.kept.get(key)

    async def set(self, key, value, ttl=None):
        self.kept[key] = value


def _tokens(account="acct-1"):
    return TokenSet("access", "refresh", NOW + timedelta(hours=1), account_id=account)


@pytest.fixture
def world(monkeypatch):
    """A signed-in user, an empty cache, and the provider's answer."""
    monkeypatch.setattr(oauth_app.chatgpt_relay, "selected", AsyncMock(return_value=None))
    token = AsyncMock(return_value=_tokens())
    read = AsyncMock(return_value=plan_reading(_payload(_window(42, 18_000, SOON)), NOW))
    cache = _Cache()
    codex = replace(SUBSCRIPTIONS["codex-oauth"], read_usage=read)
    monkeypatch.setattr(usage, "valid_token", token)
    monkeypatch.setattr(usage, "get_cache_client", lambda: cache)
    monkeypatch.setattr(usage, "SUBSCRIPTIONS", {**SUBSCRIPTIONS, "codex-oauth": codex})
    return SimpleNamespace(token=token, read=read)


@pytest.mark.asyncio
async def test_one_answer_serves_every_reader_for_a_while(world):
    first = await usage.subscription_usage("u", "codex-oauth")
    assert await usage.subscription_usage("u", "codex-oauth") == first
    assert world.read.await_count == 1


@pytest.mark.asyncio
async def test_another_account_is_read_anew(world):
    assert (await usage.subscription_usage("u", "codex-oauth")).account_id == "acct-1"
    world.token.return_value = _tokens("acct-2")
    assert (await usage.subscription_usage("u", "codex-oauth")).account_id == "acct-2"
    assert world.read.await_count == 2


@pytest.mark.asyncio
async def test_a_failed_read_is_not_repeated_at_once(world):
    world.read.side_effect = TimeoutError()
    for _ in range(2):
        with pytest.raises(usage.UsageUnavailable):
            await usage.subscription_usage("u", "codex-oauth")
    assert world.read.await_count == 1


@pytest.mark.asyncio
async def test_a_failed_read_leaves_the_answer_another_reader_got(world):
    answer, got = world.read.return_value, []

    async def fail_after_another_reader(tokens):
        world.read.side_effect = None
        got.append(await usage.subscription_usage("u", "codex-oauth"))
        raise TimeoutError

    world.read.side_effect = fail_after_another_reader
    assert await usage.subscription_usage("u", "codex-oauth") == got[0]
    assert got[0].five_hour == answer.five_hour
    assert await usage.subscription_usage("u", "codex-oauth") == got[0]


@pytest.mark.asyncio
async def test_no_working_connection_has_no_use_to_read(world):
    world.token.return_value = None
    assert await usage.subscription_usage("u", "codex-oauth") is None
    world.token.side_effect = OAuthReauthRequired("codex-oauth", "invalid_grant")
    assert await usage.subscription_usage("u", "codex-oauth") is None
    assert await usage.subscription_usage("u", "grok-oauth") is None
    world.read.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_route_answers_a_failed_read_as_retryable(world):
    world.token.side_effect = OAuthRefreshUnavailable("codex-oauth", "refresh_failed")
    with pytest.raises(HTTPException) as raised:
        await oauth_app.oauth_usage("codex", "u")
    assert raised.value.status_code == 502
    assert raised.value.error["code"] == "usage_unavailable" and raised.value.error["retryable"]


@pytest.mark.asyncio
async def test_relay_usage_is_bound_to_computer_and_method(world, monkeypatch):
    from uuid import uuid4
    from src.server.services import chatgpt_relay

    current = chatgpt_relay.Selection(computer_id=uuid4(), account_id="f" * 64, method="codex")
    local = AsyncMock(return_value=world.read.return_value)
    monkeypatch.setattr(chatgpt_relay, "usage", local)
    chatgpt_relay.selected.return_value = current
    for _ in range(2):
        reading = await oauth_app.oauth_usage("codex", "u")
        assert reading.account_id == current.account_id and reading.five_hour.used == .42
    local.assert_awaited_once_with("u", current)
    chatgpt_relay.selected.return_value = current.model_copy(update={"computer_id": uuid4()})
    await oauth_app.oauth_usage("codex", "u")
    assert local.await_count == 2
    chatgpt_relay.selected.return_value = current.model_copy(update={"method": "official"})
    assert await oauth_app.oauth_usage("codex", "u") is None
    world.token.assert_not_awaited()
    world.read.assert_not_awaited()
