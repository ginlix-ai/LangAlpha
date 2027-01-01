"""The setup-token sign-in: a random state, never the verifier, and a grant
asked for and checked the way ``claude setup-token`` asks."""

import base64
import hashlib
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from src.server.services.claude_code import setup_token


def _params(url: str) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}


def test_a_sign_in_shows_a_random_state_and_keeps_the_verifier_back():
    url, verifier, state = setup_token.authorize()
    params = _params(url)
    assert url.startswith("https://claude.com/cai/oauth/authorize?")
    assert params["state"] == state and state != verifier and verifier not in url
    assert params["scope"] == "user:inference"
    assert params["code_challenge"] == base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    assert list(params) == [
        "code", "client_id", "response_type", "redirect_uri", "scope", "code_challenge", "code_challenge_method", "state",
    ]


GRANT = {
    "access_token": "sk-ant-oat01-minted",
    "refresh_token": "rt-dropped",
    "refresh_token_expires_in": 99,
    "expires_in": 31_536_000,
    "scope": "user:inference",
    "token_uuid": "tok-uuid",
    "account": {"email_address": "user@example.com", "uuid": "acct"},
}


@pytest.mark.asyncio
async def test_a_setup_token_is_asked_for_a_year_with_no_scope_and_its_refresh_token_dropped():
    request = AsyncMock(return_value=GRANT)
    with patch.object(setup_token, "_token_request", request):
        minted = await setup_token.mint("code", "state", "verifier", target=None)
    body = request.await_args.args[0]
    assert body["expires_in"] == 31_536_000 and "scope" not in body
    assert (body["code"], body["state"], body["code_verifier"]) == ("code", "state", "verifier")
    assert (minted.access_token, minted.token_uuid, minted.email) == ("sk-ant-oat01-minted", "tok-uuid", "user@example.com")
    assert abs(minted.expires_at - (datetime.now(timezone.utc) + timedelta(days=365))) < timedelta(minutes=1)
    assert "rt-dropped" not in repr(minted) and "sk-ant" not in repr(minted)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [
    {"scope": "user:inference user:profile"}, {"expires_in": 3600}, {"expires_in": None},
    {"access_token": None}, {"access_token": ""}, {"account": "user@example.com"},
])
async def test_a_grant_that_is_not_a_setup_token_is_refused(change):
    with patch.object(setup_token, "_token_request", AsyncMock(return_value={**GRANT, **change})):
        with pytest.raises(setup_token.UnexpectedGrant):
            await setup_token.mint("code", "state", "verifier", target=None)

def test_retry_after_accepts_http_dates_and_waits_without_a_usable_header():
    later = format_datetime(datetime.now(timezone.utc) + timedelta(minutes=3), usegmt=True)
    assert 179 <= setup_token._retry_seconds(later) <= 180
    for header in (None, "not a date", "-1", "0", "9" * 100):
        assert setup_token._retry_seconds(header) == 60


@pytest.mark.asyncio
async def test_a_cache_outage_preserves_the_providers_delay_and_blocks_new_attempts():
    from unittest.mock import MagicMock

    from redis.exceptions import ConnectionError as RedisConnectionError

    from src.server.services.oauth_signin import OAuthRefusal

    cache = MagicMock()
    cache.set = AsyncMock(return_value=False)
    cache.client.pttl = AsyncMock(side_effect=RedisConnectionError())
    with patch.object(setup_token, "require_cache", return_value=cache):
        pending = setup_token.PendingSignIn("flow")
        refusal = await pending.rate_limited(httpx.Response(429, headers={"Retry-After": "125"}))
        assert refusal.status_code == 429 and refusal.headers["Retry-After"] == "125"
        with pytest.raises(OAuthRefusal) as unavailable:
            await pending.start()
        assert unavailable.value.error["code"] == "redis_unavailable"
        cache.client.set.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(("failure", "expected"), [
    (httpx.ConnectError, httpx.ConnectError),
    (httpx.ConnectTimeout, httpx.ConnectTimeout),
    (httpx.ReadTimeout, setup_token.ExchangeIncomplete),
    (httpx.RemoteProtocolError, setup_token.ExchangeIncomplete),
])
async def test_local_sign_in_distinguishes_connection_failure_from_a_lost_reply(failure, expected):
    with (
        patch.object(setup_token, "local_execution", return_value=True),
        patch.object(httpx.AsyncClient, "post", side_effect=failure("failed")) as post,
        pytest.raises(expected),
    ):
        await setup_token.mint("code", "state", "verifier", target=None)
    post.assert_awaited_once()
