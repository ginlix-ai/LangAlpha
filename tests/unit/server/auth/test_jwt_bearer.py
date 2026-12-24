"""``_decode_token``: the first-party session check every route relies on."""

from __future__ import annotations

import base64
import json
from unittest.mock import AsyncMock, patch

import jwt
import pytest
from fastapi import HTTPException

from src.server.auth import jwt_bearer
from tests.unit.server.auth.tokens import (
    SESSION_KEY,
    SESSION_KID,
    USER_ID,
    StaticKeys,
    public_jwk,
    session_token,
)


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _guard_lines(caplog, guard: str) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[guard:{guard}]")]


@pytest.fixture(autouse=True)
def session_keys():
    keys = StaticKeys(public_jwk(SESSION_KEY, SESSION_KID))
    with patch.object(jwt_bearer, "_signing_keys", keys):
        yield keys


@pytest.mark.asyncio
async def test_a_session_names_its_user_and_expiry():
    exp = 2_000_000_000
    info = await jwt_bearer._decode_token(session_token(exp=exp))
    assert info == jwt_bearer.AuthInfo(
        user_id=USER_ID, auth_provider="email", expires_at=float(exp)
    )


@pytest.mark.asyncio
async def test_keys_that_cannot_be_fetched_are_an_outage(session_keys):
    session_keys.usable = False
    with pytest.raises(HTTPException) as exc:
        await jwt_bearer._decode_token(session_token())
    assert exc.value.status_code == 503
    assert exc.value.headers["Retry-After"] == str(int(jwt_bearer._SigningKeys.UNKNOWN_KID_COOLDOWN))


@pytest.mark.asyncio
async def test_the_signed_email_reaches_auth_info():
    info = await jwt_bearer._decode_token(
        session_token(email="me@example.com", user_metadata={"email_verified": True})
    )

    assert info.email == "me@example.com"
    assert info.auth_provider == "email"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "claims",
    [
        {"email": "me@example.com", "user_metadata": {"email_verified": False}},
        {"email": "me@example.com", "email_verified": False},
        {"email": ""},
        {"email": None, "phone": "+15550100"},
    ],
    ids=["metadata-unverified", "hook-unverified", "empty", "absent"],
)
async def test_an_email_the_token_marks_unconfirmed_or_lacks_is_none(claims):
    info = await jwt_bearer._decode_token(session_token(**claims))

    assert info.email is None


async def _refused(token: str) -> HTTPException:
    with pytest.raises(HTTPException) as exc:
        await jwt_bearer._decode_token(token)
    assert exc.value.status_code == 401
    return exc.value


@pytest.mark.asyncio
async def test_an_outside_apps_token_is_not_a_session(caplog):
    """The project's OAuth server signs an app's token with the session keys
    and audience; its client_id keeps it off every session route."""
    await _refused(session_token(client_id="third-party-app"))
    (line,) = _guard_lines(caplog, "auth.outside_app_token")
    assert "'third-party-app'" in line and USER_ID in line


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["exp", "sub"])
async def test_a_token_without_an_expiry_or_subject_is_refused(missing, caplog):
    await _refused(session_token(**{missing: None}))
    (line,) = _guard_lines(caplog, "auth.token_claims")
    assert repr(missing) in line


@pytest.mark.asyncio
async def test_an_expired_or_foreign_token_logs_no_guard_line(caplog):
    await _refused(session_token(exp=1_000_000_000))
    await _refused(session_token(aud="https://api.example.test"))
    assert not [r for r in caplog.records if r.getMessage().startswith("[guard:")]


@pytest.mark.asyncio
async def test_a_token_for_another_audience_is_refused():
    await _refused(session_token(aud="https://api.example.test"))


@pytest.mark.asyncio
@pytest.mark.parametrize("alg", ["HS256", "none"])
async def test_a_header_naming_another_algorithm_is_refused_before_any_key_lookup(alg, caplog):
    """Neither a shared-secret token nor an unsigned one is checked against
    the keys, so neither can spend a key refetch."""
    header = base64.urlsafe_b64encode(
        json.dumps({"alg": alg, "kid": SESSION_KID, "typ": "JWT"}).encode()
    ).rstrip(b"=")
    body = base64.urlsafe_b64encode(json.dumps({"sub": USER_ID}).encode()).rstrip(b"=")
    keys = AsyncMock()
    with patch.object(jwt_bearer, "_signing_keys", keys):
        await _refused(f"{header.decode()}.{body.decode()}.c2ln")
    keys.get.assert_not_awaited()
    (line,) = _guard_lines(caplog, "auth.token_algorithm")
    assert repr(alg) in line


@pytest.mark.asyncio
async def test_a_token_signed_by_another_key_under_the_sessions_kid_is_refused():
    from cryptography.hazmat.primitives.asymmetric import rsa

    other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    token = jwt.encode(
        {"sub": USER_ID, "aud": "authenticated", "exp": 2_000_000_000},
        other,
        algorithm="RS256",
        headers={"kid": SESSION_KID},
    )
    await _refused(token)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers",
    [
        {"X-Service-Token": "service-secret", "X-User-Id": USER_ID},
        {"Authorization": "Bearer la_pat_0123456789abcdef"},
        {"Authorization": "Bearer lac1.0123456789abcdef"},
    ],
    ids=["service-token", "personal-access-token", "computer-token"],
)
async def test_only_a_session_names_the_auth_sync_caller(headers):
    """The identity auth-sync acts on is never a service's, a personal access
    token's or a computer's: none of them may claim or create an account row."""
    from fastapi import Depends, FastAPI
    from httpx import ASGITransport, AsyncClient

    app = FastAPI()

    @app.get("/info")
    async def info(auth=Depends(jwt_bearer.get_current_auth_info)):
        return auth.user_id

    with (
        patch.object(jwt_bearer, "HOST_MODE", "platform"),
        patch("src.server.utils.api._SERVICE_TOKEN", "service-secret"),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            resp = await c.get("/info", headers=headers)

    assert resp.status_code == 401
