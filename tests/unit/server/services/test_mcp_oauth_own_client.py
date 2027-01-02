"""Signing in with an OAuth client the user registered at the vendor.

Google's and Snowflake's MCP servers take only such a client: a start without
one says what is needed, one with it goes through the ordinary flow, and a
reconnect uses the stored client without asking again.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from src.server.app.errors import SECRET_BODY
from src.server.app.mcp_oauth import router
from src.server.database.mcp_oauth import ConnectionStatus, Unreadable
from src.server.services import mcp_probe
from src.server.services.mcp_oauth import connect
from src.server.services.mcp_oauth.own_client import (
    OwnClient,
    client_info_for,
    guide_for,
    lists_before_sign_in,
)
from src.server.services.mcp_oauth.redirects import callback_uri
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services.mcp_oauth_fakes import client_metadata
from tests.unit.server.services.test_mcp_oauth_connect import (
    ISSUER,
    SERVER_NAME,
    SERVER_URL,
    USER_ID,
    _as_metadata,
    _callback,
    _query,
)

redis = connect_suite.redis
phase1 = connect_suite.phase1
phase2 = connect_suite.phase2

_real_register = connect._register_client
OWN = OwnClient(
    client_id="mine",
    client_secret="sec-mine",
    scope="notes.read",
    token_endpoint=str(_as_metadata().token_endpoint),
)


def _no_registration(**overrides):
    return _as_metadata(**overrides).model_copy(update={"registration_endpoint": None})


@pytest.fixture
def closed(monkeypatch, phase1):
    """The connect flow against a server that registers nobody."""
    phase1.as_metadata = _no_registration()
    monkeypatch.setattr(connect, "_register_client", _real_register)
    monkeypatch.setattr(connect, "get_refresh_bundle", AsyncMock(return_value=None))
    return phase1


@pytest.mark.asyncio
async def test_a_start_without_a_client_says_what_to_register(redis, closed):
    with pytest.raises(connect.OwnClientNeeded) as e:
        await connect.start_connect(USER_ID, SERVER_NAME)

    assert e.value.detail["code"] == "mcp_oauth_client_required"
    assert e.value.detail["redirect_uri"] == callback_uri()
    assert e.value.detail["token_endpoint"] == OWN.token_endpoint


@pytest.mark.asyncio
async def test_the_users_client_signs_in_and_is_stored(redis, closed, phase2):
    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)
    sent = _query(started.authorize_url)
    assert sent["client_id"] == "mine"
    assert sent["scope"].split()[0] == "notes.read"
    assert "sec-mine" not in started.authorize_url

    assert "mcp_connected" in await _callback(started, code="c", iss=ISSUER)
    stored = phase2.upserts[0]
    assert stored["client_secret"] == "sec-mine"
    assert stored["client_info"]["user_provided"] is True
    assert "sec-mine" not in str(stored["client_info"])


def _row(status, minute=0):
    return SimpleNamespace(
        connection_id="connection-1",
        status=status,
        updated_at=datetime(2026, 1, 1, 0, minute, tzinfo=timezone.utc),
    )


@pytest.fixture
def row(monkeypatch, phase2):
    """The connection row a start and its callback read, as ``row.now``."""
    env = SimpleNamespace(now=_row(ConnectionStatus.CONNECTED))
    monkeypatch.setattr(connect, "get_connection", AsyncMock(side_effect=lambda *a: env.now))
    monkeypatch.setattr(
        connect, "settled_bundle", AsyncMock(side_effect=lambda *a, **k: env.now)
    )
    monkeypatch.setattr(connect, "revoke_replaced", AsyncMock())
    return env


@pytest.mark.parametrize("when", ["before the exchange", "during it"])
@pytest.mark.parametrize("was", [ConnectionStatus.CONNECTED, ConnectionStatus.REVOKED])
@pytest.mark.asyncio
async def test_a_sign_in_never_undoes_a_later_disconnect(
    redis, closed, phase2, row, was, when
):
    """It would put back the secret the user gave up."""
    row.now = _row(was)
    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)

    async def disconnect(_request=None):
        row.now = _row(ConnectionStatus.REVOKED, minute=1)

    if when == "during it":
        phase2.on_request = disconnect
    else:
        await disconnect()

    assert "mcp_error=invalid_state" in await _callback(started, code="c", iss=ISSUER)
    assert len(phase2.requests) == (when == "during it")
    assert phase2.upserts == []


@pytest.mark.asyncio
async def test_a_start_overtaken_by_a_disconnect_parks_nothing(
    monkeypatch, redis, closed, row
):
    """Parked, it would retire the connect the user has started since."""

    async def register(client, **kwargs):
        row.now = _row(ConnectionStatus.REVOKED)
        return await _real_register(client, **kwargs)

    monkeypatch.setattr(connect, "_register_client", register)

    with pytest.raises(connect.McpOAuthError, match="disconnected"):
        await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)
    assert redis.store == {}


@pytest.mark.asyncio
async def test_a_missing_key_is_said_before_the_row_is_read(monkeypatch, redis, closed):
    monkeypatch.setattr(connect, "encryption_configured", lambda: False)
    monkeypatch.setattr(connect, "get_connection", AsyncMock(side_effect=RuntimeError))

    with pytest.raises(connect.McpOAuthError, match="BYOK_ENCRYPTION_KEY"):
        await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)


@pytest.mark.asyncio
async def test_a_sign_in_started_after_the_disconnect_lands(redis, closed, phase2, row):
    row.now = _row(ConnectionStatus.REVOKED)
    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)

    assert "mcp_connected" in await _callback(started, code="c", iss=ISSUER)
    assert len(phase2.upserts) == 1


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        ({"error": "invalid_client"}, "own_client_refused"),
        ({"error": "invalid_grant"}, "token_exchange_failed"),
        (["odd"], "token_exchange_failed"),
    ],
)
@pytest.mark.asyncio
async def test_only_a_refused_client_is_blamed(redis, closed, phase2, body, reason):
    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)
    phase2.status_code, phase2.payload = 400, body

    assert f"mcp_error={reason}" in await _callback(started, code="c", iss=ISSUER)


@pytest.mark.asyncio
async def test_a_secret_goes_only_where_the_form_said(redis, closed):
    """The metadata is read again on the second start, and a server may answer
    it differently."""
    closed.as_metadata = _no_registration(token_endpoint=f"{ISSUER}/elsewhere")

    with pytest.raises(connect.OwnClientNeeded) as e:
        await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)

    assert e.value.detail["token_endpoint"] == f"{ISSUER}/elsewhere"


SHELL = "http://127.0.0.1:{}/mcp/callback"


async def _reconnect(monkeypatch, *, entered_for=None, now=None, at=None, **stored):
    info = client_info_for(OWN, _no_registration(), entered_for or callback_uri())
    existing = SimpleNamespace(
        client_info=info.model_dump(
            mode="json", exclude_none=True, exclude={"client_secret"}
        ),
        client_secret="sec-mine",
        server_url=SERVER_URL,
        as_metadata=_no_registration().model_dump(mode="json", exclude_none=True),
    )
    vars(existing).update(stored)
    monkeypatch.setattr(connect, "get_refresh_bundle", AsyncMock(return_value=existing))
    metadata = client_metadata()
    if at:
        metadata = metadata.model_copy(update={"redirect_uris": [at]})
    return await connect._register_client(
        object(),
        user_id=USER_ID,
        server_name=SERVER_NAME,
        server_url=SERVER_URL,
        as_metadata=now or _no_registration(),
        client_metadata=metadata,
        auth_base_url=ISSUER,
    )


@pytest.mark.parametrize(
    "later",
    [
        {},
        {"now": _as_metadata()},
        {"now": _no_registration(client_id_metadata_document_supported=True)},
        {"entered_for": SHELL.format(50001), "at": SHELL.format(50002)},
    ],
    ids=["unchanged", "registers now", "reads documents now", "another shell port"],
)
@pytest.mark.asyncio
async def test_a_reconnect_keeps_the_users_client_and_scope(monkeypatch, later):
    monkeypatch.setattr(
        connect, "_client_metadata_url", lambda: "https://app.example.test/client.json"
    )

    info, scope = await _reconnect(monkeypatch, **later)

    assert (info.client_id, info.client_secret) == ("mine", "sec-mine")
    assert scope == "notes.read offline_access"


@pytest.mark.parametrize(
    "later",
    [
        {"client_secret": None},
        {"server_url": "https://other.example.test/mcp"},
        {"now": _no_registration(token_endpoint=f"{ISSUER}/elsewhere")},
        {"entered_for": SHELL.format(50001)},
        {"entered_for": SHELL.format(50001), "now": _as_metadata()},
        {"server_url": "https://mcp.demo.test:443/mcp", "now": _as_metadata()},
    ],
    ids=[
        "secret gone",
        "other server",
        "other token endpoint",
        "other callback",
        "other callback, registers now",
        "same server respelled, registers now",
    ],
)
@pytest.mark.asyncio
async def test_one_that_no_longer_fits_is_asked_for_again(monkeypatch, later):
    with pytest.raises(connect.OwnClientNeeded):
        await _reconnect(monkeypatch, **later)


@pytest.mark.asyncio
async def test_one_that_no_longer_decrypts_is_asked_for_again(monkeypatch):
    """Not replaced by a client this app registers, though the server would."""
    info = client_info_for(OWN, _as_metadata(), callback_uri()).model_dump(mode="json")
    lost = Unreadable(SimpleNamespace(client_info=info, server_url=SERVER_URL))
    monkeypatch.setattr(connect, "get_refresh_bundle", AsyncMock(return_value=lost))

    with pytest.raises(connect.OwnClientNeeded):
        await connect._register_client(
            object(),
            user_id=USER_ID,
            server_name=SERVER_NAME,
            server_url=SERVER_URL,
            as_metadata=_as_metadata(),
            client_metadata=client_metadata(),
            auth_base_url=ISSUER,
        )


@pytest.mark.asyncio
async def test_google_is_asked_for_a_refresh_token(redis, closed):
    closed.as_metadata = _no_registration(issuer="https://accounts.google.com")

    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)

    sent = _query(started.authorize_url)
    assert (sent["access_type"], sent["prompt"]) == ("offline", "consent")


@pytest.mark.asyncio
async def test_a_typed_scope_keeps_the_one_that_renews(redis, closed):
    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=OWN)

    assert _query(started.authorize_url)["scope"] == "notes.read offline_access"


@pytest.mark.parametrize(
    ("typed", "advertised", "asked"),
    [
        (None, "session:role:all", "session:role:all refresh_token"),
        ("session:role:A", "session:role:all", "session:role:A refresh_token"),
        (None, "session:role:A session:role:B", "refresh_token"),
        (None, None, "refresh_token"),
    ],
)
@pytest.mark.asyncio
async def test_snowflake_is_asked_for_one_role_and_a_refresh_token(
    redis, closed, typed, advertised, asked
):
    token_endpoint = "https://acme.snowflakecomputing.com/oauth/token-request"
    closed.as_metadata = _no_registration(
        token_endpoint=token_endpoint,
        scopes_supported=advertised.split() if advertised else None,
    )
    closed.www_scope = advertised
    own = OWN.model_copy(update={"scope": typed, "token_endpoint": token_endpoint})

    started = await connect.start_connect(USER_ID, SERVER_NAME, own_client=own)

    assert _query(started.authorize_url)["scope"] == asked


def test_a_refused_start_never_quotes_the_secret():
    starts = [r for r in router.routes if "/oauth/start" in r.path and "org" not in r.path]
    assert len(starts) == 3
    assert all(r.openapi_extra == SECRET_BODY for r in starts)


@pytest.mark.parametrize(
    ("secret", "offered", "method"),
    [
        (None, ["client_secret_post"], "none"),
        ("s", None, "client_secret_basic"),
        ("s", ["client_secret_post", "client_secret_basic"], "client_secret_basic"),
        ("s", ["client_secret_post"], "client_secret_post"),
    ],
)
def test_the_token_endpoint_method(secret, offered, method):
    meta = _no_registration(token_endpoint_auth_methods_supported=offered)
    own = OwnClient(client_id="mine", client_secret=secret)
    assert client_info_for(own, meta, callback_uri()).token_endpoint_auth_method == method


def test_a_bad_client_is_refused_without_quoting_it():
    with pytest.raises(ValidationError) as e:
        OwnClient(client_id="mine", client_secret="top\nsecret")
    assert "secret" not in str(e.value).replace("client_secret", "")
    assert OwnClient(client_id=" mine ", client_secret=" ").client_secret is None


def test_hosts_are_matched_whole():
    assert guide_for("https://acme.snowflakecomputing.com/api").vendor == "Snowflake"
    assert "drive.readonly" in guide_for("https://drivemcp.googleapis.com/mcp/v1").scope
    assert guide_for("https://evilgoogleapis.com/mcp") is None
    assert not lists_before_sign_in("https://googleapis.com.evil.test/mcp")


@pytest.mark.parametrize(
    ("url", "credential", "auth"),
    [
        ("https://bigquery.googleapis.com/mcp", False, "oauth"),
        ("https://bigquery.googleapis.com/mcp", True, "credential"),
        ("https://mapstools.googleapis.com/mcp?key=k", False, "none"),
        ("https://bigquery.googleapis.com/mcp?quotaUser=customer-id-1234567", False, "oauth"),
        ("https://open.example.test/mcp", False, "none"),
    ],
)
@pytest.mark.asyncio
async def test_an_open_listing_at_google_still_asks_for_a_sign_in(
    monkeypatch, url, credential, auth
):
    monkeypatch.setattr(mcp_probe, "oauth_http_client", connect_suite._fake_http_client)
    monkeypatch.setattr(
        mcp_probe,
        "pinned_request",
        AsyncMock(
            return_value=SimpleNamespace(status_code=200, headers={}, content=b"{}")
        ),
    )
    monkeypatch.setattr(mcp_probe, "_oauth_metadata_behind", AsyncMock(return_value=True))

    terminal, read = await mcp_probe._preflight(url, {}, credential, ())

    assert read == auth
    assert (terminal is not None) == (auth == "oauth")
