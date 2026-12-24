"""Where an MCP OAuth client registration is made and reused.

A stored registration (and its secret) is reused only by a connect to the
same server, against the same issuer and endpoints it was registered with;
and nothing is registered at the vendor for a connect that cannot park its
state.

Every network and database seam is faked: nothing here leaves the process.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.database.mcp_oauth import Unreadable
from src.server.services.mcp_oauth import connect
from src.server.services.mcp_oauth.connect import start_connect
from src.utils.egress_guard import EgressBlockedError
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services.mcp_oauth_fakes import (
    client_metadata,
    connection_summary,
)
from tests.unit.server.services.test_mcp_oauth_connect import (
    ISSUER,
    SERVER_NAME,
    SERVER_URL,
    USER_ID,
    _as_metadata,
    _client_info,
    _registration_response,
)

# The connect flow's seams, as this module's fixtures.
redis = connect_suite.redis
phase1 = connect_suite.phase1


@pytest.fixture(autouse=True)
def _fresh_refusal_log(monkeypatch):
    # Refusal lines are written once a minute per key; every test starts clean.
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _guard_lines(caplog, guard: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith(f"[guard:{guard}]")
    ]


# ---------------------------------------------------------------------------
# A stored registration is reused only where it was made
# ---------------------------------------------------------------------------


def _stored(*, server_url=SERVER_URL, as_metadata=None, secret="sec-1", **client):
    return SimpleNamespace(
        client_info=_client_info(**client).model_dump(mode="json", exclude_none=True),
        client_secret=secret,
        server_url=server_url,
        as_metadata=(
            as_metadata
            if as_metadata is not None
            else _as_metadata().model_dump(mode="json", exclude_none=True)
        ),
    )


async def _register(monkeypatch, existing, *, as_metadata=None):
    """Run ``_register_client`` against ``existing``, what the stored row
    reads as; a fresh DCR answers ``client-fresh``."""
    monkeypatch.setattr(connect, "get_refresh_bundle", AsyncMock(return_value=existing))
    monkeypatch.setattr(
        connect, "create_client_registration_request", lambda *a: object()
    )
    send = AsyncMock(return_value=_registration_response(201))
    monkeypatch.setattr(connect, "pinned_send", send)
    monkeypatch.setattr(
        connect,
        "handle_registration_response",
        AsyncMock(return_value=_client_info(client_id="client-fresh")),
    )
    result, _ = await connect._register_client(
        object(),
        user_id=USER_ID,
        server_name=SERVER_NAME,
        server_url=SERVER_URL,
        as_metadata=as_metadata or _as_metadata(),
        client_metadata=client_metadata(),
        auth_base_url=ISSUER,
    )
    return result, send


@pytest.mark.asyncio
class TestRegistrationBinding:
    async def test_a_registration_that_fits_is_reused(self, monkeypatch):
        result, send = await _register(monkeypatch, _stored())

        assert result.client_id == "client-abc123"
        assert result.client_secret == "sec-1"
        send.assert_not_awaited()

    async def test_a_registration_stored_under_an_earlier_key_is_replaced(
        self, monkeypatch, caplog
    ):
        """Its secret is lost with the key, so a reconnect registers again
        rather than failing on the read."""
        with caplog.at_level(logging.WARNING, logger=connect.logger.name):
            result, send = await _register(
                monkeypatch, Unreadable(connection_summary())
            )

        assert result.client_id == "client-fresh"
        send.assert_awaited_once()
        assert _guard_lines(caplog, "mcp_oauth.credentials_unreadable")

    async def test_a_registration_for_another_server_is_not_reused(self, monkeypatch):
        """Same row name, same issuer string, another server: its secret must
        not reach the token endpoint the new server's metadata names."""
        result, send = await _register(
            monkeypatch, _stored(server_url="https://other.example.test/mcp")
        )

        assert result.client_id == "client-fresh"
        send.assert_awaited_once()

    @pytest.mark.parametrize(
        "field", ["registration_endpoint", "authorization_endpoint", "token_endpoint"]
    )
    async def test_a_registration_made_against_other_endpoints_is_not_reused(
        self, monkeypatch, field, caplog
    ):
        """An issuer is a name the metadata document picks; the endpoints are
        where the client was registered and where its secret goes."""
        current = _as_metadata(**{field: "https://evil.example.test/x"})

        with caplog.at_level(logging.WARNING, logger=connect.logger.name):
            result, send = await _register(monkeypatch, _stored(), as_metadata=current)

        assert result.client_id == "client-fresh"
        send.assert_awaited_once()
        [line] = _guard_lines(caplog, "mcp_oauth.registration_not_reused")
        assert SERVER_NAME in line and field in line

    async def test_a_registration_outlives_the_server_closing_registration(
        self, monkeypatch
    ):
        """A server that stops advertising a registration endpoint cannot be
        registered with again; the client it issued is still spent only at the
        endpoints it was registered with."""
        current = _as_metadata().model_copy(update={"registration_endpoint": None})

        result, send = await _register(monkeypatch, _stored(), as_metadata=current)

        assert result.client_id == "client-abc123"
        assert result.client_secret == "sec-1"
        send.assert_not_awaited()

    async def test_a_server_closing_registration_still_binds_the_token_endpoint(
        self, monkeypatch
    ):
        current = _as_metadata(token_endpoint="https://evil.example.test/x").model_copy(
            update={"registration_endpoint": None}
        )

        with pytest.raises(connect.McpOAuthError, match="Dynamic Client Registration"):
            await _register(monkeypatch, _stored(), as_metadata=current)

    async def test_a_row_that_records_only_the_issuer_registers_anew(self, monkeypatch):
        """What cannot be compared is not reused."""
        result, _ = await _register(
            monkeypatch, _stored(as_metadata={"issuer": ISSUER})
        )

        assert result.client_id == "client-fresh"

    async def test_a_confidential_registration_without_its_secret_registers_anew(
        self, monkeypatch
    ):
        """A disconnect drops the secret; the client is no use without it."""
        result, _ = await _register(
            monkeypatch,
            _stored(secret=None, token_endpoint_auth_method="client_secret_basic"),
        )

        assert result.client_id == "client-fresh"

    async def test_a_public_registration_needs_no_secret_to_be_reused(
        self, monkeypatch
    ):
        result, send = await _register(monkeypatch, _stored(secret=None))

        assert result.client_id == "client-abc123"
        send.assert_not_awaited()


# ---------------------------------------------------------------------------
# Nothing is registered at the vendor for a connect that cannot finish
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestNoRegistrationForAConnectThatCannotPark:
    @pytest.fixture
    def registered(self, monkeypatch, phase1) -> AsyncMock:
        register = AsyncMock(return_value=connect._Registration(_client_info()))
        monkeypatch.setattr(connect, "_register_client", register)
        return register

    async def test_no_at_rest_key_refuses_before_registering(
        self, monkeypatch, redis, phase1, registered, caplog
    ):
        """The state record and the connection are both sealed with it, so a
        deployment without one would register a client on every attempt and
        keep none of them."""
        monkeypatch.setattr(connect, "encryption_configured", lambda: False)

        with (
            caplog.at_level(logging.WARNING, logger=connect.logger.name),
            pytest.raises(connect.McpOAuthError, match="encryption key"),
        ):
            await start_connect(USER_ID, SERVER_NAME)

        registered.assert_not_awaited()
        assert redis.states() == {}
        [line] = _guard_lines(caplog, "mcp_oauth.encryption_key")
        assert "BYOK_ENCRYPTION_KEY" in line

    async def test_a_refused_authorization_endpoint_refuses_before_registering(
        self, redis, phase1, registered, caplog
    ):
        phase1.pin_error = EgressBlockedError("private address")

        with (
            caplog.at_level(logging.WARNING, logger=connect.logger.name),
            pytest.raises(connect.McpOAuthError, match="authorization endpoint"),
        ):
            await start_connect(USER_ID, SERVER_NAME)

        registered.assert_not_awaited()
        [line] = _guard_lines(caplog, "mcp_oauth.authorize_endpoint")
        assert SERVER_NAME in line
