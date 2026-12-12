"""A connector family's sign-in service signs in only that family's members.

A server at any other address that names a family's authorization, token or
registration endpoint is refused: at the start of its sign-in, at the
callback before the code is spent, and at every refresh of a connection a
build that knew fewer families stored.

The family registry is faked: one family, ``brokerage``, with one member at
``api.acmebroker.test``. Nothing leaves the process.
"""

from __future__ import annotations

from types import MappingProxyType
from unittest.mock import AsyncMock
from urllib.parse import urlsplit

import pytest

from src.server.services import connector_families
from src.server.services.connector_families import Preset, _Registry
from src.server.services.mcp_oauth import connect, sign_in_owner
from src.server.services.mcp_oauth.connect import McpOAuthError, start_connect
from src.server.services.mcp_oauth.lifecycle import (
    TokenUnavailable,
    ensure_fresh_access_token,
)
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services import test_mcp_oauth_lifecycle as lifecycle_suite
from tests.unit.server.services.test_mcp_oauth_connect import (
    DEFAULT_RETURN_TO,
    SERVER_NAME,
    SERVER_NAME_Q,
    SERVER_URL,
    USER_ID,
    _as_metadata,
    _callback,
)

redis = connect_suite.redis
phase1 = connect_suite.phase1
phase2 = connect_suite.phase2
store = lifecycle_suite.store
db = lifecycle_suite.db
token_endpoint = lifecycle_suite.token_endpoint

CONNECTION_ID = lifecycle_suite.CONNECTION_ID
MEMBER_URL = "https://api.acmebroker.test/mcp"
REFUSAL = (
    "This server asks to sign in at Acme Broker's sign-in service, and only "
    "Acme Broker's own connector may."
)


class _Family:
    """A family that claims its members' exact hosts, as the brokerages do."""

    name = "brokerage"
    policy_rule = ""
    approvals = None

    def __init__(self, presets: dict[str, Preset]) -> None:
        self._presets = presets

    def member_for_url(self, url: str | None) -> str | None:
        host = urlsplit(url or "").hostname
        for name, preset in self._presets.items():
            if host and urlsplit(preset.url).hostname == host:
                return name
        return None

    def presets(self):
        return self._presets

    def groups(self):
        return ()

    def curation(self, member):
        return None


def _registry(*, running: bool = True) -> _Registry:
    family = _Family(
        {
            "acme": Preset(
                name="acme", label="Acme Broker", url=MEMBER_URL, description=""
            )
        }
    )
    return _Registry(
        running=(family,) if running else (),
        absent=() if running else (("brokers", family),),
        presets=MappingProxyType({}),
        families=MappingProxyType({"acme": family}),
    )


@pytest.fixture
def families(monkeypatch):
    monkeypatch.setattr(connector_families, "registry", _registry)


def _endpoints(**overrides) -> dict[str, str]:
    endpoints = {
        "authorization_endpoint": "https://auth.vendor.test/authorize",
        "token_endpoint": "https://token.vendor.test/token",
        "registration_endpoint": "https://auth.vendor.test/register",
    }
    endpoints.update(overrides)
    return endpoints


class TestWhoseSignInServiceItIs:
    @pytest.mark.parametrize(
        "field", ["authorization_endpoint", "token_endpoint", "registration_endpoint"]
    )
    @pytest.mark.parametrize(
        "endpoint",
        [
            "https://api.acmebroker.test/oauth",
            # Another host of the member's registrable domain.
            "https://login.acmebroker.test/oauth",
            # Spelled another way, the same host.
            "https://LOGIN.AcmeBroker.test./oauth",
        ],
    )
    def test_a_family_endpoint_is_refused_to_another_server(
        self, families, field, endpoint
    ):
        refusal = sign_in_owner.foreign_sign_in_for(
            SERVER_URL, _endpoints(**{field: endpoint})
        )

        assert refusal == REFUSAL

    def test_a_family_whose_pack_does_not_run_is_refused_to_every_server(
        self, monkeypatch
    ):
        monkeypatch.setattr(
            connector_families, "registry", lambda: _registry(running=False)
        )

        refusal = sign_in_owner.foreign_sign_in_for(
            MEMBER_URL,
            _endpoints(token_endpoint="https://login.acmebroker.test/token"),
        )

        assert refusal == REFUSAL

    def test_the_familys_own_member_signs_in_there(self, families):
        endpoints = _endpoints(
            authorization_endpoint="https://login.acmebroker.test/authorize",
            token_endpoint="https://api.acmebroker.test/token",
        )

        assert sign_in_owner.foreign_sign_in_for(MEMBER_URL, endpoints) is None
        # Any path on the member's host is the member.
        assert (
            sign_in_owner.foreign_sign_in_for(
                "https://api.acmebroker.test/users-own/mcp", endpoints
            )
            is None
        )

    def test_endpoints_split_across_other_hosts_are_not_refused(self, families):
        """An authorization server may put its endpoints on hosts of its own."""
        assert sign_in_owner.foreign_sign_in_for(SERVER_URL, _endpoints()) is None

    def test_a_lookalike_domain_is_not_the_familys(self, families):
        endpoints = _endpoints(token_endpoint="https://acmebroker.test.evil.test/token")

        assert sign_in_owner.foreign_sign_in_for(SERVER_URL, endpoints) is None


@pytest.mark.asyncio
class TestTheSignInIsRefused:
    async def test_at_its_start_before_anything_is_registered(
        self, redis, phase1, families, monkeypatch
    ):
        phase1.as_metadata = _as_metadata(
            authorization_endpoint="https://login.acmebroker.test/authorize",
            token_endpoint="https://login.acmebroker.test/token",
        )
        register = AsyncMock()
        monkeypatch.setattr(connect, "_register_client", register)

        with pytest.raises(McpOAuthError) as excinfo:
            await start_connect(USER_ID, SERVER_NAME)

        assert str(excinfo.value) == REFUSAL
        register.assert_not_awaited()
        assert redis.states() == {}

    async def test_at_the_callback_before_the_code_is_spent(
        self, redis, phase1, phase2, monkeypatch
    ):
        """A record parked while the family was not known is asked again."""
        phase1.as_metadata = _as_metadata(
            token_endpoint="https://login.acmebroker.test/token"
        )
        started = await start_connect(USER_ID, SERVER_NAME)
        monkeypatch.setattr(connector_families, "registry", _registry)

        redirect = await _callback(started, code="auth-code-1")

        assert redirect.startswith(
            f"{DEFAULT_RETURN_TO}?mcp_error=blocked_endpoint&server={SERVER_NAME_Q}"
        )
        assert phase2.requests == []
        assert phase2.upserts == []


@pytest.mark.asyncio
class TestAStoredConnectionIsNotRefreshed:
    async def test_a_family_token_endpoint_on_another_servers_row(
        self, store, db, token_endpoint, families
    ):
        store.row = lifecycle_suite._row(
            expires_in=120,
            as_metadata={
                "issuer": "https://login.acmebroker.test",
                "token_endpoint": "https://login.acmebroker.test/token",
            },
        )

        with pytest.raises(TokenUnavailable) as excinfo:
            await ensure_fresh_access_token(CONNECTION_ID)

        assert excinfo.value.reason == "needs_reauth"
        assert str(excinfo.value) == REFUSAL
        assert store.marks == ["needs_reauth"]
        assert token_endpoint.calls == []

    async def test_the_familys_own_member_still_refreshes(
        self, store, db, token_endpoint, families
    ):
        store.row = lifecycle_suite._row(
            expires_in=120,
            server_url=MEMBER_URL,
            as_metadata={
                "issuer": "https://login.acmebroker.test",
                "token_endpoint": "https://login.acmebroker.test/token",
            },
        )

        token = await ensure_fresh_access_token(CONNECTION_ID)

        assert token.access_token == "access-new"
        assert len(token_endpoint.calls) == 1
