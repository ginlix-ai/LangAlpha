"""The callback's ``iss`` (RFC 9207) is held to the flow's own issuer, and
the code is spent at the token endpoint the connect parked.

Every network and database seam is faked: nothing here leaves the process.
"""

from __future__ import annotations

import pytest

from src.server.services.mcp_oauth.connect import start_connect
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services.test_mcp_oauth_connect import (
    ISSUER,
    SERVER_NAME,
    USER_ID,
    _as_metadata,
    _callback,
)

# The connect flow's seams, as this module's fixtures.
redis = connect_suite.redis
phase1 = connect_suite.phase1
phase2 = connect_suite.phase2


@pytest.mark.asyncio
class TestAuthorizationResponseIssuer:
    async def test_an_advertised_iss_must_be_present(self, redis, phase1, phase2):
        """RFC 9207 §2.4: a server that says it sends ``iss`` and did not is a
        response from somewhere else."""
        phase1.as_metadata = _as_metadata(
            authorization_response_iss_parameter_supported=True
        )
        started = await start_connect(USER_ID, SERVER_NAME)

        redirect = await _callback(started, code="auth-code-1")

        assert "mcp_error=issuer_mismatch" in redirect
        assert phase2.requests == []

    @pytest.mark.parametrize("iss", [f"{ISSUER}/", ISSUER.upper(), "https://evil.test"])
    async def test_a_present_iss_is_compared_exactly(self, redis, phase1, phase2, iss):
        """Simple string comparison (RFC 9207 §2.4): no normalization, even
        from a server that never advertised sending it."""
        started = await start_connect(USER_ID, SERVER_NAME)

        redirect = await _callback(started, code="auth-code-1", iss=iss)

        assert "mcp_error=issuer_mismatch" in redirect
        assert phase2.requests == []

    async def test_the_token_endpoint_comes_from_the_flow_not_the_callback(
        self, redis, phase1, phase2
    ):
        """Nothing the callback carries picks where the code is spent."""
        phase1.as_metadata = _as_metadata(token_endpoint=f"{ISSUER}/oauth/token")
        started = await start_connect(USER_ID, SERVER_NAME)

        await _callback(started, code="auth-code-1", iss=ISSUER)

        [exchange] = phase2.requests
        assert exchange["url"] == f"{ISSUER}/oauth/token"
