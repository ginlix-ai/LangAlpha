"""A refresh names the RFC 8707 resource its connect named.

Both ends derive it by the MCP SDK's own rule, from the server URL and its
protected-resource metadata.

Every network and database seam is faked: nothing here leaves the process.
"""

from __future__ import annotations

import pytest
from mcp.shared.auth import ProtectedResourceMetadata

from src.server.services.mcp_oauth import lifecycle
from src.server.services.mcp_oauth.connect import start_connect
from src.server.services.mcp_oauth.resource import resource_indicator
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services.mcp_oauth_fakes import (
    CONNECTION_ID,
    client_metadata,
    refresh_bundle,
)
from tests.unit.server.services.test_mcp_oauth_connect import (
    ISSUER,
    SERVER_NAME,
    SERVER_URL,
    USER_ID,
    _callback,
    _query,
)

# The connect flow's seams, as this module's fixtures.
redis = connect_suite.redis
phase1 = connect_suite.phase1
phase2 = connect_suite.phase2


@pytest.mark.parametrize(
    ("prm", "expected"),
    [
        # No metadata: the server itself, canonical.
        (None, SERVER_URL),
        # A parent of the server: the metadata's.
        ({"resource": "https://mcp.demo.test/"}, "https://mcp.demo.test/"),
        # Not a parent: the server, not what the metadata says.
        ({"resource": "https://elsewhere.test/mcp"}, SERVER_URL),
    ],
    ids=["no metadata", "a parent resource", "an unrelated resource"],
)
@pytest.mark.asyncio
async def test_connect_and_refresh_name_the_same_resource(
    redis, phase1, phase2, monkeypatch, prm, expected
):
    phase1.prm = (
        ProtectedResourceMetadata.model_validate(
            {**prm, "authorization_servers": [ISSUER]}
        )
        if prm
        else None
    )
    started = await start_connect(USER_ID, SERVER_NAME)
    connect_resource = _query(started.authorize_url)["resource"]
    await _callback(started, code="auth-code-1")
    [exchange] = phase2.requests
    [upsert] = phase2.upserts

    # The refresh, from what the callback stored.
    sent: list = []

    async def _exchange(endpoint, grant, **kwargs):
        sent.append(grant)
        raise lifecycle.TokenExchangeError(lifecycle.TokenFailure.RETRYABLE)

    monkeypatch.setattr(lifecycle, "exchange_token", _exchange)
    row = refresh_bundle(
        server_url=upsert["server_url"],
        resource_metadata=upsert["resource_metadata"],
        as_metadata=upsert["as_metadata"],
    )
    await lifecycle._do_refresh(CONNECTION_ID, row)

    assert connect_resource == expected
    assert exchange["data"]["resource"] == expected
    assert sent[0]["resource"] == expected


def test_the_resource_rule_is_the_sdks():
    """The one rule both ends share is the SDK's own."""
    from mcp.client.auth.oauth2 import OAuthContext

    for prm in (
        None,
        ProtectedResourceMetadata.model_validate(
            {"resource": "https://mcp.demo.test/", "authorization_servers": [ISSUER]}
        ),
        ProtectedResourceMetadata.model_validate(
            {"resource": "https://elsewhere.test/", "authorization_servers": [ISSUER]}
        ),
    ):
        context = OAuthContext(
            server_url="https://MCP.demo.test/mcp#frag",
            client_metadata=client_metadata(),
            storage=None,  # type: ignore[arg-type]
            redirect_handler=None,
            callback_handler=None,
            protected_resource_metadata=prm,
        )
        dumped = prm.model_dump(mode="json", exclude_none=True) if prm else None
        assert resource_indicator("https://MCP.demo.test/mcp#frag", prm) == (
            context.get_resource_url()
        )
        assert resource_indicator("https://MCP.demo.test/mcp#frag", dumped) == (
            context.get_resource_url()
        )
