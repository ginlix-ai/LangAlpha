"""What the MCP OAuth credential tests share: a stored connection row, the
registration metadata a connect sends, and a database cursor that records
the SQL it is given.

The connect flow's own seams (``redis``, ``phase1``, ``phase2``) are
``test_mcp_oauth_connect``'s; a module that drives the flow takes them from
there.
"""

from __future__ import annotations

import dataclasses
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from mcp.shared.auth import OAuthClientMetadata

from src.server.database import mcp_oauth as mcp_oauth_db
from src.server.database.mcp_oauth import (
    ConnectionStatus,
    ConnectionSummary,
    RefreshBundle,
)
from src.server.services.mcp_oauth.redirects import callback_uri
from tests.unit.server.services.test_mcp_oauth_connect import (
    ISSUER,
    SERVER_NAME,
    SERVER_URL,
    USER_ID,
)

CONNECTION_ID = "00000000-0000-0000-0000-0000000000c1"
REVOCATION_ENDPOINT = f"{ISSUER}/revoke"


def client_metadata() -> OAuthClientMetadata:
    return OAuthClientMetadata.model_validate(
        {
            "client_name": "LangAlpha",
            "redirect_uris": [callback_uri()],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        }
    )


def refresh_bundle(**overrides) -> RefreshBundle:
    """A connected row, fully read: a public client at ``ISSUER``, whose
    metadata names a revocation endpoint."""
    now = datetime.now(timezone.utc)
    fields = dict(
        connection_id=CONNECTION_ID,
        user_id=USER_ID,
        server_name=SERVER_NAME,
        server_url=SERVER_URL,
        status=ConnectionStatus.CONNECTED,
        token_type="Bearer",
        scope=None,
        granted_capabilities=None,
        expires_at=now + timedelta(hours=1),
        token_generation=2,
        client_info={
            "client_id": "client-abc123",
            "token_endpoint_auth_method": "none",
        },
        as_metadata={
            "issuer": ISSUER,
            "token_endpoint": f"{ISSUER}/token",
            "revocation_endpoint": REVOCATION_ENDPOINT,
        },
        resource_metadata=None,
        has_refresh_token=True,
        last_refresh_at=None,
        created_at=now,
        updated_at=now,
        access_token="access-live",
        refresh_token="refresh-live",
        client_secret=None,
    )
    fields.update(overrides)
    return RefreshBundle(**fields)


def connection_summary() -> ConnectionSummary:
    """The row of :func:`refresh_bundle` with nothing secret read."""
    fields = {
        f.name: getattr(refresh_bundle(), f.name)
        for f in dataclasses.fields(ConnectionSummary)
    }
    return ConnectionSummary(**fields)


class RecordingCursor:
    def __init__(self, log: list):
        self._log = log
        self.rowcount = 1

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params=None):
        self._log.append((" ".join(sql.split()), params))

    async def fetchone(self):
        return ["out"]


@pytest.fixture
def sql_log(monkeypatch) -> list:
    """Every statement the ``mcp_oauth`` database module runs, with its
    params, under the at-rest key ``at-rest-key``."""
    log: list = []

    @asynccontextmanager
    async def _conn(conn=None):
        yield SimpleNamespace(cursor=lambda *a, **k: RecordingCursor(log))

    monkeypatch.setattr(mcp_oauth_db, "get_db_connection", _conn)
    monkeypatch.setattr(mcp_oauth_db, "_get_encryption_key", lambda: "at-rest-key")
    return log
