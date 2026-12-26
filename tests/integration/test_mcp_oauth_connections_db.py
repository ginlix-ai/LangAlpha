"""What a connection row keeps when it is revoked or signed in to again."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from src.server.database import mcp_oauth
from src.server.database.mcp_oauth import ConnectionStatus
from src.server.services.mcp_oauth import connect

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

AS = {"issuer": "https://as.test", "token_endpoint": "https://as.test/token"}


@pytest.fixture(autouse=True)
def _encryption_key(monkeypatch):
    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "test-connections-key")


async def _connect(user: str, server: str, **overrides) -> str:
    fields = {
        "server_url": "https://mcp.test/mcp",
        "access_token": "access",
        "refresh_token": "refresh-1",
        "client_info": {"client_id": "mine"},
        "as_metadata": AS,
        **overrides,
    }
    return await mcp_oauth.upsert_connection(user, server, **fields)


@pytest.mark.parametrize(("entered", "kept"), [(True, False), (False, True)])
async def test_a_disconnect_forgets_a_public_client_the_user_entered(
    patched_get_db_connection, seed_user, entered, kept
):
    user = seed_user["user_id"]
    info = {"client_id": "mine", **({"user_provided": True} if entered else {})}
    connection_id = await _connect(user, "public", client_info=info)

    await mcp_oauth.mark_status(connection_id, ConnectionStatus.REVOKED)

    bundle = await mcp_oauth.get_refresh_bundle(user, "public")
    assert bool(bundle.client_info) is kept


@pytest.mark.parametrize(
    ("token_endpoint", "kept"),
    [(AS["token_endpoint"], "refresh-1"), ("https://moved.test/token", None)],
)
async def test_an_old_refresh_token_stays_at_its_own_endpoint(
    patched_get_db_connection, seed_user, token_endpoint, kept
):
    user = seed_user["user_id"]
    await _connect(user, "moved")

    await _connect(
        user,
        "moved",
        refresh_token=None,
        as_metadata={**AS, "token_endpoint": token_endpoint},
    )

    bundle = await mcp_oauth.get_refresh_bundle(user, "moved")
    assert bundle.refresh_token == kept


async def test_a_disconnect_is_told_from_the_one_a_sign_in_started_after(
    patched_get_db_connection, seed_user
):
    """Read off the row by ``connect._given_up``, whichever worker wrote it."""
    user = seed_user["user_id"]
    connection_id = await _connect(user, "again")

    async def row():
        return await mcp_oauth.get_connection(user, "again")

    live = SimpleNamespace(revoked_at=connect._revoked_at(await row()))
    assert not connect._given_up(live, await row())
    await mcp_oauth.mark_status(connection_id, ConnectionStatus.REVOKED)
    assert connect._given_up(live, await row())

    after = SimpleNamespace(revoked_at=connect._revoked_at(await row()))
    assert not connect._given_up(after, await row())
    await mcp_oauth.mark_status(connection_id, ConnectionStatus.REVOKED)
    assert connect._given_up(after, await row())
