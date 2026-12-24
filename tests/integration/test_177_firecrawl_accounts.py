"""An account keeps the identity it was created with across upgrades and key rotation."""

import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import psycopg
import pytest

from src.server.database import firecrawl_accounts as db, pool
from src.server.services import firecrawl_accounts as accounts
from tests.integration.test_117_legacy_annotations_to_layers_migration import _alembic
from tests.integration.test_141_shared_workspaces_migration import scratch  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_firecrawl_identities_survive_upgrade_and_key_replacement(scratch, monkeypatch):  # noqa: F811
    @asynccontextmanager
    async def connect():
        async with await psycopg.AsyncConnection.connect(scratch) as conn:
            yield conn

    async def open_session():
        return await psycopg.AsyncConnection.connect(scratch, autocommit=True)

    monkeypatch.setattr(pool, "open_session_connection", open_session)
    monkeypatch.setattr(db, "get_db_connection", connect)
    monkeypatch.setattr(db, "get_encryption_key", lambda: "test-only")
    await _alembic(scratch, "upgrade", "176")
    async with connect() as conn:
        await conn.execute("""
            INSERT INTO users (user_id, email)
            VALUES ('old', 'old@example.com'), ('new', 'new@example.com')
        """)
        await conn.execute("""
            INSERT INTO user_firecrawl_accounts (user_id, contact_email, api_key)
            VALUES ('old', 'original@example.org', pgp_sym_encrypt('old-key', 'test-only'))
        """)
    await _alembic(scratch, "upgrade", "177")
    await _alembic(scratch, "downgrade", "176")
    await _alembic(scratch, "upgrade", "177")
    assert await db.get_account_key("old") == "old-key"

    requests = []
    posted, resume = asyncio.Event(), asyncio.Event()

    async def partner(request):
        if request.method == "GET":
            return httpx.Response(401)
        assert request.url.path == "/partner/v1/accounts"
        requests.append(json.loads(request.content))
        posted.set()
        await resume.wait()
        return httpx.Response(200, json={"apiKey": f"key-{len(requests)}"})

    monkeypatch.setattr(accounts.env, "FIRECRAWL_PLATFORM_KEY", "test-only")
    monkeypatch.setattr(accounts.env, "FIRECRAWL_ACCOUNT_EMAIL_DOMAIN", None)
    monkeypatch.setattr(accounts, "_admit", AsyncMock())
    monkeypatch.setattr(accounts, "_claim_recheck", AsyncMock(return_value=True))
    async with httpx.AsyncClient(transport=httpx.MockTransport(partner)) as client:
        monkeypatch.setattr(accounts, "_get_client", lambda: client)
        await accounts.provision_firecrawl_account("old")
        assert not requests
        # Hold the first POST open while a second accept reaches another session.
        first = asyncio.create_task(accounts.provision_firecrawl_account("new"))
        try:
            await asyncio.wait_for(posted.wait(), 5)
            with pytest.raises(accounts.AccountUnavailable) as busy:
                await accounts.provision_firecrawl_account("new")
            assert busy.value.retryable
        finally:
            resume.set()
            await first
        await accounts.provision_firecrawl_account("new")
        assert await db.get_account_key("new") == "key-1"
        external = {"externalUserId": accounts._external_user_id("new")}
        assert requests == [external]

        monkeypatch.setattr(accounts.env, "FIRECRAWL_ACCOUNT_EMAIL_DOMAIN", "changed.example")
        await accounts.recheck_firecrawl_key("old")
        await accounts.recheck_firecrawl_key("new")
        assert requests[1:] == [{"email": "original@example.org"}, external]
        assert await db.get_account_key("old") == "key-2"
        assert await db.get_account_key("new") == "key-3"

    with pytest.raises(RuntimeError, match="Firecrawl accounts use external IDs"):
        await _alembic(scratch, "downgrade", "176")
    assert await db.get_account_key("new") == "key-3"
