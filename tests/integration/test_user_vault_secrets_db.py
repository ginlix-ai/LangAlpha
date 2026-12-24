"""The vault fingerprint against real PostgreSQL: what moves it and what does not."""

from __future__ import annotations

import uuid

import psycopg
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.fixture(autouse=True)
def _encryption_key(monkeypatch):
    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "test-vault-fingerprint-key")


async def test_fingerprint_follows_the_stored_values(patched_get_db_connection):
    from src.server.database import user_vault_secrets as uvs

    user = f"test-vault-fp-{uuid.uuid4()}"
    fingerprint = uvs.get_user_vault_fingerprint
    assert await uvs.get_user_vault_snapshot(user) == ({}, "")

    await uvs.create_user_secret(user, "API_KEY", "v1")
    created = await fingerprint(user)
    await uvs.update_user_secret(user, "API_KEY", description="notes only")
    assert await fingerprint(user) == created
    await uvs.update_user_secret(user, "API_KEY", value="v2")
    rotated = await fingerprint(user)
    await uvs.create_user_secret(user, "OTHER", "x")
    added = await fingerprint(user)
    assert len({"", created, rotated, added}) == 4

    # The snapshot's fingerprint is the standalone read's, over the same rows.
    await uvs.delete_user_secret(user, "OTHER")
    assert await uvs.get_user_vault_snapshot(user) == ({"API_KEY": "v2"}, rotated)
    await uvs.delete_user_secret(user, "API_KEY")
    assert await uvs.get_user_vault_snapshot(user) == ({}, "")


async def test_the_generation_moves_with_a_write_that_commits_late(
    patched_get_db_connection, test_db_uri
):
    """``NOW()`` is a transaction's start, so a write that began first and
    commits last lands under an older ``updated_at`` than the latest. The
    generation reads the rows, not the time, so it still moves: a value, a
    description, a delete."""
    from src.server.database import user_vault_secrets as uvs

    user = f"test-vault-gen-{uuid.uuid4()}"
    generation = uvs.get_user_vault_generation
    await uvs.create_user_secret(user, "A", "a1")
    await uvs.create_user_secret(user, "B", "b1")
    seen = await generation(user)

    # Two connections of their own, beside the pool the reads go through.
    async with (
        await psycopg.AsyncConnection.connect(test_db_uri) as late,
        await psycopg.AsyncConnection.connect(test_db_uri) as early,
    ):
        async with late.transaction():
            await late.execute("SELECT now()")  # its timestamp is fixed here
            async with early.transaction():
                await early.execute(
                    "UPDATE user_vault_secrets SET description = 'first' "
                    "WHERE user_id = %s AND name = 'B'",
                    (user,),
                )
            moved = await generation(user)
            await late.execute(
                "UPDATE user_vault_secrets SET description = 'last' "
                "WHERE user_id = %s AND name = 'A'",
                (user,),
            )
        stamps = dict(
            await (
                await early.execute(
                    "SELECT name, updated_at FROM user_vault_secrets WHERE user_id = %s",
                    (user,),
                )
            ).fetchall()
        )

    assert stamps["A"] < stamps["B"]  # the late write is the older one
    after = await generation(user)
    assert len({seen, moved, after}) == 3

    await uvs.update_user_secret(user, "A", value="a2")
    rotated = await generation(user)
    await uvs.delete_user_secret(user, "B")
    assert len({after, rotated, await generation(user)}) == 3
