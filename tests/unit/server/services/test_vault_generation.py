"""A running turn follows the vault through a generation read from its rows."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from src.server.services import vault_generation


@pytest.fixture
def counts(monkeypatch) -> dict[str, object]:
    held: dict[str, object] = {"user-1": "1"}

    async def read(user_id: str) -> object:
        return held.get(user_id)

    monkeypatch.setattr(vault_generation, "read", read)
    return held


@pytest.mark.asyncio
async def test_the_vault_is_read_again_only_when_the_count_moved(monkeypatch, counts):
    vault = AsyncMock(return_value={"NEW_KEY": "new_value_456"})
    monkeypatch.setattr(vault_generation, "get_user_secrets_decrypted", vault)
    refresh = vault_generation.follower("user-1", "1")

    assert await refresh() is None
    counts["user-1"] = "2"
    assert await refresh() == {"NEW_KEY": "new_value_456"}
    assert await refresh() is None
    vault.assert_awaited_once_with("user-1")


@pytest.mark.asyncio
async def test_a_count_redis_cannot_answer_changes_nothing(monkeypatch, counts):
    vault = AsyncMock()
    monkeypatch.setattr(vault_generation, "get_user_secrets_decrypted", vault)
    counts["user-1"] = vault_generation.UNKNOWN

    assert await vault_generation.follower("user-1", "1")() is None
    vault.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_read_knows_nothing(monkeypatch):
    monkeypatch.setattr(
        vault_generation, "get_user_vault_generation", AsyncMock(side_effect=RuntimeError("db down"))
    )

    assert await vault_generation.read("user-1") is vault_generation.UNKNOWN
