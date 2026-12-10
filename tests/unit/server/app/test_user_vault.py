"""User-vault router: the single-secret reveal.

Convergence after a mutation (the vault-ref scan, the version bump and the
snapshot purge) lives in ``services/vault_invalidation`` and is pinned there —
both tiers share it.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

import src.server.app.user_vault as user_vault


@pytest.mark.asyncio
async def test_reveal_endpoint_reads_one_secret(monkeypatch):
    reveal = AsyncMock(return_value="sk-test-value")
    monkeypatch.setattr(user_vault, "reveal_user_secret", reveal)

    assert await user_vault.reveal_secret("API_KEY", "user-1") == {
        "value": "sk-test-value"
    }
    reveal.assert_awaited_once_with("user-1", "API_KEY")


@pytest.mark.asyncio
async def test_reveal_endpoint_404s_on_missing(monkeypatch):
    monkeypatch.setattr(
        user_vault, "reveal_user_secret", AsyncMock(return_value=None)
    )

    with pytest.raises(HTTPException) as exc:
        await user_vault.reveal_secret("NOPE", "user-1")
    assert exc.value.status_code == 404


def test_router_no_longer_imports_the_whole_vault_decrypt():
    """The reveal path must not be able to fall back to a full-tier decrypt."""
    assert not hasattr(user_vault, "get_user_secrets_decrypted")


# -- .env import --------------------------------------------------------------------


@pytest.fixture
def import_world(monkeypatch):
    from types import SimpleNamespace

    world = SimpleNamespace(
        held=AsyncMock(return_value={"HELD"}),
        save=AsyncMock(return_value={"created": ["NEW"], "replaced": ["HELD"]}),
    )
    monkeypatch.setattr(user_vault, "get_user_secret_names", world.held)
    monkeypatch.setattr(user_vault.vault_writes, "save", world.save)
    return world


def _env(content: str, **kw):
    from src.server.models.vault import AppEnvImport

    return AppEnvImport(content=content, **kw)


@pytest.mark.asyncio
async def test_import_saves_and_reports_created_replaced_and_skipped(import_world):
    out = await user_vault.import_secrets(_env("NEW=1\nHELD=2\nEMPTY=\n"), "user-1")

    assert out == {
        "created": ["NEW"],
        "replaced": ["HELD"],
        "skipped": [{"name": "EMPTY", "reason": "no_value"}],
    }
    import_world.save.assert_awaited_once_with(
        "user-1", {"NEW": "1", "HELD": "2"}, may_replace=None
    )


@pytest.mark.asyncio
async def test_a_dry_run_previews_and_saves_nothing(import_world):
    out = await user_vault.import_secrets(
        _env("NEW=1\nHELD=2\n", dry_run=True), "user-1"
    )

    assert out["secrets"] == [
        {"name": "HELD", "exists": True},
        {"name": "NEW", "exists": False},
    ]
    assert out["skipped"] == []
    assert out["remaining_slots"] == user_vault.MAX_SECRETS_PER_USER - 1
    import_world.save.assert_not_awaited()


@pytest.mark.asyncio
async def test_import_with_nothing_savable_is_a_400_with_the_skipped_list(import_world):
    with pytest.raises(HTTPException) as exc:
        await user_vault.import_secrets(_env("EMPTY=\n"), "user-1")

    assert exc.value.status_code == 400
    assert exc.value.detail["code"] == "nothing_to_import"
    assert exc.value.detail["skipped"] == [{"name": "EMPTY", "reason": "no_value"}]


@pytest.mark.asyncio
async def test_a_dry_run_into_a_full_vault_still_previews_with_no_room_left(import_world):
    import_world.held.return_value = {f"K{i}" for i in range(user_vault.MAX_SECRETS_PER_USER)}

    out = await user_vault.import_secrets(_env("NEW=1\n", dry_run=True), "user-1")

    assert out["secrets"] == [{"name": "NEW", "exists": False}]
    assert out["remaining_slots"] == 0
    import_world.save.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_vault_without_room_refuses_the_import_with_a_409(import_world):
    from src.server.database.user_vault_secrets import SecretLimitReached

    import_world.save.side_effect = SecretLimitReached(
        user_vault.MAX_SECRETS_PER_USER, 1
    )

    with pytest.raises(HTTPException) as exc:
        await user_vault.import_secrets(_env("NEW=1\n"), "user-1")

    assert exc.value.status_code == 409
    assert exc.value.detail["code"] == "secret_limit"
    assert exc.value.detail["remaining_slots"] == 0
    assert exc.value.detail["max"] == user_vault.MAX_SECRETS_PER_USER


@pytest.mark.asyncio
async def test_an_import_replaces_only_what_its_preview_showed(import_world):
    await user_vault.import_secrets(_env("NEW=1\nHELD=2\n", replacing=["HELD"]), "user-1")

    import_world.save.assert_awaited_once_with(
        "user-1", {"NEW": "1", "HELD": "2"}, may_replace=["HELD"]
    )


@pytest.mark.asyncio
async def test_a_name_saved_since_the_preview_refuses_the_import_with_a_409(import_world):
    from src.server.database.user_vault_secrets import SecretTaken

    import_world.save.side_effect = SecretTaken(["NEW"])

    with pytest.raises(HTTPException) as exc:
        await user_vault.import_secrets(_env("NEW=1\n", replacing=[]), "user-1")

    assert exc.value.status_code == 409
    assert exc.value.detail["code"] == "secret_taken"
    assert exc.value.detail["names"] == ["NEW"]
