"""A vault write and what follows it, the same from every door."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from src.server.database.user_vault_secrets import SecretLimitReached
from src.server.services import vault_writes
from src.server.services.activity import Action


@pytest.fixture
def seams(monkeypatch):
    seams = {
        "put": AsyncMock(return_value=(["NEW"], ["OLD"])),
        "delete": AsyncMock(return_value=True),
        "many": AsyncMock(),
        "one": AsyncMock(),
        "calls": [],
    }
    monkeypatch.setattr(vault_writes, "put_user_secrets", seams["put"])
    monkeypatch.setattr(vault_writes, "delete_user_secret", seams["delete"])
    monkeypatch.setattr(vault_writes, "after_secrets_changed", seams["many"])
    monkeypatch.setattr(vault_writes, "after_secret_change", seams["one"])
    monkeypatch.setattr(
        vault_writes.activity, "record", lambda *a, **kw: seams["calls"].append((a, kw))
    )
    return seams


@pytest.mark.asyncio
async def test_save_converges_once_then_records_each_name(seams):
    saved = await vault_writes.save("user-1", {"NEW": "a", "OLD": "b"}, description="d")

    assert saved == {"created": ["NEW"], "replaced": ["OLD"]}
    seams["put"].assert_awaited_once_with(
        "user-1", {"NEW": "a", "OLD": "b"}, "d", replace=True, may_replace=None
    )
    seams["many"].assert_awaited_once_with("user-1", ["NEW", "OLD"])
    assert [(a[1], kw["resource"]) for a, kw in seams["calls"]] == [
        (Action.SECRET_CREATED, ("vault_secret", "NEW")),
        (Action.SECRET_REPLACED, ("vault_secret", "OLD")),
    ]
    # Activity detail names the secret, never its value.
    assert all(v not in ("a", "b") for _, kw in seams["calls"] for v in kw["detail"].values())


@pytest.mark.asyncio
async def test_save_passes_replace_through(seams):
    seams["put"].return_value = (["NEW"], [])

    await vault_writes.save("user-1", {"NEW": "a", "OLD": "b"}, replace=False)
    await vault_writes.save("user-1", {"OLD": "b"}, may_replace=["OLD"])

    assert [c.kwargs for c in seams["put"].await_args_list] == [
        {"replace": False, "may_replace": None},
        {"replace": True, "may_replace": ["OLD"]},
    ]


@pytest.mark.asyncio
async def test_a_refused_save_converges_and_records_nothing(seams):
    seams["put"].side_effect = SecretLimitReached(50, 1)

    with pytest.raises(SecretLimitReached):
        await vault_writes.save("user-1", {"NEW": "a"})

    seams["many"].assert_not_awaited()
    assert seams["calls"] == []


@pytest.mark.asyncio
async def test_delete_converges_and_records(seams):
    assert await vault_writes.delete("user-1", "OLD") is True

    seams["one"].assert_awaited_once_with("user-1", "OLD")
    assert [(a[1], kw["resource"]) for a, kw in seams["calls"]] == [
        (Action.SECRET_DELETED, ("vault_secret", "OLD"))
    ]


@pytest.mark.asyncio
async def test_deleting_what_is_not_there_does_nothing_more(seams):
    seams["delete"].return_value = False

    assert await vault_writes.delete("user-1", "GONE") is False

    seams["one"].assert_not_awaited()
    assert seams["calls"] == []
