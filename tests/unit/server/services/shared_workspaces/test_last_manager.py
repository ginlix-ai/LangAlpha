"""Only one of two competing edits can commit against the reviewed revision."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import shared_workspaces as db
from src.server.services.shared_workspaces import service
from src.server.services.shared_workspaces.access import SharedAccess

ROW = db.SharedRow("ws-1", "shared-0000", "org-n", everyone=False, created_by="a", share_out="managers")


class _Members:
    """A revision-checked commit with a yield so concurrent readers interleave."""

    def __init__(self, rows: dict[str, str]) -> None:
        self.rows = dict(rows)
        self.revision = 0

    async def list_members(self, _ws):
        await asyncio.sleep(0)
        return [{"user_id": u, "role": r} for u, r in self.rows.items()]

    async def commit(self, shared, edits, added, grants, update_audience, *, epochs):
        await asyncio.sleep(0)
        with service._updating():
            if edits.access_revision != self.revision:
                raise db.AccessChanged()
        for uid, role in edits.roles.items():
            if role is None:
                del self.rows[uid]
            else:
                self.rows[uid] = role
        self.revision += 1


def _patched(members: _Members, active: dict[str, bool | None] | None = None):
    active = active or {}

    async def active_in(user_id, _org, *, recheck):
        assert recheck
        return active.get(user_id, True)

    return (
        patch.object(db, "list_members", members.list_members),
        patch.object(db, "get_shared_workspace", AsyncMock(return_value=ROW)),
        patch.object(service, "_commit", members.commit),
        patch("src.server.services.account.active_in", active_in),
        patch("src.server.services.activity.record", MagicMock()),
        patch.object(service, "publish_members_changed", AsyncMock()),
        patch.object(service, "finish_cleanup", AsyncMock()),
    )


async def _run(members, calls, active=None):
    patches = _patched(members, active)
    for p in patches:
        p.start()
    try:
        return await asyncio.gather(*calls(), return_exceptions=True)
    finally:
        for p in reversed(patches):
            p.stop()


def _refused(results) -> list[HTTPException]:
    return [r for r in results if isinstance(r, HTTPException)]


@pytest.mark.asyncio
async def test_two_managers_demoting_each_other_at_once_leave_one():
    members = _Members({"a": "manager", "b": "manager", "c": "member"})
    results = await _run(members, lambda: (
        service.set_role(SharedAccess(ROW, "a", "manager"), "b", "member"),
        service.set_role(SharedAccess(ROW, "b", "manager"), "a", "member"),
    ))
    refused = _refused(results)
    assert len(refused) == 1 and refused[0].status_code == 409
    assert list(members.rows.values()).count("manager") == 1


@pytest.mark.asyncio
async def test_two_managers_removing_each_other_at_once_leave_one():
    members = _Members({"a": "manager", "b": "manager", "c": "member"})
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "b"),
        service.remove_member(SharedAccess(ROW, "b", "manager"), "a"),
    ))
    assert len(_refused(results)) == 1
    assert list(members.rows.values()).count("manager") == 1


@pytest.mark.asyncio
async def test_a_demotion_and_a_removal_at_once_leave_one():
    members = _Members({"a": "manager", "b": "manager", "c": "member"})
    results = await _run(members, lambda: (
        service.set_role(SharedAccess(ROW, "a", "manager"), "a", "member"),
        service.remove_member(SharedAccess(ROW, "b", "manager"), "b"),
    ))
    assert len(_refused(results)) == 1
    assert list(members.rows.values()).count("manager") == 1


@pytest.mark.asyncio
async def test_a_last_manager_refusal_is_said_in_the_log(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    members = _Members({"a": "manager", "c": "member"})
    with caplog.at_level("WARNING"):
        results = await _run(members, lambda: (
            service.set_role(SharedAccess(ROW, "a", "manager"), "a", "member"),
        ))
    assert len(_refused(results)) == 1
    lines = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:shared_workspace.last_manager]")
    ]
    assert len(lines) == 1 and "ws-1" in lines[0]


@pytest.mark.asyncio
async def test_an_inactive_manager_does_not_keep_the_workspace_run():
    members = _Members({"a": "manager", "b": "manager", "c": "member"})
    results = await _run(
        members,
        lambda: (service.set_role(SharedAccess(ROW, "a", "manager"), "a", "member"),),
        active={"b": False},
    )
    assert len(_refused(results)) == 1
    assert members.rows["a"] == "manager"


@pytest.mark.asyncio
async def test_a_member_can_be_removed_but_the_sole_manager_cannot_leave():
    members = _Members({"a": "manager", "c": "member"})
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "c"),
    ))
    assert results == [None] and members.rows == {"a": "manager"}
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "a"),
    ))
    assert _refused(results)[0].detail["type"] == "last_manager"
    assert members.rows == {"a": "manager"}


@pytest.mark.asyncio
async def test_two_managers_leaving_together_keep_one():
    members = _Members({"a": "manager", "b": "manager"})
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "a"),
        service.remove_member(SharedAccess(ROW, "b", "manager"), "b"),
    ))
    assert len(_refused(results)) == 1
    assert list(members.rows.values()) == ["manager"]


@pytest.mark.asyncio
async def test_unknown_manager_status_cannot_authorize_an_exit():
    members = _Members({"a": "manager", "b": "manager"})
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "a"),
    ), active={"b": None})
    assert _refused(results)[0].status_code == 503
    assert len(members.rows) == 2


@pytest.mark.asyncio
async def test_removing_a_plain_member_reads_no_account():
    members = _Members({"a": "manager", "b": "manager", "c": "member"})
    asked = []

    async def active_in(user_id, _org, *, recheck):
        assert recheck
        asked.append(user_id)
        return True

    patches = _patched(members)
    for p in patches:
        p.start()
    try:
        with patch("src.server.services.account.active_in", active_in):
            await service.remove_member(SharedAccess(ROW, "a", "manager"), "c")
    finally:
        for p in reversed(patches):
            p.stop()
    assert asked == [] and "c" not in members.rows


@pytest.mark.asyncio
async def test_removing_someone_not_listed_is_not_found():
    members = _Members({"a": "manager"})
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "z"),
    ))
    assert [r.status_code for r in _refused(results)] == [404]

@pytest.mark.asyncio
@pytest.mark.parametrize("active, status", [(False, 409), (None, 503)])
async def test_transfer_requires_a_fresh_active_successor(active, status):
    members = _Members({"a": "manager", "b": "member"})
    results = await _run(members, lambda: (
        service.transfer_and_leave(SharedAccess(ROW, "a", "manager"), "b", 0),
    ), active={"b": active})
    assert _refused(results)[0].status_code == status
    assert members.revision == 0
