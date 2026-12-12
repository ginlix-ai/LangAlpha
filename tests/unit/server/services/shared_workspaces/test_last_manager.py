"""A shared workspace keeps a manager while anyone else is listed.

The rule is checked on the member rows locked in the transaction that
changes one of them, so two managers demoting or removing each other at once
cannot both pass it: the second reads the first's change.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import shared_workspaces as db
from src.server.services.shared_workspaces import service
from src.server.services.shared_workspaces.access import SharedAccess

ROW = db.SharedRow("ws-1", "shared-0000", "org-n", everyone=False, created_by="a", share_out="managers")


class _Members:
    """The member table of one workspace. A change that passes a check
    holds the rows' lock through its check and write, as ``FOR UPDATE`` in
    one transaction does; every read yields, so concurrent calls interleave."""

    def __init__(self, rows: dict[str, str]) -> None:
        self.rows = dict(rows)
        self.lock = asyncio.Lock()

    async def list_members(self, _ws):
        await asyncio.sleep(0)
        return [{"user_id": u, "role": r} for u, r in self.rows.items()]

    async def manager_ids(self, _ws):
        await asyncio.sleep(0)
        return [u for u, r in self.rows.items() if r == "manager"]

    async def get_member_role(self, _ws, user_id):
        await asyncio.sleep(0)
        return self.rows.get(user_id)

    @asynccontextmanager
    async def _locked(self, check):
        if check is None:
            await asyncio.sleep(0)
            yield
            return
        async with self.lock:
            await asyncio.sleep(0)
            await check(sorted(self.rows.items()))
            yield

    async def set_role(self, _ws, user_id, role, *, check=None):
        async with self._locked(check):
            before = self.rows.get(user_id)
            if before is not None:
                self.rows[user_id] = role
            return before

    async def remove_member(self, _ws, user_id, *, check=None):
        async with self._locked(check):
            return self.rows.pop(user_id, None)


def _patched(members: _Members, active: dict[str, bool] | None = None):
    active = active or {}

    async def active_in(user_id, _org):
        return active.get(user_id, True)

    return (
        patch.multiple(
            db,
            list_members=members.list_members,
            manager_ids=members.manager_ids,
            get_member_role=members.get_member_role,
            set_role=members.set_role,
            remove_member=members.remove_member,
        ),
        patch("src.server.services.account.active_in", active_in),
        patch("src.server.services.activity.record", MagicMock()),
        patch.object(service, "publish_members_changed", AsyncMock()),
        patch.object(service, "lost", AsyncMock(return_value=False)),
        patch.object(service, "end_access", AsyncMock()),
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
async def test_the_last_person_may_leave_and_a_member_may_be_removed():
    members = _Members({"a": "manager", "c": "member"})
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "c"),
    ))
    assert results == [None] and members.rows == {"a": "manager"}
    results = await _run(members, lambda: (
        service.remove_member(SharedAccess(ROW, "a", "manager"), "a"),
    ))
    assert results == [None] and members.rows == {}


@pytest.mark.asyncio
async def test_removing_a_plain_member_reads_no_account():
    members = _Members({"a": "manager", "b": "manager", "c": "member"})
    asked = []

    async def active_in(user_id, _org):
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


# -- the database side: check and write in one transaction ------------------


class _Cursor:
    def __init__(self, log):
        self.log = log
        self._rows = []

    async def execute(self, sql, params=()):
        self.log.append(" ".join(sql.split()))
        if "FOR UPDATE" in sql:
            self._rows = [("a", "manager"), ("b", "member")]
        else:
            self._rows = [("manager",)]

    async def fetchall(self):
        return self._rows

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _Conn:
    def __init__(self, log):
        self.log = log

    @asynccontextmanager
    async def transaction(self):
        self.log.append("BEGIN")
        try:
            yield
        except BaseException:
            self.log.append("ROLLBACK")
            raise
        self.log.append("COMMIT")

    @asynccontextmanager
    async def cursor(self, **_kw):
        yield _Cursor(self.log)


def _connection(log):
    @asynccontextmanager
    async def get_db_connection(conn=None):
        yield _Conn(log)

    return patch.object(db, "get_db_connection", get_db_connection)


@pytest.mark.parametrize(
    "change",
    [
        lambda check: db.set_role("ws-1", "a", "member", check=check),
        lambda check: db.remove_member("ws-1", "a", check=check),
    ],
    ids=["set_role", "remove_member"],
)
@pytest.mark.asyncio
async def test_the_check_reads_locked_rows_in_the_writes_transaction(change):
    log: list[str] = []
    seen = []

    async def check(rows):
        seen.append(rows)
        log.append("CHECK")

    with _connection(log):
        await change(check)
    assert seen == [[("a", "manager"), ("b", "member")]]
    assert log[0] == "BEGIN" and log[-1] == "COMMIT"
    assert "FOR UPDATE" in log[1] and log[2] == "CHECK"
    assert log[3].startswith(("UPDATE", "DELETE"))


@pytest.mark.asyncio
async def test_a_refused_check_writes_nothing():
    log: list[str] = []

    async def check(_rows):
        raise HTTPException(status_code=409)

    with _connection(log), pytest.raises(HTTPException):
        await db.set_role("ws-1", "a", "member", check=check)
    assert not any(line.startswith("UPDATE") for line in log)
    assert log[-1] == "ROLLBACK"
