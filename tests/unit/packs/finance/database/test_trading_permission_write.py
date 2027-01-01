"""Where the trading permission write takes the per-user lock.

The version fan-out is one UPDATE whose snapshot cannot see a workspace another
worker inserts while this write is open, and that workspace can resolve the old
level under a version nothing moves again. A workspace insert takes
``lock_user_writes`` first, so this write takes it before anything it writes.
A connection's approval switch takes the approval lock before its own bump, so
a level that asks takes it before this bump too, or the two writes deadlock.
"""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

from src.packs.finance.database import trading_permission as module
from src.server.services.trading_permission import TradingPermission, agreement_stamp


class _Db:
    def __init__(self) -> None:
        self.log: list[str] = []

    @asynccontextmanager
    async def transaction(self):
        self.log.append("BEGIN")
        yield
        self.log.append("COMMIT")

    @asynccontextmanager
    async def cursor(self, **_kwargs):
        yield self

    async def execute(self, sql, params=None):
        self.log.append(" ".join(sql.split()))

    async def fetchone(self):
        return dict(self.stored) if self.stored else None


STORED = {
    "level": "approve_each", "agreement_version": None, "paper_level": None, "rationale_rule": None, "paper_rationale_rule": None,
    "agreed_at": None, "updated_at": None,
}


@pytest.fixture
def db(monkeypatch) -> _Db:
    db = _Db()
    db.stored = STORED

    @asynccontextmanager
    async def _connection(conn=None):
        yield db

    def recorder(name):
        async def _call(*args, conn, **kwargs):
            db.log.append((name, args[1], kwargs))
            return []

        return _call

    monkeypatch.setattr(module, "get_db_connection", _connection)
    for name in ("refuse_unasked_attempts", "refuse_disabled_attempts", "pause_plans"):
        monkeypatch.setattr(module, name, recorder(name))
    return db


def _bump(log: list) -> int:
    return next(
        i for i, s in enumerate(log) if isinstance(s, str) and s.startswith("UPDATE workspaces")
    )


def _took_back(log: list) -> list[tuple]:
    return [entry for entry in log if isinstance(entry, tuple)]


LIVE = ("live", "staged")


@pytest.mark.asyncio
async def test_the_write_takes_the_workspace_insert_lock_before_it_writes(db):
    await module.set_trading_permission("user-1", live=TradingPermission.APPROVE_EACH)

    assert db.log[0] == "BEGIN"
    assert db.log[1] == "SELECT pg_advisory_xact_lock(hashtext(%s::text))"
    assert "INSERT INTO trading_permissions" in db.log[3]
    assert db.log[-1] == "COMMIT"


@pytest.mark.asyncio
async def test_what_the_level_takes_back_goes_before_the_bump_under_the_approval_lock(db):
    await module.set_trading_permission("user-1", live=TradingPermission.APPROVE_EACH)

    lock = db.log.index("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))")
    taken = [db.log.index(entry) for entry in _took_back(db.log)]
    assert taken and lock < min(taken) and max(taken) < _bump(db.log)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("level", "taken_back"),
    [
        (
            TradingPermission.NO_TRADING,
            [
                ("refuse_unasked_attempts", LIVE, {"planned": True}),
                ("refuse_disabled_attempts", LIVE, {}),
                ("pause_plans", "live", {}),
            ],
        ),
        (
            TradingPermission.APPROVE_EACH,
            [("refuse_unasked_attempts", LIVE, {"planned": True}), ("pause_plans", "live", {})],
        ),
        # Coming up from a level that takes no plans revives none.
        (
            TradingPermission.PLAN_FIRST,
            [("refuse_unasked_attempts", LIVE, {"planned": False}), ("pause_plans", "live", {})],
        ),
        (TradingPermission.AUTONOMOUS, [("pause_plans", "live", {})]),
    ],
)
async def test_a_level_takes_back_what_it_would_not_let_out(db, level, taken_back):
    await module.set_trading_permission("user-1", live=level)

    assert _took_back(db.log) == taken_back


@pytest.mark.asyncio
async def test_plans_stay_in_force_between_the_two_levels_that_have_them(db):
    db.stored = {**STORED, "level": "plan_first", "agreement_version": agreement_stamp(TradingPermission.PLAN_FIRST)}
    await module.set_trading_permission("user-1", live=TradingPermission.AUTONOMOUS)
    assert _took_back(db.log) == []

    db.stored = {**STORED, "level": "autonomous", "agreement_version": agreement_stamp(TradingPermission.AUTONOMOUS)}
    await module.set_trading_permission("user-1", live=TradingPermission.PLAN_FIRST)
    assert _took_back(db.log) == [("refuse_unasked_attempts", LIVE, {"planned": False})]


@pytest.mark.asyncio
async def test_a_paper_level_touches_only_paper(db):
    await module.set_trading_permission("user-1", paper=TradingPermission.NO_TRADING)

    assert _took_back(db.log) == [
        ("refuse_unasked_attempts", ("paper",), {"planned": True}),
        ("refuse_disabled_attempts", ("paper",), {}),
        ("pause_plans", "paper", {}),
    ]
