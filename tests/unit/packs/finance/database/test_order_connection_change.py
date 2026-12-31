"""What a connection change refuses in the order ledger, and what it leaves.

The guard is the contract: a row the relay already let out may be held by the
vendor, so ``dispatched_at`` rides in the statement rather than in a caller, and
the failure has to parse through the reader every order surface draws from.
"""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

from src.packs.finance.database.order_attempts import refuse_attempts_on_connection_change
from src.server.services.brokerage_orders import Failure

ATTEMPT = "11111111-1111-4111-8111-111111111111"
OUT = "22222222-2222-4222-8222-222222222222"


class _Conn:
    """The caller's transaction: the helper writes on it and never opens one.

    One attempt waiting and one out with the vendor come back from the
    statement; only the first is refused.
    """

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple]] = []

    @property
    def sql(self) -> str:
        return self.statements[-1][0]

    @property
    def params(self) -> tuple:
        return self.statements[-1][1]

    @asynccontextmanager
    async def cursor(self, **_kwargs):
        yield self

    async def execute(self, sql, params=None):
        self.statements.append((" ".join(sql.split()), tuple(params or ())))

    async def fetchall(self):
        return [
            {"attempt_id": ATTEMPT, "status": "refused"},
            {"attempt_id": OUT, "status": "submitting"},
        ]


@pytest.mark.asyncio
async def test_only_attempts_no_frame_has_carried_are_refused():
    conn = _Conn()

    refused = await refuse_attempts_on_connection_change("user-1", "ibkr", conn=conn)

    assert refused == [ATTEMPT]
    failure, user_id, server, waiting = (getattr(p, "obj", p) for p in conn.params)
    assert (user_id, server, waiting) == ("user-1", "ibkr", ["proposed", "approved"])
    assert (
        "WHERE user_id = %s AND server = %s AND (status = ANY(%s) "
        "OR (status = 'submitting' AND (dispatched_at IS NULL OR failure IS NULL)))"
    ) in conn.sql
    # Dated and settled the way the lapse is, under a code of its own, but
    # only where no frame is out.
    assert "SET status = CASE WHEN dispatched_at IS NULL THEN 'refused' ELSE status END" in conn.sql
    assert "completed_at = CASE WHEN dispatched_at IS NULL THEN NOW() ELSE completed_at END" in conn.sql
    assert Failure.from_json(failure).code == "connection_changed"


@pytest.mark.asyncio
async def test_a_frame_out_with_the_vendor_is_marked_in_the_same_statement():
    """A frame the vendor holds may run, so it is not refused; if the vendor
    answers it with a question, the reopen refuses it rather than let the
    continuation carry the order under the new login. One statement, so a
    hand-back committing between two could not slip past both."""
    conn = _Conn()

    await refuse_attempts_on_connection_change("user-1", "ibkr", conn=conn)

    assert len(conn.statements) == 1
    assert "failure = %s" in conn.sql
    assert "RETURNING attempt_id, status" in conn.sql


class _Reopen:
    """The ledger's own connection, for the hand-back after a question."""

    def __init__(self, status: str | None) -> None:
        self.status = status
        self.sql = ""
        self.params: dict = {}

    @asynccontextmanager
    async def cursor(self, **_kwargs):
        yield self

    async def execute(self, sql, params=None):
        self.sql = " ".join(sql.split())
        self.params = params

    async def fetchone(self):
        return None if self.status is None else {"status": self.status}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["submitting", "refused", None])
async def test_a_marked_frame_is_refused_at_its_reopen_not_handed_back(status):
    from unittest.mock import patch

    from src.packs.finance.database.order_attempts import reopen_dispatch

    conn = _Reopen(status)

    @asynccontextmanager
    async def _connection():
        yield conn

    with patch("src.packs.finance.database.order_attempts.get_db_connection", _connection):
        assert await reopen_dispatch(ATTEMPT) == status

    assert conn.params == {
        "held": [
            "connection_changed",
            "approval_changed",
            "plan_ended",
            "trading_disabled",
        ],
        "attempt_id": ATTEMPT,
    }
    assert "WHERE attempt_id = %(attempt_id)s AND status = 'submitting' AND dispatched_at IS NOT NULL" in conn.sql
    assert "status = CASE WHEN failure->>'code' = ANY(%(held)s) THEN 'refused' ELSE status END" in conn.sql
