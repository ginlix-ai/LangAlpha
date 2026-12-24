"""The read an upload's cleanup decides by waits out a write still settling
on the bot's row, and reads only the person's own bot."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import patch

import pytest

from src.server.database import bots as bots_db

pytestmark = pytest.mark.asyncio


class _Cur:
    def __init__(self, row):
        self.row, self.calls = row, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params):
        self.calls.append((sql, params))

    async def fetchone(self):
        return self.row


def _db(row):
    cur = _Cur(row)

    class _Conn:
        def cursor(self, **_):
            return cur

    @asynccontextmanager
    async def connection(conn=None):
        yield _Conn()

    return cur, patch.object(bots_db.pool, "get_db_connection", connection)


async def test_the_look_is_read_under_the_rows_share_lock_for_its_owner():
    look = {"kind": "photo", "url": "https://cdn/p.png"}
    cur, db = _db((look,))
    with db:
        assert await bots_db.get_bot_look_locked("bot-1", "user-1") == look
    ((sql, params),) = cur.calls
    assert sql.rstrip().endswith("FOR SHARE")
    assert "user_id = %s" in sql and params == ("bot-1", "user-1")


async def test_a_bot_gone_has_no_look():
    _, db = _db(None)
    with db:
        assert await bots_db.get_bot_look_locked("bot-1", "user-1") is None
