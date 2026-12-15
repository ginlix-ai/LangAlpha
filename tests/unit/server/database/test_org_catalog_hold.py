"""Holding a catalog item for a change: the row lock is taken in one
statement and the writer's standing read in the next. Under READ COMMITTED
a statement that waited for the lock reads other tables as they were before
the wait, so a maintainer removed meanwhile would still count were the two
one statement."""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

from src.server.database import org_catalog as db


class _Cursor:
    def __init__(self) -> None:
        self.sql: list[str] = []
        self._rows = [{"item_id": "item-1"}, {"item_id": "item-1", "maintainer": True}]

    async def execute(self, sql, params=None):
        self.sql.append(" ".join(sql.split()))

    async def fetchone(self):
        return self._rows.pop(0)


class _Conn:
    def __init__(self) -> None:
        self.cur = _Cursor()

    @asynccontextmanager
    async def transaction(self):
        yield

    @asynccontextmanager
    async def cursor(self, **_):
        yield self.cur


@pytest.mark.asyncio
async def test_the_lock_and_the_writers_standing_are_two_statements(monkeypatch):
    conn = _Conn()

    @asynccontextmanager
    async def get_db_connection(c=None):
        yield conn

    monkeypatch.setattr(db, "get_db_connection", get_db_connection)

    async with db.write_item("item-1", "org-a", user_id="u-1") as tx:
        assert tx.item["maintainer"] is True

    lock, read = conn.cur.sql
    assert "FOR UPDATE" in lock and "org_catalog_maintainers" not in lock
    assert "org_catalog_maintainers" in read and "FOR UPDATE" not in read
