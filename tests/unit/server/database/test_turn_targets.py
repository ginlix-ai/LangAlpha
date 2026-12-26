"""``turn_targets``' reads with the database replaced: a command's filed run
is read by its id within its thread."""

from __future__ import annotations

from contextlib import asynccontextmanager
import pytest

from src.server.database import turn_targets

CHAT = "b2200000-0000-4000-8000-0000000000aa"
RUN = "66666666-6666-4666-8666-666666666666"


class Db:
    """One cursor answering ``row`` to every read, noting each statement."""

    def __init__(self, row=None) -> None:
        self.row = row
        self.reads: list[tuple[str, object]] = []

    @asynccontextmanager
    async def connection(self):
        db = self

        class Cursor:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

            async def execute(self, sql, params):
                db.reads.append((sql, params))

            async def fetchone(self):
                return db.row

        class Conn:
            def cursor(self):
                return Cursor()

        yield Conn()


@pytest.fixture
def db(monkeypatch) -> Db:
    found = Db()
    monkeypatch.setattr(turn_targets, "get_db_connection", found.connection)
    return found


@pytest.mark.asyncio
async def test_a_filed_run_is_read_within_its_thread(db):
    db.row = ("in_progress", None, "u-caller")

    run = await turn_targets.filed_run(CHAT, RUN)

    assert run == {"status": "in_progress", "metadata": {}, "user_id": "u-caller"}
    sql, params = db.reads[0]
    assert params == (RUN, CHAT)
    assert "conversation_thread_id = %s::uuid" in sql


@pytest.mark.asyncio
@pytest.mark.parametrize(("thread", "run"), [("not-a-uuid", RUN), (CHAT, "run-1")])
async def test_a_malformed_filing_reads_nothing(db, thread, run):
    assert await turn_targets.filed_run(thread, run) is None
    assert db.reads == []
