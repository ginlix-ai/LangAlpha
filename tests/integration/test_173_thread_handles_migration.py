"""173 and the handle writer against real PostgreSQL, on data the schema allows.

``conversation_threads.created_by`` has no foreign key (141), so a thread in a
shared workspace keeps naming a starter whose account was deleted (146), while
``thread_handles.user_id`` does. Such a thread's handle is filed under the
workspace's owner, its holder, and still resolves for a member who may see
the thread. The backfill also survives a thread or a starter deleted between
its read and its write, words more crowded than its draws, and a thread lock
held past its lock timeout.
"""

from __future__ import annotations

import importlib.util
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

from tests.integration.test_117_legacy_annotations_to_layers_migration import _alembic
from tests.integration.test_141_shared_workspaces_migration import scratch  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_VERSIONS = Path(__file__).resolve().parents[2] / "migrations" / "versions"

MAYA = "u-173-maya"
#: A starter whose account is gone: in ``created_by``, with no ``users`` row.
GONE = "u-173-gone"


def _migration():
    spec = importlib.util.spec_from_file_location("migration_173", _VERSIONS / "173_thread_handles.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def _seed(c) -> dict[str, str]:
    """Maya, a shared workspace she is a member of (owned by its holder) and
    a personal one of hers: the ids by name."""
    shared_ws, own_ws = str(uuid.uuid4()), str(uuid.uuid4())
    holder = f"shared-{shared_ws}"
    await c.execute("INSERT INTO users (user_id) VALUES (%s)", (MAYA,))
    await c.execute(
        "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", (holder,)
    )
    for ws, owner in ((shared_ws, holder), (own_ws, MAYA)):
        await c.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status)"
            " VALUES (%s, %s, %s, 'running')",
            (ws, owner, ws[:8]),
        )
    await c.execute(
        "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, everyone, created_by)"
        " VALUES (%s, %s, 'org', true, %s)",
        (shared_ws, holder, MAYA),
    )
    return {"shared": shared_ws, "own": own_ws, "holder": holder}


async def _thread(c, ws: str, title: str | None, starter: str | None, *, shared: bool = True) -> str:
    thread_id = str(uuid.uuid4())
    index = (await (await c.execute("SELECT count(*) FROM conversation_threads")).fetchone())[0]
    await c.execute(
        "INSERT INTO conversation_threads"
        " (conversation_thread_id, workspace_id, current_status, thread_index, title, created_by,"
        "  workspace_shared_at)"
        " VALUES (%s, %s, 'completed', %s, %s, %s, CASE WHEN %s THEN NOW() END)",
        (thread_id, ws, index, title, starter, shared and starter is not None),
    )
    return thread_id


async def _filed(c) -> dict[str, tuple[str, str]]:
    """Each thread's current handle and whose it is filed under."""
    rows = await (
        await c.execute(
            "SELECT thread_id::text, user_id, handle FROM thread_handles WHERE is_current"
        )
    ).fetchall()
    return {r[0]: (r[1], r[2]) for r in rows}


@asynccontextmanager
async def _pool_on(uri: str):
    """``pool.get_db_connection`` on the scratch database, for the app's
    reads and writes."""
    from unittest.mock import patch

    @asynccontextmanager
    async def connection(conn=None):
        if conn is not None:
            yield conn
            return
        async with await psycopg.AsyncConnection.connect(uri, autocommit=True) as owned:
            yield owned

    with patch("src.server.database.pool.get_db_connection", connection):
        yield


async def test_a_thread_whose_starter_is_gone_gets_its_holders_handle(scratch):  # noqa: F811
    await _alembic(scratch, "upgrade", "172")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed(c)
        gone = await _thread(c, ids["shared"], "NVDA gross margins", GONE)
        gone_private = await _thread(c, ids["shared"], "HBM pricing", GONE, shared=False)
        maya = await _thread(c, ids["shared"], "TSMC capex", MAYA)
        own = await _thread(c, ids["own"], "早盘简报", None)

    # Before the fix this raised a foreign-key violation on ``gone``, every
    # time it was run.
    await _alembic(scratch, "upgrade", "173")

    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        filed = await _filed(c)
    assert {t: user for t, (user, _h) in filed.items()} == {
        gone: ids["holder"],
        gone_private: ids["holder"],
        maya: MAYA,
        own: MAYA,
    }
    assert filed[gone][1].startswith("nvda-gross-margins-")
    assert filed[own][1].startswith("thread-")

    from src.server.database import thread_handles as db

    async with _pool_on(scratch):
        # A member who may see the thread resolves the holder's handle.
        rows = await db.visible(MAYA, shared_workspace_ids=[ids["shared"]], handle=filed[gone][1])
        assert [(r["thread_id"], r["own"]) for r in rows] == [(gone, False)]
        # A private thread of a gone starter is no one's to see, by handle or id.
        assert await db.visible(MAYA, shared_workspace_ids=[ids["shared"]], handle=filed[gone_private][1]) == []

    # Run again, it writes nothing.
    with _engine(scratch).connect() as bind:
        assert _migration().backfill(bind)["read"] == 0
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert await _filed(c) == filed


async def test_the_app_writer_files_a_gone_starters_thread_under_the_holder(scratch):  # noqa: F811
    await _alembic(scratch, "upgrade", "173")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed(c)
        gone = await _thread(c, ids["shared"], "NVDA gross margins", GONE)
        maya = await _thread(c, ids["shared"], "TSMC capex", MAYA)

    from src.server.database import thread_handles as db
    from src.server.services import thread_handles as service

    async with _pool_on(scratch):
        # Before the fix this raised a foreign-key violation.
        handle = await db.write(gone, "nvda-margins", service._draw)
        assert handle and handle.startswith("nvda-margins-")
        assert await db.write(maya, None, service._draw)
        rows = await db.visible(MAYA, shared_workspace_ids=[ids["shared"]], handle=handle)
        assert [r["thread_id"] for r in rows] == [gone]

    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        filed = await _filed(c)
        assert filed[gone] == (ids["holder"], handle)
        assert filed[maya][0] == MAYA
        # Once Maya's account goes, her handles go with it; the thread is
        # drawn a new one under the holder.
        await c.execute("DELETE FROM users WHERE user_id = %s", (MAYA,))
    async with _pool_on(scratch):
        again = await db.write(maya, "tsmc-capex", service._draw)
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert (await _filed(c))[maya] == (ids["holder"], again)


class _Between:
    """A bind that runs ``between`` once, after the first batch's read and
    before its write, as another session would."""

    def __init__(self, bind, between):
        self._bind, self._between, self._done = bind, between, False

    def execute(self, statement, params=None):
        if not self._done and "INSERT INTO thread_handles" in str(statement):
            self._done = True
            self._between()
        return self._bind.execute(statement, params)


def _engine(uri: str):
    """Autocommit, as inside the migration's autocommit block; no pool, so
    no connection outlives its block to keep the scratch database open."""
    return create_engine(
        uri.replace("postgresql://", "postgresql+psycopg://", 1),
        isolation_level="AUTOCOMMIT",
        poolclass=NullPool,
    )


async def test_the_backfill_skips_what_goes_between_its_read_and_its_write(scratch):  # noqa: F811
    await _alembic(scratch, "upgrade", "173")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed(c)
        lee = "u-173-lee"
        await c.execute("INSERT INTO users (user_id) VALUES (%s)", (lee,))
        deleted = await _thread(c, ids["shared"], "Deleted meanwhile", MAYA)
        lees = await _thread(c, ids["shared"], "Lee leaves meanwhile", lee)
        crowded = [await _thread(c, ids["own"], f"Same words {i}", MAYA) for i in range(3)]

    module = _migration()
    # Every draw of these words is the same handle: one thread takes it and
    # the others run out of draws, which leaves them unhandled, not an error.
    module.draw = lambda words, attempt: f"{words or 'thread'}-1000"

    def between():
        with _engine(scratch).connect() as other:
            other.execute(text("DELETE FROM conversation_threads WHERE conversation_thread_id = :t"), {"t": deleted})
            other.execute(text("DELETE FROM users WHERE user_id = :u"), {"u": lee})

    with _engine(scratch).connect() as bind:
        done = module.backfill(_Between(bind, between))
    assert (done["read"], done["given"], done["crowded"]) == (5, 2, 2)
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        filed = await _filed(c)
    assert deleted not in filed
    assert filed[lees] == (ids["holder"], "lee-leaves-meanwhile-1000")
    assert sum(t in filed for t in crowded) == 1


async def test_a_batch_that_times_out_on_a_lock_is_tried_again(scratch, monkeypatch):  # noqa: F811
    await _alembic(scratch, "upgrade", "173")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed(c)
        thread = await _thread(c, ids["own"], "Locked a while", MAYA)

    module = _migration()
    monkeypatch.setattr(module, "_LOCK_TIMEOUT", "200ms")
    held = threading.Event()

    def hold(seconds: float) -> None:
        with _engine(scratch).connect() as other:
            other.execute(text("SELECT pg_advisory_lock(:k)"), {"k": module._lock_key(thread)})
            held.set()
            time.sleep(seconds)
            other.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": module._lock_key(thread)})

    # Held past one timeout but not past every try: the batch lands.
    holder = threading.Thread(target=hold, args=(0.3,))
    holder.start()
    held.wait()
    with _engine(scratch).connect() as bind:
        done = module.backfill(bind)
        # The session's timeouts are back to their defaults afterwards.
        assert bind.execute(text("SHOW lock_timeout")).scalar() == "0"
        assert bind.execute(text("SHOW statement_timeout")).scalar() == "0"
    holder.join()
    assert done["given"] == 1

    # Held past every try: the migration fails, naming the lock, and a rerun
    # continues from what is left.
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        await c.execute("DELETE FROM thread_handles")
    held.clear()
    holder = threading.Thread(target=hold, args=(3.0,))
    holder.start()
    held.wait()
    with _engine(scratch).connect() as bind, pytest.raises(Exception, match="lock timeout"):
        module.backfill(bind)
    holder.join()
    with _engine(scratch).connect() as bind:
        assert module.backfill(bind)["given"] == 1


async def test_a_listings_handles_are_read_together_the_callers_own_first(scratch):  # noqa: F811
    """What ``reaching`` rests on: a handle two people drew names the
    caller's own thread, and one two others drew names neither."""
    await _alembic(scratch, "upgrade", "173")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed(c)
        await c.execute("INSERT INTO users (user_id) VALUES ('u-173-ben')")
        gone = await _thread(c, ids["shared"], "Capex", GONE)
        mine = await _thread(c, ids["own"], "Capex", None)
        bens = await _thread(c, ids["shared"], "Notes", "u-173-ben")
        alone = await _thread(c, ids["shared"], "HBM pricing", GONE)
        hidden = await _thread(c, ids["shared"], "Capex", "u-173-ben", shared=False)

    from unittest.mock import AsyncMock, patch

    from src.server.database import thread_handles as db
    from src.server.services import thread_handles as service

    def drawn(handle: str):
        return lambda words, attempt: handle

    async with _pool_on(scratch):
        # ``capex-1111`` is the holder's for ``gone`` and Maya's own for ``mine``;
        # ``notes-2222`` is the holder's for ``alone`` and Ben's for ``bens``.
        assert await db.write(gone, "capex", drawn("capex-1111")) == "capex-1111"
        assert await db.write(mine, "capex", drawn("capex-1111")) == "capex-1111"
        assert await db.write(alone, "notes", drawn("notes-2222")) == "notes-2222"
        assert await db.write(bens, "notes", drawn("notes-2222")) == "notes-2222"
        assert await db.write(hidden, "hbm", drawn("hbm-3333")) == "hbm-3333"

        held = await db.holders(
            MAYA,
            shared_workspace_ids=[ids["shared"]],
            handles=["capex-1111", "notes-2222", "hbm-3333", "none-0000"],
        )
        assert {h: [(r["thread_id"], r["own"]) for r in rows] for h, rows in held.items()} == {
            "capex-1111": [(mine, True), (gone, False)],
            "notes-2222": sorted([(alone, False), (bens, False)]),
        }

        reach = type("Reach", (), {"workspace_ids": frozenset({ids["shared"]})})()
        with patch(
            "src.server.services.shared_workspaces.feed.reach_of", AsyncMock(return_value=reach)
        ):
            # Only her own thread is reached by a handle; the rest go by id.
            assert await service.reaching(
                MAYA,
                {gone: "capex-1111", mine: "Capex-1111", alone: "notes-2222", bens: "notes-2222"},
            ) == {mine}
            assert await service.reaching(MAYA, {gone: gone}) == set()

