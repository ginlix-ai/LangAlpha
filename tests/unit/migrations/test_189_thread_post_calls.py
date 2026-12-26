"""189's call rows, pinned.

What the app relies on: one row per post and bot in the post's order, the
same cap as the model, both foreign keys cascading, the index a bot's calls
in a chat are found by, every post that named a bot carried over, and, for
the release the previous build still runs beside this one, a trigger that
gives a post it writes its call row. The tables themselves are proven
against Postgres in ``tests/integration/test_bot_seats_posts_db.py``.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.server.models.thread_post import CALLS_MAX

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _flat(sql) -> str:
    return re.sub(r"\s+", " ", str(sql)).strip()


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "migration_189", _VERSIONS / "189_thread_post_calls.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events: list[str] = []
    op = MagicMock()
    op.execute.side_effect = lambda sql: events.append(_flat(sql))
    monkeypatch.setattr(module, "op", op)
    return module, events


def test_it_follows_188(migration):
    module, _events = migration
    assert (module.revision, module.down_revision) == ("189", "188")


def test_a_call_is_one_row_per_post_and_bot_capped_as_the_model_is(migration):
    module, events = migration
    module.upgrade()

    table = next(e for e in events if e.startswith("CREATE TABLE IF NOT EXISTS thread_post_calls"))
    assert "post_id UUID NOT NULL REFERENCES thread_posts(post_id) ON DELETE CASCADE" in table
    assert "bot_id UUID NOT NULL REFERENCES bots(bot_id) ON DELETE CASCADE" in table
    assert f"CHECK (ordinal BETWEEN 0 AND {CALLS_MAX - 1})" in table
    assert "PRIMARY KEY (post_id, bot_id)" in table
    assert "UNIQUE (post_id, ordinal)" in table
    assert module.CALLS_MAX == CALLS_MAX
    assert (
        "CREATE INDEX IF NOT EXISTS idx_thread_post_calls_bot ON thread_post_calls (bot_id, thread_id)"
    ) in events


def test_the_mirror_goes_up_before_the_backfill(migration):
    """So a post the previous build writes while this runs is not missed."""
    module, events = migration
    module.upgrade()

    trigger = next(i for i, e in enumerate(events) if e.startswith("CREATE TRIGGER"))
    backfill = next(i for i, e in enumerate(events) if e.startswith("INSERT INTO thread_post_calls"))
    assert trigger < backfill
    assert "AFTER INSERT ON thread_posts FOR EACH ROW WHEN (NEW.to_bot_id IS NOT NULL)" in events[trigger]
    assert "SELECT post_id, to_bot_id, thread_id, 0 FROM thread_posts WHERE to_bot_id IS NOT NULL" in (
        events[backfill]
    )
    assert "ON CONFLICT DO NOTHING" in events[backfill]


def test_downgrade_drops_the_trigger_then_the_table(migration):
    module, events = migration
    module.downgrade()

    assert events[1:] == [
        "DROP TRIGGER IF EXISTS thread_post_calls_from_to_bot ON thread_posts",
        "DROP FUNCTION IF EXISTS thread_post_calls_from_to_bot()",
        "DROP TABLE IF EXISTS thread_post_calls",
    ]


def _with_commits(module, events: list[str]) -> None:
    """Record each autocommit block, which commits the run's transaction, as
    a ``COMMIT`` among the statements."""
    from contextlib import contextmanager

    @contextmanager
    def block():
        events.append("COMMIT")
        yield

    module.op.get_context.return_value.autocommit_block = block


def test_it_commits_before_190_locks_bots(migration):
    """Its locks on ``thread_posts`` and ``bots`` held on into 190's ALTER of
    ``bots`` would meet the previous build's post write in the other order."""
    module, events = migration
    _with_commits(module, events)
    module.upgrade()
    assert events[-1] == "COMMIT"
    assert events[-2].startswith("INSERT INTO thread_post_calls")


def test_its_downgrade_commits_190s_first(migration):
    module, events = migration
    _with_commits(module, events)
    module.downgrade()
    assert events[0] == "COMMIT"
    assert events[1] == "SET LOCAL lock_timeout = '5s'"
