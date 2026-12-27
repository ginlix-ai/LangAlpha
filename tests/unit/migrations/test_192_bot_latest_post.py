"""192's bot latest post index, pinned.

What the app relies on: the index the bot list's latest-post probe reads,
built CONCURRENTLY outside the transaction after a drop (so a failed INVALID
build is not adopted), with no lock timeout and a statement timeout that are
both reset however the build ends, and a downgrade that drops it.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.server.services import pack_migrations

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _flat(sql) -> str:
    return re.sub(r"\s+", " ", str(sql)).strip()


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "migration_192", _VERSIONS / "192_bot_latest_post.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events: list[str] = []
    op = MagicMock()
    op.execute.side_effect = lambda sql: events.append(_flat(sql))
    # The autocommit block marks where the statements leave the transaction.
    op.get_context.return_value.autocommit_block.return_value.__enter__.side_effect = (
        lambda: events.append("<autocommit>")
    )
    op.get_context.return_value.autocommit_block.return_value.__exit__.side_effect = (
        lambda *a: events.append("</autocommit>") or False
    )
    monkeypatch.setattr(module, "op", op)
    return module, events


def test_it_follows_191_and_is_the_base_head(migration):
    module, _events = migration
    assert (module.revision, module.down_revision) == ("192", "191")
    assert pack_migrations.BASE_HEAD == "192"


def test_upgrade_builds_the_index_concurrently_in_an_autocommit_block(migration):
    module, events = migration
    module.upgrade()

    assert events[0] == "<autocommit>" and events[-1] == "</autocommit>"
    create = next(e for e in events if e.startswith("CREATE INDEX"))
    assert create == (
        "CREATE INDEX CONCURRENTLY idx_thread_posts_bot_latest"
        " ON thread_posts (bot_id, created_at DESC) WHERE bot_id IS NOT NULL"
    )


def test_upgrade_drops_first_so_a_failed_build_is_not_adopted(migration):
    module, events = migration
    module.upgrade()

    drop = "DROP INDEX CONCURRENTLY IF EXISTS idx_thread_posts_bot_latest"
    assert drop in events
    assert events.index(drop) < next(
        i for i, e in enumerate(events) if e.startswith("CREATE INDEX")
    )
    assert not any("IF NOT EXISTS" in e for e in events if e.startswith("CREATE"))


def test_upgrade_waits_without_a_lock_timeout_under_a_statement_timeout_and_resets_both(
    migration,
):
    module, events = migration
    module.upgrade()

    create = next(i for i, e in enumerate(events) if e.startswith("CREATE INDEX"))
    assert events.index("SET lock_timeout = 0") < create
    assert events.index("SET statement_timeout = '15min'") < create
    assert events[-3:] == ["RESET statement_timeout", "RESET lock_timeout", "</autocommit>"]


def test_the_timeouts_are_reset_when_the_build_fails(migration):
    module, events = migration
    real = module.op.execute.side_effect

    def fail_on_create(sql):
        real(sql)
        if _flat(sql).startswith("CREATE INDEX"):
            raise RuntimeError("build failed")

    module.op.execute.side_effect = fail_on_create
    with pytest.raises(RuntimeError):
        module.upgrade()

    assert events[-3:] == ["RESET statement_timeout", "RESET lock_timeout", "</autocommit>"]


def test_downgrade_drops_the_index_concurrently_if_it_is_there(migration):
    module, events = migration
    module.downgrade()

    assert events == [
        "<autocommit>",
        "DROP INDEX CONCURRENTLY IF EXISTS idx_thread_posts_bot_latest",
        "</autocommit>",
    ]
