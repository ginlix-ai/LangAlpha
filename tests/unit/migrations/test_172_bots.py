"""172's bot marks on threads, pinned.

The app finds a bot's conversation by ``_sql.bot_conversation``, which the
unique index serves only while its predicate is the same text, and writes
the roles the check allows. The marks themselves are proven against
Postgres in ``tests/integration/test_bots_db.py``.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.server.database.conversation import _sql

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _flat(sql) -> str:
    return re.sub(r"\s+", " ", str(sql)).strip()


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location("migration_172", _VERSIONS / "172_bots.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events: list[str] = []
    op = MagicMock()
    op.execute.side_effect = lambda sql: events.append(_flat(sql))
    monkeypatch.setattr(module, "op", op)
    return module, events


def test_it_follows_171(migration):
    module, _events = migration
    assert (module.revision, module.down_revision) == ("172", "171")


def test_a_workspace_delete_finds_its_bots_by_index(migration):
    module, events = migration
    module.upgrade()

    index = (
        "CREATE INDEX IF NOT EXISTS idx_bots_workspace ON bots (workspace_id)"
        " WHERE workspace_id IS NOT NULL"
    )
    # In the schema transaction, as the table is new: nothing to build online.
    assert events.index(index) < events.index("SET lock_timeout = 0")


def test_one_conversation_per_bot_is_an_index_the_apps_predicate_reads(migration):
    module, events = migration
    module.upgrade()

    index = next(e for e in events if e.startswith("CREATE UNIQUE INDEX CONCURRENTLY"))
    assert index == (
        "CREATE UNIQUE INDEX CONCURRENTLY uq_threads_bot_conversation"
        " ON conversation_threads (bot_id) WHERE " + _sql.bot_conversation("t").removeprefix("t.")
    )
    # A failed build's INVALID index is dropped first, never adopted.
    assert events.index("DROP INDEX CONCURRENTLY IF EXISTS uq_threads_bot_conversation") < (
        events.index(index)
    )


def test_the_roles_the_check_allows_are_the_ones_the_app_writes(migration):
    module, events = migration
    module.upgrade()

    alter = next(e for e in events if e.startswith("ALTER TABLE conversation_threads ADD"))
    assert (
        "ADD CONSTRAINT ck_threads_bot_role CHECK ( COALESCE(bot_role IN "
        f"('{_sql.BOT_CONVERSATION}', '{_sql.BOT_WORK}'), bot_id IS NULL) ) NOT VALID"
    ) in alter
    assert "REFERENCES bots(bot_id) ON DELETE SET NULL NOT VALID" in alter
    validated = [e for e in events if "VALIDATE CONSTRAINT" in e]
    assert [v.rsplit(" ", 1)[1] for v in validated] == ["fk_threads_bot", "ck_threads_bot_role"]
    assert not any("bot_conversations" in e for e in events)


def test_the_downgrade_drops_both_marks_then_the_bots(migration):
    module, events = migration
    module.downgrade()

    assert events[1:] == [
        "ALTER TABLE conversation_threads DROP COLUMN IF EXISTS bot_role,"
        " DROP COLUMN IF EXISTS bot_id",
        "DROP INDEX IF EXISTS idx_bots_workspace",
        "DROP TABLE IF EXISTS bots",
    ]
