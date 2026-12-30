"""190's workspace bots, pinned.

What the app relies on: ``bots.created_by``, ``llm_model`` and
``reasoning_effort``, nullable ``conversation_threads.bot_member_id`` and
``bot_chat_id``, ``shared_workspaces.bot_makers`` and
``shared_workspaces.bot_outside_calls`` (off by default) added under a bounded lock wait, the makers' check validated outside the
transaction; the one-conversation index replaced by one for a person's bot's
conversation, one per person's private chat and one per group chat, each spelled as the app's predicates spell
them, built CONCURRENTLY before the old one is dropped; and a downgrade that
clears both kinds' marks before the old index comes back.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from typing import get_args
from unittest.mock import MagicMock

import pytest

from src.server.database import shared_workspaces
from src.server.database.conversation import _sql

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _flat(sql) -> str:
    return re.sub(r"\s+", " ", str(sql)).strip()


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "migration_190", _VERSIONS / "190_workspace_bots.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events: list[str] = []
    op = MagicMock()
    op.execute.side_effect = lambda sql: events.append(_flat(sql))
    op.get_context.return_value.autocommit_block.return_value.__enter__ = (
        lambda *_: events.append("<autocommit>")
    )
    op.get_context.return_value.autocommit_block.return_value.__exit__ = (
        lambda *_: events.append("</autocommit>")
    )
    monkeypatch.setattr(module, "op", op)
    return module, events


def test_it_follows_189(migration):
    module, _events = migration
    assert (module.revision, module.down_revision) == ("190", "189")


def test_upgrade_adds_the_columns_under_a_bounded_wait(migration):
    module, events = migration
    module.upgrade()

    start = events.index("SET lock_timeout = 0") - 1
    assert events[start] == "<autocommit>"
    # Each ALTER in a transaction of its own: held together, their locks
    # deadlock with a post's (the locking note).
    bound, commits = "SET LOCAL lock_timeout = '5s'", ["<autocommit>", "</autocommit>"]
    alters = [e for e in events[:start] if e.startswith("ALTER")]
    assert events[:start] == [
        bound, alters[0], *commits, bound, alters[1], *commits, bound, alters[2],
    ]
    assert alters == [
        "ALTER TABLE bots ADD COLUMN IF NOT EXISTS created_by TEXT,"
        " ADD COLUMN IF NOT EXISTS llm_model TEXT, ADD COLUMN IF NOT EXISTS reasoning_effort TEXT",
        "ALTER TABLE conversation_threads ADD COLUMN IF NOT EXISTS bot_member_id VARCHAR(255),"
        " ADD COLUMN IF NOT EXISTS bot_chat_id UUID",
        "ALTER TABLE shared_workspaces"
        " ADD COLUMN IF NOT EXISTS bot_makers TEXT NOT NULL DEFAULT 'members',"
        " ADD COLUMN IF NOT EXISTS bot_outside_calls BOOLEAN NOT NULL DEFAULT false,"
        " DROP CONSTRAINT IF EXISTS ck_shared_workspaces_bot_makers,"
        " ADD CONSTRAINT ck_shared_workspaces_bot_makers"
        " CHECK (bot_makers IN ('members', 'managers')) NOT VALID",
    ]


def test_the_makers_are_the_apps_and_validated_outside_the_transaction(migration):
    module, events = migration
    module.upgrade()

    assert module.BOT_MAKERS == get_args(shared_workspaces.BotMakers)
    assert shared_workspaces.SharedRow.__dataclass_fields__["bot_makers"].default == "members"
    assert shared_workspaces.SharedRow.__dataclass_fields__["bot_outside_calls"].default is False
    validate = events.index(
        "ALTER TABLE shared_workspaces VALIDATE CONSTRAINT ck_shared_workspaces_bot_makers"
    )
    assert events.index("<autocommit>") < events.index("SET lock_timeout = 0") < validate


def test_upgrade_builds_every_index_before_dropping_the_old_one(migration):
    module, events = migration
    module.upgrade()

    calls = events.index(
        "CREATE UNIQUE INDEX CONCURRENTLY uq_threads_bot_calls ON conversation_threads"
        " (bot_id) WHERE bot_role = 'conversation' AND bot_member_id IS NULL AND bot_chat_id IS NULL"
    )
    group_chats = events.index(
        "CREATE UNIQUE INDEX CONCURRENTLY uq_threads_bot_chat ON conversation_threads"
        " (bot_id, bot_chat_id) WHERE bot_role = 'conversation' AND bot_chat_id IS NOT NULL"
    )
    chats = events.index(
        "CREATE UNIQUE INDEX CONCURRENTLY uq_threads_bot_member_chat ON conversation_threads"
        " (bot_id, bot_member_id) WHERE bot_role = 'conversation' AND bot_member_id IS NOT NULL"
    )
    dropped = events.index("DROP INDEX CONCURRENTLY IF EXISTS uq_threads_bot_conversation")
    start = events.index("SET lock_timeout = 0") - 1
    end = events.index("</autocommit>", start)
    assert start < calls < chats < group_chats < dropped < end
    of_chat = events.index(
        "CREATE INDEX CONCURRENTLY idx_threads_bot_chat ON conversation_threads"
        " (bot_chat_id) WHERE bot_chat_id IS NOT NULL"
    )
    assert group_chats < of_chat < dropped
    assert events[of_chat - 1] == "DROP INDEX CONCURRENTLY IF EXISTS idx_threads_bot_chat"
    # A failed build's INVALID index is dropped first, never adopted.
    assert events[calls - 1] == "DROP INDEX CONCURRENTLY IF EXISTS uq_threads_bot_calls"
    assert events[chats - 1] == "DROP INDEX CONCURRENTLY IF EXISTS uq_threads_bot_member_chat"
    assert events[group_chats - 1] == "DROP INDEX CONCURRENTLY IF EXISTS uq_threads_bot_chat"
    # Both timeouts come back however the builds end.
    assert events[end - 2 : end] == ["RESET statement_timeout", "RESET lock_timeout"]


def test_the_apps_predicates_spell_the_indexes(migration):
    module, events = migration
    module.upgrade()
    flat = " ".join(events)

    calls = _sql.conversation_of("b.bot_id")
    assert "t.bot_role = 'conversation'" in calls
    assert "t.bot_member_id IS NULL" in calls and "t.bot_chat_id IS NULL" in calls
    chat = _sql.member_chat_of("b.bot_id", "%s")
    assert "t.bot_role = 'conversation'" in chat and "t.bot_member_id = %s" in chat
    group = _sql.chat_conversation_of("b.bot_id", "%s")
    assert "t.bot_role = 'conversation'" in group and "t.bot_chat_id = %s" in group
    assert "WHERE bot_role = 'conversation' AND bot_member_id IS NULL AND bot_chat_id IS NULL" in flat
    assert "WHERE bot_role = 'conversation' AND bot_chat_id IS NOT NULL" in flat
    assert "WHERE bot_role = 'conversation' AND bot_member_id IS NOT NULL" in flat


def test_downgrade_clears_every_new_conversation_before_the_old_index_returns(migration):
    module, events = migration
    module.downgrade()

    cleared = [
        next(
            n for n, e in enumerate(events)
            if "UPDATE conversation_threads SET bot_id = NULL, bot_role = NULL"
            f" WHERE bot_role = 'conversation' AND {mark} IS NOT NULL AND bot_id IS NOT NULL" in e
            # Skipped by a run that comes back after the column went.
            and f"attname = '{mark}' AND NOT attisdropped" in e
        )
        for mark in ("bot_member_id", "bot_chat_id")
    ]
    rebuilt = events.index(
        "CREATE UNIQUE INDEX CONCURRENTLY uq_threads_bot_conversation ON conversation_threads"
        " (bot_id) WHERE bot_role = 'conversation'"
    )
    assert max(cleared) < rebuilt
    for index in (
        "idx_threads_bot_chat", "uq_threads_bot_chat", "uq_threads_bot_member_chat",
        "uq_threads_bot_calls",
    ):
        assert events.index(f"DROP INDEX CONCURRENTLY IF EXISTS {index}") > rebuilt
    # The drops commit apart, as the ALTERs of the upgrade do.
    drops = [e for e in events if " DROP COLUMN " in e]
    assert events[-1] == drops[-1] and events[-len(drops) - 6] == drops[0]
    assert drops == [
        "ALTER TABLE shared_workspaces DROP COLUMN IF EXISTS bot_outside_calls",
        "ALTER TABLE shared_workspaces DROP COLUMN IF EXISTS bot_makers",
        "ALTER TABLE conversation_threads DROP COLUMN IF EXISTS bot_chat_id",
        "ALTER TABLE conversation_threads DROP COLUMN IF EXISTS bot_member_id",
        "ALTER TABLE bots DROP COLUMN IF EXISTS reasoning_effort",
        "ALTER TABLE bots DROP COLUMN IF EXISTS llm_model",
        "ALTER TABLE bots DROP COLUMN IF EXISTS created_by",
    ]
    assert not any(e.startswith("DELETE") for e in events)
