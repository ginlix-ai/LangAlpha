"""160: both msg_type checks take 'agent' beside 'ptc' and the usage default is
'agent', swapped without holding a write lock through the scan; the downgrade
writes 'agent' rows back before it narrows the checks again."""

from __future__ import annotations

import importlib.util
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_PATH = (
    Path(__file__).resolve().parents[3]
    / "migrations"
    / "versions"
    / "160_msg_type_agent.py"
)
_TABLES = ("conversation_threads", "conversation_usages")
_BEGIN, _COMMIT = "<autocommit>", "</autocommit>"


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location("migration_160", _PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    op = MagicMock()
    monkeypatch.setattr(module, "op", op)
    events: list[str] = []

    @contextmanager
    def autocommit_block():
        events.append(_BEGIN)
        yield
        events.append(_COMMIT)

    def record(sql):
        events.append(" ".join(str(sql).split()))
        return MagicMock(rowcount=0)

    op.get_context.return_value.autocommit_block = autocommit_block
    op.execute.side_effect = record
    op.get_bind.return_value.execute.side_effect = record
    return module, events


def _swap(events: list[str], values: str, default: str) -> None:
    """Both checks re-added NOT VALID with ``values`` and the default set under
    the short lock, then validated once the timeout is lifted."""
    start = events.index("SET lock_timeout = '5s'")
    adds = events[start + 1 : start + 3]
    for add, table in zip(adds, _TABLES):
        name = f"{table}_msg_type_check"
        assert f"DROP CONSTRAINT IF EXISTS {name}, ADD CONSTRAINT {name}" in add
        assert add.endswith(f"CHECK (msg_type IN ({values})) NOT VALID")
    assert events[start + 3] == (
        f"ALTER TABLE conversation_usages ALTER COLUMN msg_type SET DEFAULT '{default}'"
    )
    assert events[start + 4] == "SET lock_timeout = 0"
    assert events[start + 5 : start + 7] == [
        f"ALTER TABLE {table} VALIDATE CONSTRAINT {table}_msg_type_check"
        for table in _TABLES
    ]
    assert events[start + 7 :] == ["RESET lock_timeout", _COMMIT]


def test_the_upgrade_takes_both_spellings_and_defaults_to_agent(migration):
    module, events = migration
    module.upgrade()

    assert events[0] == _BEGIN and events[1] == "SET lock_timeout = '5s'"
    _swap(events, "'agent', 'ptc', 'interrupted', 'task'", "agent")
    assert not any(e.startswith("UPDATE") for e in events)


def test_the_downgrade_writes_rows_back_then_restores_the_narrow_checks(migration):
    module, events = migration
    module.downgrade()

    assert events[0] == _BEGIN
    assert events[1:3] == [
        f"UPDATE {table} SET msg_type = 'ptc' WHERE msg_type = 'agent'"
        for table in _TABLES
    ]
    _swap(events, "'ptc', 'interrupted', 'task'", "ptc")
