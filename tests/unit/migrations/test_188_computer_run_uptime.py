"""188 adds two nullable columns the previous build never names."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"
_NEW_COLUMNS = ("seen_up_at", "first_ended_at")


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "migration_188", _VERSIONS / "188_computer_run_uptime.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events: list[str] = []
    op = MagicMock()
    op.execute.side_effect = lambda sql: events.append(" ".join(str(sql).split()))
    monkeypatch.setattr(module, "op", op)
    return module, events


def test_the_upgrade_adds_nullable_columns_and_fills_nothing(migration):
    module, events = migration
    assert (module.revision, module.down_revision) == ("188", "187")

    module.upgrade()

    lock, alter = events
    assert lock == "SET LOCAL lock_timeout = '5s'"
    assert all(f"ADD COLUMN IF NOT EXISTS {c} TIMESTAMPTZ" in alter for c in _NEW_COLUMNS)
    assert "NOT NULL" not in alter and "DEFAULT" not in alter


def test_the_downgrade_drops_only_what_the_upgrade_added(migration):
    module, events = migration

    module.downgrade()

    _lock, alter = events
    assert all(f"DROP COLUMN IF EXISTS {c}" in alter for c in _NEW_COLUMNS)
    assert alter.count("DROP") == len(_NEW_COLUMNS)
