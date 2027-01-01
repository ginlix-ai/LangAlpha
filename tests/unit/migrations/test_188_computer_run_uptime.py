"""188 adds two nullable columns the previous build never names."""

from __future__ import annotations

import pytest

from tests.unit.migrations.migration_module import recorded

_NEW_COLUMNS = ("seen_up_at", "first_ended_at")


@pytest.fixture
def migration(monkeypatch):
    return recorded(monkeypatch, "188_computer_run_uptime.py")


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
