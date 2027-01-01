"""071's DDL, pinned as SQL: a plugin's subagents go with its row, and a name
is one user's once."""

from __future__ import annotations

import pytest

from tests.unit.migrations.migration_module import executed, stubbed


@pytest.fixture
def migration(monkeypatch):
    return stubbed(monkeypatch, "071_plugin_subagents.py")


def test_the_rows_cascade_with_their_plugin(migration):
    # CASCADE where the other component tables RESTRICT: a build that never
    # reads this table can still uninstall a plugin that has rows in it.
    module, op = migration
    module.upgrade()
    assert (
        "FOREIGN KEY (user_id, plugin_id) REFERENCES user_plugins(user_id, user_plugin_id) "
        "ON DELETE CASCADE" in executed(op)
    )


def test_a_name_is_one_users_once(migration):
    module, op = migration
    module.upgrade()
    assert "CONSTRAINT uq_plugin_subagents_user_name UNIQUE (user_id, name)" in executed(op)
