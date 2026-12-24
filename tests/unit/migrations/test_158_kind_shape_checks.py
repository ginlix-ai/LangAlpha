"""158: the kind checks take a shape, swapped without holding a write lock
through the scan, and the downgrade will not narrow them back over a row a
pack wrote, nor delete it."""

from __future__ import annotations

import importlib.util
import re
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_PATH = (
    Path(__file__).resolve().parents[3]
    / "migrations"
    / "versions"
    / "158_kind_shape_checks.py"
)
_NAMES = (
    "wakeups_kind_check",
    "automations_trigger_type_check",
    "conversation_queries_type_check",
)
_BEGIN, _COMMIT = "<autocommit>", "</autocommit>"


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location("migration_158", _PATH)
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

    op.get_context.return_value.autocommit_block = autocommit_block
    op.execute.side_effect = lambda sql: events.append(" ".join(str(sql).split()))
    return module, op, events


def _outside(op, *counts: int) -> None:
    op.get_bind.return_value.execute.return_value.one.return_value = counts


def _swap_order(events: list[str], check: str) -> None:
    """Each check is added NOT VALID under the short lock, and validated
    only after the timeout is lifted, all outside the migration's transaction."""
    assert events[0] == _BEGIN and events[-1] == _COMMIT
    assert events[1] == "SET lock_timeout = '5s'"
    adds = events[2:5]
    for add, name in zip(adds, _NAMES):
        # Re-runnable after an abort between the add and the validation.
        assert f"DROP CONSTRAINT IF EXISTS {name}, ADD CONSTRAINT {name}" in add
        assert add.endswith("NOT VALID")
        assert re.search(check, add), add
    assert events[5] == "SET lock_timeout = 0"
    assert [e.split()[-1] for e in events[6:9]] == list(_NAMES)
    assert all("VALIDATE CONSTRAINT" in e for e in events[6:9])
    assert events[9:] == ["RESET lock_timeout", _COMMIT]


def test_the_upgrade_swaps_each_list_for_the_shape(migration):
    module, _op, events = migration
    module.upgrade()
    _swap_order(events, re.escape("~ '^[a-z][a-z0-9_]*$') NOT VALID"))
    assert "kind ~" in events[2] and "trigger_type ~" in events[3] and "type ~" in events[4]
    assert not any(" IN (" in e for e in events)


def test_the_downgrade_puts_back_the_lists_157_left(migration):
    module, op, events = migration
    _outside(op, 0, 0, 0)
    module.downgrade()
    _swap_order(events, r"CHECK \(\w+ IN \(")
    assert "CHECK (kind IN ('at', 'cron', 'price', 'order'))" in events[2]
    assert "CHECK (trigger_type IN ('cron', 'once', 'price'))" in events[3]
    assert (
        "CHECK (type IN ('initial', 'follow_up', 'resume_feedback', 'regenerate', "
        "'steering', 'system', 'market_target', 'wakeup'))"
    ) in events[4]


def test_the_downgrade_refuses_over_a_row_outside_the_lists_and_deletes_nothing(migration):
    module, op, events = migration
    _outside(op, 2, 0, 5)

    with pytest.raises(RuntimeError) as e:
        module.downgrade()

    message = str(e.value)
    assert "2 wakeups row(s) whose kind is not one of 'at', 'cron', 'price', 'order'" in message
    assert "5 conversation_queries row(s) whose type" in message
    assert "automations" not in message
    assert "Delete or retype them" in message
    # Nothing ran: no check narrowed, no row touched.
    assert events == []
    op.execute.assert_not_called()


def test_the_guard_counts_what_the_old_lists_refuse(migration):
    module, op, _events = migration
    _outside(op, 0, 0, 0)
    module.downgrade()

    [call] = op.get_bind.return_value.execute.call_args_list
    sql = " ".join(str(call.args[0]).split())
    assert sql == " ".join(module.OUTSIDE_SQL.split())
    assert "FROM wakeups WHERE kind NOT IN ('at', 'cron', 'price', 'order')" in sql
    assert "FROM automations WHERE trigger_type NOT IN ('cron', 'once', 'price')" in sql
    assert "FROM conversation_queries WHERE type NOT IN ('initial'," in sql
