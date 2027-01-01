"""094 added ``expired`` to the ``order_attempts`` status CHECK, a copy of ``AttemptStatus``.

094 is the migration that last wrote the CHECK. A state added to the enum
without a migration surfaces as a constraint violation on the order path, where
a failed write strands the attempt in ``submitting``; the next migration that
writes the CHECK moves this test's enum assertion to its own.
"""

from __future__ import annotations

import pytest

from src.server.services.brokerage_orders.models import AttemptStatus
from tests.unit.migrations.migration_module import load, recorded
from tests.unit.migrations.test_086_order_attempts_handed_off import _allowed, _alter


@pytest.fixture
def migration(monkeypatch):
    return recorded(monkeypatch, "094_order_attempts_expired.py")


def test_the_check_constraint_names_every_attempt_status(migration):
    module, events = migration

    module.upgrade()

    assert _allowed(events[_alter(events)]) == {s.value for s in AttemptStatus}


def test_the_downgrade_restores_exactly_what_086_allowed(migration):
    module, events = migration
    previous = load("086_order_attempts_handed_off.py")

    module.downgrade()

    restored = _allowed(events[_alter(events)])
    assert restored == set(previous._STATUSES)
    assert "expired" not in restored


def test_the_downgrade_reopens_expired_rows_before_the_check_refuses_them(
    migration,
):
    module, events = migration

    module.downgrade()

    reopen = next(i for i, e in enumerate(events) if e.startswith("UPDATE"))
    check = _alter(events)
    assert reopen < check
    assert "SET status = 'submitted', completed_at = NULL" in events[reopen]
    assert "WHERE status = 'expired'" in events[reopen]
    assert "'expired'" not in events[check]
