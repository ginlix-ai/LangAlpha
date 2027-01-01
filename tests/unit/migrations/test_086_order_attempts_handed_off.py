"""086 added ``handed_off`` to the ``order_attempts`` status CHECK.

094 is the migration that last wrote the CHECK, and its test holds it to
``AttemptStatus``; this one holds 086 to the list 094 starts from. The CHECK
goes in NOT VALID and is validated after the migration's transaction commits: a
plain ADD CONSTRAINT scans the whole ledger under the lock every order write
waits on. 094 does the same, so that rule is held for both here.
"""

from __future__ import annotations

import re

import pytest

from tests.unit.migrations.migration_module import BEGIN, COMMIT, load, mark_autocommit, recorded

_FILE = "086_order_attempts_handed_off.py"
_VALIDATE = (
    "ALTER TABLE order_attempts VALIDATE CONSTRAINT order_attempts_status_check"
)


@pytest.fixture
def migration(monkeypatch):
    return recorded(monkeypatch, _FILE)


def _find(events: list[str], prefix: str) -> int:
    return next(i for i, e in enumerate(events) if e.startswith(prefix))


def _alter(events: list[str]) -> int:
    return next(i for i, e in enumerate(events) if "ADD CONSTRAINT" in e)


def _allowed(statement: str) -> set[str]:
    match = re.search(r"CHECK \(status IN \(([^)]*)\)\) NOT VALID", statement)
    assert match, statement
    return set(re.findall(r"'([a-z_]+)'", match.group(1)))


def test_the_check_constraint_names_every_status_094_starts_from(migration):
    module, events = migration
    latest = load("094_order_attempts_expired.py")

    module.upgrade()

    assert _allowed(events[_alter(events)]) == set(latest._BEFORE)


def test_the_downgrade_restores_exactly_what_043_allowed(migration):
    module, events = migration
    original = load("043_order_attempts.py")

    module.downgrade()

    restored = _allowed(events[_alter(events)])
    assert restored == set(original._STATUSES)
    assert "handed_off" not in restored


@pytest.mark.parametrize("filename", [_FILE, "094_order_attempts_expired.py"])
@pytest.mark.parametrize("step", ["upgrade", "downgrade"])
def test_the_check_is_validated_outside_the_lock_that_adds_it(monkeypatch, filename, step):
    module, events = recorded(monkeypatch, filename)
    mark_autocommit(module, events)

    getattr(module, step)()

    alter = _alter(events)
    assert events.count(BEGIN) == 1
    begin, commit = events.index(BEGIN), events.index(COMMIT)
    # The ALTER waits at most 5s for ACCESS EXCLUSIVE, inside the transaction.
    assert events[0] == "SET LOCAL lock_timeout = '5s'"
    assert alter < begin
    assert "DROP CONSTRAINT IF EXISTS order_attempts_status_check" in events[alter]
    # The scan blocks no reads or writes, so it runs after commit with no cap.
    assert events[begin + 1 : commit] == ["SET lock_timeout = 0", _VALIDATE]
    assert commit == len(events) - 1


def test_unlisted_at_comes_and_goes_with_the_state(migration):
    module, events = migration

    module.upgrade()
    # Nullable, no default: NULL is an order last seen listed.
    assert "ADD COLUMN IF NOT EXISTS unlisted_at TIMESTAMPTZ," in events[_alter(events)]

    events.clear()
    module.downgrade()
    assert "DROP COLUMN IF EXISTS unlisted_at," in events[_alter(events)]


def test_the_downgrade_reopens_handed_off_rows_before_the_check_refuses_them(
    migration,
):
    module, events = migration

    module.downgrade()

    reopen = _find(events, "UPDATE")
    check = _alter(events)
    assert reopen < check
    assert "SET status = 'submitted', completed_at = NULL" in events[reopen]
    assert "WHERE status = 'handed_off'" in events[reopen]
    assert "'handed_off'" not in events[check]
