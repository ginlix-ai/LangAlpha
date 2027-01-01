"""191's call refusals, pinned.

What the app relies on: a nullable JSONB column that rewrites no row, its
shape check added NOT VALID so no scan runs under the ALTER's lock and then
validated outside the transaction, statements that may run again, and a
downgrade that drops the column.
"""

from __future__ import annotations

import pytest

from tests.unit.migrations.migration_module import recorded


@pytest.fixture
def migration(monkeypatch):
    return recorded(monkeypatch, "191_call_refusals.py")


def test_upgrade_waits_a_bounded_time_for_its_lock(migration):
    module, events = migration
    module.upgrade()

    assert events[0] == "SET LOCAL lock_timeout = '5s'"
    assert events.index(events[0]) < next(
        i for i, e in enumerate(events) if e.startswith("ALTER TABLE")
    )


def test_upgrade_adds_a_nullable_column_and_an_unscanned_check_that_reruns(migration):
    module, events = migration
    module.upgrade()

    alter = next(e for e in events if e.startswith("ALTER TABLE thread_post_calls"))
    assert "ADD COLUMN IF NOT EXISTS refusal JSONB," in alter
    assert "NOT NULL" not in alter and "DEFAULT" not in alter
    # Dropped first, so a second run does not meet its own constraint.
    assert alter.index("DROP CONSTRAINT IF EXISTS ck_thread_post_calls_refusal") < alter.index(
        "ADD CONSTRAINT ck_thread_post_calls_refusal"
    )
    assert alter.endswith("NOT VALID")
    for part in (
        "refusal IS NULL",
        "jsonb_typeof(refusal) = 'object'",
        "jsonb_typeof(refusal->'type') = 'string'",
        "jsonb_typeof(refusal->'message') = 'string'",
    ):
        assert part in alter


def test_upgrade_validates_the_check_in_an_autocommit_block(migration):
    module, events = migration
    block = module.op.get_context.return_value.autocommit_block
    seen: list[int] = []
    block.return_value.__enter__.side_effect = lambda: seen.append(len(events))
    module.upgrade()

    validate = "ALTER TABLE thread_post_calls VALIDATE CONSTRAINT ck_thread_post_calls_refusal"
    alter = next(i for i, e in enumerate(events) if e.startswith("ALTER TABLE thread_post_calls"))
    # Entered after the ALTER, so the validation runs outside its transaction.
    assert seen == [alter + 1]
    assert events[alter + 1 :] == [
        "SET lock_timeout = 0",
        "SET statement_timeout = '15min'",
        validate,
        "RESET statement_timeout",
        "RESET lock_timeout",
    ]


def test_downgrade_drops_the_column_if_it_is_there(migration):
    module, events = migration
    module.downgrade()

    assert events[-1] == "ALTER TABLE thread_post_calls DROP COLUMN IF EXISTS refusal"
    assert events[0] == "SET LOCAL lock_timeout = '5s'"
