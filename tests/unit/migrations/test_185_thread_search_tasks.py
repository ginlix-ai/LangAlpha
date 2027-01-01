"""185's order of steps, pinned: what a deploy's lock and a failed index
build depend on. The rows are proven in ``tests/integration/test_search_db.py``."""

from __future__ import annotations

import pytest

from tests.unit.migrations.migration_module import recorded


@pytest.fixture
def migration(monkeypatch):
    module, events = recorded(monkeypatch, "185_thread_search_tasks.py")
    autocommit = module.op.get_context().autocommit_block()
    autocommit.__enter__.side_effect = lambda: events.append("AUTOCOMMIT")
    return module, events


def _first(events: list[str], start: str) -> int:
    return next(i for i, e in enumerate(events) if e.startswith(start))


def test_the_index_on_the_run_ledger_is_built_online_and_never_adopted(migration):
    module, events = migration
    module.upgrade()
    assert events[0] == "SET LOCAL lock_timeout = '5s'"
    drop = _first(events, "DROP INDEX CONCURRENTLY IF EXISTS idx_subagent_runs_finalized_at")
    build = _first(events, "CREATE INDEX CONCURRENTLY idx_subagent_runs_finalized_at")
    assert _first(events, "AUTOCOMMIT") < drop < build
    assert events[-2:] == ["RESET statement_timeout", "RESET lock_timeout"]


def test_the_backfill_starts_over_with_the_table_there(migration):
    module, events = migration
    module.upgrade()
    assert _first(events, "CREATE TABLE") < _first(events, "UPDATE thread_search_walk")


def test_the_downgrade_leaves_nothing(migration):
    module, events = migration
    module.downgrade()
    assert [e for e in events if e.startswith("DROP")] == [
        "DROP INDEX CONCURRENTLY IF EXISTS idx_subagent_runs_finalized_at",
        "DROP TABLE IF EXISTS thread_search_tasks",
    ]
    assert events[-1] == "ALTER TABLE thread_search_turns DROP COLUMN IF EXISTS sent_during"
