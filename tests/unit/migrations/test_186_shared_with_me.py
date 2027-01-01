"""186's order of steps, pinned: what a deploy's lock and a failed index
build depend on. The rows are proven in
``tests/integration/test_shared_with_me_db.py``."""

from __future__ import annotations

import pytest

from tests.unit.migrations.migration_module import recorded


@pytest.fixture
def migration(monkeypatch):
    module, events = recorded(monkeypatch, "186_shared_with_me.py")
    autocommit = module.op.get_context().autocommit_block()
    autocommit.__enter__.side_effect = lambda: events.append("AUTOCOMMIT")
    return module, events


def _first(events: list[str], start: str) -> int:
    return next(i for i, e in enumerate(events) if e.startswith(start))


def test_the_index_on_the_links_is_built_online_and_never_adopted(migration):
    module, events = migration
    module.upgrade()
    assert events[0] == "SET LOCAL lock_timeout = '5s'"
    drop = _first(events, "DROP INDEX CONCURRENTLY IF EXISTS idx_share_links_audience_team")
    build = _first(events, "CREATE INDEX CONCURRENTLY idx_share_links_audience_team")
    assert _first(events, "CREATE TABLE") < _first(events, "AUTOCOMMIT") < drop < build
    assert events[-2:] == ["RESET statement_timeout", "RESET lock_timeout"]


def test_a_failed_build_still_resets_its_timeouts(migration):
    module, events = migration
    record = module.op.execute.side_effect

    def failing(sql):
        record(sql)
        if "CREATE INDEX CONCURRENTLY" in str(sql):
            raise RuntimeError("canceling statement due to statement timeout")

    module.op.execute.side_effect = failing
    with pytest.raises(RuntimeError):
        module.upgrade()
    assert events[-2:] == ["RESET statement_timeout", "RESET lock_timeout"]


def test_the_downgrade_leaves_nothing(migration):
    module, events = migration
    module.downgrade()
    assert events == [
        "SET LOCAL lock_timeout = '5s'",
        "DELETE FROM server_keys WHERE name = 'drive_page_grant'",
        "ALTER TABLE drive_entries DROP COLUMN IF EXISTS from_link",
        "DROP TABLE IF EXISTS shared_with_me",
        "DROP INDEX IF EXISTS idx_share_links_audience_team",
    ]
