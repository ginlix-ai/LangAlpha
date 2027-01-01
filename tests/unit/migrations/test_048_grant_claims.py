"""048's DDL and backfill, pinned as SQL.

The claim rows cascade from both parents: a grant row that is deleted takes
its claims with it, and a workspace row that is deleted (not tombstoned, which
is the app's path) takes its own. The backfill has to be idempotent because a
blocked branch is re-applied by hand.
"""

from __future__ import annotations

import pytest

from tests.unit.migrations.migration_module import executed, stubbed


@pytest.fixture
def migration(monkeypatch):
    return stubbed(monkeypatch, "048_egress_grant_claims.py")


def test_the_table_cascades_from_both_parents(migration):
    module, op = migration
    module.upgrade()
    sql = executed(op)
    assert "CREATE TABLE IF NOT EXISTS sandbox_egress_grant_claims" in sql
    assert "REFERENCES sandbox_egress_grants(grant_id) ON DELETE CASCADE" in sql
    assert "REFERENCES workspaces(workspace_id) ON DELETE CASCADE" in sql
    assert "PRIMARY KEY (grant_id, workspace_id)" in sql


def test_the_backfill_claims_provenance_and_reruns_cleanly(migration):
    module, op = migration
    module.upgrade()
    sql = executed(op)
    assert (
        "INSERT INTO sandbox_egress_grant_claims (grant_id, workspace_id) "
        "SELECT g.grant_id, g.workspace_id FROM sandbox_egress_grants g "
        "JOIN workspaces w ON w.workspace_id = g.workspace_id "
        "ON CONFLICT DO NOTHING" in sql
    )
    assert "SET LOCAL lock_timeout" in sql


def test_the_downgrade_leaves_the_grant_rows_alone(migration):
    module, op = migration
    module.downgrade()
    sql = executed(op)
    assert "DROP TABLE IF EXISTS sandbox_egress_grant_claims" in sql
    assert "sandbox_egress_grants " not in sql.replace(
        "sandbox_egress_grant_claims", ""
    )
