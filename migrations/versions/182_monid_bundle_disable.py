"""Migration 182: an account's off switch for the monid bundle holds the server.

The monid server ships in the alternative-data bundle, and no bundle is named
monid. A bundle disable expands through the bundles that ship today, so a
``kind = 'bundle', name = 'monid'`` row would switch nothing off and Monid,
a paid service, would come back on for an account that turned it off. Each
such row becomes a disable of the ``monid`` server, which keeps exactly
Monid off and leaves the rest of alternative-data as it was. An account that
already disabled the server keeps its one row.

The affected accounts' workspaces take an ``mcp_config_version`` bump in the
same transaction, so a resolver holding the old rows recomputes.

Rollback: ``alembic downgrade 181`` leaves the server rows in place. They
read the same under the old layout, so nothing comes back on.
"""

from alembic import op

revision = "182"
down_revision = "181"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        WITH moved AS (
            DELETE FROM user_mcp_builtin_disables
            WHERE kind = 'bundle' AND name = 'monid'
            RETURNING user_id
        ), added AS (
            INSERT INTO user_mcp_builtin_disables (user_id, kind, name)
            SELECT DISTINCT user_id, 'server', 'monid' FROM moved
            ON CONFLICT (user_id, kind, name) DO NOTHING
        )
        UPDATE workspaces SET mcp_config_version = mcp_config_version + 1
        WHERE user_id IN (SELECT user_id FROM moved)
    """)


def downgrade() -> None:
    pass
