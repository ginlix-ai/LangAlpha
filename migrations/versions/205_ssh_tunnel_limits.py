"""Migration 205: how much of a machine its owner lets the agent use.

A machine behind a tunnel runs every computer's work inside the one service
its helper is, so a limit on that service is the tunnel's, as ``keep_awake``
(migration 168) is. ``limits`` holds the owner's choice (``memory_gb``,
``cores``; NULL where they never made one). ``limits_settled_for`` is the
``connected_at`` of the connection the machine was last given them on: a
helper installed anew, or under another name, comes back on a new one, so a
pass that finds the two apart gives the machine its limits again.

Nullable columns with no default rewrite no rows. The previous build never
reads or writes them.

Rollback: roll the code back first, then ``alembic downgrade 204`` drops the
columns.
"""

from alembic import op

revision = "205"
down_revision = "204"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels ADD COLUMN IF NOT EXISTS limits JSONB, "
        "ADD COLUMN IF NOT EXISTS limits_settled_for TIMESTAMPTZ"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels DROP COLUMN IF EXISTS limits_settled_for, "
        "DROP COLUMN IF EXISTS limits"
    )
