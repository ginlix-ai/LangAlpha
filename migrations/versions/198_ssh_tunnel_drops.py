"""Migration 198: how well a tunneled machine's network holds.

A machine on a poor network comes back within a minute of each drop, so its
status barely moves and its owner is left with work that fails now and then
and no reason why. The gateway now keeps on the tunnel's row when its
connection was lost with no word from the machine (``drops``, the last day's
and at most fifty) and when the machine last answered too late to use
(``slow_at``), which the computer's connection notes are read from.

Nullable columns with no default rewrite no rows, and the previous build
never reads or writes them.

Rollback: roll the code back first, then ``alembic downgrade 197`` drops the
columns.
"""

from alembic import op

revision = "198"
down_revision = "197"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels "
        "ADD COLUMN IF NOT EXISTS drops TIMESTAMPTZ[], "
        "ADD COLUMN IF NOT EXISTS slow_at TIMESTAMPTZ"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels "
        "DROP COLUMN IF EXISTS drops, "
        "DROP COLUMN IF EXISTS slow_at"
    )
