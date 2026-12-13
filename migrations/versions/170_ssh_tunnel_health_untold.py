"""Migration 170: a crash a tunnel's owner has not been told of.

The gateway folds what a machine's helper says into its tunnel's row
(migration 168), and the gateway uses no Redis, so it cannot tell the
owner's app itself. Most of what it writes reaches the app through the
computer's status, which a server pass moves to follow the tunnel's
liveness and announces. A helper that crashed and restarted is back within
the status's grace, so the crash it counts moves nothing. The gateway now
stamps ``health_untold_at`` with such a write, in the same transaction, and
the same pass takes the stamp and tells the owner's feed. A claim clears it,
so one pass among the workers tells each owner once.

A nullable column with no default rewrites no rows, and the partial index
holds only the few rows waiting, so the pass's claim reads no other row.
The previous build never reads or writes it.

Rollback: roll the code back first, then ``alembic downgrade 169`` drops the
index and the column.
"""

from alembic import op

revision = "170"
down_revision = "169"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels ADD COLUMN IF NOT EXISTS health_untold_at TIMESTAMPTZ"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_ssh_tunnels_health_untold "
        "ON ssh_tunnels (health_untold_at) WHERE health_untold_at IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP INDEX IF EXISTS ix_ssh_tunnels_health_untold")
    op.execute("ALTER TABLE ssh_tunnels DROP COLUMN IF EXISTS health_untold_at")
