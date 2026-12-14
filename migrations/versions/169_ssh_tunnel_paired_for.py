"""Migration 169: which computer a tunnel's latest pairing was for.

A pairing renews ``ssh_tunnels.paired_at``. A computer's removal leaves the
tunnel on its machine when it was paired again since the computer was made,
since that pairing is for a computer about to be made there, which needs the
machine's service. A Reconnect pairs the same tunnel again for the computer
it already serves, so its later removal took the pairing for a new
computer's and left the tunnel up, the helper never told it was removed,
until the sweep a day later. ``paired_for`` names the computer a pairing
was for (a Reconnect's), NULL for one still to be made, so a removal
releases a tunnel paired again only for itself or a computer since removed.

A nullable column with no default rewrites no rows. NULL is every tunnel
today, which reads as before: a pairing for a computer still to be made.
The previous build never reads it and runs against it untouched.

Rollback: roll the code back first, then ``alembic downgrade 168`` drops the
column.
"""

from alembic import op

revision = "169"
down_revision = "168"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE ssh_tunnels ADD COLUMN IF NOT EXISTS paired_for UUID")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE ssh_tunnels DROP COLUMN IF EXISTS paired_for")
