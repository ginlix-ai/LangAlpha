"""Migration 201: when a person, or a warm start, last used a computer.

A computer stays up a while after its last use so that whoever used it finds
it running. ``last_activity_at`` cannot say who that was: an automation's turn
stamps it as a person's does. ``attended_at`` is stamped only by a person's
use and ``warmed_at`` only by a start ahead of a message, so the idle sweep can
give each its own stay.

The copy gives every live computer the reading it had, so none stops early at
the deploy. The previous build never reads or writes the columns: a person's
turn it serves while both run counts as unattended here, which costs at most
one start.

Locking: nullable columns with no default rewrite no row, and the copy
touches one row per computer.

Rollback: roll the code back first, then ``alembic downgrade 200`` drops the
columns.
"""

from alembic import op

revision = "201"
down_revision = "200"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE computers ADD COLUMN IF NOT EXISTS attended_at TIMESTAMPTZ,"
        " ADD COLUMN IF NOT EXISTS warmed_at TIMESTAMPTZ"
    )
    op.execute(
        "UPDATE computers SET attended_at = COALESCE(last_activity_at, updated_at)"
        " WHERE attended_at IS NULL AND status <> 'deleted'"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE computers DROP COLUMN IF EXISTS attended_at,"
        " DROP COLUMN IF EXISTS warmed_at"
    )
