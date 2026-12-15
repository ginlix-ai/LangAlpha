"""Desk 0002: the price a plan was written at.

Without it a level the price has not yet reached reads like one it has passed:
a short that waits to sell a bounce, written with the price already under its
first target, would show that target reached. ``reference_price`` is the price
on the plan's venue as the agent wrote it, null for plans recorded before.

Rollback: ``python -m src.packs.migrate downgrade desk 0001``
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

requires_base = "163"


def upgrade() -> None:
    op.execute("ALTER TABLE desk_plans ADD COLUMN reference_price double precision")


def downgrade() -> None:
    op.execute("ALTER TABLE desk_plans DROP COLUMN reference_price")
