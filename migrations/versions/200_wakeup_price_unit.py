"""Migration 200: a price wakeup says when its level is known to be in dollars.

``wakeups.price_unit`` is ``USD`` on a level set in dollars for a commodity
quoted in US cents (``ZCUSX``). NULL is every other row, and one an earlier
build wrote, whose level may be in cents and is read by its size
(``market_protocol.cents_levels``).

Locking: a nullable column rewrites no row, under a lock whose wait
``lock_timeout`` bounds.

Rollback: ``alembic downgrade 199``. A level set since then reads by its size
again.
"""

from alembic import op

revision = "200"
down_revision = "199"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE wakeups ADD COLUMN IF NOT EXISTS price_unit varchar(3)")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE wakeups DROP COLUMN IF EXISTS price_unit")
