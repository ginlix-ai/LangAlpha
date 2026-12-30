"""Finance 0004: a holding says when its average cost is known to be in its currency.

``stated_cost`` repeats ``average_cost`` as a build that keeps its unit wrote
it. Where the two differ or it is NULL, an earlier build wrote the cost last,
and one on a commodity quoted in US cents is read in the unit nearer the stated
cost, or by its size with none stated (``market_protocol.cents_levels``). A flag could not tell: an earlier build
changes the cost and leaves the flag.
Rollback: ``python -m src.packs.migrate downgrade finance 0003``
"""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None
requires_base = "168"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE user_portfolios ADD COLUMN stated_cost numeric")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE user_portfolios DROP COLUMN stated_cost")
