"""Migration 180: each paid call carries its price in credits and its rate.

``metered_vendor_calls`` priced a row only in the vendor's units, so every
reader converted it with today's price per unit. A call that settles after
the rate the platform returns has changed would then be billed at a rate it
was never admitted at, and anything summing what a user owes needed every
vendor's price. Two columns fix both:

- ``credits``: the row's price in our credits. Written at the hold as the
  hold's price, and replaced at settle by the charged price, each at the
  row's own ``rate``. NULL only on rows written before this migration, or
  by an older build during the deploy: collection and the balance check
  both price those from the vendor's units at today's price.
- ``rate``: the rate the platform returned when the call was admitted, 1
  when it returned none. Settle reuses it.

No index: what reads ``credits`` reads it by user, through the existing
``metered_vendor_calls_owed (user_id, collected_at)``.

Both columns are metadata-only to add (a NULL column, and a constant
default), so the ALTER holds its ACCESS EXCLUSIVE lock only for the catalog
change; ``lock_timeout`` makes a deploy that queues behind a long settle fail
fast rather than stall every reserve behind it.

Rollback: ``alembic downgrade 179`` drops both columns. A build before this
one prices every row from its units again, at today's price.
"""

from alembic import op

revision = "180"
down_revision = "179"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE metered_vendor_calls
            ADD COLUMN IF NOT EXISTS credits NUMERIC,
            ADD COLUMN IF NOT EXISTS rate NUMERIC NOT NULL DEFAULT 1
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE metered_vendor_calls
            DROP COLUMN IF EXISTS credits,
            DROP COLUMN IF EXISTS rate
    """)
