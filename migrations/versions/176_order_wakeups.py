"""Follow asynchronous submissions before the brokerage assigns an order ID.

Downgrade after pending submissions resolve. The old schema cannot represent
a watch without an order ID. Refuse the downgrade rather than lose a watch.
"""
from alembic import op

revision = "176"
down_revision = "175"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE wakeups DROP CONSTRAINT wakeups_order,
            ADD COLUMN follow_order BOOLEAN NOT NULL DEFAULT FALSE,
            ADD CONSTRAINT wakeups_order CHECK (kind <> 'order' OR (
                attempt_id IS NOT NULL AND (vendor_order_id IS NOT NULL OR follow_order)
                AND expires_at IS NOT NULL))
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE wakeups DROP CONSTRAINT wakeups_order,
            DROP COLUMN follow_order,
            ADD CONSTRAINT wakeups_order CHECK (kind <> 'order' OR (
                attempt_id IS NOT NULL AND vendor_order_id IS NOT NULL
                AND expires_at IS NOT NULL))
    """)
