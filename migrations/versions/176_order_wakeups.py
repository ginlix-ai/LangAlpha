"""Follow asynchronous submissions before the brokerage assigns an order ID.

A continuing wake can have several notices delivered out of order. Keep
those beyond the contiguous delivered sequence until earlier notices arrive.
Rollback requires resolving both missing order IDs and gaps in delivery.
"""
from alembic import op
from sqlalchemy import text

revision = "176"
down_revision = "175"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE wakeups ADD COLUMN delivered_ahead INTEGER[] NOT NULL DEFAULT '{}',
            DROP CONSTRAINT wakeups_order,
            ADD CONSTRAINT wakeups_order CHECK (kind <> 'order' OR (
                attempt_id IS NOT NULL AND expires_at IS NOT NULL))
    """)


def downgrade_refusal(bind) -> str | None:
    missing_id, gaps = bind.execute(text("""
        SELECT bool_or(kind = 'order' AND vendor_order_id IS NULL),
               bool_or(cardinality(delivered_ahead) > 0)
        FROM wakeups
    """)).one()
    if missing_id:
        return (
            "Resolve order wakeups with NULL vendor_order_id, including cancelled "
            "and ended watches, before downgrading to 175."
        )
    if gaps:
        return "Resolve gaps in wakeup notice delivery before downgrading to 175."
    return None


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("LOCK TABLE wakeups IN ACCESS EXCLUSIVE MODE")
    if refusal := downgrade_refusal(op.get_bind()):
        raise RuntimeError(refusal)
    op.execute("""
        ALTER TABLE wakeups DROP COLUMN delivered_ahead,
            DROP CONSTRAINT wakeups_order,
            ADD CONSTRAINT wakeups_order CHECK (kind <> 'order' OR (
                attempt_id IS NOT NULL AND vendor_order_id IS NOT NULL
                AND expires_at IS NOT NULL))
    """)
