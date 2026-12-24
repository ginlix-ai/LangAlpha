"""Keep one short-lived inventory request per authenticated helper tunnel."""

from alembic import op

revision = "178"
down_revision = "177"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE ssh_tunnels
            ADD COLUMN inventory_generation BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN inventory_completed BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN inventory_expires TIMESTAMPTZ,
            ADD COLUMN inventory_readers JSONB,
            ADD COLUMN inventory_report JSONB
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE ssh_tunnels
            DROP COLUMN inventory_generation,
            DROP COLUMN inventory_completed,
            DROP COLUMN inventory_expires,
            DROP COLUMN inventory_readers,
            DROP COLUMN inventory_report
    """)
