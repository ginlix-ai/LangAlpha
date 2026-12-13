"""Isolate Finder credentials from the sandbox mount, including during rollout.

Rollback: ``alembic downgrade 170`` after draining workers that issue Finder
leases. The table holds only expiring credentials, never file contents.
"""

from alembic import op

revision = "171"
down_revision = "170"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        CREATE TABLE finder_leases (
            computer_id UUID PRIMARY KEY REFERENCES computers(computer_id) ON DELETE CASCADE,
            user_id VARCHAR(255) NOT NULL,
            last_stop_at TIMESTAMPTZ,
            token_sha256 BYTEA NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            prev_token_sha256 BYTEA,
            prev_expires_at TIMESTAMPTZ
        )
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS finder_leases")
