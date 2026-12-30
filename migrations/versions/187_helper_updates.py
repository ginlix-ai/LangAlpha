"""Migration 187: a Linux machine's helper kept at the deployment's release.

On the machine's tunnel, as every computer there shares its one helper:

- ``helper_auto_update``: whether the owner lets it update by itself.
- ``helper_install``: how it was installed, ``standalone`` or ``package``, as
  last seen on the machine. NULL is not known, or neither.
- ``helper_update_failed``: the last update did not work there, and the version
  before stays.
- ``helper_check_at``: when the sweep may look at the machine next; NULL is now.

Rollback: ``alembic downgrade 186`` drops them. The previous build reads none.

Revision ID: 187
Revises: 186
"""

from alembic import op

revision = "187"
down_revision = "186"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE ssh_tunnels
            ADD COLUMN IF NOT EXISTS helper_auto_update BOOLEAN NOT NULL DEFAULT TRUE,
            ADD COLUMN IF NOT EXISTS helper_install TEXT,
            ADD COLUMN IF NOT EXISTS helper_update_failed BOOLEAN NOT NULL DEFAULT FALSE,
            ADD COLUMN IF NOT EXISTS helper_check_at TIMESTAMPTZ
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE ssh_tunnels
            DROP COLUMN IF EXISTS helper_auto_update,
            DROP COLUMN IF EXISTS helper_install,
            DROP COLUMN IF EXISTS helper_update_failed,
            DROP COLUMN IF EXISTS helper_check_at
    """)
