"""Migration 189: built-in servers and skills kept out of new workspaces.

A server of the user's own has carried that choice on its row since 055. A
built-in server, a platform skill and an organization's skill have no row of
the user's to carry it, so the exception is what is stored, for every skill:
a row in ``user_new_workspace_disables`` is something a workspace created from
now on starts without, and absence is on.

Rollback: ``alembic downgrade 188`` drops the table. The previous build reads
none of it, and starts a new workspace with everything on.

Revision ID: 189
Revises: 188
"""

from alembic import op

revision = "189"
down_revision = "188"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS user_new_workspace_disables (
            user_id VARCHAR(255) NOT NULL
                REFERENCES users(user_id) ON DELETE CASCADE ON UPDATE CASCADE,
            kind TEXT NOT NULL CHECK (kind IN ('server', 'skill')),
            name TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (user_id, kind, name)
        )
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE IF EXISTS user_new_workspace_disables")
