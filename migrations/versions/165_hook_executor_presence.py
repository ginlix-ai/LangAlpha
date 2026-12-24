"""Migration 165: which hook outbox types a running drainer can execute.

During a rolling or blue/green deploy, builds of two versions drain one
``hook_outbox``. A drainer that claims a job of a type it has no executor for
hands it back for a build that has one, but only while such a build is
running, so a job no running build can execute still fails as it always did.
Each drainer records here, every half minute, the types it can execute
(``outbox.record_executor_presence``); a type whose ``seen_at`` is recent has
a live drainer that runs it (``outbox.hand_back_unknown_type``).

One row per type, a few dozen at most, written in place. The previous build
never reads the table.

Rollback: ``alembic downgrade 164`` drops the table, for a rollback to the
build before this one, which never reads it.
"""

from alembic import op

revision = "165"
down_revision = "164"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS hook_executor_presence (
            hook_type VARCHAR(50) PRIMARY KEY,
            seen_at TIMESTAMPTZ NOT NULL
        )
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS hook_executor_presence")
