"""Migration 195: which bot a deleted thread belonged to.

A bot's usage covers every thread that was its own, and what one cost stays
spent once the thread is deleted: ``conversation_usages`` keeps its rows. The
bot it belonged to was on the thread's row alone, so deleting a thread lowered
the bot's total. ``delete_thread`` now leaves that link here.

``bot_id`` references nothing: the check would have a thread's delete wait on
the bot's row while a bot's delete, which locks the bot first, waits on the
thread's. A bot's delete clears its rows.

A thread deleted before this, or by a previous build still running, left no
link and stays out of its bot's total.

Rollback: ``alembic downgrade 194`` drops the table, and the links with it.
The previous build does not read it.

Revision ID: 195
Revises: 194
"""

from alembic import op

revision = "195"
down_revision = "194"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS bot_deleted_threads (
            thread_id UUID PRIMARY KEY,
            bot_id UUID NOT NULL,
            deleted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS idx_bot_deleted_threads_bot ON bot_deleted_threads (bot_id)")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS bot_deleted_threads")
