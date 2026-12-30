"""Migration 192: a bot's latest group chat post, found in one probe.

The bot list reads each bot's latest post in a group chat beside the latest
turn of its own chat, so a bot that answers in group chats shows those words
as its last (``database/bots.py``). ``idx_thread_posts_bot_latest`` serves
that read: a bot's posts, newest first, so it reads one row however many the
bot has written, where ``idx_thread_posts_bot`` would read them all to sort.

Locking: the index builds outside the transaction, CONCURRENTLY, as 190's
does, with no lock timeout and a statement timeout so a stuck build fails the
deploy rather than hangs it. Every statement may run again.

Rollback: roll the code back first, then ``alembic downgrade 191``, which
drops the index. The previous build never reads it.
"""

from alembic import op

revision = "192"
down_revision = "191"
branch_labels = None
depends_on = None

_INDEX = "idx_thread_posts_bot_latest"
#: How long the build may wait out the transactions before it, as 190 allows.
_BUILD_TIMEOUT = "15min"


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            # Drop before create: IF NOT EXISTS matches on the name alone, and
            # would adopt the INVALID index a failed CONCURRENTLY build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
            op.execute(f"""
                CREATE INDEX CONCURRENTLY {_INDEX}
                ON thread_posts (bot_id, created_at DESC) WHERE bot_id IS NOT NULL
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
