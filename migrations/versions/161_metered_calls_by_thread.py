"""Migration 161: the relay's paid-call ledger is read by thread.

A thread's usage counts its paid data calls from ``metered_vendor_calls`` by
``thread_id``, on every chat open and every turn's end. 131 indexed the ledger
by call, by job and by what is owed, all per user, so that read scanned every
user's calls. This index is partial: a call that ran with no thread known is
never read this way.

Built ``CONCURRENTLY`` in an autocommit block, so no settle waits on it.
Re-runnable after an abort partway.

Rollback: ``alembic downgrade 160`` drops the index; the read still answers,
by scanning the ledger.
"""

from alembic import op

revision = "161"
down_revision = "160"
branch_labels = None
depends_on = None

_INDEX = "metered_vendor_calls_thread"
# How long the build may wait out the transactions open at its phases before
# the deploy fails rather than hangs.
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
                ON metered_vendor_calls (thread_id) WHERE thread_id IS NOT NULL
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
