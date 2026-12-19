"""Migration 181: the relay's paid-call ledger is swept for owed calls.

A paid call no settle charged (a hold whose worker died, a call with no
thread known) used to wait for its user's next turn. A periodic sweep now
charges it, and finds the users who owe by what has been owed longest, across
every user. 131's ``(user_id, collected_at)`` index serves reads for one user
only, so that probe would read the whole ledger, every pass, on every worker.
This index is partial: it holds only rows not yet charged, a handful at any
time, so the probe stays one short range scan however long the ledger grows.

Built ``CONCURRENTLY`` in an autocommit block, so no reserve or settle waits
on it. Re-runnable after an abort partway.

Rollback: ``alembic downgrade 180`` drops the index; the sweep still answers,
by scanning the ledger.
"""

from alembic import op

revision = "181"
down_revision = "180"
branch_labels = None
depends_on = None

_INDEX = "metered_vendor_calls_uncollected"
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
                ON metered_vendor_calls (created_at) WHERE collected_at IS NULL
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
