"""Migration 191: a call its turn was refused for.

``thread_post_calls.refusal`` is why a call's turn was never let in, set
when the caller's own account refused it (credits, plan or provider) for a
workspace bot, whose every turn is billed to its caller
(``report_back.mention``): ``type`` and ``message`` as the refusal gave
them. A call with one is closed, and only its caller reads it. NULL for
every other call, every call before this included.

Locking: a nullable column with no default rewrites no row, and the check is
added NOT VALID, which skips the scan under the ALTER's lock, bounded by
``lock_timeout``. The validation then runs outside the transaction, as 190's
do, with no lock timeout and a statement timeout so a stuck scan fails the
deploy rather than hangs it; it takes a lock that blocks no read or write.
Every statement may run again.

Rollback: roll the code back first, then ``alembic downgrade 190``, which
drops the column and its check. The previous build never reads it; a call
refused before reads as one that ended.
"""

from alembic import op

revision = "191"
down_revision = "190"
branch_labels = None
depends_on = None

_CHECK = "ck_thread_post_calls_refusal"
#: How long the validation may wait out the transactions before it, as 190
#: allows.
_BUILD_TIMEOUT = "15min"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        ALTER TABLE thread_post_calls
            ADD COLUMN IF NOT EXISTS refusal JSONB,
            DROP CONSTRAINT IF EXISTS {_CHECK},
            ADD CONSTRAINT {_CHECK} CHECK (
                refusal IS NULL OR (
                    jsonb_typeof(refusal) = 'object'
                    AND jsonb_typeof(refusal->'type') = 'string'
                    AND jsonb_typeof(refusal->'message') = 'string'
                )
            ) NOT VALID
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            op.execute(f"ALTER TABLE thread_post_calls VALIDATE CONSTRAINT {_CHECK}")
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Dropping the column drops its check.
    op.execute("ALTER TABLE thread_post_calls DROP COLUMN IF EXISTS refusal")
