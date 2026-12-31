"""Migration 204: the outbox's dead jobs, found without reading its history.

The drainer looks for a dead ``watch_clear`` to revive ahead of every claim
(``database/runs/outbox.py``), so whatever that costs, each queued job waits
for. It asks for rows dead longer than a cool-down, which is nearly every row
kept, so ``idx_hook_outbox_terminal_age`` (019) narrowed nothing and the whole
table was read. ``idx_hook_outbox_dead`` holds only the dead rows, by type and
then age, and serves the alert revive and the dead resume sweep as well. A
``watch_clear`` out of revivals (150 attempts, ``CLEANUP_ATTEMPT_CEILING``) is
history too, so it is left out: with another ceiling the index needs another
predicate.

Locking: the index builds outside the transaction, CONCURRENTLY, as 192's
does, with no lock timeout and a statement timeout so a stuck build fails the
deploy rather than hangs it. Every statement may run again.

Rollback: roll the code back first, then ``python -m src.packs.migrate
downgrade base 203``, which drops the index. The previous build runs with it or without it.
"""

from collections.abc import Iterator
from contextlib import contextmanager

from alembic import op

revision = "204"
down_revision = "203"
branch_labels = None
depends_on = None

_INDEX = "idx_hook_outbox_dead"
#: How long either way may wait out the transactions before it, as 192 allows.
_BUILD_TIMEOUT = "15min"


@contextmanager
def _built_aside() -> Iterator[None]:
    """Outside the transaction, waiting out other sessions but not for ever."""
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            yield
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def upgrade() -> None:
    with _built_aside():
        # Drop before create: IF NOT EXISTS matches on the name alone, and
        # would adopt the INVALID index a failed CONCURRENTLY build leaves.
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
        op.execute(f"""
            CREATE INDEX CONCURRENTLY {_INDEX}
            ON hook_outbox (hook_type, COALESCE(completed_at, created_at))
            WHERE status = 'dead' AND (hook_type <> 'watch_clear' OR attempts < 150)
        """)


def downgrade() -> None:
    with _built_aside():
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
