"""Migration 206: deleting a turn's row without reading every subagent run.

Postgres looks for the rows that point at each row a delete takes. Two of the
run ledger's foreign keys (020) had no index it could use for that:
``subagent_runs.parent_run_id``, whose partial indexes cover only some rows,
and ``subagent_tasks.latest_run_id``. So every turn an edit, a regenerate or a
thread's deletion removed read all of ``subagent_runs``, subagents or none, and
every subagent run that went with it read all of ``subagent_tasks``. The second
index holds the empty pointers too: a task with one is what the recovery scan's
chain repair looks for (``database/runs/subagent_repair.py``).

Locking: the indexes build outside the transaction, CONCURRENTLY, as 204's
does, with no lock timeout and a statement timeout so a stuck build fails the
deploy rather than hangs it. Every statement may run again.

Rollback: roll the code back first, then ``python -m src.packs.migrate
downgrade base 205``, which drops both. The previous build runs with them or
without them.
"""

from collections.abc import Iterator
from contextlib import contextmanager

from alembic import op

revision = "206"
down_revision = "205"
branch_labels = None
depends_on = None

_INDEXES = {
    "ix_subagent_runs_parent": "subagent_runs (parent_run_id) WHERE parent_run_id IS NOT NULL",
    "ix_subagent_tasks_latest_run": "subagent_tasks (latest_run_id)",
}
#: How long either way may wait out the transactions before it, as 204 allows.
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
        for name, on in _INDEXES.items():
            # Drop before create: IF NOT EXISTS matches on the name alone, and
            # would adopt the INVALID index a failed CONCURRENTLY build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
            op.execute(f"CREATE INDEX CONCURRENTLY {name} ON {on}")


def downgrade() -> None:
    with _built_aside():
        for name in _INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
