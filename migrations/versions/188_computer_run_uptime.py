"""Migration 188: when a run was last seen up, and where a stop first put its end.

A run follows the status the server recorded, and two things made that differ
from what ran.

A provider can stop a sandbox itself (its own idle timeout, a crash, a delete
out of band) while the computer still reads ``running``. Nothing asked about a
run that was open and sized, so the run went on through the down time until
something stopped or reopened the computer. The sweep now asks about every
open run on a kind that reports its state: an answer that finds the sandbox up
stamps ``seen_up_at``, as of when the lookup started, and one that finds it
down or gone ends the run as ``provider_stopped`` at the last moment it is
known to have been up (``seen_up_at``, or the last metrics sample when that is
later, else its start). The computer keeps reading ``running``, so no run is
opened for it again until an answer finds the sandbox back up.

A reader totalling time while a run is still open can count to ``seen_up_at``,
or to the computer's ``stopped_at`` when that falls earlier in the run: a stop
whose own close was lost ends the run there, and no other correction puts the
end before ``seen_up_at``.

A stop the provider never finished moves ``ended_at`` on to each check that
still finds the sandbox up (122), which overwrote the stop the server had
recorded. ``first_ended_at`` keeps it, NULL while the end never moved, so
``COALESCE(first_ended_at, ended_at)`` is the end as first recorded and does
not change once it is set.

A start that fails can still leave its sandbox up: the server stops waiting,
the row reads ``stopped``, and the provider finishes the boot afterwards. No
run was open to notice. The release of such a start now writes a run that ends
as it starts, with ``end_reason`` ``start_failed``, which the same checks move
on while they find the sandbox up. ``first_ended_at`` keeps its empty first
end, so that time reads apart from any the computer's owner could use.

New nullable columns, no backfill, under the same 5 s lock limit as 088. The
previous build names neither.

Rollback: ``alembic downgrade 187``. It drops the columns and their history;
runs closed as ``provider_stopped`` keep that end.
"""

from alembic import op

revision = "188"
down_revision = "187"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE computer_runs
            ADD COLUMN IF NOT EXISTS seen_up_at TIMESTAMPTZ,
            ADD COLUMN IF NOT EXISTS first_ended_at TIMESTAMPTZ
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE computer_runs
            DROP COLUMN IF EXISTS first_ended_at,
            DROP COLUMN IF EXISTS seen_up_at
    """)
