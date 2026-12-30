"""Migration 184: when a subagent run's capture was archived.

A finished run's Redis streams are the last copy of what it streamed until its
sources and images are recorded and its transcript is checkpointed. The
collector shortens the streams' expiry once both hold, and a worker that dies
between recording them and shortening it left the streams for a day, with
nothing on the row to say they could go. ``capture_archived_at`` says it, so
the retention sweep can finish the job.

A column of its own rather than a key in ``replay_facts``: replay keys a
turn's stored lines on its runs' facts, so a key there would throw away the
lines of every turn that launched a subagent.

NULL means not archived, or archived before the column existed; both keep the
streams for their full expiry. No index: every read has the run's id.

Rollback: ``downgrade`` drops the column; the previous build never reads it.
"""

from alembic import op

revision = "184"
down_revision = "183"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The ALTER waits for an ACCESS EXCLUSIVE lock on a table live turns
    # write; fail fast rather than queue every writer behind it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE subagent_runs "
        "ADD COLUMN IF NOT EXISTS capture_archived_at TIMESTAMPTZ"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE subagent_runs DROP COLUMN IF EXISTS capture_archived_at")
