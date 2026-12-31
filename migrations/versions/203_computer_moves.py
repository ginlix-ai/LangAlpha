"""Migration 203: moving a whole computer to another one.

A ``computer_moves`` row is one move its owner asked for: the first backup,
the report they read (``ready``), then the move itself. While it backs up or
moves, the row fences every workspace on the source as ``workspace_moves``
fences one, so no turn writes to files being copied.

``target_computer_id`` is a computer that is there already; ``target`` says
what to build, or to go back to, when it is not. ``skipped`` holds the files
the owner agreed to leave behind. One move per user at a time, held by the
partial unique index.

The table is new and the previous build names it nowhere. Rollback:
``downgrade`` drops it. A computer whose move had switched its provider stays
on the new one.
"""

from alembic import op

revision = "203"
down_revision = "202"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS computer_moves (
            move_id UUID PRIMARY KEY,
            user_id VARCHAR(255) NOT NULL
                REFERENCES users(user_id) ON DELETE CASCADE,
            source_computer_id UUID NOT NULL
                REFERENCES computers(computer_id) ON DELETE CASCADE,
            target_computer_id UUID
                REFERENCES computers(computer_id) ON DELETE CASCADE,
            target JSONB,
            from_backup BOOLEAN NOT NULL DEFAULT FALSE,
            phase TEXT NOT NULL CHECK (phase IN (
                'backing_up', 'ready', 'moving', 'starting',
                'done', 'failed', 'cancelled'
            )),
            report JSONB,
            skipped JSONB NOT NULL DEFAULT '[]'::jsonb,
            error JSONB,
            done_count INTEGER NOT NULL DEFAULT 0,
            total_count INTEGER NOT NULL DEFAULT 0,
            runner_id UUID NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            finished_at TIMESTAMPTZ
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS computer_moves_one_active_per_user
        ON computer_moves (user_id)
        WHERE phase IN ('backing_up', 'ready', 'moving', 'starting')
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS computer_moves_by_source
        ON computer_moves (source_computer_id, created_at DESC)
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS computer_moves")
