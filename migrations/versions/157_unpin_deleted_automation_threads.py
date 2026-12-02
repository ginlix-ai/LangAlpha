"""Migration 157: an automation is no longer pinned to a deleted thread.

Deleting a thread now clears every automation's pin to it in the same
statement, so a pin with no thread row only ever means a thread whose first
turn has not run yet, and the executor continues it. Pins left on threads
deleted before this build would read the same way and make the deleted
thread's row again over its checkpoints, so they are cleared here; such an
automation's next run starts a new thread and pins it.

Every such pin is cleared, an open firing's included: a firing that pinned
a thread it was about to make in the moment the deploy ran still runs its
turn there, and its automation's next run starts a new thread. Keeping
those pins instead could keep one that names a thread deleted before this
build, whose checkpoints would come back.

Data only, no schema change. Rollback: ``alembic downgrade 156`` is a no-op,
since the pins named threads that no longer exist.
"""

from alembic import op

revision = "157"
down_revision = "156"
branch_labels = None
depends_on = None

_LOCK_TIMEOUT = "5s"


def upgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    op.execute("""
        UPDATE automations a
           SET conversation_thread_id = NULL, updated_at = NOW()
         WHERE a.conversation_thread_id IS NOT NULL
           AND NOT EXISTS (
               SELECT 1 FROM conversation_threads t
                WHERE t.conversation_thread_id = a.conversation_thread_id
           )
    """)


def downgrade() -> None:
    pass
