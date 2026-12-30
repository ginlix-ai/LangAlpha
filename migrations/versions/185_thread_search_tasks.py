"""Migration 185: what each background task reported, and what was sent while
a turn ran, kept for search.

``thread_search_tasks`` is ``thread_search_turns`` (115) for a thread's
background tasks: one row per task with its latest report, capped as a turn's
answer is, so the command palette finds a conversation by what a subagent
found out in it. ``task_run_id`` is the run the report was read from, which is
how a later run's is noticed, and its cascade takes the row out when an edit
or a regenerate deletes the turn that launched the run. ``turn_index`` is that
turn, and ``reported_at`` when the run ended. A write lands only over a row
read from an older run or earlier (``run_started_at``, ``read_at``), so two
writers racing never put the older report back.

``thread_search_turns.sent_during`` holds the messages people sent while the
turn was running, which open no turn and so have no query row: an array of
``{id, text, user_id, at}``, empty for none, and NULL on a row written before
they were read. The walk reads such a turn again only where its response
archived one (``steering_inputs``), so the rest cost it no checkpoint read.

``idx_subagent_runs_finalized_at`` lets the sweep read only the runs that
ended in its window. It is built as 115's index is: CONCURRENTLY in an
autocommit block under no lock timeout, bounded by a statement timeout, its
settings reset at the end.

The backfill's walk (``thread_search_walk``) starts over at once, so tasks
that ended before this migration are indexed now and not at the next daily
walk; turns already indexed cost it one read a page. A previous build still
running beside this one may take that walk and index no task; the next one
then does.

Rollback: ``alembic downgrade 184`` drops the table, the column and the index.
The previous build reads none of them.

Revision ID: 185
Revises: 184
"""

from alembic import op

revision = "185"
down_revision = "184"
branch_labels = None
depends_on = None

_FINALIZED_INDEX = "idx_subagent_runs_finalized_at"
# How long a CONCURRENTLY step may wait out the transactions open at its
# phases before the deploy fails rather than hangs.
_BUILD_TIMEOUT = "15min"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS thread_search_tasks (
            conversation_thread_id UUID NOT NULL,
            task_id TEXT NOT NULL,
            task_run_id UUID NOT NULL
                REFERENCES subagent_runs(task_run_id) ON DELETE CASCADE,
            turn_index INTEGER NOT NULL,
            report TEXT NOT NULL DEFAULT '',
            reported_at TIMESTAMPTZ NOT NULL,
            run_started_at TIMESTAMPTZ NOT NULL,
            read_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (conversation_thread_id, task_id),
            FOREIGN KEY (conversation_thread_id, task_id)
                REFERENCES subagent_tasks(thread_id, task_id) ON DELETE CASCADE
        )
    """)
    op.execute("ALTER TABLE thread_search_turns ADD COLUMN IF NOT EXISTS sent_during JSONB")
    # The run cascade looks rows up by run.
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_thread_search_tasks_run
        ON thread_search_tasks (task_run_id)
    """)
    op.execute("""
        UPDATE thread_search_walk
        SET after_created_at = NULL, after_thread_id = NULL,
            next_slice_at = NOW(), finished_at = NULL
    """)

    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            # Drop before create: IF NOT EXISTS matches on the name alone,
            # and would adopt the INVALID index a failed CONCURRENTLY build
            # leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_FINALIZED_INDEX}")
            op.execute(f"""
                CREATE INDEX CONCURRENTLY {_FINALIZED_INDEX}
                ON subagent_runs (finalized_at)
                WHERE finalized_at IS NOT NULL
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_FINALIZED_INDEX}")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE IF EXISTS thread_search_tasks")
    op.execute("ALTER TABLE thread_search_turns DROP COLUMN IF EXISTS sent_during")
