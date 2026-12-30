"""Migration 194: whether a turn's search row was read for the words sent
with comments.

A message sent with file comments was indexed as the block written for the
agent, and one sent while a turn ran as its note without the comments. Both
are now read as the person's words, so the rows from before are read again.
What a row holds cannot say which it is, since a person may type the block's
tag and a note alone looks finished. ``words_read_at`` does: it is the
``read_at`` of the write that read the words. It is NULL on a row from before,
and behind on one a previous build, still running beside this one, wrote over:
that write moves ``read_at`` alone. The sweep reads such a turn again only
where a comment was sent to its thread (``_STALE_TURN``), so the rest cost it
no checkpoint read.

The walk (``thread_search_walk``) starts over at once, so they are read now
and not at the next daily walk. A previous build walks too, reading none of
them, so a walk counts only where a build that reads the words saved it:
``words_slice_at`` is the ``next_slice_at`` such a save set, and any other
walk starts over (``read_walk``).

Rollback: ``alembic downgrade 193`` drops the columns. The previous build does
not read them.

Revision ID: 194
Revises: 193
"""

from alembic import op

revision = "194"
down_revision = "193"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE thread_search_turns ADD COLUMN IF NOT EXISTS words_read_at TIMESTAMPTZ")
    op.execute("ALTER TABLE thread_search_walk ADD COLUMN IF NOT EXISTS words_slice_at TIMESTAMPTZ")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE thread_search_walk DROP COLUMN IF EXISTS words_slice_at")
    op.execute("ALTER TABLE thread_search_turns DROP COLUMN IF EXISTS words_read_at")
