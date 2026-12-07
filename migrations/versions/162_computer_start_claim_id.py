"""Migration 162: the start a computer's 'starting' row belongs to.

``computers.start_claim_id`` is a fresh uuid each time a start claims the row
(``try_claim_computer_for_start``). The start's renewals, its revert, its
promotion and its sandbox bind each match on it, so a start the stuck-start
reaper took over cannot revert, renew or bind into the start that claimed the
row after it. Any write that moves the row out of 'starting' clears it.

A nullable column with no default rewrites no rows. NULL is a row no start of
this build holds, and a write that names no claim matches on status alone, as
the previous build does, so the two run side by side against it. The lock
is held only to change the catalog, and a short lock timeout keeps a busy
table from queueing every computer write behind the ALTER.

Rollback: ``alembic downgrade 161`` drops the column. Run it only once no
build that writes the column is serving, since every one of its claimed
writes names it.
"""

from alembic import op

revision = "162"
down_revision = "161"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET lock_timeout = '5s'")
    op.execute("ALTER TABLE computers ADD COLUMN IF NOT EXISTS start_claim_id UUID")
    op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET lock_timeout = '5s'")
    op.execute("ALTER TABLE computers DROP COLUMN IF EXISTS start_claim_id")
    op.execute("RESET lock_timeout")
