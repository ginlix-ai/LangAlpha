"""Migration 196: bots that kept their memory in Home start with a copy.

A bot keeps a memory of its own, in the long-term store under its id. One
that works everywhere kept its lessons and open work in Home until now, beside
the Chief of Staff's, so ``bots.memory_from_home`` marks each person's bot of
that kind made before this: its next turn copies what Home holds and clears
the mark (``services.bots.memory.copy_from_home``). ``all`` is its lessons and
its open work, ``open_work`` the latter alone, whose file is on Home's own
disk and waits for a read of it. A bot made later has nothing to copy: NULL.

A bot the previous build makes between this migration and its own retirement
has no mark, and starts empty: it has had moments to learn anything.

``command_runs.teammate`` is the member, not the bot's owner, whose call led
to the run that launched a command. A command outlives that run when an edit
drops its turn, and its report must still not come back as the owner's. NULL
for any other, and for one launched before this.

Locking: a nullable column rewrites no row, under a lock whose
wait ``lock_timeout`` bounds. The update touches one small table. Both may
run again; a second run marks again a bot already copied, whose next copy
replaces nothing it has but brings back what was deleted since.

Rollback: roll the code back first, then ``alembic downgrade 195``, which
drops the columns. The previous build reads Home's memory, which is untouched.
"""

from alembic import op

revision = "196"
down_revision = "195"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE bots ADD COLUMN IF NOT EXISTS memory_from_home TEXT"
        " CHECK (memory_from_home IN ('all', 'open_work'))"
    )
    op.execute("ALTER TABLE command_runs ADD COLUMN IF NOT EXISTS teammate VARCHAR(255)")
    op.execute(
        "UPDATE bots SET memory_from_home = 'all'"
        " WHERE reach = 'all' AND user_id NOT LIKE 'shared-%'"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE command_runs DROP COLUMN IF EXISTS teammate")
    op.execute("ALTER TABLE bots DROP COLUMN IF EXISTS memory_from_home")
