"""Migration 160: msg_type names the agent 'agent', and the checks take 'ptc' too.

``conversation_threads.msg_type`` and ``conversation_usages.msg_type`` name
the producer of a row. This build writes 'agent' for the agent's threads and
usage rows. A deploy keeps the previous build serving while this one starts,
and it writes 'ptc' on every new thread and every finished turn's usage row
until it has drained, so both checks take both spellings. Narrowing them to
'agent' is a later revision's, once no build that writes 'ptc' can run.

No row is rewritten here: both tables hold a row per thread or per turn, and
no reader compares the value with anything but 'task'.
``scripts/ops/rewrite_msg_type.py`` rewrites 'ptc' to 'agent' in batches,
beside a serving build. The run and query rows keep the value they were
stamped with in their metadata, either spelling: nothing compares it.
``conversation_usages`` defaults to 'agent' from here, though every write
names the value; ``conversation_threads`` has no default.

Lock discipline follows 158. In an autocommit block each check is dropped and
added again ``NOT VALID`` under a 5 s lock timeout, and then validated with no
cap under SHARE UPDATE EXCLUSIVE, which blocks no reader or writer. Every
value 072's checks allowed is still allowed, so the validation cannot fail.
Re-runnable after an abort partway.

Rollback: ``alembic downgrade 159`` rewrites every 'agent' in the two columns
to 'ptc', then puts back 072's checks and the 'ptc' default. Stop this build
first: it writes 'agent', which the restored checks refuse, and a row it writes
after the rewrite fails the validation, which leaves the data as it was; run it
again. On a database the rewrite script has reached, run
``scripts/ops/rewrite_msg_type.py --back`` first, so the downgrade's own
rewrite, one statement per table, finds few rows.
"""

import logging

from alembic import op
from sqlalchemy import text

revision = "160"
down_revision = "159"
branch_labels = None
depends_on = None

_log = logging.getLogger("alembic.runtime.migration")

_EARLIER = "'ptc', 'interrupted', 'task'"
_BOTH = f"'agent', {_EARLIER}"

#: (table, check) for each column; the names are the ones 072 gave them.
_CHECKS = (
    ("conversation_threads", "conversation_threads_msg_type_check"),
    ("conversation_usages", "conversation_usages_msg_type_check"),
)


def _add_not_valid(values: str) -> None:
    for table, name in _CHECKS:
        # ADD CONSTRAINT has no IF NOT EXISTS; the DROP makes this re-runnable
        # after an abort in the block.
        op.execute(
            f"""
            ALTER TABLE {table}
                DROP CONSTRAINT IF EXISTS {name},
                ADD CONSTRAINT {name} CHECK (msg_type IN ({values})) NOT VALID
            """
        )


def _validate() -> None:
    for table, name in _CHECKS:
        op.execute(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}")


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '5s'")
        _add_not_valid(_BOTH)
        op.execute(
            "ALTER TABLE conversation_usages ALTER COLUMN msg_type SET DEFAULT 'agent'"
        )
        op.execute("SET lock_timeout = 0")
        _validate()
        op.execute("RESET lock_timeout")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        counts = {
            table: bind.execute(
                text(f"UPDATE {table} SET msg_type = 'ptc' WHERE msg_type = 'agent'")
            ).rowcount
            for table, _name in _CHECKS
        }
        _log.info(f"160: msg_type 'agent' written back as 'ptc' {counts}")
        op.execute("SET lock_timeout = '5s'")
        _add_not_valid(_EARLIER)
        op.execute(
            "ALTER TABLE conversation_usages ALTER COLUMN msg_type SET DEFAULT 'ptc'"
        )
        op.execute("SET lock_timeout = 0")
        _validate()
        op.execute("RESET lock_timeout")
