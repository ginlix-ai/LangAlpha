"""Migration 158: the kind columns a pack extends check a shape, not a list.

A pack adds wakeup kinds, automation trigger types and the query types of the
turns its services post, and each was listed in a CHECK on a base table, so a
pack's new kind needed a base schema change. Which kinds a deployment takes is
decided in code, at every write (``src/tools/wakeups/kinds.py``,
``automations/lifecycle.py``, ``contracts/turn_kinds.py``), where the loaded
packs are known; the database keeps only what every kind has in common, a
lower-case identifier, which is also what lets a kind be spliced into SQL.
Each column's type still bounds its length. The checks keep their names, and
every other check on these tables, the per-kind ones on ``wakeups`` among
them, stays as it was.

Lock discipline follows 082. In an autocommit block each check is dropped and
added again ``NOT VALID`` under a 5 s lock timeout, a catalog change under a
short ACCESS EXCLUSIVE lock on its own table, and then validated with no cap
under SHARE UPDATE EXCLUSIVE, which blocks no reader or writer. Every value
the old lists allowed has the new shape, so the validation cannot fail.
Re-runnable after an abort partway.

Rollback: ``alembic downgrade 157`` puts back the lists as 157 left them. It
first refuses, deleting nothing, while any row holds a value outside them: a
row a pack wrote that the previous build does not know. Delete or retype those
rows and run it again. A row written between that count and the narrowed check
fails the validation instead, which leaves the data as it was; run it again.
"""

from collections.abc import Callable

from alembic import op
from sqlalchemy import text

revision = "158"
down_revision = "157"
branch_labels = None
depends_on = None

_SHAPE = "^[a-z][a-z0-9_]*$"

#: (table, column, check) for each kind column, with the values 157 allowed.
_CHECKS = (
    ("wakeups", "kind", "wakeups_kind_check", ("at", "cron", "price", "order")),
    (
        "automations",
        "trigger_type",
        "automations_trigger_type_check",
        ("cron", "once", "price"),
    ),
    (
        "conversation_queries",
        "type",
        "conversation_queries_type_check",
        (
            "initial", "follow_up", "resume_feedback", "regenerate", "steering",
            "system", "market_target", "wakeup",
        ),
    ),
)


def _listed(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _replace(check: Callable[[str, tuple[str, ...]], str]) -> None:
    """Swap each column's check for the one ``check(column, values)`` words,
    added NOT VALID and then validated outside the lock that added it."""
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '5s'")
        for table, column, name, values in _CHECKS:
            # ADD CONSTRAINT has no IF NOT EXISTS; the DROP makes this
            # re-runnable after an abort in the block.
            op.execute(
                f"""
                ALTER TABLE {table}
                    DROP CONSTRAINT IF EXISTS {name},
                    ADD CONSTRAINT {name} CHECK ({check(column, values)}) NOT VALID
                """
            )
        op.execute("SET lock_timeout = 0")
        for table, _column, name, _values in _CHECKS:
            op.execute(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}")
        op.execute("RESET lock_timeout")


def upgrade() -> None:
    _replace(lambda column, _values: f"{column} ~ '{_SHAPE}'")


#: Rows the 157 lists would refuse, by table in ``_CHECKS`` order.
OUTSIDE_SQL = "SELECT " + ", ".join(
    f"(SELECT count(*) FROM {table} WHERE {column} NOT IN ({_listed(values)}))"
    for table, column, _name, values in _CHECKS
)


def downgrade_refusal(bind) -> str | None:
    """Why the database cannot go below 158, or None. ``python -m
    src.packs.migrate`` asks it before any revision of a downgrade runs, so a
    refusal here never follows a later revision's committed downgrade."""
    counts = bind.execute(text(OUTSIDE_SQL)).one()
    outside = [
        f"{n} {table} row(s) whose {column} is not one of {_listed(values)}"
        for n, (table, column, _name, values) in zip(counts, _CHECKS)
        if n
    ]
    if not outside:
        return None
    return (
        "Downgrading below 158 puts back the lists of kinds 157 allowed, "
        f"and {'; '.join(outside)}. A pack the previous build does not know "
        "wrote them. Delete or retype them, then downgrade again."
    )


def downgrade() -> None:
    refusal = downgrade_refusal(op.get_bind())
    if refusal:
        raise RuntimeError(refusal)
    _replace(lambda column, values: f"{column} IN ({_listed(values)})")
