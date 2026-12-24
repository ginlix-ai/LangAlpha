"""Migration 159: packs keep migration chains of their own from here.

It changes no table. From this revision a pack's tables are its own chain's,
in its folder's migrations/versions with a version table of its own
(src/packs/MIGRATIONS.md), and no later revision of this chain names one. A
build older than this revision reads only this chain's version to tell whether
a database is ahead of it, so the chain moves once here: such a build then
refuses a database a pack's chain may have changed, as it refuses one after
any revision it does not know.

Rollback: ``alembic downgrade 158`` removes only this record and checks
nothing. ``python -m src.packs.migrate downgrade base 158`` is the same step,
refused while an applied pack revision requires this one; take each such
pack's chain down first (``python -m src.packs.migrate downgrade <pack> base``).
"""

revision = "159"
down_revision = "158"
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
