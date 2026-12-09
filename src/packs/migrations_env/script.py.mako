"""${pack.capitalize()} ${up_revision}: ${message}.

Rollback: ``python -m src.packs.migrate downgrade ${pack} ${down_revision or "base"}``
"""

from alembic import op

revision = "${up_revision}"
down_revision = ${f'"{down_revision}"' if down_revision else None}
branch_labels = None
depends_on = None

#: The base revision this one needs: the runner refuses it on an older base.
requires_base = "${requires_base}"


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
